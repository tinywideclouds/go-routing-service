/*
File: internal/realtime/connectionmanager.go
Description: Manages WebSocket connections with multi-device support, Heartbeat (Ping/Pong) for load balancer compatibility, and a thread-safe Pub/Sub listener.
*/
package realtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/illmade-knight/go-dataflow/pkg/cache"
	"github.com/illmade-knight/go-dataflow/pkg/messagepipeline"
	"github.com/tinywideclouds/go-routing-service/internal/queue"
	"github.com/tinywideclouds/go-routing-service/pkg/routing"

	"github.com/tinywideclouds/go-microservice-base/pkg/middleware"
	urn "github.com/tinywideclouds/go-platform/pkg/net/v1"
)

const (
	// Time allowed to write a message to the peer.
	writeWait = 10 * time.Second

	// Time allowed to read the next pong message from the peer.
	pongWait = 60 * time.Second

	// Send pings to peer with this period. Must be less than pongWait.
	pingPeriod = 40 * time.Second
)

// SafeConnection wraps the websocket to allow concurrent writes (Heartbeat vs Poke).
// gorilla/websocket supports concurrent Read and Write, but NOT concurrent Writes.
type SafeConnection struct {
	Conn *websocket.Conn
	Mu   sync.Mutex
}

// WriteMessage locks the connection and writes a raw message.
func (sc *SafeConnection) WriteMessage(messageType int, data []byte) error {
	sc.Mu.Lock()
	defer sc.Mu.Unlock()
	sc.Conn.SetWriteDeadline(time.Now().Add(writeWait))
	return sc.Conn.WriteMessage(messageType, data)
}

// WriteControl locks the connection and writes a control message (Ping/Close).
func (sc *SafeConnection) WriteControl(messageType int, data []byte, deadline time.Time) error {
	sc.Mu.Lock()
	defer sc.Mu.Unlock()
	return sc.Conn.WriteControl(messageType, data, deadline)
}

// Close locks and closes the connection.
func (sc *SafeConnection) Close() error {
	sc.Mu.Lock()
	defer sc.Mu.Unlock()
	return sc.Conn.Close()
}

// ConnectionManager manages all active WebSocket connections and user presence.
type ConnectionManager struct {
	server        *http.Server
	upgrader      websocket.Upgrader
	presenceCache cache.PresenceCache[urn.URN, routing.ConnectionInfo]
	messageQueue  queue.MessageQueue

	// Consumer for receiving "Poke" events from the Routing Processor
	pokeConsumer messagepipeline.MessageConsumer

	// Efficient Session Index: Map[UserURN] -> Map[SessionID] -> SafeConnection
	sessionMu    sync.RWMutex
	userSessions map[string]map[string]*SafeConnection

	logger     *slog.Logger
	instanceID string
	listener   net.Listener
	port       string
	wg         sync.WaitGroup
}

// pokePayload matches the JSON structure sent by the RoutingProcessor to Pub/Sub.
type pokePayload struct {
	Type      string `json:"type"`
	Recipient string `json:"recipient"`
}

// NewConnectionManager creates and wires up a new WebSocket connection manager.
func NewConnectionManager(
	port string,
	authMiddleware func(http.Handler) http.Handler,
	presenceCache cache.PresenceCache[urn.URN, routing.ConnectionInfo],
	messageQueue queue.MessageQueue,
	pokeConsumer messagepipeline.MessageConsumer,
	logger *slog.Logger,
) (*ConnectionManager, error) {

	instanceID := uuid.NewString()
	cmLogger := logger.With("component", "ConnectionManager", "instance", instanceID)

	cm := &ConnectionManager{
		upgrader: websocket.Upgrader{
			ReadBufferSize:  1024,
			WriteBufferSize: 1024,
			// In production, CheckOrigin should be stricter or configurable.
			CheckOrigin: func(r *http.Request) bool { return true },
		},
		presenceCache: presenceCache,
		messageQueue:  messageQueue,
		pokeConsumer:  pokeConsumer,
		userSessions:  make(map[string]map[string]*SafeConnection),
		logger:        cmLogger,
		instanceID:    instanceID,
		port:          port,
	}

	mux := http.NewServeMux()
	mux.Handle("/connect", authMiddleware(http.HandlerFunc(cm.connectHandler)))
	cm.server = &http.Server{
		Handler: mux,
	}

	return cm, nil
}

// Start runs the HTTP server for WebSockets and starts the Poke Consumer loop.
func (cm *ConnectionManager) Start(ctx context.Context) error {
	addr := cm.port
	if !strings.HasPrefix(addr, ":") {
		addr = ":" + addr
	}

	// 1. Start the Poke Consumer (The Bridge)
	if cm.pokeConsumer != nil {
		cm.logger.Info("Starting Poke Consumer...")
		if err := cm.pokeConsumer.Start(ctx); err != nil {
			return fmt.Errorf("failed to start poke consumer: %w", err)
		}

		cm.wg.Add(1)
		go cm.processPokes(ctx)
	} else {
		cm.logger.Warn("⚠️ No PokeConsumer configured. Real-time updates will NOT work.")
	}

	// 2. Start WebSocket Server
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		cm.logger.Error("WebSocket server failed to listen", "addr", addr, "err", err)
		return fmt.Errorf("websocket server failed to listen: %w", err)
	}
	cm.listener = listener
	cm.logger.Info("WebSocket server starting...", "addr", cm.listener.Addr().String())

	if err := cm.server.Serve(cm.listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		cm.logger.Error("WebSocket server failed", "err", err)
		return fmt.Errorf("websocket server failed: %w", err)
	}
	cm.logger.Info("WebSocket server stopped.")
	return nil
}

// processPokes consumes messages from the pipeline channel.
func (cm *ConnectionManager) processPokes(ctx context.Context) {
	defer cm.wg.Done()
	cm.logger.Info("Poke Processing Loop Started")

	for {
		select {
		case <-ctx.Done():
			cm.logger.Info("Context cancelled, stopping poke processor")
			return
		case msg, ok := <-cm.pokeConsumer.Messages():
			if !ok {
				cm.logger.Info("Poke consumer channel closed")
				return
			}
			cm.handlePoke(&msg)
			msg.Ack() // Always Ack pokes; they are fire-and-forget signals.
		}
	}
}

// handlePoke processes a single message payload from Pub/Sub.
func (cm *ConnectionManager) handlePoke(msg *messagepipeline.Message) {
	// --- FIX: Unwrap the Outer Envelope first ---
	var messageData messagepipeline.MessageData
	if err := json.Unmarshal(msg.Payload, &messageData); err != nil {
		// Only log debug to avoid spam if we receive non-JSON junk
		cm.logger.Debug("Failed to unmarshal outer message envelope", "err", err)
		return
	}

	// --- FIX: Unwrap the Inner Poke Payload ---
	var poke pokePayload
	// We unmarshal `messageData.Payload` (which is []byte or json.RawMessage)
	if err := json.Unmarshal(messageData.Payload, &poke); err != nil {
		cm.logger.Debug("Failed to unmarshal inner poke payload", "err", err)
		return
	}

	if poke.Type != "poke" {
		return
	}

	targetURN := poke.Recipient
	cm.logger.Debug("🔔 Received Poke Signal", "recipient", targetURN)

	// 1. Look up active sessions for this user in our local index
	cm.sessionMu.RLock()
	sessions, found := cm.userSessions[targetURN]
	if !found || len(sessions) == 0 {
		cm.sessionMu.RUnlock()
		// This is normal; the user might be connected to a different server instance.
		return
	}

	// Snapshot the connections to minimize lock time
	activeConns := make([]*SafeConnection, 0, len(sessions))
	for _, conn := range sessions {
		activeConns = append(activeConns, conn)
	}
	cm.sessionMu.RUnlock()

	// 2. Broadcast the Empty Signal to all user devices connected to THIS instance
	signal := []byte("{}")
	for _, conn := range activeConns {
		// Use Thread-Safe write to prevent race with Heartbeat
		if err := conn.WriteMessage(websocket.TextMessage, signal); err != nil {
			cm.logger.Warn("Failed to send poke to socket", "err", err)
		}
	}
}

// Shutdown gracefully stops the HTTP server and the Consumer.
func (cm *ConnectionManager) Shutdown(ctx context.Context) error {
	cm.logger.Info("Shutting down WebSocket service...")
	var finalErr error

	// Stop Consumer first to drain messages
	if cm.pokeConsumer != nil {
		if err := cm.pokeConsumer.Stop(ctx); err != nil {
			cm.logger.Error("Poke Consumer stop failed", "err", err)
		}
		cm.wg.Wait()
	}

	if err := cm.server.Shutdown(ctx); err != nil {
		cm.logger.Error("WebSocket server shutdown failed", "err", err)
		finalErr = err
	}
	if cm.listener != nil {
		if err := cm.listener.Close(); err != nil {
			cm.logger.Debug("WebSocket listener close", "err", err)
		}
	}
	cm.logger.Info("WebSocket service shut down.")
	return finalErr
}

// GetHTTPPort returns the port the server is listening on.
func (cm *ConnectionManager) GetHTTPPort() string {
	if cm.listener == nil {
		return ":0"
	}
	addr := cm.listener.Addr().String()
	port := strings.LastIndex(addr, ":")
	if port == -1 {
		return ":0"
	}
	return addr[port:]
}

// connectHandler handles the WebSocket upgrade and lifecycle.
func (cm *ConnectionManager) connectHandler(w http.ResponseWriter, r *http.Request) {
	var userURN urn.URN
	var parseErr error

	if handle, ok := middleware.GetUserHandleFromContext(r.Context()); ok && handle != "" {
		userURN, parseErr = urn.Parse(handle)
	} else if userID, ok := middleware.GetUserIDFromContext(r.Context()); ok && userID != "" {
		userURN, parseErr = urn.Parse(userID)
	} else {
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	if parseErr != nil {
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	// Generate a unique Session ID for this specific connection
	sessionID := uuid.NewString()

	protocol := r.Header.Get("Sec-WebSocket-Protocol")
	headers := http.Header{}
	if protocol != "" {
		headers.Set("Sec-WebSocket-Protocol", protocol)
	}

	conn, err := cm.upgrader.Upgrade(w, r, headers)
	if err != nil {
		cm.logger.Error("Failed to upgrade connection", "err", err)
		return
	}

	// WRAP: Use SafeConnection for thread safety
	safeConn := &SafeConnection{Conn: conn}
	defer safeConn.Close()

	// Register Session
	cm.add(userURN, sessionID, safeConn)

	// Defer Removal (Trigger migration only if last session)
	defer cm.Remove(userURN, sessionID)

	cm.logger.Info("User connected via WebSocket.", "user", userURN.String(), "session", sessionID)

	// --- HEARTBEAT SETUP ---
	conn.SetReadLimit(512)
	conn.SetReadDeadline(time.Now().Add(pongWait))
	conn.SetPongHandler(func(string) error {
		conn.SetReadDeadline(time.Now().Add(pongWait))
		return nil
	})

	// Start Heartbeat Ticker
	// This goroutine runs alongside the Read Loop
	go func() {
		ticker := time.NewTicker(pingPeriod)
		defer ticker.Stop()

		for range ticker.C {
			if err := safeConn.WriteControl(websocket.PingMessage, []byte{}, time.Now().Add(writeWait)); err != nil {
				return
			}
		}

	}()

	// Read Pump (Keeps connection alive)
	for {
		if _, _, err := conn.ReadMessage(); err != nil {
			break
		}
	}
}

// add registers a connection in the 2-level map and the distributed cache.
func (cm *ConnectionManager) add(userURN urn.URN, sessionID string, conn *SafeConnection) {
	userKey := userURN.String()

	// Add to Local Index
	cm.sessionMu.Lock()
	if cm.userSessions[userKey] == nil {
		cm.userSessions[userKey] = make(map[string]*SafeConnection)
	}
	cm.userSessions[userKey][sessionID] = conn
	cm.sessionMu.Unlock()

	info := routing.ConnectionInfo{
		ServerInstanceID: cm.instanceID,
		ConnectedAt:      time.Now().Unix(),
	}

	// Add to Distributed Cache
	if err := cm.presenceCache.AddSession(context.Background(), userURN, sessionID, info); err != nil {
		cm.logger.Error("Failed to add session to presence cache", "err", err)
	}
}

// Remove handles cleanup and conditional migration.
func (cm *ConnectionManager) Remove(userURN urn.URN, sessionID string) {
	userKey := userURN.String()

	// 1. Remove from Local Index
	cm.sessionMu.Lock()
	if sessions, exists := cm.userSessions[userKey]; exists {
		delete(sessions, sessionID)
		if len(sessions) == 0 {
			delete(cm.userSessions, userKey)
		}
	}
	cm.sessionMu.Unlock()

	// 2. Remove from Distributed Cache (Atomic Check)
	remaining, err := cm.presenceCache.RemoveSession(context.Background(), userURN, sessionID)
	if err != nil {
		cm.logger.Error("Failed to remove session from presence cache", "err", err)
		return
	}

	// If other sessions exist, DO NOT migrate.
	if remaining > 0 {
		return
	}

	// 3. Last Session Out -> Migrate Hot to Cold
	cm.logger.Info("Last device disconnected. Triggering hot-to-cold queue migration.", "user", userKey)
	migrationCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := cm.messageQueue.MigrateHotToCold(migrationCtx, userURN); err != nil {
		cm.logger.Error("CRITICAL: Hot-to-cold migration failed", "err", err)
	}
}
