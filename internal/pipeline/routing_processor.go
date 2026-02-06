package pipeline

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
	"github.com/illmade-knight/go-dataflow/pkg/messagepipeline"
	"github.com/tinywideclouds/go-routing-service/pkg/routing"

	"github.com/tinywideclouds/go-platform/pkg/secure/v1"
	"github.com/tinywideclouds/go-routing-service/routingservice/config"
)

const (
	priorityExpress = 5 // Signals (VoIP/Sync) -> Fast Queue, Silent
	prioritySilent  = 0 // Background (Receipts) -> Slow Queue, Silent
)

func NewRoutingProcessor(deps *routing.ServiceDependencies, cfg *config.AppConfig, logger *slog.Logger) messagepipeline.StreamProcessor[secure.SecureEnvelope] {
	return func(ctx context.Context, msg messagepipeline.Message, envelope *secure.SecureEnvelope) error {
		recipientURN := envelope.RecipientID
		messageID := uuid.NewString()

		// 1. Check Presence
		sessions, err := deps.PresenceCache.FetchSessions(ctx, recipientURN)
		isOnline := (err == nil && len(sessions) > 0)

		// 2. Determine Lane (Speed)
		// Hot Lane: Online Users OR High Priority Signals (Skipping the queue)
		isHotLane := isOnline || (envelope.Priority >= priorityExpress)

		// 3. Storage Execution
		// RULE: Drop Ephemeral (Typing) to prevent DB thrashing.
		if !envelope.IsEphemeral {
			if isHotLane {
				logger.Debug("Routing to Hot Queue", "msg_id", messageID, "priority", envelope.Priority)
				if err := deps.MessageQueue.EnqueueHot(ctx, messageID, envelope); err != nil {
					return fmt.Errorf("failed to enqueue to Hot Queue: %w", err)
				}
			} else {
				logger.Debug("Routing to Cold Queue", "msg_id", messageID, "priority", envelope.Priority)
				if err := deps.MessageQueue.EnqueueCold(ctx, messageID, envelope); err != nil {
					return fmt.Errorf("failed to enqueue to Cold Queue: %w", err)
				}
			}
		} else {
			logger.Debug("Dropping Ephemeral Message", "msg_id", messageID)
		}

		// 4. Signal Execution (Noise)
		if isOnline {
			// Online -> Always Poke.
			// This signals the websocket to drain the Hot Queue.
			_ = deps.PushNotifier.PokeOnline(ctx, recipientURN)
		} else {
			// Offline -> Check Priority Gate
			// Priority 5+ (Express): Silent (Infrastructure Signal)
			// Priority 0  (Silent):  Silent (Background Sync)
			// Priority 1-4 (Standard): LOUD (Notify)
			if envelope.Priority > prioritySilent && envelope.Priority < priorityExpress {
				logger.Debug("Sending Offline Notification (Standard Priority)", "msg_id", messageID)
				if err := deps.PushNotifier.NotifyOffline(ctx, envelope); err != nil {
					logger.Warn("Failed to send offline notification", "err", err)
				}
			} else {
				logger.Info("Suppressing Offline Notification (Silent or Express)", "priority", envelope.Priority)
			}
		}

		return nil
	}
}
