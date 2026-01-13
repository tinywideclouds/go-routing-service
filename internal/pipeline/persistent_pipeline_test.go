// --- File: internal/pipeline/persistent_pipeline_test.go ---
//go:build integration

package pipeline_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"cloud.google.com/go/firestore"
	"cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"github.com/google/uuid"
	"github.com/illmade-knight/go-dataflow/pkg/cache"
	"github.com/illmade-knight/go-dataflow/pkg/messagepipeline"
	"github.com/illmade-knight/go-test/emulators"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/tinywideclouds/go-routing-service/internal/pipeline"
	fsqueue "github.com/tinywideclouds/go-routing-service/internal/platform/queue"
	"github.com/tinywideclouds/go-routing-service/internal/queue"
	"github.com/tinywideclouds/go-routing-service/pkg/routing"
	"github.com/tinywideclouds/go-routing-service/routingservice/config"
	"google.golang.org/protobuf/encoding/protojson"

	urn "github.com/tinywideclouds/go-platform/pkg/net/v1"
	routingv1 "github.com/tinywideclouds/go-platform/pkg/routing/v1"
	"github.com/tinywideclouds/go-platform/pkg/secure/v1"
)

// --- Mocks ---

type mockHotQueue struct {
	mock.Mock
}

func (m *mockHotQueue) Enqueue(ctx context.Context, messageID string, envelope *secure.SecureEnvelope) error {
	return m.Called(ctx, messageID, envelope).Error(0)
}
func (m *mockHotQueue) RetrieveBatch(ctx context.Context, userURN urn.URN, limit int) ([]*routingv1.QueuedMessage, error) {
	return nil, nil
}
func (m *mockHotQueue) Acknowledge(ctx context.Context, userURN urn.URN, messageIDs []string) error {
	return nil
}
func (m *mockHotQueue) MigrateToCold(ctx context.Context, userURN urn.URN, destination queue.ColdQueue) error {
	return nil
}

type mockPPushNotifier struct {
	mock.Mock
}

func (m *mockPPushNotifier) NotifyOffline(ctx context.Context, envelope *secure.SecureEnvelope) error {
	args := m.Called(ctx, envelope)
	return args.Error(0)
}

func (m *mockPPushNotifier) PokeOnline(ctx context.Context, urn urn.URN) error {
	return m.Called(ctx, urn).Error(0)
}

// REFACTORED: Validating the Production Data Structure
// In production (firestore_mapper.go), the 'storageEnvelope' struct has no tags.
// This means Firestore defaults to PascalCase field names (e.g. "RecipientID", "EncryptedData").
// This test DTO mirrors that structure exactly to verify what is actually on disk.
type storageEnvelopeForTest struct {
	RecipientID   string `firestore:"RecipientID"`
	EncryptedData []byte `firestore:"EncryptedData"`
}

type storedMessageForTest struct {
	QueuedAt time.Time               `firestore:"queued_at"` // This has a tag in prod, so it's snake_case
	Envelope *storageEnvelopeForTest `firestore:"envelope"`  // This has a tag in prod, so it's snake_case
}

func TestPersistentPipeline_Integration(t *testing.T) {
	// 1. Hard Test Timeout
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)

	const projectID = "test-project-pipeline"
	runID := uuid.NewString()
	logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{}))
	const coldCollection = "test-cold-queue"

	// 2. Arrange: Emulators
	pubsubConn := emulators.SetupPubsubEmulator(t, context.Background(), emulators.GetDefaultPubsubConfig(projectID))
	psClient, err := pubsub.NewClient(ctx, projectID, pubsubConn.ClientOptions...)
	require.NoError(t, err)

	firestoreConn := emulators.SetupFirestoreEmulator(t, context.Background(), emulators.GetDefaultFirestoreConfig(projectID))
	fsClient, err := firestore.NewClient(ctx, projectID, firestoreConn.ClientOptions...)
	require.NoError(t, err)

	// 3. Arrange: Dependencies
	presenceCache := cache.NewInMemoryPresenceCache[urn.URN, routing.ConnectionInfo]() // Offline
	store, err := fsqueue.NewFirestoreColdQueue(fsClient, coldCollection, logger)
	require.NoError(t, err)

	mockHot := new(mockHotQueue)
	mockHot.On("Enqueue", mock.Anything, mock.Anything, mock.Anything).Return(fmt.Errorf("hot queue offline"))

	messageQueue, err := queue.NewCompositeMessageQueue(mockHot, store, logger)
	require.NoError(t, err)

	pushNotifier := new(mockPPushNotifier)
	pushNotifier.On("NotifyOffline", mock.Anything, mock.Anything).Return(nil)

	deps := &routing.ServiceDependencies{
		PresenceCache: presenceCache,
		MessageQueue:  messageQueue,
		PushNotifier:  pushNotifier,
	}

	// 4. Arrange: Create Pipeline
	ingressTopicID := "ingress-topic-" + runID
	ingestSubID := "ingress-sub-" + runID
	createPubsubResources(t, ctx, psClient, projectID, ingressTopicID, ingestSubID)

	cfg := &config.AppConfig{NumPipelineWorkers: 1}
	processor := pipeline.NewRoutingProcessor(deps, cfg, logger)
	consumer, err := messagepipeline.NewGooglePubsubConsumer(
		messagepipeline.NewGooglePubsubConsumerDefaults(ingestSubID), psClient, logger,
	)
	require.NoError(t, err)

	streamingService, err := messagepipeline.NewStreamingService(
		messagepipeline.StreamingServiceConfig{NumWorkers: cfg.NumPipelineWorkers},
		consumer,
		pipeline.EnvelopeTransformer,
		processor,
		logger,
	)
	require.NoError(t, err)

	// 5. Arrange: Publisher
	recipientURN, _ := urn.Parse("urn:contacts:user:test-offline-user")
	originalEnvelope := &secure.SecureEnvelope{
		RecipientID:   recipientURN,
		EncryptedData: []byte(uuid.NewString()),
	}
	originalPayload, err := protojson.Marshal(secure.ToProto(originalEnvelope))
	require.NoError(t, err)

	ingestPublisher := psClient.Publisher(ingressTopicID)

	// 6. Cleanup
	t.Cleanup(func() { ingestPublisher.Stop() })
	t.Cleanup(func() { _ = fsClient.Close() })
	t.Cleanup(func() { _ = psClient.Close() })
	pipelineCtx, pipelineCancel := context.WithCancel(ctx)
	t.Cleanup(func() {
		pipelineCancel()
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutdownCancel()
		_ = streamingService.Stop(shutdownCtx)
	})

	// 7. Act
	go func() { _ = streamingService.Start(pipelineCtx) }()
	time.Sleep(200 * time.Millisecond)

	_, err = ingestPublisher.Publish(ctx, &pubsub.Message{Data: originalPayload}).Get(ctx)
	require.NoError(t, err)

	// 8. Assert
	require.Eventually(t, func() bool {
		docs, err := fsClient.Collection(coldCollection).Doc(recipientURN.String()).Collection("messages").Documents(ctx).GetAll()
		return err == nil && len(docs) == 1
	}, 10*time.Second, 100*time.Millisecond)

	docs, _ := fsClient.Collection(coldCollection).Doc(recipientURN.String()).Collection("messages").Documents(ctx).GetAll()
	var storedData storedMessageForTest
	err = docs[0].DataTo(&storedData)
	require.NoError(t, err)

	// Assert: Check encrypted data matches
	assert.Equal(t, originalEnvelope.EncryptedData, storedData.Envelope.EncryptedData)
	// Assert: Check Recipient ID matches the string representation of the URN
	assert.Equal(t, recipientURN.String(), storedData.Envelope.RecipientID)
}

func createPubsubResources(t *testing.T, ctx context.Context, client *pubsub.Client, projectID, topicID, subID string) {
	t.Helper()
	topicName := fmt.Sprintf("projects/%s/topics/%s", projectID, topicID)
	_, _ = client.TopicAdminClient.CreateTopic(ctx, &pubsubpb.Topic{Name: topicName})
	subName := fmt.Sprintf("projects/%s/subscriptions/%s", projectID, subID)
	_, _ = client.SubscriptionAdminClient.CreateSubscription(ctx, &pubsubpb.Subscription{Name: subName, Topic: topicName})
}
