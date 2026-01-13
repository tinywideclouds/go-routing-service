// --- File: internal/queue/message_queue_test.go ---
package queue

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	// Platform packages
	"github.com/tinywideclouds/go-platform/pkg/net/v1"
	"github.com/tinywideclouds/go-platform/pkg/routing/v1"
	"github.com/tinywideclouds/go-platform/pkg/secure/v1"
)

// --- Mocks ---

type mockHotQueue struct {
	mock.Mock
}

func (m *mockHotQueue) Enqueue(ctx context.Context, messageID string, envelope *secure.SecureEnvelope) error {
	args := m.Called(ctx, messageID, envelope)
	return args.Error(0)
}
func (m *mockHotQueue) RetrieveBatch(ctx context.Context, userURN urn.URN, limit int) ([]*routing.QueuedMessage, error) {
	args := m.Called(ctx, userURN, limit)
	if res, ok := args.Get(0).([]*routing.QueuedMessage); ok {
		return res, args.Error(1)
	}
	return nil, args.Error(1)
}
func (m *mockHotQueue) Acknowledge(ctx context.Context, userURN urn.URN, messageIDs []string) error {
	args := m.Called(ctx, userURN, messageIDs)
	return args.Error(0)
}
func (m *mockHotQueue) MigrateToCold(ctx context.Context, userURN urn.URN, destination ColdQueue) error {
	args := m.Called(ctx, userURN, destination)
	return args.Error(0)
}

type mockColdQueue struct {
	mock.Mock
}

func (m *mockColdQueue) Enqueue(ctx context.Context, messageID string, envelope *secure.SecureEnvelope) error {
	args := m.Called(ctx, messageID, envelope)
	return args.Error(0)
}
func (m *mockColdQueue) RetrieveBatch(ctx context.Context, userURN urn.URN, limit int) ([]*routing.QueuedMessage, error) {
	args := m.Called(ctx, userURN, limit)
	if res, ok := args.Get(0).([]*routing.QueuedMessage); ok {
		return res, args.Error(1)
	}
	return nil, args.Error(1)
}
func (m *mockColdQueue) Acknowledge(ctx context.Context, userURN urn.URN, messageIDs []string) error {
	args := m.Called(ctx, userURN, messageIDs)
	return args.Error(0)
}

// --- Test Setup ---

var (
	testURN, _ = urn.Parse("urn:contacts:user:test-user")
	testID     = "test-msg-id"
	errTest    = errors.New("simulated error")
)

type fixture struct {
	hot  *mockHotQueue
	cold *mockColdQueue
	comp MessageQueue
}

func setup(t *testing.T) fixture {
	hot := new(mockHotQueue)
	cold := new(mockColdQueue)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	comp, err := NewCompositeMessageQueue(hot, cold, logger)
	require.NoError(t, err)

	return fixture{hot: hot, cold: cold, comp: comp}
}

// --- Tests ---

func TestMigrateHotToCold(t *testing.T) {
	fx := setup(t)
	ctx := context.Background()

	fx.hot.On("MigrateToCold", ctx, testURN, fx.cold).Return(nil)

	err := fx.comp.MigrateHotToCold(ctx, testURN)
	require.NoError(t, err)

	fx.hot.AssertCalled(t, "MigrateToCold", ctx, testURN, fx.cold)
}

func TestEnqueueHot_Fallback_Ephemeral(t *testing.T) {
	fx := setup(t)
	ctx := context.Background()

	ephemeralEnv := &secure.SecureEnvelope{
		RecipientID: testURN,
		IsEphemeral: true, // FLAG SET
	}

	// 1. Hot queue fails
	fx.hot.On("Enqueue", ctx, testID, ephemeralEnv).Return(errTest)

	// Act
	err := fx.comp.EnqueueHot(ctx, testID, ephemeralEnv)

	// Assert
	require.NoError(t, err) // Should succeed (swallow error)

	fx.hot.AssertCalled(t, "Enqueue", ctx, testID, ephemeralEnv)
	// CRITICAL: Verify Cold was NOT called
	fx.cold.AssertNotCalled(t, "Enqueue", ctx, mock.Anything, mock.Anything)
}

func TestEnqueueHot_Fallback_Persistent(t *testing.T) {
	fx := setup(t)
	ctx := context.Background()

	persistentEnv := &secure.SecureEnvelope{
		RecipientID: testURN,
		IsEphemeral: false,
	}

	// 1. Hot queue fails
	fx.hot.On("Enqueue", ctx, testID, persistentEnv).Return(errTest)
	// 2. Expect Fallback to Cold
	fx.cold.On("Enqueue", ctx, testID, persistentEnv).Return(nil)

	// Act
	err := fx.comp.EnqueueHot(ctx, testID, persistentEnv)

	// Assert
	require.NoError(t, err)

	fx.hot.AssertCalled(t, "Enqueue", ctx, testID, persistentEnv)
	fx.cold.AssertCalled(t, "Enqueue", ctx, testID, persistentEnv)
}

// REFACTOR: NEW TEST
// TestRetrieveBatch_Ordering_HotBeforeCold verifies the critical requirement that
// Real-time (Hot) messages are delivered before History (Cold) messages.
func TestRetrieveBatch_Ordering_HotBeforeCold(t *testing.T) {
	fx := setup(t)
	ctx := context.Background()

	// Arrange
	hotMsg := &routing.QueuedMessage{ID: "hot-1", Envelope: &secure.SecureEnvelope{Priority: 1}}
	coldMsg := &routing.QueuedMessage{ID: "cold-1", Envelope: &secure.SecureEnvelope{Priority: 0}}

	// Mock Hot returning 1 item
	fx.hot.On("RetrieveBatch", ctx, testURN, 10).Return([]*routing.QueuedMessage{hotMsg}, nil)

	// Mock Cold returning 1 item (requested remaining count: 9)
	fx.cold.On("RetrieveBatch", ctx, testURN, 9).Return([]*routing.QueuedMessage{coldMsg}, nil)

	// Act
	messages, err := fx.comp.RetrieveBatch(ctx, testURN, 10)

	// Assert
	require.NoError(t, err)
	require.Len(t, messages, 2)

	// Hot must be first (index 0)
	assert.Equal(t, "hot-1", messages[0].ID, "Hot message should be first in the batch")
	// Cold must be second (index 1)
	assert.Equal(t, "cold-1", messages[1].ID, "Cold message should be second in the batch")

	fx.hot.AssertExpectations(t)
	fx.cold.AssertExpectations(t)
}
