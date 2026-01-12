// --- File: internal/platform/queue/hot_queue_firestore_test.go ---
//go:build integration

package queue_test

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"cloud.google.com/go/firestore"
	"github.com/google/uuid"
	"github.com/illmade-knight/go-test/emulators"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	fsqueue "github.com/tinywideclouds/go-routing-service/internal/platform/queue"
	"github.com/tinywideclouds/go-routing-service/internal/queue"

	urn "github.com/tinywideclouds/go-platform/pkg/net/v1"
)

type hotTestFixture struct {
	ctx                   context.Context
	fsClient              *firestore.Client
	hotQueue              queue.HotQueue
	coldQueue             queue.ColdQueue
	mainCollectionName    string
	pendingCollectionName string
	coldCollectionName    string
}

// Reuse the DTO definitions from the cold test (or duplicate here to keep files independent)
type storageEnvelopeForHotTest struct {
	RecipientID   string `firestore:"recipient_id"`
	EncryptedData []byte `firestore:"encrypted_data"`
	Priority      int    `firestore:"priority"`
	IsEphemeral   bool   `firestore:"is_ephemeral"`
}

type storedHotMessageForTest struct {
	QueuedAt time.Time                  `firestore:"queued_at"`
	Envelope *storageEnvelopeForHotTest `firestore:"envelope"`
}

func setupHotSuite(t *testing.T) *hotTestFixture {
	t.Helper()
	testCtx, cancel := context.WithTimeout(context.Background(), 80*time.Second)
	t.Cleanup(cancel)

	const projectID = "test-project-hotqueue"
	runID := uuid.NewString()
	mainCol := "hot-main-" + runID
	pendingCol := "hot-pending-" + runID
	coldCol := "cold-storage-" + runID

	firestoreEmulator := emulators.SetupFirestoreEmulator(t, context.Background(), emulators.GetDefaultFirestoreConfig(projectID))
	fsClient, err := firestore.NewClient(context.Background(), projectID, firestoreEmulator.ClientOptions...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = fsClient.Close() })

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	coldQ, _ := fsqueue.NewFirestoreColdQueue(fsClient, coldCol, logger)
	hotQ, _ := fsqueue.NewFirestoreHotQueue(fsClient, mainCol, pendingCol, logger)

	return &hotTestFixture{
		ctx:                   testCtx,
		fsClient:              fsClient,
		hotQueue:              hotQ,
		coldQueue:             coldQ,
		mainCollectionName:    mainCol,
		pendingCollectionName: pendingCol,
		coldCollectionName:    coldCol,
	}
}

func TestHotEnqueueRetrieve(t *testing.T) {
	fixture := setupHotSuite(t)
	ctx := fixture.ctx
	recipientURN, _ := urn.Parse("urn:contacts:user:hot-user")
	msg1 := baseEnvelope(recipientURN, "hot-1")
	id1 := uuid.NewString()

	err := fixture.hotQueue.Enqueue(ctx, id1, msg1)
	require.NoError(t, err)

	// Verify storage format (flattened)
	docRef := fixture.fsClient.Collection(fixture.mainCollectionName).Doc(recipientURN.String()).Collection("messages").Doc(id1)
	var storedData storedHotMessageForTest
	snap, err := docRef.Get(ctx)
	require.NoError(t, err)
	err = snap.DataTo(&storedData)
	require.NoError(t, err)
	assert.Equal(t, recipientURN.String(), storedData.Envelope.RecipientID)

	batch, err := fixture.hotQueue.RetrieveBatch(ctx, recipientURN, 1)
	require.NoError(t, err)
	assert.Equal(t, id1, batch[0].ID)
}

func TestMigrateToCold_PreservesDTO(t *testing.T) {
	fixture := setupHotSuite(t)
	ctx := fixture.ctx
	recipientURN, _ := urn.Parse("urn:contacts:user:migrate-user")

	// 1. Manually Seed Pending with DTO
	idPending := "id-pending-1"
	storageEnv := &storageEnvelopeForHotTest{
		RecipientID:   recipientURN.String(),
		EncryptedData: []byte("pending-data"),
		Priority:      2,
	}
	toStore := storedHotMessageForTest{
		QueuedAt: time.Now(),
		Envelope: storageEnv,
	}
	_, err := fixture.fsClient.Collection(fixture.pendingCollectionName).
		Doc(recipientURN.String()).Collection("messages").Doc(idPending).Set(ctx, toStore)
	require.NoError(t, err)

	// 2. Migrate
	err = fixture.hotQueue.MigrateToCold(ctx, recipientURN, fixture.coldQueue)
	require.NoError(t, err)

	// 3. Verify in Cold Queue
	coldBatch, err := fixture.coldQueue.RetrieveBatch(ctx, recipientURN, 10)
	require.NoError(t, err)
	require.Len(t, coldBatch, 1)
	assert.Equal(t, idPending, coldBatch[0].ID)
	assert.Equal(t, "pending-data", string(coldBatch[0].Envelope.EncryptedData))
}
