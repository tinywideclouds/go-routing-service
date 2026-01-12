// --- File: internal/platform/queue/cold_queue_firestore_test.go ---
//go:build integration

package queue_test

import (
	"context"
	"fmt"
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
	"github.com/tinywideclouds/go-platform/pkg/secure/v1"
)

type testFixture struct {
	ctx            context.Context
	fsClient       *firestore.Client
	coldQueue      queue.ColdQueue
	logger         *slog.Logger
	collectionName string
}

func newTestLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// storageEnvelopeForTest mirrors the DTO in firestore_mapper.go
// to allow verification of the raw stored format.
type storageEnvelopeForTest struct {
	RecipientID   string `firestore:"recipient_id"`
	EncryptedData []byte `firestore:"encrypted_data"`
	Priority      int    `firestore:"priority"`
	IsEphemeral   bool   `firestore:"is_ephemeral"`
}

type storedMessageForTest struct {
	QueuedAt time.Time               `firestore:"queued_at"`
	Envelope *storageEnvelopeForTest `firestore:"envelope"`
}

func setupSuite(t *testing.T) (context.Context, *testFixture) {
	t.Helper()
	testCtx, cancel := context.WithTimeout(context.Background(), 80*time.Second)
	t.Cleanup(cancel)

	const projectID = "test-project-coldqueue"
	const collectionName = "emulator-cold-queue"

	firestoreEmulator := emulators.SetupFirestoreEmulator(t, context.Background(), emulators.GetDefaultFirestoreConfig(projectID))
	fsClient, err := firestore.NewClient(context.Background(), projectID, firestoreEmulator.ClientOptions...)
	require.NoError(t, err)

	t.Cleanup(func() { _ = fsClient.Close() })

	logger := newTestLogger()
	store, err := fsqueue.NewFirestoreColdQueue(fsClient, collectionName, logger)
	require.NoError(t, err)

	return testCtx, &testFixture{
		ctx:            testCtx,
		fsClient:       fsClient,
		coldQueue:      store,
		logger:         logger,
		collectionName: collectionName,
	}
}

func baseEnvelope(recipient urn.URN, data string) *secure.SecureEnvelope {
	return &secure.SecureEnvelope{
		RecipientID:   recipient,
		EncryptedData: []byte(fmt.Sprintf("data-%s", data)),
	}
}

func TestEnqueue(t *testing.T) {
	ctx, fixture := setupSuite(t)

	recipientURN, _ := urn.Parse("urn:contacts:user:store-test-user")
	collectionRef := fixture.fsClient.Collection(fixture.collectionName).Doc(recipientURN.String()).Collection("messages")

	msg1 := baseEnvelope(recipientURN, "1")
	id1 := uuid.NewString()

	err := fixture.coldQueue.Enqueue(ctx, id1, msg1)
	require.NoError(t, err)

	docs, err := collectionRef.Documents(ctx).GetAll()
	require.NoError(t, err)
	require.Len(t, docs, 1)

	// Verify Data Integrity via DTO
	var storedData storedMessageForTest
	err = docs[0].DataTo(&storedData)
	require.NoError(t, err)

	assert.Equal(t, msg1.EncryptedData, storedData.Envelope.EncryptedData)
	assert.Equal(t, recipientURN.String(), storedData.Envelope.RecipientID) // Check flattened string
}

func TestRetrieveBatch(t *testing.T) {
	ctx, fixture := setupSuite(t)

	recipientURN, _ := urn.Parse("urn:contacts:user:batch-test-user")
	collectionRef := fixture.fsClient.Collection(fixture.collectionName).Doc(recipientURN.String()).Collection("messages")

	msg1 := baseEnvelope(recipientURN, "oldest")
	msg2 := baseEnvelope(recipientURN, "newer")

	now := time.Now().UTC()
	id1 := uuid.NewString()
	id2 := uuid.NewString()

	// Seed using the DTO format
	seedData := map[string]*storedMessageForTest{
		id1: {
			QueuedAt: now.Add(-10 * time.Minute),
			Envelope: &storageEnvelopeForTest{
				RecipientID:   recipientURN.String(),
				EncryptedData: msg1.EncryptedData,
			},
		},
		id2: {
			QueuedAt: now.Add(-5 * time.Minute),
			Envelope: &storageEnvelopeForTest{
				RecipientID:   recipientURN.String(),
				EncryptedData: msg2.EncryptedData,
			},
		},
	}

	err := fixture.fsClient.RunTransaction(ctx, func(ctx context.Context, tx *firestore.Transaction) error {
		for id, data := range seedData {
			docRef := collectionRef.Doc(id)
			if err := tx.Set(docRef, data); err != nil {
				return err
			}
		}
		return nil
	})
	require.NoError(t, err)

	// Act
	batch, err := fixture.coldQueue.RetrieveBatch(ctx, recipientURN, 2)
	require.NoError(t, err)
	require.Len(t, batch, 2)

	assert.Equal(t, id1, batch[0].ID)
	assert.Equal(t, msg1.EncryptedData, batch[0].Envelope.EncryptedData)
}

func TestAcknowledge(t *testing.T) {
	ctx, fixture := setupSuite(t)

	recipientURN, _ := urn.Parse("urn:contacts:user:ack-test-user")
	collectionRef := fixture.fsClient.Collection(fixture.collectionName).Doc(recipientURN.String()).Collection("messages")

	msg1 := baseEnvelope(recipientURN, "delete-1")
	err := fixture.coldQueue.Enqueue(ctx, "id-1", msg1)
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		docs, _ := collectionRef.Documents(ctx).GetAll()
		return len(docs) == 1
	}, 5*time.Second, 100*time.Millisecond)

	err = fixture.coldQueue.Acknowledge(ctx, recipientURN, []string{"id-1"})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		docs, _ := collectionRef.Documents(ctx).GetAll()
		return len(docs) == 0
	}, 5*time.Second, 100*time.Millisecond)
}
