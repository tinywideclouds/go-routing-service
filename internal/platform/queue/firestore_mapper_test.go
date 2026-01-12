// --- File: internal/platform/queue/firestore_mapper_test.go ---
package queue

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	urn "github.com/tinywideclouds/go-platform/pkg/net/v1"
	"github.com/tinywideclouds/go-platform/pkg/secure/v1"
)

func TestMapper_RoundTrip(t *testing.T) {
	// Arrange
	recipientURN, err := urn.Parse("urn:contacts:user:mapper-test")
	require.NoError(t, err)

	originalEnvelope := &secure.SecureEnvelope{
		RecipientID:   recipientURN,
		EncryptedData: []byte("secret-payload"),
		Priority:      5,
		IsEphemeral:   true,
	}

	// Act 1: Domain -> Storage
	storedMsg, err := EnvelopeToFirestoreRecord(originalEnvelope)
	require.NoError(t, err)

	// Assert DTO structure
	assert.Equal(t, "urn:contacts:user:mapper-test", storedMsg.Envelope.RecipientID)
	assert.Equal(t, []byte("secret-payload"), storedMsg.Envelope.EncryptedData)
	assert.Equal(t, 5, storedMsg.Envelope.Priority)
	assert.True(t, storedMsg.Envelope.IsEphemeral)
	assert.WithinDuration(t, time.Now(), storedMsg.QueuedAt, 1*time.Second)

	// Act 2: Storage -> Domain
	restoredEnvelope, err := EnvelopeFromFirestoreRecord(storedMsg)
	require.NoError(t, err)

	// Assert Domain Object Integrity
	assert.Equal(t, originalEnvelope.RecipientID, restoredEnvelope.RecipientID)
	assert.Equal(t, originalEnvelope.EncryptedData, restoredEnvelope.EncryptedData)
	assert.Equal(t, originalEnvelope.Priority, restoredEnvelope.Priority)
	assert.Equal(t, originalEnvelope.IsEphemeral, restoredEnvelope.IsEphemeral)
}

func TestMapper_ToFirestore_NilEnvelope(t *testing.T) {
	_, err := EnvelopeToFirestoreRecord(nil)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "envelope cannot be nil")
}

func TestMapper_FromFirestore_InvalidURN(t *testing.T) {
	// Arrange: Create a stored message with a malformed URN string
	// (Simulates data corruption in Firestore)
	badMsg := storedMessage{
		QueuedAt: time.Now(),
		Envelope: &storageEnvelope{
			RecipientID:   "invalid-urn:::", // Malformed
			EncryptedData: []byte("data"),
		},
	}

	// Act
	_, err := EnvelopeFromFirestoreRecord(badMsg)

	// Assert
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "failed to parse recipient URN")
}

func TestMapper_FromFirestore_NilInternalEnvelope(t *testing.T) {
	// Arrange: Simulate a Firestore document that is missing the envelope map
	badMsg := storedMessage{
		QueuedAt: time.Now(),
		Envelope: nil,
	}

	// Act
	_, err := EnvelopeFromFirestoreRecord(badMsg)

	// Assert
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "stored message envelope is nil")
}
