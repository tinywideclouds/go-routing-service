// --- File: internal/platform/queue/firestore_mapper.go ---
package queue

import (
	"fmt"
	"time"

	"github.com/tinywideclouds/go-platform/pkg/net/v1"
	"github.com/tinywideclouds/go-platform/pkg/secure/v1"
)

// storageEnvelope is the DTO (Data Transfer Object) for Firestore.
// It flattens complex types like urn.URN into primitives (string)
// and ensures all cryptographic fields are preserved.
type storageEnvelope struct {
	RecipientID           string
	EncryptedData         []byte
	EncryptedSymmetricKey []byte
	Signature             []byte
	Priority              int
	IsEphemeral           bool
}

// storedMessage is the wrapper struct we will store in Firestore.
// It includes the envelope and a timestamp for ordering.
type storedMessage struct {
	QueuedAt time.Time        `firestore:"queued_at"`
	Envelope *storageEnvelope `firestore:"envelope"`
}

// EnvelopeToFirestoreRecord converts the Domain Object to the Storage DTO.
func EnvelopeToFirestoreRecord(envelope *secure.SecureEnvelope) (storedMessage, error) {
	if envelope == nil {
		return storedMessage{}, fmt.Errorf("envelope cannot be nil")
	}

	return storedMessage{
		QueuedAt: time.Now().UTC(),
		Envelope: &storageEnvelope{
			RecipientID:           envelope.RecipientID.String(),
			EncryptedData:         envelope.EncryptedData,
			EncryptedSymmetricKey: envelope.EncryptedSymmetricKey, // MAP IT
			Signature:             envelope.Signature,             // MAP IT
			Priority:              int(envelope.Priority),
			IsEphemeral:           envelope.IsEphemeral,
		},
	}, nil
}

// EnvelopeFromFirestoreRecord converts the Storage DTO back to the Domain Object.
func EnvelopeFromFirestoreRecord(sm storedMessage) (*secure.SecureEnvelope, error) {
	if sm.Envelope == nil {
		return nil, fmt.Errorf("stored message envelope is nil")
	}

	// MAP: DTO -> Domain
	recipientURN, err := urn.Parse(sm.Envelope.RecipientID)
	if err != nil {
		return nil, fmt.Errorf("failed to parse recipient URN from storage: %w", err)
	}

	return &secure.SecureEnvelope{
		RecipientID:           recipientURN,
		EncryptedData:         sm.Envelope.EncryptedData,
		EncryptedSymmetricKey: sm.Envelope.EncryptedSymmetricKey, // RESTORE IT
		Signature:             sm.Envelope.Signature,             // RESTORE IT
		Priority:              int32(sm.Envelope.Priority),
		IsEphemeral:           sm.Envelope.IsEphemeral,
	}, nil
}
