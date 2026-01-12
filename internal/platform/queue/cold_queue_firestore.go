// --- File: internal/platform/queue/cold_queue_firestore.go ---
package queue

import (
	"context"
	"fmt"
	"log/slog"

	"cloud.google.com/go/firestore"
	"github.com/tinywideclouds/go-routing-service/internal/queue"

	"github.com/tinywideclouds/go-platform/pkg/net/v1"
	"github.com/tinywideclouds/go-platform/pkg/routing/v1"
	"github.com/tinywideclouds/go-platform/pkg/secure/v1"
)

// FirestoreColdQueue implements the queue.ColdQueue interface using Google Cloud Firestore.
type FirestoreColdQueue struct {
	client         *firestore.Client
	logger         *slog.Logger
	collectionName string
}

func NewFirestoreColdQueue(client *firestore.Client, collectionName string, logger *slog.Logger) (queue.ColdQueue, error) {
	if client == nil {
		return nil, fmt.Errorf("firestore client cannot be nil")
	}
	if collectionName == "" {
		return nil, fmt.Errorf("collectionName cannot be empty")
	}
	return &FirestoreColdQueue{
		client:         client,
		logger:         logger.With("component", "firestore_cold_queue", "collection", collectionName),
		collectionName: collectionName,
	}, nil
}

// Enqueue adds a message to the cold queue.
// IT USES THE MAPPER: Domain Object -> Storage DTO (snake_case)
func (s *FirestoreColdQueue) Enqueue(ctx context.Context, messageID string, envelope *secure.SecureEnvelope) error {
	if envelope == nil {
		return fmt.Errorf("envelope cannot be nil")
	}

	userURN := envelope.RecipientID
	log := s.logger.With("user", userURN.String(), "msg_id", messageID)

	// [CORRECT USAGE]: Use the mapper to convert to the storage format.
	// This ensures 'EncryptedSymmetricKey' and 'Signature' are populated in the struct
	// that Firestore saves, preventing data loss.
	storedMsg, err := EnvelopeToFirestoreRecord(envelope)
	if err != nil {
		log.Error("Failed to map envelope for cold storage", "err", err)
		return fmt.Errorf("failed to map envelope: %w", err)
	}

	collectionRef := s.messagesCollection(userURN)

	// Save the mapped 'storedMsg' (which contains snake_case tags)
	_, err = collectionRef.Doc(messageID).Set(ctx, storedMsg)
	if err != nil {
		log.Error("Failed to enqueue cold message", "err", err)
		return fmt.Errorf("failed to enqueue cold message: %w", err)
	}

	return nil
}

// RetrieveBatch fetches up to 'count' messages for a user.
// IT USES THE MAPPER: Storage DTO (snake_case) -> Domain Object
func (s *FirestoreColdQueue) RetrieveBatch(ctx context.Context, userURN urn.URN, count int) ([]*routing.QueuedMessage, error) {
	log := s.logger.With("user", userURN.String(), "count", count)

	// Query order by arrival time (using the field defined in storedMessage)
	query := s.messagesCollection(userURN).OrderBy("queued_at", firestore.Asc).Limit(count)

	docSnaps, err := query.Documents(ctx).GetAll()
	if err != nil {
		log.Error("Failed to retrieve cold batch", "err", err)
		return nil, fmt.Errorf("failed to retrieve cold batch: %w", err)
	}

	return s.messages(docSnaps)
}

// messages helper function to decode documents using the mapper.
func (s *FirestoreColdQueue) messages(docSnaps []*firestore.DocumentSnapshot) ([]*routing.QueuedMessage, error) {
	if len(docSnaps) == 0 {
		return []*routing.QueuedMessage{}, nil
	}

	queuedMessages := make([]*routing.QueuedMessage, 0, len(docSnaps))

	for _, doc := range docSnaps {
		var storedMsg storedMessage

		// [CORRECT USAGE]: Read into the Mapper Struct.
		// Firestore will look for "encrypted_symmetric_key" etc. based on the tags in firestore_mapper.go
		if err := doc.DataTo(&storedMsg); err != nil {
			s.logger.Error("Failed to unmarshal stored cold message", "err", err, "doc_id", doc.Ref.ID)
			continue
		}

		// [CORRECT USAGE]: Convert back to Domain Object.
		envelope, err := EnvelopeFromFirestoreRecord(storedMsg)
		if err != nil {
			s.logger.Error("Failed to map storage record to envelope", "err", err, "doc_id", doc.Ref.ID)
			// We skip invalid messages rather than crashing the batch
			continue
		}

		queuedMessages = append(queuedMessages, &routing.QueuedMessage{
			ID:       doc.Ref.ID,
			Envelope: envelope,
		})
	}

	return queuedMessages, nil
}

func (s *FirestoreColdQueue) Acknowledge(ctx context.Context, userURN urn.URN, messageIDs []string) error {
	if len(messageIDs) == 0 {
		return nil
	}

	log := s.logger.With("user", userURN.String())
	collectionRef := s.messagesCollection(userURN)

	bulkWriter := s.client.BulkWriter(ctx)
	var firstErr error

	for _, id := range messageIDs {
		_, err := bulkWriter.Delete(collectionRef.Doc(id))
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			log.Error("Failed to queue delete op", "msg_id", id, "err", err)
		}
	}

	bulkWriter.End()
	if firstErr != nil {
		return fmt.Errorf("errors occurred during acknowledge: %w", firstErr)
	}

	return nil
}

func (s *FirestoreColdQueue) messagesCollection(userURN urn.URN) *firestore.CollectionRef {
	return s.client.Collection(s.collectionName).Doc(userURN.String()).Collection("messages")
}
