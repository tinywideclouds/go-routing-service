// --- File: internal/platform/queue/hot_queue_firestore.go ---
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

// FirestoreHotQueue implements queue.HotQueue with Priority Bands.
type FirestoreHotQueue struct {
	client             *firestore.Client
	logger             *slog.Logger
	mainCollectionName string
	// Implicitly derived name for High Priority: {mainCollectionName}_high
	pendingCollectionName string
}

func NewFirestoreHotQueue(client *firestore.Client, mainCollection, pendingCollection string, logger *slog.Logger) (queue.HotQueue, error) {
	if client == nil || mainCollection == "" || pendingCollection == "" {
		return nil, fmt.Errorf("invalid arguments")
	}
	return &FirestoreHotQueue{
		client:                client,
		logger:                logger.With("component", "firestore_hot_queue"),
		mainCollectionName:    mainCollection,
		pendingCollectionName: pendingCollection,
	}, nil
}

func (s *FirestoreHotQueue) Enqueue(ctx context.Context, messageID string, envelope *secure.SecureEnvelope) error {
	if messageID == "" {
		return fmt.Errorf("messageID cannot be empty")
	}

	log := s.logger.With("user", envelope.RecipientID.String(), "msg_id", messageID)
	var collectionRef *firestore.CollectionRef

	// 1. Determine Target Band
	if envelope.Priority >= 5 {
		collectionRef = s.highCollection(envelope.RecipientID)
		log.Debug("Enqueuing to HIGH priority collection")
	} else {
		collectionRef = s.mainCollection(envelope.RecipientID)
		log.Debug("Enqueuing to STANDARD priority collection")
	}

	// [CRITICAL] MAP: Domain -> Storage DTO
	// This ensures we write snake_case fields defined in firestore_mapper.go
	storedMsg, err := EnvelopeToFirestoreRecord(envelope)
	if err != nil {
		return fmt.Errorf("failed to map envelope: %w", err)
	}

	docRef := collectionRef.Doc(messageID)
	_, err = docRef.Set(ctx, storedMsg)
	if err != nil {
		log.Error("Failed to enqueue message", "err", err)
		return err
	}
	return nil
}

func (s *FirestoreHotQueue) RetrieveBatch(ctx context.Context, userURN urn.URN, limit int) ([]*routing.QueuedMessage, error) {
	highCollectionRef := s.highCollection(userURN)
	mainCollectionRef := s.mainCollection(userURN)
	pendingCollectionRef := s.pendingCollection(userURN)

	queuedMessages := make([]*routing.QueuedMessage, 0, limit)
	log := s.logger.With("user", userURN.String())

	err := s.client.RunTransaction(ctx, func(ctx context.Context, tx *firestore.Transaction) error {
		// 1. Query High Priority
		highQuery := highCollectionRef.OrderBy("queued_at", firestore.Asc).Limit(limit)
		highDocs, err := tx.Documents(highQuery).GetAll()
		if err != nil {
			return err
		}

		// 2. Query Standard Priority (if needed)
		remainingLimit := limit - len(highDocs)
		var stdDocs []*firestore.DocumentSnapshot

		if remainingLimit > 0 {
			stdQuery := mainCollectionRef.OrderBy("queued_at", firestore.Asc).Limit(remainingLimit)
			stdDocs, err = tx.Documents(stdQuery).GetAll()
			if err != nil {
				return err
			}
		}

		// 3. Process & Move ALL found docs to Pending
		allDocs := append(highDocs, stdDocs...)
		if len(allDocs) == 0 {
			return nil // Empty
		}

		queuedMessages = make([]*routing.QueuedMessage, 0, len(allDocs))

		for _, doc := range allDocs {
			var storedMsg storedMessage
			// [CRITICAL] Read using Mapper Struct
			if err := doc.DataTo(&storedMsg); err != nil {
				log.Error("Failed to decode message", "id", doc.Ref.ID, "err", err)
				continue
			}

			// [CRITICAL] MAP: Storage DTO -> Domain
			nativeEnv, err := EnvelopeFromFirestoreRecord(storedMsg)
			if err != nil {
				log.Error("Failed to map storage record to envelope", "err", err, "id", doc.Ref.ID)
				continue
			}

			queuedMessages = append(queuedMessages, &routing.QueuedMessage{
				ID:       doc.Ref.ID,
				Envelope: nativeEnv,
			})

			// Move to Pending
			pendingDocRef := pendingCollectionRef.Doc(doc.Ref.ID)
			// Writes the SAME storedMsg (snake_case) to Pending
			if err := tx.Create(pendingDocRef, storedMsg); err != nil {
				return err
			}
			if err := tx.Delete(doc.Ref); err != nil {
				return err
			}
		}
		return nil
	})

	if err != nil {
		log.Error("Failed to retrieve batch transaction", "err", err)
		return nil, err
	}

	return queuedMessages, nil
}

func (s *FirestoreHotQueue) Acknowledge(ctx context.Context, userURN urn.URN, messageIDs []string) error {
	// Acknowledge deletes from the Pending collection
	return s.deleteDocsFromCollection(ctx, s.pendingCollection(userURN), messageIDs, s.logger)
}

func (s *FirestoreHotQueue) MigrateToCold(ctx context.Context, userURN urn.URN, destination queue.ColdQueue) error {
	log := s.logger.With("user", userURN.String())
	log.Info("Starting hot-to-cold migration")

	// 1. Migrate Pending
	if _, err := s.migrateCollection(ctx, s.pendingCollection(userURN), destination, log); err != nil {
		return err
	}
	// 2. Migrate High Priority
	if _, err := s.migrateCollection(ctx, s.highCollection(userURN), destination, log); err != nil {
		return err
	}
	// 3. Migrate Standard Priority
	if _, err := s.migrateCollection(ctx, s.mainCollection(userURN), destination, log); err != nil {
		return err
	}

	log.Info("Migration complete")
	return nil
}

// --- Private Helpers ---

func (s *FirestoreHotQueue) mainCollection(urn urn.URN) *firestore.CollectionRef {
	return s.client.Collection(s.mainCollectionName).Doc(urn.String()).Collection("messages")
}

func (s *FirestoreHotQueue) highCollection(urn urn.URN) *firestore.CollectionRef {
	return s.client.Collection(s.mainCollectionName + "_high").Doc(urn.String()).Collection("messages")
}

func (s *FirestoreHotQueue) pendingCollection(urn urn.URN) *firestore.CollectionRef {
	return s.client.Collection(s.pendingCollectionName).Doc(urn.String()).Collection("messages")
}

func (s *FirestoreHotQueue) deleteDocsFromCollection(ctx context.Context, collectionRef *firestore.CollectionRef, docIDs []string, _ *slog.Logger) error {
	if len(docIDs) == 0 {
		return nil
	}
	bulkWriter := s.client.BulkWriter(ctx)
	var firstErr error
	for _, msgID := range docIDs {
		if _, err := bulkWriter.Delete(collectionRef.Doc(msgID)); err != nil {
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	bulkWriter.End()
	return firstErr
}

func (s *FirestoreHotQueue) migrateCollection(ctx context.Context, collectionRef *firestore.CollectionRef, destination queue.ColdQueue, log *slog.Logger) (int, error) {
	query := collectionRef.OrderBy("queued_at", firestore.Asc)
	docSnaps, err := query.Documents(ctx).GetAll()
	if err != nil || len(docSnaps) == 0 {
		return 0, err
	}

	var docIDsToDelete []string
	var count int

	for _, doc := range docSnaps {
		var storedMsg storedMessage
		// [CRITICAL] Read from Hot Queue using Mapper Struct (snake_case)
		if err := doc.DataTo(&storedMsg); err != nil {
			log.Error("Migration: Failed to decode message", "id", doc.Ref.ID, "err", err)
			continue
		}

		// [CRITICAL] Convert to Domain Object
		// If storedMsg has data, nativeEnv will have data.
		nativeEnv, err := EnvelopeFromFirestoreRecord(storedMsg)
		if err != nil {
			log.Error("Migration: Failed to map storage record", "id", doc.Ref.ID, "err", err)
			continue
		}

		docIDsToDelete = append(docIDsToDelete, doc.Ref.ID)

		if !nativeEnv.IsEphemeral {
			// Enqueue to Cold Queue.
			// Destination is responsible for mapping Domain -> Storage (snake_case)
			if err := destination.Enqueue(ctx, doc.Ref.ID, nativeEnv); err != nil {
				log.Error("Failed to migrate message to cold queue", "msg_id", doc.Ref.ID, "err", err)
				// Important: We return error here so we DON'T delete the message from Hot Queue if migration fails.
				return count, err
			}
			count++
		}
	}

	if len(docIDsToDelete) > 0 {
		s.deleteDocsFromCollection(ctx, collectionRef, docIDsToDelete, log)
	}
	return count, nil
}
