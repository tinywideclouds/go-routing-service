# 📋 Service Requirements: Routing Service

**Service**: `go-routing-service`
**Domain**: Secure Messaging / Delivery
**Version**: 1.1 (Stabilization Phase)

## L1: Business & High-Level Requirements
* **R1.1 Secure Routing**: The service must route encrypted messages between users without ever having access to the message content or keys ("Sealed Sender").
* **R1.2 Reliable Delivery**: Messages must eventually reach the recipient, regardless of whether they are currently online or offline.
* **R1.3 Real-Time Responsiveness**: Online users must receive messages via the Hot Path (Redis) to minimize latency (<200ms).
* **R1.4 Scalability**: The architecture must support horizontal scaling of ingestion and delivery nodes independently.

## L2: Functional & System Requirements

### Ingestion & Processing
* **R2.1 Unified Ingestion**: All messages (REST API or Pub/Sub) must enter through a common pipeline (`RoutingProcessor`).
* **R2.2 Prioritization**: The system must respect the `Priority` field. High Priority (>=5) messages trigger notifications even if the user is seemingly online.
* **R2.3 Smart Routing**:
    * **Online**: Route to **Hot Queue** (Redis) + Poke.
    * **Offline**: Route to **Cold Queue** (Firestore) + Push Notification.

### Storage & Queues
* **R2.4 Tiered Storage**:
    * **Hot Queue**: Ephemeral, low-latency (Redis). Stores recent messages for active sessions.
    * **Cold Queue**: Durable, high-latency (Firestore). Stores history and offline messages.
* **R2.5 Migration**: When a user disconnects or session times out, all non-ephemeral messages in the Hot Queue must be atomically moved to the Cold Queue.

### Delivery (Poke-then-Pull)
* **R2.6 Signal Bridge**: The service must bridge stateless Pub/Sub "Poke" events to stateful WebSocket connections.
* **R2.7 Client Pull**: Clients retrieve messages via `GET /api/messages`.

## L3: Technical Implementation Specifications

### ID Stability & Data Integrity
* **R3.1 Definitive ID**: The `RoutingProcessor` generates the UUID. This ID **must** persist unchanged across all tiers.
* **R3.2 Facade Pattern**: Storage adapters must use DTOs (e.g., `storageEnvelope`) to flatten complex types (`urn.URN`) into primitives (`string`) for storage, preventing leaky abstractions.
* **R3.3 ProtoJSON**: All JSON interactions must use the Protobuf-compliant mapping (camelCase, Base64 for bytes).

### Message Retrieval Strategy
* **R3.4 Tiered Priority (The "Hot First" Rule)**:
    * `RetrieveBatch` must return messages from the **Hot Queue** *before* messages from the **Cold Queue**, regardless of timestamps.
    * *Rationale*: Real-time signals (e.g., "Stop Typing") must be processed before historical context.
* **R3.5 FIFO within Tiers**: Within a single tier (Hot or Cold), messages must be ordered by `QueuedAt` (Oldest First).

### Lifecycle & Cleanliness
* **R3.6 Ephemeral Drop**: Messages with `IsEphemeral: true` must strictly be dropped during Hot-to-Cold migration.
* **R3.7 Dead Code**: Unused adapters (e.g., `DeviceTokenFetcher`) must be deprecated or removed to reduce maintenance surface.