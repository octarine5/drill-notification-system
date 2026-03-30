# Notification System — Implementation Plan

## Tech Stack
- **Language**: Python 3.11+
- **Queue/Streaming**: Kafka (simulated with in-memory for demo, interfaces ready for real Kafka)
- **Cache/Dedup**: Redis interface (simulated)
- **Database**: SQLite for demo, PostgreSQL-ready models
- **API**: FastAPI
- **Push Delivery**: APNs/FCM/SMS/Email adapters (interface + mock implementations)

## Phase 1: Core Data Models & Storage
- Event, Notification, Subscription, DeliveryStatus models
- Database layer (repository pattern)
- Configuration schemas

## Phase 2: Event Ingestion & Publishing
- Event ingestion API
- Event publisher with partitioned queue interface
- Subscription router (fan-out logic)

## Phase 3: Notification Processing Pipeline
- EventType → Notification mapping
- Priority queue system (CRITICAL/HIGH/NORMAL/LOW)
- Rate limiter (token bucket per-user)
- Deduplication (idempotency key cache)
- Batch/digest aggregation

## Phase 4: Delivery Channels
- Channel worker interface
- Push notification adapter (APNs/FCM mock)
- SMS adapter (mock)
- Email adapter (mock)
- WebSocket adapter (online delivery)
- Delivery status tracking + retry with exponential backoff
- Dead-letter queue

## Phase 5: Client-Side & Online/Offline
- Heartbeat service
- Client status tracker
- Offline message store + pull API
- WebSocket connection manager

## Phase 6: Observability & Operational
- Metrics collection at every pipeline stage
- Health check endpoints
- API endpoints (subscription management, notification history)

## Phase 7: Tests & Documentation
- Unit tests for core logic
- Integration tests for pipeline flow
- API documentation
