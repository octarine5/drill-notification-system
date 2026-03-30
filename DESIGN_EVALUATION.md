# Notification System — Design Evaluation (Senior/Staff Level)

## What the Diagram Shows

The design depicts a notification system with these components:
- **eventGenerator** → produces upstream events
- **event publisher** → publishes to a **subscriptionTable**
- **publisher queue** → feeds a **notification publishing stream**
- **eventType-NotificationMapping** + **notificationMedia** → maps events to notification channels
- **Publisher** → sends via **SDK API**
- **messageQueue** → buffers messages
- **event generation stream** → connects to **eventDB**
- **notification sender** section: App server, Web Framework API, OS system, Mobile OS, DeviceQueue
- **Client-side**: heartbeat, clientStatus, pulling message

### Non-Functional Requirements Stated
1. Millions of users, 2MM
2. 100 notifications × 10 × 2MM = 20M/second
3. (cut off)

### Functional Requirements Stated
1. Receive notifications for subscribed events
2. Configurable event-to-media/notification mapping
3. Message flow
4. Online and offline notification

---

## Evaluation: Strengths

| # | Strength | Why It Matters at Staff Level |
|---|----------|-------------------------------|
| 1 | **Event-driven architecture** with publisher/subscriber decoupling | Correct foundational pattern — enables independent scaling |
| 2 | **subscriptionTable** separating user preferences | Clean separation of concerns for routing |
| 3 | **eventType-NotificationMapping** | Shows awareness that events ≠ notifications; mapping layer is essential |
| 4 | **Online/offline distinction** with heartbeat + clientStatus | Demonstrates real-world delivery complexity awareness |
| 5 | **messageQueue before delivery** | Correct — buffers burst traffic and enables retry |
| 6 | **DeviceQueue** per-device fan-out | Shows understanding of mobile push delivery model |
| 7 | **Sharding by UUID / hot celebrity** callout | Awareness of data distribution problems |

---

## Evaluation: Gaps & Issues (Staff-Level Critique)

### Critical Gaps

| # | Gap | Impact | Recommended Fix |
|---|-----|--------|-----------------|
| 1 | **No idempotency / deduplication** | Users receive duplicate notifications on retry/failover | Add idempotency keys (eventId + userId + channel) with TTL-based dedup store (Redis) |
| 2 | **No delivery status tracking** | Can't answer "was notification X delivered?" — critical for debugging and SLA | Add delivery_status table: PENDING → SENT → DELIVERED → READ, with timestamps |
| 3 | **No retry / DLQ strategy** | Failed sends are silently lost | Exponential backoff retry with dead-letter queue; alert on DLQ depth |
| 4 | **No rate limiting design shown** | "rate limiting! spam" is mentioned but no mechanism drawn | Per-user rate limiter (token bucket) before publisher queue; aggregate rate limiter per channel |
| 5 | **Hot celebrity / fan-out problem underspecified** | A single event for a user with 10M followers = 10M queue entries | Use tiered fan-out: immediate for <1K followers, async batch for >1K; pre-computed recipient lists |
| 6 | **No notification priority / urgency model** | Security alerts treated same as marketing pushes | Priority enum (CRITICAL, HIGH, NORMAL, LOW) with separate queues and SLAs |
| 7 | **No user preference / quiet hours / DND** | Users get spammed at 3 AM | Preference service with timezone-aware scheduling |
| 8 | **No observability / metrics** | Can't monitor 20M/s pipeline health | Emit metrics at every stage: events_received, notifications_generated, delivery_attempted, delivery_succeeded, latency_p99 |

### Architectural Concerns

| # | Concern | Discussion |
|---|---------|------------|
| 1 | **Single publisher queue** is a bottleneck at 20M/s | Need partitioned queue (Kafka with N partitions, keyed by userId for ordering) |
| 2 | **eventDB write path** unclear | Is every event persisted synchronously? At 20M/s this needs write-optimized store (append-only log, time-series DB, or async persistence) |
| 3 | **Notification sender** mixes concerns | App server + Web Framework + OS + Mobile OS in one box — these are different delivery channels that should be separate workers with independent scaling |
| 4 | **"Pulling message"** for offline — polling vs push not resolved | Long-polling or WebSocket for near-real-time; batch pull for truly offline. Need to specify offline message TTL and storage limits |
| 5 | **No batch/digest aggregation** shown | "aggregate batch process" is mentioned but not designed — need aggregation window (e.g., 5 min) with merge logic |
| 6 | **Stream processing** mentioned but topology unclear | Is this Kafka Streams / Flink / custom? Need to specify exactly where stream processing sits and what transformations happen |
| 7 | **No multi-region / availability design** | At 2MM users, likely multi-region. No discussion of cross-region event routing or notification delivery locality |

### Data Model Gaps

- No schema for subscriptionTable (userId, eventType, channel, preferences?)
- No schema for eventType-NotificationMapping (template? localization?)
- No notification template system (how are messages rendered per channel?)

### Interview-Level Missing Discussions

1. **Consistency model**: At-least-once vs exactly-once delivery semantics
2. **Back-pressure handling**: What happens when downstream (APNs/FCM) is slow?
3. **Graceful degradation**: Which notifications can be dropped under load?
4. **Cost optimization**: Push notifications have per-message cost; batching strategy?
5. **Security**: Authentication for subscription APIs, encryption at rest/in transit
6. **Testing strategy**: How do you test a 20M/s pipeline? Shadow traffic? Load testing?

---

## Overall Score: 6/10

**Good foundation** — the event-driven architecture and key components are correctly identified. However, a staff-level answer needs deeper treatment of failure modes, scalability bottlenecks, delivery guarantees, and operational concerns. The design shows the happy path well but doesn't address what happens when things go wrong.

---

## Recommended Architecture (Staff-Level)

```
                                    ┌─────────────────┐
                                    │  Rate Limiter    │
                                    │  (per-user)      │
                                    └────────┬─────────┘
                                             │
Upstream ──► Event ──► Subscription ──► Fan-out ──► Priority ──► Channel
Events       Ingestion  Router           Service     Queues      Workers
             (Kafka)    (lookup +                    (Kafka      (Push/SMS/
                         filter)                     partitions)  Email/WS)
                │                          │              │
                ▼                          ▼              ▼
            Event Store              Dedup Cache     Delivery Status
            (append-only)            (Redis, TTL)    (DB + metrics)
                                                          │
                                                          ▼
                                                     DLQ + Retry
                                                     (exponential
                                                      backoff)
```
