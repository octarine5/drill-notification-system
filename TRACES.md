# Notification System — Traces, Problems & Bug Fixes

## Build Trace Log

### Phase 1: Core Data Models & Storage (commit: 5d34e07)
**What was built:**
- 5 Pydantic models: Event, Notification, Subscription, DeliveryRecord, UserDevice
- 5 in-memory repositories with thread-safe operations
- Design evaluation document scoring the original whiteboard design 6/10

**Problems encountered:** None — clean build.

**Design decisions:**
- Used Pydantic `BaseModel` for validation + serialization instead of raw dataclasses
- Repository pattern with in-memory backing to allow swap to PostgreSQL/DynamoDB
- Thread-safe storage using `threading.Lock` for concurrent access safety
- Idempotency key auto-generated as `event_id:user_id:channel` in Notification model

---

### Phase 2: Event Ingestion & Publishing Pipeline (commit: b504c8e)
**What was built:**
- EventIngestionService: validates and persists events
- EventPublisher: partitioned queue with consistent-hash routing
- SubscriptionRouter: fan-out engine with hot-celebrity detection

**Problems encountered:** None — clean build.

**Design decisions:**
- Consistent hash partitioning by user_id gives per-user ordering guarantees (same as Kafka)
- Tiered fan-out threshold at 1000 subscribers — above this, logs warning for batch processing
- Priority mapping: security_alert=CRITICAL, payment_failed=HIGH, like=LOW
- Handler chain pattern: publisher → router → processor — each registers callbacks

**Potential bugs to watch:**
- `event_ingestion.py` has a circular import with `EventPublisher` — resolved with bottom-of-file import
- SubscriptionRouter.get_subscribers_for_event does a linear scan of target_user_ids — O(n*m) at scale, needs indexing

---

### Phase 3: Notification Processing Pipeline (commit: 15b46a7)
**What was built:**
- Token-bucket RateLimiter with per-user per-channel limits
- TTL-based Deduplicator with lazy cleanup
- NotificationAggregator for LOW-priority digest batching
- Heap-based PriorityQueueManager
- NotificationProcessor orchestrator

**Problems encountered:** None — clean build.

**Design decisions:**
- CRITICAL priority bypasses rate limits entirely (security alerts must always deliver)
- Rate limits per channel: push=30/min, SMS=5/min, email=10/min, websocket=60/min
- Dedup TTL = 1 hour; lazy cleanup triggered when cache exceeds 10K entries
- Aggregation threshold = 3 notifications before creating digest; 5-min flush window
- Priority queue uses Python heapq with sequence numbers for FIFO within same priority

**Known limitations:**
- Dedup cache is in-memory — lost on restart. Production needs Redis with TTL keys.
- Aggregator flush is manual (call `flush_all()`) — needs a periodic timer in production
- Rate limiter tokens start full — a burst on first connection could exceed desired rate

---

### Phase 4: Delivery Channels (commit: 595a5cb)
**What was built:**
- ChannelWorker abstract base class with DeliveryResult contract
- PushAdapter (APNs/FCM mock, 5% failure rate)
- SMSAdapter (Twilio/SNS mock, 3% failure rate)
- EmailAdapter (SES/SendGrid mock, 2% failure rate)
- WebSocketAdapter with connection tracking
- DeliveryManager with exponential backoff retry and dead-letter queue

**Problems encountered:** None — clean build.

**Design decisions:**
- Simulated failure rates for testing retry/DLQ behavior
- Exponential backoff: base=1s, max=60s, formula: min(1 * 2^(attempt-1), 60)
- Max 3 retry attempts before moving to DLQ
- WebSocket adapter tracks connections per user — returns failure for offline users
- DeliveryRecord tracks every attempt with latency measurement

**Known limitations:**
- Retry queue is sorted list, not a proper delay queue — O(n) for process_retries
- No circuit breaker for downstream provider outages (APNs down → keeps retrying)
- WebSocket connections stored as raw objects — production needs proper WS protocol handling

---

### Phase 5: Client-Side & Online/Offline (commit: bb37cbd)
**What was built:**
- HeartbeatService with configurable timeout (default 30s)
- ClientStatusTracker: 3-state model (ONLINE/BACKGROUNDED/OFFLINE)
- OfflineMessageStore with TTL (7 days) and per-user cap (500 messages)

**Problems encountered:** None — clean build.

**Design decisions:**
- Three-state client model: ONLINE (heartbeat + WS), BACKGROUNDED (heartbeat only), OFFLINE (neither)
- BACKGROUNDED users get push notifications; ONLINE users get WebSocket delivery
- OFFLINE users get both offline storage AND push delivery attempt
- Offline store drops oldest messages when per-user cap exceeded (500 max)
- Pull-based retrieval: user calls pull() on reconnect to get pending notifications

**Known limitations:**
- HeartbeatService uses monotonic time — not persisted across restarts
- No timezone-aware quiet hours enforcement yet (Subscription model has fields, not enforced)
- Offline store has no pagination — pull() returns up to `limit` and discards pulled messages

---

### Phase 6: Observability, Metrics & API (commit: fef4403)
**What was built:**
- MetricsCollector: pipeline-wide counters + latency percentiles (p50, p99)
- FastAPI REST API with 8 endpoints
- NotificationSystem: top-level orchestrator wiring all 15+ components

**API Endpoints:**
| Method | Path | Description |
|--------|------|-------------|
| POST | /events | Ingest an event |
| POST | /subscriptions | Create subscription |
| GET | /subscriptions/{user_id} | List user subscriptions |
| GET | /notifications/{user_id} | Get notification history |
| POST | /heartbeat | Record client heartbeat |
| GET | /offline/{user_id} | Pull offline messages |
| POST | /devices | Register device for push |
| GET | /metrics | Full pipeline metrics |
| GET | /health | Health check |

**Problems encountered:** None — clean build.

**Design decisions:**
- Global NotificationSystem instance in FastAPI — lazy initialization
- Latency samples capped at 10K entries to prevent memory growth
- Metrics exposed as JSON for easy consumption (Prometheus format would be production)

---

### Phase 7: Tests (27 passing)
**Test coverage:**
- `test_models.py` (6 tests): Model creation, idempotency keys, retry logic, subscriptions
- `test_storage.py` (4 tests): CRUD operations, routing queries, status tracking
- `test_processing.py` (8 tests): Rate limiting, dedup, aggregation, priority ordering
- `test_pipeline_integration.py` (6 tests): Full end-to-end pipeline flow

**Problems encountered:**
- Python 3.14 system installation lacked pydantic → resolved with venv
- `pytest-asyncio` requires `mode=strict` config or `@pytest.mark.asyncio` decorators → used decorators

---

## Architecture Trace (Data Flow)

```
Upstream Event
    │
    ▼
EventIngestionService.ingest()
    │ validate + persist to EventStore
    ▼
EventPublisher.publish()
    │ consistent-hash partition by user_id
    ▼
SubscriptionRouter.route()
    │ lookup subscriptions for (event_type, target_users)
    │ create Notification per (user, channel) pair
    ▼
NotificationProcessor.process()
    │
    ├─ Stage 1: Deduplicator.is_duplicate()
    │   └─ check idempotency_key (event_id:user_id:channel)
    │
    ├─ Stage 2: RateLimiter.check()
    │   └─ token bucket per (user_id, channel)
    │   └─ CRITICAL bypasses
    │
    ├─ Stage 3: NotificationAggregator
    │   └─ LOW priority → buffer → digest at threshold
    │
    └─ Stage 4: PriorityQueueManager.enqueue()
        └─ CRITICAL(0) > HIGH(1) > NORMAL(2) > LOW(3)
            │
            ▼
    DeliveryManager.deliver()
        │
        ├─ Check ClientStatusTracker
        │   ├─ OFFLINE → OfflineMessageStore.store()
        │   ├─ BACKGROUNDED → PushAdapter
        │   └─ ONLINE → WebSocketAdapter
        │
        ├─ Route to ChannelWorker
        │   ├─ PushAdapter (APNs/FCM)
        │   ├─ SMSAdapter (Twilio)
        │   ├─ EmailAdapter (SES)
        │   └─ WebSocketAdapter
        │
        ├─ On Success → DeliveryRecord(SUCCESS)
        │
        └─ On Failure
            ├─ can_retry? → exponential backoff → retry_queue
            └─ exhausted? → DLQ + DeliveryRecord(DLQ)
```

---

## Known Issues & Future Work

| # | Issue | Severity | Fix |
|---|-------|----------|-----|
| 1 | Circular import in event_ingestion.py | Low | Refactor to dependency injection |
| 2 | Linear scan in subscription routing | Medium | Add hash index on (event_type, user_id) |
| 3 | In-memory dedup lost on restart | High | Replace with Redis SET with TTL |
| 4 | No quiet hours enforcement | Medium | Add timezone check in processor before delivery |
| 5 | No circuit breaker for providers | Medium | Add circuit breaker pattern to ChannelWorker |
| 6 | Retry queue is unsorted list | Low | Use heapq sorted by retry_at timestamp |
| 7 | No notification templates | Medium | Add Jinja2 template engine for per-channel rendering |
| 8 | No multi-region support | High | Add region-aware routing and cross-region event sync |
| 9 | No batch fan-out for celebrities | High | Implement async batch processor for >1K fan-out |
| 10 | Metrics not persistent | Medium | Export to Prometheus/Datadog in production |

---

## File Structure

```
notification_system/
├── DESIGN_EVALUATION.md      # Staff-level critique of original design
├── IMPLEMENTATION_PLAN.md     # Phase-by-phase implementation plan
├── TRACES.md                  # This file — traces, problems, bug fixes
├── requirements.txt
├── src/
│   ├── models/               # Phase 1: Data models
│   │   ├── event.py          # Event + EventType enum
│   │   ├── notification.py   # Notification + Channel/Priority/Status enums
│   │   ├── subscription.py   # Subscription (user → event → channels)
│   │   ├── delivery.py       # DeliveryRecord + DeliveryStatus
│   │   └── user.py           # UserDevice + DeviceType
│   ├── storage/              # Phase 1: Repository pattern
│   │   └── repository.py     # In-memory stores (5 repositories)
│   ├── pipeline/             # Phase 2: Event pipeline
│   │   ├── event_ingestion.py
│   │   ├── event_publisher.py
│   │   └── subscription_router.py
│   ├── processing/           # Phase 3: Notification processing
│   │   ├── rate_limiter.py
│   │   ├── deduplicator.py
│   │   ├── aggregator.py
│   │   ├── priority_queue.py
│   │   └── notification_processor.py
│   ├── delivery/             # Phase 4: Channel delivery
│   │   ├── channel_worker.py
│   │   ├── push_adapter.py
│   │   ├── sms_adapter.py
│   │   ├── email_adapter.py
│   │   ├── websocket_adapter.py
│   │   └── delivery_manager.py
│   ├── client/               # Phase 5: Client-side
│   │   ├── heartbeat_service.py
│   │   ├── client_status_tracker.py
│   │   └── offline_store.py
│   ├── observability/        # Phase 6: Metrics
│   │   └── metrics.py
│   ├── api/                  # Phase 6: REST API
│   │   └── app.py
│   └── system.py             # Phase 6: System orchestrator
└── tests/                    # Phase 7: Tests (27 passing)
    ├── test_models.py
    ├── test_storage.py
    ├── test_processing.py
    └── test_pipeline_integration.py
```
