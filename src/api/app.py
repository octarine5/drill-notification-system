"""FastAPI application — REST API for the notification system."""

from __future__ import annotations

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from src.system import NotificationSystem

app = FastAPI(title="Notification System", version="1.0.0")

# Global system instance (initialized on startup)
system: NotificationSystem | None = None


def get_system() -> NotificationSystem:
    global system
    if system is None:
        from src.system import NotificationSystem
        system = NotificationSystem()
    return system


# --- Request / Response models ---

class IngestEventRequest(BaseModel):
    event_type: str
    source_service: str
    user_id: str
    target_user_ids: list[str] = []
    payload: dict = {}


class SubscribeRequest(BaseModel):
    user_id: str
    event_type: str
    channels: list[str]


class HeartbeatRequest(BaseModel):
    user_id: str


class RegisterDeviceRequest(BaseModel):
    user_id: str
    device_type: str
    push_token: str


# --- Endpoints ---

@app.post("/events")
async def ingest_event(req: IngestEventRequest):
    from src.models.event import Event, EventType
    try:
        event = Event(
            event_type=EventType(req.event_type),
            source_service=req.source_service,
            user_id=req.user_id,
            target_user_ids=req.target_user_ids,
            payload=req.payload,
        )
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))

    sys = get_system()
    result = await sys.ingest_event(event)
    return {"event_id": result.event_id, "status": "accepted"}


@app.post("/subscriptions")
async def subscribe(req: SubscribeRequest):
    from src.models.event import EventType
    from src.models.notification import NotificationChannel
    from src.models.subscription import Subscription

    try:
        sub = Subscription(
            user_id=req.user_id,
            event_type=EventType(req.event_type),
            channels=[NotificationChannel(c) for c in req.channels],
        )
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))

    sys = get_system()
    sys.subscription_store.save(sub)
    return {"subscription_id": sub.subscription_id, "status": "created"}


@app.get("/subscriptions/{user_id}")
async def get_subscriptions(user_id: str):
    sys = get_system()
    subs = sys.subscription_store.get_by_user(user_id)
    return {"subscriptions": [s.model_dump() for s in subs]}


@app.get("/notifications/{user_id}")
async def get_notifications(user_id: str, limit: int = 50):
    sys = get_system()
    notifs = sys.notification_store.get_by_user(user_id, limit=limit)
    return {"notifications": [n.model_dump() for n in notifs]}


@app.post("/heartbeat")
async def heartbeat(req: HeartbeatRequest):
    sys = get_system()
    sys.heartbeat_service.record_heartbeat(req.user_id)
    return {"status": "ok"}


@app.get("/offline/{user_id}")
async def pull_offline(user_id: str, limit: int = 50):
    sys = get_system()
    messages = sys.offline_store.pull(user_id, limit=limit)
    return {"messages": [m.model_dump() for m in messages], "count": len(messages)}


@app.get("/metrics")
async def metrics():
    sys = get_system()
    return sys.get_full_metrics()


@app.get("/health")
async def health():
    return {"status": "healthy"}


@app.post("/devices")
async def register_device(req: RegisterDeviceRequest):
    from src.models.user import UserDevice, DeviceType
    try:
        device = UserDevice(
            user_id=req.user_id,
            device_type=DeviceType(req.device_type),
            push_token=req.push_token,
        )
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))

    sys = get_system()
    sys.device_store.save(device)
    return {"device_id": device.device_id, "status": "registered"}
