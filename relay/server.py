import asyncio
import base64
import gzip
import hmac
import json
import logging
import os
import re
import threading
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import AsyncIterator, Optional

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, Response, StreamingResponse
from pymongo import ASCENDING, MongoClient, ReturnDocument
from pymongo.errors import PyMongoError

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("relay")

MAX_BYTES = 25 * 1024 * 1024
MAX_COMPRESSED_BYTES = 30 * 1024 * 1024
TTL = timedelta(days=1)
MAX_PER_POLL = 100
HEARTBEAT_SECONDS = 25
STREAM_QUEUE_MAX = 100

MAX_UPDATE_BYTES = 50 * 1024 * 1024
ROOM_CAP_BYTES = 200 * 1024 * 1024
MAX_UPDATES_PER_PAGE = 200
MAX_STREAMS_PER_ROOM = 10
ROOM_IDLE_GC = timedelta(days=2)

# Presence (online status lights). Ephemeral, in-memory, same pattern as
# the _streams / _room_streams dicts below — not durable, resets on
# restart, and only tracks a single relay process. Keyed by a
# caller-supplied display name, lowercased/trimmed; plugins can't see
# CardMirror's internal contact IDs, so name text is the only identity
# this has to work with.
PRESENCE_GREEN_SECONDS = 60           # heartbeat within this -> "online"
PRESENCE_YELLOW_SECONDS = 24 * 3600   # heartbeat within this -> "away"
PRESENCE_MAX_NAMES_PER_QUERY = 50
PRESENCE_ENTRY_GC = timedelta(days=30)  # drop entries untouched this long

MONGODB_URI = os.getenv("MONGODB_URI")
if not MONGODB_URI:
    raise RuntimeError("MONGODB_URI environment variable is required")

MONGODB_DB_NAME = os.getenv("MONGODB_DB_NAME", "cardmirror_relay")

_client = MongoClient(MONGODB_URI)
mongo_db = _client[MONGODB_DB_NAME]

messages_col = mongo_db["relay_messages"]
rooms_col = mongo_db["relay_rooms"]
room_updates_col = mongo_db["relay_room_updates"]
room_snapshots_col = mongo_db["relay_room_snapshots"]
counters_col = mongo_db["relay_counters"]


def _init_indexes() -> None:
    messages_col.create_index([("recipient_code", ASCENDING), ("created_at", ASCENDING)])
    messages_col.create_index("created_at", expireAfterSeconds=int(TTL.total_seconds()))
    room_updates_col.create_index([("room_id", ASCENDING), ("seq", ASCENDING)])
    rooms_col.create_index("last_activity")


def _next_seq() -> int:
    doc = counters_col.find_one_and_update(
        {"_id": "room_update_seq"},
        {"$inc": {"value": 1}},
        upsert=True,
        return_document=ReturnDocument.AFTER,
    )
    return int(doc["value"])


_streams: dict[str, set["asyncio.Queue[dict]"]] = {}
_loop: Optional[asyncio.AbstractEventLoop] = None


def _push_to_streams(recipient: str, message: dict) -> None:
    queues = _streams.get(recipient)
    if not queues:
        return
    for q in list(queues):
        try:
            q.put_nowait(message)
        except asyncio.QueueFull:
            pass


_room_streams: dict[str, dict["asyncio.Queue[dict]", Optional[str]]] = {}

_presence: dict[str, datetime] = {}  # normalized name -> last-seen (UTC)
_presence_lock = threading.Lock()

# Connection-based presence: piggybacks on the /relay/stream SSE connection
# that stock CardMirror already keeps open per recipient_code whenever
# "Enable collaboration" is on — no plugin needed on the broadcasting side.
# A live entry in _presence_conn_count means "currently connected" (green).
# _presence_last_seen is refreshed on connect, on every heartbeat tick, on
# every delivered message, and on disconnect, so it still gives a useful
# yellow/red falloff after the stream closes.
_presence_conn_count: dict[str, int] = {}
_presence_last_seen: dict[str, datetime] = {}


def _mark_code_connected(code: str) -> None:
    with _presence_lock:
        _presence_conn_count[code] = _presence_conn_count.get(code, 0) + 1
        _presence_last_seen[code] = datetime.utcnow()


def _mark_code_active(code: str) -> None:
    with _presence_lock:
        if code in _presence_last_seen or code in _presence_conn_count:
            _presence_last_seen[code] = datetime.utcnow()


def _mark_code_disconnected(code: str) -> None:
    with _presence_lock:
        count = _presence_conn_count.get(code, 0) - 1
        if count <= 0:
            _presence_conn_count.pop(code, None)
        else:
            _presence_conn_count[code] = count
        _presence_last_seen[code] = datetime.utcnow()


def _push_to_room(room_id: str, frame: dict, skip_sid: Optional[str] = None) -> None:
    queues = _room_streams.get(room_id)
    if not queues:
        return
    for q, sid in list(queues.items()):
        if skip_sid is not None and sid == skip_sid:
            continue
        try:
            q.put_nowait(frame)
        except asyncio.QueueFull:
            pass


def _sweep_rooms() -> None:
    idle_cutoff = datetime.utcnow() - ROOM_IDLE_GC
    idle_rooms = list(rooms_col.find({"last_activity": {"$lt": idle_cutoff}}))
    for room in idle_rooms:
        room_id = room["_id"]
        room_updates_col.delete_many({"room_id": room_id})
        room_snapshots_col.delete_many({"_id": room_id})
        if room.get("tombstoned"):
            rooms_col.delete_one({"_id": room_id})
        else:
            rooms_col.update_one(
                {"_id": room_id},
                {"$set": {"tombstoned": True, "bytes_used": 0}},
            )


def _sweep_presence() -> None:
    cutoff = datetime.utcnow() - PRESENCE_ENTRY_GC
    with _presence_lock:
        stale = [name for name, seen in _presence.items() if seen < cutoff]
        for name in stale:
            _presence.pop(name, None)
        # Only drop code-based entries that are both disconnected AND stale;
        # never drop one with an active connection count.
        stale_codes = [
            code
            for code, seen in _presence_last_seen.items()
            if seen < cutoff and _presence_conn_count.get(code, 0) <= 0
        ]
        for code in stale_codes:
            _presence_last_seen.pop(code, None)
            _presence_conn_count.pop(code, None)


def _sweeper_loop() -> None:
    while True:
        time.sleep(300)
        try:
            _sweep_rooms()
        except Exception as e:
            logger.warning("[relay] sweep error: %s", e)
        try:
            _sweep_presence()
        except Exception as e:
            logger.warning("[relay] presence sweep error: %s", e)


@asynccontextmanager
async def _lifespan(_app: FastAPI):
    global _loop
    _loop = asyncio.get_running_loop()
    _init_indexes()
    threading.Thread(target=_sweeper_loop, daemon=True).start()
    yield


app = FastAPI(title="CardMirror relay (MongoDB)", lifespan=_lifespan)

_cors = os.getenv("RELAY_CORS_ORIGINS", "*").strip()
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"] if _cors == "*" else [o.strip() for o in _cors.split(",") if o.strip()],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.exception_handler(PyMongoError)
async def _mongo_error(_request: Request, exc: PyMongoError) -> JSONResponse:
    logger.warning("[relay] mongo error: %s", exc)
    return JSONResponse({"detail": "relay busy, retry shortly"}, status_code=503)


_VER_RE = re.compile(r"^(\d+)\.(\d+)\.(\d+)(?:-([0-9A-Za-z.-]+))?$")
_PRE_RANK = {"alpha": 0, "beta": 1, "rc": 2}


def _parse_version(s: str):
    m = _VER_RE.match(s.strip())
    if not m:
        return None
    core = (int(m.group(1)), int(m.group(2)), int(m.group(3)))
    pre = m.group(4)
    if pre is None:
        return core + (1, 0, 0)
    parts = pre.split(".")
    rank = _PRE_RANK.get(parts[0].lower(), 1)
    num = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 0
    return core + (0, rank, num)


@app.middleware("http")
async def _min_version_gate(request, call_next):
    floor_s = os.getenv("RELAY_MIN_CLIENT_VERSION", "").strip()
    scope = os.getenv("RELAY_MIN_VERSION_SCOPE", "off").strip().lower()
    if floor_s and scope in ("rooms", "all"):
        path, method = request.url.path, request.method
        gated = path == "/relay/rooms" and method == "POST"
        if not gated and scope == "all":
            gated = (
                path.startswith("/relay/rooms/")
                or path == "/relay/messages"
                or path.startswith("/relay/messages/")
                or path == "/relay/stream"
            )
        if gated:
            floor = _parse_version(floor_s)
            if floor is not None:
                got = _parse_version(request.headers.get("x-cardmirror-version", ""))
                if got is None or got < floor:
                    return JSONResponse(
                        {"detail": {"error": "update-required", "minVersion": floor_s}},
                        status_code=426,
                    )
    return await call_next(request)


def require_relay_token(authorization: Optional[str] = Header(None)) -> None:
    expected = os.getenv("RELAY_TOKEN", "")
    if not expected:
        raise HTTPException(500, "RELAY_TOKEN not configured on server")
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(401, "Missing bearer token")
    if not hmac.compare_digest(authorization[len("Bearer "):], expected):
        raise HTTPException(401, "Invalid relay token")


def _epoch_ms(dt: datetime) -> int:
    return int(dt.replace(tzinfo=timezone.utc).timestamp() * 1000)


@app.get("/relay/health")
def relay_health() -> dict:
    return {"ok": True}


_DEFAULT_PLUGIN_ALLOWLIST = "shreerammodi/ebb,shreerammodi/cardmirror-ebb-plugin,jacobwilki01/cardmirror-flow-plugin,jokesterman4-byte/CardMind"


@app.get("/relay/plugin-allowlist")
def plugin_allowlist() -> dict:
    raw = os.getenv("RELAY_PLUGIN_ALLOWLIST", _DEFAULT_PLUGIN_ALLOWLIST)
    repos = sorted({r.strip().lower() for r in raw.split(",") if r.strip()})
    return {"schema": 1, "repos": repos}


async def _raw_body(request: Request) -> bytes:
    return await request.body()


@app.post("/relay/messages", status_code=202, dependencies=[Depends(require_relay_token)])
def post_message(
    raw: bytes = Depends(_raw_body),
    content_encoding: Optional[str] = Header(None),
) -> JSONResponse:
    if len(raw) > MAX_COMPRESSED_BYTES:
        raise HTTPException(413, "payload too large")

    if "gzip" in (content_encoding or "").lower():
        try:
            data = gzip.decompress(raw)
        except Exception:
            raise HTTPException(400, "invalid gzip body")
    else:
        data = raw

    if len(data) > MAX_BYTES:
        raise HTTPException(413, "payload too large")

    try:
        payload = json.loads(data) if data else {}
    except Exception:
        raise HTTPException(400, "invalid json")

    if not isinstance(payload, dict):
        raise HTTPException(400, "invalid payload")
    recipient = payload.get("recipientCode")
    if not isinstance(recipient, str) or not recipient:
        raise HTTPException(400, "missing recipientCode")

    msg_id = uuid.uuid4().hex
    created_at = datetime.utcnow()
    messages_col.insert_one(
        {
            "_id": msg_id,
            "recipient_code": recipient,
            "body": payload,
            "created_at": created_at,
        }
    )
    logger.info("[relay] POST recipient=%s… msgId=%s", recipient[:8], msg_id[:8])

    if _loop is not None:
        message = {**payload, "msgId": msg_id, "receivedAt": _epoch_ms(created_at)}
        _loop.call_soon_threadsafe(_push_to_streams, recipient, message)
    return JSONResponse({"msgId": msg_id}, status_code=202)


def maybe_gzip_json(request: Request, payload: dict) -> Response:
    body = json.dumps(payload, separators=(",", ":")).encode()
    accepts = "gzip" in request.headers.get("accept-encoding", "").lower()
    if accepts and len(body) > 500:
        return Response(
            gzip.compress(body, 6),
            media_type="application/json",
            headers={"Content-Encoding": "gzip", "Vary": "Accept-Encoding"},
        )
    return Response(body, media_type="application/json", headers={"Vary": "Accept-Encoding"})


@app.get("/relay/messages", dependencies=[Depends(require_relay_token)])
def get_messages(
    request: Request,
    recipient: str = Query(..., min_length=1),
) -> Response:
    cutoff = datetime.utcnow() - TTL
    cursor = (
        messages_col.find({"recipient_code": recipient, "created_at": {"$gte": cutoff}})
        .sort("created_at", ASCENDING)
        .limit(MAX_PER_POLL)
    )
    messages = [
        {**row["body"], "msgId": row["_id"], "receivedAt": _epoch_ms(row["created_at"])}
        for row in cursor
    ]
    return maybe_gzip_json(request, {"messages": messages})


@app.get("/relay/stream", dependencies=[Depends(require_relay_token)])
async def stream_messages(
    request: Request,
    recipient: str = Query(..., min_length=1),
) -> StreamingResponse:
    queue: "asyncio.Queue[dict]" = asyncio.Queue(maxsize=STREAM_QUEUE_MAX)
    _streams.setdefault(recipient, set()).add(queue)
    _mark_code_connected(recipient)

    async def gen() -> AsyncIterator[str]:
        try:
            yield "event: hello\ndata: {}\n\n"
            while True:
                if await request.is_disconnected():
                    return
                try:
                    message = await asyncio.wait_for(
                        queue.get(), timeout=HEARTBEAT_SECONDS
                    )
                    _mark_code_active(recipient)
                    yield f"data: {json.dumps(message, separators=(',', ':'))}\n\n"
                except asyncio.TimeoutError:
                    _mark_code_active(recipient)
                    yield ": hb\n\n"
        finally:
            peers = _streams.get(recipient)
            if peers is not None:
                peers.discard(queue)
                if not peers:
                    _streams.pop(recipient, None)
            _mark_code_disconnected(recipient)

    return StreamingResponse(
        gen(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.delete(
    "/relay/messages/{msg_id}",
    status_code=204,
    dependencies=[Depends(require_relay_token)],
)
def delete_message(msg_id: str) -> Response:
    messages_col.delete_one({"_id": msg_id})
    return Response(status_code=204)


def _normalize_presence_name(name: str) -> str:
    return " ".join(name.strip().lower().split())


def _presence_status(seen: Optional[datetime]) -> Optional[str]:
    if seen is None:
        return None
    age = (datetime.utcnow() - seen).total_seconds()
    if age < PRESENCE_GREEN_SECONDS:
        return "green"
    if age < PRESENCE_YELLOW_SECONDS:
        return "yellow"
    return "red"


@app.post(
    "/relay/presence/heartbeat",
    status_code=202,
    dependencies=[Depends(require_relay_token)],
)
async def post_presence_heartbeat(request: Request) -> JSONResponse:
    raw = await request.body()
    try:
        payload = json.loads(raw) if raw else {}
    except Exception:
        raise HTTPException(400, "invalid json")
    name = payload.get("name") if isinstance(payload, dict) else None
    if not isinstance(name, str) or not name.strip():
        raise HTTPException(400, "missing name")
    key = _normalize_presence_name(name)
    if not key or len(key) > 128:
        raise HTTPException(400, "invalid name")
    with _presence_lock:
        _presence[key] = datetime.utcnow()
    return JSONResponse({}, status_code=202)


@app.get("/relay/presence", dependencies=[Depends(require_relay_token)])
def get_presence(
    names: str = Query(..., min_length=1),
) -> JSONResponse:
    requested = [
        _normalize_presence_name(n) for n in names.split(",") if n.strip()
    ]
    requested = requested[:PRESENCE_MAX_NAMES_PER_QUERY]
    with _presence_lock:
        snapshot = {name: _presence.get(name) for name in requested}
    results: dict[str, dict] = {}
    for name, seen in snapshot.items():
        status = _presence_status(seen)
        if status is None:
            continue  # no record at all: omit, so the plugin adds no dot
        results[name] = {
            "status": status,
            "lastSeenMs": _epoch_ms(seen),
        }
    return JSONResponse({"results": results}, status_code=200)


def _presence_by_code_status(code: str) -> Optional[dict]:
    with _presence_lock:
        count = _presence_conn_count.get(code, 0)
        seen = _presence_last_seen.get(code)
    if count > 0:
        return {"status": "green", "lastSeenMs": _epoch_ms(datetime.utcnow())}
    if seen is None:
        return None
    age = (datetime.utcnow() - seen).total_seconds()
    status = "yellow" if age < PRESENCE_YELLOW_SECONDS else "red"
    return {"status": status, "lastSeenMs": _epoch_ms(seen)}


@app.get("/relay/presence-by-code", dependencies=[Depends(require_relay_token)])
def get_presence_by_code(
    codes: str = Query(..., min_length=1),
) -> JSONResponse:
    """Presence derived from the existing /relay/stream connection that
    stock CardMirror already opens per recipient_code when collaboration
    is enabled — no plugin required on the broadcasting side. 'codes' is
    each contact's recipient/pairing code, comma-separated."""
    requested = [c.strip() for c in codes.split(",") if c.strip()]
    requested = requested[:PRESENCE_MAX_NAMES_PER_QUERY]
    results: dict[str, dict] = {}
    for code in requested:
        r = _presence_by_code_status(code)
        if r is not None:
            results[code] = r
    return JSONResponse({"results": results}, status_code=200)


def _room_or_error(room_id: str) -> dict:
    room = rooms_col.find_one({"_id": room_id})
    if room is None:
        raise HTTPException(404, "no such room")
    if room.get("tombstoned"):
        raise HTTPException(410, "session ended")
    return room


def _room_last_seq(room_id: str) -> int:
    last_update = room_updates_col.find_one({"room_id": room_id}, sort=[("seq", -1)])
    if last_update is not None:
        return int(last_update["seq"])
    snap = room_snapshots_col.find_one({"_id": room_id})
    return int(snap["covers_through_seq"]) if snap is not None else 0


@app.post("/relay/rooms", status_code=201, dependencies=[Depends(require_relay_token)])
def create_room() -> JSONResponse:
    room_id = uuid.uuid4().hex
    now = datetime.utcnow()
    rooms_col.insert_one(
        {
            "_id": room_id,
            "created_at": now,
            "last_activity": now,
            "bytes_used": 0,
            "tombstoned": False,
        }
    )
    logger.info("[relay] room created %s…", room_id[:8])
    return JSONResponse({"roomId": room_id}, status_code=201)


@app.post(
    "/relay/rooms/{room_id}/updates",
    status_code=202,
    dependencies=[Depends(require_relay_token)],
)
def post_room_update(room_id: str, raw: bytes = Depends(_raw_body)) -> JSONResponse:
    if not raw:
        raise HTTPException(400, "empty update")
    if len(raw) > MAX_UPDATE_BYTES:
        raise HTTPException(413, "update too large")
    room = _room_or_error(room_id)
    if room["bytes_used"] + len(raw) > ROOM_CAP_BYTES:
        raise HTTPException(413, "room storage cap reached")
    b64 = base64.b64encode(raw).decode("ascii")
    seq = _next_seq()
    now = datetime.utcnow()
    room_updates_col.insert_one(
        {"room_id": room_id, "seq": seq, "blob": b64, "created_at": now}
    )
    rooms_col.update_one(
        {"_id": room_id},
        {"$inc": {"bytes_used": len(raw)}, "$set": {"last_activity": now}},
    )
    if _loop is not None:
        _loop.call_soon_threadsafe(
            _push_to_room,
            room_id,
            {"t": "u", "seq": seq, "blob": b64},
        )
    return JSONResponse({"seq": seq}, status_code=202)


@app.get("/relay/rooms/{room_id}/updates", dependencies=[Depends(require_relay_token)])
def get_room_updates(
    request: Request,
    room_id: str,
    after: int = Query(0, ge=0),
    have_snap: Optional[int] = Query(None, alias="haveSnap", ge=0),
) -> Response:
    _room_or_error(room_id)
    out: dict = {}
    snap = room_snapshots_col.find_one({"_id": room_id})
    floor = after
    if snap is not None and after < snap["covers_through_seq"]:
        if have_snap is not None and have_snap == int(snap["covers_through_seq"]):
            out["snapshotUnchanged"] = True
            out["snapshotCovers"] = int(snap["covers_through_seq"])
        else:
            out["snapshot"] = {
                "blob": snap["blob"],
                "coversThroughSeq": int(snap["covers_through_seq"]),
            }
        floor = int(snap["covers_through_seq"])
    cursor = (
        room_updates_col.find({"room_id": room_id, "seq": {"$gt": floor}})
        .sort("seq", ASCENDING)
        .limit(MAX_UPDATES_PER_PAGE)
    )
    rows = list(cursor)
    out["snapCovers"] = int(snap["covers_through_seq"]) if snap is not None else 0
    out["updates"] = [{"seq": int(r["seq"]), "blob": r["blob"]} for r in rows]
    out["more"] = len(rows) == MAX_UPDATES_PER_PAGE
    out["lastSeq"] = int(rows[-1]["seq"]) if rows else floor
    return maybe_gzip_json(request, out)


@app.post(
    "/relay/rooms/{room_id}/snapshot",
    status_code=204,
    dependencies=[Depends(require_relay_token)],
)
def post_room_snapshot(room_id: str, raw: bytes = Depends(_raw_body)) -> Response:
    try:
        payload = json.loads(raw)
        blob = payload["blob"]
        covers = int(payload["coversThroughSeq"])
        if not isinstance(blob, str) or not blob or covers < 0:
            raise ValueError
    except Exception:
        raise HTTPException(400, "expected {blob, coversThroughSeq}")
    if len(blob) > MAX_UPDATE_BYTES * 8:
        raise HTTPException(413, "snapshot too large")
    room = _room_or_error(room_id)
    existing = room_snapshots_col.find_one({"_id": room_id})
    if existing is not None and covers <= existing["covers_through_seq"]:
        return Response(status_code=204)
    now = datetime.utcnow()
    room_snapshots_col.update_one(
        {"_id": room_id},
        {"$set": {"blob": blob, "covers_through_seq": covers, "created_at": now}},
        upsert=True,
    )
    room_updates_col.delete_many({"room_id": room_id, "seq": {"$lte": covers}})
    remaining_bytes = sum(
        len(r["blob"])
        for r in room_updates_col.find({"room_id": room_id}, {"blob": 1})
    )
    rooms_col.update_one(
        {"_id": room_id},
        {"$set": {"bytes_used": remaining_bytes + len(blob), "last_activity": now}},
    )
    return Response(status_code=204)


@app.post(
    "/relay/rooms/{room_id}/presence",
    status_code=202,
    dependencies=[Depends(require_relay_token)],
)
async def post_room_presence(
    room_id: str,
    request: Request,
    sender: Optional[str] = Query(None, alias="from", max_length=64),
) -> JSONResponse:
    raw = await request.body()
    if not raw:
        raise HTTPException(400, "empty presence")
    if len(raw) > 64 * 1024:
        raise HTTPException(413, "presence too large")
    b64 = base64.b64encode(raw).decode("ascii")
    _push_to_room(room_id, {"t": "p", "blob": b64}, skip_sid=sender)
    return JSONResponse({}, status_code=202)


@app.get("/relay/rooms/{room_id}/stream", dependencies=[Depends(require_relay_token)])
async def stream_room(
    request: Request,
    room_id: str,
    sid: Optional[str] = Query(None, max_length=64),
) -> StreamingResponse:
    room = rooms_col.find_one({"_id": room_id})
    if room is None:
        raise HTTPException(404, "no such room")
    if room.get("tombstoned"):
        raise HTTPException(410, "session ended")
    open_count = len(_room_streams.get(room_id, {}))
    if open_count >= MAX_STREAMS_PER_ROOM:
        raise HTTPException(409, "room is full")
    last_seq = _room_last_seq(room_id)
    rooms_col.update_one(
        {"_id": room_id},
        {"$set": {"last_activity": datetime.utcnow()}},
    )

    queue: "asyncio.Queue[dict]" = asyncio.Queue(maxsize=STREAM_QUEUE_MAX)
    _room_streams.setdefault(room_id, {})[queue] = sid

    async def gen() -> AsyncIterator[str]:
        try:
            yield f'event: hello\ndata: {{"lastSeq":{last_seq}}}\n\n'
            while True:
                if await request.is_disconnected():
                    return
                try:
                    frame = await asyncio.wait_for(
                        queue.get(),
                        timeout=HEARTBEAT_SECONDS,
                    )
                    yield f"data: {json.dumps(frame, separators=(',', ':'))}\n\n"
                    if frame.get("t") == "end":
                        return
                except asyncio.TimeoutError:
                    yield ": hb\n\n"
        finally:
            peers = _room_streams.get(room_id)
            if peers is not None:
                peers.pop(queue, None)
                if not peers:
                    _room_streams.pop(room_id, None)

    return StreamingResponse(
        gen(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.delete(
    "/relay/rooms/{room_id}",
    status_code=204,
    dependencies=[Depends(require_relay_token)],
)
def delete_room(room_id: str) -> Response:
    room = rooms_col.find_one({"_id": room_id})
    if room is None:
        raise HTTPException(404, "no such room")
    if not room.get("tombstoned"):
        now = datetime.utcnow()
        rooms_col.update_one(
            {"_id": room_id},
            {"$set": {"tombstoned": True, "bytes_used": 0, "last_activity": now}},
        )
        room_updates_col.delete_many({"room_id": room_id})
        room_snapshots_col.delete_many({"_id": room_id})
        if _loop is not None:
            _loop.call_soon_threadsafe(_push_to_room, room_id, {"t": "end"})
    return Response(status_code=204)
