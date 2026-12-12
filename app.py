import asyncio
import os
import sqlite3
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import httpx
from fastapi import FastAPI, HTTPException, Response
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel

JELLYFIN_URL = os.environ["JELLYFIN_URL"].rstrip("/")
JELLYFIN_API_KEY = os.environ["JELLYFIN_API_KEY"]
DB_PATH = Path(os.getenv("COWATCH_DB_PATH", "/data/cowatch.db"))
USERS_CACHE_TTL_SECONDS = float(os.getenv("USERS_CACHE_TTL_SECONDS", "30"))
SYNC_INTERVAL_SECONDS = float(os.getenv("SYNC_INTERVAL_SECONDS", "4"))
COMPLETION_RATIO = float(os.getenv("COMPLETION_RATIO", "0.90"))
MIN_RESUME_TICKS = int(os.getenv("MIN_RESUME_TICKS", str(5 * 10_000_000)))  # 5 seconds

_users_cache: dict[str, Any] = {"expires_at": 0.0, "users": []}
_users_lock = asyncio.Lock()
_db_lock = asyncio.Lock()


def jellyfin_headers() -> dict[str, str]:
    return {
        "Authorization": (
            'MediaBrowser Client="JellyfinCoWatch", Device="DockerHost", '
            f'DeviceId="jellyfin-cowatch", Version="1.4.0", Token="{JELLYFIN_API_KEY}"'
        ),
        "Accept": "application/json",
        "Content-Type": "application/json",
    }


def init_db() -> None:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS active_watchers (
                session_key TEXT NOT NULL,
                item_id TEXT NOT NULL,
                user_id TEXT NOT NULL,
                user_name TEXT NOT NULL,
                last_position_ticks INTEGER NOT NULL DEFAULT 0,
                runtime_ticks INTEGER NOT NULL DEFAULT 0,
                completed INTEGER NOT NULL DEFAULT 0,
                recovered INTEGER NOT NULL DEFAULT 0,
                updated_at REAL NOT NULL,
                PRIMARY KEY (session_key, item_id, user_id)
            )
            """
        )
        # Migrate existing tables created before `recovered` column existed
        cols = {
            row[1] for row in conn.execute("PRAGMA table_info(active_watchers)").fetchall()
        }
        if "recovered" not in cols:
            conn.execute(
                "ALTER TABLE active_watchers ADD COLUMN recovered INTEGER NOT NULL DEFAULT 0"
            )

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS pending_syncs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id TEXT NOT NULL,
                item_id TEXT NOT NULL,
                position_ticks INTEGER NOT NULL,
                played INTEGER NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                last_error TEXT,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        conn.commit()


async def db_upsert_watcher(
    session_key: str,
    item_id: str,
    user_id: str,
    user_name: str,
    position_ticks: int = 0,
    runtime_ticks: int = 0,
    completed: bool = False,
) -> None:
    now = time.time()
    async with _db_lock:
        with sqlite3.connect(DB_PATH) as conn:
            conn.execute(
                """
                INSERT INTO active_watchers (
                    session_key, item_id, user_id, user_name,
                    last_position_ticks, runtime_ticks, completed, recovered, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?)
                ON CONFLICT(session_key, item_id, user_id) DO UPDATE SET
                    user_name = excluded.user_name,
                    last_position_ticks = MAX(active_watchers.last_position_ticks, excluded.last_position_ticks),
                    runtime_ticks = CASE WHEN excluded.runtime_ticks > 0 THEN excluded.runtime_ticks ELSE active_watchers.runtime_ticks END,
                    completed = MAX(active_watchers.completed, excluded.completed),
                    recovered = 0,
                    updated_at = excluded.updated_at
                """,
                (
                    session_key,
                    item_id,
                    user_id,
                    user_name,
                    max(0, position_ticks),
                    max(0, runtime_ticks),
                    1 if completed else 0,
                    now,
                ),
            )
            conn.commit()


async def db_remove_watcher(session_key: str, item_id: str, user_id: str) -> None:
    async with _db_lock:
        with sqlite3.connect(DB_PATH) as conn:
            conn.execute(
                "DELETE FROM active_watchers WHERE session_key = ? AND item_id = ? AND user_id = ?",
                (session_key, item_id, user_id),
            )
            conn.commit()


async def db_update_watcher_progress(
    session_key: str,
    item_id: str,
    user_id: str,
    position_ticks: int,
    runtime_ticks: int,
    completed: bool,
) -> None:
    now = time.time()
    async with _db_lock:
        with sqlite3.connect(DB_PATH) as conn:
            conn.execute(
                """
                UPDATE active_watchers
                SET last_position_ticks = ?,
                    runtime_ticks = ?,
                    completed = ?,
                    updated_at = ?
                WHERE session_key = ? AND item_id = ? AND user_id = ?
                """,
                (
                    max(0, position_ticks),
                    max(0, runtime_ticks),
                    1 if completed else 0,
                    now,
                    session_key,
                    item_id,
                    user_id,
                ),
            )
            conn.commit()


async def db_mark_watcher_recovered(session_key: str, item_id: str, user_id: str) -> None:
    async with _db_lock:
        with sqlite3.connect(DB_PATH) as conn:
            conn.execute(
                """
                UPDATE active_watchers
                SET recovered = 1, updated_at = ?
                WHERE session_key = ? AND item_id = ? AND user_id = ?
                """,
                (time.time(), session_key, item_id, user_id),
            )
            conn.commit()


async def db_get_watchers(item_id: str | None = None) -> list[dict[str, Any]]:
    async with _db_lock:
        with sqlite3.connect(DB_PATH) as conn:
            conn.row_factory = sqlite3.Row
            if item_id:
                rows = conn.execute(
                    "SELECT * FROM active_watchers WHERE item_id = ?",
                    (item_id,),
                ).fetchall()
            else:
                rows = conn.execute("SELECT * FROM active_watchers").fetchall()
            return [dict(r) for r in rows]


async def db_enqueue_sync(user_id: str, item_id: str, position_ticks: int, played: bool) -> None:
    now = time.time()
    pos = 0 if played else max(0, position_ticks)
    played_int = 1 if played else 0
    async with _db_lock:
        with sqlite3.connect(DB_PATH) as conn:
            existing = conn.execute(
                """
                SELECT id FROM pending_syncs
                WHERE user_id = ? AND item_id = ? AND attempts = 0
                ORDER BY id DESC LIMIT 1
                """,
                (user_id, item_id),
            ).fetchone()
            if existing:
                conn.execute(
                    """
                    UPDATE pending_syncs
                    SET position_ticks = ?, played = ?, updated_at = ?
                    WHERE id = ?
                    """,
                    (pos, played_int, now, existing[0]),
                )
            else:
                conn.execute(
                    """
                    INSERT INTO pending_syncs (
                        user_id, item_id, position_ticks, played, attempts, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, 0, ?, ?)
                    """,
                    (user_id, item_id, pos, played_int, now, now),
                )
            conn.commit()


async def db_pending_count() -> int:
    async with _db_lock:
        with sqlite3.connect(DB_PATH) as conn:
            row = conn.execute("SELECT COUNT(*) FROM pending_syncs").fetchone()
            return int(row[0]) if row else 0


async def push_userdata_to_jellyfin(
    client: httpx.AsyncClient,
    user_id: str,
    item_id: str,
    position_ticks: int,
    played: bool,
) -> None:
    effective_pos = 0 if played else max(0, position_ticks)
    url = f"{JELLYFIN_URL}/UserItems/{item_id}/UserData"
    payload = {
        "PlaybackPositionTicks": effective_pos,
        "Played": played,
    }
    resp = await client.post(
        url,
        params={"userId": user_id},
        headers=jellyfin_headers(),
        json=payload,
    )
    if resp.status_code >= 400:
        raise httpx.HTTPStatusError(
            f"Jellyfin returned {resp.status_code}: {resp.text}",
            request=resp.request,
            response=resp,
        )


async def sync_or_queue_userdata(
    client: httpx.AsyncClient,
    user_id: str,
    item_id: str,
    position_ticks: int,
    played: bool,
) -> bool:
    try:
        await push_userdata_to_jellyfin(client, user_id, item_id, position_ticks, played)
        return True
    except httpx.HTTPError:
        await db_enqueue_sync(user_id, item_id, position_ticks, played)
        return False


async def flush_pending_syncs(client: httpx.AsyncClient) -> int:
    flushed = 0
    async with _db_lock:
        with sqlite3.connect(DB_PATH) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                "SELECT * FROM pending_syncs ORDER BY id ASC LIMIT 100"
            ).fetchall()
            batch = [dict(r) for r in rows]

    for entry in batch:
        try:
            await push_userdata_to_jellyfin(
                client,
                entry["user_id"],
                entry["item_id"],
                int(entry["position_ticks"]),
                bool(entry["played"]),
            )
            async with _db_lock:
                with sqlite3.connect(DB_PATH) as conn:
                    conn.execute("DELETE FROM pending_syncs WHERE id = ?", (entry["id"],))
                    conn.commit()
            flushed += 1
        except httpx.HTTPError as exc:
            async with _db_lock:
                with sqlite3.connect(DB_PATH) as conn:
                    conn.execute(
                        """
                        UPDATE pending_syncs
                        SET attempts = attempts + 1,
                            last_error = ?,
                            updated_at = ?
                        WHERE id = ?
                        """,
                        (str(exc)[:240], time.time(), entry["id"]),
                    )
                    conn.commit()
            break
    return flushed


async def recover_saved_progress(
    client: httpx.AsyncClient,
    item_id: str | None = None,
    only_unrecovered: bool = False,
) -> dict[str, Any]:
    flushed = await flush_pending_syncs(client)
    watchers = await db_get_watchers(item_id=item_id)

    replayed = 0
    queued = 0

    for w in watchers:
        if only_unrecovered and w.get("recovered"):
            continue
        pos = int(w.get("last_position_ticks") or 0)
        played = bool(w.get("completed"))
        if not played and pos < MIN_RESUME_TICKS:
            continue

        pushed = await sync_or_queue_userdata(
            client=client,
            user_id=w["user_id"],
            item_id=w["item_id"],
            position_ticks=0 if played else pos,
            played=played,
        )
        if pushed:
            replayed += 1
            await db_mark_watcher_recovered(w["session_key"], w["item_id"], w["user_id"])
        else:
            queued += 1

    return {
        "flushed_pending": flushed,
        "replayed_watchers": replayed,
        "queued_for_retry": queued,
        "remaining_queue": await db_pending_count(),
    }


def compute_completion(position_ticks: int, runtime_ticks: int) -> tuple[int, bool]:
    pos = max(0, position_ticks)
    if runtime_ticks > 0 and (pos / runtime_ticks) >= COMPLETION_RATIO:
        return 0, True
    if pos < MIN_RESUME_TICKS:
        return 0, False
    return pos, False


async def run_sync_tick(client: httpx.AsyncClient) -> list[dict[str, Any]]:
    # 1. Flush any queued writes from prior crashes/outages first
    await flush_pending_syncs(client)

    # 2. Fetch live sessions
    resp = await client.get(f"{JELLYFIN_URL}/Sessions", headers=jellyfin_headers())
    resp.raise_for_status()
    sessions_raw: list[dict[str, Any]] = resp.json()

    active_sessions: list[dict[str, Any]] = []
    live_by_key: dict[str, dict[str, Any]] = {}

    for s in sessions_raw:
        now_playing = s.get("NowPlayingItem")
        if not now_playing or not now_playing.get("Id"):
            continue

        play_state = s.get("PlayState") or {}
        pos_ticks = int(play_state.get("PositionTicks") or 0)
        runtime_ticks = int(now_playing.get("RunTimeTicks") or 0)
        progress_pct = round((pos_ticks / runtime_ticks) * 100) if runtime_ticks > 0 else 0

        item_type = now_playing.get("Type", "")
        name = now_playing.get("Name", "Unknown Title")
        if item_type == "Episode":
            series = now_playing.get("SeriesName")
            season = now_playing.get("ParentIndexNumber")
            episode = now_playing.get("IndexNumber")
            tag = (
                f"S{season:02d}E{episode:02d}"
                if isinstance(season, int) and isinstance(episode, int)
                else ""
            )
            title = " — ".join([p for p in (series, tag, name) if p])
        else:
            year = now_playing.get("ProductionYear")
            title = f"{name} ({year})" if year else name

        session_id = s.get("Id") or s.get("DeviceName") or "session"
        item_id = now_playing["Id"]
        key = f"{session_id}:{item_id}"

        entry = {
            "session_key": key,
            "session_id": session_id,
            "device_name": s.get("DeviceName", "Unknown Device"),
            "client_name": s.get("Client", ""),
            "host_user_id": s.get("UserId", ""),
            "host_user": s.get("UserName", "Unknown"),
            "is_paused": bool(play_state.get("IsPaused", False)),
            "position_ticks": pos_ticks,
            "runtime_ticks": runtime_ticks,
            "progress_pct": min(max(progress_pct, 0), 100),
            "item": {
                "id": item_id,
                "title": title,
                "type": item_type or "Media",
            },
        }
        active_sessions.append(entry)
        live_by_key[key] = entry

    # 3. Mirror live positions or auto-recover if a session vanished after a crash/stop
    all_watchers = await db_get_watchers()
    for w in all_watchers:
        w_key = f"{w['session_key']}:{w['item_id']}"
        live = live_by_key.get(w_key)
        if live:
            new_pos, is_done = compute_completion(live["position_ticks"], live["runtime_ticks"])
            await db_update_watcher_progress(
                session_key=w["session_key"],
                item_id=w["item_id"],
                user_id=w["user_id"],
                position_ticks=new_pos,
                runtime_ticks=live["runtime_ticks"],
                completed=is_done or bool(w["completed"]),
            )
            await sync_or_queue_userdata(
                client=client,
                user_id=w["user_id"],
                item_id=w["item_id"],
                position_ticks=new_pos,
                played=is_done,
            )
        elif not w.get("recovered"):
            saved_pos = int(w.get("last_position_ticks") or 0)
            is_done = bool(w.get("completed"))
            if is_done or saved_pos >= MIN_RESUME_TICKS:
                pushed = await sync_or_queue_userdata(
                    client=client,
                    user_id=w["user_id"],
                    item_id=w["item_id"],
                    position_ticks=0 if is_done else saved_pos,
                    played=is_done,
                )
                if pushed:
                    await db_mark_watcher_recovered(w["session_key"], w["item_id"], w["user_id"])

    return active_sessions


async def background_sync_loop(app: FastAPI) -> None:
    while True:
        await asyncio.sleep(SYNC_INTERVAL_SECONDS)
        client: httpx.AsyncClient | None = getattr(app.state, "http", None)
        if client is None:
            continue
        try:
            await run_sync_tick(client)
        except httpx.HTTPError:
            pass
        except asyncio.CancelledError:
            raise
        except Exception:
            pass


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    limits = httpx.Limits(max_connections=20, max_keepalive_connections=10)
    async with httpx.AsyncClient(timeout=6.0, limits=limits) as client:
        app.state.http = client
        # Automatically recover saved progress & flush queued writes on boot
        try:
            await recover_saved_progress(client, only_unrecovered=False)
        except Exception:
            pass
        task = asyncio.create_task(background_sync_loop(app))
        try:
            yield
        finally:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass


app = FastAPI(title="Jellyfin Co-Watch Logger", lifespan=lifespan)


def get_client() -> httpx.AsyncClient:
    client = getattr(app.state, "http", None)
    if client is None:
        raise RuntimeError("HTTP client not initialized")
    return client


async def fetch_users(client: httpx.AsyncClient, force_refresh: bool = False) -> list[dict[str, Any]]:
    now = time.monotonic()
    if not force_refresh and now < _users_cache["expires_at"] and _users_cache["users"]:
        return _users_cache["users"]

    async with _users_lock:
        now = time.monotonic()
        if not force_refresh and now < _users_cache["expires_at"] and _users_cache["users"]:
            return _users_cache["users"]

        resp = await client.get(f"{JELLYFIN_URL}/Users", headers=jellyfin_headers())
        resp.raise_for_status()
        raw_users: list[dict[str, Any]] = resp.json()

        users: list[dict[str, Any]] = []
        for u in raw_users:
            user_id = u.get("Id")
            if not user_id:
                continue
            tag = u.get("PrimaryImageTag") or ""
            has_avatar = bool(tag)
            users.append(
                {
                    "id": user_id,
                    "name": u.get("Name", "User"),
                    "has_avatar": has_avatar,
                    "avatar_url": f"/api/avatar/{user_id}?v={tag}" if has_avatar else None,
                }
            )
        users.sort(key=lambda x: x["name"].lower())
        _users_cache["users"] = users
        _users_cache["expires_at"] = now + USERS_CACHE_TTL_SECONDS
        return users


async def fetch_item_states_for_users(
    client: httpx.AsyncClient, item_id: str, users: list[dict[str, Any]]
) -> dict[str, dict[str, Any]]:
    async def check_one(user: dict[str, Any]) -> tuple[str, dict[str, Any]]:
        uid = user["id"]
        url = f"{JELLYFIN_URL}/UserItems/{item_id}/UserData"
        try:
            resp = await client.get(url, params={"userId": uid}, headers=jellyfin_headers())
            if resp.status_code == 200:
                data = resp.json()
                return uid, {
                    "played": bool(data.get("Played", False)),
                    "position_ticks": int(data.get("PlaybackPositionTicks") or 0),
                }
        except httpx.HTTPError:
            pass
        return uid, {"played": False, "position_ticks": 0}

    pairs = await asyncio.gather(*(check_one(u) for u in users))
    return dict(pairs)


class CheckInRequest(BaseModel):
    session_key: str
    item_id: str
    user_id: str
    user_name: str
    checked_in: bool
    position_ticks: int = 0
    runtime_ticks: int = 0


class RecoverRequest(BaseModel):
    item_id: str | None = None


@app.get("/healthz")
async def healthz() -> dict[str, Any]:
    return {"ok": True, "queued_syncs": await db_pending_count()}


@app.get("/manifest.json")
async def manifest() -> JSONResponse:
    return JSONResponse(
        {
            "name": "Jellyfin Co-Watch",
            "short_name": "Co-Watch",
            "start_url": "/",
            "display": "standalone",
            "background_color": "#0f1115",
            "theme_color": "#0f1115",
            "icons": [
                {
                    "src": "/icon.svg",
                    "sizes": "any",
                    "type": "image/svg+xml",
                    "purpose": "any",
                }
            ],
        },
        headers={"Cache-Control": "public, max-age=86400"},
    )


@app.get("/icon.svg")
async def icon_svg() -> Response:
    svg = """<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 128 128">
  <rect width="128" height="128" rx="28" fill="#181b22"/>
  <circle cx="48" cy="52" r="14" fill="#00a4dc"/>
  <circle cx="80" cy="52" r="14" fill="#56ccf2"/>
  <path d="M24 94c0-13 11-22 24-22s24 9 24 22H24zm36 0c0-10 8-17 20-17s24 7 24 17H60z" fill="#e5e7eb"/>
</svg>"""
    return Response(
        content=svg,
        media_type="image/svg+xml",
        headers={"Cache-Control": "public, max-age=86400"},
    )


@app.post("/api/recover")
async def api_recover(payload: RecoverRequest | None = None) -> dict[str, Any]:
    client = get_client()
    target_item = payload.item_id if payload else None
    try:
        summary = await recover_saved_progress(client, item_id=target_item, only_unrecovered=False)
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Recovery failed: {exc}") from exc
    return {"ok": True, **summary}


@app.get("/api/state")
async def api_state(item_id: str | None = None) -> dict[str, Any]:
    client = get_client()
    try:
        users = await fetch_users(client)
        sessions = await run_sync_tick(client)
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail=f"Jellyfin unreachable: {exc}") from exc

    target_item_id = item_id or (sessions[0]["item"]["id"] if sessions else None)
    watchers = await db_get_watchers(item_id=target_item_id) if target_item_id else []
    item_states = (
        await fetch_item_states_for_users(client, target_item_id, users)
        if target_item_id and users
        else {}
    )

    return {
        "users": users,
        "sessions": sessions,
        "active_item_id": target_item_id,
        "checked_in_user_ids": [w["user_id"] for w in watchers],
        "watchers": watchers,
        "item_states": item_states,
        "queued_syncs": await db_pending_count(),
    }


@app.get("/api/avatar/{user_id}")
async def user_avatar(user_id: str, v: str | None = None) -> Response:
    client = get_client()
    url = f"{JELLYFIN_URL}/Users/{user_id}/Images/Primary"
    resp = await client.get(url, headers=jellyfin_headers())
    if resp.status_code == 404:
        raise HTTPException(status_code=404, detail="No avatar set")
    if resp.status_code >= 400:
        raise HTTPException(status_code=resp.status_code, detail="Failed to fetch avatar")

    content_type = resp.headers.get("content-type", "image/jpeg")
    cache_hdr = "public, max-age=86400, immutable" if v else "public, max-age=3600"
    return Response(
        content=resp.content,
        media_type=content_type,
        headers={"Cache-Control": cache_hdr},
    )


@app.post("/api/checkin")
async def checkin_user(payload: CheckInRequest) -> dict[str, Any]:
    client = get_client()
    if payload.checked_in:
        pos, done = compute_completion(payload.position_ticks, payload.runtime_ticks)
        await db_upsert_watcher(
            session_key=payload.session_key,
            item_id=payload.item_id,
            user_id=payload.user_id,
            user_name=payload.user_name,
            position_ticks=pos,
            runtime_ticks=payload.runtime_ticks,
            completed=done,
        )
        synced = await sync_or_queue_userdata(
            client=client,
            user_id=payload.user_id,
            item_id=payload.item_id,
            position_ticks=pos,
            played=done,
        )
        return {"ok": True, "checked_in": True, "synced": synced, "position_ticks": pos, "played": done}

    watchers = await db_get_watchers(item_id=payload.item_id)
    saved = next((w for w in watchers if w["user_id"] == payload.user_id), None)
    freeze_pos = int(saved["last_position_ticks"]) if saved else max(0, payload.position_ticks)
    await db_remove_watcher(payload.session_key, payload.item_id, payload.user_id)
    if freeze_pos >= MIN_RESUME_TICKS:
        await sync_or_queue_userdata(
            client=client,
            user_id=payload.user_id,
            item_id=payload.item_id,
            position_ticks=freeze_pos,
            played=False,
        )
    return {"ok": True, "checked_in": False, "frozen_position_ticks": freeze_pos}


@app.get("/", response_class=HTMLResponse)
async def index() -> str:
    return """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1, maximum-scale=1" />
  <meta name="theme-color" content="#0f1115" />
  <link rel="manifest" href="/manifest.json" />
  <link rel="icon" type="image/svg+xml" href="/icon.svg" />
  <title>Jellyfin Co-Watch</title>
  <style>
    :root {
      --bg: #0f1115;
      --card: #181b22;
      --card-2: #202530;
      --text: #f3f4f6;
      --muted: #9ca3af;
      --accent: #00a4dc;
      --ok: #16a34a;
      --border: #2b303c;
    }
    * { box-sizing: border-box; -webkit-tap-highlight-color: transparent; }
    body {
      margin: 0;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      background: var(--bg);
      color: var(--text);
      padding: 16px;
    }
    .wrap { max-width: 540px; margin: 0 auto; }
    .top-bar { display: flex; justify-content: space-between; align-items: center; gap: 10px; }
    h1 { font-size: 1.25rem; margin: 0 0 4px; }
    .sub { color: var(--muted); font-size: 0.83rem; margin-bottom: 14px; }
    .section-row {
      display: flex;
      justify-content: space-between;
      align-items: center;
      margin: 14px 0 8px;
      gap: 8px;
    }
    .section-label {
      font-size: 0.78rem;
      font-weight: 700;
      letter-spacing: 0.04em;
      text-transform: uppercase;
      color: var(--muted);
    }
    .action-btn {
      background: var(--card-2);
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 6px 10px;
      font-size: 0.78rem;
      font-weight: 600;
      cursor: pointer;
    }
    .action-btn:active { transform: scale(0.97); }
    .session-list { display: flex; flex-direction: column; gap: 8px; }
    .session-opt {
      text-align: left;
      width: 100%;
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 12px 14px;
      color: var(--text);
      cursor: pointer;
    }
    .session-opt.active {
      border-color: var(--accent);
      background: rgba(0, 164, 220, 0.12);
    }
    .session-top {
      display: flex;
      justify-content: space-between;
      gap: 8px;
      font-size: 0.82rem;
      color: #56ccf2;
      font-weight: 600;
    }
    .session-title { font-size: 0.98rem; font-weight: 700; margin-top: 4px; }
    .session-meta { font-size: 0.78rem; color: var(--muted); margin-top: 3px; }
    .card {
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 14px;
      padding: 16px;
      margin-top: 12px;
    }
    .bar-bg {
      height: 6px;
      background: var(--card-2);
      border-radius: 999px;
      overflow: hidden;
      margin: 10px 0 14px;
    }
    .bar-fill { height: 100%; background: var(--accent); transition: width 0.35s ease; }
    .grid { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 10px; }
    button.user-btn {
      display: flex;
      align-items: center;
      gap: 10px;
      width: 100%;
      padding: 10px 12px;
      font-size: 0.92rem;
      font-weight: 600;
      color: var(--text);
      background: var(--card-2);
      border: 1px solid var(--border);
      border-radius: 12px;
      cursor: pointer;
      text-align: left;
    }
    button.user-btn.checked-in {
      background: rgba(0, 164, 220, 0.18);
      border-color: var(--accent);
      color: #bae6fd;
    }
    button.user-btn.played {
      background: rgba(22, 163, 74, 0.2);
      border-color: var(--ok);
      color: #86efac;
    }
    .avatar, .avatar-fallback {
      width: 36px;
      height: 36px;
      border-radius: 999px;
      flex-shrink: 0;
    }
    .avatar { object-fit: cover; background: #2e3545; }
    .avatar-fallback {
      display: flex;
      align-items: center;
      justify-content: center;
      font-weight: 700;
      font-size: 0.9rem;
      background: #2e3545;
      color: #e5e7eb;
    }
    .user-info { min-width: 0; flex: 1; }
    .user-name { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
    .user-sub { font-size: 0.72rem; opacity: 0.85; margin-top: 1px; }
    .empty { text-align: center; color: var(--muted); padding: 26px 12px; }
    .status { font-size: 0.8rem; color: var(--muted); margin-top: 10px; min-height: 1.1em; }
  </style>
</head>
<body>
  <div class="wrap">
    <div class="top-bar">
      <h1>Couch Co-Watch</h1>
      <button type="button" class="action-btn" id="recoverBtn">Recover Saved</button>
    </div>
    <div class="sub" id="conn">Connecting to Jellyfin...</div>
    <div id="app"></div>
  </div>

  <script>
    let selectedSessionKey = null;
    let lastState = null;
    let statusMessage = "";
    const busyUsers = new Set();

    function formatTimeFromTicks(ticks) {
      if (!ticks || ticks <= 0) return "";
      const sec = Math.floor(ticks / 10000000);
      const h = Math.floor(sec / 3600);
      const m = Math.floor((sec % 3600) / 60);
      const s = sec % 60;
      if (h > 0) return `${h}:${String(m).padStart(2, "0")}:${String(s).padStart(2, "0")}`;
      return `${m}:${String(s).padStart(2, "0")}`;
    }

    function getSelectedSession(sessions) {
      if (!sessions.length) return null;
      const keys = sessions.map(s => s.session_key);
      if (!selectedSessionKey || !keys.includes(selectedSessionKey)) {
        selectedSessionKey = keys[0];
      }
      return sessions.find(s => s.session_key === selectedSessionKey) || sessions[0];
    }

    async function runManualRecover() {
      const btn = document.getElementById("recoverBtn");
      btn.disabled = true;
      try {
        const currentSession = lastState && Array.isArray(lastState.sessions)
          ? getSelectedSession(lastState.sessions)
          : null;
        const body = currentSession ? { item_id: currentSession.item.id } : {};
        const res = await fetch("/api/recover", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(body)
        });
        if (!res.ok) throw new Error(await res.text());
        const out = await res.json();
        statusMessage = `Recovered: ${out.replayed_watchers} watcher(s), flushed ${out.flushed_pending} queued sync(s)`;
        await poll();
      } catch (err) {
        statusMessage = `Recover failed: ${err.message}`;
        if (lastState) render(lastState);
      } finally {
        btn.disabled = false;
      }
    }

    async function toggleCheckIn(user, session, currentlyCheckedIn) {
      const busyKey = `${session.item.id}:${user.id}`;
      if (busyUsers.has(busyKey)) return;
      busyUsers.add(busyKey);

      const nextCheckedIn = !currentlyCheckedIn;
      try {
        const res = await fetch("/api/checkin", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            session_key: session.session_key,
            item_id: session.item.id,
            user_id: user.id,
            user_name: user.name,
            checked_in: nextCheckedIn,
            position_ticks: session.position_ticks || 0,
            runtime_ticks: session.runtime_ticks || 0
          })
        });
        if (!res.ok) throw new Error(await res.text());
        const out = await res.json();
        if (nextCheckedIn) {
          statusMessage = out.synced
            ? `${user.name} checked in — syncing live position`
            : `${user.name} checked in — queued (Jellyfin offline, saved in SQLite)`;
        } else {
          const t = formatTimeFromTicks(out.frozen_position_ticks);
          statusMessage = t
            ? `${user.name} checked out at ${t}`
            : `${user.name} checked out`;
        }
        await poll();
      } catch (err) {
        statusMessage = `Failed: ${err.message}`;
        await poll();
      } finally {
        busyUsers.delete(busyKey);
      }
    }

    async function checkInAll(users, session, checkedInSet) {
      const missing = users.filter(u => !checkedInSet.has(u.id));
      if (!missing.length) {
        statusMessage = "Everyone is already checked in for this stream.";
        render(lastState);
        return;
      }
      await Promise.all(
        missing.map(u =>
          fetch("/api/checkin", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
              session_key: session.session_key,
              item_id: session.item.id,
              user_id: u.id,
              user_name: u.name,
              checked_in: true,
              position_ticks: session.position_ticks || 0,
              runtime_ticks: session.runtime_ticks || 0
            })
          })
        )
      );
      statusMessage = `Checked in ${missing.map(u => u.name).join(", ")}`;
      await poll();
    }

    function render(data) {
      lastState = data;
      const appEl = document.getElementById("app");
      const connEl = document.getElementById("conn");
      const qCount = data.queued_syncs || 0;
      connEl.textContent = qCount > 0
        ? `Live • ${qCount} queued sync(s) waiting for Jellyfin`
        : "Live position sync • Auto-recovery enabled";

      const sessions = data.sessions || [];
      const users = data.users || [];

      if (!sessions.length) {
        selectedSessionKey = null;
        appEl.innerHTML = `<div class="card empty">No active streams right now.<br/>Start playback on any device to sync live progress.</div>`;
        return;
      }

      const activeSession = getSelectedSession(sessions);
      const checkedInSet = new Set(
        data.active_item_id === activeSession.item.id ? (data.checked_in_user_ids || []) : []
      );
      const itemStates = data.active_item_id === activeSession.item.id ? (data.item_states || {}) : {};
      const stateBadge = activeSession.is_paused ? "PAUSED" : "PLAYING";
      const posLabel = formatTimeFromTicks(activeSession.position_ticks);
      const durLabel = formatTimeFromTicks(activeSession.runtime_ticks);
      const timeSummary = posLabel && durLabel ? `${posLabel} / ${durLabel}` : `${activeSession.progress_pct}%`;

      appEl.innerHTML = `
        <div class="section-row">
          <span class="section-label">Which stream are you watching? (${sessions.length} active)</span>
        </div>
        <div class="session-list" id="sessionList"></div>

        <div class="card">
          <div class="session-top">
            <span>${stateBadge} • ${activeSession.device_name}</span>
            <span>${timeSummary} (${activeSession.progress_pct}%)</span>
          </div>
          <div class="session-title">${activeSession.item.title}</div>
          <div class="session-meta">Host: ${activeSession.host_user}${activeSession.client_name ? " (" + activeSession.client_name + ")" : ""}</div>
          <div class="bar-bg"><div class="bar-fill" style="width:${activeSession.progress_pct}%"></div></div>

          <div class="section-row" style="margin-top:0">
            <span class="section-label">Live Co-Watchers (tap to check in/out)</span>
            <button type="button" class="action-btn" id="allBtn">Check In All</button>
          </div>
          <div class="grid" id="userGrid"></div>
          <div class="status" id="statusLine">${statusMessage}</div>
        </div>
      `;

      const listEl = document.getElementById("sessionList");
      for (const s of sessions) {
        const btn = document.createElement("button");
        btn.type = "button";
        btn.className = `session-opt${s.session_key === activeSession.session_key ? " active" : ""}`;
        btn.innerHTML = `
          <div class="session-top">
            <span>${s.device_name}</span>
            <span>${s.is_paused ? "Paused" : s.progress_pct + "%"}</span>
          </div>
          <div class="session-title">${s.item.title}</div>
          <div class="session-meta">Host: ${s.host_user}</div>
        `;
        btn.addEventListener("click", () => {
          selectedSessionKey = s.session_key;
          statusMessage = "";
          poll();
        });
        listEl.appendChild(btn);
      }

      document.getElementById("allBtn").addEventListener("click", () => {
        checkInAll(users, activeSession, checkedInSet);
      });

      const gridEl = document.getElementById("userGrid");
      for (const u of users) {
        const isCheckedIn = checkedInSet.has(u.id);
        const st = itemStates[u.id] || {};
        const isPlayed = Boolean(st.played);
        const savedPos = formatTimeFromTicks(st.position_ticks || 0);

        const btn = document.createElement("button");
        btn.type = "button";
        btn.className = `user-btn${isPlayed ? " played" : (isCheckedIn ? " checked-in" : "")}`;

        if (u.has_avatar && u.avatar_url) {
          const img = document.createElement("img");
          img.className = "avatar";
          img.src = u.avatar_url;
          img.alt = u.name;
          img.onerror = () => {
            const fb = document.createElement("div");
            fb.className = "avatar-fallback";
            fb.textContent = (u.name[0] || "?").toUpperCase();
            img.replaceWith(fb);
          };
          btn.appendChild(img);
        } else {
          const fb = document.createElement("div");
          fb.className = "avatar-fallback";
          fb.textContent = (u.name[0] || "?").toUpperCase();
          btn.appendChild(fb);
        }

        const info = document.createElement("div");
        info.className = "user-info";

        const nameDiv = document.createElement("div");
        nameDiv.className = "user-name";
        nameDiv.textContent = isPlayed ? `✓ ${u.name}` : u.name;

        const subDiv = document.createElement("div");
        subDiv.className = "user-sub";
        if (isPlayed) subDiv.textContent = "Played";
        else if (isCheckedIn) subDiv.textContent = "Syncing live";
        else if (savedPos) subDiv.textContent = `Resume ${savedPos}`;
        else subDiv.textContent = "Tap to join";

        info.appendChild(nameDiv);
        info.appendChild(subDiv);
        btn.appendChild(info);

        btn.addEventListener("click", () => toggleCheckIn(u, activeSession, isCheckedIn));
        gridEl.appendChild(btn);
      }
    }

    document.getElementById("recoverBtn").addEventListener("click", runManualRecover);

    async function poll() {
      try {
        const currentSession = lastState && Array.isArray(lastState.sessions)
          ? getSelectedSession(lastState.sessions)
          : null;
        const qs = currentSession ? `?item_id=${encodeURIComponent(currentSession.item.id)}` : "";
        const res = await fetch(`/api/state${qs}`);
        if (!res.ok) throw new Error(`HTTP ${res.status}`);
        render(await res.json());
      } catch (err) {
        document.getElementById("conn").textContent = `Error: ${err.message}`;
      }
    }

    poll();
    setInterval(poll, 4000);
  </script>
</body>
</html>"""
