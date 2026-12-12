import os
from typing import Any

import httpx
from fastapi import FastAPI, HTTPException, Response
from fastapi.responses import HTMLResponse
from pydantic import BaseModel

JELLYFIN_URL = os.environ["JELLYFIN_URL"].rstrip("/")
JELLYFIN_API_KEY = os.environ["JELLYFIN_API_KEY"]

app = FastAPI(title="Jellyfin Co-Watch Logger")


def jellyfin_headers() -> dict[str, str]:
    return {
        "Authorization": (
            'MediaBrowser Client="JellyfinCoWatch", Device="DockerHost", '
            f'DeviceId="jellyfin-cowatch", Version="1.1.0", Token="{JELLYFIN_API_KEY}"'
        ),
        "Accept": "application/json",
    }


def format_item_title(item: dict[str, Any]) -> str:
    item_type = item.get("Type", "")
    name = item.get("Name", "Unknown Title")
    if item_type == "Episode":
        series = item.get("SeriesName")
        season = item.get("ParentIndexNumber")
        episode = item.get("IndexNumber")
        tag = (
            f"S{season:02d}E{episode:02d}"
            if isinstance(season, int) and isinstance(episode, int)
            else ""
        )
        parts = [p for p in (series, tag, name) if p]
        return " — ".join(parts)
    year = item.get("ProductionYear")
    return f"{name} ({year})" if year else name


async def fetch_users(client: httpx.AsyncClient) -> list[dict[str, Any]]:
    resp = await client.get(f"{JELLYFIN_URL}/Users", headers=jellyfin_headers())
    resp.raise_for_status()
    raw_users: list[dict[str, Any]] = resp.json()

    users: list[dict[str, Any]] = []
    for u in raw_users:
        user_id = u.get("Id")
        if not user_id:
            continue
        has_avatar = bool(u.get("PrimaryImageTag"))
        users.append(
            {
                "id": user_id,
                "name": u.get("Name", "User"),
                "has_avatar": has_avatar,
                "avatar_url": f"/api/avatar/{user_id}?v={u.get('PrimaryImageTag', '')}"
                if has_avatar
                else None,
            }
        )
    users.sort(key=lambda x: x["name"].lower())
    return users


async def fetch_active_sessions(client: httpx.AsyncClient) -> list[dict[str, Any]]:
    resp = await client.get(f"{JELLYFIN_URL}/Sessions", headers=jellyfin_headers())
    resp.raise_for_status()
    sessions: list[dict[str, Any]] = resp.json()

    active: list[dict[str, Any]] = []
    for s in sessions:
        now_playing = s.get("NowPlayingItem")
        if not now_playing or not now_playing.get("Id"):
            continue

        play_state = s.get("PlayState") or {}
        pos_ticks = play_state.get("PositionTicks") or 0
        run_ticks = now_playing.get("RunTimeTicks") or 0
        progress_pct = round((pos_ticks / run_ticks) * 100) if run_ticks > 0 else 0

        active.append(
            {
                "session_id": s.get("Id", ""),
                "device_name": s.get("DeviceName", "Unknown Device"),
                "client_name": s.get("Client", ""),
                "host_user": s.get("UserName", "Unknown"),
                "is_paused": bool(play_state.get("IsPaused", False)),
                "progress_pct": min(max(progress_pct, 0), 100),
                "item": {
                    "id": now_playing["Id"],
                    "title": format_item_title(now_playing),
                    "type": now_playing.get("Type", "Media"),
                },
            }
        )
    return active


class MarkWatchedRequest(BaseModel):
    user_id: str
    item_id: str


@app.get("/api/state")
async def api_state() -> dict[str, Any]:
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            users = await fetch_users(client)
            sessions = await fetch_active_sessions(client)
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail=f"Jellyfin unreachable: {exc}") from exc

    return {
        "users": users,
        "sessions": sessions,
    }


@app.get("/api/avatar/{user_id}")
async def user_avatar(user_id: str) -> Response:
    url = f"{JELLYFIN_URL}/Users/{user_id}/Images/Primary"
    async with httpx.AsyncClient(timeout=5.0) as client:
        resp = await client.get(url, headers=jellyfin_headers())
    if resp.status_code == 404:
        raise HTTPException(status_code=404, detail="No avatar set")
    if resp.status_code >= 400:
        raise HTTPException(status_code=resp.status_code, detail="Failed to fetch avatar")
    content_type = resp.headers.get("content-type", "image/jpeg")
    return Response(content=resp.content, media_type=content_type)


@app.post("/api/mark-watched")
async def mark_watched(payload: MarkWatchedRequest) -> dict[str, Any]:
    url = f"{JELLYFIN_URL}/Users/{payload.user_id}/PlayedItems/{payload.item_id}"
    async with httpx.AsyncClient(timeout=5.0) as client:
        resp = await client.post(url, headers=jellyfin_headers())
        if resp.status_code >= 400:
            raise HTTPException(
                status_code=resp.status_code,
                detail=f"Jellyfin rejected update: {resp.text}",
            )
    return {"ok": True, "user_id": payload.user_id, "item_id": payload.item_id}


@app.get("/", response_class=HTMLResponse)
async def index() -> str:
    return """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1, maximum-scale=1" />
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
    h1 { font-size: 1.25rem; margin: 0 0 4px; }
    .sub { color: var(--muted); font-size: 0.85rem; margin-bottom: 16px; }
    .section-label {
      font-size: 0.78rem;
      font-weight: 700;
      letter-spacing: 0.04em;
      text-transform: uppercase;
      color: var(--muted);
      margin: 14px 0 8px;
    }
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
    .session-top { display: flex; justify-content: space-between; gap: 8px; font-size: 0.82rem; color: #56ccf2; font-weight: 600; }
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
      font-size: 0.95rem;
      font-weight: 600;
      color: var(--text);
      background: var(--card-2);
      border: 1px solid var(--border);
      border-radius: 12px;
      cursor: pointer;
      text-align: left;
    }
    button.user-btn.logged {
      background: rgba(22, 163, 74, 0.2);
      border-color: var(--ok);
      color: #86efac;
    }
    .avatar {
      width: 36px;
      height: 36px;
      border-radius: 999px;
      object-fit: cover;
      flex-shrink: 0;
      background: #2e3545;
    }
    .avatar-fallback {
      width: 36px;
      height: 36px;
      border-radius: 999px;
      display: flex;
      align-items: center;
      justify-content: center;
      font-weight: 700;
      font-size: 0.9rem;
      background: #2e3545;
      color: #e5e7eb;
      flex-shrink: 0;
    }
    .user-name { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
    .empty { text-align: center; color: var(--muted); padding: 26px 12px; }
    .status { font-size: 0.8rem; color: var(--muted); margin-top: 10px; min-height: 1.1em; }
  </style>
</head>
<body>
  <div class="wrap">
    <h1>Couch Co-Watch</h1>
    <div class="sub" id="conn">Connecting to Jellyfin...</div>
    <div id="app"></div>
  </div>

  <script>
    let selectedSessionKey = null;
    const loggedKeys = new Set();

    function sessionKey(s) {
      return `${s.session_id || s.device_name}:${s.item.id}`;
    }

    async function markWatched(user, itemId, btn, statusEl) {
      btn.disabled = true;
      try {
        const res = await fetch("/api/mark-watched", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ user_id: user.id, item_id: itemId })
        });
        if (!res.ok) throw new Error(await res.text());
        loggedKeys.add(`${itemId}:${user.id}`);
        btn.classList.add("logged");
        const labelEl = btn.querySelector(".user-name");
        if (labelEl) labelEl.textContent = `✓ ${user.name}`;
        statusEl.textContent = `Logged for ${user.name}`;
      } catch (err) {
        statusEl.textContent = `Failed: ${err.message}`;
      } finally {
        btn.disabled = false;
      }
    }

    function render(data) {
      const appEl = document.getElementById("app");
      const connEl = document.getElementById("conn");
      connEl.textContent = "Live • Refreshes every 4s";

      const sessions = data.sessions || [];
      const users = data.users || [];

      if (!sessions.length) {
        selectedSessionKey = null;
        appEl.innerHTML = `<div class="card empty">No active streams right now.<br/>Start playback on any device and pick which screen you're watching.</div>`;
        return;
      }

      const keys = sessions.map(sessionKey);
      if (!selectedSessionKey || !keys.includes(selectedSessionKey)) {
        selectedSessionKey = keys[0];
      }

      const activeSession = sessions.find(s => sessionKey(s) === selectedSessionKey) || sessions[0];
      const stateBadge = activeSession.is_paused ? "PAUSED" : "PLAYING";

      appEl.innerHTML = `
        <div class="section-label">Which stream are you watching? (${sessions.length} active)</div>
        <div class="session-list" id="sessionList"></div>

        <div class="card">
          <div class="session-top">
            <span>${stateBadge} • ${activeSession.device_name}</span>
            <span>${activeSession.progress_pct}%</span>
          </div>
          <div class="session-title">${activeSession.item.title}</div>
          <div class="session-meta">Started by ${activeSession.host_user}${activeSession.client_name ? " (" + activeSession.client_name + ")" : ""}</div>
          <div class="bar-bg"><div class="bar-fill" style="width:${activeSession.progress_pct}%"></div></div>
          <div class="section-label" style="margin-top:0">Tap everyone watching this stream:</div>
          <div class="grid" id="userGrid"></div>
          <div class="status" id="statusLine"></div>
        </div>
      `;

      const listEl = document.getElementById("sessionList");
      for (const s of sessions) {
        const key = sessionKey(s);
        const btn = document.createElement("button");
        btn.type = "button";
        btn.className = `session-opt${key === selectedSessionKey ? " active" : ""}`;
        btn.innerHTML = `
          <div class="session-top">
            <span>${s.device_name}</span>
            <span>${s.is_paused ? "Paused" : s.progress_pct + "%"}</span>
          </div>
          <div class="session-title">${s.item.title}</div>
          <div class="session-meta">Account: ${s.host_user}</div>
        `;
        btn.addEventListener("click", () => {
          selectedSessionKey = key;
          render(data);
        });
        listEl.appendChild(btn);
      }

      const gridEl = document.getElementById("userGrid");
      const statusEl = document.getElementById("statusLine");

      for (const u of users) {
        const isLogged = loggedKeys.has(`${activeSession.item.id}:${u.id}`);
        const btn = document.createElement("button");
        btn.type = "button";
        btn.className = `user-btn${isLogged ? " logged" : ""}`;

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

        const span = document.createElement("span");
        span.className = "user-name";
        span.textContent = isLogged ? `✓ ${u.name}` : u.name;
        btn.appendChild(span);

        btn.addEventListener("click", () => markWatched(u, activeSession.item.id, btn, statusEl));
        gridEl.appendChild(btn);
      }
    }

    async function poll() {
      try {
        const res = await fetch("/api/state");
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
