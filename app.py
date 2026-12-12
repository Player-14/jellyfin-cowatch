import json
import os
from typing import Any

import httpx
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from pydantic import BaseModel

load_dotenv()

JELLYFIN_URL = os.environ["JELLYFIN_URL"].rstrip("/")
JELLYFIN_API_KEY = os.environ["JELLYFIN_API_KEY"]
TV_DEVICE_FILTER = os.getenv("TV_DEVICE_FILTER", "").strip().lower()
FAMILY_USERS: dict[str, str] = json.loads(os.getenv("FAMILY_USERS", "{}"))

if not FAMILY_USERS:
    raise RuntimeError("FAMILY_USERS must be a non-empty JSON object in .env")

app = FastAPI(title="Jellyfin Co-Watch Logger")


def jellyfin_headers() -> dict[str, str]:
    return {
        "X-MediaBrowser-Token": JELLYFIN_API_KEY,
        "Accept": "application/json",
    }


def format_item_title(item: dict[str, Any]) -> str:
    item_type = item.get("Type", "")
    name = item.get("Name", "Unknown Title")
    if item_type == "Episode":
        series = item.get("SeriesName")
        season = item.get("ParentIndexNumber")
        episode = item.get("IndexNumber")
        tag = f"S{season:02d}E{episode:02d}" if isinstance(season, int) and isinstance(episode, int) else ""
        parts = [p for p in (series, tag, name) if p]
        return " — ".join(parts)
    year = item.get("ProductionYear")
    return f"{name} ({year})" if year else name


async def get_active_sessions() -> list[dict[str, Any]]:
    async with httpx.AsyncClient(timeout=5.0) as client:
        resp = await client.get(f"{JELLYFIN_URL}/Sessions", headers=jellyfin_headers())
        resp.raise_for_status()
        sessions: list[dict[str, Any]] = resp.json()

    active: list[dict[str, Any]] = []
    for s in sessions:
        now_playing = s.get("NowPlayingItem")
        if not now_playing or not now_playing.get("Id"):
            continue

        device_name = s.get("DeviceName", "Unknown Device")
        device_id = s.get("DeviceId", "")
        if TV_DEVICE_FILTER:
            haystack = f"{device_name} {device_id}".lower()
            if TV_DEVICE_FILTER not in haystack:
                continue

        play_state = s.get("PlayState") or {}
        pos_ticks = play_state.get("PositionTicks") or 0
        run_ticks = now_playing.get("RunTimeTicks") or 0
        progress_pct = round((pos_ticks / run_ticks) * 100) if run_ticks > 0 else 0

        active.append(
            {
                "session_id": s.get("Id"),
                "device_name": device_name,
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
    member_name: str
    item_id: str


@app.get("/api/state")
async def api_state() -> dict[str, Any]:
    try:
        sessions = await get_active_sessions()
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail=f"Jellyfin unreachable: {exc}") from exc

    return {
        "members": list(FAMILY_USERS.keys()),
        "sessions": sessions,
    }


@app.post("/api/mark-watched")
async def mark_watched(payload: MarkWatchedRequest) -> dict[str, Any]:
    if payload.member_name not in FAMILY_USERS:
        raise HTTPException(status_code=404, detail="Unknown family member")

    target_user_id = FAMILY_USERS[payload.member_name]
    url = f"{JELLYFIN_URL}/Users/{target_user_id}/PlayedItems/{payload.item_id}"

    async with httpx.AsyncClient(timeout=5.0) as client:
        resp = await client.post(url, headers=jellyfin_headers())
        if resp.status_code >= 400:
            raise HTTPException(
                status_code=resp.status_code,
                detail=f"Jellyfin rejected update: {resp.text}",
            )

    return {"ok": True, "member_name": payload.member_name, "item_id": payload.item_id}


@app.get("/", response_class=HTMLResponse)
async def index() -> str:
    return """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1, maximum-scale=1" />
  <title>Co-Watch Check-In</title>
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
    .wrap { max-width: 520px; margin: 0 auto; }
    h1 { font-size: 1.25rem; margin: 0 0 4px; }
    .sub { color: var(--muted); font-size: 0.85rem; margin-bottom: 16px; }
    .card {
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 14px;
      padding: 16px;
      margin-bottom: 14px;
    }
    .badge {
      display: inline-block;
      font-size: 0.72rem;
      font-weight: 600;
      padding: 3px 8px;
      border-radius: 999px;
      background: rgba(0, 164, 220, 0.16);
      color: #56ccf2;
      margin-bottom: 8px;
    }
    .title { font-size: 1.05rem; font-weight: 700; line-height: 1.35; margin-bottom: 6px; }
    .meta { color: var(--muted); font-size: 0.82rem; margin-bottom: 14px; }
    .bar-bg {
      height: 6px;
      background: var(--card-2);
      border-radius: 999px;
      overflow: hidden;
      margin-bottom: 14px;
    }
    .bar-fill { height: 100%; background: var(--accent); transition: width 0.4s ease; }
    .grid { display: grid; grid-template-columns: 1fr 1fr; gap: 10px; }
    button.member-btn {
      width: 100%;
      padding: 15px 12px;
      font-size: 1rem;
      font-weight: 600;
      color: var(--text);
      background: var(--card-2);
      border: 1px solid var(--border);
      border-radius: 12px;
      cursor: pointer;
      transition: transform 0.06s ease, background 0.2s ease, border-color 0.2s ease;
    }
    button.member-btn:active { transform: scale(0.98); }
    button.member-btn.logged {
      background: rgba(22, 163, 74, 0.2);
      border-color: var(--ok);
      color: #86efac;
    }
    .empty { text-align: center; color: var(--muted); padding: 28px 12px; }
    .status { font-size: 0.8rem; color: var(--muted); margin-top: 10px; min-height: 1.1em; }
  </style>
</head>
<body>
  <div class="wrap">
    <h1>Couch Co-Watch</h1>
    <div class="sub" id="conn">Checking Jellyfin TV playback...</div>
    <div id="content"></div>
  </div>

  <script>
    const loggedKeys = new Set();

    async function markWatched(memberName, itemId, btn, statusEl) {
      btn.disabled = true;
      try {
        const res = await fetch("/api/mark-watched", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ member_name: memberName, item_id: itemId })
        });
        if (!res.ok) throw new Error(await res.text());
        loggedKeys.add(`${itemId}:${memberName}`);
        btn.classList.add("logged");
        btn.textContent = `✓ ${memberName}`;
        statusEl.textContent = `Logged for ${memberName}`;
      } catch (err) {
        statusEl.textContent = `Failed: ${err.message}`;
      } finally {
        btn.disabled = false;
      }
    }

    function render(data) {
      const content = document.getElementById("content");
      const conn = document.getElementById("conn");
      conn.textContent = "Live • Updates every 4s";

      if (!data.sessions.length) {
        content.innerHTML = `<div class="card empty">Nothing is actively playing on the filtered TV right now.<br/>Start a movie or episode on Jellyfin and this card will appear.</div>`;
        return;
      }

      content.innerHTML = "";
      for (const s of data.sessions) {
        const card = document.createElement("div");
        card.className = "card";

        const stateLabel = s.is_paused ? "PAUSED" : "PLAYING";
        card.innerHTML = `
          <div class="badge">${stateLabel} • ${s.device_name}</div>
          <div class="title">${s.item.title}</div>
          <div class="meta">Host account: ${s.host_user} • ${s.progress_pct}%</div>
          <div class="bar-bg"><div class="bar-fill" style="width:${s.progress_pct}%"></div></div>
          <div class="grid"></div>
          <div class="status"></div>
        `;

        const grid = card.querySelector(".grid");
        const statusEl = card.querySelector(".status");

        for (const member of data.members) {
          const key = `${s.item.id}:${member}`;
          const already = loggedKeys.has(key);
          const btn = document.createElement("button");
          btn.type = "button";
          btn.className = `member-btn${already ? " logged" : ""}`;
          btn.textContent = already ? `✓ ${member}` : member;
          btn.addEventListener("click", () => markWatched(member, s.item.id, btn, statusEl));
          grid.appendChild(btn);
        }

        content.appendChild(card);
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