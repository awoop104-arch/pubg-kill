import asyncio
import hashlib
import hmac
import json
import os
import sys
import threading
import time
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, StreamingResponse
from pydantic import BaseModel


def resolve_default_data_file() -> str:
    env_path = (os.environ.get("DATA_FILE") or "").strip()
    if env_path:
        return os.path.abspath(env_path)
    if getattr(sys, "frozen", False):
        base_dir = os.path.dirname(os.path.abspath(sys.executable))
    else:
        base_dir = os.path.dirname(os.path.abspath(__file__))
    return os.path.join(base_dir, "pubg_kill_match_data.json")


DATA_FILE = resolve_default_data_file()
EDIT_PIN = os.environ.get("EDIT_PIN", "tnals1004")
TOKEN_SECRET = os.environ.get("TOKEN_SECRET", f"pubg-kill-match-{EDIT_PIN}")

FILE_LOCK = threading.Lock()
STATE_VERSION = int(time.time() * 1000)
PRESENCE_TTL_SECONDS = 25.0


def bump_state_version() -> int:
    global STATE_VERSION
    now_ms = int(time.time() * 1000)
    STATE_VERSION = max(STATE_VERSION + 1, now_ms)
    return STATE_VERSION


CHANNEL_PRESENCE: dict[str, dict[str, float]] = {}

CHANNELS = [
    ("kill1", "킬내기 1번방", "킬내기 매치 #1"),
    ("kill2", "킬내기 2번방", "킬내기 매치 #2"),
    ("kill3", "킬내기 3번방", "킬내기 매치 #3"),
    ("mefun_ck", "메펀CK방", "메펀 CK 전용"),
]
VALID_CHANNELS = {cid for cid, _, _ in CHANNELS}

MODES = [
    ("solo", "솔로", 1),
    ("duo", "듀오", 2),
    ("squad", "스쿼드", 4),
    ("tiers", "티어표", 0),
    ("scoreboard", "점수판", 0),
    ("roulette", "룰렛", 0),
]

TEAM_MODES = [
    ("solo", "솔로", 1),
    ("duo", "듀오", 2),
    ("squad", "스쿼드", 4),
]

MAX_ROUNDS = 30

TIER_GROUPS = [
    ("0티어", ["0티어 최상", "0티어 상", "0티어 중", "0티어 하"]),
    ("1티어", ["1티어 최상", "1티어 상", "1티어 중", "1티어 하"]),
    ("2티어", ["2티어 최상", "2티어 상", "2티어 중", "2티어 하"]),
    ("3티어", ["3티어 최상", "3티어 상", "3티어 중", "3티어 하"]),
    ("4티어", ["4티어 최상", "4티어 상", "4티어 중", "4티어 하"]),
    ("씨앗", ["씨앗"]),
]

TIERS = [t for _, sub_list in TIER_GROUPS for t in sub_list]

INITIAL_PLAYER_TIER_MAP = {
    "킴코": "0티어 중",
    "워커": "0티어 하",
    "푸우": "0티어 하",
    "이썹": "1티어 최상",
    "몽지": "1티어 상",
    "대한": "1티어 상",
    "리호": "1티어 상",
    "대장": "1티어 중",
    "재석": "1티어 중",
    "실인": "1티어 하",
    "군단": "1티어 하",
    "씬봉": "1티어 하",
    "오숍": "1티어 하",
    "주누": "1티어 하",
    "우진": "1티어 하",
    "수민": "1티어 하",
    "정욱": "1티어 하",
    "태민": "1티어 하",
    "뒷축": "2티어 최상",
    "까릉": "2티어 최상",
    "도연": "2티어 최상",
    "멍뭉": "2티어 최상",
    "릭스": "2티어 최상",
    "페이": "2티어 최상",
    "시팅": "2티어 최상",
    "모근": "2티어 최상",
    "스타": "2티어 최상",
    "뜬뜬": "2티어 최상",
    "토크": "2티어 상",
    "정현석": "2티어 상",
    "세계": "2티어 상",
    "우이": "2티어 상",
    "하품": "2티어 상",
    "히온": "2티어 상",
    "토이": "2티어 상",
    "그림": "2티어 상",
    "잉누": "2티어 상",
    "찬울": "2티어 상",
    "쪼하": "2티어 중",
    "도링": "2티어 중",
    "애투": "2티어 중",
    "윤창": "2티어 하",
    "피곤": "2티어 하",
    "뚜뚜": "2티어 하",
    "한솔": "2티어 하",
    "캘런": "2티어 하",
    "시우": "2티어 하",
    "밍정뿌": "2티어 하",
    "성현뚱": "2티어 하",
    "알랄": "2티어 하",
    "류연": "2티어 하",
    "욤갓": "2티어 하",
    "밍훈": "2티어 하",
    "시멈": "2티어 하",
    "아지": "2티어 하",
    "배경한": "2티어 하",
    "은찌": "2티어 하",
    "적묘": "2티어 하",
    "대희": "2티어 하",
    "가을": "3티어 최상",
    "경이": "3티어 최상",
    "천호": "3티어 최상",
    "응갑맨": "3티어 최상",
    "으나": "3티어 상",
    "예둥": "3티어 상",
    "나영": "3티어 상",
    "은주": "3티어 상",
    "도리": "3티어 상",
    "러브": "3티어 상",
    "아바": "3티어 상",
    "망고": "3티어 상",
    "혜빈": "3티어 상",
    "율지": "3티어 상",
    "씨원": "3티어 상",
    "아로": "3티어 중",
    "성인": "3티어 중",
    "무디": "3티어 중",
    "준형": "3티어 중",
    "와니": "3티어 중",
    "랑구": "3티어 하",
    "도유": "3티어 하",
    "원주": "3티어 하",
    "희콩": "3티어 하",
    "현정": "3티어 하",
    "민콩": "3티어 하",
    "재진": "3티어 하",
    "강원": "3티어 하",
    "딸지": "4티어 최상",
    "다콤": "4티어 최상",
    "지원": "4티어 최상",
    "슈임": "4티어 상",
    "준영": "4티어 상",
    "마우": "4티어 상",
    "종수": "4티어 상",
    "리갱": "4티어 상",
    "해원": "4티어 중",
    "감튀": "4티어 중",
    "빈쁘": "4티어 중",
    "봄덕": "4티어 중",
    "쮸정": "4티어 중",
    "포뇨": "씨앗",
    "하녜": "씨앗",
    "가빈": "씨앗",
    "청진": "씨앗",
    "이로로": "씨앗",
    "앙": "씨앗",
}


def touch_presence(channel_id: str, client_id: str | None, remove: bool = False):
    cid = (client_id or "").strip()
    if not cid or channel_id not in VALID_CHANNELS:
        return
    now = time.monotonic()
    room_map = CHANNEL_PRESENCE.setdefault(channel_id, {})
    expired = [k for k, ts in room_map.items() if now - ts > PRESENCE_TTL_SECONDS]
    for k in expired:
        room_map.pop(k, None)
    if remove:
        room_map.pop(cid, None)
    else:
        room_map[cid] = now


def get_channel_viewer_count(channel_id: str) -> int:
    now = time.monotonic()
    room_map = CHANNEL_PRESENCE.get(channel_id, {})
    expired = [k for k, ts in room_map.items() if now - ts > PRESENCE_TTL_SECONDS]
    for k in expired:
        room_map.pop(k, None)
    return len(room_map)


def issue_edit_token() -> str:
    msg = f"editor:{EDIT_PIN}".encode("utf-8")
    return hmac.new(TOKEN_SECRET.encode("utf-8"), msg, hashlib.sha256).hexdigest()


def verify_edit_token(token: str | None) -> bool:
    if not token:
        return False
    expected = issue_edit_token()
    return hmac.compare_digest(token.strip(), expected)


def is_logged_in(request: Request) -> bool:
    token = request.headers.get("X-Edit-Token", "")
    return verify_edit_token(token)


def require_full_edit(request: Request):
    if not is_logged_in(request):
        raise HTTPException(status_code=403, detail="로그인이 필요한 기능입니다.")


def default_tier_board():
    board = {tier: [] for tier in TIERS}
    for player_name, tier in INITIAL_PLAYER_TIER_MAP.items():
        if tier in board and player_name not in board[tier]:
            board[tier].append(player_name)
    return board


def normalize_tier_board(raw_board, is_initialized: bool = False):
    board = {tier: [] for tier in TIERS}
    if not isinstance(raw_board, dict):
        return default_tier_board()

    has_any = False
    for tier in TIERS:
        items = raw_board.get(tier, [])
        if isinstance(items, list) and len(items) > 0:
            has_any = True
        if isinstance(items, list):
            for name in items:
                clean = str(name or "").strip()
                if clean and clean not in board[tier]:
                    board[tier].append(clean)

    if has_any or is_initialized:
        return board
    return default_tier_board()


def default_scoreboard_data():
    return {
        "active_team_mode": "solo",
        "view_style": "table",
        "target_score": 300,
        "big_map_points": 8,
        "small_map_points": 5,
        "team_targets_by_mode": {
            mode_key: {}
            for mode_key, _, _ in TEAM_MODES
        },
        "rounds_by_mode": {
            mode_key: {}
            for mode_key, _, _ in TEAM_MODES
        },
    }


def normalize_scoreboard_data(raw_sb):
    base = default_scoreboard_data()
    if not isinstance(raw_sb, dict):
        return base

    valid_team_modes = {k for k, _, _ in TEAM_MODES}
    active = str(raw_sb.get("active_team_mode", "solo"))
    if active in valid_team_modes:
        base["active_team_mode"] = active

    view_style = str(raw_sb.get("view_style", "table"))
    if view_style in {"table", "board"}:
        base["view_style"] = view_style

    try:
        target = int(raw_sb.get("target_score", 300))
        base["target_score"] = max(1, min(999999, target))
    except Exception:
        base["target_score"] = 300

    try:
        big_pts = int(raw_sb.get("big_map_points", 8))
        base["big_map_points"] = max(0, min(999, big_pts))
    except Exception:
        base["big_map_points"] = 8

    try:
        small_pts = int(raw_sb.get("small_map_points", 5))
        base["small_map_points"] = max(0, min(999, small_pts))
    except Exception:
        base["small_map_points"] = 5

    raw_targets = raw_sb.get("team_targets_by_mode", {})
    if isinstance(raw_targets, dict):
        for mode_key in valid_team_modes:
            mode_t = raw_targets.get(mode_key, {})
            if isinstance(mode_t, dict):
                clean_map = {}
                for tk, tv in mode_t.items():
                    key_str = str(tk or "").strip()
                    if not key_str:
                        continue
                    try:
                        val = int(tv)
                        clean_map[key_str] = max(1, min(999999, val))
                    except Exception:
                        pass
                base["team_targets_by_mode"][mode_key] = clean_map

    raw_rounds = raw_sb.get("rounds_by_mode", {})
    if isinstance(raw_rounds, dict):
        for mode_key in valid_team_modes:
            mode_rounds = raw_rounds.get(mode_key, {})
            if isinstance(mode_rounds, dict):
                base["rounds_by_mode"][mode_key] = mode_rounds
    return base


def default_channel_payload(raw_source: dict | None = None):
    src = raw_source if isinstance(raw_source, dict) else {}
    modes_out = {}
    raw_modes = src.get("modes", {}) if isinstance(src.get("modes"), dict) else {}
    for mode_key, _, _ in TEAM_MODES:
        m = raw_modes.get(mode_key, {})
        if not isinstance(m, dict):
            m = {}
        count = max(2, min(10, int(m.get("team_count", 2))))
        teams = m.get("teams", [])
        if not isinstance(teams, list):
            teams = []
        modes_out[mode_key] = {
            "team_count": count,
            "teams": teams,
        }

    return {
        "modes": modes_out,
        "scoreboard": normalize_scoreboard_data(src.get("scoreboard")),
    }


def default_db():
    return {
        "tier_board_initialized": False,
        "tier_board": default_tier_board(),
        "channels": {
            cid: default_channel_payload()
            for cid, _, _ in CHANNELS
        },
    }


def load_db():
    base = default_db()
    if not os.path.exists(DATA_FILE):
        return base

    try:
        with open(DATA_FILE, "r", encoding="utf-8") as f:
            raw = json.load(f)
    except Exception:
        return base

    if not isinstance(raw, dict):
        return base

    tb_init = bool(raw.get("tier_board_initialized", False))
    if isinstance(raw.get("tier_board"), dict):
        base["tier_board"] = normalize_tier_board(raw.get("tier_board"), is_initialized=tb_init)
        base["tier_board_initialized"] = tb_init or any(len(v) > 0 for v in base["tier_board"].values())
    else:
        migrated_board = None
        if isinstance(raw.get("channels"), dict):
            for cid, _, _ in CHANNELS:
                ch_raw = raw["channels"].get(cid)
                if isinstance(ch_raw, dict) and isinstance(ch_raw.get("tier_board"), dict):
                    candidate = normalize_tier_board(ch_raw.get("tier_board"), is_initialized=True)
                    if any(len(v) > 0 for v in candidate.values()):
                        migrated_board = candidate
                        break
        if migrated_board is not None:
            base["tier_board"] = migrated_board
            base["tier_board_initialized"] = True
        else:
            base["tier_board"] = default_tier_board()
            base["tier_board_initialized"] = False

    if "channels" not in raw and ("modes" in raw or "teams" in raw or "team_count" in raw):
        legacy = {}
        if "modes" not in raw and ("teams" in raw or "team_count" in raw):
            legacy["modes"] = {
                "squad": {
                    "team_count": max(2, min(10, int(raw.get("team_count", 2)))),
                    "teams": raw.get("teams", []),
                }
            }
        else:
            legacy["modes"] = raw.get("modes", {})
        legacy["scoreboard"] = raw.get("scoreboard")
        base["channels"]["kill1"] = default_channel_payload(legacy)
        return base

    raw_channels = raw.get("channels", {})
    if isinstance(raw_channels, dict):
        for cid, _, _ in CHANNELS:
            base["channels"][cid] = default_channel_payload(raw_channels.get(cid))

    return base


def save_db(data):
    parent_dir = os.path.dirname(os.path.abspath(DATA_FILE))
    if parent_dir:
        os.makedirs(parent_dir, exist_ok=True)
    tmp_file = f"{DATA_FILE}.tmp"
    with open(tmp_file, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    os.replace(tmp_file, DATA_FILE)
    bump_state_version()


class PresenceHeartbeatPayload(BaseModel):
    client_id: str
    channel_id: str
    active: bool = True


class AuthUnlockPayload(BaseModel):
    pin: str


class ModeStatePayload(BaseModel):
    team_count: int
    teams: list


class TierBoardPayload(BaseModel):
    tier_board: dict


class ScoreboardPayload(BaseModel):
    active_team_mode: str = "solo"
    view_style: str = "table"
    target_score: int = 300
    big_map_points: int = 8
    small_map_points: int = 5
    team_targets_by_mode: dict = {}
    rounds_by_mode: dict = {}


app = FastAPI(title="PUBG 킬내기 관리 웹")


@app.get("/", response_class=HTMLResponse)
def index():
    return HTMLResponse(content=HTML_PAGE)


@app.post("/api/presence")
def presence_heartbeat(payload: PresenceHeartbeatPayload):
    if payload.channel_id not in VALID_CHANNELS:
        raise HTTPException(status_code=400, detail="올바르지 않은 채널입니다.")
    with FILE_LOCK:
        touch_presence(payload.channel_id, payload.client_id, remove=not payload.active)
        counts = {cid: get_channel_viewer_count(cid) for cid, _, _ in CHANNELS}
    return {"ok": True, "viewer_counts": counts}


@app.post("/api/auth/unlock")
def unlock_editor(payload: AuthUnlockPayload):
    if not hmac.compare_digest((payload.pin or "").strip(), EDIT_PIN.strip()):
        raise HTTPException(status_code=401, detail="비밀번호(PIN)가 올바르지 않습니다.")
    return {"ok": True, "edit_token": issue_edit_token()}


@app.get("/api/auth/verify")
def verify_editor(request: Request):
    logged_in = is_logged_in(request)
    return {"ok": logged_in, "logged_in": logged_in}


@app.get("/api/state")
def get_state(request: Request, channel: str = "kill1", client_id: str | None = None):
    ch = channel if channel in VALID_CHANNELS else "kill1"
    with FILE_LOCK:
        if client_id:
            touch_presence(ch, client_id, remove=False)
        db = load_db()
        viewer_counts = {cid: get_channel_viewer_count(cid) for cid, _, _ in CHANNELS}
        return {
            "version": STATE_VERSION,
            "channel": ch,
            "tier_board": db["tier_board"],
            "channel_data": db["channels"][ch],
            "viewer_counts": viewer_counts,
            "logged_in": is_logged_in(request),
        }


@app.get("/api/stream")
async def stream_state(request: Request, channel: str = "kill1"):
    ch = channel if channel in VALID_CHANNELS else "kill1"

    async def event_generator():
        last_sent_version = -1
        last_counts_json = ""
        while True:
            if await request.is_disconnected():
                break
            with FILE_LOCK:
                current_version = STATE_VERSION
                counts = {cid: get_channel_viewer_count(cid) for cid, _, _ in CHANNELS}
            counts_json = json.dumps(counts, sort_keys=True)
            if current_version != last_sent_version or counts_json != last_counts_json:
                last_sent_version = current_version
                last_counts_json = counts_json
                payload = json.dumps(
                    {
                        "version": current_version,
                        "channel": ch,
                        "viewer_counts": counts,
                    },
                    ensure_ascii=False,
                )
                yield f"data: {payload}\n\n"
            await asyncio.sleep(0.5)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@app.put("/api/channels/{channel}/modes/{mode}")
def save_mode_state(channel: str, mode: str, payload: ModeStatePayload, request: Request):
    require_full_edit(request)
    if channel not in VALID_CHANNELS:
        raise HTTPException(status_code=400, detail="올바르지 않은 채널입니다.")
    valid_team_modes = {k for k, _, _ in TEAM_MODES}
    if mode not in valid_team_modes:
        raise HTTPException(status_code=400, detail="올바르지 않은 모드입니다.")
    count = max(2, min(10, int(payload.team_count)))
    with FILE_LOCK:
        db = load_db()
        db["channels"][channel]["modes"][mode] = {
            "team_count": count,
            "teams": payload.teams if isinstance(payload.teams, list) else [],
        }
        save_db(db)
        return {"ok": True, "version": STATE_VERSION, "mode_data": db["channels"][channel]["modes"][mode]}


@app.put("/api/tiers")
def save_tiers(payload: TierBoardPayload, request: Request):
    require_full_edit(request)
    with FILE_LOCK:
        db = load_db()
        db["tier_board"] = normalize_tier_board(payload.tier_board, is_initialized=True)
        db["tier_board_initialized"] = True
        save_db(db)
        return {"ok": True, "version": STATE_VERSION, "tier_board": db["tier_board"]}


@app.put("/api/channels/{channel}/scoreboard")
def save_scoreboard(channel: str, payload: ScoreboardPayload, request: Request):
    require_full_edit(request)
    if channel not in VALID_CHANNELS:
        raise HTTPException(status_code=400, detail="올바르지 않은 채널입니다.")
    with FILE_LOCK:
        db = load_db()
        normalized = normalize_scoreboard_data(payload.model_dump())
        db["channels"][channel]["scoreboard"] = normalized
        save_db(db)
        return {"ok": True, "version": STATE_VERSION, "scoreboard": normalized}


HTML_PAGE = r"""<!DOCTYPE html>
<html lang="ko">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>PUBG 킬내기 관리 웹</title>
  <style>
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: "맑은 고딕", Malgun Gothic, -apple-system, BlinkMacSystemFont, sans-serif;
      background: #0b0f17;
      color: #f8fafc;
      min-height: 100vh;
    }
    .container {
      max-width: 1280px;
      margin: 0 auto;
      padding: 18px 16px 64px;
    }
    .topbar {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 12px;
      background: #131a26;
      border: 1px solid #243044;
      border-radius: 14px;
      padding: 14px 18px;
      margin-bottom: 14px;
    }
    .brand h1 {
      margin: 0;
      font-size: 20px;
      font-weight: 800;
    }
    .brand p {
      margin: 4px 0 0;
      font-size: 12px;
      color: #94a3b8;
    }
    .auth-box {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 8px;
    }
    .badge-status {
      font-size: 12px;
      font-weight: 700;
      padding: 6px 10px;
      border-radius: 8px;
      background: #1e293b;
      color: #cbd5e1;
    }
    .badge-status.ok {
      background: #064e3b;
      color: #6ee7b7;
    }
    input, select, textarea {
      background: #0b0f17;
      color: #f8fafc;
      border: 1px solid #334155;
      border-radius: 8px;
      padding: 7px 10px;
      font-size: 13px;
      font-family: inherit;
    }
    button {
      border: none;
      border-radius: 8px;
      padding: 8px 13px;
      font-size: 13px;
      font-weight: 700;
      cursor: pointer;
      transition: opacity 0.15s ease, transform 0.08s ease, background 0.15s ease;
    }
    button:active:not(:disabled) { transform: scale(0.97); }
    button:disabled { opacity: 0.45; cursor: not-allowed; }
    .btn-green { background: #10b981; color: #052e16; }
    .btn-blue { background: #3b82f6; color: #fff; }
    .btn-gray { background: #334155; color: #f1f5f9; }
    .btn-red { background: #ef4444; color: #fff; }
    .btn-amber { background: #f59e0b; color: #1f1300; }

    .nav-row {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
      margin-bottom: 14px;
    }
    .tabs {
      display: flex;
      flex-wrap: wrap;
      gap: 8px;
    }
    .tab-btn {
      background: #131a26;
      color: #cbd5e1;
      border: 1px solid #243044;
      padding: 8px 14px;
      border-radius: 10px;
      font-weight: 800;
    }
    .tab-btn.active {
      background: #2563eb;
      border-color: #3b82f6;
      color: #fff;
    }
    .viewer-pill {
      font-size: 12px;
      color: #94a3b8;
      background: #131a26;
      border: 1px solid #243044;
      border-radius: 999px;
      padding: 6px 12px;
    }
    .card {
      background: #131a26;
      border: 1px solid #243044;
      border-radius: 14px;
      padding: 16px;
      margin-bottom: 14px;
    }
    .teams-grid {
      display: grid;
      grid-template-columns: repeat(auto-fill, minmax(260px, 1fr));
      gap: 12px;
      margin-top: 12px;
    }
    .team-box {
      background: #0b0f17;
      border: 1px solid #243044;
      border-radius: 12px;
      padding: 12px;
    }
    .team-head {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 8px;
      margin-bottom: 8px;
    }
    .member-chip {
      display: inline-flex;
      align-items: center;
      gap: 6px;
      background: #1e293b;
      border-radius: 999px;
      padding: 4px 10px;
      margin: 3px;
      font-size: 12px;
      font-weight: 700;
    }
    .tier-grid {
      display: grid;
      grid-template-columns: repeat(auto-fill, minmax(210px, 1fr));
      gap: 10px;
      margin-top: 12px;
    }
    .tier-col {
      background: #0b0f17;
      border: 1px solid #243044;
      border-radius: 10px;
      padding: 10px;
    }
    .tier-title {
      font-size: 13px;
      font-weight: 800;
      color: #93c5fd;
      margin-bottom: 8px;
    }

    /* 점수판 스타일 */
    .scoreboard-wrap {
      max-width: 920px;
      margin: 0 auto;
    }
    .scoreboard-card {
      padding: 12px 14px;
      margin-bottom: 0;
    }
    .score-table {
      width: 100%;
      border-collapse: collapse;
      margin-top: 10px;
      font-size: 12px;
    }
    .score-table th, .score-table td {
      border: 1px solid #243044;
      padding: 5px 6px;
      text-align: center;
    }
    .score-table th {
      background: #0b0f17;
      color: #cbd5e1;
      font-size: 12px;
    }
    .score-table input[type="number"] {
      width: 54px;
      padding: 4px 5px;
      font-size: 12px;
      text-align: center;
    }

    /* 핀볼 룰렛 스타일 */
    .roulette-stage {
      height: 600px;
      background: #05070d;
      border: 1px solid #243044;
      border-radius: 12px;
      display: grid;
      grid-template-columns: 160px 1fr 220px;
      overflow: hidden;
      margin-bottom: 12px;
    }
    @media (max-width: 900px) {
      .roulette-stage {
        grid-template-columns: 110px 1fr;
        height: 520px;
      }
      .rl-rank-pane { display: none; }
    }
    .rl-mini-pane {
      border-right: 1px solid #1e293b;
      background: #070b14;
      display: flex;
      align-items: center;
      justify-content: center;
      padding: 6px;
    }
    .rl-main-pane {
      position: relative;
      background: #04060c;
      overflow: hidden;
    }
    .rl-rank-pane {
      border-left: 1px solid #1e293b;
      background: #070b14;
      padding: 10px;
      display: flex;
      flex-direction: column;
      gap: 7px;
      overflow-y: auto;
    }
    .rl-rank-head {
      display: flex;
      justify-content: space-between;
      font-size: 12px;
      font-weight: 800;
      color: #cbd5e1;
      padding-bottom: 6px;
      border-bottom: 1px solid #1e293b;
    }
    .rl-rank-item {
      display: flex;
      align-items: center;
      gap: 7px;
      background: #0f172a;
      border: 1px solid #1e293b;
      border-radius: 8px;
      padding: 6px 8px;
      font-size: 12px;
      font-weight: 700;
    }
    .rl-rank-item.winner {
      border-color: #facc15;
      background: #1e1b08;
      color: #fef08a;
    }
    .rl-dot {
      width: 9px;
      height: 9px;
      border-radius: 50%;
      flex-shrink: 0;
    }
    .rl-controls {
      display: grid;
      grid-template-columns: 1.35fr 1fr auto;
      gap: 12px;
      align-items: stretch;
      margin-bottom: 12px;
    }
    @media (max-width: 900px) {
      .rl-controls { grid-template-columns: 1fr; }
    }
    .rl-history-list {
      display: flex;
      flex-direction: column;
      gap: 8px;
      max-height: 240px;
      overflow-y: auto;
    }
    .rl-history-card {
      background: #0b0f17;
      border: 1px solid #243044;
      border-radius: 9px;
      padding: 8px 12px;
      font-size: 12px;
    }
  </style>
</head>
<body>
  <div class="container">
    <div class="topbar">
      <div class="brand">
        <h1>PUBG 킬내기 관리 웹</h1>
        <p id="channelSubtitle">채널 · 모드 동기화</p>
      </div>
      <div class="auth-box">
        <span id="authBadge" class="badge-status">보기 모드</span>
        <input type="password" id="pinInput" placeholder="편집 PIN" style="width:120px;" />
        <button type="button" class="btn-blue" id="unlockBtn" onclick="unlockEdit()">편집 잠금해제</button>
        <button type="button" class="btn-gray" id="lockBtn" onclick="lockEdit()" style="display:none;">잠금</button>
      </div>
    </div>

    <div class="nav-row">
      <div class="tabs" id="channelTabs"></div>
      <div class="viewer-pill" id="viewerCountText">접속자 0명</div>
    </div>

    <div class="nav-row">
      <div class="tabs" id="modeTabs"></div>
    </div>

    <div id="mainContent"></div>
  </div>

  <script>
    const CHANNELS = [
      { id: "kill1", name: "킬내기 1번방", sub: "킬내기 매치 #1" },
      { id: "kill2", name: "킬내기 2번방", sub: "킬내기 매치 #2" },
      { id: "kill3", name: "킬내기 3번방", sub: "킬내기 매치 #3" },
      { id: "mefun_ck", name: "메펀CK방", sub: "메펀 CK 전용" }
    ];

    const MODES = [
      { key: "solo", label: "솔로", size: 1 },
      { key: "duo", label: "듀오", size: 2 },
      { key: "squad", label: "스쿼드", size: 4 },
      { key: "tiers", label: "티어표", size: 0 },
      { key: "scoreboard", label: "점수판", size: 0 },
      { key: "roulette", label: "룰렛", size: 0 }
    ];

    const TIERS = [
      "0티어 최상", "0티어 상", "0티어 중", "0티어 하",
      "1티어 최상", "1티어 상", "1티어 중", "1티어 하",
      "2티어 최상", "2티어 상", "2티어 중", "2티어 하",
      "3티어 최상", "3티어 상", "3티어 중", "3티어 하",
      "4티어 최상", "4티어 상", "4티어 중", "4티어 하",
      "씨앗"
    ];

    const CLIENT_ID = "client_" + Math.random().toString(36).slice(2, 10);
    const TOKEN_STORAGE_KEY = "pubg_kill_match_edit_token";
    const ROULETTE_HISTORY_KEY = "pubg_roulette_saved_records_v1";

    let currentChannel = "kill1";
    let currentMode = "solo";
    let isEditor = false;
    let tierBoard = {};
    let channelData = null;
    let lastVersion = -1;
    let sseSource = null;

    function getEditToken() {
      return sessionStorage.getItem(TOKEN_STORAGE_KEY) || "";
    }

    function setEditToken(token) {
      if (token) sessionStorage.setItem(TOKEN_STORAGE_KEY, token);
      else sessionStorage.removeItem(TOKEN_STORAGE_KEY);
    }

    function authHeaders() {
      const t = getEditToken();
      return t ? { "Content-Type": "application/json", "X-Edit-Token": t } : { "Content-Type": "application/json" };
    }

    function updateAuthUI() {
      const badge = document.getElementById("authBadge");
      const unlockBtn = document.getElementById("unlockBtn");
      const lockBtn = document.getElementById("lockBtn");
      if (isEditor) {
        badge.textContent = "편집 가능";
        badge.className = "badge-status ok";
        unlockBtn.style.display = "none";
        lockBtn.style.display = "inline-block";
      } else {
        badge.textContent = "보기 모드";
        badge.className = "badge-status";
        unlockBtn.style.display = "inline-block";
        lockBtn.style.display = "none";
      }
    }

    async function unlockEdit() {
      const pin = document.getElementById("pinInput").value || "";
      const res = await fetch("/api/auth/unlock", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ pin })
      });
      if (!res.ok) {
        alert("비밀번호가 올바르지 않습니다.");
        return;
      }
      const data = await res.json();
      setEditToken(data.edit_token);
      isEditor = true;
      document.getElementById("pinInput").value = "";
      updateAuthUI();
      renderAll();
    }

    function lockEdit() {
      setEditToken("");
      isEditor = false;
      updateAuthUI();
      renderAll();
    }

    function escapeHtml(s) {
      return String(s ?? "")
        .replace(/&/g, "&amp;")
        .replace(/</g, "&lt;")
        .replace(/>/g, "&gt;")
        .replace(/"/g, "&quot;");
    }

    function renderTabs() {
      const chEl = document.getElementById("channelTabs");
      chEl.innerHTML = CHANNELS.map(c => `
        <button type="button" class="tab-btn ${c.id === currentChannel ? "active" : ""}" onclick="selectChannel('${c.id}')">
          ${escapeHtml(c.name)}
        </button>
      `).join("");

      const modeEl = document.getElementById("modeTabs");
      modeEl.innerHTML = MODES.map(m => `
        <button type="button" class="tab-btn ${m.key === currentMode ? "active" : ""}" onclick="selectMode('${m.key}')">
          ${escapeHtml(m.label)}
        </button>
      `).join("");

      const chObj = CHANNELS.find(c => c.id === currentChannel) || CHANNELS[0];
      const modeObj = MODES.find(m => m.key === currentMode) || MODES[0];
      document.getElementById("channelSubtitle").textContent = `${chObj.name} (${chObj.sub}) · ${modeObj.label}`;
    }

    async function sendPresence(active = true) {
      try {
        const res = await fetch("/api/presence", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ client_id: CLIENT_ID, channel_id: currentChannel, active })
        });
        if (res.ok) {
          const data = await res.json();
          updateViewerCountFromMap(data.viewer_counts);
        }
      } catch (e) {}
    }

    function updateViewerCountFromMap(counts) {
      if (!counts || typeof counts !== "object") return;
      const cnt = counts[currentChannel] ?? 0;
      document.getElementById("viewerCountText").textContent = `접속자 ${cnt}명`;
    }

    async function selectChannel(chId) {
      currentChannel = chId;
      renderTabs();
      await sendPresence(true);
      await fetchState(true);
      connectStream();
    }

    function selectMode(modeKey) {
      currentMode = modeKey;
      renderTabs();
      renderMainContent();
    }

    async function fetchState(forceRender = false) {
      try {
        const res = await fetch(`/api/state?channel=${encodeURIComponent(currentChannel)}&client_id=${encodeURIComponent(CLIENT_ID)}`, {
          headers: authHeaders()
        });
        if (!res.ok) return;
        const data = await res.json();
        tierBoard = data.tier_board || {};
        channelData = data.channel_data || null;
        isEditor = Boolean(data.logged_in);
        updateAuthUI();
        updateViewerCountFromMap(data.viewer_counts);
        if (forceRender || data.version !== lastVersion) {
          lastVersion = data.version;
          renderAll();
        }
      } catch (e) {}
    }

    function connectStream() {
      if (sseSource) {
        sseSource.close();
        sseSource = null;
      }
      sseSource = new EventSource(`/api/stream?channel=${encodeURIComponent(currentChannel)}`);
      sseSource.onmessage = (ev) => {
        try {
          const payload = JSON.parse(ev.data);
          if (payload.viewer_counts) updateViewerCountFromMap(payload.viewer_counts);
          if (typeof payload.version === "number" && payload.version !== lastVersion) {
            fetchState(true);
          }
        } catch (e) {}
      };
    }

    function renderAll() {
      renderTabs();
      renderMainContent();
    }

    function renderMainContent() {
      const mainEl = document.getElementById("mainContent");
      if (currentMode === "roulette") {
        renderRouletteView(mainEl);
        return;
      }
      if (currentMode === "tiers") {
        renderTiersView(mainEl);
        return;
      }
      if (currentMode === "scoreboard") {
        renderScoreboardView(mainEl);
        return;
      }
      renderTeamModeView(mainEl, currentMode);
    }

    /* ---------------- 팀 편성 (솔로/듀오/스쿼드) ---------------- */
    function getModeState(modeKey) {
      const m = channelData?.modes?.[modeKey];
      if (!m) return { team_count: 2, teams: [] };
      return {
        team_count: m.team_count || 2,
        teams: Array.isArray(m.teams) ? m.teams : []
      };
    }

    function ensureTeamSlots(modeKey, teamCount) {
      const st = getModeState(modeKey);
      const nextTeams = [];
      for (let i = 0; i < teamCount; i++) {
        const prev = st.teams[i] || {};
        nextTeams.push({
          name: prev.name || `${i + 1}팀`,
          members: Array.isArray(prev.members) ? prev.members : []
        });
      }
      return nextTeams;
    }

    async function persistModeState(modeKey, teamCount, teams) {
      if (!isEditor) return alert("편집 잠금해제 후 이용해 주세요.");
      const res = await fetch(`/api/channels/${encodeURIComponent(currentChannel)}/modes/${encodeURIComponent(modeKey)}`, {
        method: "PUT",
        headers: authHeaders(),
        body: JSON.stringify({ team_count: teamCount, teams })
      });
      if (res.ok) {
        await fetchState(true);
      }
    }

    function renderTeamModeView(container, modeKey) {
      const st = getModeState(modeKey);
      const teams = ensureTeamSlots(modeKey, st.team_count);

      container.innerHTML = `
        <div class="card">
          <div style="display:flex; flex-wrap:wrap; align-items:center; justify-content:space-between; gap:10px;">
            <div style="display:flex; align-items:center; gap:8px;">
              <strong>팀 수:</strong>
              <input type="number" id="teamCountInput" min="2" max="10" value="${st.team_count}" ${!isEditor ? "disabled" : ""} style="width:70px;" />
              <button type="button" class="btn-blue" onclick="applyTeamCount('${modeKey}')" ${!isEditor ? "disabled" : ""}>적용</button>
            </div>
            <button type="button" class="btn-red" onclick="clearTeams('${modeKey}')" ${!isEditor ? "disabled" : ""}>전체 비우기</button>
          </div>

          <div class="teams-grid">
            ${teams.map((t, idx) => `
              <div class="team-box">
                <div class="team-head">
                  <input type="text" value="${escapeHtml(t.name)}" ${!isEditor ? "disabled" : ""} onchange="renameTeam('${modeKey}', ${idx}, this.value)" style="width:130px; font-weight:800;" />
                  <span style="font-size:12px; color:#94a3b8;">${t.members.length}명</span>
                </div>
                <div style="margin-bottom:8px;">
                  ${t.members.map((m, mIdx) => `
                    <span class="member-chip">
                      ${escapeHtml(m)}
                      ${isEditor ? `<span style="cursor:pointer; color:#f87171;" onclick="removeMember('${modeKey}', ${idx}, ${mIdx})">×</span>` : ""}
                    </span>
                  `).join("")}
                </div>
                ${isEditor ? `
                  <div style="display:flex; gap:6px;">
                    <input type="text" id="addMemberInput_${idx}" placeholder="이름 입력" style="flex:1;" onkeydown="if(event.key==='Enter') addMember('${modeKey}', ${idx})" />
                    <button type="button" class="btn-green" onclick="addMember('${modeKey}', ${idx})">추가</button>
                  </div>
                ` : ""}
              </div>
            `).join("")}
          </div>
        </div>
      `;
    }

    async function applyTeamCount(modeKey) {
      const cnt = Math.max(2, Math.min(10, parseInt(document.getElementById("teamCountInput").value, 10) || 2));
      const teams = ensureTeamSlots(modeKey, cnt);
      await persistModeState(modeKey, cnt, teams);
    }

    async function renameTeam(modeKey, idx, newName) {
      const st = getModeState(modeKey);
      const teams = ensureTeamSlots(modeKey, st.team_count);
      teams[idx].name = (newName || "").trim() || `${idx + 1}팀`;
      await persistModeState(modeKey, st.team_count, teams);
    }

    async function addMember(modeKey, idx) {
      const inp = document.getElementById(`addMemberInput_${idx}`);
      const name = (inp?.value || "").trim();
      if (!name) return;
      const st = getModeState(modeKey);
      const teams = ensureTeamSlots(modeKey, st.team_count);
      teams[idx].members.push(name);
      await persistModeState(modeKey, st.team_count, teams);
    }

    async function removeMember(modeKey, tIdx, mIdx) {
      const st = getModeState(modeKey);
      const teams = ensureTeamSlots(modeKey, st.team_count);
      teams[tIdx].members.splice(mIdx, 1);
      await persistModeState(modeKey, st.team_count, teams);
    }

    async function clearTeams(modeKey) {
      const st = getModeState(modeKey);
      const teams = ensureTeamSlots(modeKey, st.team_count).map(t => ({ ...t, members: [] }));
      await persistModeState(modeKey, st.team_count, teams);
    }

    /* ---------------- 티어표 ---------------- */
    function renderTiersView(container) {
      container.innerHTML = `
        <div class="card">
          <div style="display:flex; flex-wrap:wrap; align-items:center; justify-content:space-between; gap:10px;">
            <strong>티어표</strong>
            ${isEditor ? `
              <div style="display:flex; gap:6px; flex-wrap:wrap;">
                <input type="text" id="tierPlayerName" placeholder="플레이어 이름" style="width:140px;" />
                <select id="tierSelect">
                  ${TIERS.map(t => `<option value="${escapeHtml(t)}">${escapeHtml(t)}</option>`).join("")}
                </select>
                <button type="button" class="btn-green" onclick="addTierPlayer()">등록</button>
              </div>
            ` : `<span style="font-size:12px; color:#94a3b8;">편집 잠금해제 시 수정 가능</span>`}
          </div>

          <div class="tier-grid">
            ${TIERS.map(tier => {
              const list = Array.isArray(tierBoard[tier]) ? tierBoard[tier] : [];
              return `
                <div class="tier-col">
                  <div class="tier-title">${escapeHtml(tier)} (${list.length})</div>
                  <div>
                    ${list.map((p, idx) => `
                      <span class="member-chip">
                        ${escapeHtml(p)}
                        ${isEditor ? `<span style="cursor:pointer; color:#f87171;" onclick="removeTierPlayer('${escapeHtml(tier)}', ${idx})">×</span>` : ""}
                      </span>
                    `).join("")}
                  </div>
                </div>
              `;
            }).join("")}
          </div>
        </div>
      `;
    }

    async function addTierPlayer() {
      if (!isEditor) return;
      const name = (document.getElementById("tierPlayerName")?.value || "").trim();
      const tier = document.getElementById("tierSelect")?.value || TIERS[0];
      if (!name) return;
      const copy = {};
      for (const t of TIERS) {
        copy[t] = (Array.isArray(tierBoard[t]) ? tierBoard[t] : []).filter(n => n !== name);
      }
      copy[tier].push(name);
      const res = await fetch("/api/tiers", {
        method: "PUT",
        headers: authHeaders(),
        body: JSON.stringify({ tier_board: copy })
      });
      if (res.ok) await fetchState(true);
    }

    async function removeTierPlayer(tier, idx) {
      if (!isEditor) return;
      const copy = {};
      for (const t of TIERS) {
        copy[t] = Array.isArray(tierBoard[t]) ? [...tierBoard[t]] : [];
      }
      copy[tier].splice(idx, 1);
      const res = await fetch("/api/tiers", {
        method: "PUT",
        headers: authHeaders(),
        body: JSON.stringify({ tier_board: copy })
      });
      if (res.ok) await fetchState(true);
    }

    /* ---------------- 점수판 ---------------- */
    function renderScoreboardView(container) {
      const sb = channelData?.scoreboard || {
        active_team_mode: "solo",
        target_score: 300,
        big_map_points: 8,
        small_map_points: 5,
        rounds_by_mode: {}
      };
      const modeKey = sb.active_team_mode || "solo";
      const teams = ensureTeamSlots(modeKey, getModeState(modeKey).team_count);
      const roundsMap = sb.rounds_by_mode?.[modeKey] || {};

      container.innerHTML = `
        <div class="scoreboard-wrap">
          <div class="card scoreboard-card">
            <div style="display:flex; flex-wrap:wrap; align-items:center; justify-content:space-between; gap:8px;">
              <div style="display:flex; flex-wrap:wrap; align-items:center; gap:6px;">
                <strong style="font-size:12px;">팀 기준:</strong>
                ${["solo", "duo", "squad"].map(mk => `
                  <button type="button" class="tab-btn ${modeKey === mk ? "active" : ""}" style="padding:5px 10px; font-size:12px;" onclick="changeScoreboardMode('${mk}')" ${!isEditor ? "disabled" : ""}>
                    ${mk === "solo" ? "솔로" : mk === "duo" ? "듀오" : "스쿼드"}
                  </button>
                `).join("")}
              </div>
              <span style="font-size:11px; color:#94a3b8;">목표 ${sb.target_score}점 · 배틀로얄 +${sb.big_map_points} · 사녹 +${sb.small_map_points}</span>
            </div>

            <table class="score-table">
              <thead>
                <tr>
                  <th style="width:120px;">팀</th>
                  <th>1R</th>
                  <th>2R</th>
                  <th>3R</th>
                  <th>4R</th>
                  <th style="width:74px;">합계</th>
                </tr>
              </thead>
              <tbody>
                ${teams.map((t, idx) => {
                  const tKey = String(idx);
                  const rList = Array.isArray(roundsMap[tKey]) ? roundsMap[tKey] : [0, 0, 0, 0];
                  const vals = [0, 1, 2, 3].map(i => Number(rList[i] || 0));
                  const sum = vals.reduce((a, b) => a + b, 0);
                  return `
                    <tr>
                      <td><strong>${escapeHtml(t.name)}</strong></td>
                      ${vals.map((v, rIdx) => `
                        <td>
                          <input type="number" value="${v}" ${!isEditor ? "disabled" : ""} onchange="updateRoundScore('${modeKey}', '${tKey}', ${rIdx}, this.value)" />
                        </td>
                      `).join("")}
                      <td><strong>${sum}</strong></td>
                    </tr>
                  `;
                }).join("")}
              </tbody>
            </table>
          </div>
        </div>
      `;
    }

    async function saveScoreboardPatch(patch) {
      if (!isEditor) return alert("편집 잠금해제 후 이용해 주세요.");
      const base = channelData?.scoreboard || {};
      const payload = {
        active_team_mode: base.active_team_mode || "solo",
        view_style: base.view_style || "table",
        target_score: base.target_score ?? 300,
        big_map_points: base.big_map_points ?? 8,
        small_map_points: base.small_map_points ?? 5,
        team_targets_by_mode: base.team_targets_by_mode || {},
        rounds_by_mode: base.rounds_by_mode || {},
        ...patch
      };
      const res = await fetch(`/api/channels/${encodeURIComponent(currentChannel)}/scoreboard`, {
        method: "PUT",
        headers: authHeaders(),
        body: JSON.stringify(payload)
      });
      if (res.ok) await fetchState(true);
    }

    async function changeScoreboardMode(mk) {
      await saveScoreboardPatch({ active_team_mode: mk });
    }

    async function updateRoundScore(mk, tKey, rIdx, valStr) {
      const num = parseInt(valStr, 10) || 0;
      const baseRounds = JSON.parse(JSON.stringify(channelData?.scoreboard?.rounds_by_mode || {}));
      if (!baseRounds[mk]) baseRounds[mk] = {};
      const arr = Array.isArray(baseRounds[mk][tKey]) ? [...baseRounds[mk][tKey]] : [0, 0, 0, 0];
      while (arr.length <= rIdx) arr.push(0);
      arr[rIdx] = num;
      baseRounds[mk][tKey] = arr;
      await saveScoreboardPatch({ rounds_by_mode: baseRounds });
    }

    /* ---------------- 핀볼 ---------------- */
    const START_Y = 72;
    const COURSE_W = 540;
    const COURSE_H = 3500;
    const GRAVITY = 780;
    const BALL_R = 15;
    const SUBSTEPS = 10;
    const PALETTE = [
      "#f87171", "#fde047", "#a3e635", "#4ade80",
      "#22d3ee", "#60a5fa", "#c084fc", "#f472b6",
      "#fb923c", "#2dd4bf", "#a78bfa", "#facc15"
    ];

    let rlNamesText = "1,2,3,4,5,6,7,8";
    let rlCourseType = "spiral";
    let rlWinMode = "first";
    let rlSoundOn = true;

    let rlSegments = [];
    let rlPegs = [];
    let rlBumpers = [];
    let rlSpinners = [];
    let rlMovers = [];
    let rlBalls = [];
    let rlFinished = [];
    let rlSavedRecords = [];
    let rlRecorded = false;
    let rlRunning = false;
    let rlSimTime = 0;
    let rlCamY = 0;
    let rlAnimId = null;
    let rlLastFrameTime = 0;
    let rlAudioCtx = null;
    let rlLastSoundMs = 0;

    function loadRlSavedRecords() {
      try {
        const raw = localStorage.getItem(ROULETTE_HISTORY_KEY);
        const parsed = raw ? JSON.parse(raw) : [];
        rlSavedRecords = Array.isArray(parsed) ? parsed : [];
      } catch (e) {
        rlSavedRecords = [];
      }
    }

    function persistRlSavedRecords() {
      try {
        localStorage.setItem(ROULETTE_HISTORY_KEY, JSON.stringify(rlSavedRecords));
      } catch (e) {}
    }

    function playRlBounce(freq = 540, gainPeak = 0.04) {
      if (!rlSoundOn) return;
      const nowMs = performance.now();
      if (nowMs - rlLastSoundMs < 28) return;
      rlLastSoundMs = nowMs;
      try {
        if (!rlAudioCtx) {
          const AC = window.AudioContext || window.webkitAudioContext;
          if (!AC) return;
          rlAudioCtx = new AC();
        }
        if (rlAudioCtx.state === "suspended") rlAudioCtx.resume();
        const osc = rlAudioCtx.createOscillator();
        const gain = rlAudioCtx.createGain();
        osc.type = "triangle";
        osc.frequency.setValueAtTime(freq, rlAudioCtx.currentTime);
        gain.gain.setValueAtTime(gainPeak, rlAudioCtx.currentTime);
        gain.gain.exponentialRampToValueAtTime(0.0001, rlAudioCtx.currentTime + 0.045);
        osc.connect(gain);
        gain.connect(rlAudioCtx.destination);
        osc.start();
        osc.stop(rlAudioCtx.currentTime + 0.045);
      } catch (e) {}
    }

    function parseRlNames() {
      const list = (rlNamesText || "")
        .split(/[\n,]+/)
        .map(s => s.trim())
        .filter(Boolean);
      return list.length > 0 ? list : ["1", "2", "3", "4"];
    }

    function addRlSegment(x1, y1, x2, y2, color = "#cbd5e1") {
      rlSegments.push({ x1, y1, x2, y2, color });
    }

    function addRlMover(baseX, baseY, ampX, ampY, speed, phase, halfLen, angle = 0) {
      rlMovers.push({
        baseX, baseY, ampX, ampY, speed, phase, halfLen,
        halfThick: 6, angle,
        x: baseX, y: baseY, prevX: baseX, prevY: baseY
      });
    }

    function updateRlDynamicObstacles(dt) {
      rlSimTime += dt;
      for (const sp of rlSpinners) sp.angle += sp.omega * dt;
      for (const mv of rlMovers) {
        mv.prevX = mv.x;
        mv.prevY = mv.y;
        const s = Math.sin(rlSimTime * mv.speed + mv.phase);
        mv.x = mv.baseX + mv.ampX * s;
        mv.y = mv.baseY + mv.ampY * s;
      }
    }

    function buildRlCourse() {
      rlSegments = [];
      rlPegs = [];
      rlBumpers = [];
      rlSpinners = [];
      rlMovers = [];

      const leftWall = 55;
      const rightWall = COURSE_W - 55;
      addRlSegment(leftWall, 40, leftWall, COURSE_H - 120, "#94a3b8");
      addRlSegment(rightWall, 40, rightWall, COURSE_H - 120, "#94a3b8");

      if (rlCourseType === "spiral") {
        addRlSegment(leftWall, 150, 225, 290);
        addRlSegment(rightWall, 230, 315, 370);
        addRlSegment(leftWall, 470, 385, 620);
        addRlSegment(rightWall, 710, 155, 860);
        addRlSegment(leftWall, 960, 395, 1110);

        rlSpinners.push({ cx: 270, cy: 1250, len: 190, halfThick: 6, angle: 0.3, omega: 2.4 });
        rlSpinners.push({ cx: 270, cy: 1580, len: 210, halfThick: 6, angle: -0.6, omega: -2.8 });

        addRlMover(270, 1820, 105, 0, 2.3, 0, 72, 0);
        addRlMover(270, 2060, 115, 0, 2.7, 1.8, 72, 0);

        rlBumpers.push({ x: 165, y: 2320, r: 22, flash: 0 });
        rlBumpers.push({ x: COURSE_W - 165, y: 2320, r: 22, flash: 0 });
        rlBumpers.push({ x: 270, y: 2470, r: 26, flash: 0 });

        for (let r = 0; r < 8; r++) {
          const odd = r % 2 === 1;
          const cols = odd ? 6 : 7;
          const span = rightWall - leftWall - 100;
          const step = span / (cols - 1);
          for (let c = 0; c < cols; c++) {
            rlPegs.push({ x: leftWall + 50 + c * step, y: 2620 + r * 54, r: 6.5, flash: 0 });
          }
        }
      } else if (rlCourseType === "pinball") {
        addRlSegment(leftWall, 130, 175, 230, "#22d3ee");
        addRlSegment(rightWall, 130, COURSE_W - 175, 230, "#22d3ee");

        for (let i = 0; i < 6; i++) {
          const bx = 115 + i * 62;
          addRlSegment(bx - 16, 370, bx + 16, 415, "#22d3ee");
        }
        for (let i = 0; i < 5; i++) {
          const bx = 145 + i * 62;
          addRlSegment(bx + 16, 520, bx - 16, 565, "#38bdf8");
        }

        rlSpinners.push({ cx: 185, cy: 820, len: 160, halfThick: 6, angle: 0, omega: 3.1 });
        rlSpinners.push({ cx: COURSE_W - 185, cy: 820, len: 160, halfThick: 6, angle: 1.57, omega: -3.1 });
        rlSpinners.push({ cx: 270, cy: 1120, len: 220, halfThick: 7, angle: 0.4, omega: 2.6 });

        const bCoords = [
          [165, 1380], [270, 1340], [375, 1380],
          [210, 1520], [330, 1520], [270, 1660]
        ];
        for (const [bx, by] of bCoords) {
          rlBumpers.push({ x: bx, y: by, r: 23, flash: 0 });
        }

        addRlMover(270, 1900, 110, 0, 2.9, 0, 68, 0.15);
        addRlMover(270, 2140, 110, 0, 3.2, 2.2, 68, -0.15);

        for (let r = 0; r < 11; r++) {
          const odd = r % 2 === 1;
          const cols = odd ? 7 : 8;
          const span = rightWall - leftWall - 90;
          const step = span / (cols - 1);
          for (let c = 0; c < cols; c++) {
            rlPegs.push({ x: leftWall + 45 + c * step, y: 2340 + r * 54, r: 6.5, flash: 0 });
          }
        }
      } else {
        addRlSegment(leftWall, 140, 200, 240, "#f472b6");
        addRlSegment(rightWall, 140, COURSE_W - 200, 240, "#f472b6");

        addRlMover(270, 440, 125, 0, 3.0, 0.0, 76, 0);
        addRlMover(270, 680, 125, 0, 3.3, 1.5, 76, 0);
        addRlMover(270, 920, 125, 0, 2.8, 3.1, 76, 0);

        rlSpinners.push({ cx: 270, cy: 1240, len: 230, halfThick: 7, angle: 0.2, omega: -3.2 });

        addRlMover(175, 1560, 45, 55, 2.5, 0.5, 58, 0.35);
        addRlMover(COURSE_W - 175, 1560, 45, 55, 2.5, 2.5, 58, -0.35);

        rlBumpers.push({ x: 270, y: 1840, r: 28, flash: 0 });
        rlBumpers.push({ x: 155, y: 2020, r: 22, flash: 0 });
        rlBumpers.push({ x: COURSE_W - 155, y: 2020, r: 22, flash: 0 });

        rlSpinners.push({ cx: 195, cy: 2340, len: 155, halfThick: 6, angle: 0.8, omega: 3.4 });
        rlSpinners.push({ cx: COURSE_W - 195, cy: 2340, len: 155, halfThick: 6, angle: -0.8, omega: -3.4 });

        for (let r = 0; r < 9; r++) {
          const odd = r % 2 === 1;
          const cols = odd ? 6 : 7;
          const span = rightWall - leftWall - 100;
          const step = span / (cols - 1);
          for (let c = 0; c < cols; c++) {
            rlPegs.push({ x: leftWall + 50 + c * step, y: 2580 + r * 54, r: 6.5, flash: 0 });
          }
        }
      }

      const goalY = COURSE_H - 150;
      addRlSegment(leftWall, goalY - 210, 235, goalY - 10, "#facc15");
      addRlSegment(rightWall, goalY - 210, COURSE_W - 235, goalY - 10, "#facc15");
      addRlMover(270, goalY - 115, 78, 0, 3.4, 0.4, 46, 0);
      rlSpinners.push({ cx: 270, cy: goalY - 52, len: 118, halfThick: 5.5, angle: 0.5, omega: 3.0 });

      updateRlDynamicObstacles(0);
      prepareRlBalls();
    }

    function prepareRlBalls() {
      const names = parseRlNames();
      rlBalls = [];
      rlFinished = [];
      rlRecorded = false;
      rlSimTime = 0;
      rlCamY = 0;

      const count = names.length;
      const startSpan = Math.min(COURSE_W - 160, Math.max(90, (count - 1) * 44));
      const startX0 = (COURSE_W - startSpan) / 2;

      names.forEach((name, idx) => {
        const bx = count === 1 ? COURSE_W / 2 : startX0 + (startSpan * idx) / (count - 1);
        rlBalls.push({
          id: idx + 1,
          name,
          color: PALETTE[idx % PALETTE.length],
          x: bx + (Math.random() - 0.5) * 6,
          y: START_Y,
          vx: (Math.random() - 0.5) * 45,
          vy: 0,
          r: BALL_R,
          finished: false,
          rank: 0
        });
      });

      renderRlRankings();
    }

    function isRlWinnerRank(rank, total) {
      if (rlWinMode === "first") return rank === 1;
      if (rlWinMode === "last") return rank === total;
      return rank === 1;
    }

    function renderRlRankings() {
      const listEl = document.getElementById("rlRankList");
      const progEl = document.getElementById("rlProgressCount");
      if (!listEl || !progEl) return;

      const total = rlBalls.length;
      progEl.textContent = `${rlFinished.length} / ${total}`;

      if (rlFinished.length === 0) {
        listEl.innerHTML = `<div style="color:#64748b; font-size:12px;">결승선 통과 순서가 표시됩니다.</div>`;
        return;
      }

      listEl.innerHTML = rlFinished.map((b, idx) => {
        const rank = idx + 1;
        const win = isRlWinnerRank(rank, total);
        return `
          <div class="rl-rank-item ${win ? "winner" : ""}">
            <span style="min-width:24px; font-weight:800;">#${rank}</span>
            <span class="rl-dot" style="background:${b.color};"></span>
            <span style="overflow:hidden; text-overflow:ellipsis; white-space:nowrap;">${escapeHtml(b.name)}</span>
          </div>
        `;
      }).join("");
    }

    function saveRlFinishedRecord() {
      if (rlRecorded || rlFinished.length === 0) return;
      rlRecorded = true;

      const d = new Date();
      const pad = n => String(n).padStart(2, "0");
      const timeStr = `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
      const courseLabel = rlCourseType === "spiral" ? "운명의 트랙" : (rlCourseType === "pinball" ? "핀볼 협곡" : "스윙 게이트");
      const modeLabel = rlWinMode === "last" ? "마지막" : "첫번째";
      const total = rlFinished.length;
      const winners = rlFinished.filter((_, i) => isRlWinnerRank(i + 1, total)).map(b => b.name);
      const orderedNames = rlFinished.map(b => b.name);

      rlSavedRecords.unshift({
        id: `${Date.now()}_${Math.random().toString(36).slice(2, 7)}`,
        time: timeStr,
        courseLabel,
        modeLabel,
        winners,
        orderedNames
      });
      if (rlSavedRecords.length > 50) rlSavedRecords = rlSavedRecords.slice(0, 50);
      persistRlSavedRecords();
      renderRlSavedRecords();
    }

    function renderRlSavedRecords() {
      const wrap = document.getElementById("rlSavedHistoryList");
      if (!wrap) return;
      if (!rlSavedRecords.length) {
        wrap.innerHTML = `<div style="font-size:12px; color:#64748b;">저장된 이전 기록이 없습니다.</div>`;
        return;
      }
      wrap.innerHTML = rlSavedRecords.map(rec => `
        <div class="rl-history-card">
          <div style="display:flex; justify-content:space-between; color:#94a3b8; margin-bottom:4px;">
            <span>${escapeHtml(rec.time)} · <strong>${escapeHtml(rec.courseLabel)}</strong> (${escapeHtml(rec.modeLabel)})</span>
            <button type="button" class="btn-gray" style="padding:2px 7px; font-size:11px;" onclick="deleteRlRecord('${escapeHtml(rec.id)}')">삭제</button>
          </div>
          <div style="font-weight:800; color:#facc15; margin-bottom:2px;">당첨: ${escapeHtml((rec.winners || []).join(", ") || "-")}</div>
          <div style="color:#cbd5e1;">${escapeHtml((rec.orderedNames || []).map((n, i) => `#${i + 1} ${n}`).join(" → "))}</div>
        </div>
      `).join("");
    }

    function deleteRlRecord(id) {
      rlSavedRecords = rlSavedRecords.filter(r => r.id !== id);
      persistRlSavedRecords();
      renderRlSavedRecords();
    }

    function clearRlRecords() {
      rlSavedRecords = [];
      persistRlSavedRecords();
      renderRlSavedRecords();
    }

    function collideRlSegment(ball, seg, restitution = 0.78, impulseVx = 0, impulseVy = 0) {
      const dx = seg.x2 - seg.x1;
      const dy = seg.y2 - seg.y1;
      const lenSq = dx * dx + dy * dy;
      if (lenSq === 0) return false;
      let t = ((ball.x - seg.x1) * dx + (ball.y - seg.y1) * dy) / lenSq;
      t = Math.max(0, Math.min(1, t));
      const cx = seg.x1 + t * dx;
      const cy = seg.y1 + t * dy;
      const rx = ball.x - cx;
      const ry = ball.y - cy;
      const distSq = rx * rx + ry * ry;
      if (distSq <= 0.0001 || distSq >= ball.r * ball.r) return false;
      const dist = Math.sqrt(distSq);
      const nx = rx / dist;
      const ny = ry / dist;
      ball.x += nx * (ball.r - dist);
      ball.y += ny * (ball.r - dist);
      const vn = ball.vx * nx + ball.vy * ny;
      if (vn < 0) {
        ball.vx -= (1 + restitution) * vn * nx;
        ball.vy -= (1 + restitution) * vn * ny;
        ball.vx += impulseVx;
        ball.vy += impulseVy;
        if (Math.abs(ball.vx) < 30 && Math.abs(ny) > 0.72) {
          ball.vx += (ball.x < COURSE_W / 2 ? 1 : -1) * 52;
        }
        return true;
      }
      return false;
    }

    function stepRlSimulation(dt) {
      for (const p of rlPegs) if (p.flash > 0) p.flash = Math.max(0, p.flash - dt * 4.5);
      for (const b of rlBumpers) if (b.flash > 0) b.flash = Math.max(0, b.flash - dt * 4);
      if (!rlRunning) return;

      const subDt = dt / SUBSTEPS;
      for (let s = 0; s < SUBSTEPS; s++) {
        updateRlDynamicObstacles(subDt);
        for (const ball of rlBalls) {
          if (ball.finished) continue;
          ball.vy += GRAVITY * subDt;
          ball.x += ball.vx * subDt;
          ball.y += ball.vy * subDt;

          for (const seg of rlSegments) {
            if (collideRlSegment(ball, seg, 0.78) && s === 0) {
              playRlBounce(480 + (ball.id % 7) * 45, 0.025);
            }
          }

          for (const sp of rlSpinners) {
            const half = sp.len * 0.5;
            const cosA = Math.cos(sp.angle);
            const sinA = Math.sin(sp.angle);
            const seg = {
              x1: sp.cx - cosA * half, y1: sp.cy - sinA * half,
              x2: sp.cx + cosA * half, y2: sp.cy + sinA * half
            };
            const dx = seg.x2 - seg.x1, dy = seg.y2 - seg.y1;
            const lenSq = dx * dx + dy * dy;
            let t = ((ball.x - seg.x1) * dx + (ball.y - seg.y1) * dy) / lenSq;
            t = Math.max(0, Math.min(1, t));
            const px = seg.x1 + t * dx, py = seg.y1 + t * dy;
            const tangVx = -sp.omega * (py - sp.cy) * 0.45;
            const tangVy = sp.omega * (px - sp.cx) * 0.45;
            if (collideRlSegment(ball, seg, 0.92, tangVx, tangVy) && s === 0) {
              playRlBounce(390, 0.035);
            }
          }

          for (const mv of rlMovers) {
            const cosA = Math.cos(mv.angle), sinA = Math.sin(mv.angle);
            const seg = {
              x1: mv.x - cosA * mv.halfLen, y1: mv.y - sinA * mv.halfLen,
              x2: mv.x + cosA * mv.halfLen, y2: mv.y + sinA * mv.halfLen
            };
            const mvVx = (mv.x - mv.prevX) / subDt;
            const mvVy = (mv.y - mv.prevY) / subDt;
            if (collideRlSegment(ball, seg, 0.9, mvVx * 0.45, mvVy * 0.45) && s === 0) {
              playRlBounce(430, 0.035);
            }
          }

          for (const peg of rlPegs) {
            const dx = ball.x - peg.x, dy = ball.y - peg.y;
            const minD = ball.r + peg.r;
            const dSq = dx * dx + dy * dy;
            if (dSq > 0 && dSq < minD * minD) {
              const d = Math.sqrt(dSq);
              const nx = dx / d, ny = dy / d;
              ball.x += nx * (minD - d);
              ball.y += ny * (minD - d);
              const vn = ball.vx * nx + ball.vy * ny;
              if (vn < 0) {
                ball.vx -= 1.76 * vn * nx;
                ball.vy -= 1.76 * vn * ny;
                ball.vx += (Math.random() - 0.5) * 65;
                peg.flash = 1;
                if (s === 0) playRlBounce(620 + Math.random() * 160, 0.025);
              }
            }
          }

          for (const bmp of rlBumpers) {
            const dx = ball.x - bmp.x, dy = ball.y - bmp.y;
            const minD = ball.r + bmp.r;
            const dSq = dx * dx + dy * dy;
            if (dSq > 0 && dSq < minD * minD) {
              const d = Math.sqrt(dSq);
              const nx = dx / d, ny = dy / d;
              ball.x += nx * (minD - d);
              ball.y += ny * (minD - d);
              const spd = Math.max(480, Math.hypot(ball.vx, ball.vy) * 1.18);
              ball.vx = nx * spd + (Math.random() - 0.5) * 75;
              ball.vy = ny * spd;
              bmp.flash = 1;
              if (s === 0) playRlBounce(340, 0.045);
            }
          }

          if (ball.y >= COURSE_H - 150) {
            ball.finished = true;
            ball.rank = rlFinished.length + 1;
            rlFinished.push(ball);
            playRlBounce(880, 0.055);
            renderRlRankings();
            break;
          }
        }
      }

      const mainCanvas = document.getElementById("rlMainCanvas");
      if (!mainCanvas) return;
      const activeBalls = rlBalls.filter(b => !b.finished);
      const maxCamY = Math.max(0, COURSE_H - mainCanvas.height);

      if (activeBalls.length > 0) {
        const leadY = Math.max(...activeBalls.map(b => b.y));
        const targetCam = Math.max(0, Math.min(maxCamY, leadY - mainCanvas.height * 0.42));
        rlCamY += (targetCam - rlCamY) * Math.min(1, dt * 6.5);
      } else if (rlRunning) {
        rlRunning = false;
        syncRlButtonsState();
        saveRlFinishedRecord();
      }
    }

    function drawRlBoard() {
      const mainCanvas = document.getElementById("rlMainCanvas");
      const miniCanvas = document.getElementById("rlMiniCanvas");
      const pane = document.getElementById("rlMainPane");
      if (!mainCanvas || !miniCanvas || !pane) return;

      const rect = pane.getBoundingClientRect();
      if (rect.width > 100 && rect.height > 100) {
        if (mainCanvas.width !== Math.floor(rect.width) || mainCanvas.height !== Math.floor(rect.height)) {
          mainCanvas.width = Math.floor(rect.width);
          mainCanvas.height = Math.floor(rect.height);
        }
      }

      const mctx = mainCanvas.getContext("2d");
      const w = mainCanvas.width, h = mainCanvas.height;
      mctx.clearRect(0, 0, w, h);

      const offsetX = (w - COURSE_W) / 2;
      mctx.save();
      mctx.translate(offsetX, -rlCamY);
      mctx.lineCap = "round";

      for (const seg of rlSegments) {
        mctx.strokeStyle = seg.color || "#cbd5e1";
        mctx.lineWidth = 4;
        mctx.beginPath();
        mctx.moveTo(seg.x1, seg.y1);
        mctx.lineTo(seg.x2, seg.y2);
        mctx.stroke();
      }

      for (const sp of rlSpinners) {
        const half = sp.len * 0.5;
        const cosA = Math.cos(sp.angle), sinA = Math.sin(sp.angle);
        mctx.strokeStyle = "#f43f5e";
        mctx.lineWidth = sp.halfThick * 2;
        mctx.beginPath();
        mctx.moveTo(sp.cx - cosA * half, sp.cy - sinA * half);
        mctx.lineTo(sp.cx + cosA * half, sp.cy + sinA * half);
        mctx.stroke();
      }

      for (const mv of rlMovers) {
        const cosA = Math.cos(mv.angle), sinA = Math.sin(mv.angle);
        mctx.strokeStyle = "#fb923c";
        mctx.lineWidth = mv.halfThick * 2;
        mctx.beginPath();
        mctx.moveTo(mv.x - cosA * mv.halfLen, mv.y - sinA * mv.halfLen);
        mctx.lineTo(mv.x + cosA * mv.halfLen, mv.y + sinA * mv.halfLen);
        mctx.stroke();
      }

      const goalY = COURSE_H - 150;
      mctx.strokeStyle = "#facc15";
      mctx.setLineDash([8, 6]);
      mctx.lineWidth = 2.5;
      mctx.beginPath();
      mctx.moveTo(65, goalY);
      mctx.lineTo(COURSE_W - 65, goalY);
      mctx.stroke();
      mctx.setLineDash([]);

      for (const peg of rlPegs) {
        mctx.beginPath();
        mctx.arc(peg.x, peg.y, peg.r + peg.flash * 2.5, 0, Math.PI * 2);
        mctx.fillStyle = peg.flash > 0.1 ? "#fde047" : "#67e8f9";
        mctx.fill();
      }

      for (const bmp of rlBumpers) {
        mctx.beginPath();
        mctx.arc(bmp.x, bmp.y, bmp.r + bmp.flash * 4, 0, Math.PI * 2);
        mctx.fillStyle = bmp.flash > 0.1 ? "#facc15" : "#2563eb";
        mctx.fill();
      }

      for (const ball of rlBalls) {
        if (ball.finished) continue;
        mctx.beginPath();
        mctx.arc(ball.x, ball.y, ball.r, 0, Math.PI * 2);
        mctx.fillStyle = ball.color;
        mctx.fill();
        mctx.lineWidth = 2;
        mctx.strokeStyle = "#ffffff";
        mctx.stroke();

        mctx.font = "800 13px '맑은 고딕', Malgun Gothic, sans-serif";
        mctx.textAlign = "center";
        mctx.textBaseline = "bottom";
        mctx.fillStyle = "#ffffff";
        mctx.fillText(ball.name, ball.x, ball.y - ball.r - 4);
      }

      mctx.restore();

      const mmctx = miniCanvas.getContext("2d");
      const mw = miniCanvas.width, mh = miniCanvas.height;
      mmctx.clearRect(0, 0, mw, mh);

      const scale = Math.min((mw - 18) / COURSE_W, (mh - 20) / COURSE_H);
      const drawW = COURSE_W * scale, drawH = COURSE_H * scale;
      const ox = (mw - drawW) / 2, oy = (mh - drawH) / 2;

      mmctx.strokeStyle = "#334155";
      mmctx.lineWidth = 1;
      mmctx.strokeRect(ox, oy, drawW, drawH);

      mmctx.strokeStyle = "#94a3b8";
      mmctx.lineWidth = 1.4;
      for (const seg of rlSegments) {
        mmctx.beginPath();
        mmctx.moveTo(ox + seg.x1 * scale, oy + seg.y1 * scale);
        mmctx.lineTo(ox + seg.x2 * scale, oy + seg.y2 * scale);
        mmctx.stroke();
      }

      mmctx.fillStyle = "#67e8f9";
      for (const peg of rlPegs) {
        mmctx.beginPath();
        mmctx.arc(ox + peg.x * scale, oy + peg.y * scale, 1.4, 0, Math.PI * 2);
        mmctx.fill();
      }

      mmctx.fillStyle = "#3b82f6";
      for (const bmp of rlBumpers) {
        mmctx.beginPath();
        mmctx.arc(ox + bmp.x * scale, oy + bmp.y * scale, 2.3, 0, Math.PI * 2);
        mmctx.fill();
      }

      mmctx.strokeStyle = "#f43f5e";
      for (const sp of rlSpinners) {
        const half = sp.len * 0.5;
        const cosA = Math.cos(sp.angle), sinA = Math.sin(sp.angle);
        mmctx.beginPath();
        mmctx.moveTo(ox + (sp.cx - cosA * half) * scale, oy + (sp.cy - sinA * half) * scale);
        mmctx.lineTo(ox + (sp.cx + cosA * half) * scale, oy + (sp.cy + sinA * half) * scale);
        mmctx.stroke();
      }

      mmctx.strokeStyle = "#fb923c";
      for (const mv of rlMovers) {
        const cosA = Math.cos(mv.angle), sinA = Math.sin(mv.angle);
        mmctx.beginPath();
        mmctx.moveTo(ox + (mv.x - cosA * mv.halfLen) * scale, oy + (mv.y - sinA * mv.halfLen) * scale);
        mmctx.lineTo(ox + (mv.x + cosA * mv.halfLen) * scale, oy + (mv.y + sinA * mv.halfLen) * scale);
        mmctx.stroke();
      }

      mmctx.strokeStyle = "#38bdf8";
      mmctx.lineWidth = 1.5;
      mmctx.strokeRect(ox, oy + rlCamY * scale, drawW, Math.min(drawH, mainCanvas.height * scale));

      for (const ball of rlBalls) {
        if (ball.finished) continue;
        mmctx.beginPath();
        mmctx.arc(ox + ball.x * scale, oy + ball.y * scale, 3, 0, Math.PI * 2);
        mmctx.fillStyle = ball.color;
        mmctx.fill();
      }
    }

    function rlLoop(now) {
      if (currentMode !== "roulette") {
        rlAnimId = null;
        return;
      }
      const dt = Math.min(0.033, (now - (rlLastFrameTime || now)) / 1000);
      rlLastFrameTime = now;
      stepRlSimulation(dt);
      drawRlBoard();
      rlAnimId = requestAnimationFrame(rlLoop);
    }

    function syncRlButtonsState() {
      const startBtn = document.getElementById("rlStartBtn");
      const shuffleBtn = document.getElementById("rlShuffleBtn");
      const courseSel = document.getElementById("rlCourseSelect");
      if (startBtn) startBtn.disabled = rlRunning;
      if (shuffleBtn) shuffleBtn.disabled = rlRunning;
      if (courseSel) courseSel.disabled = rlRunning;
    }

    function onRlNamesInput(val) {
      rlNamesText = val;
      const names = parseRlNames();
      if (!rlRunning && rlFinished.length === 0) {
        const count = names.length;
        const startSpan = Math.min(COURSE_W - 160, Math.max(90, (count - 1) * 44));
        const startX0 = (COURSE_W - startSpan) / 2;
        rlBalls = names.map((name, idx) => {
          const existing = rlBalls[idx];
          const bx = count === 1 ? COURSE_W / 2 : startX0 + (startSpan * idx) / (count - 1);
          return {
            id: idx + 1, name, color: PALETTE[idx % PALETTE.length],
            x: existing ? existing.x : bx, y: START_Y,
            vx: existing ? existing.vx : 0, vy: existing ? existing.vy : 0,
            r: BALL_R, finished: false, rank: 0
          };
        });
        renderRlRankings();
        return;
      }
      rlBalls.forEach((b, idx) => {
        if (idx < names.length) b.name = names[idx];
        else if (!b.finished) b.name = `#${b.id}`;
      });
      renderRlRankings();
    }

    function shuffleRlNames() {
      if (rlRunning) return;
      const arr = parseRlNames();
      for (let i = arr.length - 1; i > 0; i--) {
        const j = Math.floor(Math.random() * (i + 1));
        [arr[i], arr[j]] = [arr[j], arr[i]];
      }
      rlNamesText = arr.join(", ");
      const inp = document.getElementById("rlNamesInput");
      if (inp) inp.value = rlNamesText;
      prepareRlBalls();
    }

    function startRlRace() {
      if (rlRunning) return;
      if (rlBalls.length === 0 || rlBalls.every(b => b.finished)) {
        prepareRlBalls();
      }
      rlRecorded = false;
      rlRunning = true;
      syncRlButtonsState();
      playRlBounce(760, 0.06);
    }

    function resetRlRace() {
      rlRunning = false;
      syncRlButtonsState();
      prepareRlBalls();
    }

    function renderRouletteView(container) {
      loadRlSavedRecords();
      container.innerHTML = `
        <div class="roulette-stage">
          <div class="rl-mini-pane">
            <canvas id="rlMiniCanvas" width="140" height="580"></canvas>
          </div>
          <div class="rl-main-pane" id="rlMainPane">
            <canvas id="rlMainCanvas" width="820" height="600"></canvas>
          </div>
          <div class="rl-rank-pane">
            <div class="rl-rank-head">
              <span>순위</span>
              <span id="rlProgressCount">0 / 0</span>
            </div>
            <div id="rlRankList"></div>
          </div>
        </div>

        <div class="card">
          <div class="rl-controls">
            <div>
              <div style="font-size:12px; color:#94a3b8; margin-bottom:6px; display:flex; justify-content:space-between;">
                <span>이름을 입력하세요 (쉼표 또는 줄바꿈 구분)</span>
                <span style="color:#38bdf8;"></span>
              </div>
              <textarea id="rlNamesInput" style="width:100%; height:84px; resize:none;" oninput="onRlNamesInput(this.value)">${escapeHtml(rlNamesText)}</textarea>
            </div>

            <div style="display:flex; flex-direction:column; justify-content:center; gap:10px; font-size:13px;">
              <div style="display:flex; align-items:center; gap:10px;">
                <span style="width:72px; color:#cbd5e1; font-weight:700;">코스</span>
                <select id="rlCourseSelect" onchange="rlCourseType = this.value; buildRlCourse();">
                  <option value="spiral" ${rlCourseType === "spiral" ? "selected" : ""}>운명의 트랙</option>
                  <option value="pinball" ${rlCourseType === "pinball" ? "selected" : ""}>핀볼 협곡</option>
                  <option value="gate" ${rlCourseType === "gate" ? "selected" : ""}>스윙 게이트</option>
                </select>
              </div>
              <div style="display:flex; align-items:center; gap:10px;">
                <span style="width:72px; color:#cbd5e1; font-weight:700;">순위</span>
                <select id="rlWinModeSelect" onchange="rlWinMode = this.value; renderRlRankings();">
                  <option value="first" ${rlWinMode === "first" ? "selected" : ""}>첫번째</option>
                  <option value="last" ${rlWinMode === "last" ? "selected" : ""}>마지막</option>
                </select>
              </div>
              <div style="display:flex; align-items:center; gap:10px;">
                <span style="width:72px; color:#cbd5e1; font-weight:700;">사운드</span>
                <button type="button" class="btn-gray" style="padding:5px 10px;" onclick="rlSoundOn = !rlSoundOn; this.textContent = rlSoundOn ? 'ON' : 'OFF';">${rlSoundOn ? "ON" : "OFF"}</button>
              </div>
            </div>

            <div style="display:flex; flex-direction:column; justify-content:flex-end; gap:8px; min-width:170px;">
              <div style="display:flex; gap:8px;">
                <button type="button" class="btn-gray" id="rlShuffleBtn" style="flex:1;" onclick="shuffleRlNames()">섞기</button>
                <button type="button" class="btn-green" id="rlStartBtn" style="flex:1.3;" onclick="startRlRace()">▶ 시작</button>
              </div>
              <button type="button" class="btn-gray" onclick="resetRlRace()">초기화</button>
            </div>
          </div>

          <div style="border-top:1px solid #243044; padding-top:12px;">
            <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:8px;">
              <strong style="font-size:13px;">이전 추첨 기록</strong>
              <button type="button" class="btn-red" style="padding:5px 10px; font-size:12px;" onclick="clearRlRecords()">전체 기록 삭제</button>
            </div>
            <div class="rl-history-list" id="rlSavedHistoryList"></div>
          </div>
        </div>
      `;

      buildRlCourse();
      renderRlSavedRecords();
      syncRlButtonsState();
      if (rlAnimId) cancelAnimationFrame(rlAnimId);
      rlLastFrameTime = performance.now();
      rlAnimId = requestAnimationFrame(rlLoop);
    }

    window.addEventListener("beforeunload", () => {
      sendPresence(false);
    });

    setInterval(() => sendPresence(true), 12000);

    renderTabs();
    updateAuthUI();
    sendPresence(true);
    fetchState(true);
    connectStream();
  </script>
</body>
</html>
"""
