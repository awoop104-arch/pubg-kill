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
    ("pinball", "팀추첨", 0),
]

TEAM_MODES = [
    ("solo", "솔로", 1),
    ("duo", "듀오", 2),
    ("squad", "스쿼드", 4),
]

MAX_ROUNDS = 50
LOTTERY_TEAM_COUNT = 10
LOTTERY_TIERS = ["1티어", "2티어", "3티어", "4티어"]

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


def default_team_lottery_data():
    empty_slots = [{"name": "", "tier": ""} for _ in range(LOTTERY_TEAM_COUNT)]
    return {
        "inputs": {t: "" for t in LOTTERY_TIERS},
        "drawn": {t: [] for t in LOTTERY_TIERS},
        "slots": {t: [dict(item) for item in empty_slots] for t in LOTTERY_TIERS},
        "next_team_idx": {t: 0 for t in LOTTERY_TIERS},
    }


def normalize_team_lottery_data(raw_tl):
    base = default_team_lottery_data()
    if not isinstance(raw_tl, dict):
        return base

    raw_inputs = raw_tl.get("inputs", {})
    if isinstance(raw_inputs, dict):
        for t in LOTTERY_TIERS:
            if t in raw_inputs:
                base["inputs"][t] = str(raw_inputs.get(t) or "")

    raw_drawn = raw_tl.get("drawn", {})
    if isinstance(raw_drawn, dict):
        for t in LOTTERY_TIERS:
            items = raw_drawn.get(t, [])
            if isinstance(items, list):
                cleaned = []
                for x in items:
                    s = str(x or "").strip()
                    if s and s not in cleaned:
                        cleaned.append(s)
                base["drawn"][t] = cleaned

    raw_slots = raw_tl.get("slots", {})
    if isinstance(raw_slots, dict):
        for t in LOTTERY_TIERS:
            items = raw_slots.get(t, [])
            slot_list = [{"name": "", "tier": ""} for _ in range(LOTTERY_TEAM_COUNT)]
            if isinstance(items, list):
                for idx in range(min(LOTTERY_TEAM_COUNT, len(items))):
                    entry = items[idx]
                    if isinstance(entry, dict):
                        slot_list[idx] = {
                            "name": str(entry.get("name") or "").strip(),
                            "tier": str(entry.get("tier") or t).strip() or t,
                        }
                    elif isinstance(entry, str):
                        s = entry.strip()
                        slot_list[idx] = {"name": s, "tier": t if s else ""}
            base["slots"][t] = slot_list

    raw_next = raw_tl.get("next_team_idx", {})
    if isinstance(raw_next, dict):
        for t in LOTTERY_TIERS:
            try:
                val = int(raw_next.get(t, 0))
                base["next_team_idx"][t] = max(0, min(LOTTERY_TEAM_COUNT, val))
            except Exception:
                base["next_team_idx"][t] = 0

    return base


def default_mode_data():
    return {
        "team_count": 2,
        "teams": [],
    }


def default_scoreboard_data():
    return {
        "active_team_mode": "solo",
        "view_style": "table",
        "show_team_pct": True,
        "show_personal_pct": False,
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

    if "show_team_pct" in raw_sb:
        base["show_team_pct"] = bool(raw_sb.get("show_team_pct"))
    if "show_personal_pct" in raw_sb:
        base["show_personal_pct"] = bool(raw_sb.get("show_personal_pct"))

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
        "team_lottery": normalize_team_lottery_data(src.get("team_lottery")),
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
        legacy["team_lottery"] = raw.get("team_lottery")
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


class TeamLotteryPayload(BaseModel):
    inputs: dict = {}
    drawn: dict = {}
    slots: dict = {}
    next_team_idx: dict = {}


class ScoreboardPayload(BaseModel):
    active_team_mode: str = "solo"
    view_style: str = "table"
    show_team_pct: bool = True
    show_personal_pct: bool = False
    target_score: int = 300
    big_map_points: int = 8
    small_map_points: int = 5
    team_targets_by_mode: dict = {}
    rounds_by_mode: dict = {}


app = FastAPI(title="PUBG SKL")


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
def get_state(request: Request, channel: str = "kill1", client_id: str = "", in_lobby: int = 0):
    ch_id = channel if channel in VALID_CHANNELS else "kill1"
    cid = (client_id or request.headers.get("X-Client-Id") or "").strip()
    logged_in = is_logged_in(request)

    with FILE_LOCK:
        if cid:
            if int(in_lobby or 0) == 1:
                for c_id, _, _ in CHANNELS:
                    touch_presence(c_id, cid, remove=True)
            else:
                touch_presence(ch_id, cid, remove=False)

        db_obj = load_db()
        version = STATE_VERSION
        ch_data = db_obj["channels"][ch_id]
        shared_tier_board = db_obj["tier_board"]

        channels_meta = []
        for c_id, c_label, c_desc in CHANNELS:
            channels_meta.append({
                "id": c_id,
                "label": c_label,
                "desc": c_desc,
                "full_edit": logged_in,
                "scoreboard_edit": True,
                "viewer_count": get_channel_viewer_count(c_id),
            })

    return {
        "version": version,
        "channel": ch_id,
        "channels_meta": channels_meta,
        "logged_in": logged_in,
        "full_edit": logged_in,
        "scoreboard_edit": True,
        "modes_meta": [
            {"key": k, "label": label, "max_members": max_m}
            for k, label, max_m in MODES
        ],
        "team_modes_meta": [
            {"key": k, "label": label, "max_members": max_m}
            for k, label, max_m in TEAM_MODES
        ],
        "max_rounds": MAX_ROUNDS,
        "tier_groups": [
            {"group": g, "tiers": sub}
            for g, sub in TIER_GROUPS
        ],
        "tiers": TIERS,
        "tier_board": shared_tier_board,
        "data": {
            "modes": ch_data["modes"],
            "tier_board": shared_tier_board,
            "scoreboard": ch_data["scoreboard"],
            "team_lottery": ch_data["team_lottery"],
        },
    }


@app.put("/api/modes/{mode_key}")
def update_mode(mode_key: str, payload: ModeStatePayload, request: Request, channel: str = "kill1"):
    require_full_edit(request)
    ch_id = channel if channel in VALID_CHANNELS else "kill1"
    valid_keys = {k for k, _, _ in TEAM_MODES}
    if mode_key not in valid_keys:
        raise HTTPException(status_code=400, detail="지원하지 않는 모드입니다.")

    count = max(2, min(10, int(payload.team_count)))
    with FILE_LOCK:
        db_obj = load_db()
        ch_data = db_obj["channels"][ch_id]
        ch_data["modes"][mode_key] = {
            "team_count": count,
            "teams": payload.teams,
        }
        save_db(db_obj)
        version = STATE_VERSION
        ch_data = db_obj["channels"][ch_id]
        shared_tier_board = db_obj["tier_board"]
    return {
        "ok": True,
        "version": version,
        "mode": mode_key,
        "data": {
            "modes": ch_data["modes"],
            "tier_board": shared_tier_board,
            "scoreboard": ch_data["scoreboard"],
            "team_lottery": ch_data["team_lottery"],
        },
    }


@app.post("/api/modes/{mode_key}/reset")
def reset_mode(mode_key: str, request: Request, channel: str = "kill1"):
    require_full_edit(request)
    ch_id = channel if channel in VALID_CHANNELS else "kill1"
    valid_keys = {k for k, _, _ in TEAM_MODES}
    if mode_key not in valid_keys:
        raise HTTPException(status_code=400, detail="지원하지 않는 모드입니다.")

    with FILE_LOCK:
        db_obj = load_db()
        ch_data = db_obj["channels"][ch_id]
        ch_data["modes"][mode_key] = default_mode_data()
        save_db(db_obj)
        version = STATE_VERSION
        ch_data = db_obj["channels"][ch_id]
        shared_tier_board = db_obj["tier_board"]
    return {
        "ok": True,
        "version": version,
        "mode": mode_key,
        "data": {
            "modes": ch_data["modes"],
            "tier_board": shared_tier_board,
            "scoreboard": ch_data["scoreboard"],
            "team_lottery": ch_data["team_lottery"],
        },
    }


@app.put("/api/tier-board")
def update_tier_board(payload: TierBoardPayload, request: Request, channel: str = "kill1"):
    require_full_edit(request)
    ch_id = channel if channel in VALID_CHANNELS else "kill1"
    with FILE_LOCK:
        db_obj = load_db()
        db_obj["tier_board_initialized"] = True
        db_obj["tier_board"] = normalize_tier_board(payload.tier_board, is_initialized=True)
        save_db(db_obj)
        version = STATE_VERSION
        ch_data = db_obj["channels"][ch_id]
        shared_tier_board = db_obj["tier_board"]
    return {
        "ok": True,
        "version": version,
        "tier_board": shared_tier_board,
        "data": {
            "modes": ch_data["modes"],
            "tier_board": shared_tier_board,
            "scoreboard": ch_data["scoreboard"],
            "team_lottery": ch_data["team_lottery"],
        },
    }


@app.post("/api/tier-board/reset")
def reset_tier_board(request: Request, channel: str = "kill1"):
    require_full_edit(request)
    ch_id = channel if channel in VALID_CHANNELS else "kill1"
    with FILE_LOCK:
        db_obj = load_db()
        db_obj["tier_board_initialized"] = True
        db_obj["tier_board"] = default_tier_board()
        save_db(db_obj)
        version = STATE_VERSION
        ch_data = db_obj["channels"][ch_id]
        shared_tier_board = db_obj["tier_board"]
    return {
        "ok": True,
        "version": version,
        "tier_board": shared_tier_board,
        "data": {
            "modes": ch_data["modes"],
            "tier_board": shared_tier_board,
            "scoreboard": ch_data["scoreboard"],
            "team_lottery": ch_data["team_lottery"],
        },
    }


@app.put("/api/team-lottery")
def update_team_lottery(payload: TeamLotteryPayload, request: Request, channel: str = "kill1"):
    ch_id = channel if channel in VALID_CHANNELS else "kill1"
    with FILE_LOCK:
        db_obj = load_db()
        ch_data = db_obj["channels"][ch_id]
        ch_data["team_lottery"] = normalize_team_lottery_data({
            "inputs": payload.inputs,
            "drawn": payload.drawn,
            "slots": payload.slots,
            "next_team_idx": payload.next_team_idx,
        })
        save_db(db_obj)
        version = STATE_VERSION
        ch_data = db_obj["channels"][ch_id]
        shared_tier_board = db_obj["tier_board"]
    return {
        "ok": True,
        "version": version,
        "data": {
            "modes": ch_data["modes"],
            "tier_board": shared_tier_board,
            "scoreboard": ch_data["scoreboard"],
            "team_lottery": ch_data["team_lottery"],
        },
    }


@app.put("/api/scoreboard")
def update_scoreboard(payload: ScoreboardPayload, request: Request, channel: str = "kill1"):
    ch_id = channel if channel in VALID_CHANNELS else "kill1"
    with FILE_LOCK:
        db_obj = load_db()
        ch_data = db_obj["channels"][ch_id]
        ch_data["scoreboard"] = normalize_scoreboard_data({
            "active_team_mode": payload.active_team_mode,
            "view_style": payload.view_style,
            "show_team_pct": payload.show_team_pct,
            "show_personal_pct": payload.show_personal_pct,
            "target_score": payload.target_score,
            "big_map_points": payload.big_map_points,
            "small_map_points": payload.small_map_points,
            "team_targets_by_mode": payload.team_targets_by_mode,
            "rounds_by_mode": payload.rounds_by_mode,
        })
        save_db(db_obj)
        version = STATE_VERSION
        ch_data = db_obj["channels"][ch_id]
        shared_tier_board = db_obj["tier_board"]
    return {
        "ok": True,
        "version": version,
        "data": {
            "modes": ch_data["modes"],
            "tier_board": shared_tier_board,
            "scoreboard": ch_data["scoreboard"],
            "team_lottery": ch_data["team_lottery"],
        },
    }


@app.post("/api/scoreboard/reset")
def reset_scoreboard(request: Request, channel: str = "kill1"):
    require_full_edit(request)
    ch_id = channel if channel in VALID_CHANNELS else "kill1"
    with FILE_LOCK:
        db_obj = load_db()
        ch_data = db_obj["channels"][ch_id]
        sb = normalize_scoreboard_data(ch_data.get("scoreboard"))
        active = sb.get("active_team_mode", "solo")
        sb["rounds_by_mode"][active] = {}
        ch_data["scoreboard"] = sb
        save_db(db_obj)
        version = STATE_VERSION
        ch_data = db_obj["channels"][ch_id]
        shared_tier_board = db_obj["tier_board"]
    return {
        "ok": True,
        "version": version,
        "data": {
            "modes": ch_data["modes"],
            "tier_board": shared_tier_board,
            "scoreboard": ch_data["scoreboard"],
            "team_lottery": ch_data["team_lottery"],
        },
    }


@app.get("/api/stream")
async def stream_state(request: Request, channel: str = "kill1", client_id: str = "", in_lobby: int = 0):
    ch_id = channel if channel in VALID_CHANNELS else "kill1"
    cid = (client_id or request.query_params.get("client_id") or "").strip()
    token = request.headers.get("X-Edit-Token") or request.query_params.get("edit_token") or ""
    logged_in = verify_edit_token(token)
    lobby_flag = int(in_lobby or 0) == 1

    async def event_generator():
        last_sent_version = -1
        last_ping = time.monotonic()
        while True:
            if await request.is_disconnected():
                if cid:
                    with FILE_LOCK:
                        for c_id, _, _ in CHANNELS:
                            touch_presence(c_id, cid, remove=True)
                break

            with FILE_LOCK:
                if cid:
                    if lobby_flag:
                        for c_id, _, _ in CHANNELS:
                            touch_presence(c_id, cid, remove=True)
                    else:
                        touch_presence(ch_id, cid, remove=False)

                current_version = STATE_VERSION
                if current_version != last_sent_version:
                    db_obj = load_db()
                    ch_data = db_obj["channels"][ch_id]
                    shared_tier_board = db_obj["tier_board"]
                    current_payload = {
                        "version": current_version,
                        "channel": ch_id,
                        "logged_in": logged_in,
                        "full_edit": logged_in,
                        "scoreboard_edit": True,
                        "tier_board": shared_tier_board,
                        "data": {
                            "modes": ch_data["modes"],
                            "tier_board": shared_tier_board,
                            "scoreboard": ch_data["scoreboard"],
                            "team_lottery": ch_data["team_lottery"],
                        },
                    }
                else:
                    current_payload = None

            if current_payload is not None:
                last_sent_version = current_version
                yield f"data: {json.dumps(current_payload, ensure_ascii=False)}\n\n"
                last_ping = time.monotonic()
            elif time.monotonic() - last_ping >= 15:
                yield ": keepalive\n\n"
                last_ping = time.monotonic()

            await asyncio.sleep(0.3)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        },
    )


HTML_PAGE = r"""<!DOCTYPE html>
<html lang="ko">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>PUBG SKL</title>
  <style>
    :root {
      --bg-page: #f3f5f8;
      --bg-card: #ffffff;
      --bg-subtle: #f8fafc;
      --bg-muted: #fcfcfd;
      --bg-input: #ffffff;
      --bg-btn: #f8fafc;
      --bg-btn-hover: #eef2f6;
      --bg-tab-active: #1e293b;
      --bg-thead: #1e293b;
      --bg-thead-sticky: #0f172a;
      --text-main: #1e242b;
      --text-strong: #0f172a;
      --text-muted: #475569;
      --text-soft: #334155;
      --border-main: #e2e8f0;
      --border-strong: #cbd5e1;
      --border-soft: #f1f5f9;
      --pill-bg: #e2e8f0;
      --pill-text: #0f172a;
      --accent-teal: #0f766e;
      --accent-teal-bg: #f0fdfa;
      --accent-teal-border: #99f6e4;
      --danger-text: #b91c1c;
      --danger-border: #fca5a5;
      --shadow-card: 0 1px 2px rgba(15, 23, 42, 0.04);
      --board-bg: #ffffff;
      --board-border: #222222;
      --board-text: #111111;
    }

    body.dark-mode {
      --bg-page: #0b111b;
      --bg-card: #131c2b;
      --bg-subtle: #182336;
      --bg-muted: #151f30;
      --bg-input: #0e1624;
      --bg-btn: #1c293e;
      --bg-btn-hover: #253652;
      --bg-tab-active: #3b82f6;
      --bg-thead: #0d1421;
      --bg-thead-sticky: #090e18;
      --text-main: #e2e8f0;
      --text-strong: #f8fafc;
      --text-muted: #94a3b8;
      --text-soft: #cbd5e1;
      --border-main: #25344d;
      --border-strong: #334666;
      --border-soft: #1e2b42;
      --pill-bg: #1e2c42;
      --pill-text: #e2e8f0;
      --accent-teal: #2dd4bf;
      --accent-teal-bg: #0f292b;
      --accent-teal-border: #134e4a;
      --danger-text: #fca5a5;
      --danger-border: #7f1d1d;
      --shadow-card: 0 1px 3px rgba(0, 0, 0, 0.35);
      --board-bg: #111927;
      --board-border: #64748b;
      --board-text: #f8fafc;
    }

    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: "맑은 고딕", Malgun Gothic, -apple-system, BlinkMacSystemFont, sans-serif;
      background: var(--bg-page);
      color: var(--text-main);
      transition: background-color 0.16s ease, color 0.16s ease;
    }
    .wrap {
      max-width: 1380px;
      margin: 0 auto;
      padding: 16px 14px 44px;
    }
    header {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
      margin-bottom: 12px;
    }
    .title-area {
      display: flex;
      align-items: center;
      gap: 10px;
      flex-wrap: wrap;
    }
    h1 {
      margin: 0;
      font-size: 22px;
      font-weight: 800;
      letter-spacing: -0.3px;
      color: var(--text-strong);
    }
    .channel-pill {
      padding: 4px 10px;
      border-radius: 999px;
      background: var(--pill-bg);
      color: var(--pill-text);
      font-size: 12px;
      font-weight: 800;
    }
    .dark-toggle-label {
      display: inline-flex;
      align-items: center;
      gap: 5px;
      padding: 5px 10px;
      border-radius: 999px;
      background: var(--bg-card);
      border: 1px solid var(--border-strong);
      font-size: 12px;
      font-weight: 700;
      color: var(--text-strong);
      cursor: pointer;
      user-select: none;
    }
    .dark-toggle-label input {
      margin: 0;
      width: 14px;
      height: 14px;
      cursor: pointer;
    }
    .tabs {
      display: flex;
      gap: 6px;
      flex-wrap: wrap;
    }
    .tab-btn {
      padding: 7px 14px;
      border: 1px solid var(--border-strong);
      background: var(--bg-card);
      color: var(--text-soft);
      border-radius: 8px;
      font-size: 13px;
      font-weight: 700;
      cursor: pointer;
    }
    .tab-btn.active {
      background: var(--bg-tab-active);
      color: #fff;
      border-color: var(--bg-tab-active);
    }
    .submode-pills {
      display: inline-flex;
      gap: 5px;
      flex-wrap: wrap;
    }
    .pill-btn {
      padding: 4px 10px;
      border: 1px solid var(--border-strong);
      background: var(--bg-card);
      color: var(--text-soft);
      border-radius: 999px;
      font-size: 12px;
      font-weight: 700;
      cursor: pointer;
    }
    .pill-btn.active {
      background: #0f766e;
      color: #fff;
      border-color: #0f766e;
    }
    .pct-opt-group {
      display: inline-flex;
      align-items: center;
      gap: 8px;
      padding: 3px 8px;
      border: 1px solid var(--border-strong);
      border-radius: 999px;
      background: var(--bg-subtle);
    }
    .pct-chk-label {
      display: inline-flex;
      align-items: center;
      gap: 3px;
      font-size: 11.5px;
      font-weight: 700;
      color: var(--text-strong);
      cursor: pointer;
      user-select: none;
    }
    .pct-chk-label input {
      width: 13px;
      height: 13px;
      margin: 0;
      cursor: pointer;
    }
    .target-inline {
      display: inline-flex;
      align-items: center;
      gap: 4px;
      font-size: 12px;
      font-weight: 700;
      color: var(--text-strong);
    }
    .team-target-inline {
      display: inline-flex;
      align-items: center;
      gap: 4px;
      font-size: 11.5px;
      font-weight: 700;
      color: var(--text-strong);
    }
    .target-input {
      width: 64px !important;
      padding: 3px 5px !important;
      font-size: 11.5px !important;
      font-weight: 700;
      text-align: center;
    }
    .pts-input {
      width: 54px !important;
      padding: 4px 5px !important;
      font-size: 12px !important;
      font-weight: 700;
      text-align: center;
    }
    .stat-num-input {
      width: 72px !important;
      padding: 5px 6px !important;
      font-size: 13px !important;
      font-weight: 700;
      text-align: right;
    }
    .info-text {
      font-size: 12.5px;
      color: var(--text-muted);
    }
    .card {
      background: var(--bg-card);
      border: 1px solid var(--border-main);
      border-radius: 12px;
      padding: 12px 14px;
      margin-bottom: 12px;
      box-shadow: var(--shadow-card);
    }
    .auth-row {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
    }
    .auth-left {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 8px;
    }
    .lock-badge {
      display: inline-flex;
      align-items: center;
      gap: 6px;
      font-size: 12px;
      font-weight: 700;
      padding: 4px 10px;
      border-radius: 999px;
    }
    .lock-badge.locked {
      color: #991b1b;
      background: #fef2f2;
      border: 1px solid #fecaca;
    }
    body.dark-mode .lock-badge.locked {
      color: #fca5a5;
      background: #331318;
      border-color: #7f1d1d;
    }
    .lock-badge.unlocked {
      color: #1d4ed8;
      background: #eff6ff;
      border: 1px solid #bfdbfe;
    }
    body.dark-mode .lock-badge.unlocked {
      color: #93c5fd;
      background: #132544;
      border-color: #1e40af;
    }
    .settings-row {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
    }
    .settings-left {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 8px;
    }
    .settings-actions {
      display: flex;
      align-items: center;
      gap: 8px;
    }
    input[type="text"], input[type="password"], input[type="number"], select, textarea {
      padding: 6px 8px;
      border: 1px solid var(--border-strong);
      border-radius: 7px;
      font-size: 13px;
      background: var(--bg-input);
      color: var(--text-strong);
    }
    input[type="password"] {
      width: 130px;
    }
    input[type="number"] {
      width: 68px;
    }
    input:disabled, select:disabled, textarea:disabled, button:disabled {
      opacity: 0.55;
      cursor: not-allowed;
    }
    button {
      padding: 6px 12px;
      border-radius: 8px;
      border: 1px solid var(--border-strong);
      background: var(--bg-btn);
      color: var(--text-strong);
      font-size: 12.5px;
      font-weight: 600;
      cursor: pointer;
    }
    button:hover:not(:disabled) {
      background: var(--bg-btn-hover);
    }
    button.primary {
      background: var(--bg-tab-active);
      color: #fff;
      border-color: var(--bg-tab-active);
    }
    button.danger {
      background: var(--bg-card);
      border-color: var(--danger-border);
      color: var(--danger-text);
    }

    .lobby-grid {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(240px, 1fr));
      gap: 12px;
      margin-top: 12px;
    }
    .lobby-card {
      background: var(--bg-card);
      border: 1px solid var(--border-strong);
      border-radius: 12px;
      padding: 16px;
      cursor: pointer;
      transition: transform 0.12s ease, border-color 0.12s ease;
    }
    .lobby-card:hover {
      transform: translateY(-2px);
      border-color: var(--text-strong);
    }
    .lobby-card-top {
      display: flex;
      justify-content: space-between;
      align-items: center;
      margin-bottom: 8px;
    }
    .lobby-card-title {
      font-size: 17px;
      font-weight: 800;
      color: var(--text-strong);
    }
    .lobby-card-desc {
      font-size: 13px;
      color: var(--text-muted);
      margin-bottom: 10px;
    }

    .team-header {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
      margin-bottom: 10px;
      padding-bottom: 8px;
      border-bottom: 1px solid var(--border-soft);
    }
    .team-title-group {
      display: flex;
      align-items: center;
      gap: 8px;
      flex-wrap: wrap;
    }
    .team-badge {
      font-weight: 800;
      font-size: 15px;
      color: var(--text-strong);
      margin-right: 4px;
    }
    .team-right {
      display: flex;
      align-items: center;
      gap: 10px;
      flex-wrap: wrap;
    }
    .summary-text {
      font-size: 13px;
      font-weight: 700;
      color: var(--accent-teal);
    }
    .member-row {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 8px;
      padding: 5px 0;
    }
    .slot-label {
      width: 42px;
      font-size: 13px;
      font-weight: 700;
      color: var(--text-muted);
    }
    .member-name {
      width: 175px;
    }
    .field-label {
      font-size: 13px;
      color: var(--text-muted);
      margin-left: 4px;
    }
    .live-badge {
      display: inline-flex;
      align-items: center;
      gap: 6px;
      font-size: 11.5px;
      font-weight: 600;
      color: var(--accent-teal);
      background: var(--accent-teal-bg);
      border: 1px solid var(--accent-teal-border);
      padding: 3px 9px;
      border-radius: 999px;
    }
    .live-dot {
      width: 7px;
      height: 7px;
      border-radius: 50%;
      background: #14b8a6;
    }

    .tier-groups-wrap {
      display: grid;
      grid-template-columns: repeat(2, minmax(0, 1fr));
      gap: 12px;
    }
    @media (max-width: 980px) {
      .tier-groups-wrap {
        grid-template-columns: 1fr;
      }
    }
    .tier-group-card {
      background: var(--bg-card);
      border: 1px solid var(--border-main);
      border-radius: 12px;
      overflow: hidden;
      box-shadow: var(--shadow-card);
    }
    .tier-group-banner {
      display: flex;
      align-items: center;
      justify-content: space-between;
      padding: 9px 12px;
      background: var(--bg-thead);
      color: #fff;
      font-weight: 800;
      font-size: 14px;
    }
    .tier-group-count {
      font-size: 12px;
      font-weight: 700;
      color: #cbd5e1;
    }
    .subtier-cols {
      display: grid;
      gap: 1px;
      background: var(--border-main);
    }
    .subtier-cols.cols-4 {
      grid-template-columns: repeat(4, minmax(0, 1fr));
    }
    .subtier-cols.cols-1 {
      grid-template-columns: minmax(0, 1fr);
    }
    .subtier-col {
      background: var(--bg-card);
      display: flex;
      flex-direction: column;
      justify-content: space-between;
      min-width: 0;
    }
    .subtier-col-header {
      padding: 6px 6px;
      text-align: center;
      font-size: 12px;
      font-weight: 800;
      color: var(--text-strong);
      background: var(--bg-subtle);
      border-bottom: 1px solid var(--border-main);
    }
    .subtier-vertical-list {
      padding: 6px;
      display: flex;
      flex-direction: column;
      gap: 4px;
      flex: 1;
      min-height: 84px;
    }
    .vertical-member-item {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 4px;
      padding: 4px 6px;
      border: 1px solid var(--border-main);
      border-radius: 6px;
      background: var(--bg-muted);
      font-size: 11.5px;
      font-weight: 600;
      color: var(--text-main);
    }
    .vertical-member-name {
      overflow: hidden;
      text-overflow: ellipsis;
      white-space: nowrap;
    }
    .chip-del {
      border: none;
      background: transparent;
      color: #94a3b8;
      padding: 0 2px;
      font-size: 13px;
      line-height: 1;
      cursor: pointer;
    }
    .subtier-add-box {
      padding: 6px;
      border-top: 1px solid var(--border-soft);
      background: var(--bg-subtle);
      display: flex;
      gap: 4px;
    }
    .subtier-add-input {
      flex: 1;
      min-width: 0;
      padding: 4px 6px;
      font-size: 11.5px;
    }
    .subtier-add-btn {
      padding: 4px 7px;
      font-size: 11.5px;
    }

    /* 점수판 */
    .sb-section-shell {
      max-width: 780px;
      margin: 0 auto;
    }
    .sb-summary-grid {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(205px, 1fr));
      justify-content: center;
      gap: 7px;
      margin-bottom: 9px;
    }
    .sb-mini-card {
      background: var(--bg-card);
      border: 1px solid var(--border-main);
      border-radius: 8px;
      padding: 6px 9px;
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 6px;
      min-width: 0;
    }
    .sb-mini-name {
      font-size: 12px;
      font-weight: 800;
      color: var(--text-strong);
      overflow: hidden;
      text-overflow: ellipsis;
      white-space: nowrap;
    }
    .sb-mini-right {
      display: flex;
      align-items: center;
      gap: 4px;
      flex-shrink: 0;
    }
    .sb-mini-score {
      font-size: 11.5px;
      font-weight: 800;
      color: var(--accent-teal);
      white-space: nowrap;
    }
    .sb-team-card {
      background: var(--bg-card);
      border: 1px solid var(--border-main);
      border-radius: 9px;
      margin-bottom: 9px;
      overflow: hidden;
      box-shadow: var(--shadow-card);
    }
    .sb-team-top {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 6px;
      padding: 6px 10px;
      background: var(--bg-subtle);
      border-bottom: 1px solid var(--border-main);
    }
    .sb-team-title-wrap {
      display: flex;
      align-items: center;
      gap: 6px;
      flex-wrap: wrap;
    }
    .sb-team-title {
      font-size: 12.5px;
      font-weight: 800;
      color: var(--text-strong);
    }
    .sb-team-totals {
      display: flex;
      flex-wrap: wrap;
      gap: 7px;
      font-size: 11px;
      font-weight: 700;
      color: var(--accent-teal);
    }
    .sb-table-wrap {
      overflow-x: auto;
      max-height: 400px;
    }
    table.sb-table {
      width: 100%;
      border-collapse: collapse;
      font-size: 11px;
    }
    table.sb-table th, table.sb-table td {
      border: 1px solid var(--border-main);
      padding: 2.5px 4px;
      text-align: center;
      white-space: nowrap;
    }
    table.sb-table thead th {
      position: sticky;
      top: 0;
      background: var(--bg-thead);
      color: #fff;
      z-index: 2;
      font-weight: 700;
      font-size: 11px;
      line-height: 1.25;
      padding: 4px 5px;
    }
    table.sb-table th.round-col, table.sb-table td.round-col {
      position: sticky;
      left: 0;
      background: var(--bg-subtle);
      font-weight: 800;
      color: var(--text-soft);
      z-index: 1;
      width: 34px;
    }
    table.sb-table thead th.round-col {
      background: var(--bg-thead-sticky);
      color: #fff;
      z-index: 3;
    }
    .kill-input {
      width: 38px !important;
      min-width: 38px;
      padding: 2px 3px !important;
      font-size: 11px !important;
      font-weight: 700;
      border-radius: 4px !important;
      text-align: center;
    }
    .map-chk-group {
      display: inline-flex;
      align-items: center;
      justify-content: center;
      gap: 4px;
    }
    .map-chk-label {
      display: inline-flex;
      align-items: center;
      gap: 2px;
      font-size: 10.5px;
      font-weight: 700;
      color: var(--text-strong);
      cursor: pointer;
    }
    .map-chk {
      width: 12px;
      height: 12px;
      cursor: pointer;
      margin: 0;
    }
    .death-cell-wrap {
      display: inline-flex;
      align-items: center;
      justify-content: center;
      gap: 3px;
    }
    .death-chk {
      width: 12px;
      height: 12px;
      cursor: pointer;
      margin: 0;
    }
    .pen-tag {
      font-size: 10.5px;
      color: #dc2626;
      font-weight: 700;
    }
    body.dark-mode .pen-tag {
      color: #fca5a5;
    }
    .round-sum-cell {
      font-weight: 800;
      color: var(--text-strong);
      background: var(--bg-subtle);
      min-width: 38px;
      font-size: 11px;
    }

    /* 전광판 보기 */
    .board-grid {
      display: flex;
      justify-content: center;
      align-items: flex-start;
      width: 100%;
    }
    .match-board-card {
      width: 100%;
      max-width: 440px;
      background: var(--board-bg);
      border: 1.5px solid var(--board-border);
      box-shadow: var(--shadow-card);
      overflow: hidden;
    }
    .match-board-card.many-teams {
      max-width: 560px;
    }
    .match-board-header {
      padding: 5px 7px;
      border-bottom: 1.5px solid var(--board-border);
      text-align: center;
      font-size: 12px;
      font-weight: 800;
      color: #111111;
      letter-spacing: -0.2px;
      line-height: 1.3;
      word-break: keep-all;
    }
    .match-board-card.many-teams .match-board-header {
      font-size: 11px;
      padding: 4px 5px;
    }
    .match-board-header.tone-blue { background: #b8d3f0; }
    .match-board-header.tone-pink { background: #f8cedc; }
    .match-board-header.tone-purple { background: #cbc0ea; }
    .match-board-header.tone-orange { background: #f8d3a6; }
    .match-board-header.tone-yellow { background: #f8e4a6; }

    .match-board-columns {
      display: grid;
      border-bottom: 1px solid var(--board-border);
    }
    .match-board-col {
      padding: 4px 4px;
      text-align: center;
      min-width: 0;
    }
    .match-board-col + .match-board-col {
      border-left: 1px dashed var(--board-border);
    }
    .match-board-player {
      padding: 1.5px 1px;
      font-size: 11px;
      font-weight: 800;
      color: var(--board-text);
      line-height: 1.3;
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
    }
    .match-board-card.many-teams .match-board-player {
      font-size: 9.8px;
      line-height: 1.25;
    }
    .match-board-chicken-row {
      display: grid;
      border-bottom: 1px solid var(--board-border);
    }
    .match-board-chicken-cell {
      padding: 3px 4px;
      text-align: center;
      font-size: 11px;
      font-weight: 800;
      color: #111111;
      min-width: 0;
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
    }
    .match-board-card.many-teams .match-board-chicken-cell {
      font-size: 10px;
      padding: 3px 2px;
    }
    .match-board-chicken-cell + .match-board-chicken-cell {
      border-left: 1px dashed var(--board-border);
    }
    .match-board-chicken-cell.tone-blue { background: #e3effb; }
    .match-board-chicken-cell.tone-pink { background: #fce7ee; }
    .match-board-chicken-cell.tone-purple { background: #ebe5f9; }
    .match-board-chicken-cell.tone-orange { background: #fdf0df; }
    .match-board-chicken-cell.tone-yellow { background: #fdf3d2; }

    .match-board-footer {
      height: 6px;
    }
    .match-board-footer.tone-blue { background: #e3effb; }
    .match-board-footer.tone-pink { background: #fce7ee; }
    .match-board-footer.tone-purple { background: #ebe5f9; }
    .match-board-footer.tone-orange { background: #fdf0df; }
    .match-board-footer.tone-yellow { background: #fdf3d2; }

    /* 팀별 전광판 그리드 */
    .mefun-ck-multi-grid {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(256px, 1fr));
      gap: 12px;
      max-width: 1160px;
      margin: 0 auto;
      align-items: start;
    }
    .mefun-ck-shell {
      width: 100%;
      max-width: 274px;
      margin: 0 auto;
      background: var(--board-bg);
      border: 2px solid var(--board-border);
      box-shadow: var(--shadow-card);
      overflow: hidden;
      color: var(--board-text);
    }
    .mefun-ck-grid {
      display: grid;
      grid-template-columns: 114px 1fr;
      align-items: stretch;
    }
    @media (max-width: 520px) {
      .mefun-ck-multi-grid {
        grid-template-columns: 1fr;
      }
      .mefun-ck-shell {
        max-width: 256px;
      }
      .mefun-ck-grid {
        grid-template-columns: 104px 1fr;
      }
    }
    .mefun-ck-left {
      display: flex;
      flex-direction: column;
      border-right: 2px solid var(--board-border);
      min-width: 0;
    }
    .mefun-ck-goal-top {
      padding: 4.5px 3px;
      text-align: center;
      border-bottom: 2px solid var(--board-border);
      background: var(--bg-subtle);
    }
    .mefun-ck-small-lbl {
      font-size: 11.5px;
      font-weight: 800;
      color: var(--text-muted);
      line-height: 1.15;
      letter-spacing: -0.3px;
    }
    .mefun-ck-big-val {
      font-size: 15px;
      font-weight: 900;
      color: var(--board-text);
      line-height: 1.2;
      margin-top: 1.5px;
      letter-spacing: -0.3px;
    }
    .mefun-ck-left-body {
      flex: 1;
      display: flex;
      flex-direction: column;
      justify-content: space-between;
      padding: 4.5px 3px;
      gap: 4.5px;
    }
    .mefun-ck-members {
      display: flex;
      flex-direction: column;
      gap: 3px;
    }
    .mefun-ck-member-row {
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 2px;
      font-size: 11.5px;
      font-weight: 800;
      line-height: 1.25;
      letter-spacing: -0.4px;
      padding: 0;
      white-space: nowrap;
      overflow: hidden;
    }
    .mefun-ck-member-name {
      overflow: hidden;
      text-overflow: ellipsis;
    }
    .mefun-ck-member-score {
      color: var(--accent-teal);
      flex-shrink: 0;
    }
    .mefun-ck-bonus-foot {
      display: flex;
      justify-content: space-between;
      align-items: center;
      padding: 3px 1.5px 0;
      border-top: 1.5px dashed var(--board-border);
      font-size: 11.5px;
      font-weight: 800;
      line-height: 1.2;
      letter-spacing: -0.3px;
    }
    .mefun-ck-right {
      display: flex;
      flex-direction: column;
      min-width: 0;
    }
    .mefun-ck-right-top {
      display: grid;
      grid-template-columns: 1fr 1fr;
      border-bottom: 2px solid var(--board-border);
      background: var(--bg-subtle);
    }
    .mefun-ck-stat-cell {
      padding: 4.5px 3px;
      text-align: center;
      min-width: 0;
    }
    .mefun-ck-stat-cell + .mefun-ck-stat-cell {
      border-left: 1.5px dashed var(--board-border);
    }
    .mefun-ck-rivals {
      flex: 1;
      display: flex;
      flex-direction: column;
      padding: 3.75px 3px;
      gap: 3px;
    }
    .mefun-ck-rival-row {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 3px;
      padding: 3px 3.75px;
      border-radius: 4.5px;
      background: var(--bg-muted);
      font-size: 11.5px;
      font-weight: 800;
      line-height: 1.22;
      letter-spacing: -0.4px;
    }
    .mefun-ck-rival-row.is-my-team {
      background: var(--accent-teal-bg);
      border: 1px solid var(--accent-teal-border);
    }
    .mefun-ck-rival-left {
      display: flex;
      align-items: center;
      gap: 3px;
      min-width: 0;
      white-space: nowrap;
      overflow: hidden;
    }
    .mefun-ck-rank {
      color: var(--text-muted);
      font-size: 11px;
      flex-shrink: 0;
    }
    .mefun-ck-rival-name {
      overflow: hidden;
      text-overflow: ellipsis;
    }
    .mefun-ck-rival-score {
      color: var(--text-muted);
      font-size: 11px;
      flex-shrink: 0;
    }
    .mefun-ck-rival-pct {
      color: var(--accent-teal);
      font-size: 11.5px;
      flex-shrink: 0;
    }

    /* 뽑기(1~4티어 추첨 배정) */
    .tl-shell {
      max-width: 1260px;
      margin: 0 auto;
      display: flex;
      flex-direction: column;
      gap: 12px;
    }
    .tl-inputs-grid {
      display: grid;
      grid-template-columns: repeat(4, minmax(0, 1fr));
      gap: 10px;
    }
    @media (max-width: 980px) {
      .tl-inputs-grid {
        grid-template-columns: repeat(2, minmax(0, 1fr));
      }
    }
    @media (max-width: 560px) {
      .tl-inputs-grid {
        grid-template-columns: 1fr;
      }
    }
    .tl-tier-card {
      background: var(--bg-card);
      border: 1px solid var(--border-main);
      border-radius: 12px;
      padding: 10px 12px;
      display: flex;
      flex-direction: column;
      gap: 8px;
      box-shadow: var(--shadow-card);
    }
    .tl-tier-head {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 6px;
    }
    .tl-tier-title {
      font-size: 14px;
      font-weight: 800;
      color: var(--text-strong);
    }
    .tl-tier-head-right {
      display: inline-flex;
      align-items: center;
      gap: 6px;
    }
    .tl-tier-reset-btn {
      padding: 3px 8px !important;
      font-size: 11px !important;
      border-radius: 6px !important;
    }
    .tl-tier-count {
      font-size: 11.5px;
      font-weight: 700;
      color: var(--text-muted);
    }
    .tl-textarea {
      width: 100%;
      min-height: 110px;
      resize: vertical;
      font-size: 12px;
      line-height: 1.45;
      padding: 8px;
    }
    .tl-draw-btn {
      width: 100%;
      padding: 7px 10px;
      font-size: 12.5px;
      font-weight: 800;
    }
    .tl-drawn-box {
      min-height: 52px;
      border: 1px dashed var(--border-strong);
      border-radius: 8px;
      padding: 6px 8px;
      background: var(--bg-subtle);
      display: flex;
      flex-direction: column;
      gap: 4px;
    }
    .tl-drawn-label {
      font-size: 11px;
      font-weight: 700;
      color: var(--text-muted);
    }
    .tl-drawn-chips {
      display: flex;
      flex-wrap: wrap;
      gap: 4px;
    }
    .tl-drawn-chip {
      display: inline-flex;
      align-items: center;
      padding: 2px 7px;
      border-radius: 999px;
      font-size: 11px;
      font-weight: 700;
      background: var(--accent-teal-bg);
      color: var(--accent-teal);
      border: 1px solid var(--accent-teal-border);
    }
    .tl-drawn-chip.latest {
      background: #0f766e;
      color: #fff;
      border-color: #0f766e;
    }
    .tl-result-card {
      background: var(--bg-card);
      border: 1px solid var(--border-main);
      border-radius: 12px;
      padding: 12px 14px;
      box-shadow: var(--shadow-card);
    }
    .tl-result-top {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 8px;
      margin-bottom: 10px;
    }
    .tl-result-title {
      font-size: 14px;
      font-weight: 800;
      color: var(--text-strong);
    }
    .tl-teams-grid {
      display: grid;
      grid-template-columns: repeat(5, minmax(0, 1fr));
      gap: 8px;
    }
    @media (max-width: 1080px) {
      .tl-teams-grid {
        grid-template-columns: repeat(2, minmax(0, 1fr));
      }
    }
    @media (max-width: 540px) {
      .tl-teams-grid {
        grid-template-columns: 1fr;
      }
    }
    .tl-team-box {
      border: 1px solid var(--border-main);
      border-radius: 9px;
      background: var(--bg-subtle);
      padding: 8px;
      display: flex;
      flex-direction: column;
      gap: 5px;
    }
    .tl-team-box-head {
      font-size: 12px;
      font-weight: 800;
      color: var(--text-strong);
      padding-bottom: 4px;
      border-bottom: 1px solid var(--border-main);
      display: flex;
      align-items: center;
      justify-content: space-between;
    }
    .tl-slot-row {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 6px;
      padding: 4px 6px;
      border-radius: 6px;
      background: var(--bg-card);
      border: 1px solid var(--border-main);
      font-size: 11.5px;
      min-height: 26px;
    }
    .tl-slot-tier {
      font-weight: 700;
      color: var(--text-muted);
      font-size: 10.5px;
      flex-shrink: 0;
    }
    .tl-slot-name {
      font-weight: 800;
      color: var(--text-strong);
      overflow: hidden;
      text-overflow: ellipsis;
      white-space: nowrap;
    }
    .tl-slot-empty {
      color: var(--text-muted);
      font-size: 11px;
    }
    .tl-slot-del {
      border: none;
      background: transparent;
      color: #94a3b8;
      padding: 0 2px;
      font-size: 13px;
      line-height: 1;
      cursor: pointer;
      flex-shrink: 0;
    }
    .tl-slot-del:hover:not(:disabled) {
      color: var(--danger-text);
    }

    /* 핀볼 */
    .pinball-layout {
      display: grid;
      grid-template-columns: minmax(0, 1.35fr) minmax(300px, 1fr);
      gap: 14px;
      align-items: start;
    }
    @media (max-width: 920px) {
      .pinball-layout {
        grid-template-columns: 1fr;
      }
    }
    .pinball-stage-card {
      background: var(--bg-card);
      border: 1px solid var(--border-main);
      border-radius: 12px;
      padding: 12px;
      box-shadow: var(--shadow-card);
    }
    .pinball-canvas-wrap {
      position: relative;
      width: 100%;
      border-radius: 10px;
      overflow: hidden;
      border: 1px solid var(--border-strong);
      background: #090d16;
    }
    #pinballCanvas {
      display: block;
      width: 100%;
      height: auto;
    }
    .pinball-controls-row {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 8px;
      margin-top: 10px;
    }
    .pinball-right-col {
      display: flex;
      flex-direction: column;
      gap: 12px;
    }
    .pinball-panel {
      background: var(--bg-card);
      border: 1px solid var(--border-main);
      border-radius: 12px;
      padding: 12px;
      box-shadow: var(--shadow-card);
    }
    .pinball-panel-title {
      font-size: 14px;
      font-weight: 800;
      color: var(--text-strong);
      margin-bottom: 8px;
      display: flex;
      align-items: center;
      justify-content: space-between;
    }
    .pinball-names-textarea {
      width: 100%;
      min-height: 130px;
      resize: vertical;
      font-size: 12.5px;
      line-height: 1.5;
    }
    .pinball-slot-list {
      display: flex;
      flex-direction: column;
      gap: 6px;
      max-height: 360px;
      overflow-y: auto;
    }
    .pinball-slot-item {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 8px;
      padding: 6px 8px;
      border-radius: 8px;
      border: 1px solid var(--border-main);
      background: var(--bg-subtle);
      font-size: 12px;
    }
    .pinball-slot-rank {
      font-weight: 800;
      color: var(--accent-teal);
      min-width: 44px;
    }
    .pinball-slot-name {
      flex: 1;
      font-weight: 700;
      color: var(--text-strong);
      overflow: hidden;
      text-overflow: ellipsis;
      white-space: nowrap;
    }
    .pinball-winner-banner {
      margin-top: 8px;
      padding: 8px 10px;
      border-radius: 8px;
      background: var(--accent-teal-bg);
      border: 1px solid var(--accent-teal-border);
      color: var(--accent-teal);
      font-size: 13px;
      font-weight: 800;
    }

    .footer-note {
      margin-top: 10px;
      font-size: 12px;
      color: var(--text-muted);
    }
    .empty-state {
      text-align: center;
      padding: 28px 16px;
      color: var(--text-muted);
      font-size: 14px;
    }
  </style>
</head>
<body>
<div class="wrap">
  <header>
    <div class="title-area">
      <h1 id="pageTitle" style="cursor:pointer;" onclick="returnToLobby()">PUBG SKL</h1>
      <span id="currentChannelBadge" class="channel-pill" style="display:none;"></span>
      <label class="dark-toggle-label" title="다크모드 전환">
        <input type="checkbox" id="darkModeCheckbox" onchange="toggleDarkMode(this.checked)" />
        <span>다크모드</span>
      </label>
    </div>
    <div id="topTabs" class="tabs" style="display:none;"></div>
  </header>

  <div id="authCard" class="card">
    <div class="auth-row">
      <div class="auth-left">
        <span id="lockBadge" class="lock-badge locked">🔒 편집 잠금</span>
        <input type="password" id="pinInput" placeholder="편집 PIN 입력" onkeydown="if(event.key==='Enter') unlockEdit()" />
        <button id="unlockBtn" class="primary" onclick="unlockEdit()">잠금 해제</button>
        <button id="lockBtn" style="display:none;" onclick="lockEdit()">잠금</button>
        <span id="authMsg" class="info-text"></span>
      </div>
      <div class="auth-left">
        <span id="liveBadge" class="live-badge"><span class="live-dot"></span>실시간 동기화 연결 중</span>
      </div>
    </div>
  </div>

  <div id="lobbyView" style="display:none;">
    <div class="card">
      <div class="settings-row">
        <div class="settings-left">
          <strong style="font-size:15px;">방 선택 로비</strong>
          <span class="info-text">입장할 방을 선택하세요.</span>
        </div>
        <div class="settings-actions">
          <span id="lobbyTotalViewers" class="info-text"></span>
        </div>
      </div>
    </div>
    <div id="lobbyGrid" class="lobby-grid"></div>
  </div>

  <div id="channelWorkspace" style="display:none;">
    <div id="teamControlsCard" class="card">
      <div class="settings-row">
        <div class="settings-left">
          <button onclick="returnToLobby()">← 로비</button>
          <span id="modeTitleBadge" class="team-badge"></span>
          <span id="teamCountWrap">
            <label for="teamCountSelect" class="info-text">팀 수:</label>
            <select id="teamCountSelect" onchange="changeTeamCount(this.value)"></select>
          </span>
          <span id="teamSummary" class="summary-text"></span>
        </div>
        <div class="settings-actions">
          <button id="resetModeBtn" class="danger" onclick="resetCurrentMode()">현재 모드 초기화</button>
        </div>
      </div>
    </div>

    <div id="scoreboardControlsCard" class="card" style="display:none;">
      <div class="settings-row">
        <div class="settings-left">
          <button onclick="returnToLobby()">← 로비</button>
          <div class="submode-pills" id="sbModePills"></div>
          <div class="submode-pills" id="sbViewPills">
            <button type="button" class="pill-btn active" id="viewStyleTableBtn" onclick="setScoreboardViewStyle('table')">점수판 보기</button>
            <button type="button" class="pill-btn" id="viewStyleBoardBtn" onclick="setScoreboardViewStyle('board')">전광판 보기</button>
          </div>
          <div class="pct-opt-group">
            <label class="pct-chk-label">
              <input type="checkbox" id="showTeamPctChk" checked onchange="togglePctOption('team', this.checked)" />
              <span>팀 %</span>
            </label>
            <label class="pct-chk-label">
              <input type="checkbox" id="showPersonalPctChk" onchange="togglePctOption('personal', this.checked)" />
              <span>개인 %</span>
            </label>
          </div>
          <span class="target-inline">
            <span>목표:</span>
            <input type="number" id="targetScoreInput" class="target-input" min="1" max="999999" value="300" onchange="changeTargetScore(this.value)" />
            <span>점</span>
          </span>
          <span class="target-inline">
            <span>큰맵:</span>
            <input type="number" id="bigMapPtsInput" class="pts-input" min="0" max="999" value="8" onchange="changeMapChickenPoints('big', this.value)" />
            <span>점</span>
          </span>
          <span class="target-inline">
            <span>작은맵:</span>
            <input type="number" id="smallMapPtsInput" class="pts-input" min="0" max="999" value="5" onchange="changeMapChickenPoints('small', this.value)" />
            <span>점</span>
          </span>
          <span id="sbSummary" class="summary-text"></span>
        </div>
        <div class="settings-actions">
          <button id="resetScoreboardBtn" class="danger" onclick="resetScoreboard()">점수판 초기화</button>
        </div>
      </div>
    </div>

    <div id="tiersControlsCard" class="card" style="display:none;">
      <div class="settings-row">
        <div class="settings-left">
          <button onclick="returnToLobby()">← 로비</button>
          <span class="team-badge">티어표 (0티어 ~ 씨앗 · 전체 방 공용)</span>
          <span id="tiersSummary" class="summary-text"></span>
        </div>
        <div class="settings-actions">
          <button id="resetTiersBtn" class="danger" onclick="resetTierBoard()">티어표 기본값 복원</button>
        </div>
      </div>
    </div>

    <div id="pinballControlsCard" class="card" style="display:none;">
      <div class="settings-row">
        <div class="settings-left">
          <button onclick="returnToLobby()">← 로비</button>
          <span class="team-badge">추첨 · 핀볼</span>
          <div class="submode-pills">
            <button type="button" class="pill-btn active" id="subTabLotteryBtn" onclick="switchLotterySubTab('lottery')">뽑기</button>
            <button type="button" class="pill-btn" id="subTabPinballBtn" onclick="switchLotterySubTab('pinball')">핀볼</button>
          </div>
          <span id="lotterySubHint" class="info-text">1~4티어 명단을 입력하고 추첨하면 1~10팀에 순서대로 배정됩니다.</span>
        </div>
        <div class="settings-actions">
          <button id="resetAllLotteryBtn" class="danger" onclick="resetAllTeamLottery()">전체 추첨 초기화</button>
        </div>
      </div>
    </div>

    <div id="teamsContainer"></div>
    <div id="tiersContainer" style="display:none;"></div>
    <div id="scoreboardContainer" style="display:none;"></div>
    <div id="lotterySubContainer" style="display:none;"></div>
    <div id="pinballContainer" style="display:none;"></div>

    <div id="footerNote" class="footer-note">
    </div>
  </div>
</div>

<script>
const STORAGE_TOKEN_KEY = "pubg_kill_match_edit_token_v1";
const STORAGE_CLIENT_KEY = "pubg_kill_match_client_id_v1";
const STORAGE_CHANNEL_KEY = "pubg_kill_match_active_channel_v1";
const STORAGE_DARK_KEY = "pubg_kill_match_dark_mode_v1";

const LOTTERY_TIERS = ["1티어", "2티어", "3티어", "4티어"];
const LOTTERY_TEAM_COUNT = 10;

function getOrCreateClientId() {
  try {
    let cid = localStorage.getItem(STORAGE_CLIENT_KEY);
    if (!cid) {
      cid = "c_" + Math.random().toString(36).slice(2, 11) + "_" + Date.now().toString(36);
      localStorage.setItem(STORAGE_CLIENT_KEY, cid);
    }
    return cid;
  } catch (e) {
    return "c_" + Math.random().toString(36).slice(2, 11);
  }
}

const CLIENT_ID = getOrCreateClientId();

let editToken = "";
try {
  editToken = localStorage.getItem(STORAGE_TOKEN_KEY) || "";
} catch (e) {
  editToken = "";
}

let isInLobby = true;
let currentChannel = "kill1";
try {
  const savedCh = localStorage.getItem(STORAGE_CHANNEL_KEY);
  if (savedCh) currentChannel = savedCh;
} catch (e) {}

let channelsMeta = [];
let currentMode = "solo";
let currentLotterySubTab = "lottery";
let modesMeta = [];
let teamModesMeta = [];
let maxRounds = 50;
let tierGroups = [];
let tiersList = [];
let fullEditAllowed = false;
let scoreboardEditAllowed = true;
let lastServerVersion = -1;
let eventSource = null;
let saveTimer = null;
let isComposing = false;
let isEditingScoreInput = false;

let appData = {
  modes: {
    solo: { team_count: 2, teams: [] },
    duo: { team_count: 2, teams: [] },
    squad: { team_count: 2, teams: [] }
  },
  tier_board: {},
  scoreboard: {
    active_team_mode: "solo",
    view_style: "table",
    show_team_pct: true,
    show_personal_pct: false,
    target_score: 300,
    big_map_points: 8,
    small_map_points: 5,
    team_targets_by_mode: { solo: {}, duo: {}, squad: {} },
    rounds_by_mode: { solo: {}, duo: {}, squad: {} }
  },
  team_lottery: {
    inputs: { "1티어": "", "2티어": "", "3티어": "", "4티어": "" },
    drawn: { "1티어": [], "2티어": [], "3티어": [], "4티어": [] },
    slots: {
      "1티어": Array.from({ length: 10 }, () => ({ name: "", tier: "" })),
      "2티어": Array.from({ length: 10 }, () => ({ name: "", tier: "" })),
      "3티어": Array.from({ length: 10 }, () => ({ name: "", tier: "" })),
      "4티어": Array.from({ length: 10 }, () => ({ name: "", tier: "" }))
    },
    next_team_idx: { "1티어": 0, "2티어": 0, "3티어": 0, "4티어": 0 }
  }
};

function applyDarkMode(enabled, persist = true) {
  const isDark = Boolean(enabled);
  document.body.classList.toggle("dark-mode", isDark);
  const chk = document.getElementById("darkModeCheckbox");
  if (chk) chk.checked = isDark;
  if (persist) {
    try {
      localStorage.setItem(STORAGE_DARK_KEY, isDark ? "1" : "0");
    } catch (e) {}
  }
}

function toggleDarkMode(checked) {
  applyDarkMode(Boolean(checked), true);
}

function initDarkModeFromStorage() {
  let saved = null;
  try {
    saved = localStorage.getItem(STORAGE_DARK_KEY);
  } catch (e) {
    saved = null;
  }
  if (saved === "1") {
    applyDarkMode(true, false);
  } else if (saved === "0") {
    applyDarkMode(false, false);
  } else {
    const prefersDark = window.matchMedia && window.matchMedia("(prefers-color-scheme: dark)").matches;
    applyDarkMode(prefersDark, false);
  }
}

function setToken(token) {
  editToken = token || "";
  try {
    if (editToken) {
      localStorage.setItem(STORAGE_TOKEN_KEY, editToken);
    } else {
      localStorage.removeItem(STORAGE_TOKEN_KEY);
    }
  } catch (e) {}
}

function authHeaders(extra = {}) {
  const h = Object.assign({ "X-Client-Id": CLIENT_ID }, extra);
  if (editToken) {
    h["X-Edit-Token"] = editToken;
  }
  return h;
}

function getChannelLabel(chId) {
  const found = channelsMeta.find(c => c.id === chId);
  return found ? found.label : chId;
}

function escapeHtml(str) {
  return String(str ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function parseNumberOrZero(val) {
  const n = parseInt(val, 10);
  return Number.isNaN(n) ? 0 : n;
}

function ensureTeamLotteryStructure() {
  if (!appData.team_lottery || typeof appData.team_lottery !== "object") {
    appData.team_lottery = {};
  }
  if (!appData.team_lottery.inputs || typeof appData.team_lottery.inputs !== "object") {
    appData.team_lottery.inputs = {};
  }
  if (!appData.team_lottery.drawn || typeof appData.team_lottery.drawn !== "object") {
    appData.team_lottery.drawn = {};
  }
  if (!appData.team_lottery.slots || typeof appData.team_lottery.slots !== "object") {
    appData.team_lottery.slots = {};
  }
  if (!appData.team_lottery.next_team_idx || typeof appData.team_lottery.next_team_idx !== "object") {
    appData.team_lottery.next_team_idx = {};
  }

  LOTTERY_TIERS.forEach(t => {
    if (typeof appData.team_lottery.inputs[t] !== "string") {
      appData.team_lottery.inputs[t] = String(appData.team_lottery.inputs[t] || "");
    }
    if (!Array.isArray(appData.team_lottery.drawn[t])) {
      appData.team_lottery.drawn[t] = [];
    }
    if (!Array.isArray(appData.team_lottery.slots[t])) {
      appData.team_lottery.slots[t] = Array.from({ length: LOTTERY_TEAM_COUNT }, () => ({ name: "", tier: "" }));
    } else {
      while (appData.team_lottery.slots[t].length < LOTTERY_TEAM_COUNT) {
        appData.team_lottery.slots[t].push({ name: "", tier: "" });
      }
      appData.team_lottery.slots[t] = appData.team_lottery.slots[t].slice(0, LOTTERY_TEAM_COUNT).map(item => {
        if (item && typeof item === "object") {
          const nm = String(item.name || "").trim();
          return { name: nm, tier: nm ? (String(item.tier || t).trim() || t) : "" };
        }
        const nm = String(item || "").trim();
        return { name: nm, tier: nm ? t : "" };
      });
    }
    const idxVal = parseInt(appData.team_lottery.next_team_idx[t], 10);
    appData.team_lottery.next_team_idx[t] = Number.isNaN(idxVal) ? 0 : Math.max(0, Math.min(LOTTERY_TEAM_COUNT, idxVal));
  });
}

function getLotteryCandidates(tierKey) {
  ensureTeamLotteryStructure();
  const raw = String(appData.team_lottery.inputs[tierKey] || "");
  const drawnSet = new Set((appData.team_lottery.drawn[tierKey] || []).map(x => String(x).trim()));
  const seenInInput = new Set();
  const list = [];
  raw.split(/[\n,]+/).forEach(token => {
    const clean = token.trim();
    if (!clean) return;
    if (seenInInput.has(clean)) return;
    seenInInput.add(clean);
    if (!drawnSet.has(clean)) {
      list.push(clean);
    }
  });
  return list;
}

function ensureScoreboardStructure() {
  if (!appData.scoreboard || typeof appData.scoreboard !== "object") {
    appData.scoreboard = {};
  }
  const sb = appData.scoreboard;
  if (!["solo", "duo", "squad"].includes(sb.active_team_mode)) {
    sb.active_team_mode = "solo";
  }
  if (!["table", "board"].includes(sb.view_style)) {
    sb.view_style = "table";
  }
  if (typeof sb.show_team_pct !== "boolean") {
    sb.show_team_pct = true;
  }
  if (typeof sb.show_personal_pct !== "boolean") {
    sb.show_personal_pct = false;
  }
  const tVal = parseInt(sb.target_score, 10);
  sb.target_score = Number.isNaN(tVal) ? 300 : Math.max(1, Math.min(999999, tVal));

  const bigVal = parseInt(sb.big_map_points, 10);
  sb.big_map_points = Number.isNaN(bigVal) ? 8 : Math.max(0, Math.min(999, bigVal));

  const smallVal = parseInt(sb.small_map_points, 10);
  sb.small_map_points = Number.isNaN(smallVal) ? 5 : Math.max(0, Math.min(999, smallVal));

  if (!sb.team_targets_by_mode || typeof sb.team_targets_by_mode !== "object") {
    sb.team_targets_by_mode = {};
  }
  if (!sb.rounds_by_mode || typeof sb.rounds_by_mode !== "object") {
    sb.rounds_by_mode = {};
  }
  ["solo", "duo", "squad"].forEach(mk => {
    if (!sb.team_targets_by_mode[mk] || typeof sb.team_targets_by_mode[mk] !== "object") {
      sb.team_targets_by_mode[mk] = {};
    }
    if (!sb.rounds_by_mode[mk] || typeof sb.rounds_by_mode[mk] !== "object") {
      sb.rounds_by_mode[mk] = {};
    }
  });
}

function getTeamTargetScore(modeKey, teamIndex, teamId) {
  ensureScoreboardStructure();
  const modeTargets = appData.scoreboard.team_targets_by_mode[modeKey] || {};
  const keysToCheck = [teamId, `idx_${teamIndex}`].filter(Boolean);
  for (const k of keysToCheck) {
    if (Object.prototype.hasOwnProperty.call(modeTargets, k)) {
      const v = parseInt(modeTargets[k], 10);
      if (!Number.isNaN(v) && v >= 1) return v;
    }
  }
  return appData.scoreboard.target_score || 300;
}

function changeTeamTargetScore(teamIndex, teamId, rawVal) {
  ensureScoreboardStructure();
  const modeKey = appData.scoreboard.active_team_mode || "solo";
  const parsed = parseInt(rawVal, 10);
  const cleanVal = Number.isNaN(parsed) ? (appData.scoreboard.target_score || 300) : Math.max(1, Math.min(999999, parsed));
  const key = teamId || `idx_${teamIndex}`;
  appData.scoreboard.team_targets_by_mode[modeKey][key] = cleanVal;
  renderScoreboard();
  scheduleSaveScoreboard();
}

function getMaxMembersForMode(modeKey) {
  const meta = modesMeta.find(m => m.key === modeKey);
  return meta ? meta.max_members : 4;
}

function createDefaultMember(slotIndex) {
  return {
    name: `선수 ${slotIndex + 1}`,
    tier: "4티어 하",
    kills: 0,
    damage: 0,
    rank_points: 0
  };
}

function createDefaultTeam(teamIndex, maxMembers) {
  const members = [];
  for (let i = 0; i < maxMembers; i++) {
    members.push(createDefaultMember(i));
  }
  return {
    id: `team_${Date.now()}_${Math.random().toString(36).slice(2, 7)}_${teamIndex}`,
    name: `${teamIndex + 1}팀`,
    chicken: 0,
    members
  };
}

function normalizeModeData(modeKey) {
  const maxMembers = getMaxMembersForMode(modeKey);
  if (!appData.modes[modeKey]) {
    appData.modes[modeKey] = { team_count: 2, teams: [] };
  }
  const modeObj = appData.modes[modeKey];
  const desiredCount = Math.max(2, Math.min(10, parseInt(modeObj.team_count || 2, 10)));
  modeObj.team_count = desiredCount;

  if (!Array.isArray(modeObj.teams)) {
    modeObj.teams = [];
  }

  for (let tIdx = 0; tIdx < desiredCount; tIdx++) {
    if (!modeObj.teams[tIdx]) {
      modeObj.teams[tIdx] = createDefaultTeam(tIdx, maxMembers);
    } else {
      const team = modeObj.teams[tIdx];
      if (!team.id) {
        team.id = `team_${modeKey}_${tIdx}_${Math.random().toString(36).slice(2, 6)}`;
      }
      if (!team.name) team.name = `${tIdx + 1}팀`;
      team.chicken = parseNumberOrZero(team.chicken);
      if (!Array.isArray(team.members)) team.members = [];
      while (team.members.length < maxMembers) {
        team.members.push(createDefaultMember(team.members.length));
      }
      if (team.members.length > maxMembers) {
        team.members = team.members.slice(0, maxMembers);
      }
      team.members.forEach((m, mIdx) => {
        if (m.name === undefined || m.name === null) m.name = `선수 ${mIdx + 1}`;
        if (!m.tier) m.tier = "4티어 하";
        m.kills = parseNumberOrZero(m.kills);
        m.damage = parseNumberOrZero(m.damage);
        m.rank_points = parseNumberOrZero(m.rank_points);
      });
    }
  }

  if (modeObj.teams.length > desiredCount) {
    modeObj.teams = modeObj.teams.slice(0, desiredCount);
  }
}

function ensureTierBoardStructure() {
  if (!appData.tier_board || typeof appData.tier_board !== "object") {
    appData.tier_board = {};
  }
  tiersList.forEach(t => {
    if (!Array.isArray(appData.tier_board[t])) {
      appData.tier_board[t] = [];
    }
  });
}

function getMemberDisplayName(team, mIdx, modeKey) {
  const raw = (team.members[mIdx]?.name || "").trim();
  if (raw) return raw;
  return modeKey === "solo" ? `${team.name}` : `${team.name} 선수${mIdx + 1}`;
}

function getRoundEntry(modeKey, teamKey, roundNum) {
  ensureScoreboardStructure();
  const modeRounds = appData.scoreboard.rounds_by_mode[modeKey];
  if (!modeRounds[teamKey]) modeRounds[teamKey] = {};
  const rKey = String(roundNum);
  const raw = modeRounds[teamKey][rKey];
  const maxMembers = getMaxMembersForMode(modeKey);

  const entry = {
    map_type: raw && raw.map_type === "small" ? "small" : "big",
    chicken: Boolean(raw && raw.chicken),
    kills: [],
    deaths: [],
    penalties: []
  };

  for (let i = 0; i < maxMembers; i++) {
    const kVal = raw && Array.isArray(raw.kills) ? parseNumberOrZero(raw.kills[i]) : 0;
    const dVal = Boolean(raw && Array.isArray(raw.deaths) ? raw.deaths[i] : false);
    const pVal = raw && Array.isArray(raw.penalties) ? parseNumberOrZero(raw.penalties[i]) : 0;
    entry.kills.push(kVal);
    entry.deaths.push(dVal);
    entry.penalties.push(pVal);
  }
  return entry;
}

function computeTeamRoundScore(modeKey, entry) {
  ensureScoreboardStructure();
  const bigPts = appData.scoreboard.big_map_points ?? 8;
  const smallPts = appData.scoreboard.small_map_points ?? 5;
  const maxMembers = getMaxMembersForMode(modeKey);
  let killSum = 0;
  let penSum = 0;
  for (let i = 0; i < maxMembers; i++) {
    killSum += parseNumberOrZero(entry.kills[i]);
    penSum += parseNumberOrZero(entry.penalties[i]);
  }
  const chickenBonus = entry.chicken ? (entry.map_type === "small" ? smallPts : bigPts) : 0;
  return killSum + chickenBonus + penSum;
}

function computeScoreboardStats(modeKey) {
  normalizeModeData(modeKey);
  ensureScoreboardStructure();
  const modeObj = appData.modes[modeKey];
  const maxMembers = getMaxMembersForMode(modeKey);

  return modeObj.teams.map((team, tIdx) => {
    const teamKey = team.id || `team_${tIdx}`;
    const memberTotals = Array.from({ length: maxMembers }, () => 0);
    const memberKills = Array.from({ length: maxMembers }, () => 0);
    let chickenBonusTotal = 0;
    let chickenCount = 0;
    let penaltyTotal = 0;
    let teamTotal = 0;

    for (let r = 1; r <= maxRounds; r++) {
      const entry = getRoundEntry(modeKey, teamKey, r);
      const rScore = computeTeamRoundScore(modeKey, entry);
      teamTotal += rScore;
      if (entry.chicken) {
        chickenCount += 1;
        chickenBonusTotal += (entry.map_type === "small" ? (appData.scoreboard.small_map_points ?? 5) : (appData.scoreboard.big_map_points ?? 8));
      }
      for (let m = 0; m < maxMembers; m++) {
        const k = parseNumberOrZero(entry.kills[m]);
        const p = parseNumberOrZero(entry.penalties[m]);
        memberKills[m] += k;
        memberTotals[m] += (k + p);
        penaltyTotal += p;
      }
    }

    const targetScore = getTeamTargetScore(modeKey, tIdx, team.id);
    const pct = targetScore > 0 ? ((teamTotal / targetScore) * 100).toFixed(1) : "0.0";

    return {
      teamIndex: tIdx,
      teamKey,
      team,
      teamName: team.name || `${tIdx + 1}팀`,
      memberTotals,
      memberKills,
      chickenBonusTotal,
      chickenCount,
      penaltyTotal,
      teamTotal,
      targetScore,
      pct
    };
  });
}

function updateAuthUI() {
  const badge = document.getElementById("lockBadge");
  const pinInput = document.getElementById("pinInput");
  const unlockBtn = document.getElementById("unlockBtn");
  const lockBtn = document.getElementById("lockBtn");

  if (fullEditAllowed) {
    badge.className = "lock-badge unlocked";
    badge.textContent = "🔓 편집 잠금 해제됨";
    pinInput.style.display = "none";
    unlockBtn.style.display = "none";
    lockBtn.style.display = "inline-block";
  } else {
    badge.className = "lock-badge locked";
    badge.textContent = "🔒 편집 잠금";
    pinInput.style.display = "inline-block";
    unlockBtn.style.display = "inline-block";
    lockBtn.style.display = "none";
  }

  document.querySelectorAll(".full-edit-only").forEach(el => {
    el.disabled = !fullEditAllowed;
  });

  const resetModeBtn = document.getElementById("resetModeBtn");
  if (resetModeBtn) resetModeBtn.disabled = !fullEditAllowed;

  const resetTiersBtn = document.getElementById("resetTiersBtn");
  if (resetTiersBtn) resetTiersBtn.disabled = !fullEditAllowed;

  const resetScoreboardBtn = document.getElementById("resetScoreboardBtn");
  if (resetScoreboardBtn) resetScoreboardBtn.disabled = !fullEditAllowed;
}

function renderLobby() {
  const grid = document.getElementById("lobbyGrid");
  const totalSpan = document.getElementById("lobbyTotalViewers");
  if (!grid) return;

  let totalViewers = 0;
  grid.innerHTML = channelsMeta.map(ch => {
    const vc = parseInt(ch.viewer_count || 0, 10);
    totalViewers += vc;
    return `
      <div class="lobby-card" onclick="enterChannel('${escapeHtml(ch.id)}')">
        <div class="lobby-card-top">
          <span class="lobby-card-title">${escapeHtml(ch.label)}</span>
          <span class="live-badge"><span class="live-dot"></span>접속 ${vc}명</span>
        </div>
        <div class="lobby-card-desc">${escapeHtml(ch.desc || "")}</div>
        <div class="info-text">클릭하여 방 입장 →</div>
      </div>
    `;
  }).join("");

  if (totalSpan) {
    totalSpan.textContent = `전체 방 동시접속: ${totalViewers}명`;
  }
}

function updateShellVisibility() {
  const lobbyView = document.getElementById("lobbyView");
  const workspace = document.getElementById("channelWorkspace");
  const topTabs = document.getElementById("topTabs");
  const chBadge = document.getElementById("currentChannelBadge");

  if (isInLobby) {
    lobbyView.style.display = "block";
    workspace.style.display = "none";
    topTabs.style.display = "none";
    chBadge.style.display = "none";
    renderLobby();
  } else {
    lobbyView.style.display = "none";
    workspace.style.display = "block";
    topTabs.style.display = "flex";
    chBadge.style.display = "inline-block";
    chBadge.textContent = getChannelLabel(currentChannel);
  }
}

async function enterChannel(channelId) {
  currentChannel = channelId;
  isInLobby = false;
  try {
    localStorage.setItem(STORAGE_CHANNEL_KEY, currentChannel);
  } catch (e) {}
  updateShellVisibility();
  await fetchState(true);
  connectStream();
}

async function returnToLobby() {
  isInLobby = true;
  updateShellVisibility();
  await fetchState(true);
  connectStream();
}

async function unlockEdit() {
  const pinInput = document.getElementById("pinInput");
  const msgEl = document.getElementById("authMsg");
  const pin = (pinInput.value || "").trim();
  if (!pin) {
    msgEl.textContent = "PIN을 입력하세요.";
    return;
  }
  try {
    const res = await fetch("/api/auth/unlock", {
      method: "POST",
      headers: { "Content-Type": "application/json", "X-Client-Id": CLIENT_ID },
      body: JSON.stringify({ pin })
    });
    const data = await res.json();
    if (!res.ok) {
      msgEl.textContent = data.detail || "잠금 해제 실패";
      return;
    }
    setToken(data.edit_token);
    pinInput.value = "";
    msgEl.textContent = "잠금이 해제되었습니다.";
    await fetchState(true);
    connectStream();
  } catch (err) {
    msgEl.textContent = "인증 요청 중 오류가 발생했습니다.";
  }
}

async function lockEdit() {
  setToken("");
  document.getElementById("authMsg").textContent = "잠금 상태로 전환되었습니다.";
  await fetchState(true);
  connectStream();
}

function renderTabs() {
  const tabsEl = document.getElementById("topTabs");
  tabsEl.innerHTML = "";
  modesMeta.forEach(m => {
    const btn = document.createElement("button");
    btn.className = "tab-btn" + (m.key === currentMode ? " active" : "");
    btn.textContent = m.label;
    btn.onclick = () => switchMode(m.key);
    tabsEl.appendChild(btn);
  });
}

function switchMode(modeKey) {
  currentMode = modeKey;
  renderTabs();

  const teamControls = document.getElementById("teamControlsCard");
  const sbControls = document.getElementById("scoreboardControlsCard");
  const tiersControls = document.getElementById("tiersControlsCard");
  const pbControls = document.getElementById("pinballControlsCard");

  const teamsContainer = document.getElementById("teamsContainer");
  const tiersContainer = document.getElementById("tiersContainer");
  const sbContainer = document.getElementById("scoreboardContainer");
  const lotSubContainer = document.getElementById("lotterySubContainer");
  const pbContainer = document.getElementById("pinballContainer");

  teamControls.style.display = "none";
  sbControls.style.display = "none";
  tiersControls.style.display = "none";
  pbControls.style.display = "none";

  teamsContainer.style.display = "none";
  tiersContainer.style.display = "none";
  sbContainer.style.display = "none";
  lotSubContainer.style.display = "none";
  pbContainer.style.display = "none";

  if (modeKey === "tiers") {
    tiersControls.style.display = "block";
    tiersContainer.style.display = "block";
    renderTierBoard();
  } else if (modeKey === "scoreboard") {
    sbControls.style.display = "block";
    sbContainer.style.display = "block";
    renderScoreboard();
  } else if (modeKey === "pinball") {
    pbControls.style.display = "block";
    switchLotterySubTab(currentLotterySubTab, false);
  } else {
    teamControls.style.display = "block";
    teamsContainer.style.display = "block";
    renderTeamMode();
  }
  updateAuthUI();
}

function switchLotterySubTab(subTab, shouldRender = true) {
  currentLotterySubTab = subTab === "pinball" ? "pinball" : "lottery";
  const lotBtn = document.getElementById("subTabLotteryBtn");
  const pbBtn = document.getElementById("subTabPinballBtn");
  const hintEl = document.getElementById("lotterySubHint");
  const lotSubContainer = document.getElementById("lotterySubContainer");
  const pbContainer = document.getElementById("pinballContainer");

  if (lotBtn) lotBtn.classList.toggle("active", currentLotterySubTab === "lottery");
  if (pbBtn) pbBtn.classList.toggle("active", currentLotterySubTab === "pinball");

  if (currentLotterySubTab === "lottery") {
    if (hintEl) hintEl.textContent = "1~4티어 명단을 입력하고 추첨하면 1~10팀에 순서대로 배정됩니다.";
    lotSubContainer.style.display = "block";
    pbContainer.style.display = "none";
    if (shouldRender) renderLotterySubTab();
  } else {
    if (hintEl) hintEl.textContent = "참가자 이름을 입력하고 핀볼을 드롭하여 순위 슬롯을 추첨하세요.";
    lotSubContainer.style.display = "none";
    pbContainer.style.display = "block";
    if (shouldRender) renderPinballTab();
  }
}

function renderTeamMode() {
  normalizeModeData(currentMode);
  const modeObj = appData.modes[currentMode];
  const meta = modesMeta.find(m => m.key === currentMode) || { label: currentMode, max_members: 4 };

  document.getElementById("modeTitleBadge").textContent = `${getChannelLabel(currentChannel)} · ${meta.label} 팀 구성`;
  document.getElementById("teamCountWrap").style.display = "inline-flex";

  const selectEl = document.getElementById("teamCountSelect");
  selectEl.innerHTML = "";
  for (let c = 2; c <= 10; c++) {
    const opt = document.createElement("option");
    opt.value = String(c);
    opt.textContent = `${c}팀`;
    if (c === modeObj.team_count) opt.selected = true;
    selectEl.appendChild(opt);
  }

  let totalMembers = 0;
  let totalKills = 0;
  let totalChicken = 0;

  const container = document.getElementById("teamsContainer");
  container.innerHTML = "";

  modeObj.teams.forEach((team, tIdx) => {
    let teamKills = 0;
    let teamDamage = 0;
    let teamRankPts = 0;
    let filledCount = 0;

    team.members.forEach(m => {
      if ((m.name || "").trim()) filledCount++;
      teamKills += parseNumberOrZero(m.kills);
      teamDamage += parseNumberOrZero(m.damage);
      teamRankPts += parseNumberOrZero(m.rank_points);
    });

    const chickenVal = parseNumberOrZero(team.chicken);
    const teamTotalScore = teamKills + chickenVal + teamRankPts;

    totalMembers += filledCount;
    totalKills += teamKills;
    totalChicken += chickenVal;

    const card = document.createElement("div");
    card.className = "card";

    const header = document.createElement("div");
    header.className = "team-header";

    const leftGroup = document.createElement("div");
    leftGroup.className = "team-title-group";

    const badge = document.createElement("span");
    badge.className = "team-badge";
    badge.textContent = `#${tIdx + 1}`;

    const teamNameInput = document.createElement("input");
    teamNameInput.type = "text";
    teamNameInput.className = "full-edit-only";
    teamNameInput.value = team.name;
    teamNameInput.placeholder = `${tIdx + 1}팀`;
    teamNameInput.onchange = (e) => {
      team.name = e.target.value;
      scheduleSaveMode(currentMode);
    };

    leftGroup.appendChild(badge);
    leftGroup.appendChild(teamNameInput);

    const rightGroup = document.createElement("div");
    rightGroup.className = "team-right";

    const chickenLabel = document.createElement("span");
    chickenLabel.className = "field-label";
    chickenLabel.textContent = "치킨 보너스";

    const chickenInput = document.createElement("input");
    chickenInput.type = "number";
    chickenInput.className = "full-edit-only";
    chickenInput.value = chickenVal;
    chickenInput.onchange = (e) => {
      team.chicken = parseNumberOrZero(e.target.value);
      renderTeamMode();
      scheduleSaveMode(currentMode);
    };

    const summarySpan = document.createElement("span");
    summarySpan.className = "summary-text";
    summarySpan.textContent = `킬 ${teamKills} · 딜 ${teamDamage} · 순위점수 ${teamRankPts} · 총점 ${teamTotalScore}`;

    rightGroup.appendChild(chickenLabel);
    rightGroup.appendChild(chickenInput);
    rightGroup.appendChild(summarySpan);

    header.appendChild(leftGroup);
    header.appendChild(rightGroup);
    card.appendChild(header);

    team.members.forEach((member, mIdx) => {
      const row = document.createElement("div");
      row.className = "member-row";

      const slot = document.createElement("span");
      slot.className = "slot-label";
      slot.textContent = meta.max_members === 1 ? "솔로" : `P${mIdx + 1}`;

      const nameInput = document.createElement("input");
      nameInput.type = "text";
      nameInput.className = "member-name full-edit-only";
      nameInput.value = member.name;
      nameInput.placeholder = `선수 ${mIdx + 1}`;
      nameInput.onchange = (e) => {
        member.name = e.target.value;
        scheduleSaveMode(currentMode);
      };

      const tierSelect = document.createElement("select");
      tierSelect.className = "full-edit-only";
      tiersList.forEach(t => {
        const opt = document.createElement("option");
        opt.value = t;
        opt.textContent = t;
        if (member.tier === t) opt.selected = true;
        tierSelect.appendChild(opt);
      });
      tierSelect.onchange = (e) => {
        member.tier = e.target.value;
        scheduleSaveMode(currentMode);
      };

      const killLbl = document.createElement("span");
      killLbl.className = "field-label";
      killLbl.textContent = "킬";

      const killInput = document.createElement("input");
      killInput.type = "number";
      killInput.className = "full-edit-only";
      killInput.value = member.kills;
      killInput.onchange = (e) => {
        member.kills = parseNumberOrZero(e.target.value);
        renderTeamMode();
        scheduleSaveMode(currentMode);
      };

      const dmgLbl = document.createElement("span");
      dmgLbl.className = "field-label";
      dmgLbl.textContent = "딜";

      const dmgInput = document.createElement("input");
      dmgInput.type = "number";
      dmgInput.className = "full-edit-only";
      dmgInput.value = member.damage;
      dmgInput.onchange = (e) => {
        member.damage = parseNumberOrZero(e.target.value);
        renderTeamMode();
        scheduleSaveMode(currentMode);
      };

      const rpLbl = document.createElement("span");
      rpLbl.className = "field-label";
      rpLbl.textContent = "순위점수";

      const rpInput = document.createElement("input");
      rpInput.type = "number";
      rpInput.className = "full-edit-only";
      rpInput.value = member.rank_points;
      rpInput.onchange = (e) => {
        member.rank_points = parseNumberOrZero(e.target.value);
        renderTeamMode();
        scheduleSaveMode(currentMode);
      };

      row.appendChild(slot);
      row.appendChild(nameInput);
      row.appendChild(tierSelect);
      row.appendChild(killLbl);
      row.appendChild(killInput);
      row.appendChild(dmgLbl);
      row.appendChild(dmgInput);
      row.appendChild(rpLbl);
      row.appendChild(rpInput);
      card.appendChild(row);
    });

    container.appendChild(card);
  });

  document.getElementById("teamSummary").textContent =
    `총 ${modeObj.team_count}팀 · 등록 인원 ${totalMembers}명 · 총 킬 ${totalKills} · 치킨합 ${totalChicken}`;
  updateAuthUI();
}

function renderTierBoard() {
  ensureTierBoardStructure();
  const container = document.getElementById("tiersContainer");
  container.innerHTML = "";

  let totalPlayers = 0;
  tiersList.forEach(t => {
    totalPlayers += (appData.tier_board[t] || []).length;
  });
  document.getElementById("tiersSummary").textContent = `전체 등록 인원 ${totalPlayers}명`;

  const groupsWrap = document.createElement("div");
  groupsWrap.className = "tier-groups-wrap";

  tierGroups.forEach(grp => {
    const groupName = grp.group;
    const subTiers = grp.tiers || [];

    let groupCount = 0;
    subTiers.forEach(st => {
      groupCount += (appData.tier_board[st] || []).length;
    });

    const groupCard = document.createElement("div");
    groupCard.className = "tier-group-card";

    const banner = document.createElement("div");
    banner.className = "tier-group-banner";
    banner.innerHTML = `<span>${escapeHtml(groupName)}</span><span class="tier-group-count">${groupCount}명</span>`;
    groupCard.appendChild(banner);

    const colsGrid = document.createElement("div");
    colsGrid.className = "subtier-cols " + (subTiers.length === 1 ? "cols-1" : "cols-4");

    subTiers.forEach(subTier => {
      const members = appData.tier_board[subTier] || [];
      const col = document.createElement("div");
      col.className = "subtier-col";

      const colTop = document.createElement("div");
      const colHeader = document.createElement("div");
      colHeader.className = "subtier-col-header";
      const shortLabel = subTier.startsWith(groupName + " ")
        ? subTier.slice(groupName.length + 1)
        : subTier;
      colHeader.textContent = `${shortLabel} (${members.length})`;
      colTop.appendChild(colHeader);

      const listEl = document.createElement("div");
      listEl.className = "subtier-vertical-list";

      members.forEach((name, idx) => {
        const item = document.createElement("div");
        item.className = "vertical-member-item";

        const nameSpan = document.createElement("span");
        nameSpan.className = "vertical-member-name";
        nameSpan.title = name;
        nameSpan.textContent = name;

        const delBtn = document.createElement("button");
        delBtn.type = "button";
        delBtn.className = "chip-del full-edit-only";
        delBtn.title = "삭제";
        delBtn.textContent = "×";
        delBtn.onclick = () => removePlayerFromTier(subTier, idx);

        item.appendChild(nameSpan);
        item.appendChild(delBtn);
        listEl.appendChild(item);
      });

      colTop.appendChild(listEl);
      col.appendChild(colTop);

      const addBox = document.createElement("div");
      addBox.className = "subtier-add-box";

      const addInput = document.createElement("input");
      addInput.type = "text";
      addInput.className = "subtier-add-input full-edit-only";
      addInput.placeholder = "닉네임";
      addInput.onkeydown = (e) => {
        if (e.key === "Enter" && !isComposing) {
          e.preventDefault();
          addPlayerToTier(subTier, addInput);
        }
      };

      const addBtn = document.createElement("button");
      addBtn.type = "button";
      addBtn.className = "subtier-add-btn primary full-edit-only";
      addBtn.textContent = "+";
      addBtn.onclick = () => addPlayerToTier(subTier, addInput);

      addBox.appendChild(addInput);
      addBox.appendChild(addBtn);
      col.appendChild(addBox);

      colsGrid.appendChild(col);
    });

    groupCard.appendChild(colsGrid);
    groupsWrap.appendChild(groupCard);
  });

  container.appendChild(groupsWrap);
  updateAuthUI();
}

function addPlayerToTier(tierName, inputEl) {
  if (!fullEditAllowed) return;
  const clean = (inputEl.value || "").trim();
  if (!clean) return;
  ensureTierBoardStructure();
  if (!appData.tier_board[tierName].includes(clean)) {
    appData.tier_board[tierName].push(clean);
  }
  inputEl.value = "";
  renderTierBoard();
  scheduleSaveTierBoard();
}

function removePlayerFromTier(tierName, idx) {
  if (!fullEditAllowed) return;
  ensureTierBoardStructure();
  appData.tier_board[tierName].splice(idx, 1);
  renderTierBoard();
  scheduleSaveTierBoard();
}

async function resetTierBoard() {
  if (!fullEditAllowed) return;
  if (!confirm("티어표를 기본 명단으로 복원하시겠습니까? (모든 방에 공통 적용됩니다.)")) return;
  try {
    const res = await fetch(`/api/tier-board/reset?channel=${encodeURIComponent(currentChannel)}`, {
      method: "POST",
      headers: authHeaders()
    });
    const out = await res.json();
    if (!res.ok) {
      alert(out.detail || "티어표 복원 실패");
      return;
    }
    if (out.version !== undefined) lastServerVersion = out.version;
    if (out.tier_board) appData.tier_board = out.tier_board;
    if (out.data && out.data.tier_board) appData.tier_board = out.data.tier_board;
    renderTierBoard();
  } catch (err) {
    alert("티어표 복원 중 오류가 발생했습니다.");
  }
}

function setScoreboardMode(modeKey) {
  ensureScoreboardStructure();
  appData.scoreboard.active_team_mode = modeKey;
  renderScoreboard();
  scheduleSaveScoreboard();
}

function setScoreboardViewStyle(styleKey) {
  ensureScoreboardStructure();
  appData.scoreboard.view_style = styleKey === "board" ? "board" : "table";
  renderScoreboard();
  scheduleSaveScoreboard();
}

function togglePctOption(which, checked) {
  ensureScoreboardStructure();
  if (which === "team") {
    appData.scoreboard.show_team_pct = Boolean(checked);
  } else if (which === "personal") {
    appData.scoreboard.show_personal_pct = Boolean(checked);
  }
  renderScoreboard();
  scheduleSaveScoreboard();
}

function changeTargetScore(val) {
  ensureScoreboardStructure();
  const parsed = parseInt(val, 10);
  appData.scoreboard.target_score = Number.isNaN(parsed) ? 300 : Math.max(1, Math.min(999999, parsed));
  renderScoreboard();
  scheduleSaveScoreboard();
}

function changeMapChickenPoints(which, val) {
  ensureScoreboardStructure();
  const parsed = parseInt(val, 10);
  if (which === "big") {
    appData.scoreboard.big_map_points = Number.isNaN(parsed) ? 8 : Math.max(0, Math.min(999, parsed));
  } else {
    appData.scoreboard.small_map_points = Number.isNaN(parsed) ? 5 : Math.max(0, Math.min(999, parsed));
  }
  renderScoreboard();
  scheduleSaveScoreboard();
}

function renderScoreboard() {
  ensureScoreboardStructure();
  const sb = appData.scoreboard;
  const activeMode = sb.active_team_mode || "solo";
  const viewStyle = sb.view_style || "table";
  const showTeamPct = sb.show_team_pct !== false;
  const showPersonalPct = sb.show_personal_pct === true;

  const pillsEl = document.getElementById("sbModePills");
  pillsEl.innerHTML = "";
  teamModesMeta.forEach(tm => {
    const b = document.createElement("button");
    b.type = "button";
    b.className = "pill-btn" + (tm.key === activeMode ? " active" : "");
    b.textContent = tm.label;
    b.onclick = () => setScoreboardMode(tm.key);
    pillsEl.appendChild(b);
  });

  const tableBtn = document.getElementById("viewStyleTableBtn");
  const boardBtn = document.getElementById("viewStyleBoardBtn");
  if (tableBtn) tableBtn.classList.toggle("active", viewStyle === "table");
  if (boardBtn) boardBtn.classList.toggle("active", viewStyle === "board");

  const teamPctChk = document.getElementById("showTeamPctChk");
  const personalPctChk = document.getElementById("showPersonalPctChk");
  if (teamPctChk) teamPctChk.checked = showTeamPct;
  if (personalPctChk) personalPctChk.checked = showPersonalPct;

  const targetInput = document.getElementById("targetScoreInput");
  if (targetInput && document.activeElement !== targetInput) {
    targetInput.value = sb.target_score ?? 300;
  }

  const bigInput = document.getElementById("bigMapPtsInput");
  if (bigInput && document.activeElement !== bigInput) {
    bigInput.value = sb.big_map_points ?? 8;
  }

  const smallInput = document.getElementById("smallMapPtsInput");
  if (smallInput && document.activeElement !== smallInput) {
    smallInput.value = sb.small_map_points ?? 5;
  }

  const statsList = computeScoreboardStats(activeMode);
  const maxMembers = getMaxMembersForMode(activeMode);
  const modeLabel = (teamModesMeta.find(m => m.key === activeMode) || { label: activeMode }).label;

  let grandTotal = 0;
  statsList.forEach(st => { grandTotal += st.teamTotal; });
  document.getElementById("sbSummary").textContent =
    `${getChannelLabel(currentChannel)} · ${modeLabel} · 큰맵 ${sb.big_map_points}점 / 작은맵 ${sb.small_map_points}점 · 전체 누적 ${grandTotal}점`;

  const container = document.getElementById("scoreboardContainer");
  container.innerHTML = "";

  const shell = document.createElement("div");
  shell.className = "sb-section-shell";

  const summaryGrid = document.createElement("div");
  summaryGrid.className = "sb-summary-grid";
  statsList.forEach(st => {
    const mini = document.createElement("div");
    mini.className = "sb-mini-card";

    const nameEl = document.createElement("span");
    nameEl.className = "sb-mini-name";
    nameEl.textContent = st.teamName;

    const rightEl = document.createElement("span");
    rightEl.className = "sb-mini-right";

    const scoreEl = document.createElement("span");
    scoreEl.className = "sb-mini-score";
    scoreEl.textContent = showTeamPct
      ? `${st.teamTotal}점 (${st.pct}%)`
      : `${st.teamTotal}점`;

    const tgtLbl = document.createElement("span");
    tgtLbl.className = "team-target-inline";
    tgtLbl.innerHTML = `<span>목표</span>`;

    const tgtInput = document.createElement("input");
    tgtInput.type = "number";
    tgtInput.className = "target-input";
    tgtInput.min = "1";
    tgtInput.max = "999999";
    tgtInput.value = st.targetScore;
    tgtInput.onchange = (e) => changeTeamTargetScore(st.teamIndex, st.team.id, e.target.value);

    tgtLbl.appendChild(tgtInput);
    rightEl.appendChild(scoreEl);
    rightEl.appendChild(tgtLbl);

    mini.appendChild(nameEl);
    mini.appendChild(rightEl);
    summaryGrid.appendChild(mini);
  });
  shell.appendChild(summaryGrid);

  if (viewStyle === "board") {
    const boardGrid = document.createElement("div");
    boardGrid.className = "board-grid";

    if (activeMode === "solo") {
      const card = document.createElement("div");
      const teamCount = statsList.length;
      if (teamCount >= 5) card.className = "match-board-card many-teams";
      else card.className = "match-board-card";

      const toneCycle = ["tone-blue", "tone-pink", "tone-purple", "tone-orange", "tone-yellow"];
      const colsStyle = `grid-template-columns: repeat(${Math.max(1, teamCount)}, minmax(0, 1fr));`;

      const headerRow = document.createElement("div");
      headerRow.className = "match-board-columns";
      headerRow.style.cssText = colsStyle;
      statsList.forEach((st, idx) => {
        const tone = toneCycle[idx % toneCycle.length];
        const cell = document.createElement("div");
        cell.className = `match-board-header ${tone}`;
        cell.style.borderBottom = "none";
        if (idx > 0) cell.style.borderLeft = "1px dashed var(--board-border)";
        cell.textContent = showTeamPct ? `${st.teamName} (${st.pct}%)` : st.teamName;
        headerRow.appendChild(cell);
      });
      card.appendChild(headerRow);

      const bodyRow = document.createElement("div");
      bodyRow.className = "match-board-columns";
      bodyRow.style.cssText = colsStyle;
      statsList.forEach(st => {
        const col = document.createElement("div");
        col.className = "match-board-col";
        const pName = getMemberDisplayName(st.team, 0, activeMode);
        const mScore = st.memberTotals[0] ?? 0;
        const mPct = st.targetScore > 0 ? ((mScore / st.targetScore) * 100).toFixed(1) : "0.0";
        const pDiv = document.createElement("div");
        pDiv.className = "match-board-player";
        pDiv.textContent = showPersonalPct ? `${pName} (${mPct}%)` : pName;
        col.appendChild(pDiv);
        bodyRow.appendChild(col);
      });
      card.appendChild(bodyRow);

      const chickenRow = document.createElement("div");
      chickenRow.className = "match-board-chicken-row";
      chickenRow.style.cssText = colsStyle;
      statsList.forEach((st, idx) => {
        const tone = toneCycle[idx % toneCycle.length];
        const cCell = document.createElement("div");
        cCell.className = `match-board-chicken-cell ${tone}`;
        cCell.textContent = `${st.teamTotal}점`;
        chickenRow.appendChild(cCell);
      });
      card.appendChild(chickenRow);

      const footerRow = document.createElement("div");
      footerRow.className = "match-board-chicken-row";
      footerRow.style.cssText = colsStyle;
      footerRow.style.borderBottom = "none";
      statsList.forEach((st, idx) => {
        const tone = toneCycle[idx % toneCycle.length];
        const fCell = document.createElement("div");
        fCell.className = `match-board-chicken-cell ${tone}`;
        fCell.textContent = `치킨 ${st.chickenCount}회`;
        footerRow.appendChild(fCell);
      });
      card.appendChild(footerRow);

      boardGrid.appendChild(card);
    } else {
      const multiGrid = document.createElement("div");
      multiGrid.className = "mefun-ck-multi-grid";

      const rankedList = [...statsList].sort((a, b) => b.teamTotal - a.teamTotal);

      statsList.forEach(st => {
        const shellCard = document.createElement("div");
        shellCard.className = "mefun-ck-shell";

        const grid = document.createElement("div");
        grid.className = "mefun-ck-grid";

        const left = document.createElement("div");
        left.className = "mefun-ck-left";

        const goalTop = document.createElement("div");
        goalTop.className = "mefun-ck-goal-top";
        goalTop.innerHTML = `
          <div class="mefun-ck-small-lbl">${escapeHtml(st.teamName)} 목표</div>
          <div class="mefun-ck-big-val">${st.targetScore}점</div>
        `;
        left.appendChild(goalTop);

        const leftBody = document.createElement("div");
        leftBody.className = "mefun-ck-left-body";

        const membersWrap = document.createElement("div");
        membersWrap.className = "mefun-ck-members";
        for (let m = 0; m < maxMembers; m++) {
          const pName = getMemberDisplayName(st.team, m, activeMode);
          const mScore = st.memberTotals[m] ?? 0;
          const mPct = st.targetScore > 0 ? ((mScore / st.targetScore) * 100).toFixed(1) : "0.0";
          const mRow = document.createElement("div");
          mRow.className = "mefun-ck-member-row";
          mRow.innerHTML = `
            <span class="mefun-ck-member-name">${escapeHtml(pName)}</span>
            <span class="mefun-ck-member-score">${showPersonalPct ? `${mScore}점(${mPct}%)` : `${mScore}점`}</span>
          `;
          membersWrap.appendChild(mRow);
        }
        leftBody.appendChild(membersWrap);

        const bonusFoot = document.createElement("div");
        bonusFoot.className = "mefun-ck-bonus-foot";
        bonusFoot.innerHTML = `
          <span>치킨 ${st.chickenCount}회</span>
          <span>+${st.chickenBonusTotal}점</span>
        `;
        leftBody.appendChild(bonusFoot);

        left.appendChild(leftBody);
        grid.appendChild(left);

        const right = document.createElement("div");
        right.className = "mefun-ck-right";

        const rightTop = document.createElement("div");
        rightTop.className = "mefun-ck-right-top";
        rightTop.innerHTML = `
          <div class="mefun-ck-stat-cell">
            <div class="mefun-ck-small-lbl">팀점수</div>
            <div class="mefun-ck-big-val">${st.teamTotal}</div>
          </div>
          <div class="mefun-ck-stat-cell">
            <div class="mefun-ck-small-lbl">달성률</div>
            <div class="mefun-ck-big-val">${showTeamPct ? `${st.pct}%` : "-"}</div>
          </div>
        `;
        right.appendChild(rightTop);

        const rivalsWrap = document.createElement("div");
        rivalsWrap.className = "mefun-ck-rivals";
        rankedList.forEach((rItem, rIdx) => {
          const isMe = rItem.teamKey === st.teamKey;
          const row = document.createElement("div");
          row.className = "mefun-ck-rival-row" + (isMe ? " is-my-team" : "");
          row.innerHTML = `
            <span class="mefun-ck-rival-left">
              <span class="mefun-ck-rank">${rIdx + 1}위</span>
              <span class="mefun-ck-rival-name">${escapeHtml(rItem.teamName)}</span>
            </span>
            <span>
              <span class="mefun-ck-rival-score">${rItem.teamTotal}점</span>
              ${showTeamPct ? `<span class="mefun-ck-rival-pct"> (${rItem.pct}%)</span>` : ""}
            </span>
          `;
          rivalsWrap.appendChild(row);
        });
        right.appendChild(rivalsWrap);

        grid.appendChild(right);
        shellCard.appendChild(grid);
        multiGrid.appendChild(shellCard);
      });

      boardGrid.appendChild(multiGrid);
    }

    shell.appendChild(boardGrid);
    container.appendChild(shell);
    updateAuthUI();
    return;
  }

  statsList.forEach(st => {
    const card = document.createElement("div");
    card.className = "sb-team-card";

    const topBar = document.createElement("div");
    topBar.className = "sb-team-top";

    const titleWrap = document.createElement("div");
    titleWrap.className = "sb-team-title-wrap";

    const titleEl = document.createElement("span");
    titleEl.className = "sb-team-title";
    titleEl.textContent = showTeamPct
      ? `${st.teamName} (목표 ${st.targetScore}점 · ${st.pct}%)`
      : `${st.teamName} (목표 ${st.targetScore}점)`;

    const tgtWrap = document.createElement("span");
    tgtWrap.className = "team-target-inline";
    tgtWrap.innerHTML = `<span>목표</span>`;
    const tgtInput = document.createElement("input");
    tgtInput.type = "number";
    tgtInput.className = "target-input";
    tgtInput.min = "1";
    tgtInput.max = "999999";
    tgtInput.value = st.targetScore;
    tgtInput.onchange = (e) => changeTeamTargetScore(st.teamIndex, st.team.id, e.target.value);
    tgtWrap.appendChild(tgtInput);

    titleWrap.appendChild(titleEl);
    titleWrap.appendChild(tgtWrap);

    const totalsEl = document.createElement("div");
    totalsEl.className = "sb-team-totals";
    const parts = [];
    for (let m = 0; m < maxMembers; m++) {
      const mName = getMemberDisplayName(st.team, m, activeMode);
      const mScore = st.memberTotals[m] ?? 0;
      const mPct = st.targetScore > 0 ? ((mScore / st.targetScore) * 100).toFixed(1) : "0.0";
      parts.push(showPersonalPct ? `${mName}: ${mScore}점(${mPct}%)` : `${mName}: ${mScore}점`);
    }
    parts.push(`치킨(${st.chickenCount}회): +${st.chickenBonusTotal}점`);
    parts.push(`팀합계: ${st.teamTotal}점`);
    totalsEl.textContent = parts.join(" · ");

    topBar.appendChild(titleWrap);
    topBar.appendChild(totalsEl);
    card.appendChild(topBar);

    const tableWrap = document.createElement("div");
    tableWrap.className = "sb-table-wrap";

    const table = document.createElement("table");
    table.className = "sb-table";

    const thead = document.createElement("thead");
    const trHead = document.createElement("tr");

    const thRound = document.createElement("th");
    thRound.className = "round-col";
    thRound.textContent = "R";
    trHead.appendChild(thRound);

    const thMap = document.createElement("th");
    thMap.textContent = "맵";
    trHead.appendChild(thMap);

    const thChicken = document.createElement("th");
    thChicken.textContent = "치킨";
    trHead.appendChild(thChicken);

    for (let m = 0; m < maxMembers; m++) {
      const mName = getMemberDisplayName(st.team, m, activeMode);
      const thKill = document.createElement("th");
      thKill.textContent = `${mName} 킬`;
      trHead.appendChild(thKill);

      const thDeath = document.createElement("th");
      thDeath.textContent = `${mName} 사`;
      trHead.appendChild(thDeath);
    }

    const thSum = document.createElement("th");
    thSum.textContent = "합계";
    trHead.appendChild(thSum);

    thead.appendChild(trHead);
    table.appendChild(thead);

    const tbody = document.createElement("tbody");

    for (let r = 1; r <= maxRounds; r++) {
      const entry = getRoundEntry(activeMode, st.teamKey, r);
      const rScore = computeTeamRoundScore(activeMode, entry);

      const tr = document.createElement("tr");

      const tdRound = document.createElement("td");
      tdRound.className = "round-col";
      tdRound.textContent = String(r);
      tr.appendChild(tdRound);

      const tdMap = document.createElement("td");
      const mapGroup = document.createElement("div");
      mapGroup.className = "map-chk-group";

      const bigLbl = document.createElement("label");
      bigLbl.className = "map-chk-label";
      bigLbl.title = `큰맵 치킨 ${sb.big_map_points}점`;
      const bigChk = document.createElement("input");
      bigChk.type = "checkbox";
      bigChk.className = "map-chk";
      bigChk.checked = entry.map_type !== "small";
      bigChk.onchange = () => {
        entry.map_type = "big";
        renderScoreboard();
        scheduleSaveScoreboard();
      };
      bigLbl.appendChild(bigChk);
      bigLbl.appendChild(document.createTextNode("대"));

      const smallLbl = document.createElement("label");
      smallLbl.className = "map-chk-label";
      smallLbl.title = `작은맵 치킨 ${sb.small_map_points}점`;
      const smallChk = document.createElement("input");
      smallChk.type = "checkbox";
      smallChk.className = "map-chk";
      smallChk.checked = entry.map_type === "small";
      smallChk.onchange = () => {
        entry.map_type = "small";
        renderScoreboard();
        scheduleSaveScoreboard();
      };
      smallLbl.appendChild(smallChk);
      smallLbl.appendChild(document.createTextNode("소"));

      mapGroup.appendChild(bigLbl);
      mapGroup.appendChild(smallLbl);
      tdMap.appendChild(mapGroup);
      tr.appendChild(tdMap);

      const tdChicken = document.createElement("td");
      const chkChicken = document.createElement("input");
      chkChicken.type = "checkbox";
      chkChicken.className = "death-chk";
      chkChicken.checked = Boolean(entry.chicken);
      chkChicken.onchange = (e) => {
        entry.chicken = Boolean(e.target.checked);
        renderScoreboard();
        scheduleSaveScoreboard();
      };
      tdChicken.appendChild(chkChicken);
      tr.appendChild(tdChicken);

      for (let m = 0; m < maxMembers; m++) {
        const tdKill = document.createElement("td");
        const kInput = document.createElement("input");
        kInput.type = "number";
        kInput.className = "kill-input";
        kInput.value = entry.kills[m] ?? 0;
        kInput.onfocus = () => { isEditingScoreInput = true; };
        kInput.onblur = () => {
          isEditingScoreInput = false;
          renderScoreboard();
        };
        kInput.onchange = (e) => {
          entry.kills[m] = parseNumberOrZero(e.target.value);
          renderScoreboard();
          scheduleSaveScoreboard();
        };
        tdKill.appendChild(kInput);
        tr.appendChild(tdKill);

        const tdDeath = document.createElement("td");
        const deathWrap = document.createElement("div");
        deathWrap.className = "death-cell-wrap";

        const dChk = document.createElement("input");
        dChk.type = "checkbox";
        dChk.className = "death-chk";
        dChk.title = "사망 체크";
        dChk.checked = Boolean(entry.deaths[m]);
        dChk.onchange = (e) => {
          entry.deaths[m] = Boolean(e.target.checked);
          scheduleSaveScoreboard();
        };
        deathWrap.appendChild(dChk);

        const pVal = parseNumberOrZero(entry.penalties[m]);
        if (pVal !== 0) {
          const pSpan = document.createElement("span");
          pSpan.className = "pen-tag";
          pSpan.textContent = pVal > 0 ? `+${pVal}` : `${pVal}`;
          deathWrap.appendChild(pSpan);
        }

        const pBtn = document.createElement("button");
        pBtn.type = "button";
        pBtn.className = "chip-del";
        pBtn.title = "감점/보정 입력";
        pBtn.textContent = "±";
        pBtn.onclick = () => {
          const cur = entry.penalties[m] ?? 0;
          const ans = prompt(`${getMemberDisplayName(st.team, m, activeMode)} ${r}R 감점/보정 점수 입력 (예: -5, -10, 0):`, String(cur));
          if (ans === null) return;
          entry.penalties[m] = parseNumberOrZero(ans);
          renderScoreboard();
          scheduleSaveScoreboard();
        };
        deathWrap.appendChild(pBtn);

        tdDeath.appendChild(deathWrap);
        tr.appendChild(tdDeath);
      }

      const tdSum = document.createElement("td");
      tdSum.className = "round-sum-cell";
      tdSum.textContent = String(rScore);
      tr.appendChild(tdSum);

      tbody.appendChild(tr);
    }

    table.appendChild(tbody);
    tableWrap.appendChild(table);
    card.appendChild(tableWrap);
    shell.appendChild(card);
  });

  container.appendChild(shell);
  updateAuthUI();
}

function renderLotterySubTab() {
  ensureTeamLotteryStructure();
  const container = document.getElementById("lotterySubContainer");
  container.innerHTML = "";

  const shell = document.createElement("div");
  shell.className = "tl-shell";

  const inputsGrid = document.createElement("div");
  inputsGrid.className = "tl-inputs-grid";

  LOTTERY_TIERS.forEach(tierKey => {
    const candidates = getLotteryCandidates(tierKey);
    const drawnList = appData.team_lottery.drawn[tierKey] || [];
    const nextIdx = appData.team_lottery.next_team_idx[tierKey] || 0;

    const card = document.createElement("div");
    card.className = "tl-tier-card";

    const head = document.createElement("div");
    head.className = "tl-tier-head";

    const titleEl = document.createElement("span");
    titleEl.className = "tl-tier-title";
    titleEl.textContent = tierKey;

    const headRight = document.createElement("div");
    headRight.className = "tl-tier-head-right";

    const countEl = document.createElement("span");
    countEl.className = "tl-tier-count";
    countEl.textContent = `남은 ${candidates.length}명 · 다음 ${Math.min(nextIdx + 1, LOTTERY_TEAM_COUNT)}팀`;

    const tierResetBtn = document.createElement("button");
    tierResetBtn.type = "button";
    tierResetBtn.className = "danger tl-tier-reset-btn";
    tierResetBtn.textContent = "티어별 초기화";
    tierResetBtn.onclick = () => resetSingleLotteryTier(tierKey);

    headRight.appendChild(countEl);
    headRight.appendChild(tierResetBtn);

    head.appendChild(titleEl);
    head.appendChild(headRight);
    card.appendChild(head);

    const ta = document.createElement("textarea");
    ta.className = "tl-textarea";
    ta.placeholder = `${tierKey} 참가자 이름 입력 (줄바꿈 또는 쉼표 구분)`;
    ta.value = appData.team_lottery.inputs[tierKey] || "";
    ta.onchange = (e) => {
      appData.team_lottery.inputs[tierKey] = e.target.value;
      renderLotterySubTab();
      scheduleSaveTeamLottery();
    };
    card.appendChild(ta);

    const drawBtn = document.createElement("button");
    drawBtn.type = "button";
    drawBtn.className = "primary tl-draw-btn";
    drawBtn.textContent = `${tierKey} 추첨`;
    drawBtn.disabled = candidates.length === 0 || nextIdx >= LOTTERY_TEAM_COUNT;
    drawBtn.onclick = () => drawFromTier(tierKey);
    card.appendChild(drawBtn);

    const drawnBox = document.createElement("div");
    drawnBox.className = "tl-drawn-box";

    const drawnLabel = document.createElement("div");
    drawnLabel.className = "tl-drawn-label";
    drawnLabel.textContent = `추첨 이력 (${drawnList.length}명)`;
    drawnBox.appendChild(drawnLabel);

    const chipsWrap = document.createElement("div");
    chipsWrap.className = "tl-drawn-chips";
    if (drawnList.length === 0) {
      const emptySpan = document.createElement("span");
      emptySpan.className = "tl-slot-empty";
      emptySpan.textContent = "아직 추첨된 인원이 없습니다.";
      chipsWrap.appendChild(emptySpan);
    } else {
      drawnList.forEach((nm, idx) => {
        const chip = document.createElement("span");
        chip.className = "tl-drawn-chip" + (idx === drawnList.length - 1 ? " latest" : "");
        chip.textContent = `${idx + 1}. ${nm}`;
        chipsWrap.appendChild(chip);
      });
    }
    drawnBox.appendChild(chipsWrap);
    card.appendChild(drawnBox);

    inputsGrid.appendChild(card);
  });

  shell.appendChild(inputsGrid);

  const resultCard = document.createElement("div");
  resultCard.className = "tl-result-card";

  const resultTop = document.createElement("div");
  resultTop.className = "tl-result-top";
  resultTop.innerHTML = `
    <span class="tl-result-title">1~10팀 추첨 배정 현황</span>
    <span class="info-text">각 팀의 티어 슬롯을 클릭해 개별 비우기가 가능합니다.</span>
  `;
  resultCard.appendChild(resultTop);

  const teamsGrid = document.createElement("div");
  teamsGrid.className = "tl-teams-grid";

  for (let teamIdx = 0; teamIdx < LOTTERY_TEAM_COUNT; teamIdx++) {
    const teamBox = document.createElement("div");
    teamBox.className = "tl-team-box";

    const teamHead = document.createElement("div");
    teamHead.className = "tl-team-box-head";
    teamHead.innerHTML = `<span>${teamIdx + 1}팀</span>`;
    teamBox.appendChild(teamHead);

    LOTTERY_TIERS.forEach(tierKey => {
      const slotItem = appData.team_lottery.slots[tierKey][teamIdx] || { name: "", tier: "" };
      const hasName = Boolean(slotItem.name);

      const row = document.createElement("div");
      row.className = "tl-slot-row";

      const tierTag = document.createElement("span");
      tierTag.className = "tl-slot-tier";
      tierTag.textContent = tierKey;

      const nameSpan = document.createElement("span");
      if (hasName) {
        nameSpan.className = "tl-slot-name";
        nameSpan.title = slotItem.name;
        nameSpan.textContent = slotItem.name;
      } else {
        nameSpan.className = "tl-slot-empty";
        nameSpan.textContent = "미배정";
      }

      row.appendChild(tierTag);
      row.appendChild(nameSpan);

      if (hasName) {
        const delBtn = document.createElement("button");
        delBtn.type = "button";
        delBtn.className = "tl-slot-del";
        delBtn.title = "배정 취소";
        delBtn.textContent = "×";
        delBtn.onclick = () => removeLotterySlot(tierKey, teamIdx);
        row.appendChild(delBtn);
      }

      teamBox.appendChild(row);
    });

    teamsGrid.appendChild(teamBox);
  }

  resultCard.appendChild(teamsGrid);
  shell.appendChild(resultCard);
  container.appendChild(shell);
}

function drawFromTier(tierKey) {
  ensureTeamLotteryStructure();
  const candidates = getLotteryCandidates(tierKey);
  let nextIdx = appData.team_lottery.next_team_idx[tierKey] || 0;

  while (nextIdx < LOTTERY_TEAM_COUNT && appData.team_lottery.slots[tierKey][nextIdx]?.name) {
    nextIdx++;
  }
  if (candidates.length === 0 || nextIdx >= LOTTERY_TEAM_COUNT) {
    renderLotterySubTab();
    return;
  }

  const randPos = Math.floor(Math.random() * candidates.length);
  const picked = candidates[randPos];

  appData.team_lottery.drawn[tierKey].push(picked);
  appData.team_lottery.slots[tierKey][nextIdx] = { name: picked, tier: tierKey };

  let updatedNext = nextIdx + 1;
  while (updatedNext < LOTTERY_TEAM_COUNT && appData.team_lottery.slots[tierKey][updatedNext]?.name) {
    updatedNext++;
  }
  appData.team_lottery.next_team_idx[tierKey] = updatedNext;

  renderLotterySubTab();
  scheduleSaveTeamLottery();
}

function removeLotterySlot(tierKey, teamIdx) {
  ensureTeamLotteryStructure();
  const cur = appData.team_lottery.slots[tierKey][teamIdx];
  if (!cur || !cur.name) return;
  const removedName = cur.name;
  appData.team_lottery.slots[tierKey][teamIdx] = { name: "", tier: "" };
  appData.team_lottery.drawn[tierKey] = (appData.team_lottery.drawn[tierKey] || []).filter(x => x !== removedName);

  let firstEmpty = 0;
  while (firstEmpty < LOTTERY_TEAM_COUNT && appData.team_lottery.slots[tierKey][firstEmpty]?.name) {
    firstEmpty++;
  }
  appData.team_lottery.next_team_idx[tierKey] = firstEmpty;

  renderLotterySubTab();
  scheduleSaveTeamLottery();
}

function resetSingleLotteryTier(tierKey) {
  ensureTeamLotteryStructure();
  if (!LOTTERY_TIERS.includes(tierKey)) return;
  if (!confirm(`${tierKey}의 추첨 이력과 팀 배정을 초기화하시겠습니까? (입력된 명단은 유지됩니다.)`)) return;

  appData.team_lottery.drawn[tierKey] = [];
  appData.team_lottery.slots[tierKey] = Array.from({ length: LOTTERY_TEAM_COUNT }, () => ({ name: "", tier: "" }));
  appData.team_lottery.next_team_idx[tierKey] = 0;

  renderLotterySubTab();
  scheduleSaveTeamLottery();
}

function resetAllTeamLottery() {
  if (!confirm("현재 방의 추첨(1~4티어 입력/이력/1~10팀 배정)을 모두 초기화하시겠습니까?")) return;
  appData.team_lottery = {
    inputs: { "1티어": "", "2티어": "", "3티어": "", "4티어": "" },
    drawn: { "1티어": [], "2티어": [], "3티어": [], "4티어": [] },
    slots: {
      "1티어": Array.from({ length: LOTTERY_TEAM_COUNT }, () => ({ name: "", tier: "" })),
      "2티어": Array.from({ length: LOTTERY_TEAM_COUNT }, () => ({ name: "", tier: "" })),
      "3티어": Array.from({ length: LOTTERY_TEAM_COUNT }, () => ({ name: "", tier: "" })),
      "4티어": Array.from({ length: LOTTERY_TEAM_COUNT }, () => ({ name: "", tier: "" }))
    },
    next_team_idx: { "1티어": 0, "2티어": 0, "3티어": 0, "4티어": 0 }
  };
  renderLotterySubTab();
  scheduleSaveTeamLottery();
}

let pinballAnimId = null;
let pinballBalls = [];
let pinballWinners = [];
let pinballNamesText = "";

function renderPinballTab() {
  const container = document.getElementById("pinballContainer");
  container.innerHTML = `
    <div class="pinball-layout">
      <div class="pinball-stage-card">
        <div class="pinball-canvas-wrap">
          <canvas id="pinballCanvas" width="640" height="520"></canvas>
        </div>
        <div class="pinball-controls-row">
          <div style="display:flex; gap:8px; flex-wrap:wrap;">
            <button type="button" class="primary" onclick="dropPinball()">핀볼 드롭</button>
            <button type="button" onclick="dropAllPinball()">전체 드롭</button>
            <button type="button" class="danger" onclick="clearPinballSlots()">슬롯 초기화</button>
          </div>
          <span id="pinballStatusText" class="info-text">대기 중</span>
        </div>
        <div id="pinballWinnerBanner" class="pinball-winner-banner" style="display:none;"></div>
      </div>

      <div class="pinball-right-col">
        <div class="pinball-panel">
          <div class="pinball-panel-title">
            <span>참가자 명단</span>
            <button type="button" onclick="loadFromLotteryInputs()">1~4티어 불러오기</button>
          </div>
          <textarea id="pinballNamesInput" class="pinball-names-textarea" placeholder="줄바꿈 또는 쉼표로 이름 입력">${escapeHtml(pinballNamesText)}</textarea>
        </div>

        <div class="pinball-panel">
          <div class="pinball-panel-title">
            <span>도착 슬롯 결과</span>
            <span id="pinballSlotCount" class="info-text">0명</span>
          </div>
          <div id="pinballSlotList" class="pinball-slot-list"></div>
        </div>
      </div>
    </div>
  `;
  drawPinballFrame();
  updatePinballSlotListUI();
}

function loadFromLotteryInputs() {
  ensureTeamLotteryStructure();
  const names = [];
  LOTTERY_TIERS.forEach(t => {
    String(appData.team_lottery.inputs[t] || "").split(/[\n,]+/).forEach(n => {
      const c = n.trim();
      if (c && !names.includes(c)) names.push(c);
    });
  });
  pinballNamesText = names.join("\n");
  const ta = document.getElementById("pinballNamesInput");
  if (ta) ta.value = pinballNamesText;
}

function getPinballPool() {
  const ta = document.getElementById("pinballNamesInput");
  if (ta) pinballNamesText = ta.value;
  return String(pinballNamesText || "")
    .split(/[\n,]+/)
    .map(s => s.trim())
    .filter(Boolean);
}

const PINBALL_SLOTS = 8;

function getPinPegs() {
  const pegs = [];
  const rows = 9;
  for (let r = 0; r < rows; r++) {
    const y = 95 + r * 36;
    const cols = r % 2 === 0 ? 9 : 8;
    const spacing = 62;
    const totalW = (cols - 1) * spacing;
    const startX = (640 - totalW) / 2;
    for (let c = 0; c < cols; c++) {
      pegs.push({ x: startX + c * spacing, y, r: 5.5 });
    }
  }
  return pegs;
}

function spawnSingleBall(name) {
  const startX = 120 + Math.random() * 400;
  pinballBalls.push({
    name,
    x: startX,
    y: 28,
    vx: (Math.random() - 0.5) * 2.2,
    vy: 0,
    radius: 10,
    color: `hsl(${Math.floor(Math.random() * 360)}, 82%, 62%)`,
    finished: false
  });
  ensurePinballLoop();
}

function dropPinball() {
  const pool = getPinballPool();
  if (pool.length === 0) {
    alert("참가자 이름을 먼저 입력하세요.");
    return;
  }
  const picked = pool[Math.floor(Math.random() * pool.length)];
  spawnSingleBall(picked);
  const st = document.getElementById("pinballStatusText");
  if (st) st.textContent = `"${picked}" 드롭 중...`;
}

function dropAllPinball() {
  const pool = getPinballPool();
  if (pool.length === 0) {
    alert("참가자 이름을 먼저 입력하세요.");
    return;
  }
  pool.forEach((nm, i) => {
    setTimeout(() => spawnSingleBall(nm), i * 160);
  });
  const st = document.getElementById("pinballStatusText");
  if (st) st.textContent = `${pool.length}명 순차 드롭 중...`;
}

function clearPinballSlots() {
  pinballBalls = [];
  pinballWinners = [];
  const banner = document.getElementById("pinballWinnerBanner");
  if (banner) banner.style.display = "none";
  updatePinballSlotListUI();
  drawPinballFrame();
}

function updatePinballSlotListUI() {
  const listEl = document.getElementById("pinballSlotList");
  const countEl = document.getElementById("pinballSlotCount");
  if (countEl) countEl.textContent = `${pinballWinners.length}명`;
  if (!listEl) return;

  if (pinballWinners.length === 0) {
    listEl.innerHTML = `<div class="tl-slot-empty">아직 도착한 핀볼이 없습니다.</div>`;
    return;
  }

  listEl.innerHTML = pinballWinners.map((w, idx) => `
    <div class="pinball-slot-item">
      <span class="pinball-slot-rank">#${idx + 1} (슬롯 ${w.slot})</span>
      <span class="pinball-slot-name">${escapeHtml(w.name)}</span>
    </div>
  `).join("");
}

function ensurePinballLoop() {
  if (pinballAnimId) return;
  const step = () => {
    const pegs = getPinPegs();
    let anyActive = false;

    pinballBalls.forEach(ball => {
      if (ball.finished) return;
      anyActive = true;
      ball.vy += 0.24;
      ball.vx *= 0.992;
      ball.x += ball.vx;
      ball.y += ball.vy;

      if (ball.x < ball.radius + 14) {
        ball.x = ball.radius + 14;
        ball.vx = Math.abs(ball.vx) * 0.72;
      }
      if (ball.x > 640 - ball.radius - 14) {
        ball.x = 640 - ball.radius - 14;
        ball.vx = -Math.abs(ball.vx) * 0.72;
      }

      pegs.forEach(p => {
        const dx = ball.x - p.x;
        const dy = ball.y - p.y;
        const dist = Math.hypot(dx, dy);
        const minDist = ball.radius + p.r;
        if (dist > 0 && dist < minDist) {
          const nx = dx / dist;
          const ny = dy / dist;
          ball.x = p.x + nx * minDist;
          ball.y = p.y + ny * minDist;
          const dot = ball.vx * nx + ball.vy * ny;
          ball.vx = (ball.vx - 2 * dot * nx) * 0.76 + (Math.random() - 0.5) * 1.4;
          ball.vy = (ball.vy - 2 * dot * ny) * 0.76;
        }
      });

      if (ball.y >= 460) {
        ball.y = 468;
        ball.finished = true;
        const slotW = 640 / PINBALL_SLOTS;
        const slotIdx = Math.max(0, Math.min(PINBALL_SLOTS - 1, Math.floor(ball.x / slotW)));
        pinballWinners.unshift({ name: ball.name, slot: slotIdx + 1 });
        updatePinballSlotListUI();

        const banner = document.getElementById("pinballWinnerBanner");
        if (banner) {
          banner.style.display = "block";
          banner.textContent = `최근 도착: ${ball.name} → ${slotIdx + 1}번 슬롯`;
        }
      }
    });

    drawPinballFrame();

    if (anyActive) {
      pinballAnimId = requestAnimationFrame(step);
    } else {
      pinballAnimId = null;
      const st = document.getElementById("pinballStatusText");
      if (st && pinballWinners.length > 0) st.textContent = "드롭 완료";
    }
  };
  pinballAnimId = requestAnimationFrame(step);
}

function drawPinballFrame() {
  const canvas = document.getElementById("pinballCanvas");
  if (!canvas) return;
  const ctx = canvas.getContext("2d");
  if (!ctx) return;

  ctx.clearRect(0, 0, canvas.width, canvas.height);
  ctx.fillStyle = "#0b1120";
  ctx.fillRect(0, 0, canvas.width, canvas.height);

  const slotW = canvas.width / PINBALL_SLOTS;
  for (let i = 0; i < PINBALL_SLOTS; i++) {
    const x = i * slotW;
    ctx.fillStyle = i % 2 === 0 ? "#111c33" : "#15223d";
    ctx.fillRect(x, 452, slotW, 68);
    ctx.strokeStyle = "#334155";
    ctx.strokeRect(x, 452, slotW, 68);

    ctx.fillStyle = "#cbd5e1";
    ctx.font = "bold 13px sans-serif";
    ctx.textAlign = "center";
    ctx.fillText(`${i + 1}`, x + slotW / 2, 486);
  }

  const pegs = getPinPegs();
  pegs.forEach(p => {
    ctx.beginPath();
    ctx.arc(p.x, p.y, p.r, 0, Math.PI * 2);
    ctx.fillStyle = "#94a3b8";
    ctx.fill();
  });

  pinballBalls.forEach(ball => {
    ctx.beginPath();
    ctx.arc(ball.x, ball.y, ball.radius, 0, Math.PI * 2);
    ctx.fillStyle = ball.color;
    ctx.fill();
    ctx.lineWidth = 2;
    ctx.strokeStyle = "#ffffff";
    ctx.stroke();

    ctx.fillStyle = "#ffffff";
    ctx.font = "bold 11px sans-serif";
    ctx.textAlign = "center";
    ctx.fillText(ball.name, ball.x, ball.y - 14);
  });
}

function changeTeamCount(newCountStr) {
  if (!fullEditAllowed) return;
  normalizeModeData(currentMode);
  const count = Math.max(2, Math.min(10, parseInt(newCountStr || 2, 10)));
  appData.modes[currentMode].team_count = count;
  normalizeModeData(currentMode);
  renderTeamMode();
  scheduleSaveMode(currentMode);
}

async function resetCurrentMode() {
  if (!fullEditAllowed) return;
  const meta = modesMeta.find(m => m.key === currentMode) || { label: currentMode };
  if (!confirm(`${getChannelLabel(currentChannel)}의 [${meta.label}] 데이터를 초기화하시겠습니까?`)) return;
  try {
    const res = await fetch(`/api/modes/${encodeURIComponent(currentMode)}/reset?channel=${encodeURIComponent(currentChannel)}`, {
      method: "POST",
      headers: authHeaders()
    });
    const out = await res.json();
    if (!res.ok) {
      alert(out.detail || "초기화 실패");
      return;
    }
    if (out.version !== undefined) lastServerVersion = out.version;
    if (out.data && out.data.modes) appData.modes = out.data.modes;
    normalizeModeData(currentMode);
    renderTeamMode();
  } catch (err) {
    alert("초기화 중 오류가 발생했습니다.");
  }
}

async function resetScoreboard() {
  if (!fullEditAllowed) return;
  ensureScoreboardStructure();
  const activeMode = appData.scoreboard.active_team_mode || "solo";
  const modeLabel = (teamModesMeta.find(m => m.key === activeMode) || { label: activeMode }).label;
  if (!confirm(`${getChannelLabel(currentChannel)}의 [${modeLabel}] 점수판 기록을 초기화하시겠습니까?`)) return;
  try {
    const res = await fetch(`/api/scoreboard/reset?channel=${encodeURIComponent(currentChannel)}`, {
      method: "POST",
      headers: authHeaders()
    });
    const out = await res.json();
    if (!res.ok) {
      alert(out.detail || "점수판 초기화 실패");
      return;
    }
    if (out.version !== undefined) lastServerVersion = out.version;
    if (out.data && out.data.scoreboard) appData.scoreboard = out.data.scoreboard;
    renderScoreboard();
  } catch (err) {
    alert("점수판 초기화 중 오류가 발생했습니다.");
  }
}

function scheduleSaveMode(modeKey) {
  if (!fullEditAllowed) return;
  normalizeModeData(modeKey);
  if (saveTimer) clearTimeout(saveTimer);
  saveTimer = setTimeout(() => {
    saveModeNow(modeKey);
  }, 150);
}

async function saveModeNow(modeKey) {
  if (!fullEditAllowed) return;
  const modeObj = appData.modes[modeKey];
  try {
    const res = await fetch(`/api/modes/${encodeURIComponent(modeKey)}?channel=${encodeURIComponent(currentChannel)}`, {
      method: "PUT",
      headers: authHeaders({ "Content-Type": "application/json" }),
      body: JSON.stringify({
        team_count: modeObj.team_count,
        teams: modeObj.teams
      })
    });
    const out = await res.json();
    if (res.ok && out.version !== undefined) {
      lastServerVersion = out.version;
    }
  } catch (err) {
    console.error("모드 저장 오류:", err);
  }
}

function scheduleSaveTierBoard() {
  if (!fullEditAllowed) return;
  ensureTierBoardStructure();
  if (saveTimer) clearTimeout(saveTimer);
  saveTimer = setTimeout(() => {
    saveTierBoardNow();
  }, 150);
}

async function saveTierBoardNow() {
  if (!fullEditAllowed) return;
  try {
    const res = await fetch(`/api/tier-board?channel=${encodeURIComponent(currentChannel)}`, {
      method: "PUT",
      headers: authHeaders({ "Content-Type": "application/json" }),
      body: JSON.stringify({ tier_board: appData.tier_board })
    });
    const out = await res.json();
    if (res.ok && out.version !== undefined) {
      lastServerVersion = out.version;
    }
  } catch (err) {
    console.error("티어표 저장 오류:", err);
  }
}

function scheduleSaveTeamLottery() {
  ensureTeamLotteryStructure();
  if (saveTimer) clearTimeout(saveTimer);
  saveTimer = setTimeout(() => {
    saveTeamLotteryNow();
  }, 150);
}

async function saveTeamLotteryNow() {
  ensureTeamLotteryStructure();
  try {
    const res = await fetch(`/api/team-lottery?channel=${encodeURIComponent(currentChannel)}`, {
      method: "PUT",
      headers: authHeaders({ "Content-Type": "application/json" }),
      body: JSON.stringify({
        inputs: appData.team_lottery.inputs,
        drawn: appData.team_lottery.drawn,
        slots: appData.team_lottery.slots,
        next_team_idx: appData.team_lottery.next_team_idx
      })
    });
    const out = await res.json();
    if (res.ok && out.version !== undefined) {
      lastServerVersion = out.version;
    }
  } catch (err) {
    console.error("추첨 저장 오류:", err);
  }
}

function scheduleSaveScoreboard() {
  ensureScoreboardStructure();
  if (saveTimer) clearTimeout(saveTimer);
  saveTimer = setTimeout(() => {
    saveScoreboardNow();
  }, 150);
}

async function saveScoreboardNow() {
  ensureScoreboardStructure();
  try {
    const res = await fetch(`/api/scoreboard?channel=${encodeURIComponent(currentChannel)}`, {
      method: "PUT",
      headers: authHeaders({ "Content-Type": "application/json" }),
      body: JSON.stringify(appData.scoreboard)
    });
    const out = await res.json();
    if (res.ok && out.version !== undefined) {
      lastServerVersion = out.version;
    }
  } catch (err) {
    console.error("점수판 저장 오류:", err);
  }
}

function applyIncomingPayload(payload) {
  if (!payload || typeof payload !== "object") return;
  if (Array.isArray(payload.channels_meta)) {
    channelsMeta = payload.channels_meta;
  }
  if (payload.channel && !isInLobby) {
    currentChannel = payload.channel;
  }
  if (payload.logged_in !== undefined) {
    fullEditAllowed = Boolean(payload.logged_in);
  } else if (payload.full_edit !== undefined) {
    fullEditAllowed = Boolean(payload.full_edit);
  }
  if (payload.scoreboard_edit !== undefined) {
    scoreboardEditAllowed = Boolean(payload.scoreboard_edit);
  }
  if (Array.isArray(payload.modes_meta)) modesMeta = payload.modes_meta;
  if (Array.isArray(payload.team_modes_meta)) teamModesMeta = payload.team_modes_meta;
  if (payload.max_rounds) maxRounds = payload.max_rounds;
  if (Array.isArray(payload.tier_groups)) tierGroups = payload.tier_groups;
  if (Array.isArray(payload.tiers)) tiersList = payload.tiers;

  if (payload.data && typeof payload.data === "object") {
    if (payload.data.modes) appData.modes = payload.data.modes;
    if (payload.data.tier_board) {
      appData.tier_board = payload.data.tier_board;
    } else if (payload.tier_board) {
      appData.tier_board = payload.tier_board;
    }
    if (payload.data.scoreboard) appData.scoreboard = payload.data.scoreboard;
    if (payload.data.team_lottery) appData.team_lottery = payload.data.team_lottery;
  } else if (payload.tier_board) {
    appData.tier_board = payload.tier_board;
  }

  ensureTierBoardStructure();
  ensureScoreboardStructure();
  ensureTeamLotteryStructure();
  updateShellVisibility();
  updateAuthUI();

  if (!isInLobby) {
    renderTabs();
    if (currentMode === "tiers") {
      renderTierBoard();
    } else if (currentMode === "scoreboard") {
      if (!isEditingScoreInput) {
        renderScoreboard();
      }
    } else if (currentMode === "pinball") {
      if (currentLotterySubTab === "lottery") {
        renderLotterySubTab();
      }
    } else {
      renderTeamMode();
    }
  }
}

async function fetchState(force = false) {
  try {
    const lobbyParam = isInLobby ? 1 : 0;
    const url = `/api/state?channel=${encodeURIComponent(currentChannel)}&client_id=${encodeURIComponent(CLIENT_ID)}&in_lobby=${lobbyParam}`;
    const res = await fetch(url, {
      headers: authHeaders()
    });
    if (!res.ok) return;
    const payload = await res.json();
    if (force || payload.version !== lastServerVersion) {
      lastServerVersion = payload.version ?? lastServerVersion;
      applyIncomingPayload(payload);
    }
  } catch (err) {
    console.error("상태 조회 오류:", err);
  }
}

function connectStream() {
  if (eventSource) {
    eventSource.close();
    eventSource = null;
  }
  const badge = document.getElementById("liveBadge");
  const lobbyParam = isInLobby ? 1 : 0;
  const url = `/api/stream?channel=${encodeURIComponent(currentChannel)}&client_id=${encodeURIComponent(CLIENT_ID)}&in_lobby=${lobbyParam}&edit_token=${encodeURIComponent(editToken)}`;
  eventSource = new EventSource(url);

  eventSource.onopen = () => {
    badge.innerHTML = `<span class="live-dot"></span>실시간 동기화 연결됨`;
  };

  eventSource.onmessage = (event) => {
    try {
      const payload = JSON.parse(event.data);
      if (payload.version !== undefined) {
        lastServerVersion = payload.version;
      }
      applyIncomingPayload(payload);
    } catch (err) {
      console.error("SSE 파싱 오류:", err);
    }
  };

  eventSource.onerror = () => {
    badge.innerHTML = `<span class="live-dot"></span>실시간 재연결 중...`;
  };
}

document.addEventListener("compositionstart", () => { isComposing = true; });
document.addEventListener("compositionend", () => { isComposing = false; });

window.addEventListener("beforeunload", () => {
  try {
    const body = JSON.stringify({
      client_id: CLIENT_ID,
      channel_id: currentChannel,
      active: false
    });
    navigator.sendBeacon("/api/presence", new Blob([body], { type: "application/json" }));
  } catch (e) {}
});

(async function init() {
  initDarkModeFromStorage();
  await fetchState(true);
  connectStream();
})();
</script>
</body>
</html>
"""
