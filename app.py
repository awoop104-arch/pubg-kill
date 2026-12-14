import asyncio
import hashlib
import hmac
import json
import os
import sys
import threading
import time
import psycopg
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
DATABASE_URL = (os.environ.get("DATABASE_URL") or "").strip()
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
    ("mefun_ck2", "메펀CK방 2", "메펀 CK 전용 #2"),
    ("mefun_ck3", "메펀CK방 3", "메펀 CK 전용 #3"),
    ("mefun_ck4", "메펀CK방 4", "메펀 CK 전용 #4"),
]
VALID_CHANNELS = {cid for cid, _, _ in CHANNELS}
MEFUN_CK_CHANNELS = {"mefun_ck", "mefun_ck2", "mefun_ck3", "mefun_ck4"}


def is_mefun_ck_channel(ch_id: str) -> bool:
    return ch_id in MEFUN_CK_CHANNELS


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
    "현석": "2티어 상",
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
    "밍정": "2티어 하",
    "현뚱": "2티어 하",
    "알랄": "2티어 하",
    "류연": "2티어 하",
    "욤갓": "2티어 하",
    "밍훈": "2티어 하",
    "시멈": "2티어 하",
    "아지": "2티어 하",
    "경한": "2티어 하",
    "은찌": "2티어 하",
    "적묘": "2티어 하",
    "대희": "2티어 하",
    "가을": "3티어 최상",
    "경이": "3티어 최상",
    "천호": "3티어 최상",
    "응갑": "3티어 최상",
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
    "로로": "씨앗",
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


def normalize_team_obj(raw_team, idx: int):
    t = raw_team if isinstance(raw_team, dict) else {}
    members = t.get("members", [])
    if not isinstance(members, list):
        members = []
    completed = bool(t.get("completed", False))
    comp_snap = t.get("completed_summary")
    if not isinstance(comp_snap, dict):
        comp_snap = None
    return {
        "name": str(t.get("name") or "").strip() or f"TEAM {idx + 1}",
        "summary": str(t.get("summary") or ""),
        "completed": completed,
        "completed_summary": comp_snap,
        "members": members,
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
        "team_bulpan_by_mode": {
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
                        val = int(float(tv))
                        clean_map[key_str] = max(1, min(999999, val))
                    except Exception:
                        pass
                base["team_targets_by_mode"][mode_key] = clean_map

    raw_bulpan = raw_sb.get("team_bulpan_by_mode", {})
    if isinstance(raw_bulpan, dict):
        for mode_key in valid_team_modes:
            mode_b = raw_bulpan.get(mode_key, {})
            if isinstance(mode_b, dict):
                clean_b = {}
                for tk, tv in mode_b.items():
                    key_str = str(tk or "").strip()
                    if not key_str:
                        continue
                    try:
                        val = int(float(tv))
                        clean_b[key_str] = max(0, min(9999, val))
                    except Exception:
                        pass
                base["team_bulpan_by_mode"][mode_key] = clean_b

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
        raw_teams = m.get("teams", [])
        if not isinstance(raw_teams, list):
            raw_teams = []
        teams = [normalize_team_obj(item, i) for i, item in enumerate(raw_teams)]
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


def _ensure_pg_table(conn):
    with conn.cursor() as cur:
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS app_state (
                id INTEGER PRIMARY KEY,
                payload JSONB NOT NULL,
                updated_at TIMESTAMPTZ DEFAULT NOW()
            )
            """
        )
        cur.execute(
            """
            INSERT INTO app_state (id, payload)
            VALUES (1, '{}'::jsonb)
            ON CONFLICT (id) DO NOTHING
            """
        )


def _normalize_loaded_dict(raw):
    base = default_db()
    if not isinstance(raw, dict) or not raw:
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


def load_db():
    if DATABASE_URL:
        try:
            with psycopg.connect(DATABASE_URL) as conn:
                _ensure_pg_table(conn)
                with conn.cursor() as cur:
                    cur.execute("SELECT payload FROM app_state WHERE id = 1")
                    row = cur.fetchone()
                conn.commit()
                if row and isinstance(row[0], dict):
                    return _normalize_loaded_dict(row[0])
        except Exception:
            pass
        return default_db()

    base = default_db()
    if not os.path.exists(DATA_FILE):
        return base

    try:
        with open(DATA_FILE, "r", encoding="utf-8") as f:
            raw = json.load(f)
    except Exception:
        return base

    return _normalize_loaded_dict(raw)


def save_db(data):
    if DATABASE_URL:
        try:
            with psycopg.connect(DATABASE_URL) as conn:
                _ensure_pg_table(conn)
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO app_state (id, payload, updated_at)
                        VALUES (1, %s::jsonb, NOW())
                        ON CONFLICT (id) DO UPDATE
                        SET payload = EXCLUDED.payload, updated_at = NOW()
                        """,
                        (json.dumps(data, ensure_ascii=False),),
                    )
                conn.commit()
        finally:
            bump_state_version()
        return

    parent_dir = os.path.dirname(os.path.abspath(DATA_FILE))
    if parent_dir:
        os.makedirs(parent_dir, exist_ok=True)
    tmp_file = f"{DATA_FILE}.tmp"
    with open(tmp_file, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    os.replace(tmp_file, DATA_FILE)
    bump_state_version()


def ensure_round_entry(mode_rounds: dict, t_idx: int, r_num: int) -> dict:
    t_key = f"t{max(0, int(t_idx))}"
    r_key = f"r{max(1, min(MAX_ROUNDS, int(r_num)))}"
    t_map = mode_rounds.setdefault(t_key, {})
    if not isinstance(t_map, dict):
        t_map = {}
        mode_rounds[t_key] = t_map
    entry = t_map.get(r_key)
    if not isinstance(entry, dict):
        entry = {
            "map_name": "",
            "kills": [],
            "deaths": [],
            "big_map": False,
            "small_map": False,
        }
        t_map[r_key] = entry
    entry["map_name"] = str(entry.get("map_name") or "")
    if not isinstance(entry.get("kills"), list):
        entry["kills"] = []
    if not isinstance(entry.get("deaths"), list):
        entry["deaths"] = []
    entry["big_map"] = bool(entry.get("big_map", False))
    entry["small_map"] = bool(entry.get("small_map", False))
    return entry


def set_list_index(lst: list, idx: int, val, pad_val):
    safe_idx = max(0, min(32, int(idx)))
    while len(lst) <= safe_idx:
        lst.append(pad_val)
    lst[safe_idx] = val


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
    team_bulpan_by_mode: dict = {}
    rounds_by_mode: dict = {}


class PatchItemPayload(BaseModel):
    op: str
    data: dict = {}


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


@app.post("/api/patch")
def patch_item(payload: PatchItemPayload, request: Request, channel: str = "kill1"):
    ch_id = channel if channel in VALID_CHANNELS else "kill1"
    op = (payload.op or "").strip()
    d = payload.data if isinstance(payload.data, dict) else {}
    valid_team_modes = {k for k, _, _ in TEAM_MODES}

    full_edit_ops = {
        "mode_team_count",
        "mode_team_name",
        "mode_team_summary",
        "mode_team_complete",
        "mode_member_field",
        "tier_add_player",
        "tier_remove_player",
    }
    if op in full_edit_ops:
        require_full_edit(request)

    with FILE_LOCK:
        db_obj = load_db()
        ch_data = db_obj["channels"][ch_id]
        sb = normalize_scoreboard_data(ch_data.get("scoreboard"))
        tl = normalize_team_lottery_data(ch_data.get("team_lottery"))

        if op == "sb_map_name":
            mode = str(d.get("mode") or sb.get("active_team_mode") or "solo")
            if mode not in valid_team_modes:
                raise HTTPException(status_code=400, detail="지원하지 않는 모드입니다.")
            t_idx = int(d.get("t_idx", 0))
            r_num = int(d.get("r_num", 1))
            val = str(d.get("value") or "").strip()
            entry = ensure_round_entry(sb["rounds_by_mode"][mode], t_idx, r_num)
            entry["map_name"] = val
            ch_data["scoreboard"] = sb

        elif op == "sb_kill":
            mode = str(d.get("mode") or sb.get("active_team_mode") or "solo")
            if mode not in valid_team_modes:
                raise HTTPException(status_code=400, detail="지원하지 않는 모드입니다.")
            t_idx = int(d.get("t_idx", 0))
            r_num = int(d.get("r_num", 1))
            s_idx = int(d.get("s_idx", 0))
            val = d.get("value", "")
            entry = ensure_round_entry(sb["rounds_by_mode"][mode], t_idx, r_num)
            set_list_index(entry["kills"], s_idx, val, "")
            ch_data["scoreboard"] = sb

        elif op == "sb_death":
            mode = str(d.get("mode") or sb.get("active_team_mode") or "solo")
            if mode not in valid_team_modes:
                raise HTTPException(status_code=400, detail="지원하지 않는 모드입니다.")
            t_idx = int(d.get("t_idx", 0))
            r_num = int(d.get("r_num", 1))
            s_idx = int(d.get("s_idx", 0))
            checked = bool(d.get("checked", False))
            entry = ensure_round_entry(sb["rounds_by_mode"][mode], t_idx, r_num)
            set_list_index(entry["deaths"], s_idx, checked, False)
            ch_data["scoreboard"] = sb

        elif op == "sb_map":
            mode = str(d.get("mode") or sb.get("active_team_mode") or "solo")
            if mode not in valid_team_modes:
                raise HTTPException(status_code=400, detail="지원하지 않는 모드입니다.")
            t_idx = int(d.get("t_idx", 0))
            r_num = int(d.get("r_num", 1))
            field = str(d.get("field") or "")
            checked = bool(d.get("checked", False))
            entry = ensure_round_entry(sb["rounds_by_mode"][mode], t_idx, r_num)
            if field == "big_map":
                entry["big_map"] = checked
            elif field == "small_map":
                entry["small_map"] = checked
            else:
                raise HTTPException(status_code=400, detail="지원하지 않는 맵 항목입니다.")
            ch_data["scoreboard"] = sb

        elif op == "sb_team_target":
            mode = str(d.get("mode") or sb.get("active_team_mode") or "solo")
            if mode not in valid_team_modes:
                raise HTTPException(status_code=400, detail="지원하지 않는 모드입니다.")
            t_idx = max(0, int(d.get("t_idx", 0)))
            try:
                val = int(float(d.get("value", sb["target_score"])))
                sb["team_targets_by_mode"][mode][f"t{t_idx}"] = max(1, min(999999, val))
            except Exception:
                pass
            ch_data["scoreboard"] = sb

        elif op == "sb_team_bulpan":
            mode = str(d.get("mode") or sb.get("active_team_mode") or "solo")
            if mode not in valid_team_modes:
                raise HTTPException(status_code=400, detail="지원하지 않는 모드입니다.")
            t_idx = max(0, int(d.get("t_idx", 0)))
            try:
                val = int(float(d.get("value", 0)))
                sb["team_bulpan_by_mode"][mode][f"t{t_idx}"] = max(0, min(9999, val))
            except Exception:
                pass
            ch_data["scoreboard"] = sb

        elif op == "sb_reset_team":
            mode = str(d.get("mode") or sb.get("active_team_mode") or "solo")
            if mode not in valid_team_modes:
                raise HTTPException(status_code=400, detail="지원하지 않는 모드입니다.")
            t_idx = max(0, int(d.get("t_idx", 0)))
            sb["rounds_by_mode"][mode][f"t{t_idx}"] = {}
            # 메펀CK방 계열 팀별 초기화 시 불판 및 목표점수는 초기화하지 않고 보존
            if not is_mefun_ck_channel(ch_id):
                sb["team_bulpan_by_mode"][mode][f"t{t_idx}"] = 0
            ch_data["scoreboard"] = sb

        elif op == "sb_meta":
            if "active_team_mode" in d and str(d["active_team_mode"]) in valid_team_modes:
                sb["active_team_mode"] = str(d["active_team_mode"])
            if "show_team_pct" in d:
                sb["show_team_pct"] = bool(d["show_team_pct"])
            if "show_personal_pct" in d:
                sb["show_personal_pct"] = bool(d["show_personal_pct"])
            if "big_map_points" in d:
                try:
                    sb["big_map_points"] = max(0, min(999, int(d["big_map_points"])))
                except Exception:
                    pass
            if "small_map_points" in d:
                try:
                    sb["small_map_points"] = max(0, min(999, int(d["small_map_points"])))
                except Exception:
                    pass
            if "target_score" in d:
                try:
                    sb["target_score"] = max(1, min(999999, int(d["target_score"])))
                except Exception:
                    pass
            ch_data["scoreboard"] = sb

        elif op == "mode_team_count":
            mode = str(d.get("mode") or "")
            if mode not in valid_team_modes:
                raise HTTPException(status_code=400, detail="지원하지 않는 모드입니다.")
            m_obj = ch_data["modes"].setdefault(mode, default_mode_data())
            m_obj["team_count"] = max(2, min(10, int(d.get("team_count", 2))))

        elif op == "mode_team_name":
            mode = str(d.get("mode") or "")
            if mode not in valid_team_modes:
                raise HTTPException(status_code=400, detail="지원하지 않는 모드입니다.")
            t_idx = max(0, min(9, int(d.get("t_idx", 0))))
            m_obj = ch_data["modes"].setdefault(mode, default_mode_data())
            teams = m_obj.setdefault("teams", [])
            while len(teams) <= t_idx:
                teams.append(normalize_team_obj(None, len(teams)))
            teams[t_idx] = normalize_team_obj(teams[t_idx], t_idx)
            teams[t_idx]["name"] = str(d.get("name") or "").strip() or f"TEAM {t_idx + 1}"

        elif op == "mode_team_summary":
            mode = str(d.get("mode") or "")
            if mode not in valid_team_modes:
                raise HTTPException(status_code=400, detail="지원하지 않는 모드입니다.")
            t_idx = max(0, min(9, int(d.get("t_idx", 0))))
            m_obj = ch_data["modes"].setdefault(mode, default_mode_data())
            teams = m_obj.setdefault("teams", [])
            while len(teams) <= t_idx:
                teams.append(normalize_team_obj(None, len(teams)))
            teams[t_idx] = normalize_team_obj(teams[t_idx], t_idx)
            teams[t_idx]["summary"] = str(d.get("summary") or "")

        elif op == "mode_team_complete":
            mode = str(d.get("mode") or "")
            if mode not in valid_team_modes:
                raise HTTPException(status_code=400, detail="지원하지 않는 모드입니다.")
            t_idx = max(0, min(9, int(d.get("t_idx", 0))))
            m_obj = ch_data["modes"].setdefault(mode, default_mode_data())
            teams = m_obj.setdefault("teams", [])
            while len(teams) <= t_idx:
                teams.append(normalize_team_obj(None, len(teams)))
            teams[t_idx] = normalize_team_obj(teams[t_idx], t_idx)
            completed = bool(d.get("completed", True))
            comp_snap = d.get("completed_summary")
            teams[t_idx]["completed"] = completed
            teams[t_idx]["completed_summary"] = comp_snap if isinstance(comp_snap, dict) else None
            if "target_score" in d and d.get("target_score") is not None:
                try:
                    t_score = max(1, min(999999, int(float(d.get("target_score")))))
                    sb["team_targets_by_mode"][mode][f"t{t_idx}"] = t_score
                    ch_data["scoreboard"] = sb
                except Exception:
                    pass

        elif op == "mode_member_field":
            mode = str(d.get("mode") or "")
            if mode not in valid_team_modes:
                raise HTTPException(status_code=400, detail="지원하지 않는 모드입니다.")
            t_idx = max(0, min(9, int(d.get("t_idx", 0))))
            s_idx = max(0, min(15, int(d.get("s_idx", 0))))
            field = str(d.get("field") or "")
            if field not in {"name", "tier", "penalty", "handicap", "personal_target"}:
                raise HTTPException(status_code=400, detail="지원하지 않는 멤버 필드입니다.")
            m_obj = ch_data["modes"].setdefault(mode, default_mode_data())
            teams = m_obj.setdefault("teams", [])
            while len(teams) <= t_idx:
                teams.append(normalize_team_obj(None, len(teams)))
            teams[t_idx] = normalize_team_obj(teams[t_idx], t_idx)
            members = teams[t_idx].setdefault("members", [])
            while len(members) <= s_idx:
                members.append({
                    "slot": len(members) + 1,
                    "name": "",
                    "tier": "",
                    "penalty": 0,
                    "handicap": 0,
                    "personal_target": 0,
                })
            if not isinstance(members[s_idx], dict):
                members[s_idx] = {
                    "slot": s_idx + 1,
                    "name": "",
                    "tier": "",
                    "penalty": 0,
                    "handicap": 0,
                    "personal_target": 0,
                }
            members[s_idx]["slot"] = s_idx + 1
            if field == "name":
                members[s_idx]["name"] = str(d.get("value") or "").strip()
            elif field == "tier":
                members[s_idx]["tier"] = str(d.get("value") or "")
            else:
                try:
                    num = float(d.get("value", 0))
                    if num != num:
                        num = 0.0
                except Exception:
                    num = 0.0
                if field == "personal_target":
                    num = max(0.0, num)
                members[s_idx][field] = num

        elif op == "tier_add_player":
            tier = str(d.get("tier") or "")
            player_name = str(d.get("name") or "").strip()
            if tier not in TIERS or not player_name:
                raise HTTPException(status_code=400, detail="올바르지 않은 티어 또는 이름입니다.")
            board = normalize_tier_board(db_obj.get("tier_board"), is_initialized=True)
            for t_name in TIERS:
                board[t_name] = [n for n in board[t_name] if n != player_name]
            board[tier].append(player_name)
            db_obj["tier_board_initialized"] = True
            db_obj["tier_board"] = board

        elif op == "tier_remove_player":
            tier = str(d.get("tier") or "")
            player_name = str(d.get("name") or "").strip()
            if tier not in TIERS:
                raise HTTPException(status_code=400, detail="올바르지 않은 티어입니다.")
            board = normalize_tier_board(db_obj.get("tier_board"), is_initialized=True)
            board[tier] = [n for n in board[tier] if n != player_name]
            db_obj["tier_board_initialized"] = True
            db_obj["tier_board"] = board

        elif op == "lottery_input":
            tier_key = str(d.get("tier") or "")
            if tier_key not in LOTTERY_TIERS:
                raise HTTPException(status_code=400, detail="올바르지 않은 추첨 티어입니다.")
            tl["inputs"][tier_key] = str(d.get("value") or "")
            valid_names = {
                s.strip()
                for s in tl["inputs"][tier_key].replace(",", "\n").splitlines()
                if s.strip()
            }
            tl["drawn"][tier_key] = [n for n in tl["drawn"][tier_key] if n in valid_names]
            ch_data["team_lottery"] = tl

        elif op == "lottery_draw_item":
            tier_key = str(d.get("tier") or "")
            if tier_key not in LOTTERY_TIERS:
                raise HTTPException(status_code=400, detail="올바르지 않은 추첨 티어입니다.")
            t_idx = max(0, min(LOTTERY_TEAM_COUNT - 1, int(d.get("t_idx", 0))))
            picked_name = str(d.get("picked_name") or "").strip()
            next_idx = max(0, min(LOTTERY_TEAM_COUNT, int(d.get("next_team_idx", t_idx + 1))))
            if picked_name and picked_name not in tl["drawn"][tier_key]:
                tl["drawn"][tier_key].append(picked_name)
            if picked_name:
                tl["slots"][tier_key][t_idx] = {"name": picked_name, "tier": tier_key}
            tl["next_team_idx"][tier_key] = next_idx
            ch_data["team_lottery"] = tl

        elif op == "lottery_reset_tier":
            tier_key = str(d.get("tier") or "")
            if tier_key not in LOTTERY_TIERS:
                raise HTTPException(status_code=400, detail="올바르지 않은 추첨 티어입니다.")
            tl["drawn"][tier_key] = []
            tl["slots"][tier_key] = [{"name": "", "tier": ""} for _ in range(LOTTERY_TEAM_COUNT)]
            tl["next_team_idx"][tier_key] = 0
            ch_data["team_lottery"] = tl

        elif op == "lottery_reset_all":
            fresh_tl = default_team_lottery_data()
            fresh_tl["inputs"] = tl["inputs"]
            ch_data["team_lottery"] = fresh_tl

        else:
            raise HTTPException(status_code=400, detail="지원하지 않는 패치 작업입니다.")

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


@app.put("/api/modes/{mode_key}")
def update_mode(mode_key: str, payload: ModeStatePayload, request: Request, channel: str = "kill1"):
    require_full_edit(request)
    ch_id = channel if channel in VALID_CHANNELS else "kill1"
    valid_keys = {k for k, _, _ in TEAM_MODES}
    if mode_key not in valid_keys:
        raise HTTPException(status_code=400, detail="지원하지 않는 모드입니다.")

    count = max(2, min(10, int(payload.team_count)))
    norm_teams = [normalize_team_obj(item, i) for i, item in enumerate(payload.teams or [])]
    with FILE_LOCK:
        db_obj = load_db()
        ch_data = db_obj["channels"][ch_id]
        ch_data["modes"][mode_key] = {
            "team_count": count,
            "teams": norm_teams,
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
        current_sb = normalize_scoreboard_data(ch_data.get("scoreboard"))
        incoming_sb = normalize_scoreboard_data({
            "active_team_mode": payload.active_team_mode,
            "view_style": payload.view_style,
            "show_team_pct": payload.show_team_pct,
            "show_personal_pct": payload.show_personal_pct,
            "target_score": payload.target_score,
            "big_map_points": payload.big_map_points,
            "small_map_points": payload.small_map_points,
            "team_targets_by_mode": payload.team_targets_by_mode,
            "team_bulpan_by_mode": payload.team_bulpan_by_mode,
            "rounds_by_mode": payload.rounds_by_mode,
        })
        for mode_key, _, _ in TEAM_MODES:
            merged_mode_rounds = dict(current_sb["rounds_by_mode"].get(mode_key) or {})
            inc_mode_rounds = incoming_sb["rounds_by_mode"].get(mode_key) or {}
            for t_key, r_map in inc_mode_rounds.items():
                if not isinstance(r_map, dict):
                    continue
                existing_t = dict(merged_mode_rounds.get(t_key) or {})
                for r_key, entry in r_map.items():
                    if isinstance(entry, dict):
                        existing_t[r_key] = entry
                merged_mode_rounds[t_key] = existing_t
            incoming_sb["rounds_by_mode"][mode_key] = merged_mode_rounds

        ch_data["scoreboard"] = incoming_sb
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
        sb["team_bulpan_by_mode"][active] = {}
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
    body.mode-scoreboard .wrap {
      max-width: none;
      width: 100%;
      margin: 0;
      padding: 6px 6px 24px 4px;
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
    .bulpan-input {
      width: 50px !important;
      padding: 3px 5px !important;
      font-size: 11.5px !important;
      font-weight: 700;
      text-align: center;
    }
    .pts-input {
      width: 56px !important;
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
    .card.is-completed-team {
      border-color: #0f766e;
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
    button.complete-btn {
      background: #0f766e;
      color: #fff;
      border-color: #0f766e;
      font-weight: 700;
    }
    button.complete-btn.is-done {
      background: #1d4ed8;
      border-color: #1d4ed8;
    }
    button.danger {
      background: var(--bg-card);
      border-color: var(--danger-border);
      color: var(--danger-text);
    }
    .mini-reset-btn {
      padding: 3px 8px;
      font-size: 11px;
      border-radius: 6px;
    }
    .done-pill {
      display: inline-flex;
      align-items: center;
      padding: 2px 8px;
      border-radius: 999px;
      font-size: 11px;
      font-weight: 800;
      background: var(--accent-teal-bg);
      color: var(--accent-teal);
      border: 1px solid var(--accent-teal-border);
    }
    .completed-stat-bar {
      display: flex;
      flex-wrap: wrap;
      gap: 8px;
      margin-top: 8px;
      padding-top: 8px;
      border-top: 1px dashed var(--border-main);
    }
    .completed-stat-chip {
      background: var(--bg-subtle);
      border: 1px solid var(--border-strong);
      border-radius: 8px;
      padding: 5px 10px;
      font-size: 12.5px;
      font-weight: 800;
      color: var(--text-strong);
    }
    .completed-stat-chip span {
      color: var(--accent-teal);
      margin-left: 4px;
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

    .sb-summary-grid {
      display: flex;
      flex-wrap: wrap;
      justify-content: flex-start;
      gap: 6px;
      margin-bottom: 8px;
      width: 100%;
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
      min-width: 175px;
      flex: 0 0 auto;
    }
    .sb-mini-name {
      font-size: 12px;
      font-weight: 800;
      color: var(--text-strong);
      overflow: hidden;
      text-overflow: ellipsis;
      white-space: nowrap;
      max-width: 84px;
    }
    .sb-mini-right {
      display: flex;
      align-items: center;
      justify-content: flex-end;
      gap: 4px;
      flex-shrink: 0;
      font-variant-numeric: tabular-nums;
    }
    .sb-mini-score {
      font-size: 11.5px;
      font-weight: 800;
      color: var(--accent-teal);
      white-space: nowrap;
      font-variant-numeric: tabular-nums;
    }
    .sb-section-shell {
      display: flex;
      flex-direction: column;
      align-items: flex-start;
      width: 100%;
    }
    .sb-team-row {
      display: flex;
      flex-direction: row;
      align-items: flex-start;
      justify-content: flex-start;
      gap: 10px;
      margin-bottom: 10px;
      width: 100%;
    }
    .sb-team-card {
      background: var(--bg-card);
      border: 1px solid var(--border-main);
      border-radius: 9px;
      margin-bottom: 0;
      overflow: hidden;
      box-shadow: var(--shadow-card);
      flex: 0 0 auto;
      width: max-content;
      max-width: calc(100% - 310px);
    }
    .sb-team-board-side {
      flex: 0 0 296px;
      width: 296px;
      min-width: 296px;
      max-width: 296px;
      position: sticky;
      top: 6px;
      overflow-x: auto;
    }
    .sb-team-board-side .mefun-ck-shell {
      width: 292px;
      max-width: 292px;
      margin: 0;
    }
    @media (max-width: 960px) {
      .sb-team-row {
        flex-wrap: wrap;
      }
      .sb-team-card {
        width: 100%;
        max-width: 100%;
      }
      .sb-team-board-side {
        position: static;
        flex: 1 1 100%;
        width: 100%;
        max-width: 100%;
      }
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
      flex-wrap: nowrap;
      flex-shrink: 0;
    }
    .sb-team-title {
      font-size: 12.5px;
      font-weight: 800;
      color: var(--text-strong);
    }
    .sb-team-totals {
      display: flex;
      flex-wrap: nowrap;
      align-items: center;
      gap: 7px;
      font-size: 11px;
      font-weight: 700;
      color: var(--accent-teal);
      font-variant-numeric: tabular-nums;
      white-space: nowrap;
    }
    .sb-pct-pill {
      display: inline-block;
      min-width: 88px;
      text-align: left;
      font-variant-numeric: tabular-nums;
      white-space: nowrap;
    }
    .sb-mini-pct-pill {
      display: inline-block;
      min-width: 60px;
      text-align: right;
      font-variant-numeric: tabular-nums;
      white-space: nowrap;
    }
    .sb-table-wrap {
      overflow-x: auto;
      max-height: 390px;
    }
    table.sb-table {
      width: 100%;
      border-collapse: collapse;
      font-size: 11px;
    }
    table.sb-table th, table.sb-table td {
      border: 1px solid var(--border-main);
      padding: 2.5px 3px;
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
      font-size: 10.5px;
      line-height: 1.25;
      padding: 3px 3px;
    }
    table.sb-table th.round-col, table.sb-table td.round-col {
      position: sticky;
      left: 0;
      background: var(--bg-subtle);
      font-weight: 800;
      color: var(--text-soft);
      z-index: 1;
      width: 30px;
      min-width: 30px;
    }
    table.sb-table thead th.round-col {
      background: var(--bg-thead-sticky);
      color: #fff;
      z-index: 3;
    }
    table.sb-table th.map-col, table.sb-table td.map-col {
      position: sticky;
      left: 30px;
      background: var(--bg-subtle);
      z-index: 1;
      width: 46px;
      min-width: 46px;
      padding-left: 2px;
      padding-right: 2px;
    }
    table.sb-table thead th.map-col {
      background: var(--bg-thead-sticky);
      color: #fff;
      z-index: 3;
    }
    .map-name-input {
      width: 40px !important;
      min-width: 40px !important;
      padding: 2px 2px !important;
      font-size: 10px !important;
      font-weight: 700;
      border-radius: 4px !important;
      text-align: center;
    }
    .kill-input {
      width: 38px !important;
      min-width: 38px !important;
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
      font-size: 10px;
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
      min-width: 38px;
    }
    .death-chk {
      width: 12px;
      height: 12px;
      cursor: pointer;
      margin: 0;
    }
    .pen-tag {
      font-size: 10px;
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
      min-width: 40px;
      padding: 2.5px 5px !important;
      font-size: 11px;
    }

    .board-fixed-light {
      background: #ffffff !important;
      color: #111111 !important;
      border: 2px solid #111111 !important;
      box-shadow: 0 2px 6px rgba(0, 0, 0, 0.14);
    }

    .mefun-ck-shell {
      width: 100%;
      max-width: 292px;
      margin: 0 auto;
      border-radius: 0;
      overflow: hidden;
    }
    .mefun-ck-grid {
      display: grid;
      grid-template-columns: 122px 1fr;
      align-items: stretch;
    }
    .mefun-ck-left {
      display: flex;
      flex-direction: column;
      border-right: 2px solid #111111;
      min-width: 0;
      background: #ffffff;
    }
    .mefun-ck-goal-top {
      padding: 5px 4px;
      text-align: center;
      border-bottom: 2px solid #111111;
      background: var(--team-accent-bg, #f8d7dc);
    }
    .mefun-ck-small-lbl {
      font-size: 11px;
      font-weight: 800;
      color: #222222;
      line-height: 1.15;
      letter-spacing: -0.3px;
    }
    .mefun-ck-big-val {
      font-size: 15px;
      font-weight: 900;
      color: #111111;
      line-height: 1.2;
      margin-top: 2px;
      letter-spacing: -0.3px;
      font-variant-numeric: tabular-nums;
      white-space: nowrap;
    }
    .mefun-ck-left-body {
      flex: 1;
      display: flex;
      flex-direction: column;
      justify-content: space-between;
      padding: 5px 4px;
      gap: 5px;
      background: #ffffff;
    }
    .mefun-ck-members {
      display: flex;
      flex-direction: column;
      gap: 3.5px;
    }
    .mefun-ck-member-row {
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 3px;
      font-size: 11.5px;
      font-weight: 800;
      line-height: 1.25;
      letter-spacing: -0.4px;
      color: #111111;
      white-space: nowrap;
      overflow: hidden;
    }
    .mefun-ck-member-name {
      overflow: hidden;
      text-overflow: ellipsis;
      color: #111111;
    }
    .mefun-ck-member-score {
      color: #111111;
      flex-shrink: 0;
    }
    .mefun-ck-bonus-foot {
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 4px;
      padding: 4px 4px;
      margin: 0 -4px -5px -4px;
      border-top: 2px solid #111111;
      background: var(--team-accent-bg, #f8d7dc);
      color: #111111;
      font-size: 11px;
      font-weight: 900;
      line-height: 1.2;
      letter-spacing: -0.3px;
      white-space: nowrap;
    }
    .mefun-ck-right {
      display: flex;
      flex-direction: column;
      min-width: 0;
      background: #ffffff;
    }
    .mefun-ck-right-top {
      display: grid;
      grid-template-columns: 1fr 1fr;
      border-bottom: 2px solid #111111;
      background: var(--team-accent-bg, #f8d7dc);
    }
    .mefun-ck-stat-cell {
      padding: 5px 3px;
      text-align: center;
      min-width: 0;
    }
    .mefun-ck-stat-cell + .mefun-ck-stat-cell {
      border-left: 1.5px dashed #111111;
    }
    .mefun-ck-rivals {
      flex: 1;
      display: flex;
      flex-direction: column;
      padding: 4px 4px;
      gap: 3px;
      background: #ffffff;
    }
    .mefun-ck-rival-row {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 3px;
      padding: 3px 4px;
      border-radius: 4px;
      background: #f8fafc;
      color: #111111;
      font-size: 11px;
      font-weight: 800;
      line-height: 1.22;
      letter-spacing: -0.4px;
    }
    .mefun-ck-rival-row.is-my-team {
      background: var(--team-accent-bg, #f8d7dc);
      border: 1px solid #111111;
      color: #111111;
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
      font-size: 11.5px;
      flex-shrink: 0;
    }
    .mefun-ck-rival-name {
      overflow: hidden;
      text-overflow: ellipsis;
      color: #111111;
    }
    .mefun-ck-rival-score {
      color: #334155;
      font-size: 10.5px;
      flex-shrink: 0;
    }
    .mefun-ck-rival-pct {
      color: #111111;
      font-size: 11px;
      font-weight: 900;
      flex-shrink: 0;
      min-width: 46px;
      text-align: right;
      font-variant-numeric: tabular-nums;
    }

    .vs-compare-shell {
      display: inline-flex;
      flex-direction: row;
      align-items: stretch;
      max-width: 100%;
    }
    .vs-team-col {
      min-width: 152px;
      width: 164px;
      display: flex;
      flex-direction: column;
      justify-content: space-between;
      background: #ffffff;
      color: #111111;
    }
    .vs-team-col + .vs-team-col {
      border-left: 1.5px dashed #111111;
    }
    .vs-col-header {
      padding: 7px 6px;
      text-align: center;
      font-size: 12.5px;
      font-weight: 900;
      background: var(--team-accent-bg, #f8d7dc);
      color: #111111;
      border-bottom: 2px solid #111111;
      line-height: 1.25;
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
      box-shadow: none;
    }
    .vs-col-goal-sub {
      font-size: 11px;
      font-weight: 800;
      color: #0f766e;
      margin-top: 2px;
    }
    .vs-members-box {
      flex: 1;
      padding: 7px 6px;
      display: flex;
      flex-direction: column;
      gap: 4px;
      justify-content: center;
      background: #ffffff;
    }
    .vs-member-line {
      text-align: center;
      font-size: 12px;
      font-weight: 800;
      line-height: 1.32;
      color: #111111;
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
    }
    .vs-member-sub {
      font-size: 11px;
      font-weight: 700;
      color: #222222;
    }
    .vs-foot-row {
      display: flex;
      align-items: center;
      justify-content: center;
      gap: 8px;
      padding: 6px 6px;
      border-top: 2px solid #111111;
      background: var(--team-accent-bg, #f8d7dc);
      font-size: 12px;
      font-weight: 900;
      color: #111111;
      white-space: nowrap;
    }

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
    .tl-tier-meta {
      font-size: 11.5px;
      font-weight: 700;
      color: var(--text-muted);
    }
    .tl-textarea {
      width: 100%;
      min-height: 92px;
      resize: vertical;
      font-size: 12.5px;
      line-height: 1.4;
      font-family: inherit;
    }
    .tl-action-row {
      display: flex;
      gap: 6px;
      align-items: stretch;
    }
    .tl-draw-btn {
      flex: 1;
      padding: 7px 10px;
      font-size: 13px;
      font-weight: 800;
      background: #0f766e;
      color: #fff;
      border-color: #0f766e;
    }
    .tl-draw-btn:hover:not(:disabled) {
      background: #0d655e;
    }
    .tl-tier-reset-btn {
      padding: 7px 9px;
      font-size: 12px;
      font-weight: 700;
      white-space: nowrap;
      flex-shrink: 0;
    }
    .tl-picked-banner {
      background: var(--bg-subtle);
      border: 1px solid var(--border-main);
      border-radius: 8px;
      padding: 6px 8px;
      font-size: 12px;
      font-weight: 700;
      color: var(--accent-teal);
      min-height: 30px;
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 6px;
    }
    .tl-teams-grid {
      display: grid;
      grid-template-columns: repeat(5, minmax(0, 1fr));
      gap: 10px;
    }
    @media (max-width: 1120px) {
      .tl-teams-grid {
        grid-template-columns: repeat(2, minmax(0, 1fr));
      }
    }
    @media (max-width: 560px) {
      .tl-teams-grid {
        grid-template-columns: 1fr;
      }
    }
    .tl-team-box {
      background: var(--bg-card);
      border: 1px solid var(--border-main);
      border-radius: 10px;
      padding: 10px;
      box-shadow: var(--shadow-card);
    }
    .tl-team-title {
      font-size: 13px;
      font-weight: 800;
      color: var(--text-strong);
      margin-bottom: 6px;
      padding-bottom: 4px;
      border-bottom: 1px solid var(--border-soft);
    }
    .tl-slot-row {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 6px;
      padding: 4px 6px;
      margin-top: 4px;
      border-radius: 6px;
      background: var(--bg-subtle);
      border: 1px solid var(--border-soft);
      font-size: 12px;
    }
    .tl-slot-tier {
      font-size: 11px;
      font-weight: 800;
      color: var(--text-muted);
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
      font-weight: 600;
    }
    .tl-apply-bar {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 8px;
      padding-top: 4px;
    }

    .pb-shell {
      width: 100%;
      max-width: 1240px;
      margin: 0 auto;
      display: flex;
      flex-direction: column;
      gap: 12px;
      color: #f8fafc;
    }
    .pb-stage-wrap {
      width: 100%;
      height: 620px;
      background: #05070d;
      border: 1px solid #1e293b;
      border-radius: 12px;
      display: grid;
      grid-template-columns: 165px 1fr 220px;
      overflow: hidden;
      box-shadow: 0 12px 32px rgba(0, 0, 0, 0.55);
    }
    @media (max-width: 900px) {
      .pb-stage-wrap {
        grid-template-columns: 115px 1fr;
        height: 540px;
      }
      .pb-rank-pane {
        display: none;
      }
    }
    .pb-minimap-pane {
      border-right: 1px solid #1e293b;
      background: #070b14;
      display: flex;
      flex-direction: column;
      align-items: center;
      justify-content: center;
      padding: 8px;
    }
    .pb-main-pane {
      position: relative;
      background: #04060c;
      overflow: hidden;
    }
    .pb-rank-pane {
      border-left: 1px solid #1e293b;
      background: #070b14;
      padding: 12px;
      display: flex;
      flex-direction: column;
      gap: 8px;
      overflow-y: auto;
    }
    .pb-rank-header {
      display: flex;
      justify-content: space-between;
      align-items: center;
      font-size: 13px;
      font-weight: 800;
      color: #cbd5e1;
      padding-bottom: 6px;
      border-bottom: 1px solid #1e293b;
    }
    .pb-rank-item {
      display: flex;
      align-items: center;
      gap: 8px;
      background: #0f172a;
      border: 1px solid #1e293b;
      border-radius: 8px;
      padding: 6px 8px;
      font-size: 13px;
      font-weight: 700;
      color: #f8fafc;
    }
    .pb-rank-item.winner {
      border-color: #facc15;
      background: #1e1b08;
      color: #fef08a;
    }
    .pb-rank-badge {
      font-size: 11px;
      font-weight: 800;
      min-width: 26px;
      color: #94a3b8;
    }
    .pb-rank-item.winner .pb-rank-badge {
      color: #facc15;
    }
    .pb-rank-dot {
      width: 10px;
      height: 10px;
      border-radius: 50%;
      flex-shrink: 0;
    }
    .pb-bottom-panel {
      width: 100%;
      background: #141923;
      border: 1px solid #263042;
      border-radius: 12px;
      padding: 12px 14px;
      display: grid;
      grid-template-columns: 1.35fr 1fr auto;
      gap: 14px;
      align-items: stretch;
    }
    @media (max-width: 900px) {
      .pb-bottom-panel {
        grid-template-columns: 1fr;
      }
    }
    .pb-input-box {
      display: flex;
      flex-direction: column;
      gap: 6px;
    }
    .pb-box-label {
      font-size: 12px;
      font-weight: 700;
      color: #94a3b8;
      display: flex;
      justify-content: space-between;
      align-items: center;
    }
    .pb-textarea {
      width: 100%;
      height: 86px;
      resize: none;
      background: #0b0f17 !important;
      color: #f1f5f9 !important;
      border: 1px solid #334155 !important;
      border-radius: 8px;
      padding: 8px 10px;
      font-size: 13px;
      line-height: 1.45;
      font-family: inherit;
    }
    .pb-options-box {
      display: flex;
      flex-direction: column;
      justify-content: center;
      gap: 10px;
      font-size: 13px;
    }
    .pb-opt-row {
      display: flex;
      align-items: center;
      gap: 10px;
      flex-wrap: wrap;
    }
    .pb-opt-title {
      width: 72px;
      font-weight: 700;
      color: #cbd5e1;
    }
    .pb-options-box select,
    .pb-options-box input[type="number"] {
      background: #0b0f17 !important;
      color: #f8fafc !important;
      border: 1px solid #334155 !important;
      border-radius: 7px;
      padding: 5px 8px;
      font-size: 13px;
      font-weight: 700;
    }
    .pb-options-box input[type="number"] {
      width: 64px;
      text-align: center;
    }
    .pb-actions-box {
      display: flex;
      flex-direction: column;
      justify-content: flex-end;
      gap: 8px;
      min-width: 170px;
    }
    .pb-btn-row {
      display: flex;
      gap: 8px;
    }
    .pb-btn {
      border: none;
      border-radius: 8px;
      padding: 9px 14px;
      font-size: 13px;
      font-weight: 800;
      cursor: pointer;
      transition: transform 0.08s ease, background 0.15s ease, opacity 0.15s ease;
    }
    .pb-btn:active:not(:disabled) {
      transform: scale(0.97);
    }
    .pb-btn:disabled {
      opacity: 0.45;
      cursor: not-allowed;
    }
    .pb-btn-shuffle {
      background: #273244;
      color: #f8fafc;
      flex: 1;
    }
    .pb-btn-shuffle:hover:not(:disabled) {
      background: #334155;
    }
    .pb-btn-start {
      background: #10b981;
      color: #042f1e;
      flex: 1.3;
    }
    .pb-btn-start:hover:not(:disabled) {
      background: #34d399;
    }
    .pb-btn-reset {
      background: #1e293b;
      color: #cbd5e1;
      width: 100%;
    }
    .pb-btn-reset:hover:not(:disabled) {
      background: #2b3a50;
    }
    .pb-history-panel {
      width: 100%;
      background: #141923;
      border: 1px solid #263042;
      border-radius: 12px;
      padding: 12px 14px;
      display: flex;
      flex-direction: column;
      gap: 10px;
    }
    .pb-history-top {
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 10px;
    }
    .pb-history-title {
      font-size: 14px;
      font-weight: 800;
      color: #e2e8f0;
    }
    .pb-btn-clear-all {
      background: #281b22;
      color: #fda4af;
      border: 1px solid #5c2735;
      padding: 5px 10px;
      font-size: 12px;
    }
    .pb-btn-clear-all:hover:not(:disabled) {
      background: #3b222d;
    }
    .pb-history-list {
      display: flex;
      flex-direction: column;
      gap: 8px;
      max-height: 260px;
      overflow-y: auto;
    }
    .pb-history-card {
      background: #0b0f17;
      border: 1px solid #232d3f;
      border-radius: 9px;
      padding: 9px 12px;
      display: flex;
      flex-direction: column;
      gap: 6px;
    }
    .pb-history-meta {
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 8px;
      font-size: 12px;
      color: #94a3b8;
    }
    .pb-history-winners {
      font-size: 13px;
      font-weight: 800;
      color: #facc15;
    }
    .pb-history-all {
      font-size: 12px;
      color: #cbd5e1;
      line-height: 1.45;
      word-break: break-word;
    }
    .pb-btn-del-item {
      background: transparent;
      color: #94a3b8;
      padding: 2px 6px;
      font-size: 11px;
      border-radius: 5px;
    }
    .pb-btn-del-item:hover {
      background: #1e293b;
      color: #f87171;
    }
    .pb-history-empty {
      font-size: 12px;
      color: #64748b;
      padding: 6px 2px;
    }
    .pb-shell canvas {
      display: block;
    }
  </style>
</head>
<body>
  <div class="wrap">
    <header>
      <div class="title-area">
        <h1>PUBG SKL</h1>
        <span class="channel-pill" id="activeChannelBadge">채널 선택</span>
        <label class="dark-toggle-label" for="darkModeCheckbox">
          <input type="checkbox" id="darkModeCheckbox" />
          <span>다크 모드</span>
        </label>
        <button type="button" id="backLobbyBtn" onclick="openLobbyView()" style="display:none;">채널 선택</button>
        <div class="tabs" id="modeTabs" style="display:none;"></div>
      </div>
      <div class="info-text" id="modeInfo"></div>
    </header>

    <div class="card">
      <div class="auth-row">
        <div class="auth-left" id="authControls"></div>
        <div class="info-text">비로그인 상태: 점수판 수정 가능 / 로그인 상태: 전체 편집 가능</div>
      </div>
    </div>

    <div class="card" id="settingsCard" style="display:none;">
      <div class="settings-row">
        <div class="settings-left" id="modeSettingsLeft"></div>
        <div class="settings-actions">
          <span class="live-badge" id="syncBadge">
            <span class="live-dot"></span>
            <span id="saveStatus">실시간 동기화 중</span>
          </span>
          <button class="danger" id="resetBtn" onclick="resetCurrentView()">초기화</button>
        </div>
      </div>
    </div>

    <div id="mainContent"></div>
  </div>

  <script>
    const CLIENT_STORAGE_KEY = "pubg_kill_match_client_id";
    const TOKEN_STORAGE_KEY = "pubg_kill_match_edit_token";
    const VIEW_STYLE_STORAGE_KEY = "pubg_kill_match_sb_view_style";
    const DARK_MODE_STORAGE_KEY = "pubg_kill_match_dark_mode";
    const CHANNEL_LABELS = {
      kill1: "킬내기 1번방",
      kill2: "킬내기 2번방",
      kill3: "킬내기 3번방",
      mefun_ck: "메펀CK방",
      mefun_ck2: "메펀CK방 2",
      mefun_ck3: "메펀CK방 3",
      mefun_ck4: "메펀CK방 4"
    };
    const MEFUN_CK_CHANNEL_IDS = new Set(["mefun_ck", "mefun_ck2", "mefun_ck3", "mefun_ck4"]);
    function isMefunCkChannel(chId) {
      return MEFUN_CK_CHANNEL_IDS.has(chId);
    }

    const LOTTERY_TIER_KEYS = ["1티어", "2티어", "3티어", "4티어"];
    const LOTTERY_TEAM_SLOTS = 10;

    const TEAM_BOARD_PALETTE = [
      "#f8d7dc",
      "#cfe8ff",
      "#d5f5e3",
      "#fff0b8",
      "#e8dcff",
      "#ffe0c2",
      "#d7f2ec",
      "#ffd9eb",
      "#dce6ff",
      "#f2e8cf"
    ];

    function getTeamAccentColor(tIdx) {
      const idx = Math.max(0, parseInt(tIdx, 10) || 0);
      return TEAM_BOARD_PALETTE[idx % TEAM_BOARD_PALETTE.length];
    }

    function getSavedDarkMode() {
      try {
        return localStorage.getItem(DARK_MODE_STORAGE_KEY) === "1";
      } catch (e) {
        return false;
      }
    }

    function applyDarkMode(enabled) {
      document.body.classList.toggle("dark-mode", Boolean(enabled));
      const chk = document.getElementById("darkModeCheckbox");
      if (chk) chk.checked = Boolean(enabled);
      try {
        localStorage.setItem(DARK_MODE_STORAGE_KEY, enabled ? "1" : "0");
      } catch (e) {}
    }

    function getOrCreateClientId() {
      try {
        const existing = localStorage.getItem(CLIENT_STORAGE_KEY);
        if (existing && existing.trim()) return existing.trim();
        const id = (crypto.randomUUID ? crypto.randomUUID() : Math.random().toString(36).slice(2) + Date.now().toString(36));
        localStorage.setItem(CLIENT_STORAGE_KEY, id);
        return id;
      } catch (e) {
        return "temp_" + Date.now().toString(36);
      }
    }

    function getSavedViewStyle() {
      try {
        const v = (localStorage.getItem(VIEW_STYLE_STORAGE_KEY) || "").trim();
        return (v === "board" || v === "table") ? v : "";
      } catch (e) {
        return "";
      }
    }

    function setSavedViewStyle(v) {
      try {
        if (v === "board" || v === "table") {
          localStorage.setItem(VIEW_STYLE_STORAGE_KEY, v);
        }
      } catch (e) {}
    }

    const clientId = getOrCreateClientId();

    let state = null;
    let currentChannel = "kill1";
    let inLobby = true;
    let currentMode = "solo";
    let teamModeSubTab = "edit";
    let teamDrawSubTab = "pinball";
    let lastPickedByTier = { "1티어": "", "2티어": "", "3티어": "", "4티어": "" };
    let localVersion = 0;
    let saveTimer = null;
    let isSaving = false;
    let pendingSave = false;
    let pendingPatchQueue = [];
    let eventSource = null;
    let fullEdit = false;
    let localViewStyle = getSavedViewStyle();
    let editToken = (() => {
      try { return localStorage.getItem(TOKEN_STORAGE_KEY) || ""; } catch (e) { return ""; }
    })();
    let presenceTimer = null;
    let syncPollTimer = null;

    function defaultClientLotteryData() {
      const makeSlots = () => Array.from({ length: LOTTERY_TEAM_SLOTS }, () => ({ name: "", tier: "" }));
      return {
        inputs: { "1티어": "", "2티어": "", "3티어": "", "4티어": "" },
        drawn: { "1티어": [], "2티어": [], "3티어": [], "4티어": [] },
        slots: {
          "1티어": makeSlots(),
          "2티어": makeSlots(),
          "3티어": makeSlots(),
          "4티어": makeSlots()
        },
        next_team_idx: { "1티어": 0, "2티어": 0, "3티어": 0, "4티어": 0 }
      };
    }

    function getTeamLotteryData() {
      if (!state.data) state.data = {};
      if (!state.data.team_lottery || typeof state.data.team_lottery !== "object") {
        state.data.team_lottery = defaultClientLotteryData();
      }
      const tl = state.data.team_lottery;
      if (!tl.inputs || typeof tl.inputs !== "object") tl.inputs = {};
      if (!tl.drawn || typeof tl.drawn !== "object") tl.drawn = {};
      if (!tl.slots || typeof tl.slots !== "object") tl.slots = {};
      if (!tl.next_team_idx || typeof tl.next_team_idx !== "object") tl.next_team_idx = {};

      LOTTERY_TIER_KEYS.forEach(t => {
        if (typeof tl.inputs[t] !== "string") tl.inputs[t] = String(tl.inputs[t] || "");
        if (!Array.isArray(tl.drawn[t])) tl.drawn[t] = [];
        if (!Array.isArray(tl.slots[t])) {
          tl.slots[t] = Array.from({ length: LOTTERY_TEAM_SLOTS }, () => ({ name: "", tier: "" }));
        } else {
          while (tl.slots[t].length < LOTTERY_TEAM_SLOTS) {
            tl.slots[t].push({ name: "", tier: "" });
          }
          tl.slots[t] = tl.slots[t].slice(0, LOTTERY_TEAM_SLOTS).map(item => ({
            name: String((item && item.name) || "").trim(),
            tier: String((item && item.tier) || t).trim()
          }));
        }
        const nIdx = parseInt(tl.next_team_idx[t], 10);
        tl.next_team_idx[t] = Number.isNaN(nIdx) ? 0 : Math.max(0, Math.min(LOTTERY_TEAM_SLOTS, nIdx));
      });
      return tl;
    }

    function parseLotteryNames(rawText) {
      const parts = String(rawText || "")
        .split(/[\n,]+/)
        .map(s => s.trim())
        .filter(Boolean);
      const unique = [];
      parts.forEach(name => {
        if (!unique.includes(name)) unique.push(name);
      });
      return unique;
    }

    function onLotteryInputChange(tierKey, value) {
      const tl = getTeamLotteryData();
      tl.inputs[tierKey] = value;
      const validSet = new Set(parseLotteryNames(value));
      tl.drawn[tierKey] = (tl.drawn[tierKey] || []).filter(n => validSet.has(n));
      updateLotteryTierCounters(tierKey);
      queueItemPatch("lottery_input", { tier: tierKey, value }, 180);
    }

    function updateLotteryTierCounters(tierKey) {
      const tl = getTeamLotteryData();
      const candidates = parseLotteryNames(tl.inputs[tierKey]);
      const drawnSet = new Set(tl.drawn[tierKey] || []);
      const remaining = candidates.filter(n => !drawnSet.has(n));
      const metaEl = document.getElementById(`tlMeta-${tierKey}`);
      if (metaEl) {
        metaEl.textContent = `남은 ${remaining.length}명 / 전체 ${candidates.length}명`;
      }
      const btnEl = document.getElementById(`tlDrawBtn-${tierKey}`);
      if (btnEl) {
        const nextTeam = tl.next_team_idx[tierKey] || 0;
        btnEl.disabled = remaining.length === 0 || nextTeam >= LOTTERY_TEAM_SLOTS;
      }
    }

    function drawTierMember(tierKey) {
      if (!LOTTERY_TIER_KEYS.includes(tierKey)) return;
      const tl = getTeamLotteryData();
      const candidates = parseLotteryNames(tl.inputs[tierKey]);
      const drawnSet = new Set(tl.drawn[tierKey] || []);
      const pool = candidates.filter(n => !drawnSet.has(n));
      const teamIdx = tl.next_team_idx[tierKey] || 0;

      if (pool.length === 0) {
        alert(`${tierKey} 추첨할 남은 인원이 없습니다.`);
        return;
      }
      if (teamIdx >= LOTTERY_TEAM_SLOTS) {
        alert(`${tierKey}는 1팀~10팀까지 이미 모두 배정되었습니다.`);
        return;
      }

      const pickIdx = Math.floor(Math.random() * pool.length);
      const pickedName = pool[pickIdx];

      tl.drawn[tierKey].push(pickedName);
      tl.slots[tierKey][teamIdx] = { name: pickedName, tier: tierKey };

      let nextIdx = teamIdx + 1;
      while (nextIdx < LOTTERY_TEAM_SLOTS && tl.slots[tierKey][nextIdx] && tl.slots[tierKey][nextIdx].name) {
        nextIdx += 1;
      }
      tl.next_team_idx[tierKey] = nextIdx;
      lastPickedByTier[tierKey] = `${teamIdx + 1}팀 ← ${pickedName}`;

      renderTeamLotteryView(false);
      queueItemPatch("lottery_draw_item", {
        tier: tierKey,
        t_idx: teamIdx,
        picked_name: pickedName,
        next_team_idx: nextIdx
      }, 40);
    }

    function resetSingleTierLottery(tierKey) {
      if (!LOTTERY_TIER_KEYS.includes(tierKey)) return;
      const tl = getTeamLotteryData();
      tl.drawn[tierKey] = [];
      tl.slots[tierKey] = Array.from({ length: LOTTERY_TEAM_SLOTS }, () => ({ name: "", tier: "" }));
      tl.next_team_idx[tierKey] = 0;
      lastPickedByTier[tierKey] = "";

      renderTeamLotteryView(false);
      queueItemPatch("lottery_reset_tier", { tier: tierKey }, 40);
      const statusEl = document.getElementById("saveStatus");
      if (statusEl) statusEl.textContent = `${tierKey} 추첨 초기화 완료`;
    }

    function resetTeamLotteryState() {
      const tl = getTeamLotteryData();
      const fresh = defaultClientLotteryData();
      tl.drawn = fresh.drawn;
      tl.slots = fresh.slots;
      tl.next_team_idx = fresh.next_team_idx;
      lastPickedByTier = { "1티어": "", "2티어": "", "3티어": "", "4티어": "" };
      renderTeamLotteryView(false);
      queueItemPatch("lottery_reset_all", {}, 40);
      const statusEl = document.getElementById("saveStatus");
      if (statusEl) statusEl.textContent = "1~10팀 배정 및 뽑기 초기화 완료";
    }

    function applyLotterySlotsToTeamMode(targetModeKey) {
      if (!fullEdit) {
        alert("팀 편성 반영은 로그인 상태에서 가능합니다.");
        return;
      }
      const tMeta = getTeamModeMeta(targetModeKey);
      const maxMembers = Math.max(1, tMeta.max_members || 4);
      const tl = getTeamLotteryData();

      let highestUsedTeam = 0;
      for (let i = 0; i < LOTTERY_TEAM_SLOTS; i++) {
        const hasAny = LOTTERY_TIER_KEYS.some(t => tl.slots[t][i] && tl.slots[t][i].name);
        if (hasAny) highestUsedTeam = i + 1;
      }
      const teamCount = Math.max(2, Math.min(LOTTERY_TEAM_SLOTS, highestUsedTeam || 2));
      const existingTeams = (getModeData(targetModeKey).teams) || [];
      const newTeams = [];

      for (let i = 0; i < teamCount; i++) {
        const prevTeam = existingTeams[i] || {};
        const prevMembers = prevTeam.members || [];
        const members = [];
        let mCursor = 0;

        for (const tKey of LOTTERY_TIER_KEYS) {
          if (mCursor >= maxMembers) break;
          const slotItem = tl.slots[tKey][i];
          if (slotItem && slotItem.name) {
            const prevM = prevMembers[mCursor] || {};
            members.push({
              slot: mCursor + 1,
              name: slotItem.name,
              tier: lookupAutoTier(slotItem.name) || prevM.tier || "",
              penalty: prevM.penalty || 0,
              handicap: prevM.handicap || 0,
              personal_target: prevM.personal_target || 0
            });
            mCursor += 1;
          }
        }

        while (members.length < maxMembers) {
          const prevM = prevMembers[members.length] || {};
          members.push({
            slot: members.length + 1,
            name: prevM.name || "",
            tier: prevM.tier || "",
            penalty: prevM.penalty || 0,
            handicap: prevM.handicap || 0,
            personal_target: prevM.personal_target || 0
          });
        }

        newTeams.push({
          name: (prevTeam.name || "").trim() || `TEAM ${i + 1}`,
          summary: prevTeam.summary || "",
          completed: Boolean(prevTeam.completed),
          completed_summary: prevTeam.completed_summary || null,
          members
        });
      }

      state.data.modes[targetModeKey] = {
        team_count: teamCount,
        teams: newTeams
      };
      currentMode = targetModeKey;
      teamModeSubTab = "edit";
      renderTabs();
      renderSettingsBar();
      renderMainContent(false);
      scheduleAutoSave(50);
    }

    function renderTeamLotteryView(preserveFocus = false) {
      const focusSnap = preserveFocus ? getFocusSnapshot() : null;
      const tl = getTeamLotteryData();
      const container = document.getElementById("mainContent");
      container.innerHTML = "";

      const shell = document.createElement("div");
      shell.className = "tl-shell";

      const inputsGrid = document.createElement("div");
      inputsGrid.className = "tl-inputs-grid";

      LOTTERY_TIER_KEYS.forEach(tierKey => {
        const candidates = parseLotteryNames(tl.inputs[tierKey]);
        const drawnSet = new Set(tl.drawn[tierKey] || []);
        const remaining = candidates.filter(n => !drawnSet.has(n));
        const nextTeam = tl.next_team_idx[tierKey] || 0;
        const fieldKey = `tl-input-${tierKey}`;
        const rawVal = (focusSnap && focusSnap.fieldKey === fieldKey)
          ? focusSnap.value
          : (tl.inputs[tierKey] || "");

        const card = document.createElement("div");
        card.className = "tl-tier-card";
        card.innerHTML = `
          <div class="tl-tier-head">
            <span class="tl-tier-title">${escapeHtml(tierKey)}</span>
            <span class="tl-tier-meta" id="tlMeta-${escapeHtml(tierKey)}">남은 ${remaining.length}명 / 전체 ${candidates.length}명</span>
          </div>
          <textarea
            class="tl-textarea"
            data-field-key="${escapeHtml(fieldKey)}"
            placeholder="${escapeHtml(tierKey)} 명단 입력 (줄바꿈 또는 쉼표로 구분)"
          >${escapeHtml(rawVal)}</textarea>
          <div class="tl-action-row">
            <button
              type="button"
              class="tl-draw-btn"
              id="tlDrawBtn-${escapeHtml(tierKey)}"
              onclick="drawTierMember('${escapeHtml(tierKey)}')"
              ${(remaining.length === 0 || nextTeam >= LOTTERY_TEAM_SLOTS) ? "disabled" : ""}
            >${escapeHtml(tierKey)} 뽑기 (${nextTeam < LOTTERY_TEAM_SLOTS ? `${nextTeam + 1}팀 차례` : "완료"})</button>
            <button
              type="button"
              class="danger tl-tier-reset-btn"
              id="tlResetBtn-${escapeHtml(tierKey)}"
              onclick="resetSingleTierLottery('${escapeHtml(tierKey)}')"
              title="${escapeHtml(tierKey)} 추첨 및 배정 초기화"
            >초기화</button>
          </div>
          <div class="tl-picked-banner">
            <span>최근 추첨</span>
            <strong>${escapeHtml(lastPickedByTier[tierKey] || "-")}</strong>
          </div>
        `;

        const ta = card.querySelector("textarea");
        if (ta) {
          ta.addEventListener("input", () => onLotteryInputChange(tierKey, ta.value));
        }
        inputsGrid.appendChild(card);
      });

      shell.appendChild(inputsGrid);

      const teamsGrid = document.createElement("div");
      teamsGrid.className = "tl-teams-grid";

      for (let tIdx = 0; tIdx < LOTTERY_TEAM_SLOTS; tIdx++) {
        const teamBox = document.createElement("div");
        teamBox.className = "tl-team-box";

        const slotRowsHtml = LOTTERY_TIER_KEYS.map(tierKey => {
          const item = (tl.slots[tierKey] && tl.slots[tierKey][tIdx]) || { name: "", tier: tierKey };
          const hasName = Boolean(item.name);
          return `
            <div class="tl-slot-row">
              <span class="tl-slot-tier">${escapeHtml(tierKey)}</span>
              <span class="${hasName ? "tl-slot-name" : "tl-slot-empty"}">${hasName ? escapeHtml(item.name) : "대기중"}</span>
            </div>
          `;
        }).join("");

        teamBox.innerHTML = `
          <div class="tl-team-title">${tIdx + 1}팀</div>
          ${slotRowsHtml}
        `;
        teamsGrid.appendChild(teamBox);
      }

      shell.appendChild(teamsGrid);

      const applyBar = document.createElement("div");
      applyBar.className = "card tl-apply-bar";
      applyBar.innerHTML = `
        <span class="info-text">1~10팀 추첨 결과를 팀 편성 탭에 반영할 수 있습니다.</span>
        <div style="display:flex; gap:6px; flex-wrap:wrap;">
          <button type="button" onclick="applyLotterySlotsToTeamMode('solo')" ${fullEdit ? "" : "disabled"}>솔로 반영</button>
          <button type="button" onclick="applyLotterySlotsToTeamMode('duo')" ${fullEdit ? "" : "disabled"}>듀오 반영</button>
          <button type="button" class="primary" onclick="applyLotterySlotsToTeamMode('squad')" ${fullEdit ? "" : "disabled"}>스쿼드 반영</button>
        </div>
      `;
      shell.appendChild(applyBar);

      container.appendChild(shell);

      if (preserveFocus) {
        restoreFocusSnapshot(focusSnap);
      }
    }

    const PB_STORAGE_KEY = "pinball_roulette_saved_records_v1";
    const PB_COURSE_W = 540;
    const PB_COURSE_H = 3500;
    const PB_GRAVITY = 780;
    const PB_BALL_R = 15;
    const PB_SUBSTEPS = 10;
    const PB_PALETTE = [
      "#f87171", "#fde047", "#a3e635", "#4ade80",
      "#22d3ee", "#60a5fa", "#c084fc", "#f472b6",
      "#fb923c", "#2dd4bf", "#a78bfa", "#facc15"
    ];

    let pbNamesRaw = "1,2,3,4,5,6,7,8";
    let pbCourseType = "spiral";
    let pbWinMode = "first";
    let pbMultiCount = 3;
    let pbSegments = [];
    let pbPegs = [];
    let pbBumpers = [];
    let pbSpinners = [];
    let pbMovers = [];
    let pbBalls = [];
    let pbFinishedOrder = [];
    let pbSavedRecords = [];
    let pbCurrentRaceRecorded = false;
    let pbRunning = false;
    let pbSimTime = 0;
    let pbCamY = 0;
    let pbSoundOn = true;
    let pbAudioCtx = null;
    let pbLastSoundTime = 0;
    let pbRafId = null;
    let pbPrevNow = performance.now();

    function stopPinballLoop() {
      if (pbRafId) {
        cancelAnimationFrame(pbRafId);
        pbRafId = null;
      }
    }

    function pbLoadSavedRecords() {
      try {
        const raw = localStorage.getItem(PB_STORAGE_KEY);
        const parsed = raw ? JSON.parse(raw) : [];
        pbSavedRecords = Array.isArray(parsed) ? parsed : [];
      } catch (e) {
        pbSavedRecords = [];
      }
    }

    function pbPersistSavedRecords() {
      try {
        localStorage.setItem(PB_STORAGE_KEY, JSON.stringify(pbSavedRecords));
      } catch (e) {}
    }

    function pbFormatNowLabel() {
      const d = new Date();
      const pad = n => String(n).padStart(2, "0");
      return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
    }

    function pbIsWinnerRank(rank, total) {
      if (pbWinMode === "first") return rank === 1;
      if (pbWinMode === "last") return rank === total;
      const n = Math.max(1, Math.min(total, Number.isNaN(pbMultiCount) ? 1 : pbMultiCount));
      return rank <= n;
    }

    function pbSaveFinishedRaceRecord() {
      if (pbCurrentRaceRecorded || pbFinishedOrder.length === 0) return;
      pbCurrentRaceRecorded = true;

      const courseLabels = {
        spiral: "운명의 트랙",
        pinball: "핀볼 협곡",
        gate: "스윙 게이트"
      };
      const courseName = courseLabels[pbCourseType] || pbCourseType;
      const total = pbFinishedOrder.length;

      const orderedNames = pbFinishedOrder.map(b => b.name);
      const winners = pbFinishedOrder
        .filter((_, idx) => pbIsWinnerRank(idx + 1, total))
        .map(b => b.name);

      let modeLabel = "첫번째";
      if (pbWinMode === "last") modeLabel = "마지막";
      else if (pbWinMode === "multi") {
        const n = Math.max(1, Math.min(total, Number.isNaN(pbMultiCount) ? 1 : pbMultiCount));
        modeLabel = `상위 ${n}명`;
      }

      pbSavedRecords.unshift({
        id: `${Date.now()}_${Math.random().toString(36).slice(2, 7)}`,
        time: pbFormatNowLabel(),
        courseName,
        modeLabel,
        winners,
        orderedNames
      });

      if (pbSavedRecords.length > 50) {
        pbSavedRecords = pbSavedRecords.slice(0, 50);
      }
      pbPersistSavedRecords();
      pbRenderSavedRecords();
    }

    function pbDeleteSavedRecord(id) {
      pbSavedRecords = pbSavedRecords.filter(r => r.id !== id);
      pbPersistSavedRecords();
      pbRenderSavedRecords();
    }

    function pbClearSavedHistory() {
      pbSavedRecords = [];
      pbPersistSavedRecords();
      pbRenderSavedRecords();
    }

    function pbRenderSavedRecords() {
      const wrap = document.getElementById("pbSavedHistoryList");
      if (!wrap) return;
      if (!pbSavedRecords.length) {
        wrap.innerHTML = `<div class="pb-history-empty">저장된 이전 추첨 기록이 없습니다. 경기가 끝나면 자동으로 저장됩니다.</div>`;
        return;
      }

      wrap.innerHTML = pbSavedRecords.map(rec => {
        const winText = rec.winners && rec.winners.length ? rec.winners.join(", ") : "-";
        const fullText = (rec.orderedNames || []).map((name, i) => `#${i + 1} ${name}`).join(" → ");
        return `
          <div class="pb-history-card">
            <div class="pb-history-meta">
              <span>${escapeHtml(rec.time)} · <strong>${escapeHtml(rec.courseName)}</strong> (${escapeHtml(rec.modeLabel)})</span>
              <button type="button" class="pb-btn pb-btn-del-item" onclick="pbDeleteSavedRecord('${escapeHtml(rec.id)}')">삭제</button>
            </div>
            <div class="pb-history-winners">당첨: ${escapeHtml(winText)}</div>
            <div class="pb-history-all">${escapeHtml(fullText)}</div>
          </div>
        `;
      }).join("");
    }

    function pbPlayBounce(freq = 540, gainPeak = 0.04) {
      if (!pbSoundOn) return;
      const nowMs = performance.now();
      if (nowMs - pbLastSoundTime < 28) return;
      pbLastSoundTime = nowMs;
      try {
        if (!pbAudioCtx) {
          const AC = window.AudioContext || window.webkitAudioContext;
          if (!AC) return;
          pbAudioCtx = new AC();
        }
        if (pbAudioCtx.state === "suspended") pbAudioCtx.resume();
        const osc = pbAudioCtx.createOscillator();
        const gain = pbAudioCtx.createGain();
        osc.type = "triangle";
        osc.frequency.setValueAtTime(freq, pbAudioCtx.currentTime);
        gain.gain.setValueAtTime(gainPeak, pbAudioCtx.currentTime);
        gain.gain.exponentialRampToValueAtTime(0.0001, pbAudioCtx.currentTime + 0.045);
        osc.connect(gain);
        gain.connect(pbAudioCtx.destination);
        osc.start();
        osc.stop(pbAudioCtx.currentTime + 0.045);
      } catch (e) {}
    }

    function pbToggleSound() {
      pbSoundOn = !pbSoundOn;
      const btn = document.getElementById("pbSoundToggleBtn");
      if (btn) btn.textContent = pbSoundOn ? "ON" : "OFF";
    }

    function pbSyncMultiCountVisibility() {
      const sel = document.getElementById("pbWinModeSelect");
      if (sel) pbWinMode = sel.value;
      const wrap = document.getElementById("pbMultiCountWrap");
      if (wrap) wrap.style.display = pbWinMode === "multi" ? "inline-flex" : "none";
      pbRenderRankings();
    }

    function pbOnMultiCountInput() {
      const inp = document.getElementById("pbMultiCountInput");
      if (inp) {
        const parsed = parseInt(inp.value, 10);
        pbMultiCount = Number.isNaN(parsed) ? 1 : Math.max(1, Math.min(50, parsed));
      }
      pbRenderRankings();
    }

    function pbParseNames() {
      const list = String(pbNamesRaw || "")
        .split(/[\n,]+/)
        .map(s => s.trim())
        .filter(Boolean);
      return list.length > 0 ? list : ["1", "2", "3", "4"];
    }

    function pbHandleNamesRealtimeChange() {
      const ta = document.getElementById("pbNamesInput");
      if (ta) pbNamesRaw = ta.value;
      const names = pbParseNames();

      if (!pbRunning && pbFinishedOrder.length === 0) {
        const count = names.length;
        const startSpan = Math.min(PB_COURSE_W - 160, Math.max(90, (count - 1) * 44));
        const startX0 = (PB_COURSE_W - startSpan) / 2;

        pbBalls = names.map((name, idx) => {
          const existing = pbBalls[idx];
          const bx = count === 1 ? PB_COURSE_W / 2 : startX0 + (startSpan * idx) / (count - 1);
          return {
            id: idx + 1,
            name,
            color: PB_PALETTE[idx % PB_PALETTE.length],
            x: existing ? existing.x : bx,
            y: existing ? existing.y : 72 + (idx % 3) * 14,
            vx: existing ? existing.vx : 0,
            vy: existing ? existing.vy : 0,
            r: PB_BALL_R,
            finished: false,
            rank: 0
          };
        });
        pbRenderRankings();
        return;
      }

      pbBalls.forEach((b, idx) => {
        if (idx < names.length) {
          b.name = names[idx];
        } else if (!b.finished) {
          b.name = `#${b.id}`;
        }
      });
      pbRenderRankings();
    }

    function pbShuffleNames() {
      if (pbRunning) return;
      const arr = pbParseNames();
      for (let i = arr.length - 1; i > 0; i--) {
        const j = Math.floor(Math.random() * (i + 1));
        [arr[i], arr[j]] = [arr[j], arr[i]];
      }
      pbNamesRaw = arr.join(", ");
      const ta = document.getElementById("pbNamesInput");
      if (ta) ta.value = pbNamesRaw;
      pbPrepareBalls();
    }

    function pbAddSegment(x1, y1, x2, y2, color = "#cbd5e1") {
      pbSegments.push({ x1, y1, x2, y2, color });
    }

    function pbAddMover(baseX, baseY, ampX, ampY, speed, phase, halfLen, angle = 0) {
      pbMovers.push({
        baseX, baseY, ampX, ampY, speed, phase, halfLen,
        halfThick: 6,
        angle,
        x: baseX,
        y: baseY,
        prevX: baseX,
        prevY: baseY
      });
    }

    function pbBuildCourse() {
      const sel = document.getElementById("pbCourseSelect");
      if (sel) pbCourseType = sel.value;

      pbSegments = [];
      pbPegs = [];
      pbBumpers = [];
      pbSpinners = [];
      pbMovers = [];

      const leftWall = 55;
      const rightWall = PB_COURSE_W - 55;

      pbAddSegment(leftWall, 40, leftWall, PB_COURSE_H - 120, "#94a3b8");
      pbAddSegment(rightWall, 40, rightWall, PB_COURSE_H - 120, "#94a3b8");

      if (pbCourseType === "spiral") {
        pbAddSegment(leftWall, 150, 225, 290);
        pbAddSegment(rightWall, 230, 315, 370);

        pbAddSegment(leftWall, 470, 385, 620);
        pbAddSegment(rightWall, 710, 155, 860);
        pbAddSegment(leftWall, 960, 395, 1110);

        pbSpinners.push({ cx: 270, cy: 1250, len: 190, halfThick: 6, angle: 0.3, omega: 2.4 });
        pbSpinners.push({ cx: 270, cy: 1580, len: 210, halfThick: 6, angle: -0.6, omega: -2.8 });

        pbAddMover(270, 1820, 105, 0, 2.3, 0, 72, 0);
        pbAddMover(270, 2060, 115, 0, 2.7, 1.8, 72, 0);

        pbBumpers.push({ x: 165, y: 2320, r: 22, flash: 0 });
        pbBumpers.push({ x: PB_COURSE_W - 165, y: 2320, r: 22, flash: 0 });
        pbBumpers.push({ x: 270, y: 2470, r: 26, flash: 0 });

        for (let r = 0; r < 8; r++) {
          const odd = r % 2 === 1;
          const cols = odd ? 6 : 7;
          const span = rightWall - leftWall - 100;
          const step = span / (cols - 1);
          for (let c = 0; c < cols; c++) {
            pbPegs.push({ x: leftWall + 50 + c * step, y: 2620 + r * 54, r: 6.5, flash: 0 });
          }
        }
      } else if (pbCourseType === "pinball") {
        pbAddSegment(leftWall, 130, 175, 230, "#22d3ee");
        pbAddSegment(rightWall, 130, PB_COURSE_W - 175, 230, "#22d3ee");

        for (let i = 0; i < 6; i++) {
          const bx = 115 + i * 62;
          pbAddSegment(bx - 16, 370, bx + 16, 415, "#22d3ee");
        }
        for (let i = 0; i < 5; i++) {
          const bx = 145 + i * 62;
          pbAddSegment(bx + 16, 520, bx - 16, 565, "#38bdf8");
        }

        pbSpinners.push({ cx: 185, cy: 820, len: 160, halfThick: 6, angle: 0, omega: 3.1 });
        pbSpinners.push({ cx: PB_COURSE_W - 185, cy: 820, len: 160, halfThick: 6, angle: 1.57, omega: -3.1 });
        pbSpinners.push({ cx: 270, cy: 1120, len: 220, halfThick: 7, angle: 0.4, omega: 2.6 });

        const bCoords = [
          [165, 1380], [270, 1340], [375, 1380],
          [210, 1520], [330, 1520], [270, 1660]
        ];
        for (const [bx, by] of bCoords) {
          pbBumpers.push({ x: bx, y: by, r: 23, flash: 0 });
        }

        pbAddMover(270, 1900, 110, 0, 2.9, 0, 68, 0.15);
        pbAddMover(270, 2140, 110, 0, 3.2, 2.2, 68, -0.15);

        for (let r = 0; r < 11; r++) {
          const odd = r % 2 === 1;
          const cols = odd ? 7 : 8;
          const span = rightWall - leftWall - 90;
          const step = span / (cols - 1);
          for (let c = 0; c < cols; c++) {
            pbPegs.push({ x: leftWall + 45 + c * step, y: 2340 + r * 54, r: 6.5, flash: 0 });
          }
        }
      } else {
        pbAddSegment(leftWall, 140, 200, 240, "#f472b6");
        pbAddSegment(rightWall, 140, PB_COURSE_W - 200, 240, "#f472b6");

        pbAddMover(270, 440, 125, 0, 3.0, 0.0, 76, 0);
        pbAddMover(270, 680, 125, 0, 3.3, 1.5, 76, 0);
        pbAddMover(270, 920, 125, 0, 2.8, 3.1, 76, 0);

        pbSpinners.push({ cx: 270, cy: 1240, len: 230, halfThick: 7, angle: 0.2, omega: -3.2 });

        pbAddMover(175, 1560, 45, 55, 2.5, 0.5, 58, 0.35);
        pbAddMover(PB_COURSE_W - 175, 1560, 45, 55, 2.5, 2.5, 58, -0.35);

        pbBumpers.push({ x: 270, y: 1840, r: 28, flash: 0 });
        pbBumpers.push({ x: 155, y: 2020, r: 22, flash: 0 });
        pbBumpers.push({ x: PB_COURSE_W - 155, y: 2020, r: 22, flash: 0 });

        pbSpinners.push({ cx: 195, cy: 2340, len: 155, halfThick: 6, angle: 0.8, omega: 3.4 });
        pbSpinners.push({ cx: PB_COURSE_W - 195, cy: 2340, len: 155, halfThick: 6, angle: -0.8, omega: -3.4 });

        for (let r = 0; r < 9; r++) {
          const odd = r % 2 === 1;
          const cols = odd ? 6 : 7;
          const span = rightWall - leftWall - 100;
          const step = span / (cols - 1);
          for (let c = 0; c < cols; c++) {
            pbPegs.push({ x: leftWall + 50 + c * step, y: 2580 + r * 54, r: 6.5, flash: 0 });
          }
        }
      }

      const goalY = PB_COURSE_H - 150;
      pbAddSegment(leftWall, goalY - 210, 235, goalY - 10, "#facc15");
      pbAddSegment(rightWall, goalY - 210, PB_COURSE_W - 235, goalY - 10, "#facc15");

      pbAddMover(270, goalY - 115, 78, 0, 3.4, 0.4, 46, 0);
      pbSpinners.push({ cx: 270, cy: goalY - 52, len: 118, halfThick: 5.5, angle: 0.5, omega: 3.0 });

      pbUpdateDynamicObstacles(0);
      pbPrepareBalls();
    }

    function pbUpdateDynamicObstacles(dt) {
      pbSimTime += dt;
      for (const sp of pbSpinners) {
        sp.angle += sp.omega * dt;
      }
      for (const mv of pbMovers) {
        mv.prevX = mv.x;
        mv.prevY = mv.y;
        const s = Math.sin(pbSimTime * mv.speed + mv.phase);
        mv.x = mv.baseX + mv.ampX * s;
        mv.y = mv.baseY + mv.ampY * s;
      }
    }

    function pbSyncActionButtons() {
      const startBtn = document.getElementById("pbStartBtn");
      const shuffleBtn = document.getElementById("pbShuffleBtn");
      const courseSel = document.getElementById("pbCourseSelect");
      if (startBtn) startBtn.disabled = pbRunning;
      if (shuffleBtn) shuffleBtn.disabled = pbRunning;
      if (courseSel) courseSel.disabled = pbRunning;
    }

    function pbPrepareBalls() {
      const names = pbParseNames();
      pbBalls = [];
      pbFinishedOrder = [];
      pbCurrentRaceRecorded = false;
      pbSimTime = 0;
      pbCamY = 0;

      const count = names.length;
      const startSpan = Math.min(PB_COURSE_W - 160, Math.max(90, (count - 1) * 44));
      const startX0 = (PB_COURSE_W - startSpan) / 2;

      names.forEach((name, idx) => {
        const bx = count === 1 ? PB_COURSE_W / 2 : startX0 + (startSpan * idx) / (count - 1);
        pbBalls.push({
          id: idx + 1,
          name,
          color: PB_PALETTE[idx % PB_PALETTE.length],
          x: bx + (Math.random() - 0.5) * 6,
          y: 72 + (idx % 3) * 14,
          vx: (Math.random() - 0.5) * 45,
          vy: 0,
          r: PB_BALL_R,
          finished: false,
          rank: 0
        });
      });

      pbRenderRankings();
    }

    function pbStartRace() {
      if (pbRunning) return;
      if (pbBalls.length === 0 || pbBalls.every(b => b.finished)) {
        pbPrepareBalls();
      }
      pbCurrentRaceRecorded = false;
      pbRunning = true;
      pbSyncActionButtons();
      pbPlayBounce(760, 0.06);
    }

    function pbResetRace() {
      pbRunning = false;
      pbSyncActionButtons();
      pbPrepareBalls();
    }

    function pbRenderRankings() {
      const listEl = document.getElementById("pbRankList");
      const progEl = document.getElementById("pbProgressCount");
      const total = pbBalls.length;
      if (progEl) progEl.textContent = `${pbFinishedOrder.length} / ${total}`;
      if (!listEl) return;

      if (pbFinishedOrder.length === 0) {
        listEl.innerHTML = `<div style="color:#64748b; font-size:12px; padding:6px 2px;">결승선 통과 순서가 여기에 표시됩니다.</div>`;
        return;
      }

      listEl.innerHTML = pbFinishedOrder.map((b, idx) => {
        const rank = idx + 1;
        const win = pbIsWinnerRank(rank, total);
        return `
          <div class="pb-rank-item ${win ? "winner" : ""}">
            <span class="pb-rank-badge">#${rank}</span>
            <span class="pb-rank-dot" style="background:${b.color};"></span>
            <span style="overflow:hidden; text-overflow:ellipsis; white-space:nowrap;">${escapeHtml(b.name)}</span>
          </div>
        `;
      }).join("");
    }

    function pbCollideBallWithSegment(ball, seg, restitution = 0.78, impulseVx = 0, impulseVy = 0) {
      const x1 = seg.x1, y1 = seg.y1, x2 = seg.x2, y2 = seg.y2;
      const dx = x2 - x1;
      const dy = y2 - y1;
      const lenSq = dx * dx + dy * dy;
      if (lenSq === 0) return false;

      let t = ((ball.x - x1) * dx + (ball.y - y1) * dy) / lenSq;
      t = Math.max(0, Math.min(1, t));
      const cx = x1 + t * dx;
      const cy = y1 + t * dy;

      const rx = ball.x - cx;
      const ry = ball.y - cy;
      const distSq = rx * rx + ry * ry;
      if (distSq <= 0.0001 || distSq >= ball.r * ball.r) return false;

      const dist = Math.sqrt(distSq);
      const nx = rx / dist;
      const ny = ry / dist;
      const overlap = ball.r - dist;

      ball.x += nx * overlap;
      ball.y += ny * overlap;

      const vn = ball.vx * nx + ball.vy * ny;
      if (vn < 0) {
        ball.vx -= (1 + restitution) * vn * nx;
        ball.vy -= (1 + restitution) * vn * ny;
        ball.vx += impulseVx;
        ball.vy += impulseVy;
        if (Math.abs(ball.vx) < 30 && Math.abs(ny) > 0.72) {
          ball.vx += (ball.x < PB_COURSE_W / 2 ? 1 : -1) * 52;
        }
        return true;
      }
      return false;
    }

    function pbStepSimulation(dt) {
      for (const p of pbPegs) {
        if (p.flash > 0) p.flash = Math.max(0, p.flash - dt * 4.5);
      }
      for (const bmp of pbBumpers) {
        if (bmp.flash > 0) bmp.flash = Math.max(0, bmp.flash - dt * 4);
      }

      if (!pbRunning) return;

      const mainCanvas = document.getElementById("pbMainCanvas");
      const subDt = dt / PB_SUBSTEPS;
      let activeBalls = [];

      for (let s = 0; s < PB_SUBSTEPS; s++) {
        pbUpdateDynamicObstacles(subDt);

        for (const ball of pbBalls) {
          if (ball.finished) continue;

          ball.vy += PB_GRAVITY * subDt;
          ball.x += ball.vx * subDt;
          ball.y += ball.vy * subDt;

          for (const seg of pbSegments) {
            if (pbCollideBallWithSegment(ball, seg, 0.78)) {
              if (s === 0) pbPlayBounce(480 + (ball.id % 7) * 45, 0.025);
            }
          }

          for (const sp of pbSpinners) {
            const half = sp.len * 0.5;
            const cosA = Math.cos(sp.angle);
            const sinA = Math.sin(sp.angle);
            const seg = {
              x1: sp.cx - cosA * half,
              y1: sp.cy - sinA * half,
              x2: sp.cx + cosA * half,
              y2: sp.cy + sinA * half
            };

            const dx = seg.x2 - seg.x1;
            const dy = seg.y2 - seg.y1;
            const lenSq = dx * dx + dy * dy;
            let t = ((ball.x - seg.x1) * dx + (ball.y - seg.y1) * dy) / lenSq;
            t = Math.max(0, Math.min(1, t));
            const px = seg.x1 + t * dx;
            const py = seg.y1 + t * dy;
            const rx = px - sp.cx;
            const ry = py - sp.cy;
            const tangVx = -sp.omega * ry * 0.45;
            const tangVy = sp.omega * rx * 0.45;

            if (pbCollideBallWithSegment(ball, seg, 0.92, tangVx, tangVy)) {
              if (s === 0) pbPlayBounce(390, 0.035);
            }
          }

          for (const mv of pbMovers) {
            const cosA = Math.cos(mv.angle);
            const sinA = Math.sin(mv.angle);
            const seg = {
              x1: mv.x - cosA * mv.halfLen,
              y1: mv.y - sinA * mv.halfLen,
              x2: mv.x + cosA * mv.halfLen,
              y2: mv.y + sinA * mv.halfLen
            };
            const mvVx = (mv.x - mv.prevX) / subDt;
            const mvVy = (mv.y - mv.prevY) / subDt;

            if (pbCollideBallWithSegment(ball, seg, 0.9, mvVx * 0.45, mvVy * 0.45)) {
              if (s === 0) pbPlayBounce(430, 0.035);
            }
          }

          for (const peg of pbPegs) {
            const dx = ball.x - peg.x;
            const dy = ball.y - peg.y;
            const minD = ball.r + peg.r;
            const dSq = dx * dx + dy * dy;
            if (dSq > 0 && dSq < minD * minD) {
              const d = Math.sqrt(dSq);
              const nx = dx / d;
              const ny = dy / d;
              ball.x += nx * (minD - d);
              ball.y += ny * (minD - d);
              const vn = ball.vx * nx + ball.vy * ny;
              if (vn < 0) {
                ball.vx -= 1.76 * vn * nx;
                ball.vy -= 1.76 * vn * ny;
                ball.vx += (Math.random() - 0.5) * 65;
                peg.flash = 1;
                if (s === 0) pbPlayBounce(620 + Math.random() * 160, 0.025);
              }
            }
          }

          for (const bmp of pbBumpers) {
            const dx = ball.x - bmp.x;
            const dy = ball.y - bmp.y;
            const minD = ball.r + bmp.r;
            const dSq = dx * dx + dy * dy;
            if (dSq > 0 && dSq < minD * minD) {
              const d = Math.sqrt(dSq);
              const nx = dx / d;
              const ny = dy / d;
              ball.x += nx * (minD - d);
              ball.y += ny * (minD - d);
              const spd = Math.max(480, Math.hypot(ball.vx, ball.vy) * 1.18);
              ball.vx = nx * spd + (Math.random() - 0.5) * 75;
              ball.vy = ny * spd;
              bmp.flash = 1;
              if (s === 0) pbPlayBounce(340, 0.045);
            }
          }

          if (ball.y >= PB_COURSE_H - 150) {
            ball.finished = true;
            ball.rank = pbFinishedOrder.length + 1;
            pbFinishedOrder.push(ball);
            pbPlayBounce(880, 0.055);
            pbRenderRankings();
            break;
          }
        }
      }

      for (const ball of pbBalls) {
        if (!ball.finished) {
          activeBalls.push(ball);
        }
      }

      const viewH = mainCanvas ? mainCanvas.height : 620;
      const maxCamY = Math.max(0, PB_COURSE_H - viewH);
      if (activeBalls.length > 0) {
        const leadY = Math.max(...activeBalls.map(b => b.y));
        const targetCam = Math.max(0, Math.min(maxCamY, leadY - viewH * 0.42));
        pbCamY += (targetCam - pbCamY) * Math.min(1, dt * 6.5);
      } else if (pbRunning) {
        pbRunning = false;
        pbSyncActionButtons();
        pbSaveFinishedRaceRecord();
      }
    }

    function pbResizeMainCanvas() {
      const mainPane = document.getElementById("pbMainPane");
      const mainCanvas = document.getElementById("pbMainCanvas");
      if (!mainPane || !mainCanvas) return;
      const rect = mainPane.getBoundingClientRect();
      if (rect.width > 100 && rect.height > 100) {
        mainCanvas.width = Math.floor(rect.width);
        mainCanvas.height = Math.floor(rect.height);
      }
    }

    function pbDrawMain() {
      const mainCanvas = document.getElementById("pbMainCanvas");
      if (!mainCanvas) return;
      const mctx = mainCanvas.getContext("2d");
      const w = mainCanvas.width;
      const h = mainCanvas.height;
      mctx.clearRect(0, 0, w, h);

      const offsetX = (w - PB_COURSE_W) / 2;

      mctx.save();
      mctx.translate(offsetX, -pbCamY);

      mctx.lineCap = "round";
      for (const seg of pbSegments) {
        mctx.strokeStyle = seg.color || "#cbd5e1";
        mctx.lineWidth = 4;
        mctx.beginPath();
        mctx.moveTo(seg.x1, seg.y1);
        mctx.lineTo(seg.x2, seg.y2);
        mctx.stroke();
      }

      for (const sp of pbSpinners) {
        const half = sp.len * 0.5;
        const cosA = Math.cos(sp.angle);
        const sinA = Math.sin(sp.angle);
        const x1 = sp.cx - cosA * half;
        const y1 = sp.cy - sinA * half;
        const x2 = sp.cx + cosA * half;
        const y2 = sp.cy + sinA * half;

        mctx.strokeStyle = "#f43f5e";
        mctx.lineWidth = sp.halfThick * 2;
        mctx.beginPath();
        mctx.moveTo(x1, y1);
        mctx.lineTo(x2, y2);
        mctx.stroke();

        mctx.beginPath();
        mctx.arc(sp.cx, sp.cy, 8, 0, Math.PI * 2);
        mctx.fillStyle = "#fda4af";
        mctx.fill();
      }

      for (const mv of pbMovers) {
        const cosA = Math.cos(mv.angle);
        const sinA = Math.sin(mv.angle);
        const x1 = mv.x - cosA * mv.halfLen;
        const y1 = mv.y - sinA * mv.halfLen;
        const x2 = mv.x + cosA * mv.halfLen;
        const y2 = mv.y + sinA * mv.halfLen;

        mctx.strokeStyle = "#fb923c";
        mctx.lineWidth = mv.halfThick * 2;
        mctx.beginPath();
        mctx.moveTo(x1, y1);
        mctx.lineTo(x2, y2);
        mctx.stroke();
      }

      const goalY = PB_COURSE_H - 150;
      mctx.strokeStyle = "#facc15";
      mctx.setLineDash([8, 6]);
      mctx.lineWidth = 2.5;
      mctx.beginPath();
      mctx.moveTo(65, goalY);
      mctx.lineTo(PB_COURSE_W - 65, goalY);
      mctx.stroke();
      mctx.setLineDash([]);

      for (const peg of pbPegs) {
        mctx.beginPath();
        mctx.arc(peg.x, peg.y, peg.r + peg.flash * 2.5, 0, Math.PI * 2);
        mctx.fillStyle = peg.flash > 0.1 ? "#fde047" : "#67e8f9";
        mctx.fill();
      }

      for (const bmp of pbBumpers) {
        mctx.beginPath();
        mctx.arc(bmp.x, bmp.y, bmp.r + bmp.flash * 4, 0, Math.PI * 2);
        mctx.fillStyle = bmp.flash > 0.1 ? "#facc15" : "#2563eb";
        mctx.fill();
        mctx.lineWidth = 2.5;
        mctx.strokeStyle = "#93c5fd";
        mctx.stroke();
      }

      for (const ball of pbBalls) {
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
    }

    function pbDrawMinimap() {
      const miniCanvas = document.getElementById("pbMinimapCanvas");
      const mainCanvas = document.getElementById("pbMainCanvas");
      if (!miniCanvas || !mainCanvas) return;
      const mmctx = miniCanvas.getContext("2d");
      const mw = miniCanvas.width;
      const mh = miniCanvas.height;
      mmctx.clearRect(0, 0, mw, mh);

      const padX = 10;
      const padY = 12;
      const scaleX = (mw - padX * 2) / PB_COURSE_W;
      const scaleY = (mh - padY * 2) / PB_COURSE_H;
      const scale = Math.min(scaleX, scaleY);

      const drawW = PB_COURSE_W * scale;
      const drawH = PB_COURSE_H * scale;
      const ox = (mw - drawW) / 2;
      const oy = (mh - drawH) / 2;

      mmctx.strokeStyle = "#334155";
      mmctx.lineWidth = 1;
      mmctx.strokeRect(ox, oy, drawW, drawH);

      mmctx.strokeStyle = "#94a3b8";
      mmctx.lineWidth = 1.5;
      for (const seg of pbSegments) {
        mmctx.beginPath();
        mmctx.moveTo(ox + seg.x1 * scale, oy + seg.y1 * scale);
        mmctx.lineTo(ox + seg.x2 * scale, oy + seg.y2 * scale);
        mmctx.stroke();
      }

      mmctx.fillStyle = "#67e8f9";
      for (const peg of pbPegs) {
        mmctx.beginPath();
        mmctx.arc(ox + peg.x * scale, oy + peg.y * scale, Math.max(1.2, peg.r * scale * 0.8), 0, Math.PI * 2);
        mmctx.fill();
      }

      mmctx.fillStyle = "#3b82f6";
      for (const bmp of pbBumpers) {
        mmctx.beginPath();
        mmctx.arc(ox + bmp.x * scale, oy + bmp.y * scale, Math.max(2.2, bmp.r * scale * 0.85), 0, Math.PI * 2);
        mmctx.fill();
      }

      mmctx.strokeStyle = "#f43f5e";
      mmctx.lineWidth = 1.6;
      for (const sp of pbSpinners) {
        const half = sp.len * 0.5;
        const cosA = Math.cos(sp.angle);
        const sinA = Math.sin(sp.angle);
        mmctx.beginPath();
        mmctx.moveTo(ox + (sp.cx - cosA * half) * scale, oy + (sp.cy - sinA * half) * scale);
        mmctx.lineTo(ox + (sp.cx + cosA * half) * scale, oy + (sp.cy + sinA * half) * scale);
        mmctx.stroke();
      }

      mmctx.strokeStyle = "#fb923c";
      mmctx.lineWidth = 1.6;
      for (const mv of pbMovers) {
        const cosA = Math.cos(mv.angle);
        const sinA = Math.sin(mv.angle);
        mmctx.beginPath();
        mmctx.moveTo(ox + (mv.x - cosA * mv.halfLen) * scale, oy + (mv.y - sinA * mv.halfLen) * scale);
        mmctx.lineTo(ox + (mv.x + cosA * mv.halfLen) * scale, oy + (mv.y + sinA * mv.halfLen) * scale);
        mmctx.stroke();
      }

      const goalY = PB_COURSE_H - 150;
      mmctx.strokeStyle = "#facc15";
      mmctx.lineWidth = 1.2;
      mmctx.beginPath();
      mmctx.moveTo(ox + 65 * scale, oy + goalY * scale);
      mmctx.lineTo(ox + (PB_COURSE_W - 65) * scale, oy + goalY * scale);
      mmctx.stroke();

      const camBoxY = oy + pbCamY * scale;
      const camBoxH = Math.min(drawH, mainCanvas.height * scale);
      mmctx.strokeStyle = "#38bdf8";
      mmctx.lineWidth = 1.5;
      mmctx.strokeRect(ox, camBoxY, drawW, camBoxH);

      for (const ball of pbBalls) {
        if (ball.finished) continue;
        mmctx.beginPath();
        mmctx.arc(ox + ball.x * scale, oy + ball.y * scale, 3.2, 0, Math.PI * 2);
        mmctx.fillStyle = ball.color;
        mmctx.fill();
      }
    }

    function pbFrame(now) {
      if (inLobby || currentMode !== "pinball" || teamDrawSubTab !== "pinball") {
        pbRafId = null;
        return;
      }
      const dt = Math.min(0.033, (now - pbPrevNow) / 1000);
      pbPrevNow = now;
      pbStepSimulation(dt);
      pbDrawMain();
      pbDrawMinimap();
      pbRafId = requestAnimationFrame(pbFrame);
    }

    function startPinballLoop() {
      stopPinballLoop();
      pbPrevNow = performance.now();
      pbRafId = requestAnimationFrame(pbFrame);
    }

    function renderPinballView() {
      stopPinballLoop();
      pbLoadSavedRecords();
      const container = document.getElementById("mainContent");
      container.innerHTML = `
        <div class="pb-shell">
          <div class="pb-stage-wrap">
            <div class="pb-minimap-pane">
              <canvas id="pbMinimapCanvas" width="145" height="590"></canvas>
            </div>
            <div class="pb-main-pane" id="pbMainPane">
              <canvas id="pbMainCanvas" width="840" height="620"></canvas>
            </div>
            <div class="pb-rank-pane">
              <div class="pb-rank-header">
                <span>순위</span>
                <span id="pbProgressCount">0 / 0</span>
              </div>
              <div id="pbRankList"></div>
            </div>
          </div>

          <div class="pb-bottom-panel">
            <div class="pb-input-box">
              <div class="pb-box-label">
                <span>이름을 입력하세요</span>
                <span style="color:#38bdf8; font-size:11px;">수정 시 실시간 반영</span>
              </div>
              <textarea id="pbNamesInput" class="pb-textarea" oninput="pbHandleNamesRealtimeChange()">${escapeHtml(pbNamesRaw)}</textarea>
            </div>

            <div class="pb-options-box">
              <div class="pb-opt-row">
                <span class="pb-opt-title">코스</span>
                <select id="pbCourseSelect" onchange="pbBuildCourse()">
                  <option value="spiral" ${pbCourseType === "spiral" ? "selected" : ""}>운명의 트랙</option>
                  <option value="pinball" ${pbCourseType === "pinball" ? "selected" : ""}>핀볼 협곡</option>
                  <option value="gate" ${pbCourseType === "gate" ? "selected" : ""}>스윙 게이트</option>
                </select>
              </div>
              <div class="pb-opt-row">
                <span class="pb-opt-title">당첨 순위</span>
                <select id="pbWinModeSelect" onchange="pbSyncMultiCountVisibility()">
                  <option value="first" ${pbWinMode === "first" ? "selected" : ""}>첫번째</option>
                  <option value="last" ${pbWinMode === "last" ? "selected" : ""}>마지막</option>
                </select>
                <span id="pbMultiCountWrap" style="display:${pbWinMode === "multi" ? "inline-flex" : "none"}; align-items:center; gap:5px;">
                  <span>상위</span>
                  <input type="number" id="pbMultiCountInput" min="1" max="50" value="${pbMultiCount}" oninput="pbOnMultiCountInput()" />
                  <span>명</span>
                </span>
              </div>
              <div class="pb-opt-row">
                <span class="pb-opt-title">사운드</span>
                <button type="button" class="pb-btn pb-btn-shuffle" id="pbSoundToggleBtn" style="flex:0 0 auto; padding:5px 10px;" onclick="pbToggleSound()">${pbSoundOn ? "ON" : "OFF"}</button>
              </div>
            </div>

            <div class="pb-actions-box">
              <div class="pb-btn-row">
                <button type="button" class="pb-btn pb-btn-shuffle" id="pbShuffleBtn" onclick="pbShuffleNames()">섞기</button>
                <button type="button" class="pb-btn pb-btn-start" id="pbStartBtn" onclick="pbStartRace()">▶ 시작</button>
              </div>
              <button type="button" class="pb-btn pb-btn-reset" id="pbResetBtn" onclick="pbResetRace()">초기화</button>
            </div>
          </div>

          <div class="pb-history-panel">
            <div class="pb-history-top">
              <span class="pb-history-title">이전 추첨 기록</span>
              <button type="button" class="pb-btn pb-btn-clear-all" onclick="pbClearSavedHistory()">전체 기록 삭제</button>
            </div>
            <div class="pb-history-list" id="pbSavedHistoryList"></div>
          </div>
        </div>
      `;

      pbResizeMainCanvas();
      pbRenderSavedRecords();
      pbBuildCourse();
      pbSyncActionButtons();
      startPinballLoop();
    }

    function renderTeamDrawTabView(preserveFocus = false) {
      if (teamDrawSubTab === "lottery") {
        stopPinballLoop();
        renderTeamLotteryView(preserveFocus);
      } else {
        renderPinballView();
      }
    }

    function switchTeamDrawSubTab(nextSub) {
      if (nextSub !== "pinball" && nextSub !== "lottery") return;
      if (teamDrawSubTab === nextSub) return;
      teamDrawSubTab = nextSub;
      renderSettingsBar();
      renderTeamDrawTabView(false);
    }

    function switchTeamModeSubTab(nextSub) {
      if (nextSub !== "edit" && nextSub !== "completed") return;
      if (teamModeSubTab === nextSub) return;
      teamModeSubTab = nextSub;
      renderSettingsBar();
      renderTeamMode(false);
    }

    function canEditCurrentView() {
      if (fullEdit) return true;
      return currentMode === "scoreboard" || currentMode === "pinball";
    }

    function authHeaders(extra = {}) {
      const headers = {
        "X-Client-Id": clientId,
        ...extra
      };
      if (editToken) {
        headers["X-Edit-Token"] = editToken;
      }
      return headers;
    }

    function queueItemPatch(op, data = {}, delay = 140) {
      if (!canEditCurrentView()) return;
      pendingPatchQueue.push({ op, data });
      const statusEl = document.getElementById("saveStatus");
      if (statusEl) statusEl.textContent = "자동 저장 중...";
      if (saveTimer) clearTimeout(saveTimer);
      saveTimer = setTimeout(() => {
        saveTimer = null;
        flushPatchQueue();
      }, delay);
    }

    async function flushPatchQueue() {
      if (!canEditCurrentView()) {
        pendingPatchQueue = [];
        return;
      }
      if (isSaving) {
        pendingSave = true;
        return;
      }
      if (!pendingPatchQueue.length) return;

      isSaving = true;
      const batch = pendingPatchQueue.splice(0, pendingPatchQueue.length);
      const chParam = `channel=${encodeURIComponent(currentChannel)}`;

      try {
        for (const item of batch) {
          const res = await fetch(`/api/patch?${chParam}`, {
            method: "POST",
            headers: authHeaders({ "Content-Type": "application/json" }),
            body: JSON.stringify(item)
          });
          if (res.status === 403) {
            pendingPatchQueue = [];
            await reloadChannelState(currentChannel, true);
            return;
          }
          if (!res.ok) {
            pendingPatchQueue.unshift(item);
            const statusEl = document.getElementById("saveStatus");
            if (statusEl) statusEl.textContent = "저장 오류 (재시도 대기)";
            return;
          }
          const result = await res.json();
          localVersion = Math.max(localVersion, result.version || 0);
        }
        const statusEl = document.getElementById("saveStatus");
        if (statusEl) statusEl.textContent = "실시간 저장 완료";
      } catch (err) {
        pendingPatchQueue.unshift(...batch);
        const statusEl = document.getElementById("saveStatus");
        if (statusEl) statusEl.textContent = "연결 불안정";
      } finally {
        isSaving = false;
        if (pendingSave || pendingPatchQueue.length > 0) {
          pendingSave = false;
          if (pendingPatchQueue.length > 0) {
            flushPatchQueue();
          }
        }
      }
    }

    function flushPendingOnUnload() {
      if (!state || inLobby) return;
      if (!canEditCurrentView()) return;
      const chParam = `channel=${encodeURIComponent(currentChannel)}`;

      if (pendingPatchQueue.length > 0) {
        const snapshot = pendingPatchQueue.splice(0, pendingPatchQueue.length);
        snapshot.forEach(item => {
          try {
            fetch(`/api/patch?${chParam}`, {
              method: "POST",
              headers: authHeaders({ "Content-Type": "application/json" }),
              body: JSON.stringify(item),
              keepalive: true
            }).catch(() => {});
          } catch (e) {}
        });
      }
    }

    function sendPresenceHeartbeat(active = true) {
      if (!clientId) return;
      const targetActive = Boolean(active && !inLobby);
      fetch("/api/presence", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          client_id: clientId,
          channel_id: currentChannel,
          active: targetActive
        }),
        keepalive: true
      }).then(async (res) => {
        if (!res.ok) return;
        const data = await res.json();
        if (data && data.viewer_counts && state && Array.isArray(state.channels_meta)) {
          state.channels_meta.forEach(ch => {
            if (Object.prototype.hasOwnProperty.call(data.viewer_counts, ch.id)) {
              ch.viewer_count = data.viewer_counts[ch.id];
            }
          });
          if (inLobby) {
            renderLobby();
          }
        }
      }).catch(() => {});
    }

    function startPresenceLoop() {
      if (presenceTimer) clearInterval(presenceTimer);
      presenceTimer = setInterval(() => {
        sendPresenceHeartbeat(!inLobby);
      }, 10000);
    }

    function startSyncBackupLoop() {
      if (syncPollTimer) clearInterval(syncPollTimer);
      syncPollTimer = setInterval(async () => {
        if (!state || saveTimer || isSaving || pendingSave || pendingPatchQueue.length > 0) return;
        try {
          const lobbyParam = inLobby ? 1 : 0;
          const q = `/api/state?channel=${encodeURIComponent(currentChannel)}&client_id=${encodeURIComponent(clientId)}&in_lobby=${lobbyParam}`;
          const res = await fetch(q, { headers: authHeaders() });
          if (!res.ok) return;
          const latest = await res.json();
          if (typeof latest.version === "number" && latest.version > localVersion) {
            applyRemoteState(latest, true);
          }
        } catch (e) {}
      }, 2000);
    }

    function mergeScoreboardRemote(currentSb, incomingSb) {
      const base = currentSb ? JSON.parse(JSON.stringify(currentSb)) : {};
      const inc = incomingSb || {};
      const out = {
        ...base,
        ...inc,
        view_style: localViewStyle || base.view_style || inc.view_style || "table",
        team_targets_by_mode: {
          solo: { ...((base.team_targets_by_mode && base.team_targets_by_mode.solo) || {}), ...((inc.team_targets_by_mode && inc.team_targets_by_mode.solo) || {}) },
          duo: { ...((base.team_targets_by_mode && base.team_targets_by_mode.duo) || {}), ...((inc.team_targets_by_mode && inc.team_targets_by_mode.duo) || {}) },
          squad: { ...((base.team_targets_by_mode && base.team_targets_by_mode.squad) || {}), ...((inc.team_targets_by_mode && inc.team_targets_by_mode.squad) || {}) }
        },
        team_bulpan_by_mode: {
          solo: { ...((base.team_bulpan_by_mode && base.team_bulpan_by_mode.solo) || {}), ...((inc.team_bulpan_by_mode && inc.team_bulpan_by_mode.solo) || {}) },
          duo: { ...((base.team_bulpan_by_mode && base.team_bulpan_by_mode.duo) || {}), ...((inc.team_bulpan_by_mode && inc.team_bulpan_by_mode.duo) || {}) },
          squad: { ...((base.team_bulpan_by_mode && base.team_bulpan_by_mode.squad) || {}), ...((inc.team_bulpan_by_mode && inc.team_bulpan_by_mode.squad) || {}) }
        },
        rounds_by_mode: {
          solo: { ...((base.rounds_by_mode && base.rounds_by_mode.solo) || {}) },
          duo: { ...((base.rounds_by_mode && base.rounds_by_mode.duo) || {}) },
          squad: { ...((base.rounds_by_mode && base.rounds_by_mode.squad) || {}) }
        }
      };

      ["solo", "duo", "squad"].forEach(mKey => {
        const baseModeRounds = (base.rounds_by_mode && base.rounds_by_mode[mKey]) || {};
        const incModeRounds = (inc.rounds_by_mode && inc.rounds_by_mode[mKey]) || {};
        const mergedMode = { ...baseModeRounds };
        Object.keys(incModeRounds).forEach(tKey => {
          const baseT = baseModeRounds[tKey] || {};
          const incT = incModeRounds[tKey] || {};
          mergedMode[tKey] = { ...baseT, ...incT };
        });
        out.rounds_by_mode[mKey] = mergedMode;
      });
      return out;
    }

    function applyRemoteState(msg, preserveFocus = true) {
      if (!msg || typeof msg.version !== "number") return;
      if (msg.version <= localVersion) return;
      if (saveTimer || isSaving || pendingSave || pendingPatchQueue.length > 0) return;

      localVersion = msg.version;
      if (Object.prototype.hasOwnProperty.call(msg, "full_edit")) {
        fullEdit = Boolean(msg.full_edit);
      } else if (Object.prototype.hasOwnProperty.call(msg, "logged_in")) {
        fullEdit = Boolean(msg.logged_in);
      }
      if (Array.isArray(msg.channels_meta) && state) {
        state.channels_meta = msg.channels_meta;
      }

      const sharedBoard = msg.tier_board || (msg.data && msg.data.tier_board) || null;
      if (state) {
        if (!state.data) state.data = {};
        if (msg.data) {
          if (msg.data.modes) state.data.modes = msg.data.modes;
          if (msg.data.team_lottery) state.data.team_lottery = msg.data.team_lottery;
          if (msg.data.scoreboard) {
            state.data.scoreboard = mergeScoreboardRemote(state.data.scoreboard, msg.data.scoreboard);
          }
        }
        if (sharedBoard) {
          state.tier_board = sharedBoard;
          state.data.tier_board = sharedBoard;
        }
      }

      renderAuthBar();
      if (!inLobby) {
        renderSettingsBar();
      }
      if (!(currentMode === "pinball" && teamDrawSubTab === "pinball") || inLobby) {
        renderMainContent(preserveFocus);
      }
      const statusEl = document.getElementById("saveStatus");
      if (statusEl) statusEl.textContent = "실시간 동기화됨";
    }

    function renderAuthBar() {
      const container = document.getElementById("authControls");
      if (fullEdit) {
        container.innerHTML = `
          <span class="lock-badge unlocked">로그인됨 (전체 수정 가능)</span>
          <button type="button" onclick="lockEditor()">로그아웃</button>
        `;
      } else {
        container.innerHTML = `
          <span class="lock-badge locked">비로그인 (점수판 수정 가능)</span>
          <input type="password" id="pinInput" placeholder="비밀번호(PIN)" />
          <button type="button" class="primary" onclick="unlockEditor()">로그인</button>
        `;
        const pinEl = document.getElementById("pinInput");
        if (pinEl) {
          pinEl.addEventListener("keydown", (e) => {
            if (e.key === "Enter") {
              e.preventDefault();
              unlockEditor();
            }
          });
        }
      }
    }

    async function unlockEditor() {
      const pinEl = document.getElementById("pinInput");
      const pin = pinEl ? pinEl.value : "";
      if (!pin.trim()) {
        alert("비밀번호(PIN)를 입력해 주세요.");
        return;
      }
      try {
        const res = await fetch("/api/auth/unlock", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ pin })
        });
        if (!res.ok) {
          alert("비밀번호(PIN)가 올바르지 않습니다.");
          return;
        }
        const data = await res.json();
        editToken = data.edit_token || "";
        try { localStorage.setItem(TOKEN_STORAGE_KEY, editToken); } catch (e) {}
        await reloadChannelState(currentChannel, false);
        connectRealtimeStream();
      } catch (e) {
        alert("로그인 요청 중 오류가 발생했습니다.");
      }
    }

    async function lockEditor() {
      editToken = "";
      try { localStorage.removeItem(TOKEN_STORAGE_KEY); } catch (e) {}
      await reloadChannelState(currentChannel, false);
      connectRealtimeStream();
    }

    async function openLobbyView() {
      stopPinballLoop();
      if (canEditCurrentView() && saveTimer) {
        clearTimeout(saveTimer);
        saveTimer = null;
        await flushPatchQueue();
      }
      inLobby = true;
      syncShellVisibility();
      sendPresenceHeartbeat(false);
      await reloadChannelState(currentChannel, false);
      connectRealtimeStream();
    }

    async function selectChannel(chId) {
      inLobby = false;
      currentChannel = chId;
      syncShellVisibility();
      sendPresenceHeartbeat(true);
      await reloadChannelState(chId, false);
      connectRealtimeStream();
    }

    function syncShellVisibility() {
      const badge = document.getElementById("activeChannelBadge");
      const backBtn = document.getElementById("backLobbyBtn");
      const tabsEl = document.getElementById("modeTabs");
      const settingsCard = document.getElementById("settingsCard");

      if (inLobby) {
        badge.textContent = "채널 선택";
        backBtn.style.display = "none";
        tabsEl.style.display = "none";
        settingsCard.style.display = "none";
        document.getElementById("modeInfo").textContent = "입장할 채널을 선택해 주세요.";
      } else {
        badge.textContent = CHANNEL_LABELS[currentChannel] || currentChannel;
        backBtn.style.display = "inline-block";
        tabsEl.style.display = "flex";
        settingsCard.style.display = "block";
      }
    }

    function renderLobby() {
      const container = document.getElementById("mainContent");
      const chList = (state && Array.isArray(state.channels_meta) && state.channels_meta.length)
        ? state.channels_meta
        : Object.entries(CHANNEL_LABELS).map(([id, label]) => ({
            id,
            label,
            desc: "",
            full_edit: fullEdit,
            viewer_count: 0
          }));

      container.innerHTML = `
        <div class="card">
          <h2 style="margin:0 0 4px 0; font-size:17px; color:var(--text-strong);">채널 선택</h2>
          <div class="info-text">원하는 방을 선택하면 이동합니다. (티어표는 전체 방 통합 사용)</div>
          <div class="lobby-grid">
            ${chList.map(ch => `
              <div class="lobby-card" onclick="selectChannel('${ch.id}')">
                <div class="lobby-card-top">
                  <span class="lobby-card-title">${escapeHtml(ch.label)}</span>
                  <span class="lock-badge ${fullEdit ? "unlocked" : "locked"}">${fullEdit ? "전체 수정" : "점수판·뽑기"}</span>
                </div>
                <div class="lobby-card-desc">${escapeHtml(ch.desc || "")}</div>
                <div class="info-text">입장 인원: ${ch.viewer_count || 0}명</div>
              </div>
            `).join("")}
          </div>
        </div>
      `;
    }

    function getModeMeta(modeKey = currentMode) {
      return state.modes_meta.find(m => m.key === modeKey) || { key: modeKey, label: modeKey, max_members: 4 };
    }

    function getTeamModeMeta(modeKey) {
      return (state.team_modes_meta || []).find(m => m.key === modeKey) || { key: modeKey, label: modeKey, max_members: 4 };
    }

    function getModeData(modeKey = currentMode) {
      if (!state.data.modes[modeKey]) {
        state.data.modes[modeKey] = { team_count: 2, teams: [] };
      }
      return state.data.modes[modeKey];
    }

    function getScoreboardData() {
      if (!state.data.scoreboard || typeof state.data.scoreboard !== "object") {
        state.data.scoreboard = {
          active_team_mode: "solo",
          view_style: localViewStyle || "table",
          show_team_pct: true,
          show_personal_pct: false,
          target_score: 300,
          big_map_points: 8,
          small_map_points: 5,
          team_targets_by_mode: { solo: {}, duo: {}, squad: {} },
          team_bulpan_by_mode: { solo: {}, duo: {}, squad: {} },
          rounds_by_mode: { solo: {}, duo: {}, squad: {} }
        };
      }
      if (typeof state.data.scoreboard.show_team_pct !== "boolean") {
        state.data.scoreboard.show_team_pct = state.data.scoreboard.show_team_pct === undefined
          ? true
          : Boolean(state.data.scoreboard.show_team_pct);
      }
      if (typeof state.data.scoreboard.show_personal_pct !== "boolean") {
        state.data.scoreboard.show_personal_pct = Boolean(state.data.scoreboard.show_personal_pct);
      }
      if (!state.data.scoreboard.team_targets_by_mode || typeof state.data.scoreboard.team_targets_by_mode !== "object") {
        state.data.scoreboard.team_targets_by_mode = { solo: {}, duo: {}, squad: {} };
      }
      if (!state.data.scoreboard.team_bulpan_by_mode || typeof state.data.scoreboard.team_bulpan_by_mode !== "object") {
        state.data.scoreboard.team_bulpan_by_mode = { solo: {}, duo: {}, squad: {} };
      }
      ["solo", "duo", "squad"].forEach(k => {
        if (!state.data.scoreboard.team_targets_by_mode[k] || typeof state.data.scoreboard.team_targets_by_mode[k] !== "object") {
          state.data.scoreboard.team_targets_by_mode[k] = {};
        }
        if (!state.data.scoreboard.team_bulpan_by_mode[k] || typeof state.data.scoreboard.team_bulpan_by_mode[k] !== "object") {
          state.data.scoreboard.team_bulpan_by_mode[k] = {};
        }
      });
      if (!state.data.scoreboard.rounds_by_mode || typeof state.data.scoreboard.rounds_by_mode !== "object") {
        state.data.scoreboard.rounds_by_mode = { solo: {}, duo: {}, squad: {} };
      }
      ["solo", "duo", "squad"].forEach(k => {
        if (!state.data.scoreboard.rounds_by_mode[k] || typeof state.data.scoreboard.rounds_by_mode[k] !== "object") {
          state.data.scoreboard.rounds_by_mode[k] = {};
        }
      });
      if (!["solo", "duo", "squad"].includes(state.data.scoreboard.active_team_mode)) {
        state.data.scoreboard.active_team_mode = "solo";
      }
      if (localViewStyle === "board" || localViewStyle === "table") {
        state.data.scoreboard.view_style = localViewStyle;
      } else if (!["table", "board"].includes(state.data.scoreboard.view_style)) {
        state.data.scoreboard.view_style = "table";
      }
      const parsedTarget = parseInt(state.data.scoreboard.target_score, 10);
      state.data.scoreboard.target_score = Number.isNaN(parsedTarget)
        ? 300
        : Math.max(1, Math.min(999999, parsedTarget));

      const parsedBig = parseInt(state.data.scoreboard.big_map_points, 10);
      state.data.scoreboard.big_map_points = Number.isNaN(parsedBig)
        ? 8
        : Math.max(0, Math.min(999, parsedBig));

      const parsedSmall = parseInt(state.data.scoreboard.small_map_points, 10);
      state.data.scoreboard.small_map_points = Number.isNaN(parsedSmall)
        ? 5
        : Math.max(0, Math.min(999, parsedSmall));

      return state.data.scoreboard;
    }

    function getTeamTargetScore(sb, modeKey, tIdx) {
      const fallback = sb && sb.target_score ? Math.max(1, parseInt(sb.target_score, 10) || 300) : 300;
      if (!sb || !sb.team_targets_by_mode || typeof sb.team_targets_by_mode !== "object") {
        return fallback;
      }
      const modeMap = sb.team_targets_by_mode[modeKey];
      if (!modeMap || typeof modeMap !== "object") {
        return fallback;
      }
      const raw = modeMap[`t${tIdx}`];
      const parsed = parseInt(raw, 10);
      if (Number.isNaN(parsed) || parsed <= 0) {
        return fallback;
      }
      return Math.max(1, Math.min(999999, parsed));
    }

    function setTeamTargetScore(sb, modeKey, tIdx, value) {
      if (!sb.team_targets_by_mode || typeof sb.team_targets_by_mode !== "object") {
        sb.team_targets_by_mode = { solo: {}, duo: {}, squad: {} };
      }
      if (!sb.team_targets_by_mode[modeKey] || typeof sb.team_targets_by_mode[modeKey] !== "object") {
        sb.team_targets_by_mode[modeKey] = {};
      }
      const parsed = parseInt(value, 10);
      const cleanVal = Number.isNaN(parsed)
        ? (sb.target_score || 300)
        : Math.max(1, Math.min(999999, parsed));
      sb.team_targets_by_mode[modeKey][`t${tIdx}`] = cleanVal;
      return cleanVal;
    }

    function getTeamBulpanCount(sb, modeKey, tIdx) {
      if (!sb || !sb.team_bulpan_by_mode || typeof sb.team_bulpan_by_mode !== "object") {
        return 0;
      }
      const modeMap = sb.team_bulpan_by_mode[modeKey];
      if (!modeMap || typeof modeMap !== "object") {
        return 0;
      }
      const raw = modeMap[`t${tIdx}`];
      const parsed = parseInt(raw, 10);
      if (Number.isNaN(parsed) || parsed < 0) {
        return 0;
      }
      return Math.max(0, Math.min(9999, parsed));
    }

    function setTeamBulpanCount(sb, modeKey, tIdx, value) {
      if (!sb.team_bulpan_by_mode || typeof sb.team_bulpan_by_mode !== "object") {
        sb.team_bulpan_by_mode = { solo: {}, duo: {}, squad: {} };
      }
      if (!sb.team_bulpan_by_mode[modeKey] || typeof sb.team_bulpan_by_mode[modeKey] !== "object") {
        sb.team_bulpan_by_mode[modeKey] = {};
      }
      const parsed = parseInt(value, 10);
      const cleanVal = Number.isNaN(parsed) ? 0 : Math.max(0, Math.min(9999, parsed));
      sb.team_bulpan_by_mode[modeKey][`t${tIdx}`] = cleanVal;
      return cleanVal;
    }

    function getTierBoard() {
      if (!state.tier_board && state.data && state.data.tier_board) {
        state.tier_board = state.data.tier_board;
      }
      if (!state.tier_board || typeof state.tier_board !== "object") {
        state.tier_board = {};
      }
      state.tiers.forEach(t => {
        if (!Array.isArray(state.tier_board[t])) {
          state.tier_board[t] = [];
        }
      });
      if (state.data) {
        state.data.tier_board = state.tier_board;
      }
      return state.tier_board;
    }

    function buildDynamicPlayerTierMap() {
      const map = {};
      const board = getTierBoard();
      state.tiers.forEach(tier => {
        const list = board[tier] || [];
        list.forEach(rawName => {
          const clean = (rawName || "").trim();
          if (clean) {
            map[clean] = tier;
            map[clean.replace(/\s+/g, "")] = tier;
          }
        });
      });
      return map;
    }

    const TIER_STAT_RULES = {
      "1티어 최상": { penalty: -7, target: 80 },
      "1티어 상": { penalty: -7, target: 70 },
      "1티어 중": { penalty: -6, target: 70 },
      "1티어 하": { penalty: -5, target: 60 },
      "2티어 최상": { penalty: -4, target: 50 },
      "2티어 상": { penalty: -3, target: 40 },
      "2티어 중": { penalty: -3, target: 35 },
      "2티어 하": { penalty: -3, target: 30 },
      "3티어 최상": { penalty: -2, target: 35 },
      "3티어 상": { penalty: -2, target: 30 },
      "3티어 중": { penalty: -2, target: 25 },
      "3티어 하": { penalty: -2, target: 20 },
      "4티어 최상": { penalty: -1, target: 20 },
      "4티어 상": { penalty: -1, target: 15 },
      "4티어 중": { penalty: -1, target: 10 },
      "4티어 하": { penalty: -1, target: 5 }
    };

    function getTierStatRule(tierName) {
      const clean = String(tierName || "").trim();
      if (!clean) return null;
      if (Object.prototype.hasOwnProperty.call(TIER_STAT_RULES, clean)) {
        return TIER_STAT_RULES[clean];
      }
      const compact = clean.replace(/^0?티어\s*/, "");
      const m = clean.match(/^([1-4])티어\s*(최상|상|중|하)$/);
      if (m) {
        const altKey = `${m[1]}${m[2]}`;
        if (Object.prototype.hasOwnProperty.call(TIER_STAT_RULES, altKey)) {
          return TIER_STAT_RULES[altKey];
        }
      }
      return TIER_STAT_RULES[compact] || null;
    }

    function lookupAutoTier(rawName) {
      const cleaned = (rawName || "").trim();
      if (!cleaned) return "";
      const map = buildDynamicPlayerTierMap();
      if (Object.prototype.hasOwnProperty.call(map, cleaned)) {
        return map[cleaned];
      }
      const noSpace = cleaned.replace(/\s+/g, "");
      if (Object.prototype.hasOwnProperty.call(map, noSpace)) {
        return map[noSpace];
      }
      return "";
    }

    function parseDecimalInput(rawVal) {
      const s = String(rawVal ?? "").trim();
      if (!s) return 0;
      const n = parseFloat(s);
      return Number.isNaN(n) ? 0 : n;
    }

    function parseChickenIntInput(rawVal, fallback = 0) {
      const s = String(rawVal ?? "").trim();
      if (!s) return fallback;
      const n = parseInt(s, 10);
      return Number.isNaN(n) ? fallback : Math.max(0, Math.min(999, n));
    }

    function ensureTeamObject(modeKey, tIdx) {
      const mData = getModeData(modeKey);
      if (!Array.isArray(mData.teams)) mData.teams = [];
      while (mData.teams.length <= tIdx) {
        const idx = mData.teams.length;
        mData.teams.push({
          name: `TEAM ${idx + 1}`,
          summary: "",
          completed: false,
          completed_summary: null,
          members: []
        });
      }
      if (!mData.teams[tIdx] || typeof mData.teams[tIdx] !== "object") {
        mData.teams[tIdx] = {
          name: `TEAM ${tIdx + 1}`,
          summary: "",
          completed: false,
          completed_summary: null,
          members: []
        };
      }
      return mData.teams[tIdx];
    }

    function ensureTeamMemberSlot(modeKey, tIdx, sIdx) {
      const teamObj = ensureTeamObject(modeKey, tIdx);
      if (!Array.isArray(teamObj.members)) teamObj.members = [];
      while (teamObj.members.length <= sIdx) {
        teamObj.members.push({
          slot: teamObj.members.length + 1,
          name: "",
          tier: "",
          penalty: 0,
          handicap: 0,
          personal_target: 0
        });
      }
      return teamObj.members[sIdx];
    }

    function calculateTeamRosterMetrics(modeKey, tIdx, maxMembers) {
      const mData = getModeData(modeKey);
      const savedTeam = (Array.isArray(mData.teams) ? mData.teams[tIdx] : null) || {};
      const savedMembers = Array.isArray(savedTeam.members) ? savedTeam.members : [];
      let activeMembers = 0;
      let totalPenalty = 0;
      let totalHandicap = 0;
      let totalPersonalTarget = 0;
      const memberNames = [];

      for (let s = 0; s < maxMembers; s++) {
        const sm = savedMembers[s] || {};
        const mName = String(sm.name || "").trim();
        const tierVal = mName ? (lookupAutoTier(mName) || sm.tier || "") : (sm.tier || "");
        const pen = parseFloat(sm.penalty) || 0;
        const han = parseFloat(sm.handicap) || 0;
        const pt = Math.max(0, parseFloat(sm.personal_target) || 0);

        if (mName || tierVal) activeMembers += 1;
        if (mName) memberNames.push(mName);
        totalPenalty += pen;
        totalHandicap += han;
        totalPersonalTarget += pt;
      }

      const teamSum = totalHandicap - totalPenalty;
      return {
        teamName: String(savedTeam.name || "").trim() || `TEAM ${tIdx + 1}`,
        activeMembers,
        memberNames,
        teamSum,
        penalty: totalPenalty,
        handicap: totalHandicap,
        targetKillSum: totalPersonalTarget
      };
    }

    function toggleTeamComplete(modeKey, tIdx) {
      if (!fullEdit) return;
      const meta = getModeMeta(modeKey);
      const maxMembers = meta.max_members || 4;
      const teamObj = ensureTeamObject(modeKey, tIdx);
      const nextCompleted = !Boolean(teamObj.completed);
      const metrics = calculateTeamRosterMetrics(modeKey, tIdx, maxMembers);

      if (nextCompleted) {
        const snapshot = {
          teamSum: metrics.teamSum,
          penalty: metrics.penalty,
          handicap: metrics.handicap,
          targetScore: metrics.targetKillSum,
          activeMembers: metrics.activeMembers,
          memberNames: metrics.memberNames
        };
        teamObj.completed = true;
        teamObj.completed_summary = snapshot;

        const sb = getScoreboardData();
        const appliedTarget = metrics.targetKillSum > 0
          ? setTeamTargetScore(sb, modeKey, tIdx, metrics.targetKillSum)
          : getTeamTargetScore(sb, modeKey, tIdx);

        queueItemPatch("mode_team_complete", {
          mode: modeKey,
          t_idx: tIdx,
          completed: true,
          completed_summary: snapshot,
          target_score: appliedTarget
        }, 40);
      } else {
        teamObj.completed = false;
        teamObj.completed_summary = null;
        queueItemPatch("mode_team_complete", {
          mode: modeKey,
          t_idx: tIdx,
          completed: false,
          completed_summary: null
        }, 40);
      }

      renderSettingsBar();
      renderTeamMode(false);
    }

    function scheduleAutoSave(delay = 180) {
      if (!canEditCurrentView()) return;
      if (pendingPatchQueue.length > 0) {
        queueItemPatch(pendingPatchQueue[pendingPatchQueue.length - 1].op, pendingPatchQueue[pendingPatchQueue.length - 1].data, delay);
      }
    }

    function renderTabs() {
      const container = document.getElementById("modeTabs");
      container.innerHTML = "";
      state.modes_meta.forEach(m => {
        const btn = document.createElement("button");
        btn.className = "tab-btn" + (m.key === currentMode ? " active" : "");
        btn.textContent = m.label;
        btn.onclick = () => switchMode(m.key);
        container.appendChild(btn);
      });
    }

    function getFocusSnapshot() {
      const active = document.activeElement;
      if (!active || !active.dataset || !active.dataset.fieldKey) return null;
      return {
        fieldKey: active.dataset.fieldKey,
        value: active.value,
        selectionStart: active.selectionStart,
        selectionEnd: active.selectionEnd
      };
    }

    function restoreFocusSnapshot(snap) {
      if (!snap) return;
      const target = document.querySelector(`[data-field-key="${snap.fieldKey}"]`);
      if (!target || target.disabled) return;
      target.focus();
      if (typeof snap.selectionStart === "number" && typeof target.setSelectionRange === "function") {
        try {
          target.setSelectionRange(snap.selectionStart, snap.selectionEnd);
        } catch (e) {}
      }
    }

    function renderSettingsBar() {
      const leftEl = document.getElementById("modeSettingsLeft");
      const resetBtn = document.getElementById("resetBtn");
      const chLabel = CHANNEL_LABELS[currentChannel] || currentChannel;

      if (currentMode === "pinball") {
        resetBtn.disabled = false;
        const subLabel = teamDrawSubTab === "lottery" ? "뽑기" : "핀볼";
        document.getElementById("modeInfo").textContent =
          `[${chLabel} · 팀추첨 · ${subLabel}]`;
        leftEl.innerHTML = `
          <strong>서브 탭</strong>
          <div class="submode-pills" id="teamDrawSubPills"></div>
          <span class="info-text">${teamDrawSubTab === "lottery" ? "1~4티어 추첨 배정 (1팀~10팀)" : "▶ 시작을 눌러 진행하세요."}</span>
        `;
        resetBtn.textContent = "초기화";

        const subWrap = document.getElementById("teamDrawSubPills");
        [
          { key: "pinball", label: "핀볼" },
          { key: "lottery", label: "뽑기" }
        ].forEach(sub => {
          const sBtn = document.createElement("button");
          sBtn.type = "button";
          sBtn.className = "pill-btn" + (sub.key === teamDrawSubTab ? " active" : "");
          sBtn.textContent = sub.label;
          sBtn.onclick = () => switchTeamDrawSubTab(sub.key);
          subWrap.appendChild(sBtn);
        });
      } else if (currentMode === "tiers") {
        resetBtn.disabled = !fullEdit;
        const board = getTierBoard();
        const totalCount = state.tiers.reduce((acc, t) => acc + (board[t] ? board[t].length : 0), 0);
        document.getElementById("modeInfo").textContent =
          `[통합 티어표] ${fullEdit ? "수정 가능" : "로그인 필요"}`;
        leftEl.innerHTML = `
          <strong>통합 등록 인원</strong>
          <span class="info-text">${totalCount}명</span>
        `;
        resetBtn.textContent = "티어표 복원";
      } else if (currentMode === "scoreboard") {
        resetBtn.disabled = !fullEdit;
        const sb = getScoreboardData();
        const activeMode = sb.active_team_mode;
        const bigPts = sb.big_map_points;
        const smallPts = sb.small_map_points;
        const tMeta = getTeamModeMeta(activeMode);
        const mData = getModeData(activeMode);
        const tCount = Math.max(2, Math.min(10, parseInt(mData.team_count || 2, 10)));
        const sbEditable = canEditCurrentView();

        document.getElementById("modeInfo").textContent =
          `[${chLabel} · 점수판 · ${tMeta.label}]`;
        leftEl.innerHTML = `
          <strong>모드</strong>
          <div class="submode-pills" id="sbModePills"></div>
          <strong>목표달성률·목표점수</strong>
          <div class="pct-opt-group">
            <label class="pct-chk-label" for="sbTeamPctChk">
              <input type="checkbox" id="sbTeamPctChk" ${sb.show_team_pct ? "checked" : ""} ${sbEditable ? "" : "disabled"} />
              <span>팀</span>
            </label>
            <label class="pct-chk-label" for="sbPersonalPctChk">
              <input type="checkbox" id="sbPersonalPctChk" ${sb.show_personal_pct ? "checked" : ""} ${sbEditable ? "" : "disabled"} />
              <span>개인</span>
            </label>
          </div>
          <label class="target-inline" for="bigMapPtsInput">
            <span>배틀로얄점수</span>
            <input
              type="number"
              id="bigMapPtsInput"
              class="pts-input"
              data-field-key="sb-big-pts"
              step="1"
              min="0"
              max="999"
              value="${escapeHtml(bigPts)}"
              ${sbEditable ? "" : "disabled"}
            />
          </label>
          <label class="target-inline" for="smallMapPtsInput">
            <span>사녹점수</span>
            <input
              type="number"
              id="smallMapPtsInput"
              class="pts-input"
              data-field-key="sb-small-pts"
              step="1"
              min="0"
              max="999"
              value="${escapeHtml(smallPts)}"
              ${sbEditable ? "" : "disabled"}
            />
          </label>
          <span class="info-text">${tCount}팀</span>
        `;
        resetBtn.textContent = "점수판 전체 초기화";

        const pillsWrap = document.getElementById("sbModePills");
        (state.team_modes_meta || []).forEach(tm => {
          const pBtn = document.createElement("button");
          pBtn.type = "button";
          pBtn.className = "pill-btn" + (tm.key === activeMode ? " active" : "");
          pBtn.textContent = tm.label;
          pBtn.onclick = () => switchScoreboardTeamMode(tm.key);
          pillsWrap.appendChild(pBtn);
        });

        const teamPctChk = document.getElementById("sbTeamPctChk");
        if (teamPctChk && sbEditable) {
          teamPctChk.addEventListener("change", () => {
            const currentSb = getScoreboardData();
            currentSb.show_team_pct = teamPctChk.checked;
            recomputeAllScoreboardTeamsLive();
            queueItemPatch("sb_meta", { show_team_pct: teamPctChk.checked }, 40);
          });
        }

        const personalPctChk = document.getElementById("sbPersonalPctChk");
        if (personalPctChk && sbEditable) {
          personalPctChk.addEventListener("change", () => {
            const currentSb = getScoreboardData();
            currentSb.show_personal_pct = personalPctChk.checked;
            recomputeAllScoreboardTeamsLive();
            queueItemPatch("sb_meta", { show_personal_pct: personalPctChk.checked }, 40);
          });
        }

        const bigInput = document.getElementById("bigMapPtsInput");
        if (bigInput && sbEditable) {
          bigInput.addEventListener("input", () => {
            const currentSb = getScoreboardData();
            const val = parseChickenIntInput(bigInput.value, 8);
            currentSb.big_map_points = val;
            recomputeAllScoreboardTeamsLive();
            queueItemPatch("sb_meta", { big_map_points: val }, 140);
          });
          bigInput.addEventListener("change", () => {
            const currentSb = getScoreboardData();
            const cleanVal = parseChickenIntInput(bigInput.value, 8);
            currentSb.big_map_points = cleanVal;
            bigInput.value = String(cleanVal);
            recomputeAllScoreboardTeamsLive();
            queueItemPatch("sb_meta", { big_map_points: cleanVal }, 40);
          });
        }

        const smallInput = document.getElementById("smallMapPtsInput");
        if (smallInput && sbEditable) {
          smallInput.addEventListener("input", () => {
            const currentSb = getScoreboardData();
            const val = parseChickenIntInput(smallInput.value, 5);
            currentSb.small_map_points = val;
            recomputeAllScoreboardTeamsLive();
            queueItemPatch("sb_meta", { small_map_points: val }, 140);
          });
          smallInput.addEventListener("change", () => {
            const currentSb = getScoreboardData();
            const cleanVal = parseChickenIntInput(smallInput.value, 5);
            currentSb.small_map_points = cleanVal;
            smallInput.value = String(cleanVal);
            recomputeAllScoreboardTeamsLive();
            queueItemPatch("sb_meta", { small_map_points: cleanVal }, 40);
          });
        }
      } else {
        resetBtn.disabled = !fullEdit;
        const meta = getModeMeta(currentMode);
        const modeData = getModeData(currentMode);
        const teamCount = Math.max(2, Math.min(10, parseInt(modeData.team_count || 2, 10)));
        const teamsArr = Array.isArray(modeData.teams) ? modeData.teams : [];
        const completedCount = teamsArr.filter((t, idx) => idx < teamCount && t && t.completed).length;

        document.getElementById("modeInfo").textContent =
          `[${chLabel} · ${meta.label}] 최대 10팀 / 팀당 최대 ${meta.max_members}명 (${fullEdit ? "수정 가능" : "로그인 필요"})`;
        leftEl.innerHTML = `
          <div class="submode-pills" id="teamModeSubPills"></div>
          <label for="teamCountInput"><strong>참가 팀 수</strong></label>
          <input type="number" id="teamCountInput" min="2" max="10" value="${teamCount}" ${fullEdit ? "" : "disabled"} />
          <span class="info-text">${meta.label} 기준 · 팀당 최대 ${meta.max_members}명</span>
        `;
        resetBtn.textContent = "초기화";

        const subPills = document.getElementById("teamModeSubPills");
        [
          { key: "edit", label: "팀 편성" },
          { key: "completed", label: `팀별 완료 (${completedCount})` }
        ].forEach(sub => {
          const b = document.createElement("button");
          b.type = "button";
          b.className = "pill-btn" + (teamModeSubTab === sub.key ? " active" : "");
          b.textContent = sub.label;
          b.onclick = () => switchTeamModeSubTab(sub.key);
          subPills.appendChild(b);
        });

        const countInput = document.getElementById("teamCountInput");
        if (countInput && fullEdit) {
          countInput.addEventListener("change", () => {
            const parsed = parseInt(countInput.value, 10);
            const cleanCount = Math.max(2, Math.min(10, Number.isNaN(parsed) ? 2 : parsed));
            countInput.value = String(cleanCount);
            getModeData(currentMode).team_count = cleanCount;
            renderSettingsBar();
            renderMainContent(false);
            queueItemPatch("mode_team_count", { mode: currentMode, team_count: cleanCount }, 40);
          });
        }
      }
    }

    async function switchScoreboardTeamMode(nextTeamMode) {
      const sb = getScoreboardData();
      if (sb.active_team_mode === nextTeamMode) return;
      if (canEditCurrentView() && saveTimer) {
        clearTimeout(saveTimer);
        saveTimer = null;
        await flushPatchQueue();
      }
      getScoreboardData().active_team_mode = nextTeamMode;
      renderSettingsBar();
      renderScoreboard(false);
      if (canEditCurrentView()) {
        queueItemPatch("sb_meta", { active_team_mode: nextTeamMode }, 40);
      }
    }

    function penaltyDeductionAmount(rawPenalty) {
      const n = parseFloat(rawPenalty);
      if (Number.isNaN(n)) return 0;
      return Math.abs(n);
    }

    function getRoundEntry(modeRoundsObj, tIdx, roundNum, maxMembers) {
      const tKey = `t${tIdx}`;
      if (!modeRoundsObj[tKey] || typeof modeRoundsObj[tKey] !== "object") {
        modeRoundsObj[tKey] = {};
      }
      const rKey = `r${roundNum}`;
      if (!modeRoundsObj[tKey][rKey] || typeof modeRoundsObj[tKey][rKey] !== "object") {
        modeRoundsObj[tKey][rKey] = {
          map_name: "",
          kills: [],
          deaths: [],
          big_map: false,
          small_map: false
        };
      }
      const entry = modeRoundsObj[tKey][rKey];
      if (typeof entry.map_name !== "string") entry.map_name = String(entry.map_name || "");
      if (!Array.isArray(entry.kills)) entry.kills = [];
      if (!Array.isArray(entry.deaths)) entry.deaths = [];
      if (typeof entry.big_map !== "boolean") entry.big_map = Boolean(entry.big_map);
      if (typeof entry.small_map !== "boolean") entry.small_map = Boolean(entry.small_map);
      for (let i = 0; i < maxMembers; i++) {
        if (entry.kills[i] === undefined) entry.kills[i] = "";
        if (entry.deaths[i] === undefined) entry.deaths[i] = false;
      }
      return entry;
    }

    function computeTeamScoreboardTotals(teamObj, tIdx, modeRoundsObj, maxRounds, maxMembers, sb = null) {
      const scoreCfg = sb || getScoreboardData();
      const bigVal = parseChickenIntInput(scoreCfg.big_map_points, 8);
      const smallVal = parseChickenIntInput(scoreCfg.small_map_points, 5);

      const members = teamObj.members || [];
      let totalHandicap = 0;
      const memberHandicaps = [];

      for (let s = 0; s < maxMembers; s++) {
        const m = members[s] || {};
        const hVal = parseFloat(m.handicap);
        const hNum = Number.isNaN(hVal) ? 0 : hVal;
        memberHandicaps.push(hNum);
        totalHandicap += hNum;
      }

      let totalKills = 0;
      let totalDeductions = 0;
      let totalChickenPoints = 0;
      let totalChickens = 0;
      let bigMapCount = 0;
      let smallMapCount = 0;
      let roundsNetSum = 0;

      const memberStats = [];
      for (let s = 0; s < maxMembers; s++) {
        memberStats.push({
          kills: 0,
          deaths: 0,
          deductionTotal: 0,
          handicap: memberHandicaps[s],
          net: memberHandicaps[s]
        });
      }
      const roundTotals = [];

      for (let r = 1; r <= maxRounds; r++) {
        const entry = getRoundEntry(modeRoundsObj, tIdx, r, maxMembers);
        let rKills = 0;
        let rDed = 0;

        for (let s = 0; s < maxMembers; s++) {
          const m = members[s] || {};
          const kVal = parseFloat(entry.kills[s]);
          const killsNum = Number.isNaN(kVal) ? 0 : kVal;
          const isDead = Boolean(entry.deaths[s]);
          const dedAmt = isDead ? penaltyDeductionAmount(m.penalty) : 0;

          rKills += killsNum;
          rDed += dedAmt;

          memberStats[s].kills += killsNum;
          if (isDead) {
            memberStats[s].deaths += 1;
            memberStats[s].deductionTotal += dedAmt;
          }
          memberStats[s].net += (killsNum - dedAmt);
        }

        const isBig = Boolean(entry.big_map);
        const isSmall = Boolean(entry.small_map);
        const rChickenPts = (isBig ? bigVal : 0) + (isSmall ? smallVal : 0);
        const rChickenCnt = (isBig ? 1 : 0) + (isSmall ? 1 : 0);

        if (isBig) bigMapCount += 1;
        if (isSmall) smallMapCount += 1;

        const rNet = rKills - rDed + rChickenPts;
        totalKills += rKills;
        totalDeductions += rDed;
        totalChickenPoints += rChickenPts;
        totalChickens += rChickenCnt;
        roundsNetSum += rNet;

        roundTotals.push({
          round: r,
          kills: rKills,
          deduction: rDed,
          chickenPoints: rChickenPts,
          net: rNet
        });
      }

      const totalNet = roundsNetSum + totalHandicap;
      const sumAllDeaths = memberStats.reduce((acc, ms) => acc + ms.deaths, 0);

      return {
        totalKills,
        totalDeaths: sumAllDeaths,
        totalDeductions,
        totalHandicap,
        totalChickenPoints,
        totalChickens,
        bigMapCount,
        smallMapCount,
        totalNet,
        memberStats,
        roundTotals
      };
    }

    function formatNumberDisplay(val) {
      if (Number.isInteger(val)) return String(val);
      return String(Math.round(val * 100) / 100);
    }

    function formatAchievementPct(score, target) {
      const safeTarget = target > 0 ? target : 300;
      const pct = (score / safeTarget) * 100;
      const rounded = Math.round(pct * 100) / 100;
      return `${rounded.toFixed(2)}%`;
    }

    function formatPersonalAchievementPct(score, personalTarget) {
      const t = parseFloat(personalTarget);
      if (Number.isNaN(t) || t <= 0) {
        return "0.00%";
      }
      const pct = (score / t) * 100;
      const rounded = Math.round(pct * 100) / 100;
      return `${rounded.toFixed(2)}%`;
    }

    function getRankBadgeIcon(idx, totalTeams) {
      if (idx === 0) return "🥇";
      if (idx === 1) return "🥈";
      if (totalTeams > 2 && idx === totalTeams - 1) return "🚽";
      if (idx === 2) return "🥉";
      return `${idx + 1}등`;
    }

    async function resetSingleTeamScoreboard(tIdx) {
      if (!canEditCurrentView()) return;
      const sb = getScoreboardData();
      const activeMode = sb.active_team_mode;
      const mData = getModeData(activeMode);
      const tSaved = (mData.teams || [])[tIdx] || {};
      const teamName = (tSaved.name || "").trim() || `TEAM ${tIdx + 1}`;
      const isMefunCk = isMefunCkChannel(currentChannel);

      const confirmMsg = isMefunCk
        ? `[${teamName}] 점수판 라운드 기록을 초기화하시겠습니까? (불판 및 목표점수는 유지됩니다)`
        : `[${teamName}] 점수판 기록과 불판 횟수를 초기화하시겠습니까?`;
      if (!confirm(confirmMsg)) return;

      sb.rounds_by_mode[activeMode][`t${tIdx}`] = {};
      if (!isMefunCk) {
        setTeamBulpanCount(sb, activeMode, tIdx, 0);
      }

      renderScoreboard(false);
      queueItemPatch("sb_reset_team", { mode: activeMode, t_idx: tIdx }, 30);
      if (saveTimer) {
        clearTimeout(saveTimer);
        saveTimer = null;
      }
      await flushPatchQueue();
      const statusEl = document.getElementById("saveStatus");
      if (statusEl) {
        statusEl.textContent = isMefunCk
          ? `${teamName} 기록 초기화 완료 (불판·목표 유지)`
          : `${teamName} 점수판 초기화 완료`;
      }
    }

    function renderScoreboard(preserveFocus = false) {
      renderScoreboardTableView(preserveFocus);
    }

    function buildOpponentComparisonBoardHtml(tIdx, teamCount, activeMode, maxRounds, maxMembers, sb) {
      const showTeamTarget = Boolean(sb.show_team_pct);
      const showPersonalTarget = Boolean(sb.show_personal_pct);
      const mData = getModeData(activeMode);
      const savedTeams = Array.isArray(mData.teams) ? mData.teams : [];
      const modeRoundsObj = sb.rounds_by_mode[activeMode];

      const allTeams = [];
      for (let idx = 0; idx < teamCount; idx++) {
        const tSaved = savedTeams[idx] || {};
        const teamName = (tSaved.name || "").trim() || `TEAM ${idx + 1}`;
        const teamTarget = getTeamTargetScore(sb, activeMode, idx);
        const members = Array.isArray(tSaved.members) ? tSaved.members : [];
        const totals = computeTeamScoreboardTotals(tSaved, idx, modeRoundsObj, maxRounds, maxMembers, sb);
        allTeams.push({
          tIdx: idx,
          teamName,
          teamTarget,
          members,
          totals
        });
      }

      const baseTeam = allTeams[tIdx];
      if (!baseTeam) return "";

      const orderedCols = [
        baseTeam,
        ...allTeams.filter(item => item.tIdx !== tIdx)
      ];

      const colsHtml = orderedCols.map(col => {
        const accentColor = getTeamAccentColor(col.tIdx);
        const memberLines = [];
        for (let s = 0; s < maxMembers; s++) {
          const m = col.members[s] || {};
          const ms = col.totals.memberStats[s] || { kills: 0, deaths: 0, deductionTotal: 0, handicap: 0, net: 0 };
          const hasName = Boolean((m.name || "").trim());
          const hasStats = ms.kills !== 0 || ms.deaths !== 0 || ms.deductionTotal !== 0 || ms.handicap !== 0 || ms.net !== 0;
          if (!hasName && !hasStats && s > 0) continue;

          const mName = hasName ? m.name.trim() : `${s + 1}번`;
          const killsDisp = formatNumberDisplay(ms.kills + ms.handicap);
          const dedDisp = formatNumberDisplay(ms.deductionTotal);
          const pTarget = parseFloat(m.personal_target);
          const pTargetDisp = showPersonalTarget
            ? ` [목표 ${!Number.isNaN(pTarget) && pTarget > 0 ? formatNumberDisplay(pTarget) : 0}]`
            : "";

          memberLines.push(`
            <div class="vs-member-line" title="${escapeHtml(mName)} ${formatNumberDisplay(ms.net)} (${killsDisp}-${dedDisp})${escapeHtml(pTargetDisp)}">
              <span>${escapeHtml(mName)}</span>
              <strong>${formatNumberDisplay(ms.net)}</strong>
              <span class="vs-member-sub">(${killsDisp}-${dedDisp})${escapeHtml(pTargetDisp)}</span>
            </div>
          `);
        }

        if (memberLines.length === 0) {
          memberLines.push(`<div class="vs-member-line"><span class="vs-member-sub">기록 없음</span></div>`);
        }

        const teamTargetBannerHtml = showTeamTarget
          ? `<div class="vs-col-goal-sub">목표 ${escapeHtml(col.teamTarget)}점</div>`
          : "";

        return `
          <div class="vs-team-col" style="--team-accent-bg: ${accentColor};">
            <div class="vs-col-header" title="${escapeHtml(col.teamName)}">
              <div>${escapeHtml(col.teamName)} : ${formatNumberDisplay(col.totals.totalNet)}</div>
              ${teamTargetBannerHtml}
            </div>
            <div class="vs-members-box">
              ${memberLines.join("")}
            </div>
            <div class="vs-foot-row">
              <span>🍗 : +${formatNumberDisplay(col.totals.totalChickenPoints)}</span>
            </div>
          </div>
        `;
      }).join("");

      return `
        <div class="vs-compare-shell board-fixed-light">
          ${colsHtml}
        </div>
      `;
    }

    function buildSingleTeamBoardHtml(tIdx, teamCount, activeMode, maxRounds, maxMembers, sb) {
      if (!isMefunCkChannel(currentChannel)) {
        return buildOpponentComparisonBoardHtml(tIdx, teamCount, activeMode, maxRounds, maxMembers, sb);
      }

      const showTeamPct = Boolean(sb.show_team_pct);
      const showPersonalPct = Boolean(sb.show_personal_pct);
      const mData = getModeData(activeMode);
      const savedTeams = Array.isArray(mData.teams) ? mData.teams : [];
      const modeRoundsObj = sb.rounds_by_mode[activeMode];

      const teamEntries = [];
      for (let idx = 0; idx < teamCount; idx++) {
        const tSaved = savedTeams[idx] || {};
        const teamName = (tSaved.name || "").trim() || `TEAM ${idx + 1}`;
        const teamTarget = getTeamTargetScore(sb, activeMode, idx);
        const bulpanCnt = getTeamBulpanCount(sb, activeMode, idx);
        const members = Array.isArray(tSaved.members) ? tSaved.members : [];
        const totals = computeTeamScoreboardTotals(tSaved, idx, modeRoundsObj, maxRounds, maxMembers, sb);
        const combinedScore = totals.totalNet;
        const pctNum = (combinedScore / (teamTarget > 0 ? teamTarget : 300)) * 100;

        teamEntries.push({
          tIdx: idx,
          teamName,
          teamTarget,
          bulpanCnt,
          members,
          totals,
          combinedScore,
          pctNum,
          pctText: formatAchievementPct(combinedScore, teamTarget),
          accentColor: getTeamAccentColor(idx)
        });
      }

      const entry = teamEntries[tIdx];
      if (!entry) return "";

      const allSorted = [...teamEntries].sort((a, b) =>
        b.pctNum - a.pctNum || b.combinedScore - a.combinedScore || a.tIdx - b.tIdx
      );

      const memberRowsHtml = [];
      for (let s = 0; s < maxMembers; s++) {
        const m = entry.members[s] || {};
        const mName = (m.name || "").trim() || `${s + 1}번`;
        const ms = entry.totals.memberStats[s] || { kills: 0, deductionTotal: 0, handicap: 0, net: 0 };
        const hasAnyActivity = (m.name && m.name.trim()) || ms.kills !== 0 || ms.deductionTotal !== 0 || ms.handicap !== 0 || ms.net !== 0;
        if (!hasAnyActivity && s > 0 && activeMode !== "solo") continue;

        const killsDisp = formatNumberDisplay(ms.kills + ms.handicap);
        const dedDisp = formatNumberDisplay(ms.deductionTotal);
        const pTarget = parseFloat(m.personal_target);
        const hasPersonalTarget = !Number.isNaN(pTarget) && pTarget > 0;
        const pPctDisp = showPersonalPct
          ? (hasPersonalTarget ? ` [${formatPersonalAchievementPct(ms.net, pTarget)}]` : ` [미설정]`)
          : "";
        memberRowsHtml.push(`
          <div class="mefun-ck-member-row">
            <span class="mefun-ck-member-name" title="${escapeHtml(mName)}">${escapeHtml(mName)}</span>
            <span class="mefun-ck-member-score">${formatNumberDisplay(ms.net)} (${killsDisp}-${dedDisp})${pPctDisp}</span>
          </div>
        `);
      }

      const totalSortedCount = allSorted.length;
      const rivalsHtml = allSorted.map((r, idx) => {
        const rankIcon = getRankBadgeIcon(idx, totalSortedCount);
        const isSelf = r.tIdx === entry.tIdx;
        return `
          <div class="mefun-ck-rival-row ${isSelf ? "is-my-team" : ""}" style="${isSelf ? `--team-accent-bg: ${r.accentColor};` : ""}">
            <div class="mefun-ck-rival-left">
              <span class="mefun-ck-rank">${rankIcon}</span>
              <span class="mefun-ck-rival-name" title="${escapeHtml(r.teamName)}">${escapeHtml(r.teamName)}</span>
              <span class="mefun-ck-rival-score">(${formatNumberDisplay(r.combinedScore)})</span>
            </div>
            <span class="mefun-ck-rival-pct">${showTeamPct ? escapeHtml(r.pctText) : "-"}</span>
          </div>
        `;
      }).join("");

      return `
        <div class="mefun-ck-shell board-fixed-light" style="--team-accent-bg: ${entry.accentColor};">
          <div class="mefun-ck-grid">
            <div class="mefun-ck-left">
              <div class="mefun-ck-goal-top">
                <div class="mefun-ck-small-lbl">${escapeHtml(entry.teamName)} 목표</div>
                <div class="mefun-ck-big-val">${escapeHtml(entry.teamTarget)}</div>
              </div>
              <div class="mefun-ck-left-body">
                <div class="mefun-ck-members">
                  ${memberRowsHtml.join("") || `<div class="mefun-ck-member-row"><span>-</span><span>0 (0-0)</span></div>`}
                </div>
                <div class="mefun-ck-bonus-foot">
                  <span>🍗+${formatNumberDisplay(entry.totals.totalChickenPoints)}</span>
                  <span>🔥 ${entry.bulpanCnt}</span>
                </div>
              </div>
            </div>

            <div class="mefun-ck-right">
              <div class="mefun-ck-right-top">
                <div class="mefun-ck-stat-cell">
                  <div class="mefun-ck-small-lbl">누적합</div>
                  <div class="mefun-ck-big-val">${formatNumberDisplay(entry.combinedScore)}</div>
                </div>
                <div class="mefun-ck-stat-cell">
                  <div class="mefun-ck-small-lbl">${showTeamPct ? "팀달성률" : "달성률"}</div>
                  <div class="mefun-ck-big-val">${showTeamPct ? escapeHtml(rivalsHtml ? entry.pctText : "-") : "-"}</div>
                </div>
              </div>
              <div class="mefun-ck-rivals">
                ${rivalsHtml || `<div class="mefun-ck-rival-row"><span class="mefun-ck-rival-name">참가 팀 없음</span><span class="mefun-ck-rival-pct">0.00%</span></div>`}
              </div>
            </div>
          </div>
        </div>
      `;
    }

    function recomputeAllScoreboardTeamsLive() {
      const sb = getScoreboardData();
      const activeMode = sb.active_team_mode;
      const showTeamPct = Boolean(sb.show_team_pct);
      const showPersonalPct = Boolean(sb.show_personal_pct);
      const mData = getModeData(activeMode);
      const teamCount = Math.max(2, Math.min(10, parseInt(mData.team_count || 2, 10)));
      const tMeta = getTeamModeMeta(activeMode);
      const maxMembers = tMeta.max_members || 4;
      const maxRounds = state.max_rounds || 50;
      const savedTeams = Array.isArray(mData.teams) ? mData.teams : [];
      const modeRoundsObj = sb.rounds_by_mode[activeMode];

      const teamSummaryList = [];

      for (let tIdx = 0; tIdx < teamCount; tIdx++) {
        const tSaved = savedTeams[tIdx] || {};
        const teamName = (tSaved.name || "").trim() || `TEAM ${tIdx + 1}`;
        const teamTarget = getTeamTargetScore(sb, activeMode, tIdx);
        const bulpanCnt = getTeamBulpanCount(sb, activeMode, tIdx);
        const members = Array.isArray(tSaved.members) ? tSaved.members : [];
        const totals = computeTeamScoreboardTotals(tSaved, tIdx, modeRoundsObj, maxRounds, maxMembers, sb);

        teamSummaryList.push({
          tIdx,
          teamName,
          teamTarget,
          bulpanCnt,
          totalNet: totals.totalNet,
          pctText: formatAchievementPct(totals.totalNet, teamTarget)
        });

        const totalNetEl = document.getElementById(`sb-total-net-${activeMode}-${tIdx}`);
        if (totalNetEl) totalNetEl.textContent = `누적합: ${formatNumberDisplay(totals.totalNet)}`;

        const pctEl = document.getElementById(`sb-team-pct-${activeMode}-${tIdx}`);
        if (pctEl) {
          pctEl.textContent = showTeamPct ? `달성률 ${formatAchievementPct(totals.totalNet, teamTarget)}` : "";
          pctEl.style.display = showTeamPct ? "inline-block" : "none";
        }

        const totalKillsEl = document.getElementById(`sb-total-kills-${activeMode}-${tIdx}`);
        if (totalKillsEl) totalKillsEl.textContent = `킬: ${formatNumberDisplay(totals.totalKills)}`;

        const totalChickensEl = document.getElementById(`sb-total-chickens-${activeMode}-${tIdx}`);
        if (totalChickensEl) {
          totalChickensEl.textContent = `치킨: ${totals.totalChickens}회 (+${formatNumberDisplay(totals.totalChickenPoints)})`;
        }

        const totalDedEl = document.getElementById(`sb-total-ded-${activeMode}-${tIdx}`);
        if (totalDedEl) totalDedEl.textContent = `감점: -${formatNumberDisplay(totals.totalDeductions)}`;

        const totalHandicapEl = document.getElementById(`sb-total-handicap-${activeMode}-${tIdx}`);
        if (totalHandicapEl) totalHandicapEl.textContent = `핸디: ${formatNumberDisplay(totals.totalHandicap)}`;

        for (let r = 1; r <= maxRounds; r++) {
          const rSumEl = document.getElementById(`sb-rsum-${activeMode}-${tIdx}-${r}`);
          if (rSumEl) {
            const rt = totals.roundTotals[r - 1];
            rSumEl.textContent = rt ? formatNumberDisplay(rt.net) : "0";
          }
        }

        for (let s = 0; s < maxMembers; s++) {
          const ms = totals.memberStats[s];
          const m = members[s] || {};
          const pTarget = parseFloat(m.personal_target);
          const hasPersonalTarget = !Number.isNaN(pTarget) && pTarget > 0;
          const pPctText = hasPersonalTarget ? formatPersonalAchievementPct(ms.net, pTarget) : "미설정";
          const mSumEl = document.getElementById(`sb-msum-${activeMode}-${tIdx}-${s}`);
          if (mSumEl) {
            mSumEl.textContent = showPersonalPct
              ? `${formatNumberDisplay(ms.net)} (${pPctText})`
              : formatNumberDisplay(ms.net);
          }
        }
      }

      teamSummaryList.forEach(item => {
        const miniScoreEl = document.getElementById(`sb-mini-score-${activeMode}-${item.tIdx}`);
        if (miniScoreEl) miniScoreEl.textContent = `${formatNumberDisplay(item.totalNet)}점`;
        const miniPctEl = document.getElementById(`sb-mini-pct-${activeMode}-${item.tIdx}`);
        if (miniPctEl) {
          miniPctEl.textContent = showTeamPct ? item.pctText : "";
          miniPctEl.style.display = showTeamPct ? "inline-block" : "none";
        }
        const boardSideEl = document.getElementById(`sb-board-side-${activeMode}-${item.tIdx}`);
        if (boardSideEl) {
          boardSideEl.innerHTML = buildSingleTeamBoardHtml(item.tIdx, teamCount, activeMode, maxRounds, maxMembers, sb);
        }
      });
    }

    function renderScoreboardTableView(preserveFocus = false) {
      const focusSnap = preserveFocus ? getFocusSnapshot() : null;
      const sb = getScoreboardData();
      const activeMode = sb.active_team_mode;
      const showTeamPct = Boolean(sb.show_team_pct);
      const showPersonalPct = Boolean(sb.show_personal_pct);
      const sbEditable = canEditCurrentView();
      const tMeta = getTeamModeMeta(activeMode);
      const mData = getModeData(activeMode);
      const teamCount = Math.max(2, Math.min(10, parseInt(mData.team_count || 2, 10)));
      const maxMembers = tMeta.max_members || 4;
      const maxRounds = state.max_rounds || 50;
      const savedTeams = Array.isArray(mData.teams) ? mData.teams : [];
      const modeRoundsObj = sb.rounds_by_mode[activeMode];

      const container = document.getElementById("mainContent");
      container.innerHTML = "";

      const summaryGrid = document.createElement("div");
      summaryGrid.className = "sb-summary-grid";

      const teamCardsHtmlList = [];

      for (let tIdx = 0; tIdx < teamCount; tIdx++) {
        const tSaved = savedTeams[tIdx] || {};
        const teamName = (tSaved.name || "").trim() || `TEAM ${tIdx + 1}`;
        const teamTarget = getTeamTargetScore(sb, activeMode, tIdx);
        const bulpanCnt = getTeamBulpanCount(sb, activeMode, tIdx);
        const members = Array.isArray(tSaved.members) ? tSaved.members : [];
        const totals = computeTeamScoreboardTotals(tSaved, tIdx, modeRoundsObj, maxRounds, maxMembers, sb);

        const miniCard = document.createElement("div");
        miniCard.className = "sb-mini-card";
        miniCard.innerHTML = `
          <span class="sb-mini-name" title="${escapeHtml(teamName)}">${escapeHtml(teamName)}</span>
          <span class="sb-mini-right">
            <span class="sb-mini-score" id="sb-mini-score-${activeMode}-${tIdx}">${formatNumberDisplay(totals.totalNet)}점</span>
            <span class="sb-mini-pct-pill info-text" id="sb-mini-pct-${activeMode}-${tIdx}" style="display:${showTeamPct ? "inline-block" : "none"};">${showTeamPct ? formatAchievementPct(totals.totalNet, teamTarget) : ""}</span>
          </span>
        `;
        summaryGrid.appendChild(miniCard);

        const memberHeadersHtml = [];
        for (let s = 0; s < maxMembers; s++) {
          const m = members[s] || {};
          const mName = (m.name || "").trim() || `${s + 1}번`;
          const penAmt = penaltyDeductionAmount(m.penalty);
          const pTarget = parseFloat(m.personal_target);
          const hasPersonalTarget = !Number.isNaN(pTarget) && pTarget > 0;
          const pTargetTag = showPersonalPct
            ? `<div style="font-size:9.5px; color:#67e8f9; font-weight:700;">${hasPersonalTarget ? `목표 ${formatNumberDisplay(pTarget)}` : "목표 미설정"}</div>`
            : "";
          memberHeadersHtml.push(`
            <th colspan="2" title="${escapeHtml(mName)} (광탈 감점: -${formatNumberDisplay(penAmt)})">
              <div>${escapeHtml(mName)}</div>
              ${pTargetTag}
              <div style="font-size:9.5px; color:#cbd5e1; font-weight:600;">킬 / 광탈(-${formatNumberDisplay(penAmt)})</div>
            </th>
          `);
        }

        const roundRowsHtml = [];
        for (let r = 1; r <= maxRounds; r++) {
          const entry = getRoundEntry(modeRoundsObj, tIdx, r, maxMembers);
          const rt = totals.roundTotals[r - 1];
          const mapFieldKey = `sb-mapname-${activeMode}-${tIdx}-${r}`;
          const bigFieldKey = `sb-big-${activeMode}-${tIdx}-${r}`;
          const smallFieldKey = `sb-small-${activeMode}-${tIdx}-${r}`;

          const mapVal = (focusSnap && focusSnap.fieldKey === mapFieldKey)
            ? focusSnap.value
            : (entry.map_name || "");

          const memberCellsHtml = [];
          for (let s = 0; s < maxMembers; s++) {
            const m = members[s] || {};
            const penAmt = penaltyDeductionAmount(m.penalty);
            const killFieldKey = `sb-kill-${activeMode}-${tIdx}-${r}-${s}`;
            const deathFieldKey = `sb-death-${activeMode}-${tIdx}-${r}-${s}`;

            const killRawVal = (focusSnap && focusSnap.fieldKey === killFieldKey)
              ? focusSnap.value
              : (entry.kills[s] ?? "");
            const isDead = Boolean(entry.deaths[s]);

            memberCellsHtml.push(`
              <td>
                <input
                  type="text"
                  inputmode="decimal"
                  class="kill-input"
                  data-field-key="${killFieldKey}"
                  data-sb-kill="1"
                  data-mode="${activeMode}"
                  data-t-idx="${tIdx}"
                  data-r-num="${r}"
                  data-s-idx="${s}"
                  value="${escapeHtml(killRawVal)}"
                  placeholder="0"
                  ${sbEditable ? "" : "disabled"}
                />
              </td>
              <td>
                <span class="death-cell-wrap">
                  <input
                    type="checkbox"
                    class="death-chk"
                    data-field-key="${deathFieldKey}"
                    data-sb-death="1"
                    data-mode="${activeMode}"
                    data-t-idx="${tIdx}"
                    data-r-num="${r}"
                    data-s-idx="${s}"
                    ${isDead ? "checked" : ""}
                    ${sbEditable ? "" : "disabled"}
                  />
                  ${penAmt > 0 ? `<span class="pen-tag">-${formatNumberDisplay(penAmt)}</span>` : ""}
                </span>
              </td>
            `);
          }

          roundRowsHtml.push(`
            <tr>
              <td class="round-col">${r}R</td>
              <td class="map-col">
                <input
                  type="text"
                  class="map-name-input"
                  data-field-key="${mapFieldKey}"
                  data-sb-mapname="1"
                  data-mode="${activeMode}"
                  data-t-idx="${tIdx}"
                  data-r-num="${r}"
                  value="${escapeHtml(mapVal)}"
                  placeholder="맵"
                  ${sbEditable ? "" : "disabled"}
                />
              </td>
              ${memberCellsHtml.join("")}
              <td>
                <div class="map-chk-group">
                  <label class="map-chk-label" title="배틀로얄 치킨">
                    <input
                      type="checkbox"
                      class="map-chk"
                      data-field-key="${bigFieldKey}"
                      data-sb-map="1"
                      data-map-field="big_map"
                      data-mode="${activeMode}"
                      data-t-idx="${tIdx}"
                      data-r-num="${r}"
                      ${entry.big_map ? "checked" : ""}
                      ${sbEditable ? "" : "disabled"}
                    />
                    <span>배</span>
                  </label>
                  <label class="map-chk-label" title="사녹 치킨">
                    <input
                      type="checkbox"
                      class="map-chk"
                      data-field-key="${smallFieldKey}"
                      data-sb-map="1"
                      data-map-field="small_map"
                      data-mode="${activeMode}"
                      data-t-idx="${tIdx}"
                      data-r-num="${r}"
                      ${entry.small_map ? "checked" : ""}
                      ${sbEditable ? "" : "disabled"}
                    />
                    <span>사</span>
                  </label>
                </div>
              </td>
              <td class="round-sum-cell" id="sb-rsum-${activeMode}-${tIdx}-${r}">${formatNumberDisplay(rt.net)}</td>
            </tr>
          `);
        }

        const memberTotalCellsHtml = [];
        for (let s = 0; s < maxMembers; s++) {
          const ms = totals.memberStats[s];
          const m = members[s] || {};
          const pTarget = parseFloat(m.personal_target);
          const hasPersonalTarget = !Number.isNaN(pTarget) && pTarget > 0;
          const pPctText = hasPersonalTarget ? formatPersonalAchievementPct(ms.net, pTarget) : "미설정";
          const mSumText = showPersonalPct
            ? `${formatNumberDisplay(ms.net)} (${pPctText})`
            : formatNumberDisplay(ms.net);
          memberTotalCellsHtml.push(`
            <td colspan="2" class="round-sum-cell" id="sb-msum-${activeMode}-${tIdx}-${s}">${mSumText}</td>
          `);
        }

        const targetFieldKey = `sb-team-target-${activeMode}-${tIdx}`;
        const targetVal = (focusSnap && focusSnap.fieldKey === targetFieldKey)
          ? focusSnap.value
          : String(teamTarget);

        const bulpanFieldKey = `sb-team-bulpan-${activeMode}-${tIdx}`;
        const bulpanVal = (focusSnap && focusSnap.fieldKey === bulpanFieldKey)
          ? focusSnap.value
          : String(bulpanCnt);

        const bulpanControlHtml = isMefunCkChannel(currentChannel)
          ? `
              <label class="team-target-inline" for="sbBulpanInput-${activeMode}-${tIdx}">
                <span>🔥 불판</span>
                <input
                  type="number"
                  id="sbBulpanInput-${activeMode}-${tIdx}"
                  class="bulpan-input"
                  data-field-key="${bulpanFieldKey}"
                  data-sb-bulpan="1"
                  data-mode="${activeMode}"
                  data-t-idx="${tIdx}"
                  min="0"
                  max="9999"
                  step="1"
                  value="${escapeHtml(bulpanVal)}"
                  ${sbEditable ? "" : "disabled"}
                />
              </label>
            `
          : "";

        const boardHtml = buildSingleTeamBoardHtml(tIdx, teamCount, activeMode, maxRounds, maxMembers, sb);

        teamCardsHtmlList.push(`
          <div class="sb-team-row">
            <div class="sb-team-card">
              <div class="sb-team-top">
                <div class="sb-team-title-wrap">
                  <span class="sb-team-title">${escapeHtml(teamName)}</span>
                  <label class="team-target-inline" for="sbTargetInput-${activeMode}-${tIdx}">
                    <span>목표</span>
                    <input
                      type="number"
                      id="sbTargetInput-${activeMode}-${tIdx}"
                      class="target-input"
                      data-field-key="${targetFieldKey}"
                      data-sb-target="1"
                      data-mode="${activeMode}"
                      data-t-idx="${tIdx}"
                      min="1"
                      max="999999"
                      step="1"
                      value="${escapeHtml(targetVal)}"
                      ${sbEditable ? "" : "disabled"}
                    />
                  </label>
                  ${bulpanControlHtml}
                  <button
                    type="button"
                    class="danger mini-reset-btn"
                    onclick="resetSingleTeamScoreboard(${tIdx})"
                    ${sbEditable ? "" : "disabled"}
                  >초기화</button>
                </div>
                <div class="sb-team-totals">
                  <span id="sb-total-net-${activeMode}-${tIdx}">누적합: ${formatNumberDisplay(totals.totalNet)}</span>
                  <span class="sb-pct-pill" id="sb-team-pct-${activeMode}-${tIdx}" style="display:${showTeamPct ? "inline-block" : "none"};">${showTeamPct ? `달성률 ${formatAchievementPct(totals.totalNet, teamTarget)}` : ""}</span>
                  <span id="sb-total-kills-${activeMode}-${tIdx}">킬: ${formatNumberDisplay(totals.totalKills)}</span>
                  <span id="sb-total-chickens-${activeMode}-${tIdx}">치킨: ${totals.totalChickens}회 (+${formatNumberDisplay(totals.totalChickenPoints)})</span>
                  <span id="sb-total-ded-${activeMode}-${tIdx}">감점: -${formatNumberDisplay(totals.totalDeductions)}</span>
                  <span id="sb-total-handicap-${activeMode}-${tIdx}">핸디: ${formatNumberDisplay(totals.totalHandicap)}</span>
                </div>
              </div>
              <div class="sb-table-wrap">
                <table class="sb-table">
                  <thead>
                    <tr>
                      <th class="round-col">R</th>
                      <th class="map-col">맵</th>
                      ${memberHeadersHtml.join("")}
                      <th>치킨(배/사)</th>
                      <th>R합계</th>
                    </tr>
                  </thead>
                  <tbody>
                    ${roundRowsHtml.join("")}
                    <tr>
                      <td class="round-col" colspan="2">개인합</td>
                      ${memberTotalCellsHtml.join("")}
                      <td class="round-sum-cell">+${formatNumberDisplay(totals.totalChickenPoints)}</td>
                      <td class="round-sum-cell">${formatNumberDisplay(totals.totalNet)}</td>
                    </tr>
                  </tbody>
                </table>
              </div>
            </div>
            <div class="sb-team-board-side" id="sb-board-side-${activeMode}-${tIdx}">
              ${boardHtml}
            </div>
          </div>
        `);
      }

      const sectionShell = document.createElement("div");
      sectionShell.className = "sb-section-shell";
      sectionShell.appendChild(summaryGrid);

      const cardsContainer = document.createElement("div");
      cardsContainer.style.width = "100%";
      cardsContainer.innerHTML = teamCardsHtmlList.join("");
      sectionShell.appendChild(cardsContainer);

      container.appendChild(sectionShell);

      if (sbEditable) {
        container.querySelectorAll('input[data-sb-mapname="1"]').forEach(inp => {
          inp.addEventListener("input", () => {
            const mKey = inp.dataset.mode;
            const tIdx = parseInt(inp.dataset.tIdx, 10);
            const rNum = parseInt(inp.dataset.rNum, 10);
            const entry = getRoundEntry(sb.rounds_by_mode[mKey], tIdx, rNum, maxMembers);
            entry.map_name = inp.value;
            queueItemPatch("sb_map_name", {
              mode: mKey,
              t_idx: tIdx,
              r_num: rNum,
              value: inp.value
            }, 140);
          });
        });

        container.querySelectorAll('input[data-sb-kill="1"]').forEach(inp => {
          inp.addEventListener("input", () => {
            const mKey = inp.dataset.mode;
            const tIdx = parseInt(inp.dataset.tIdx, 10);
            const rNum = parseInt(inp.dataset.rNum, 10);
            const sIdx = parseInt(inp.dataset.sIdx, 10);
            const entry = getRoundEntry(sb.rounds_by_mode[mKey], tIdx, rNum, maxMembers);
            entry.kills[sIdx] = inp.value;
            recomputeAllScoreboardTeamsLive();
            queueItemPatch("sb_kill", {
              mode: mKey,
              t_idx: tIdx,
              r_num: rNum,
              s_idx: sIdx,
              value: inp.value
            }, 120);
          });
        });

        container.querySelectorAll('input[data-sb-death="1"]').forEach(chk => {
          chk.addEventListener("change", () => {
            const mKey = chk.dataset.mode;
            const tIdx = parseInt(chk.dataset.tIdx, 10);
            const rNum = parseInt(chk.dataset.rNum, 10);
            const sIdx = parseInt(chk.dataset.sIdx, 10);
            const entry = getRoundEntry(sb.rounds_by_mode[mKey], tIdx, rNum, maxMembers);
            entry.deaths[sIdx] = chk.checked;
            recomputeAllScoreboardTeamsLive();
            queueItemPatch("sb_death", {
              mode: mKey,
              t_idx: tIdx,
              r_num: rNum,
              s_idx: sIdx,
              checked: chk.checked
            }, 40);
          });
        });

        container.querySelectorAll('input[data-sb-map="1"]').forEach(chk => {
          chk.addEventListener("change", () => {
            const mKey = chk.dataset.mode;
            const tIdx = parseInt(chk.dataset.tIdx, 10);
            const rNum = parseInt(chk.dataset.rNum, 10);
            const mapField = chk.dataset.mapField;
            const entry = getRoundEntry(sb.rounds_by_mode[mKey], tIdx, rNum, maxMembers);
            entry[mapField] = chk.checked;
            recomputeAllScoreboardTeamsLive();
            queueItemPatch("sb_map", {
              mode: mKey,
              t_idx: tIdx,
              r_num: rNum,
              field: mapField,
              checked: chk.checked
            }, 40);
          });
        });

        container.querySelectorAll('input[data-sb-target="1"]').forEach(inp => {
          inp.addEventListener("input", () => {
            const mKey = inp.dataset.mode;
            const tIdx = parseInt(inp.dataset.tIdx, 10);
            const rawNum = parseInt(inp.value, 10);
            if (!Number.isNaN(rawNum) && rawNum > 0) {
              setTeamTargetScore(sb, mKey, tIdx, rawNum);
              recomputeAllScoreboardTeamsLive();
            }
            queueItemPatch("sb_team_target", {
              mode: mKey,
              t_idx: tIdx,
              value: inp.value
            }, 140);
          });
          inp.addEventListener("change", () => {
            const mKey = inp.dataset.mode;
            const tIdx = parseInt(inp.dataset.tIdx, 10);
            const cleanVal = setTeamTargetScore(sb, mKey, tIdx, inp.value);
            inp.value = String(cleanVal);
            recomputeAllScoreboardTeamsLive();
            queueItemPatch("sb_team_target", {
              mode: mKey,
              t_idx: tIdx,
              value: cleanVal
            }, 40);
          });
        });

        container.querySelectorAll('input[data-sb-bulpan="1"]').forEach(inp => {
          inp.addEventListener("input", () => {
            const mKey = inp.dataset.mode;
            const tIdx = parseInt(inp.dataset.tIdx, 10);
            const rawNum = parseInt(inp.value, 10);
            if (!Number.isNaN(rawNum) && rawNum >= 0) {
              setTeamBulpanCount(sb, mKey, tIdx, rawNum);
              recomputeAllScoreboardTeamsLive();
            }
            queueItemPatch("sb_team_bulpan", {
              mode: mKey,
              t_idx: tIdx,
              value: inp.value
            }, 140);
          });
          inp.addEventListener("change", () => {
            const mKey = inp.dataset.mode;
            const tIdx = parseInt(inp.dataset.tIdx, 10);
            const cleanVal = setTeamBulpanCount(sb, mKey, tIdx, inp.value);
            inp.value = String(cleanVal);
            recomputeAllScoreboardTeamsLive();
            queueItemPatch("sb_team_bulpan", {
              mode: mKey,
              t_idx: tIdx,
              value: cleanVal
            }, 40);
          });
        });
      }

      if (preserveFocus) {
        restoreFocusSnapshot(focusSnap);
      }
    }

    function renderTierBoard(preserveFocus = false) {
      const focusSnap = preserveFocus ? getFocusSnapshot() : null;
      const board = getTierBoard();
      const container = document.getElementById("mainContent");
      container.innerHTML = "";

      const groupsWrap = document.createElement("div");
      groupsWrap.className = "tier-groups-wrap";

      (state.tier_groups || []).forEach(grp => {
        const groupName = grp.group;
        const subTiers = grp.tiers || [];
        const groupTotal = subTiers.reduce((sum, tName) => sum + ((board[tName] && board[tName].length) || 0), 0);

        const groupCard = document.createElement("div");
        groupCard.className = "tier-group-card";

        const banner = document.createElement("div");
        banner.className = "tier-group-banner";
        banner.innerHTML = `
          <span>${escapeHtml(groupName)}</span>
          <span class="tier-group-count">${groupTotal}명</span>
        `;
        groupCard.appendChild(banner);

        const colsContainer = document.createElement("div");
        colsContainer.className = "subtier-cols " + (subTiers.length >= 4 ? "cols-4" : "cols-1");

        subTiers.forEach(tierName => {
          const players = board[tierName] || [];
          const col = document.createElement("div");
          col.className = "subtier-col";

          const colHeader = document.createElement("div");
          colHeader.className = "subtier-col-header";
          const shortLabel = tierName.startsWith(groupName + " ")
            ? tierName.slice(groupName.length + 1)
            : tierName;
          colHeader.textContent = `${shortLabel} (${players.length})`;
          col.appendChild(colHeader);

          const vList = document.createElement("div");
          vList.className = "subtier-vertical-list";

          players.forEach(playerName => {
            const item = document.createElement("div");
            item.className = "vertical-member-item";

            const nameSpan = document.createElement("span");
            nameSpan.className = "vertical-member-name";
            nameSpan.title = playerName;
            nameSpan.textContent = playerName;
            item.appendChild(nameSpan);

            if (fullEdit) {
              const delBtn = document.createElement("button");
              delBtn.type = "button";
              delBtn.className = "chip-del";
              delBtn.title = "삭제";
              delBtn.textContent = "×";
              delBtn.onclick = () => removePlayerFromTier(tierName, playerName);
              item.appendChild(delBtn);
            }

            vList.appendChild(item);
          });

          col.appendChild(vList);

          const addBox = document.createElement("div");
          addBox.className = "subtier-add-box";

          const input = document.createElement("input");
          input.type = "text";
          input.className = "subtier-add-input";
          const fieldKey = `tier-add-${tierName}`;
          input.dataset.fieldKey = fieldKey;
          input.placeholder = "이름 입력";
          input.disabled = !fullEdit;
          if (focusSnap && focusSnap.fieldKey === fieldKey) {
            input.value = focusSnap.value;
          }

          const addBtn = document.createElement("button");
          addBtn.type = "button";
          addBtn.className = "primary subtier-add-btn";
          addBtn.textContent = "+";
          addBtn.disabled = !fullEdit;

          const submitAdd = () => {
            if (!fullEdit) return;
            const val = input.value.trim();
            if (!val) return;
            addPlayerToTier(tierName, val);
          };

          addBtn.onclick = submitAdd;
          input.addEventListener("keydown", (e) => {
            if (e.key === "Enter") {
              e.preventDefault();
              submitAdd();
            }
          });

          addBox.appendChild(input);
          addBox.appendChild(addBtn);
          col.appendChild(addBox);

          colsContainer.appendChild(col);
        });

        groupCard.appendChild(colsContainer);
        groupsWrap.appendChild(groupCard);
      });

      container.appendChild(groupsWrap);

      if (preserveFocus) {
        restoreFocusSnapshot(focusSnap);
      }
    }

    function addPlayerToTier(tierName, playerName) {
      if (!fullEdit) return;
      const clean = (playerName || "").trim();
      if (!clean) return;
      const board = getTierBoard();
      state.tiers.forEach(t => {
        board[t] = (board[t] || []).filter(n => n !== clean);
      });
      board[tierName].push(clean);
      renderSettingsBar();
      renderTierBoard(false);
      queueItemPatch("tier_add_player", { tier: tierName, name: clean }, 50);
    }

    function removePlayerFromTier(tierName, playerName) {
      if (!fullEdit) return;
      const board = getTierBoard();
      board[tierName] = (board[tierName] || []).filter(n => n !== playerName);
      renderSettingsBar();
      renderTierBoard(false);
      queueItemPatch("tier_remove_player", { tier: tierName, name: playerName }, 50);
    }

    function renderCompletedTeamsView() {
      const meta = getModeMeta(currentMode);
      const modeData = getModeData(currentMode);
      const teamCount = Math.max(2, Math.min(10, parseInt(modeData.team_count || 2, 10)));
      const maxMembers = meta.max_members || 4;
      const teamsArr = Array.isArray(modeData.teams) ? modeData.teams : [];
      const container = document.getElementById("mainContent");
      container.innerHTML = "";

      const completedTeams = [];
      for (let i = 0; i < teamCount; i++) {
        const t = teamsArr[i];
        if (t && t.completed) {
          completedTeams.push({ team: t, idx: i });
        }
      }

      if (completedTeams.length === 0) {
        const emptyCard = document.createElement("div");
        emptyCard.className = "card";
        emptyCard.innerHTML = `<div class="info-text">[${meta.label}] 완료 처리된 팀이 없습니다. '팀 편성' 탭에서 팀 완료 버튼을 눌러 완료해 주세요.</div>`;
        container.appendChild(emptyCard);
        return;
      }

      completedTeams.forEach(({ team, idx }) => {
        const metrics = calculateTeamRosterMetrics(currentMode, idx, maxMembers);
        const snap = (team.completed_summary && typeof team.completed_summary === "object")
          ? team.completed_summary
          : {
              teamSum: metrics.teamSum,
              penalty: metrics.penalty,
              handicap: metrics.handicap,
              targetScore: metrics.targetKillSum,
              activeMembers: metrics.activeMembers,
              memberNames: metrics.memberNames
            };

        const teamName = (team.name || "").trim() || `TEAM ${idx + 1}`;
        const members = Array.isArray(team.members) ? team.members : [];
        const card = document.createElement("div");
        card.className = "card is-completed-team";

        const header = document.createElement("div");
        header.className = "team-header";
        header.innerHTML = `
          <div class="team-title-group">
            <span class="team-badge">${escapeHtml(teamName)}</span>
            <span class="done-pill">완료됨</span>
          </div>
          <div class="team-right">
            <button
              type="button"
              class="complete-btn is-done"
              onclick="toggleTeamComplete('${currentMode}', ${idx})"
              ${fullEdit ? "" : "disabled"}
            >완료 해제</button>
          </div>
        `;
        card.appendChild(header);

        const statBar = document.createElement("div");
        statBar.className = "completed-stat-bar";
        statBar.style.borderTop = "none";
        statBar.style.marginTop = "0";
        statBar.style.paddingTop = "0";
        statBar.style.marginBottom = "8px";
        statBar.innerHTML = `
          <div class="completed-stat-chip">팀합산<span>${formatNumberDisplay(snap.teamSum || 0)}</span></div>
          <div class="completed-stat-chip">감점<span>-${formatNumberDisplay(penaltyDeductionAmount(snap.penalty || 0))}</span></div>
          <div class="completed-stat-chip">핸디<span>${formatNumberDisplay(snap.handicap || 0)}</span></div>
          <div class="completed-stat-chip">목표점수<span>${formatNumberDisplay(snap.targetScore || 0)}</span></div>
        `;
        card.appendChild(statBar);

        for (let s = 0; s < maxMembers; s++) {
          const m = members[s] || {};
          const mName = (m.name || "").trim();
          const tierText = mName ? (lookupAutoTier(mName) || m.tier || "-") : (m.tier || "-");
          const penText = formatNumberDisplay(m.penalty || 0);
          const hanText = formatNumberDisplay(m.handicap || 0);
          const ptText = formatNumberDisplay(m.personal_target || 0);

          const row = document.createElement("div");
          row.className = "member-row";
          row.innerHTML = `
            <span class="slot-label">#${s + 1}</span>
            <span class="info-text" style="min-width:130px; font-weight:700; color:var(--text-strong);">${escapeHtml(mName || "-")}</span>
            <span class="info-text">티어: <strong>${escapeHtml(tierText)}</strong></span>
            <span class="info-text">감점: <strong>${escapeHtml(penText)}</strong></span>
            <span class="info-text">핸디: <strong>${escapeHtml(hanText)}</strong></span>
            <span class="info-text">개인목표: <strong>${escapeHtml(ptText)}</strong></span>
          `;
          card.appendChild(row);
        }

        container.appendChild(card);
      });
    }

    function renderTeamMode(preserveFocus = false) {
      if (teamModeSubTab === "completed") {
        renderCompletedTeamsView();
        return;
      }

      const focusSnap = preserveFocus ? getFocusSnapshot() : null;
      const meta = getModeMeta(currentMode);
      const modeData = getModeData(currentMode);
      const teamCount = Math.max(2, Math.min(10, parseInt(modeData.team_count || 2, 10)));
      const maxMembers = meta.max_members || 4;
      const teamsArr = Array.isArray(modeData.teams) ? modeData.teams : [];
      const container = document.getElementById("mainContent");
      container.innerHTML = "";

      for (let t = 0; t < teamCount; t++) {
        const savedTeam = teamsArr[t] || {};
        const isCompleted = Boolean(savedTeam.completed);
        const members = Array.isArray(savedTeam.members) ? savedTeam.members : [];
        const card = document.createElement("div");
        card.className = "card" + (isCompleted ? " is-completed-team" : "");

        const header = document.createElement("div");
        header.className = "team-header";

        const titleGroup = document.createElement("div");
        titleGroup.className = "team-title-group";

        const badge = document.createElement("span");
        badge.className = "team-badge";
        badge.textContent = `TEAM ${t + 1}`;

        const teamNameInput = document.createElement("input");
        teamNameInput.type = "text";
        const teamNameFieldKey = `team-name-${currentMode}-${t}`;
        teamNameInput.dataset.fieldKey = teamNameFieldKey;
        teamNameInput.value = (focusSnap && focusSnap.fieldKey === teamNameFieldKey)
          ? focusSnap.value
          : (savedTeam.name || `TEAM ${t + 1}`);
        teamNameInput.placeholder = `TEAM ${t + 1} 이름`;
        teamNameInput.disabled = !fullEdit;
        teamNameInput.addEventListener("input", () => {
          if (!fullEdit) return;
          const teamObj = ensureTeamObject(currentMode, t);
          teamObj.name = teamNameInput.value;
          queueItemPatch("mode_team_name", {
            mode: currentMode,
            t_idx: t,
            name: teamNameInput.value
          }, 140);
        });

        titleGroup.appendChild(badge);
        titleGroup.appendChild(teamNameInput);

        if (isCompleted) {
          const donePill = document.createElement("span");
          donePill.className = "done-pill";
          donePill.textContent = "완료됨";
          titleGroup.appendChild(donePill);
        }

        const rightBox = document.createElement("div");
        rightBox.className = "team-right";

        const summarySpan = document.createElement("span");
        summarySpan.className = "summary-text";
        summarySpan.id = `team-summary-${t}`;

        const completeBtn = document.createElement("button");
        completeBtn.type = "button";
        completeBtn.className = "complete-btn" + (isCompleted ? " is-done" : "");
        completeBtn.textContent = isCompleted ? "완료 해제" : "팀 완료";
        completeBtn.disabled = !fullEdit;
        completeBtn.onclick = () => toggleTeamComplete(currentMode, t);

        rightBox.appendChild(summarySpan);
        rightBox.appendChild(completeBtn);

        header.appendChild(titleGroup);
        header.appendChild(rightBox);
        card.appendChild(header);

        const rowRefs = [];

        for (let s = 0; s < maxMembers; s++) {
          const sm = members[s] || {};
          const row = document.createElement("div");
          row.className = "member-row";

          const slotLabel = document.createElement("span");
          slotLabel.className = "slot-label";
          slotLabel.textContent = `#${s + 1}`;

          const nameInput = document.createElement("input");
          nameInput.type = "text";
          nameInput.className = "member-name";
          const nameFieldKey = `m-name-${currentMode}-${t}-${s}`;
          nameInput.dataset.fieldKey = nameFieldKey;
          nameInput.placeholder = "선수 이름";
          nameInput.value = (focusSnap && focusSnap.fieldKey === nameFieldKey)
            ? focusSnap.value
            : (sm.name || "");
          nameInput.disabled = !fullEdit;

          const tierSelect = document.createElement("select");
          tierSelect.dataset.fieldKey = `m-tier-${currentMode}-${t}-${s}`;
          const emptyOpt = document.createElement("option");
          emptyOpt.value = "";
          emptyOpt.textContent = "티어 선택";
          tierSelect.appendChild(emptyOpt);
          state.tiers.forEach(tierName => {
            const opt = document.createElement("option");
            opt.value = tierName;
            opt.textContent = tierName;
            tierSelect.appendChild(opt);
          });
          const initialName = nameInput.value.trim();
          const autoTier = initialName ? lookupAutoTier(initialName) : "";
          tierSelect.value = autoTier || sm.tier || "";
          tierSelect.disabled = !fullEdit;

          const penLabel = document.createElement("span");
          penLabel.className = "field-label";
          penLabel.textContent = "감점";

          const penInput = document.createElement("input");
          penInput.type = "number";
          penInput.className = "stat-num-input";
          const penFieldKey = `m-pen-${currentMode}-${t}-${s}`;
          penInput.dataset.fieldKey = penFieldKey;
          penInput.step = "any";
          penInput.value = (focusSnap && focusSnap.fieldKey === penFieldKey)
            ? focusSnap.value
            : (sm.penalty ?? 0);
          penInput.disabled = !fullEdit;

          const hanLabel = document.createElement("span");
          hanLabel.className = "field-label";
          hanLabel.textContent = "핸디";

          const hanInput = document.createElement("input");
          hanInput.type = "number";
          hanInput.className = "stat-num-input";
          const hanFieldKey = `m-han-${currentMode}-${t}-${s}`;
          hanInput.dataset.fieldKey = hanFieldKey;
          hanInput.step = "any";
          hanInput.value = (focusSnap && focusSnap.fieldKey === hanFieldKey)
            ? focusSnap.value
            : (sm.handicap ?? 0);
          hanInput.disabled = !fullEdit;

          const ptLabel = document.createElement("span");
          ptLabel.className = "field-label";
          ptLabel.textContent = "개인목표";

          const ptInput = document.createElement("input");
          ptInput.type = "number";
          ptInput.className = "stat-num-input";
          const ptFieldKey = `m-pt-${currentMode}-${t}-${s}`;
          ptInput.dataset.fieldKey = ptFieldKey;
          ptInput.min = "0";
          ptInput.step = "any";
          ptInput.value = (focusSnap && focusSnap.fieldKey === ptFieldKey)
            ? focusSnap.value
            : (sm.personal_target ?? 0);
          ptInput.disabled = !fullEdit;

          row.appendChild(slotLabel);
          row.appendChild(nameInput);
          row.appendChild(tierSelect);
          row.appendChild(penLabel);
          row.appendChild(penInput);
          row.appendChild(hanLabel);
          row.appendChild(hanInput);
          row.appendChild(ptLabel);
          row.appendChild(ptInput);
          card.appendChild(row);

          rowRefs.push({ nameInput, tierSelect, penInput, hanInput, ptInput });
        }

        const updateTeamSummary = (shouldSaveSummary = false) => {
          let activeMembers = 0;
          let totalPenalty = 0;
          let totalHandicap = 0;
          let totalPersonalTarget = 0;

          rowRefs.forEach(r => {
            const n = r.nameInput.value.trim();
            const tr = r.tierSelect.value;
            const p = parseDecimalInput(r.penInput.value);
            const h = parseDecimalInput(r.hanInput.value);
            const pt = Math.max(0, parseDecimalInput(r.ptInput.value));
            if (n || tr) activeMembers += 1;
            totalPenalty += p;
            totalHandicap += h;
            totalPersonalTarget += pt;
          });

          const teamSum = totalHandicap - totalPenalty;
          const summaryStr = `인원 ${activeMembers}/${maxMembers}명 · 팀합산 ${formatNumberDisplay(teamSum)} (감점 ${formatNumberDisplay(totalPenalty)} / 핸디 ${formatNumberDisplay(totalHandicap)}) · 목표합 ${formatNumberDisplay(totalPersonalTarget)}`;
          summarySpan.textContent = summaryStr;

          const teamObj = ensureTeamObject(currentMode, t);
          teamObj.summary = summaryStr;

          if (shouldSaveSummary && fullEdit) {
            queueItemPatch("mode_team_summary", {
              mode: currentMode,
              t_idx: t,
              summary: summaryStr
            }, 160);
          }
        };

        rowRefs.forEach((r, sIdx) => {
          r.nameInput.addEventListener("input", () => {
            if (!fullEdit) return;
            const typedName = r.nameInput.value.trim();
            const matchedTier = lookupAutoTier(typedName);
            const rule = matchedTier ? getTierStatRule(matchedTier) : null;
            const memberSlot = ensureTeamMemberSlot(currentMode, t, sIdx);
            memberSlot.name = typedName;

            queueItemPatch("mode_member_field", {
              mode: currentMode,
              t_idx: t,
              s_idx: sIdx,
              field: "name",
              value: typedName
            }, 140);

            if (matchedTier) {
              r.tierSelect.value = matchedTier;
              memberSlot.tier = matchedTier;
              queueItemPatch("mode_member_field", {
                mode: currentMode,
                t_idx: t,
                s_idx: sIdx,
                field: "tier",
                value: matchedTier
              }, 140);
            }
            if (rule) {
              r.penInput.value = String(rule.penalty);
              r.ptInput.value = String(rule.target);
              memberSlot.penalty = rule.penalty;
              memberSlot.personal_target = rule.target;
              queueItemPatch("mode_member_field", {
                mode: currentMode,
                t_idx: t,
                s_idx: sIdx,
                field: "penalty",
                value: rule.penalty
              }, 140);
              queueItemPatch("mode_member_field", {
                mode: currentMode,
                t_idx: t,
                s_idx: sIdx,
                field: "personal_target",
                value: rule.target
              }, 140);
            }
            updateTeamSummary(true);
          });

          r.tierSelect.addEventListener("change", () => {
            if (!fullEdit) return;
            const selectedTier = r.tierSelect.value;
            const rule = getTierStatRule(selectedTier);
            const memberSlot = ensureTeamMemberSlot(currentMode, t, sIdx);
            memberSlot.tier = selectedTier;
            queueItemPatch("mode_member_field", {
              mode: currentMode,
              t_idx: t,
              s_idx: sIdx,
              field: "tier",
              value: selectedTier
            }, 80);

            if (rule) {
              r.penInput.value = String(rule.penalty);
              r.ptInput.value = String(rule.target);
              memberSlot.penalty = rule.penalty;
              memberSlot.personal_target = rule.target;
              queueItemPatch("mode_member_field", {
                mode: currentMode,
                t_idx: t,
                s_idx: sIdx,
                field: "penalty",
                value: rule.penalty
              }, 80);
              queueItemPatch("mode_member_field", {
                mode: currentMode,
                t_idx: t,
                s_idx: sIdx,
                field: "personal_target",
                value: rule.target
              }, 80);
            }
            updateTeamSummary(true);
          });

          r.penInput.addEventListener("input", () => {
            if (!fullEdit) return;
            const val = parseDecimalInput(r.penInput.value);
            ensureTeamMemberSlot(currentMode, t, sIdx).penalty = val;
            updateTeamSummary(true);
            queueItemPatch("mode_member_field", {
              mode: currentMode,
              t_idx: t,
              s_idx: sIdx,
              field: "penalty",
              value: val
            }, 140);
          });

          r.hanInput.addEventListener("input", () => {
            if (!fullEdit) return;
            const val = parseDecimalInput(r.hanInput.value);
            ensureTeamMemberSlot(currentMode, t, sIdx).handicap = val;
            updateTeamSummary(true);
            queueItemPatch("mode_member_field", {
              mode: currentMode,
              t_idx: t,
              s_idx: sIdx,
              field: "handicap",
              value: val
            }, 140);
          });

          r.ptInput.addEventListener("input", () => {
            if (!fullEdit) return;
            const val = Math.max(0, parseDecimalInput(r.ptInput.value));
            ensureTeamMemberSlot(currentMode, t, sIdx).personal_target = val;
            updateTeamSummary(true);
            queueItemPatch("mode_member_field", {
              mode: currentMode,
              t_idx: t,
              s_idx: sIdx,
              field: "personal_target",
              value: val
            }, 140);
          });
        });

        updateTeamSummary(false);
        container.appendChild(card);
      }

      if (preserveFocus) {
        restoreFocusSnapshot(focusSnap);
      }
    }

    function renderMainContent(preserveFocus = false) {
      document.body.classList.toggle("mode-scoreboard", !inLobby && currentMode === "scoreboard");

      if (inLobby) {
        stopPinballLoop();
        renderLobby();
        return;
      }
      if (currentMode === "pinball") {
        renderTeamDrawTabView(preserveFocus);
      } else if (currentMode === "tiers") {
        stopPinballLoop();
        renderTierBoard(preserveFocus);
      } else if (currentMode === "scoreboard") {
        stopPinballLoop();
        renderScoreboard(preserveFocus);
      } else {
        stopPinballLoop();
        renderTeamMode(preserveFocus);
      }
    }

    async function switchMode(nextMode) {
      if (nextMode === currentMode && !inLobby) return;
      stopPinballLoop();
      if (canEditCurrentView() && saveTimer) {
        clearTimeout(saveTimer);
        saveTimer = null;
        await flushPatchQueue();
      }
      inLobby = false;
      currentMode = nextMode;
      if (nextMode !== "pinball") {
        teamDrawSubTab = "pinball";
      }
      if (!["solo", "duo", "squad"].includes(nextMode)) {
        teamModeSubTab = "edit";
      }
      syncShellVisibility();
      renderTabs();
      renderSettingsBar();
      renderMainContent(false);
    }

    async function resetCurrentView() {
      if (currentMode === "pinball") {
        if (teamDrawSubTab === "lottery") {
          resetTeamLotteryState();
        } else {
          pbResetRace();
        }
        return;
      }

      if (!fullEdit) {
        alert("초기화는 로그인 상태에서 가능합니다.");
        return;
      }
      const chParam = `channel=${encodeURIComponent(currentChannel)}`;

      if (currentMode === "tiers") {
        if (!confirm("통합 티어표를 기본 티어표로 복원하시겠습니까?")) return;
        const res = await fetch(`/api/tier-board/reset?${chParam}`, {
          method: "POST",
          headers: authHeaders()
        });
        if (!res.ok) {
          alert("티어표 복원에 실패했습니다.");
          return;
        }
        const result = await res.json();
        localVersion = Math.max(localVersion, result.version || 0);
        const board = result.tier_board || (result.data && result.data.tier_board) || {};
        state.tier_board = board;
        state.data.tier_board = board;
        renderSettingsBar();
        renderTierBoard(false);
        document.getElementById("saveStatus").textContent = "기본 티어표 복원 완료";
        return;
      }

      if (currentMode === "scoreboard") {
        const sb = getScoreboardData();
        const activeMode = sb.active_team_mode;
        const tMeta = getTeamModeMeta(activeMode);
        if (!confirm(`[${tMeta.label}] 점수판 기록과 불판 횟수를 초기화하시겠습니까?`)) return;
        const res = await fetch(`/api/scoreboard/reset?${chParam}`, {
          method: "POST",
          headers: authHeaders()
        });
        if (!res.ok) {
          alert("점수판 초기화에 실패했습니다.");
          return;
        }
        const result = await res.json();
        localVersion = Math.max(localVersion, result.version || 0);
        if (result.data && result.data.scoreboard) {
          state.data.scoreboard = mergeScoreboardRemote(state.data.scoreboard, result.data.scoreboard);
        }
        renderSettingsBar();
        renderScoreboard(false);
        document.getElementById("saveStatus").textContent = "점수판 초기화 완료";
        return;
      }

      const meta = getModeMeta(currentMode);
      if (!confirm(`[${meta.label}] 탭의 팀 데이터를 초기화하시겠습니까?`)) return;
      const res = await fetch(`/api/modes/${currentMode}/reset?${chParam}`, {
        method: "POST",
        headers: authHeaders()
      });
      if (!res.ok) {
        alert("초기화에 실패했습니다.");
        return;
      }
      const result = await res.json();
      localVersion = Math.max(localVersion, result.version || 0);
      if (result.data && result.data.modes) {
        state.data.modes = result.data.modes;
      }
      renderSettingsBar();
      renderTeamMode(false);
      document.getElementById("saveStatus").textContent = "초기화 완료";
    }

    function connectRealtimeStream() {
      if (eventSource) {
        eventSource.close();
        eventSource = null;
      }
      const lobbyParam = inLobby ? 1 : 0;
      const tokenParam = editToken ? `&edit_token=${encodeURIComponent(editToken)}` : "";
      const url = `/api/stream?channel=${encodeURIComponent(currentChannel)}&client_id=${encodeURIComponent(clientId)}&in_lobby=${lobbyParam}${tokenParam}`;
      eventSource = new EventSource(url);

      eventSource.onmessage = (event) => {
        try {
          const msg = JSON.parse(event.data);
          applyRemoteState(msg, true);
        } catch (e) {}
      };

      eventSource.onerror = () => {
        const statusEl = document.getElementById("saveStatus");
        if (statusEl) statusEl.textContent = "재연결 대기 중...";
      };
    }

    async function reloadChannelState(chId, preserveFocus = false) {
      const lobbyParam = inLobby ? 1 : 0;
      const res = await fetch(
        `/api/state?channel=${encodeURIComponent(chId)}&client_id=${encodeURIComponent(clientId)}&in_lobby=${lobbyParam}`,
        { headers: authHeaders() }
      );
      state = await res.json();
      localVersion = state.version || 0;
      if (Object.prototype.hasOwnProperty.call(state, "full_edit")) {
        fullEdit = Boolean(state.full_edit);
      } else {
        fullEdit = Boolean(state.logged_in);
      }
      if (!state.data) state.data = {};
      if (state.tier_board && !state.data.tier_board) {
        state.data.tier_board = state.tier_board;
      }

      const sb = getScoreboardData();
      if (localViewStyle === "board" || localViewStyle === "table") {
        sb.view_style = localViewStyle;
      } else {
        localViewStyle = sb.view_style || "table";
        setSavedViewStyle(localViewStyle);
      }

      renderAuthBar();
      syncShellVisibility();
      if (!inLobby) {
        renderTabs();
        renderSettingsBar();
      }
      renderMainContent(preserveFocus);
    }

    function escapeHtml(str) {
      return String(str ?? "")
        .replace(/&/g, "&amp;")
        .replace(/</g, "&lt;")
        .replace(/>/g, "&gt;")
        .replace(/"/g, "&quot;");
    }

    window.addEventListener("beforeunload", () => {
      flushPendingOnUnload();
      if (clientId) {
        try {
          navigator.sendBeacon("/api/presence", JSON.stringify({
            client_id: clientId,
            channel_id: currentChannel,
            active: false
          }));
        } catch (e) {}
      }
    });

    window.addEventListener("pagehide", () => {
      flushPendingOnUnload();
    });

    window.addEventListener("resize", () => {
      if (!inLobby && currentMode === "pinball" && teamDrawSubTab === "pinball") {
        pbResizeMainCanvas();
      }
    });

    document.addEventListener("DOMContentLoaded", () => {
      applyDarkMode(getSavedDarkMode());
      const darkChk = document.getElementById("darkModeCheckbox");
      if (darkChk) {
        darkChk.addEventListener("change", () => {
          applyDarkMode(darkChk.checked);
        });
      }
    });

    (async function init() {
      applyDarkMode(getSavedDarkMode());
      await reloadChannelState(currentChannel, false);
      sendPresenceHeartbeat(false);
      startPresenceLoop();
      startSyncBackupLoop();
      connectRealtimeStream();
    })();
  </script>
</body>
</html>
"""
