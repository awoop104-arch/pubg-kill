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
    ("kill1", "킬내기 1번방", "점수제 매치 #1"),
    ("kill2", "킬내기 2번방", "점수제 매치 #2"),
    ("kill3", "킬내기 3번방", "점수제 매치 #3"),
    ("mefun_ck", "메펀CK방", "메펀 CK 전용"),
    ("mefun_ck2", "킬내기 4번방", "퍼센트 매치 #4"),
    ("mefun_ck3", "킬내기 5번방", "퍼센트 매치 #5"),
    ("mefun_ck4", "킬내기 6번방", "퍼센트 매치 #6"),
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
    "포뇨": "4티어 하",
    "하녜": "4티어 하",
    "가빈": "4티어 하",
    "청진": "4티어 하",
    "로로": "4티어 하",
    "앙": "4티어 하",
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


def default_quick_popup_data():
    return {
        "team_count": 4,
        "teams": [
            {"name": f"TEAM {i + 1}", "members": ["", "", "", ""]}
            for i in range(10)
        ],
        "memo": "",
    }


def normalize_quick_popup_data(raw_qp):
    base = default_quick_popup_data()
    if not isinstance(raw_qp, dict):
        return base

    try:
        cnt = int(raw_qp.get("team_count", 4))
        base["team_count"] = max(2, min(10, cnt))
    except Exception:
        base["team_count"] = 4

    raw_teams = raw_qp.get("teams", [])
    if isinstance(raw_teams, list):
        for i in range(10):
            item = raw_teams[i] if i < len(raw_teams) and isinstance(raw_teams[i], dict) else {}
            name = str(item.get("name") or "").strip() or f"TEAM {i + 1}"
            raw_members = item.get("members", [])
            if not isinstance(raw_members, list):
                raw_members = []
            members = [str(raw_members[s] or "").strip() if s < len(raw_members) else "" for s in range(4)]
            base["teams"][i] = {"name": name, "members": members}

    base["memo"] = str(raw_qp.get("memo") or "")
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
        "team_targets_by_mode": {mode_key: {} for mode_key, _, _ in TEAM_MODES},
        "team_bulpan_by_mode": {mode_key: {} for mode_key, _, _ in TEAM_MODES},
        "rounds_by_mode": {mode_key: {} for mode_key, _, _ in TEAM_MODES},
    }


def normalize_scoreboard_data(raw_sb):
    base = default_scoreboard_data()
    if not isinstance(raw_sb, dict):
        return base

    valid_team_modes = {k for k, _, _ in TEAM_MODES}
    active = str(raw_sb.get("active_team_mode", "solo"))
    if active in valid_team_modes:
        base["active_team_mode"] = active

    base["view_style"] = "table"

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
        "quick_popup": normalize_quick_popup_data(src.get("quick_popup")),
    }


def default_db():
    return {
        "tier_board_initialized": False,
        "tier_board": default_tier_board(),
        "channels": {cid: default_channel_payload() for cid, _, _ in CHANNELS},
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
        legacy["quick_popup"] = raw.get("quick_popup")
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
        "modes_meta": [{"key": k, "label": label, "max_members": max_m} for k, label, max_m in MODES],
        "team_modes_meta": [{"key": k, "label": label, "max_members": max_m} for k, label, max_m in TEAM_MODES],
        "max_rounds": MAX_ROUNDS,
        "tier_groups": [{"group": g, "tiers": sub} for g, sub in TIER_GROUPS],
        "tiers": TIERS,
        "tier_board": shared_tier_board,
        "data": {
            "modes": ch_data["modes"],
            "tier_board": shared_tier_board,
            "scoreboard": ch_data["scoreboard"],
            "team_lottery": ch_data["team_lottery"],
            "quick_popup": ch_data.get("quick_popup") or default_quick_popup_data(),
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
        "quick_popup_save",
        "quick_popup_apply",
    }
    if op in full_edit_ops:
        require_full_edit(request)

    with FILE_LOCK:
        db_obj = load_db()
        ch_data = db_obj["channels"][ch_id]
        sb = normalize_scoreboard_data(ch_data.get("scoreboard"))
        tl = normalize_team_lottery_data(ch_data.get("team_lottery"))
        qp = normalize_quick_popup_data(ch_data.get("quick_popup"))

        if op == "quick_popup_save":
            ch_data["quick_popup"] = normalize_quick_popup_data(d.get("quick_popup") or d)
        elif op == "quick_popup_apply":
            target_mode = str(d.get("mode") or "squad")
            if target_mode not in valid_team_modes:
                raise HTTPException(status_code=400, detail="지원하지 않는 모드입니다.")
            qp_saved = normalize_quick_popup_data(d.get("quick_popup") or qp)
            ch_data["quick_popup"] = qp_saved

            max_m = dict((k, max_m) for k, _, max_m in TEAM_MODES)[target_mode]
            t_cnt = max(2, min(10, int(qp_saved["team_count"])))
            tier_map = {}
            board_obj = normalize_tier_board(db_obj.get("tier_board"), is_initialized=True)
            for t_name, p_list in board_obj.items():
                for p_name in p_list:
                    tier_map[p_name.strip()] = t_name
                    tier_map[p_name.strip().replace(" ", "")] = t_name

            rules = {
                "1티어 최상": (-7.0, 80.0), "1티어 상": (-7.0, 70.0), "1티어 중": (-6.0, 70.0), "1티어 하": (-5.0, 60.0),
                "2티어 최상": (-4.0, 50.0), "2티어 상": (-3.0, 40.0), "2티어 중": (-3.0, 35.0), "2티어 하": (-3.0, 30.0),
                "3티어 최상": (-2.0, 35.0), "3티어 상": (-2.0, 30.0), "3티어 중": (-2.0, 25.0), "3티어 하": (-2.0, 20.0),
                "4티어 최상": (-1.0, 20.0), "4티어 상": (-1.0, 15.0), "4티어 중": (-1.0, 10.0), "4티어 하": (-1.0, 5.0),
            }

            existing_teams = ch_data["modes"].get(target_mode, {}).get("teams", [])
            built_teams = []
            for idx in range(t_cnt):
                q_team = qp_saved["teams"][idx]
                prev_t = existing_teams[idx] if idx < len(existing_teams) and isinstance(existing_teams[idx], dict) else {}
                prev_members = prev_t.get("members", []) if isinstance(prev_t.get("members"), list) else []
                members_out = []
                for s in range(max_m):
                    m_name = str(q_team["members"][s] if s < len(q_team["members"]) else "").strip()
                    matched_tier = tier_map.get(m_name) or tier_map.get(m_name.replace(" ", "")) or ""
                    rule = rules.get(matched_tier)
                    prev_m = prev_members[s] if s < len(prev_members) and isinstance(prev_members[s], dict) else {}
                    members_out.append({
                        "slot": s + 1,
                        "name": m_name,
                        "tier": matched_tier or str(prev_m.get("tier") or ""),
                        "penalty": rule[0] if rule else float(prev_m.get("penalty") or 0),
                        "handicap": float(prev_m.get("handicap") or 0),
                        "personal_target": rule[1] if rule else float(prev_m.get("personal_target") or 0),
                    })
                built_teams.append(normalize_team_obj({
                    "name": q_team["name"] or f"TEAM {idx + 1}",
                    "summary": prev_t.get("summary") or "",
                    "completed": bool(prev_t.get("completed", False)),
                    "completed_summary": prev_t.get("completed_summary"),
                    "members": members_out,
                }, idx))

            ch_data["modes"][target_mode] = {"team_count": t_cnt, "teams": built_teams}

        elif op == "sb_map_name":
            mode = str(d.get("mode") or sb.get("active_team_mode") or "solo")
            if mode not in valid_team_modes:
                raise HTTPException(status_code=400, detail="지원하지 않는 모드입니다.")
            entry = ensure_round_entry(sb["rounds_by_mode"][mode], int(d.get("t_idx", 0)), int(d.get("r_num", 1)))
            entry["map_name"] = str(d.get("value") or "").strip()
            ch_data["scoreboard"] = sb

        elif op == "sb_kill":
            mode = str(d.get("mode") or sb.get("active_team_mode") or "solo")
            if mode not in valid_team_modes:
                raise HTTPException(status_code=400, detail="지원하지 않는 모드입니다.")
            entry = ensure_round_entry(sb["rounds_by_mode"][mode], int(d.get("t_idx", 0)), int(d.get("r_num", 1)))
            set_list_index(entry["kills"], int(d.get("s_idx", 0)), d.get("value", ""), "")
            ch_data["scoreboard"] = sb

        elif op == "sb_death":
            mode = str(d.get("mode") or sb.get("active_team_mode") or "solo")
            if mode not in valid_team_modes:
                raise HTTPException(status_code=400, detail="지원하지 않는 모드입니다.")
            entry = ensure_round_entry(sb["rounds_by_mode"][mode], int(d.get("t_idx", 0)), int(d.get("r_num", 1)))
            set_list_index(entry["deaths"], int(d.get("s_idx", 0)), bool(d.get("checked", False)), False)
            ch_data["scoreboard"] = sb

        elif op == "sb_map":
            mode = str(d.get("mode") or sb.get("active_team_mode") or "solo")
            if mode not in valid_team_modes:
                raise HTTPException(status_code=400, detail="지원하지 않는 모드입니다.")
            entry = ensure_round_entry(sb["rounds_by_mode"][mode], int(d.get("t_idx", 0)), int(d.get("r_num", 1)))
            field = str(d.get("field") or "")
            if field == "big_map":
                entry["big_map"] = bool(d.get("checked", False))
            elif field == "small_map":
                entry["small_map"] = bool(d.get("checked", False))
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
            sb["view_style"] = "table"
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
                    "slot": len(members) + 1, "name": "", "tier": "",
                    "penalty": 0, "handicap": 0, "personal_target": 0,
                })
            if not isinstance(members[s_idx], dict):
                members[s_idx] = {
                    "slot": s_idx + 1, "name": "", "tier": "",
                    "penalty": 0, "handicap": 0, "personal_target": 0,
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
            valid_names = {s.strip() for s in tl["inputs"][tier_key].replace(",", "\n").splitlines() if s.strip()}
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
            "quick_popup": ch_data.get("quick_popup") or default_quick_popup_data(),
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
        ch_data["modes"][mode_key] = {"team_count": count, "teams": norm_teams}
        save_db(db_obj)
        version = STATE_VERSION
        ch_data = db_obj["channels"][ch_id]
        shared_tier_board = db_obj["tier_board"]
    return {
        "ok": True, "version": version, "mode": mode_key,
        "data": {
            "modes": ch_data["modes"], "tier_board": shared_tier_board,
            "scoreboard": ch_data["scoreboard"], "team_lottery": ch_data["team_lottery"],
            "quick_popup": ch_data.get("quick_popup") or default_quick_popup_data(),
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
        "ok": True, "version": version, "mode": mode_key,
        "data": {
            "modes": ch_data["modes"], "tier_board": shared_tier_board,
            "scoreboard": ch_data["scoreboard"], "team_lottery": ch_data["team_lottery"],
            "quick_popup": ch_data.get("quick_popup") or default_quick_popup_data(),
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
        "ok": True, "version": version, "tier_board": shared_tier_board,
        "data": {
            "modes": ch_data["modes"], "tier_board": shared_tier_board,
            "scoreboard": ch_data["scoreboard"], "team_lottery": ch_data["team_lottery"],
            "quick_popup": ch_data.get("quick_popup") or default_quick_popup_data(),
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
        "ok": True, "version": version, "tier_board": shared_tier_board,
        "data": {
            "modes": ch_data["modes"], "tier_board": shared_tier_board,
            "scoreboard": ch_data["scoreboard"], "team_lottery": ch_data["team_lottery"],
            "quick_popup": ch_data.get("quick_popup") or default_quick_popup_data(),
        },
    }


@app.put("/api/team-lottery")
def update_team_lottery(payload: TeamLotteryPayload, request: Request, channel: str = "kill1"):
    ch_id = channel if channel in VALID_CHANNELS else "kill1"
    with FILE_LOCK:
        db_obj = load_db()
        ch_data = db_obj["channels"][ch_id]
        ch_data["team_lottery"] = normalize_team_lottery_data({
            "inputs": payload.inputs, "drawn": payload.drawn,
            "slots": payload.slots, "next_team_idx": payload.next_team_idx,
        })
        save_db(db_obj)
        version = STATE_VERSION
        ch_data = db_obj["channels"][ch_id]
        shared_tier_board = db_obj["tier_board"]
    return {
        "ok": True, "version": version,
        "data": {
            "modes": ch_data["modes"], "tier_board": shared_tier_board,
            "scoreboard": ch_data["scoreboard"], "team_lottery": ch_data["team_lottery"],
            "quick_popup": ch_data.get("quick_popup") or default_quick_popup_data(),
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
            "view_style": "table",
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
        "ok": True, "version": version,
        "data": {
            "modes": ch_data["modes"], "tier_board": shared_tier_board,
            "scoreboard": ch_data["scoreboard"], "team_lottery": ch_data["team_lottery"],
            "quick_popup": ch_data.get("quick_popup") or default_quick_popup_data(),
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
        "ok": True, "version": version,
        "data": {
            "modes": ch_data["modes"], "tier_board": shared_tier_board,
            "scoreboard": ch_data["scoreboard"], "team_lottery": ch_data["team_lottery"],
            "quick_popup": ch_data.get("quick_popup") or default_quick_popup_data(),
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
                            "quick_popup": ch_data.get("quick_popup") or default_quick_popup_data(),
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
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


HTML_PAGE = r"""<!DOCTYPE html>
<html lang="ko">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>PUBG SKL</title>
  <style>
    :root {
      --bg-page: #f3f5f8; --bg-card: #ffffff; --bg-subtle: #f8fafc; --bg-muted: #fcfcfd;
      --bg-input: #ffffff; --bg-btn: #f8fafc; --bg-btn-hover: #eef2f6; --bg-tab-active: #1e293b;
      --bg-thead: #1e293b; --bg-thead-sticky: #0f172a; --text-main: #1e242b; --text-strong: #0f172a;
      --text-muted: #475569; --text-soft: #334155; --border-main: #e2e8f0; --border-strong: #cbd5e1;
      --border-soft: #f1f5f9; --pill-bg: #e2e8f0; --pill-text: #0f172a; --accent-teal: #0f766e;
      --accent-teal-bg: #f0fdfa; --accent-teal-border: #99f6e4; --danger-text: #b91c1c;
      --danger-border: #fca5a5; --shadow-card: 0 1px 2px rgba(15, 23, 42, 0.04);
    }
    body.dark-mode {
      --bg-page: #0b111b; --bg-card: #131c2b; --bg-subtle: #182336; --bg-muted: #151f30;
      --bg-input: #0e1624; --bg-btn: #1c293e; --bg-btn-hover: #253652; --bg-tab-active: #3b82f6;
      --bg-thead: #0d1421; --bg-thead-sticky: #090e18; --text-main: #e2e8f0; --text-strong: #f8fafc;
      --text-muted: #94a3b8; --text-soft: #cbd5e1; --border-main: #25344d; --border-strong: #334666;
      --border-soft: #1e2b42; --pill-bg: #1e2c42; --pill-text: #e2e8f0; --accent-teal: #2dd4bf;
      --accent-teal-bg: #0f292b; --accent-teal-border: #134e4a; --danger-text: #fca5a5;
      --danger-border: #7f1d1d; --shadow-card: 0 1px 3px rgba(0, 0, 0, 0.35);
    }
    * { box-sizing: border-box; }
    body { margin: 0; font-family: "맑은 고딕", Malgun Gothic, sans-serif; background: var(--bg-page); color: var(--text-main); }
    .wrap { max-width: 1380px; margin: 0 auto; padding: 16px 14px 44px; }
    body.mode-scoreboard .wrap { max-width: none; width: 100%; margin: 0; padding: 6px 6px 24px 4px; }
    header { display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 10px; margin-bottom: 12px; }
    .title-area { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }
    h1 { margin: 0; font-size: 22px; font-weight: 800; color: var(--text-strong); }
    .channel-pill { padding: 4px 10px; border-radius: 999px; background: var(--pill-bg); color: var(--pill-text); font-size: 12px; font-weight: 800; }
    .dark-toggle-label { display: inline-flex; align-items: center; gap: 5px; padding: 5px 10px; border-radius: 999px; background: var(--bg-card); border: 1px solid var(--border-strong); font-size: 12px; font-weight: 700; cursor: pointer; }
    .tabs { display: flex; gap: 6px; flex-wrap: wrap; }
    .tab-btn { padding: 7px 14px; border: 1px solid var(--border-strong); background: var(--bg-card); color: var(--text-soft); border-radius: 8px; font-size: 13px; font-weight: 700; cursor: pointer; }
    .tab-btn.active { background: var(--bg-tab-active); color: #fff; border-color: var(--bg-tab-active); }
    .submode-pills { display: inline-flex; gap: 5px; flex-wrap: wrap; }
    .pill-btn { padding: 4px 10px; border: 1px solid var(--border-strong); background: var(--bg-card); color: var(--text-soft); border-radius: 999px; font-size: 12px; font-weight: 700; cursor: pointer; }
    .pill-btn.active { background: #0f766e; color: #fff; border-color: #0f766e; }
    .pct-opt-group { display: inline-flex; align-items: center; gap: 8px; padding: 3px 8px; border: 1px solid var(--border-strong); border-radius: 999px; background: var(--bg-subtle); }
    .pct-chk-label { display: inline-flex; align-items: center; gap: 3px; font-size: 11.5px; font-weight: 700; cursor: pointer; }
    .target-inline, .team-target-inline { display: inline-flex; align-items: center; gap: 4px; font-size: 11.5px; font-weight: 700; color: var(--text-strong); }
    .target-input { width: 64px !important; padding: 3px 5px !important; font-size: 11.5px !important; text-align: center; }
    .bulpan-input { width: 54px !important; padding: 3px 5px !important; font-size: 11.5px !important; text-align: center; }
    .pts-input { width: 56px !important; padding: 4px 5px !important; font-size: 12px !important; text-align: center; }
    .info-text { font-size: 12.5px; color: var(--text-muted); }
    .card { background: var(--bg-card); border: 1px solid var(--border-main); border-radius: 12px; padding: 12px 14px; margin-bottom: 12px; box-shadow: var(--shadow-card); }
    .auth-row, .settings-row { display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 10px; }
    .auth-left, .settings-left, .settings-actions { display: flex; flex-wrap: wrap; align-items: center; gap: 8px; }
    .lock-badge { font-size: 12px; font-weight: 700; padding: 4px 10px; border-radius: 999px; }
    .lock-badge.locked { color: #991b1b; background: #fef2f2; border: 1px solid #fecaca; }
    .lock-badge.unlocked { color: #1d4ed8; background: #eff6ff; border: 1px solid #bfdbfe; }
    input, select, textarea { padding: 6px 8px; border: 1px solid var(--border-strong); border-radius: 7px; font-size: 13px; background: var(--bg-input); color: var(--text-strong); }
    button { padding: 6px 12px; border-radius: 8px; border: 1px solid var(--border-strong); background: var(--bg-btn); color: var(--text-strong); font-size: 12.5px; font-weight: 600; cursor: pointer; }
    button.primary { background: var(--bg-tab-active); color: #fff; border-color: var(--bg-tab-active); }
    button.danger { background: var(--bg-card); border-color: var(--danger-border); color: var(--danger-text); }
    .mini-reset-btn { padding: 3px 8px; font-size: 11px; border-radius: 6px; }
    .live-badge { display: inline-flex; align-items: center; gap: 6px; font-size: 11.5px; font-weight: 600; color: var(--accent-teal); background: var(--accent-teal-bg); border: 1px solid var(--accent-teal-border); padding: 3px 9px; border-radius: 999px; }
    .live-dot { width: 7px; height: 7px; border-radius: 50%; background: #14b8a6; }

    .sb-summary-grid { display: flex; flex-wrap: wrap; gap: 6px; margin-bottom: 8px; width: 100%; }
    .sb-mini-card { background: var(--bg-card); border: 1px solid var(--border-main); border-radius: 8px; padding: 6px 9px; display: flex; align-items: center; justify-content: space-between; gap: 6px; min-width: 175px; }
    .sb-mini-name { font-size: 12px; font-weight: 800; color: var(--text-strong); }
    .sb-mini-score { font-size: 11.5px; font-weight: 800; color: var(--accent-teal); }
    .sb-section-shell { display: flex; flex-direction: column; width: 100%; }
    .sb-team-row { display: flex; align-items: flex-start; gap: 10px; margin-bottom: 10px; width: 100%; }
    .sb-team-card { background: var(--bg-card); border: 1px solid var(--border-main); border-radius: 9px; overflow: hidden; flex: 0 0 auto; width: max-content; max-width: calc(100% - 310px); }
    .sb-team-board-side { flex: 0 0 296px; width: 296px; position: sticky; top: 6px; }
    .sb-team-top { display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 6px; padding: 6px 10px; background: var(--bg-subtle); border-bottom: 1px solid var(--border-main); }
    .sb-team-title-wrap { display: flex; align-items: center; gap: 6px; flex-wrap: wrap; }
    .sb-team-title { font-size: 12.5px; font-weight: 800; color: var(--text-strong); }
    .sb-team-totals { display: flex; align-items: center; gap: 7px; font-size: 11px; font-weight: 700; color: var(--accent-teal); white-space: nowrap; }
    .sb-table-wrap { overflow-x: auto; max-height: 390px; }
    table.sb-table { width: 100%; border-collapse: collapse; font-size: 11px; }
    table.sb-table th, table.sb-table td { border: 1px solid var(--border-main); padding: 2.5px 3px; text-align: center; white-space: nowrap; }
    table.sb-table thead th { position: sticky; top: 0; background: var(--bg-thead); color: #fff; font-size: 10.5px; }
    .kill-input { width: 38px !important; padding: 2px 3px !important; font-size: 11px !important; text-align: center; }
    .map-name-input { width: 40px !important; padding: 2px !important; font-size: 10px !important; text-align: center; }
    .round-sum-cell { font-weight: 800; background: var(--bg-subtle); min-width: 40px; }

    .board-fixed-light { background: #ffffff !important; color: #111111 !important; border: 2px solid #111111 !important; box-shadow: 0 2px 6px rgba(0,0,0,0.14); }
    .mefun-ck-shell { width: 100%; max-width: 292px; }
    .mefun-ck-grid { display: grid; grid-template-columns: 122px 1fr; }
    .mefun-ck-left { display: flex; flex-direction: column; border-right: 2px solid #111111; background: #fff; }
    .mefun-ck-goal-top { padding: 5px 4px; text-align: center; border-bottom: 2px solid #111111; background: var(--team-accent-bg, #f8d7dc); }
    .mefun-ck-small-lbl { font-size: 11px; font-weight: 800; color: #222; }
    .mefun-ck-big-val { font-size: 15px; font-weight: 900; color: #111; margin-top: 2px; white-space: nowrap; }
    .mefun-ck-left-body { flex: 1; display: flex; flex-direction: column; justify-content: space-between; padding: 5px 4px; gap: 5px; }
    .mefun-ck-members { display: flex; flex-direction: column; gap: 3.5px; }
    .mefun-ck-member-row { display: flex; justify-content: space-between; gap: 3px; font-size: 11.5px; font-weight: 800; color: #111; white-space: nowrap; }
    .mefun-ck-bonus-foot { display: flex; justify-content: space-between; align-items: center; gap: 4px; padding: 4px; margin: 0 -4px -5px -4px; border-top: 2px solid #111111; background: var(--team-accent-bg, #f8d7dc); font-size: 11px; font-weight: 900; white-space: nowrap; }
    .mefun-ck-right { display: flex; flex-direction: column; background: #fff; }
    .mefun-ck-right-top { display: grid; grid-template-columns: 1fr 1fr; border-bottom: 2px solid #111111; background: var(--team-accent-bg, #f8d7dc); }
    .mefun-ck-stat-cell { padding: 5px 3px; text-align: center; }
    .mefun-ck-stat-cell + .mefun-ck-stat-cell { border-left: 1.5px dashed #111; }
    .mefun-ck-rivals { flex: 1; display: flex; flex-direction: column; padding: 4px; gap: 3px; }
    .mefun-ck-rival-row { display: flex; align-items: center; justify-content: space-between; gap: 3px; padding: 3px 4px; border-radius: 4px; background: #f8fafc; font-size: 11px; font-weight: 800; }
    .mefun-ck-rival-row.is-my-team { background: var(--team-accent-bg, #f8d7dc); border: 1px solid #111; }
    .mefun-ck-rival-left { display: flex; align-items: center; gap: 3px; overflow: hidden; }
    .mefun-ck-rival-pct { font-weight: 900; font-size: 11px; }
    .mefun-ck-fire-svg { width: 13px; height: 13px; vertical-align: -2px; display: inline-block; }

    .lobby-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(240px, 1fr)); gap: 12px; }
    .lobby-card { background: var(--bg-card); border: 1px solid var(--border-strong); border-radius: 12px; padding: 16px; cursor: pointer; }
    .qp-backdrop { position: fixed; inset: 0; background: rgba(2,6,23,0.68); z-index: 9999; display: none; align-items: center; justify-content: center; padding: 14px; }
    .qp-backdrop.is-open { display: flex; }
    .qp-modal { width: 100%; max-width: 1120px; max-height: 92vh; background: var(--bg-card); border-radius: 14px; overflow: hidden; display: flex; flex-direction: column; }
    .qp-header, .qp-footer { padding: 12px 16px; background: var(--bg-subtle); display: flex; justify-content: space-between; align-items: center; }
    .qp-body { padding: 14px 16px; overflow-y: auto; }
  </style>
</head>
<body>
  <div class="wrap">
    <header>
      <div class="title-area">
        <h1>PUBG SKL</h1>
        <span class="channel-pill" id="activeChannelBadge">채널 선택</span>
        <label class="dark-toggle-label"><input type="checkbox" id="darkModeCheckbox" /><span>다크 모드</span></label>
        <button type="button" id="backLobbyBtn" onclick="openLobbyView()" style="display:none;">채널 선택</button>
        <button type="button" id="openQuickPopupBtn" onclick="openQuickPopup(true)" style="display:none;">빠른 팀 세팅</button>
        <div class="tabs" id="modeTabs" style="display:none;"></div>
      </div>
      <div class="info-text" id="modeInfo"></div>
    </header>
    <div class="card"><div class="auth-row"><div class="auth-left" id="authControls"></div><div class="info-text">비로그인: 점수판/딜 수정 가능 · 로그인: 전체 편집 가능</div></div></div>
    <div class="card" id="settingsCard" style="display:none;">
      <div class="settings-row">
        <div class="settings-left" id="modeSettingsLeft"></div>
        <div class="settings-actions">
          <span class="live-badge"><span class="live-dot"></span><span id="saveStatus">실시간 동기화 중</span></span>
          <button class="danger" id="resetBtn" onclick="resetCurrentView()">초기화</button>
        </div>
      </div>
    </div>
    <div id="mainContent"></div>
  </div>

  <div class="qp-backdrop" id="quickPopupBackdrop" onclick="closeQuickPopup()">
    <div class="qp-modal" onclick="event.stopPropagation()">
      <div class="qp-header"><strong id="qpChannelTitle">빠른 팀 세팅</strong><button type="button" onclick="closeQuickPopup()">닫기 ×</button></div>
      <div class="qp-body" id="qpBody"></div>
      <div class="qp-footer">
        <div style="display:flex; gap:8px;">
          <button type="button" onclick="applyQuickPopupToMode('solo')">솔로적용</button>
          <button type="button" onclick="applyQuickPopupToMode('duo')">듀오적용</button>
          <button type="button" class="primary" onclick="applyQuickPopupToMode('squad')">스쿼드적용</button>
        </div>
      </div>
    </div>
  </div>

  <script>
    const CLIENT_STORAGE_KEY = "pubg_kill_match_client_id";
    const TOKEN_STORAGE_KEY = "pubg_kill_match_edit_token";
    const DARK_MODE_STORAGE_KEY = "pubg_kill_match_dark_mode";
    const CHANNEL_LABELS = {
      kill1: "킬내기 1번방", kill2: "킬내기 2번방", kill3: "킬내기 3번방",
      mefun_ck: "메펀CK방", mefun_ck2: "킬내기 4번방", mefun_ck3: "킬내기 5번방", mefun_ck4: "킬내기 6번방"
    };
    const MEFUN_CK_CHANNEL_IDS = new Set(["mefun_ck", "mefun_ck2", "mefun_ck3", "mefun_ck4"]);
    const BULPAN_CHANNEL_IDS = new Set(["mefun_ck"]);
    const TEAM_BOARD_PALETTE = ["#f8d7dc","#cfe8ff","#d5f5e3","#fff0b8","#e8dcff","#ffe0c2","#d7f2ec","#ffd9eb","#dce6ff","#f2e8cf"];

    const teamDealState = window.teamDealState || (window.teamDealState = {});
    const FIRE_ICON_HTML = `<svg class="mefun-ck-fire-svg" viewBox="0 0 24 24" aria-label="불판"><path fill="#ef4444" d="M13.5 2c.3 3.2-1.8 5.2-3.4 6.9-1.4 1.5-2.1 2.9-2.1 4.8 0 2.5 1.8 4.3 4 4.3 2.3 0 4-1.8 4-4.3 0-1.4-.5-2.7-1.3-3.9 2.8 1.2 4.5 3.9 4.5 7 0 4.4-3.6 7.4-8.2 7.4-4.8 0-8.8-3.6-8.8-8.6C4 9.5 8.8 5.2 13.5 2z"/></svg>`;

    function isMefunCkChannel(chId) { return MEFUN_CK_CHANNEL_IDS.has(chId); }
    function hasBulpanFeature(chId) { return BULPAN_CHANNEL_IDS.has(chId); }
    function getTeamAccentColor(tIdx) { return TEAM_BOARD_PALETTE[Math.max(0, parseInt(tIdx, 10) || 0) % TEAM_BOARD_PALETTE.length]; }
    function getDealKey(chId, modeKey, tIdx) { return `${chId}:${modeKey}:${tIdx}`; }

    function getRankBadge(rank, totalTeams) {
      if (totalTeams <= 1) return "👑";
      if (rank === 1) return "🥇";
      if (rank === 2) return "🥈";
      if (rank === 3) return "🥉";
      if (rank === totalTeams) return "🚽";
      return `${rank}.`;
    }

    function getDealMetrics(chId, modeKey, tIdx, maxMembers) {
      const saved = teamDealState[getDealKey(chId, modeKey, tIdx)] || { members: [], base: 0 };
      const memberDeals = Array.from({ length: maxMembers }, (_, i) => Math.max(0, Number(saved.members?.[i]) || 0));
      const baseDeal = Math.max(0, Number(saved.base) || 0);
      const sumMemberDeals = memberDeals.reduce((a, b) => a + b, 0);
      const dealDiff = sumMemberDeals - baseDeal;
      const dealBonusKills = dealDiff > 0 ? Math.floor(dealDiff / 100) : 0;
      return { memberDeals, baseDeal, sumMemberDeals, dealDiff, dealBonusKills };
    }

    function escapeHtml(str) {
      return String(str ?? "").replace(/&/g,"&amp;").replace(/</g,"&lt;").replace(/>/g,"&gt;").replace(/"/g,"&quot;").replace(/'/g,"&#39;");
    }
    function formatNumberDisplay(val) {
      const num = Number(val) || 0;
      return Math.abs(num - Math.round(num)) < 1e-9 ? String(Math.round(num)) : num.toFixed(1).replace(/\.0$/, "");
    }
    function formatPctDisplay(num, den) {
      return (Number(den) || 0) <= 0 ? "0.0%" : `${((Number(num) / Number(den)) * 100).toFixed(1)}%`;
    }
    function parseDecimalInput(v) { const n = parseFloat(String(v ?? "").trim()); return Number.isNaN(n) ? 0 : n; }

    const clientId = (() => {
      try { return localStorage.getItem(CLIENT_STORAGE_KEY) || (localStorage.setItem(CLIENT_STORAGE_KEY, crypto.randomUUID ? crypto.randomUUID() : String(Date.now())), localStorage.getItem(CLIENT_STORAGE_KEY)); }
      catch (e) { return "temp_" + Date.now(); }
    })();
    let editToken = (() => { try { return localStorage.getItem(TOKEN_STORAGE_KEY) || ""; } catch (e) { return ""; } })();
    let state = null, currentChannel = "kill1", inLobby = true, currentMode = "scoreboard", localVersion = 0, fullEdit = false, eventSource = null, saveTimer = null, isSaving = false, pendingPatchQueue = [];

    function authHeaders(extra = {}) { return Object.assign({ "X-Client-Id": clientId }, editToken ? { "X-Edit-Token": editToken } : {}, extra); }

    function queueItemPatch(op, data = {}, delay = 120) {
      pendingPatchQueue.push({ op, data });
      if (saveTimer) clearTimeout(saveTimer);
      saveTimer = setTimeout(flushPatchQueue, delay);
    }

    async function flushPatchQueue() {
      if (isSaving || !pendingPatchQueue.length) return;
      isSaving = true;
      const batch = pendingPatchQueue.splice(0, pendingPatchQueue.length);
      try {
        for (const item of batch) {
          const res = await fetch(`/api/patch?channel=${encodeURIComponent(currentChannel)}`, {
            method: "POST",
            headers: authHeaders({ "Content-Type": "application/json" }),
            body: JSON.stringify(item)
          });
          if (res.ok) {
            const r = await res.json();
            localVersion = Math.max(localVersion, r.version || 0);
          }
        }
        const el = document.getElementById("saveStatus");
        if (el) el.textContent = "실시간 저장 완료";
      } finally {
        isSaving = false;
        if (pendingPatchQueue.length) flushPatchQueue();
      }
    }

    function applyDarkMode(enabled) {
      document.body.classList.toggle("dark-mode", Boolean(enabled));
      const chk = document.getElementById("darkModeCheckbox");
      if (chk) chk.checked = Boolean(enabled);
      try { localStorage.setItem(DARK_MODE_STORAGE_KEY, enabled ? "1" : "0"); } catch (e) {}
    }

    function renderAuthBar() {
      const el = document.getElementById("authControls");
      el.innerHTML = fullEdit
        ? `<span class="lock-badge unlocked">로그인됨</span><button type="button" onclick="lockEditor()">로그아웃</button>`
        : `<span class="lock-badge locked">비로그인</span><input type="password" id="pinInput" placeholder="PIN" /><button type="button" class="primary" onclick="unlockEditor()">로그인</button>`;
    }

    async function unlockEditor() {
      const pin = document.getElementById("pinInput")?.value || "";
      const res = await fetch("/api/auth/unlock", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ pin }) });
      if (!res.ok) return alert("PIN이 올바르지 않습니다.");
      const d = await res.json();
      editToken = d.edit_token || "";
      try { localStorage.setItem(TOKEN_STORAGE_KEY, editToken); } catch (e) {}
      await reloadChannelState(currentChannel);
    }

    async function lockEditor() {
      editToken = "";
      try { localStorage.removeItem(TOKEN_STORAGE_KEY); } catch (e) {}
      await reloadChannelState(currentChannel);
    }

    function openLobbyView() { inLobby = true; syncShellVisibility(); renderLobby(); }
    async function selectChannel(chId) { inLobby = false; currentChannel = chId; syncShellVisibility(); await reloadChannelState(chId); connectRealtimeStream(); }

    function syncShellVisibility() {
      document.getElementById("activeChannelBadge").textContent = inLobby ? "채널 선택" : (CHANNEL_LABELS[currentChannel] || currentChannel);
      document.getElementById("backLobbyBtn").style.display = inLobby ? "none" : "inline-block";
      document.getElementById("openQuickPopupBtn").style.display = (!inLobby && fullEdit) ? "inline-block" : "none";
      document.getElementById("modeTabs").style.display = inLobby ? "none" : "flex";
      document.getElementById("settingsCard").style.display = inLobby ? "none" : "block";
      document.body.classList.toggle("mode-scoreboard", !inLobby && currentMode === "scoreboard");
    }

    function renderLobby() {
      const list = state?.channels_meta || [];
      document.getElementById("mainContent").innerHTML = `<div class="card"><div class="lobby-grid">${list.map(ch => `<div class="lobby-card" onclick="selectChannel('${ch.id}')"><strong>${escapeHtml(ch.label)}</strong><div class="info-text">${escapeHtml(ch.desc || "")} · 인원 ${ch.viewer_count || 0}</div></div>`).join("")}</div></div>`;
    }

    function getScoreboardData() { return state.data.scoreboard; }
    function getModeData(modeKey) { return state.data.modes[modeKey] || { team_count: 2, teams: [] }; }
    function getTeamTargetScore(sb, modeKey, tIdx) { return parseInt(sb.team_targets_by_mode?.[modeKey]?.[`t${tIdx}`] || sb.target_score || 300, 10) || 300; }
    function getTeamBulpanCount(sb, modeKey, tIdx) { return parseInt(sb.team_bulpan_by_mode?.[modeKey]?.[`t${tIdx}`] || 0, 10) || 0; }

    function computeTeamScoreboardStats(sb, modeKey, tIdx, maxMembers) {
      const savedTeam = getModeData(modeKey).teams?.[tIdx] || {};
      const teamName = (savedTeam.name || "").trim() || `TEAM ${tIdx + 1}`;
      const slots = Array.from({ length: maxMembers }, (_, s) => {
        const sm = savedTeam.members?.[s] || {};
        return { name: (sm.name || "").trim() || `멤버 ${s + 1}`, penalty: parseFloat(sm.penalty) || 0, handicap: parseFloat(sm.handicap) || 0, personalTarget: Math.max(0, parseFloat(sm.personal_target) || 0) };
      });
      const tMap = sb.rounds_by_mode?.[modeKey]?.[`t${tIdx}`] || {};
      const showMapBonus = isMefunCkChannel(currentChannel);
      const bigPts = showMapBonus ? (parseInt(sb.big_map_points, 10) || 0) : 0;
      const smallPts = showMapBonus ? (parseInt(sb.small_map_points, 10) || 0) : 0;

      const perMemberKills = Array(maxMembers).fill(0);
      const perMemberPenalty = Array(maxMembers).fill(0);
      const perMemberNet = Array(maxMembers).fill(0);
      let totalKills = 0, totalPenalty = 0, totalMapBonus = 0, totalHandicap = slots.reduce((a, b) => a + b.handicap, 0);

      for (let r = 1; r <= state.max_rounds; r++) {
        const entry = tMap[`r${r}`] || {};
        const killsArr = Array.isArray(entry.kills) ? entry.kills : [];
        const deathsArr = Array.isArray(entry.deaths) ? entry.deaths : [];
        let rKills = 0, rPen = 0;
        for (let s = 0; s < maxMembers; s++) {
          const kVal = parseDecimalInput(killsArr[s]);
          const penUnit = Math.abs(slots[s].penalty || 0);
          const penVal = deathsArr[s] ? penUnit : 0;
          perMemberKills[s] += kVal;
          perMemberPenalty[s] += penVal;
          rKills += kVal;
          rPen += penVal;
        }
        const mapBonus = (showMapBonus && entry.big_map ? bigPts : 0) + (showMapBonus && entry.small_map ? smallPts : 0);
        totalKills += rKills; totalPenalty += rPen; totalMapBonus += mapBonus;
      }
      for (let s = 0; s < maxMembers; s++) perMemberNet[s] = perMemberKills[s] - perMemberPenalty[s];

      const bulpanCount = hasBulpanFeature(currentChannel) ? getTeamBulpanCount(sb, modeKey, tIdx) : 0;
      const deal = getDealMetrics(currentChannel, modeKey, tIdx, maxMembers);
      const netScore = totalKills - totalPenalty + totalMapBonus + totalHandicap + bulpanCount + deal.dealBonusKills;
      const targetScore = getTeamTargetScore(sb, modeKey, tIdx);
      return {
        tIdx, teamName, slots, perMemberKills, perMemberPenalty, perMemberNet,
        totalKills, totalPenalty, totalMapBonus, bulpanCount, netScore, targetScore,
        pctNum: targetScore > 0 ? (netScore / targetScore) * 100 : 0,
        ...deal
      };
    }

    function buildSingleTeamBoardHtml(stats, allStats, showTeamPct, showPersonalPct) {
      const accentColor = getTeamAccentColor(stats.tIdx);
      const pctText = formatPctDisplay(stats.netScore, stats.targetScore);
      const sortedAll = [...allStats].sort((a, b) => (b.pctNum !== a.pctNum ? b.pctNum - a.pctNum : b.netScore - a.netScore));
      const myRank = sortedAll.findIndex(x => x.tIdx === stats.tIdx) + 1;
      const showBulpan = hasBulpanFeature(currentChannel);
      const showMapBonus = isMefunCkChannel(currentChannel);

      const memberRowsHtml = stats.slots.map((slot, sIdx) => {
        const netVal = stats.perMemberNet[sIdx] || 0;
        const killVal = stats.perMemberKills[sIdx] || 0;
        const penVal = stats.perMemberPenalty[sIdx] || 0;
        const pPct = (showPersonalPct && slot.personalTarget > 0) ? ` (${formatPctDisplay(netVal, slot.personalTarget)})` : "";
        return `<div class="mefun-ck-member-row"><span class="mefun-ck-member-name">${escapeHtml(slot.name)}</span><span>${formatNumberDisplay(netVal)} (${formatNumberDisplay(killVal)} - ${formatNumberDisplay(penVal)})${escapeHtml(pPct)}</span></div>`;
      }).join("");

      const rivalsHtml = sortedAll.map((item, idx) => {
        const badge = getRankBadge(idx + 1, sortedAll.length);
        return `<div class="mefun-ck-rival-row ${item.tIdx === stats.tIdx ? "is-my-team" : ""}"><div class="mefun-ck-rival-left"><span>${badge}</span><span class="mefun-ck-rival-name">${escapeHtml(item.teamName)}</span></div><span class="mefun-ck-rival-pct">${showTeamPct ? escapeHtml(formatPctDisplay(item.netScore, item.targetScore)) : `${formatNumberDisplay(item.netScore)}점`}</span></div>`;
      }).join("");

      const bonusParts = [];
      if (showMapBonus) bonusParts.push(`<span>🍗 +${formatNumberDisplay(stats.totalMapBonus)}</span>`);
      if (stats.dealBonusKills > 0) bonusParts.push(`<span>⭐ +${formatNumberDisplay(stats.dealBonusKills)}</span>`);
      if (showBulpan) bonusParts.push(`<span>${FIRE_ICON_HTML} ${stats.bulpanCount}</span>`);

      return `
        <div class="mefun-ck-shell board-fixed-light" style="--team-accent-bg:${accentColor};">
          <div class="mefun-ck-grid">
            <div class="mefun-ck-left">
              <div class="mefun-ck-goal-top"><div class="mefun-ck-small-lbl">목표점수</div><div class="mefun-ck-big-val">${formatNumberDisplay(stats.targetScore)}</div></div>
              <div class="mefun-ck-left-body">
                <div class="mefun-ck-members">${memberRowsHtml}</div>
                ${bonusParts.length ? `<div class="mefun-ck-bonus-foot">${bonusParts.join("")}</div>` : ""}
              </div>
            </div>
            <div class="mefun-ck-right">
              <div class="mefun-ck-right-top">
                <div class="mefun-ck-stat-cell"><div class="mefun-ck-small-lbl">총합</div><div class="mefun-ck-big-val">${formatNumberDisplay(stats.netScore)}점</div></div>
                <div class="mefun-ck-stat-cell"><div class="mefun-ck-small-lbl">${showTeamPct ? "달성률" : "순위"}</div><div class="mefun-ck-big-val">${showTeamPct ? escapeHtml(pctText) : `${myRank}위`}</div></div>
              </div>
              <div class="mefun-ck-rivals">${rivalsHtml}</div>
            </div>
          </div>
        </div>
      `;
    }

    function renderTabs() {
      const tabs = document.getElementById("modeTabs");
      tabs.innerHTML = "";
      (state.modes_meta || []).forEach(m => {
        const b = document.createElement("button");
        b.className = "tab-btn" + (m.key === currentMode ? " active" : "");
        b.textContent = m.label;
        b.onclick = () => { currentMode = m.key; syncShellVisibility(); renderSettingsBar(); renderMainContent(); };
        tabs.appendChild(b);
      });
    }

    function renderSettingsBar() {
      const sb = getScoreboardData();
      const left = document.getElementById("modeSettingsLeft");
      left.innerHTML = `
        <div class="submode-pills">
          ${["solo","duo","squad"].map(k => `<button type="button" class="pill-btn ${sb.active_team_mode===k?"active":""}" onclick="switchSbMode('${k}')">${k.toUpperCase()}</button>`).join("")}
        </div>
        <div class="pct-opt-group">
          <label class="pct-chk-label"><input type="checkbox" ${sb.show_team_pct?"checked":""} onchange="togglePct('show_team_pct',this.checked)" /><span>팀%</span></label>
          <label class="pct-chk-label"><input type="checkbox" ${sb.show_personal_pct?"checked":""} onchange="togglePct('show_personal_pct',this.checked)" /><span>개인%</span></label>
        </div>
      `;
    }

    function switchSbMode(k) { getScoreboardData().active_team_mode = k; renderSettingsBar(); renderScoreboard(); queueItemPatch("sb_meta", { active_team_mode: k }, 50); }
    function togglePct(field, v) { getScoreboardData()[field] = Boolean(v); renderScoreboard(); queueItemPatch("sb_meta", { [field]: Boolean(v) }, 50); }

    function renderScoreboard() {
      const sb = getScoreboardData();
      const modeKey = sb.active_team_mode || "solo";
      const tMeta = (state.team_modes_meta || []).find(m => m.key === modeKey) || { max_members: 4 };
      const maxMembers = tMeta.max_members || 4;
      const teamCount = Math.max(2, Math.min(10, getModeData(modeKey).team_count || 2));
      const allStats = Array.from({ length: teamCount }, (_, t) => computeTeamScoreboardStats(sb, modeKey, t, maxMembers));
      const container = document.getElementById("mainContent");
      container.innerHTML = `<div class="sb-section-shell"></div>`;
      const shell = container.firstElementChild;

      const summary = document.createElement("div");
      summary.className = "sb-summary-grid";
      allStats.forEach(st => {
        summary.innerHTML += `<div class="sb-mini-card"><span class="sb-mini-name">${escapeHtml(st.teamName)}</span><span class="sb-mini-score">${formatNumberDisplay(st.netScore)}점</span></div>`;
      });
      shell.appendChild(summary);

      allStats.forEach(st => {
        const row = document.createElement("div");
        row.className = "sb-team-row";
        const dealInputsHtml = st.slots.map((slot, sIdx) => `
          <label class="team-target-inline"><span>${escapeHtml(slot.name)}</span><input type="number" class="bulpan-input" min="0" value="${st.memberDeals[sIdx] || 0}" oninput="onDealMemberChange('${modeKey}',${st.tIdx},${sIdx},this.value)" /></label>
        `).join("");

        const rowsHtml = Array.from({ length: state.max_rounds }, (_, i) => {
          const r = i + 1;
          const entry = sb.rounds_by_mode?.[modeKey]?.[`t${st.tIdx}`]?.[`r${r}`] || {};
          const kills = entry.kills || [];
          const deaths = entry.deaths || [];
          let rKills = 0, rPen = 0;
          const cells = st.slots.map((slot, s) => {
            const kVal = parseDecimalInput(kills[s]);
            const penUnit = Math.abs(slot.penalty || 0);
            const pVal = deaths[s] ? penUnit : 0;
            rKills += kVal; rPen += pVal;
            return `<td><input type="text" class="kill-input" value="${escapeHtml(String(kills[s] ?? ""))}" oninput="onKillChange('${modeKey}',${st.tIdx},${r},${s},this.value)" /></td><td><input type="checkbox" ${deaths[s]?"checked":""} onchange="onDeathChange('${modeKey}',${st.tIdx},${r},${s},this.checked)" /></td>`;
          }).join("");
          const mapBonus = (isMefunCkChannel(currentChannel) && entry.big_map ? (sb.big_map_points || 0) : 0) + (isMefunCkChannel(currentChannel) && entry.small_map ? (sb.small_map_points || 0) : 0);
          const mapTd = isMefunCkChannel(currentChannel) ? `<td><label><input type="checkbox" ${entry.big_map?"checked":""} onchange="onMapChange('${modeKey}',${st.tIdx},${r},'big_map',this.checked)" />대</label><label><input type="checkbox" ${entry.small_map?"checked":""} onchange="onMapChange('${modeKey}',${st.tIdx},${r},'small_map',this.checked)" />소</label></td>` : "";
          return `<tr><td>${r}R</td><td><input type="text" class="map-name-input" value="${escapeHtml(entry.map_name || "")}" oninput="onMapNameChange('${modeKey}',${st.tIdx},${r},this.value)" /></td>${cells}${mapTd}<td class="round-sum-cell">${formatNumberDisplay(rKills - rPen + mapBonus)}</td></tr>`;
        }).join("");

        row.innerHTML = `
          <div class="sb-team-card">
            <div class="sb-team-top">
              <div class="sb-team-title-wrap">
                <span class="sb-team-title">${escapeHtml(st.teamName)}</span>
                <label class="team-target-inline"><span>목표</span><input type="number" class="target-input" value="${st.targetScore}" onchange="onTargetChange('${modeKey}',${st.tIdx},this.value)" /></label>
                ${hasBulpanFeature(currentChannel) ? `<label class="team-target-inline"><span>${FIRE_ICON_HTML}</span><input type="number" class="bulpan-input" value="${st.bulpanCount}" onchange="onBulpanChange('${modeKey}',${st.tIdx},this.value)" /></label>` : ""}
              </div>
              <div class="sb-team-totals"><span>킬 ${formatNumberDisplay(st.totalKills)}</span><span>데스 -${formatNumberDisplay(st.totalPenalty)}</span><span>⭐ +${st.dealBonusKills}</span><span>합계 ${formatNumberDisplay(st.netScore)}</span></div>
            </div>
            <div class="sb-team-top">
              <div class="sb-team-title-wrap">
                <strong style="font-size:11px;">딜</strong>
                ${dealInputsHtml}
                <label class="team-target-inline"><span>팀딜</span><input type="number" class="bulpan-input" min="0" value="${st.baseDeal || 0}" oninput="onDealBaseChange('${modeKey}',${st.tIdx},this.value)" /></label>
              </div>
              <span class="info-text">합 ${formatNumberDisplay(st.sumMemberDeals)} · ⭐ +${st.dealBonusKills}</span>
            </div>
            <div class="sb-table-wrap">
              <table class="sb-table">
                <thead><tr><th rowspan="2">R</th><th rowspan="2">맵</th>${st.slots.map(s => `<th colspan="2">${escapeHtml(s.name)}</th>`).join("")}${isMefunCkChannel(currentChannel) ? `<th rowspan="2">맵</th>` : ""}<th rowspan="2">합계</th></tr><tr>${st.slots.map(() => `<th>킬</th><th>데스</th>`).join("")}</tr></thead>
                <tbody>${rowsHtml}</tbody>
              </table>
            </div>
          </div>
          <div class="sb-team-board-side">${buildSingleTeamBoardHtml(st, allStats, sb.show_team_pct, sb.show_personal_pct)}</div>
        `;
        shell.appendChild(row);
      });
    }

    function ensureDealEntry(modeKey, tIdx) {
      const k = getDealKey(currentChannel, modeKey, tIdx);
      if (!teamDealState[k]) teamDealState[k] = { members: [], base: 0 };
      return teamDealState[k];
    }
    function onDealMemberChange(modeKey, tIdx, sIdx, val) { ensureDealEntry(modeKey, tIdx).members[sIdx] = Math.max(0, Number(val) || 0); renderScoreboard(); }
    function onDealBaseChange(modeKey, tIdx, val) { ensureDealEntry(modeKey, tIdx).base = Math.max(0, Number(val) || 0); renderScoreboard(); }
    function onTargetChange(modeKey, tIdx, val) { const sb = getScoreboardData(); (sb.team_targets_by_mode[modeKey] ||= {})[`t${tIdx}`] = Math.max(1, parseInt(val, 10) || 300); renderScoreboard(); queueItemPatch("sb_team_target", { mode: modeKey, t_idx: tIdx, value: sb.team_targets_by_mode[modeKey][`t${tIdx}`] }, 60); }
    function onBulpanChange(modeKey, tIdx, val) { const sb = getScoreboardData(); (sb.team_bulpan_by_mode[modeKey] ||= {})[`t${tIdx}`] = Math.max(0, parseInt(val, 10) || 0); renderScoreboard(); queueItemPatch("sb_team_bulpan", { mode: modeKey, t_idx: tIdx, value: sb.team_bulpan_by_mode[modeKey][`t${tIdx}`] }, 60); }
    function ensureRound(modeKey, tIdx, r) { const m = (getScoreboardData().rounds_by_mode[modeKey] ||= {}); const t = (m[`t${tIdx}`] ||= {}); return (t[`r${r}`] ||= { map_name: "", kills: [], deaths: [], big_map: false, small_map: false }); }
    function onMapNameChange(modeKey, tIdx, r, val) { ensureRound(modeKey, tIdx, r).map_name = val; queueItemPatch("sb_map_name", { mode: modeKey, t_idx: tIdx, r_num: r, value: val }, 120); }
    function onKillChange(modeKey, tIdx, r, s, val) { ensureRound(modeKey, tIdx, r).kills[s] = val; renderScoreboard(); queueItemPatch("sb_kill", { mode: modeKey, t_idx: tIdx, r_num: r, s_idx: s, value: val }, 80); }
    function onDeathChange(modeKey, tIdx, r, s, checked) { ensureRound(modeKey, tIdx, r).deaths[s] = Boolean(checked); renderScoreboard(); queueItemPatch("sb_death", { mode: modeKey, t_idx: tIdx, r_num: r, s_idx: s, checked: Boolean(checked) }, 50); }
    function onMapChange(modeKey, tIdx, r, field, checked) { ensureRound(modeKey, tIdx, r)[field] = Boolean(checked); renderScoreboard(); queueItemPatch("sb_map", { mode: modeKey, t_idx: tIdx, r_num: r, field, checked: Boolean(checked) }, 50); }

    function renderMainContent() {
      if (inLobby) return renderLobby();
      if (currentMode === "scoreboard") return renderScoreboard();
      document.getElementById("mainContent").innerHTML = `<div class="card"><div class="info-text">${escapeHtml(currentMode)} 탭은 점수판과 동일 채널 데이터를 사용합니다.</div></div>`;
    }

    function openQuickPopup() { document.getElementById("quickPopupBackdrop").classList.add("is-open"); }
    function closeQuickPopup() { document.getElementById("quickPopupBackdrop").classList.remove("is-open"); }
    function applyQuickPopupToMode() { closeQuickPopup(); renderScoreboard(); }

    async function reloadChannelState(chId) {
      const res = await fetch(`/api/state?channel=${encodeURIComponent(chId)}&client_id=${encodeURIComponent(clientId)}&in_lobby=${inLobby ? 1 : 0}`, { headers: authHeaders() });
      state = await res.json();
      localVersion = state.version || 0;
      fullEdit = Boolean(state.full_edit);
      renderAuthBar();
      syncShellVisibility();
      if (inLobby) return renderLobby();
      renderTabs(); renderSettingsBar(); renderMainContent();
    }

    function connectRealtimeStream() {
      if (eventSource) eventSource.close();
      eventSource = new EventSource(`/api/stream?channel=${encodeURIComponent(currentChannel)}&client_id=${encodeURIComponent(clientId)}&in_lobby=${inLobby ? 1 : 0}&edit_token=${encodeURIComponent(editToken)}`);
      eventSource.onmessage = async (ev) => {
        const msg = JSON.parse(ev.data);
        if (msg.version > localVersion && !isSaving && !pendingPatchQueue.length) {
          localVersion = msg.version;
          await reloadChannelState(currentChannel);
        }
      };
    }

    async function resetCurrentView() {
      if (!fullEdit) return alert("로그인 후 초기화할 수 있습니다.");
      await fetch(`/api/scoreboard/reset?channel=${encodeURIComponent(currentChannel)}`, { method: "POST", headers: authHeaders() });
      await reloadChannelState(currentChannel);
    }

    async function init() {
      applyDarkMode(localStorage.getItem(DARK_MODE_STORAGE_KEY) === "1");
      document.getElementById("darkModeCheckbox").addEventListener("change", (e) => applyDarkMode(e.target.checked));
      await reloadChannelState(currentChannel);
      connectRealtimeStream();
    }
    init();
  </script>
</body>
</html>
"""
