import asyncio
import hashlib
import hmac
import json
import os
import sys
import threading
import time
import traceback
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


def resolve_database_url() -> str:
    raw = (os.environ.get("DATABASE_URL") or "").strip()
    if not raw:
        return ""
    if raw.startswith("postgres://"):
        raw = "postgresql://" + raw[len("postgres://"):]
    return raw


DATA_FILE = resolve_default_data_file()
DATABASE_URL = resolve_database_url()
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
    ("kill1", "점수제 킬내기 1번방", "점수제 매치 #1"),
    ("kill2", "점수제 킬내기 2번방", "점수제 매치 #2"),
    ("kill3", "점수제 킬내기 3번방", "점수제 매치 #3"),
    ("mefun_ck2", "퍼센트 킬내기 1번방", "퍼센트 매치 #1"),
    ("mefun_ck3", "퍼센트 킬내기 2번방", "퍼센트 매치 #2"),
    ("mefun_ck4", "퍼센트 킬내기 3번방", "퍼센트 매치 #3"),
    ("mefun_ck", "메펀CK방", "메펀 CK 전용"),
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
        try:
            count = max(2, min(10, int(m.get("team_count", 2))))
        except Exception:
            count = 2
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
        "channels": {
            cid: default_channel_payload()
            for cid, _, _ in CHANNELS
        },
    }


def _open_pg_conn():
    try:
        return psycopg.connect(DATABASE_URL, connect_timeout=8)
    except Exception:
        if "sslmode=" not in DATABASE_URL:
            sep = "&" if "?" in DATABASE_URL else "?"
            return psycopg.connect(f"{DATABASE_URL}{sep}sslmode=require", connect_timeout=8)
        raise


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
            with _open_pg_conn() as conn:
                _ensure_pg_table(conn)
                with conn.cursor() as cur:
                    cur.execute("SELECT payload FROM app_state WHERE id = 1")
                    row = cur.fetchone()
                conn.commit()
                if row:
                    val = row[0]
                    if isinstance(val, str):
                        val = json.loads(val)
                    if isinstance(val, dict):
                        return _normalize_loaded_dict(val)
        except Exception as e:
            print("LOAD_DB_PG_ERROR:", repr(e), flush=True)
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
        serialized = json.dumps(data, ensure_ascii=False)
        with _open_pg_conn() as conn:
            _ensure_pg_table(conn)
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO app_state (id, payload, updated_at)
                    VALUES (1, %s::jsonb, NOW())
                    ON CONFLICT (id) DO UPDATE
                    SET payload = EXCLUDED.payload, updated_at = NOW()
                    """,
                    (serialized,),
                )
            conn.commit()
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
        if not isinstance(db_obj.get("channels"), dict):
            db_obj["channels"] = {}
        if ch_id not in db_obj["channels"] or not isinstance(db_obj["channels"][ch_id], dict):
            db_obj["channels"][ch_id] = default_channel_payload()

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

    try:
        with FILE_LOCK:
            db_obj = load_db()
            if not isinstance(db_obj, dict):
                db_obj = default_db()
            if not isinstance(db_obj.get("channels"), dict):
                db_obj["channels"] = {}
            if ch_id not in db_obj["channels"] or not isinstance(db_obj["channels"][ch_id], dict):
                db_obj["channels"][ch_id] = default_channel_payload()

            ch_data = db_obj["channels"][ch_id]
            if not isinstance(ch_data.get("modes"), dict):
                ch_data["modes"] = default_channel_payload()["modes"]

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
                    "1티어 최상": (-7.0, 80.0),
                    "1티어 상": (-7.0, 70.0),
                    "1티어 중": (-6.0, 70.0),
                    "1티어 하": (-5.0, 60.0),
                    "2티어 최상": (-4.0, 50.0),
                    "2티어 상": (-3.0, 40.0),
                    "2티어 중": (-3.0, 35.0),
                    "2티어 하": (-3.0, 30.0),
                    "3티어 최상": (-2.0, 35.0),
                    "3티어 상": (-2.0, 30.0),
                    "3티어 중": (-2.0, 25.0),
                    "3티어 하": (-2.0, 20.0),
                    "4티어 최상": (-1.0, 20.0),
                    "4티어 상": (-1.0, 15.0),
                    "4티어 중": (-1.0, 10.0),
                    "4티어 하": (-1.0, 5.0),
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

                ch_data["modes"][target_mode] = {
                    "team_count": t_cnt,
                    "teams": built_teams,
                }

            elif op == "sb_map_name":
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
                if not is_mefun_ck_channel(ch_id):
                    sb["team_bulpan_by_mode"][mode][f"t{t_idx}"] = 0
                ch_data["scoreboard"] = sb

            elif op == "sb_meta":
                if "active_team_mode" in d and str(d["active_team_mode"]) in valid_team_modes:
                    sb["active_team_mode"] = str(d["active_team_mode"])
                if "view_style" in d and str(d["view_style"]) in {"table", "board"}:
                    sb["view_style"] = str(d["view_style"])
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
                "quick_popup": ch_data.get("quick_popup") or default_quick_popup_data(),
            },
        }
    except HTTPException:
        raise
    except Exception as e:
        tb_lines = traceback.format_exc().strip().splitlines()
        print("PATCH_ITEM_ERROR:", repr(e), flush=True)
        print("\n".join(tb_lines[-6:]), flush=True)
        raise HTTPException(
            status_code=500,
            detail=f"{type(e).__name__}: {e}",
        )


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
        "ok": True,
        "version": version,
        "mode": mode_key,
        "data": {
            "modes": ch_data["modes"],
            "tier_board": shared_tier_board,
            "scoreboard": ch_data["scoreboard"],
            "team_lottery": ch_data["team_lottery"],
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
        "ok": True,
        "version": version,
        "tier_board": shared_tier_board,
        "data": {
            "modes": ch_data["modes"],
            "tier_board": shared_tier_board,
            "scoreboard": ch_data["scoreboard"],
            "team_lottery": ch_data["team_lottery"],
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
        "ok": True,
        "version": version,
        "tier_board": shared_tier_board,
        "data": {
            "modes": ch_data["modes"],
            "tier_board": shared_tier_board,
            "scoreboard": ch_data["scoreboard"],
            "team_lottery": ch_data["team_lottery"],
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
      padding: 12px 14px 16px;
    }
    body.mode-scoreboard .wrap {
      max-width: none;
      width: 100%;
      margin: 0;
      padding: 6px 6px 8px 4px;
    }
    header {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
      margin-bottom: 10px;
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
      padding: 10px 14px;
      margin-bottom: 10px;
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

    /* 채널별 로그인 빠른 팀 세팅 팝업 */
    .qp-backdrop {
      position: fixed;
      inset: 0;
      background: rgba(2, 6, 23, 0.68);
      z-index: 9999;
      display: none;
      align-items: center;
      justify-content: center;
      padding: 14px;
    }
    .qp-backdrop.is-open {
      display: flex;
    }
    .qp-modal {
      width: 100%;
      max-width: 1120px;
      max-height: 92vh;
      background: var(--bg-card);
      border: 1px solid var(--border-strong);
      border-radius: 14px;
      box-shadow: 0 20px 50px rgba(0, 0, 0, 0.45);
      display: flex;
      flex-direction: column;
      overflow: hidden;
    }
    .qp-header {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
      padding: 12px 16px;
      background: var(--bg-subtle);
      border-bottom: 1px solid var(--border-main);
    }
    .qp-title {
      font-size: 16px;
      font-weight: 800;
      color: var(--text-strong);
    }
    .qp-body {
      padding: 14px 16px;
      overflow-y: auto;
      display: flex;
      flex-direction: column;
      gap: 14px;
    }
    .qp-top-bar {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
    }
    .qp-teams-grid {
      display: grid;
      grid-template-columns: repeat(2, minmax(0, 1fr));
      gap: 12px;
    }
    @media (max-width: 780px) {
      .qp-teams-grid {
        grid-template-columns: 1fr;
      }
    }
    .qp-team-card {
      background: var(--bg-subtle);
      border: 1px solid var(--border-main);
      border-radius: 10px;
      padding: 10px 12px;
      display: flex;
      flex-direction: column;
      gap: 7px;
    }
    .qp-team-head {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 8px;
    }
    .qp-team-name-inp {
      width: 150px !important;
      padding: 4px 8px !important;
      font-size: 12.5px !important;
      font-weight: 800;
    }
    .qp-team-totals {
      font-size: 12px;
      font-weight: 800;
      color: var(--accent-teal);
      white-space: nowrap;
    }
    .qp-member-line {
      display: grid;
      grid-template-columns: 28px minmax(110px, 1fr) auto;
      align-items: center;
      gap: 6px;
    }
    .qp-member-stat-badge {
      font-size: 11px;
      font-weight: 700;
      color: var(--text-soft);
      background: var(--bg-card);
      border: 1px solid var(--border-main);
      border-radius: 6px;
      padding: 4px 7px;
      white-space: nowrap;
    }
    .qp-team-foot {
      margin-top: 2px;
      padding-top: 6px;
      border-top: 1px dashed var(--border-strong);
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 8px;
      font-size: 12px;
      font-weight: 800;
      color: var(--text-strong);
    }
    .qp-memo-box {
      display: flex;
      flex-direction: column;
      gap: 6px;
    }
    .qp-memo-textarea {
      width: 100%;
      min-height: 125px;
      resize: vertical;
      font-family: inherit;
      font-size: 13px;
      line-height: 1.5;
      padding: 10px 12px;
    }
    .qp-footer {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
      padding: 12px 16px;
      background: var(--bg-subtle);
      border-top: 1px solid var(--border-main);
    }

    .lobby-grid {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(240px, 1fr));
      gap: 10px;
      margin-top: 10px;
    }
    .lobby-card {
      background: var(--bg-card);
      border: 1px solid var(--border-strong);
      border-radius: 12px;
      padding: 14px 16px;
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
      margin-bottom: 6px;
    }
    .lobby-card-title {
      font-size: 16.5px;
      font-weight: 800;
      color: var(--text-strong);
    }
    .lobby-card-desc {
      font-size: 12.5px;
      color: var(--text-muted);
      margin-bottom: 8px;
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
    .sb-team-row:last-child {
      margin-bottom: 0;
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
      overflow-y: auto;
      max-height: min(390px, calc(100vh - 205px));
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
        <button type="button" id="openQuickPopupBtn" onclick="openQuickPopup(true)" style="display:none;">빠른 팀 세팅</button>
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

  <!-- 채널별 로그인 접속 시 팝업 -->
  <div class="qp-backdrop" id="quickPopupBackdrop" onclick="onQuickPopupBackdropClick(event)">
    <div class="qp-modal" onclick="event.stopPropagation()">
      <div class="qp-header">
        <div>
          <span class="qp-title" id="qpChannelTitle">채널 빠른 팀 세팅</span>
          <span class="info-text" style="margin-left:8px;">멤버 입력 시 티어·감점·합목표점수 자동 계산</span>
        </div>
        <button type="button" onclick="closeQuickPopup()">닫기 ×</button>
      </div>
      <div class="qp-body" id="qpBody"></div>
      <div class="qp-footer">
        <div style="display:flex; gap:8px; flex-wrap:wrap;">
          <button type="button" onclick="applyQuickPopupToMode('solo')">솔로적용</button>
          <button type="button" onclick="applyQuickPopupToMode('duo')">듀오적용</button>
          <button type="button" class="primary" onclick="applyQuickPopupToMode('squad')">스쿼드적용</button>
        </div>
        <span class="info-text" id="qpStatusText">채널별 자동 저장됨</span>
      </div>
    </div>
  </div>

  <script>
    const CLIENT_STORAGE_KEY = "pubg_kill_match_client_id";
    const TOKEN_STORAGE_KEY = "pubg_kill_match_edit_token";
    const VIEW_STYLE_STORAGE_KEY = "pubg_kill_match_sb_view_style";
    const DARK_MODE_STORAGE_KEY = "pubg_kill_match_dark_mode";
    const CHANNEL_ORDER = ["kill1", "kill2", "kill3", "mefun_ck2", "mefun_ck3", "mefun_ck4", "mefun_ck"];
    const CHANNEL_LABELS = {
      kill1: "점수제 킬내기 1번방",
      kill2: "점수제 킬내기 2번방",
      kill3: "점수제 킬내기 3번방",
      mefun_ck2: "퍼센트 킬내기 1번방",
      mefun_ck3: "퍼센트 킬내기 2번방",
      mefun_ck4: "퍼센트 킬내기 3번방",
      mefun_ck: "메펀CK방"
    };
    const MEFUN_CK_CHANNEL_IDS = new Set(["mefun_ck", "mefun_ck2", "mefun_ck3", "mefun_ck4"]);
    const BULPAN_CHANNEL_IDS = new Set(["mefun_ck"]);

    function isMefunCkChannel(chId) {
      return MEFUN_CK_CHANNEL_IDS.has(chId);
    }

    function hasBulpanFeature(chId) {
      return BULPAN_CHANNEL_IDS.has(chId);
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
    let quickPopupOpen = false;
    let autoShownChannels = new Set();

    function defaultClientQuickPopupData() {
      return {
        team_count: 4,
        teams: Array.from({ length: 10 }, (_, idx) => ({
          name: `TEAM ${idx + 1}`,
          members: ["", "", "", ""]
        })),
        memo: ""
      };
    }

    function getQuickPopupData() {
      if (!state.data) state.data = {};
      if (!state.data.quick_popup || typeof state.data.quick_popup !== "object") {
        state.data.quick_popup = defaultClientQuickPopupData();
      }
      const qp = state.data.quick_popup;
      const cnt = parseInt(qp.team_count, 10);
      qp.team_count = Number.isNaN(cnt) ? 4 : Math.max(2, Math.min(10, cnt));
      if (!Array.isArray(qp.teams)) qp.teams = [];
      for (let i = 0; i < 10; i++) {
        const tItem = qp.teams[i];
        const name = (tItem && String(tItem.name || "").trim()) || `TEAM ${i + 1}`;
        const rawM = (tItem && Array.isArray(tItem.members)) ? tItem.members : [];
        const members = Array.from({ length: 4 }, (_, s) => String(rawM[s] || "").trim());
        qp.teams[i] = { name, members };
      }
      if (typeof qp.memo !== "string") qp.memo = String(qp.memo || "");
      return qp;
    }

    function getMemberAutoMetrics(rawName) {
      const cleanName = String(rawName || "").trim();
      if (!cleanName) {
        return { tier: "", penalty: 0, target: 0 };
      }
      const tier = lookupAutoTier(cleanName) || "";
      const rule = tier ? getTierStatRule(tier) : null;
      return {
        tier: tier || "미등록",
        penalty: rule ? rule.penalty : 0,
        target: rule ? rule.target : 0
      };
    }

    function computeQuickTeamSummary(teamEntry) {
      let totalPenalty = 0;
      let totalTarget = 0;
      const memberDetails = [];
      for (let s = 0; s < 4; s++) {
        const mName = String((teamEntry.members && teamEntry.members[s]) || "").trim();
        const info = getMemberAutoMetrics(mName);
        totalPenalty += info.penalty;
        totalTarget += info.target;
        memberDetails.push({ sIdx: s, name: mName, ...info });
      }
      return { totalPenalty, totalTarget, memberDetails };
    }

    function openQuickPopup(force = false) {
      if (!fullEdit || inLobby) return;
      const key = `${currentChannel}:${editToken.slice(0, 12)}`;
      if (!force && autoShownChannels.has(key)) return;
      autoShownChannels.add(key);
      quickPopupOpen = true;
      renderQuickPopup(false);
      const bd = document.getElementById("quickPopupBackdrop");
      if (bd) bd.classList.add("is-open");
    }

    function closeQuickPopup() {
      quickPopupOpen = false;
      const bd = document.getElementById("quickPopupBackdrop");
      if (bd) bd.classList.remove("is-open");
    }

    function onQuickPopupBackdropClick(ev) {
      if (ev.target && ev.target.id === "quickPopupBackdrop") {
        closeQuickPopup();
      }
    }

    function onQuickPopupTeamCountChange(val) {
      if (!fullEdit) return;
      const qp = getQuickPopupData();
      const parsed = parseInt(val, 10);
      qp.team_count = Math.max(2, Math.min(10, Number.isNaN(parsed) ? 4 : parsed));
      renderQuickPopup(true);
      queueItemPatch("quick_popup_save", { quick_popup: qp }, 80);
    }

    function onQuickPopupTeamNameChange(tIdx, val) {
      if (!fullEdit) return;
      const qp = getQuickPopupData();
      qp.teams[tIdx].name = String(val || "").trim() || `TEAM ${tIdx + 1}`;
      queueItemPatch("quick_popup_save", { quick_popup: qp }, 140);
    }

    function onQuickPopupMemberChange(tIdx, sIdx, val) {
      if (!fullEdit) return;
      const qp = getQuickPopupData();
      qp.teams[tIdx].members[sIdx] = String(val || "");
      updateQuickPopupTeamMetricsDom(tIdx);
      queueItemPatch("quick_popup_save", { quick_popup: qp }, 120);
    }

    function onQuickPopupMemoChange(val) {
      if (!fullEdit) return;
      const qp = getQuickPopupData();
      qp.memo = String(val ?? "");
      queueItemPatch("quick_popup_save", { quick_popup: qp }, 160);
    }

    function updateQuickPopupTeamMetricsDom(tIdx) {
      const qp = getQuickPopupData();
      const tEntry = qp.teams[tIdx];
      if (!tEntry) return;
      const sumObj = computeQuickTeamSummary(tEntry);

      sumObj.memberDetails.forEach(md => {
        const badgeEl = document.getElementById(`qp-mstat-${tIdx}-${md.sIdx}`);
        if (!badgeEl) return;
        if (!md.name) {
          badgeEl.textContent = "티어 - · 감점 0 · 목표 0";
        } else {
          badgeEl.textContent = `${md.tier} · 감점 ${formatNumberDisplay(md.penalty)} · 목표 ${formatNumberDisplay(md.target)}`;
        }
      });

      const footEl = document.getElementById(`qp-tfoot-${tIdx}`);
      if (footEl) {
        footEl.textContent = `팀 총합 감점: ${formatNumberDisplay(sumObj.totalPenalty)} · 합목표점수: ${formatNumberDisplay(sumObj.totalTarget)}`;
      }
    }

    function renderQuickPopup(preserveFocus = false) {
      if (!fullEdit || inLobby) {
        closeQuickPopup();
        return;
      }
      const focusSnap = preserveFocus ? getFocusSnapshot() : null;
      const qp = getQuickPopupData();
      const chLabel = CHANNEL_LABELS[currentChannel] || currentChannel;
      const titleEl = document.getElementById("qpChannelTitle");
      if (titleEl) titleEl.textContent = `[${chLabel}] 채널 팀 세팅 & 메모 팝업`;

      const bodyEl = document.getElementById("qpBody");
      if (!bodyEl) return;

      const teamCardsHtml = [];
      for (let tIdx = 0; tIdx < qp.team_count; tIdx++) {
        const tEntry = qp.teams[tIdx];
        const sumObj = computeQuickTeamSummary(tEntry);
        const nameFieldKey = `qp-tname-${currentChannel}-${tIdx}`;
        const nameVal = (focusSnap && focusSnap.fieldKey === nameFieldKey)
          ? focusSnap.value
          : (tEntry.name || `TEAM ${tIdx + 1}`);

        const memberRowsHtml = [];
        for (let sIdx = 0; sIdx < 4; sIdx++) {
          const mFieldKey = `qp-mname-${currentChannel}-${tIdx}-${sIdx}`;
          const mVal = (focusSnap && focusSnap.fieldKey === mFieldKey)
            ? focusSnap.value
            : (tEntry.members[sIdx] || "");
          const md = sumObj.memberDetails[sIdx];
          const statText = md.name
            ? `${md.tier} · 감점 ${formatNumberDisplay(md.penalty)} · 목표 ${formatNumberDisplay(md.target)}`
            : "티어 - · 감점 0 · 목표 0";

          memberRowsHtml.push(`
            <div class="qp-member-line">
              <span class="slot-label">#${sIdx + 1}</span>
              <input
                type="text"
                data-field-key="${mFieldKey}"
                data-qp-mname="1"
                data-t-idx="${tIdx}"
                data-s-idx="${sIdx}"
                placeholder="멤버 ${sIdx + 1} 이름"
                value="${escapeHtml(mVal)}"
              />
              <span class="qp-member-stat-badge" id="qp-mstat-${tIdx}-${sIdx}">${escapeHtml(statText)}</span>
            </div>
          `);
        }

        teamCardsHtml.push(`
          <div class="qp-team-card">
            <div class="qp-team-head">
              <input
                type="text"
                class="qp-team-name-inp"
                data-field-key="${nameFieldKey}"
                data-qp-tname="1"
                data-t-idx="${tIdx}"
                value="${escapeHtml(nameVal)}"
                placeholder="TEAM ${tIdx + 1}"
              />
              <span class="qp-team-totals">${tIdx + 1}팀</span>
            </div>
            ${memberRowsHtml.join("")}
            <div class="qp-team-foot" id="qp-tfoot-${tIdx}">팀 총합 감점: ${formatNumberDisplay(sumObj.totalPenalty)} · 합목표점수: ${formatNumberDisplay(sumObj.totalTarget)}</div>
          </div>
        `);
      }

      const memoFieldKey = `qp-memo-${currentChannel}`;
      const memoVal = (focusSnap && focusSnap.fieldKey === memoFieldKey)
        ? focusSnap.value
        : (qp.memo || "");

      bodyEl.innerHTML = `
        <div class="qp-top-bar">
          <label class="target-inline" for="qpTeamCountInput">
            <strong>팀 갯수 (2~10)</strong>
            <input
              type="number"
              id="qpTeamCountInput"
              data-field-key="qp-tcount-${currentChannel}"
              min="2"
              max="10"
              value="${qp.team_count}"
            />
          </label>
          <span class="info-text">각 팀 세로 최대 4명 · 티어표 기준 자동 반영</span>
        </div>
        <div class="qp-teams-grid">
          ${teamCardsHtml.join("")}
        </div>
        <div class="qp-memo-box">
          <label for="qpMemoTextarea"><strong>메모장</strong></label>
          <textarea
            id="qpMemoTextarea"
            class="qp-memo-textarea"
            data-field-key="${memoFieldKey}"
            placeholder="자유롭게 메모를 작성하세요..."
          >${escapeHtml(memoVal)}</textarea>
        </div>
      `;

      const cntInp = document.getElementById("qpTeamCountInput");
      if (cntInp) {
        cntInp.addEventListener("change", () => onQuickPopupTeamCountChange(cntInp.value));
      }
      bodyEl.querySelectorAll('input[data-qp-tname="1"]').forEach(inp => {
        inp.addEventListener("input", () => {
          onQuickPopupTeamNameChange(parseInt(inp.dataset.tIdx, 10), inp.value);
        });
      });
      bodyEl.querySelectorAll('input[data-qp-mname="1"]').forEach(inp => {
        inp.addEventListener("input", () => {
          onQuickPopupMemberChange(parseInt(inp.dataset.tIdx, 10), parseInt(inp.dataset.sIdx, 10), inp.value);
        });
      });
      const memoTa = document.getElementById("qpMemoTextarea");
      if (memoTa) {
        memoTa.addEventListener("input", () => onQuickPopupMemoChange(memoTa.value));
      }

      if (preserveFocus) {
        restoreFocusSnapshot(focusSnap);
      }
    }

    function applyQuickPopupToMode(targetMode) {
      if (!fullEdit || inLobby) return;
      if (!["solo", "duo", "squad"].includes(targetMode)) return;
      const qp = getQuickPopupData();
      const tMeta = getTeamModeMeta(targetMode);
      const maxMembers = Math.max(1, tMeta.max_members || 4);
      const teamCount = Math.max(2, Math.min(10, parseInt(qp.team_count || 4, 10)));
      const existingTeams = (getModeData(targetMode).teams) || [];
      const newTeams = [];

      for (let i = 0; i < teamCount; i++) {
        const qTeam = qp.teams[i] || { name: `TEAM ${i + 1}`, members: ["", "", "", ""] };
        const prevTeam = existingTeams[i] || {};
        const prevMembers = Array.isArray(prevTeam.members) ? prevTeam.members : [];
        const members = [];

        for (let s = 0; s < maxMembers; s++) {
          const mName = String((qTeam.members && qTeam.members[s]) || "").trim();
          const info = getMemberAutoMetrics(mName);
          const prevM = prevMembers[s] || {};
          members.push({
            slot: s + 1,
            name: mName,
            tier: mName ? (info.tier && info.tier !== "미등록" ? info.tier : (prevM.tier || "")) : (prevM.tier || ""),
            penalty: mName ? info.penalty : (parseFloat(prevM.penalty) || 0),
            handicap: parseFloat(prevM.handicap) || 0,
            personal_target: mName ? info.target : (parseFloat(prevM.personal_target) || 0)
          });
        }

        newTeams.push({
          name: String(qTeam.name || "").trim() || `TEAM ${i + 1}`,
          summary: prevTeam.summary || "",
          completed: Boolean(prevTeam.completed),
          completed_summary: prevTeam.completed_summary || null,
          members
        });
      }

      state.data.modes[targetMode] = {
        team_count: teamCount,
        teams: newTeams
      };

      currentMode = targetMode;
      teamModeSubTab = "edit";
      closeQuickPopup();
      renderTabs();
      renderSettingsBar();
      renderMainContent(false);
      queueItemPatch("quick_popup_apply", { mode: targetMode, quick_popup: qp }, 40);

      const statusEl = document.getElementById("saveStatus");
      if (statusEl) statusEl.textContent = `${tMeta.label} 적용 완료`;
    }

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
            let errMsg = "저장 오류";
            try {
              const errJson = await res.json();
              if (errJson && errJson.detail) errMsg = `저장 오류: ${errJson.detail}`;
            } catch (e) {}
            const statusEl = document.getElementById("saveStatus");
            if (statusEl) statusEl.textContent = errMsg;
            return;
          }
          const result = await res.json();
          localVersion = Math.max(localVersion, result.version || 0);
          if (result && result.data && state && state.data) {
            if (result.data.modes) state.data.modes = result.data.modes;
            if (result.data.team_lottery) state.data.team_lottery = result.data.team_lottery;
            if (result.data.quick_popup) state.data.quick_popup = result.data.quick_popup;
            if (result.data.tier_board) {
              state.tier_board = result.data.tier_board;
              state.data.tier_board = result.data.tier_board;
            }
            if (result.data.scoreboard && pendingPatchQueue.length === 0) {
              state.data.scoreboard = mergeScoreboardRemote(state.data.scoreboard, result.data.scoreboard);
            }
          }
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
      // 실시간 SSE가 주 동기화 수단이므로 백업 조회는 10초 간격으로만 수행합니다.
      // 로비에서는 presence heartbeat가 인원수를 갱신하므로 DB 상태 조회를 생략합니다.
      syncPollTimer = setInterval(async () => {
        if (inLobby || !state || saveTimer || isSaving || pendingSave || pendingPatchQueue.length > 0) return;
        try {
          const q = `/api/state?channel=${encodeURIComponent(currentChannel)}&client_id=${encodeURIComponent(clientId)}&in_lobby=0`;
          const res = await fetch(q, { headers: authHeaders() });
          if (!res.ok) return;
          const latest = await res.json();
          if (typeof latest.version === "number" && latest.version > localVersion) {
            applyRemoteState(latest, true);
          }
        } catch (e) {}
      }, 10000);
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
          if (msg.data.quick_popup) state.data.quick_popup = msg.data.quick_popup;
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
      if (quickPopupOpen) {
        renderQuickPopup(true);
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
        if (!inLobby && fullEdit) {
          openQuickPopup(false);
        }
      } catch (e) {
        alert("로그인 요청 중 오류가 발생했습니다.");
      }
    }

    async function lockEditor() {
      closeQuickPopup();
      editToken = "";
      try { localStorage.removeItem(TOKEN_STORAGE_KEY); } catch (e) {}
      await reloadChannelState(currentChannel, false);
      connectRealtimeStream();
    }

    async function openLobbyView() {
      closeQuickPopup();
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
      const statusEl = document.getElementById("saveStatus");
      if (statusEl) statusEl.textContent = "채널 연결 중...";
      sendPresenceHeartbeat(true);
      try {
        await reloadChannelState(chId, false);
        connectRealtimeStream();
        if (fullEdit) {
          openQuickPopup(false);
        }
      } catch (err) {
        console.error("채널 입장 실패:", err);
        if (statusEl) statusEl.textContent = "채널 연결 실패 - 다시 시도해 주세요.";
        alert("채널 데이터를 불러오지 못했습니다. 잠시 후 다시 시도해 주세요.");
      }
    }

    function syncShellVisibility() {
      const badge = document.getElementById("activeChannelBadge");
      const backBtn = document.getElementById("backLobbyBtn");
      const quickBtn = document.getElementById("openQuickPopupBtn");
      const tabsEl = document.getElementById("modeTabs");
      const settingsCard = document.getElementById("settingsCard");

      if (inLobby) {
        badge.textContent = "채널 선택";
        backBtn.style.display = "none";
        quickBtn.style.display = "none";
        tabsEl.style.display = "none";
        settingsCard.style.display = "none";
        document.getElementById("modeInfo").textContent = "입장할 채널을 선택해 주세요.";
      } else {
        badge.textContent = CHANNEL_LABELS[currentChannel] || currentChannel;
        backBtn.style.display = "inline-block";
        quickBtn.style.display = fullEdit ? "inline-block" : "none";
        tabsEl.style.display = "flex";
        settingsCard.style.display = "block";
      }
    }

    function sortChannelsWithMefunCkLast(list) {
      const rankMap = new Map(CHANNEL_ORDER.map((id, idx) => [id, idx]));
      return [...list].sort((a, b) => {
        if (a.id === "mefun_ck" && b.id !== "mefun_ck") return 1;
        if (b.id === "mefun_ck" && a.id !== "mefun_ck") return -1;
        const ra = rankMap.has(a.id) ? rankMap.get(a.id) : 99;
        const rb = rankMap.has(b.id) ? rankMap.get(b.id) : 99;
        return ra - rb;
      });
    }

    function renderLobby() {
      const container = document.getElementById("mainContent");
      const rawList = (state && Array.isArray(state.channels_meta) && state.channels_meta.length)
        ? state.channels_meta
        : CHANNEL_ORDER.map(id => ({
            id,
            label: CHANNEL_LABELS[id] || id,
            desc: "",
            full_edit: fullEdit,
            viewer_count: 0
          }));
      const chList = sortChannelsWithMefunCkLast(rawList);

      container.innerHTML = `
        <div class="card" style="margin-bottom:0;">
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

      if (nextCompleted) {
        const metrics = calculateTeamRosterMetrics(modeKey, tIdx, maxMembers);
        teamObj.completed = true;
        teamObj.completed_summary = metrics;

        const targetInt = Math.max(1, Math.min(999999, Math.round(metrics.targetKillSum)));
        const sb = getScoreboardData();
        setTeamTargetScore(sb, modeKey, tIdx, targetInt);

        queueItemPatch("mode_team_complete", {
          mode: modeKey,
          t_idx: tIdx,
          completed: true,
          completed_summary: metrics,
          target_score: targetInt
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

    function formatNumberDisplay(val) {
      const n = Number(val) || 0;
      if (Math.abs(n - Math.round(n)) < 1e-6) {
        return String(Math.round(n));
      }
      return String(Math.round(n * 100) / 100);
    }

    function formatPercentDisplay(val) {
      const n = Number(val) || 0;
      const fixed = (Math.round(n * 10) / 10).toFixed(1);
      return `${fixed}%`;
    }

    function escapeHtml(str) {
      return String(str ?? "")
        .replaceAll("&", "&amp;")
        .replaceAll("<", "&lt;")
        .replaceAll(">", "&gt;")
        .replaceAll('"', "&quot;");
    }

    function getFocusSnapshot() {
      const el = document.activeElement;
      if (!el || !el.dataset || !el.dataset.fieldKey) return null;
      return {
        fieldKey: el.dataset.fieldKey,
        selectionStart: typeof el.selectionStart === "number" ? el.selectionStart : null,
        selectionEnd: typeof el.selectionEnd === "number" ? el.selectionEnd : null,
        value: el.value
      };
    }

    function restoreFocusSnapshot(snapshot) {
      if (!snapshot || !snapshot.fieldKey) return;
      const target = document.querySelector(`[data-field-key="${CSS.escape(snapshot.fieldKey)}"]`);
      if (!target || target.disabled) return;
      target.focus({ preventScroll: true });
      if (
        typeof snapshot.selectionStart === "number" &&
        typeof target.setSelectionRange === "function" &&
        (target.type === "text" || target.tagName === "TEXTAREA")
      ) {
        try {
          target.setSelectionRange(snapshot.selectionStart, snapshot.selectionEnd ?? snapshot.selectionStart);
        } catch (e) {}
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

    function renderSettingsBar() {
      if (inLobby) return;
      const left = document.getElementById("modeSettingsLeft");
      const info = document.getElementById("modeInfo");
      const resetBtn = document.getElementById("resetBtn");

      if (currentMode === "tiers") {
        info.textContent = "티어표는 전체 방에서 공통으로 사용됩니다.";
        left.innerHTML = `<strong>전체 티어표 (0티어 ~ 4티어 / 씨앗)</strong>`;
        resetBtn.textContent = "티어표 초기화";
        resetBtn.disabled = !fullEdit;
        return;
      }

      if (currentMode === "pinball") {
        const isLottery = teamDrawSubTab === "lottery";
        info.textContent = isLottery
          ? "1~4티어 명단에서 중복 없이 뽑아 1~10팀에 배정합니다."
          : "모두 함께 즐길 수 있는 실시간 물리 핀볼 추첨기입니다.";
        left.innerHTML = `
          <div class="submode-pills">
            <button type="button" class="pill-btn ${!isLottery ? "active" : ""}" onclick="switchTeamDrawSubTab('pinball')">핀볼</button>
            <button type="button" class="pill-btn ${isLottery ? "active" : ""}" onclick="switchTeamDrawSubTab('lottery')">1티어~4티어 뽑기</button>
          </div>
        `;
        resetBtn.textContent = isLottery ? "뽑기 초기화" : "핀볼 초기화";
        resetBtn.disabled = false;
        return;
      }

      if (currentMode === "scoreboard") {
        const sb = getScoreboardData();
        const activeSub = sb.active_team_mode || "solo";
        const isMefun = isMefunCkChannel(currentChannel);
        const subMeta = getTeamModeMeta(activeSub);
        info.textContent = isMefun
          ? `${subMeta.label} 퍼센트 전광판 (우측 자동 표시)`
          : `${subMeta.label} 점수판 (비로그인 상태에서도 수정 가능)`;

        const pillsHtml = (state.team_modes_meta || []).map(tm => `
          <button
            type="button"
            class="pill-btn ${tm.key === activeSub ? "active" : ""}"
            onclick="switchScoreboardSubMode('${tm.key}')"
          >${escapeHtml(tm.label)}</button>
        `).join("");

        left.innerHTML = `
          <div class="submode-pills">${pillsHtml}</div>
          <span class="pct-opt-group">
            <label class="pct-chk-label" for="sbShowTeamPctChk">
              <input type="checkbox" id="sbShowTeamPctChk" ${sb.show_team_pct ? "checked" : ""} onchange="onScoreboardPctOptionChange('team', this.checked)" />
              <span>팀 달성률%</span>
            </label>
            <label class="pct-chk-label" for="sbShowPersonalPctChk">
              <input type="checkbox" id="sbShowPersonalPctChk" ${sb.show_personal_pct ? "checked" : ""} onchange="onScoreboardPctOptionChange('personal', this.checked)" />
              <span>개인 달성률%</span>
            </label>
          </span>
          <label class="target-inline" for="sbBigMapInput">
            <span>큰맵 치킨</span>
            <input type="number" class="pts-input" id="sbBigMapInput" data-field-key="sb-big-pts" min="0" max="999" value="${sb.big_map_points}" />
          </label>
          <label class="target-inline" for="sbSmallMapInput">
            <span>작은맵 치킨</span>
            <input type="number" class="pts-input" id="sbSmallMapInput" data-field-key="sb-small-pts" min="0" max="999" value="${sb.small_map_points}" />
          </label>
        `;

        const bigInput = document.getElementById("sbBigMapInput");
        if (bigInput) {
          bigInput.addEventListener("input", () => onScoreboardMapPointsChange("big", bigInput.value));
        }

        const smallInput = document.getElementById("sbSmallMapInput");
        if (smallInput) {
          smallInput.addEventListener("input", () => onScoreboardMapPointsChange("small", smallInput.value));
        }

        resetBtn.textContent = `${subMeta.label} 점수판 초기화`;
        resetBtn.disabled = !fullEdit;
        return;
      }

      const meta = getModeMeta();
      const mData = getModeData();
      const allTeams = Array.isArray(mData.teams) ? mData.teams.slice(0, mData.team_count || 2) : [];
      const completedCount = allTeams.filter(t => t && t.completed).length;
      const isCompletedView = teamModeSubTab === "completed";

      info.textContent = `${meta.label} 모드: 팀당 최대 ${meta.max_members}명 · 완료됨 ${completedCount}팀`;
      left.innerHTML = `
        <div class="submode-pills">
          <button type="button" class="pill-btn ${!isCompletedView ? "active" : ""}" onclick="switchTeamModeSubTab('edit')">팀 편성</button>
          <button type="button" class="pill-btn ${isCompletedView ? "active" : ""}" onclick="switchTeamModeSubTab('completed')">완료됨 (${completedCount})</button>
        </div>
        <label for="teamCount"><strong>팀 수 (2~10)</strong></label>
        <input type="number" id="teamCount" data-field-key="team-count-${currentMode}" min="2" max="10" value="${mData.team_count}" ${fullEdit ? "" : "disabled"} />
      `;
      document.getElementById("teamCount").addEventListener("change", (e) => {
        if (!fullEdit) return;
        let val = parseInt(e.target.value, 10);
        if (Number.isNaN(val)) val = 2;
        val = Math.max(2, Math.min(10, val));
        e.target.value = val;
        getModeData().team_count = val;
        renderTeamMode(false);
        queueItemPatch("mode_team_count", { mode: currentMode, team_count: val }, 60);
      });
      resetBtn.textContent = `${meta.label} 초기화`;
      resetBtn.disabled = !fullEdit;
    }

    function switchMode(modeKey) {
      if (currentMode === modeKey) return;
      if (currentMode === "pinball" && modeKey !== "pinball") {
        stopPinballLoop();
      }
      if (canEditCurrentView() && saveTimer) {
        clearTimeout(saveTimer);
        saveTimer = null;
        flushPatchQueue();
      }
      currentMode = modeKey;
      renderTabs();
      renderSettingsBar();
      renderMainContent(false);
    }

    function switchScoreboardSubMode(subModeKey) {
      const sb = getScoreboardData();
      if (sb.active_team_mode === subModeKey) return;
      sb.active_team_mode = subModeKey;
      renderSettingsBar();
      renderScoreboard(false);
      queueItemPatch("sb_meta", { active_team_mode: subModeKey }, 60);
    }

    function onScoreboardPctOptionChange(kind, checked) {
      const sb = getScoreboardData();
      if (kind === "team") {
        sb.show_team_pct = Boolean(checked);
        queueItemPatch("sb_meta", { show_team_pct: sb.show_team_pct }, 60);
      } else if (kind === "personal") {
        sb.show_personal_pct = Boolean(checked);
        queueItemPatch("sb_meta", { show_personal_pct: sb.show_personal_pct }, 60);
      }
      renderScoreboard(false);
    }

    function onScoreboardMapPointsChange(kind, rawVal) {
      const sb = getScoreboardData();
      const parsed = parseChickenIntInput(rawVal, kind === "big" ? 8 : 5);
      if (kind === "big") {
        sb.big_map_points = parsed;
        queueItemPatch("sb_meta", { big_map_points: parsed }, 120);
      } else {
        sb.small_map_points = parsed;
        queueItemPatch("sb_meta", { small_map_points: parsed }, 120);
      }
      refreshAllTeamTotalsInDom(sb.active_team_mode || "solo");
    }

    function onTeamTargetScoreChange(modeKey, tIdx, rawVal) {
      const sb = getScoreboardData();
      const parsed = parseInt(rawVal, 10);
      if (Number.isNaN(parsed) || parsed <= 0) return;
      const cleanVal = setTeamTargetScore(sb, modeKey, tIdx, parsed);
      refreshTeamTotalsDom(modeKey, tIdx);
      queueItemPatch("sb_team_target", { mode: modeKey, t_idx: tIdx, value: cleanVal }, 140);
    }

    function onTeamBulpanChange(modeKey, tIdx, rawVal) {
      const sb = getScoreboardData();
      const parsed = parseInt(rawVal, 10);
      const cleanVal = Number.isNaN(parsed) ? 0 : Math.max(0, Math.min(9999, parsed));
      setTeamBulpanCount(sb, modeKey, tIdx, cleanVal);
      refreshTeamTotalsDom(modeKey, tIdx);
      queueItemPatch("sb_team_bulpan", { mode: modeKey, t_idx: tIdx, value: cleanVal }, 140);
    }

    function renderMainContent(preserveFocus = false) {
      document.body.classList.toggle("mode-scoreboard", !inLobby && currentMode === "scoreboard");
      if (inLobby) {
        stopPinballLoop();
        renderLobby();
        return;
      }
      if (currentMode === "tiers") {
        stopPinballLoop();
        renderTierBoard(preserveFocus);
      } else if (currentMode === "scoreboard") {
        stopPinballLoop();
        renderScoreboard(preserveFocus);
      } else if (currentMode === "pinball") {
        renderTeamDrawTabView(preserveFocus);
      } else {
        stopPinballLoop();
        renderTeamMode(preserveFocus);
      }
    }

    function renderTeamMode(preserveFocus = false) {
      const focusSnap = preserveFocus ? getFocusSnapshot() : null;
      const meta = getModeMeta();
      const mData = getModeData();
      const maxMembers = meta.max_members;
      const container = document.getElementById("mainContent");
      container.innerHTML = "";

      const isCompletedView = teamModeSubTab === "completed";
      const targetIndices = [];
      for (let i = 0; i < mData.team_count; i++) {
        const tObj = (Array.isArray(mData.teams) ? mData.teams[i] : null) || {};
        if (isCompletedView) {
          if (tObj.completed) targetIndices.push(i);
        } else {
          targetIndices.push(i);
        }
      }

      if (isCompletedView && targetIndices.length === 0) {
        container.innerHTML = `
          <div class="card" style="margin-bottom:0;">
            <div class="info-text">완료된 팀이 아직 없습니다. '팀 편성'에서 각 팀 우측의 <strong>완료</strong> 버튼을 누르면 여기에 저장됩니다.</div>
          </div>
        `;
        return;
      }

      targetIndices.forEach(i => {
        const savedTeam = (Array.isArray(mData.teams) ? mData.teams[i] : null) || {};
        const savedMembers = Array.isArray(savedTeam.members) ? savedTeam.members : [];
        const isDone = Boolean(savedTeam.completed);

        const card = document.createElement("div");
        card.className = "card team-card" + (isDone ? " is-completed-team" : "");

        const teamNameKey = `team-name-${currentMode}-${i}`;
        const teamNameVal = (focusSnap && focusSnap.fieldKey === teamNameKey)
          ? focusSnap.value
          : (savedTeam.name || `TEAM ${i + 1}`);

        let rowsHtml = "";
        for (let s = 0; s < maxMembers; s++) {
          const sm = savedMembers[s] || {};
          const nameKey = `member-name-${currentMode}-${i}-${s}`;
          const tierKey = `member-tier-${currentMode}-${i}-${s}`;
          const penKey = `member-pen-${currentMode}-${i}-${s}`;
          const hanKey = `member-han-${currentMode}-${i}-${s}`;
          const ptKey = `member-pt-${currentMode}-${i}-${s}`;

          const nameVal = (focusSnap && focusSnap.fieldKey === nameKey) ? focusSnap.value : (sm.name || "");
          const autoTier = lookupAutoTier(nameVal);
          const tierVal = (focusSnap && focusSnap.fieldKey === tierKey)
            ? focusSnap.value
            : (autoTier || sm.tier || "");
          const penVal = (focusSnap && focusSnap.fieldKey === penKey)
            ? focusSnap.value
            : (sm.penalty !== undefined && sm.penalty !== null && sm.penalty !== "" ? sm.penalty : 0);
          const hanVal = (focusSnap && focusSnap.fieldKey === hanKey)
            ? focusSnap.value
            : (sm.handicap !== undefined && sm.handicap !== null && sm.handicap !== "" ? sm.handicap : 0);
          const ptVal = (focusSnap && focusSnap.fieldKey === ptKey)
            ? focusSnap.value
            : (sm.personal_target !== undefined && sm.personal_target !== null && sm.personal_target !== "" ? sm.personal_target : 0);

          const tierOptions = ['<option value="">티어 선택</option>']
            .concat(state.tiers.map(t => `<option value="${escapeHtml(t)}" ${t === tierVal ? "selected" : ""}>${escapeHtml(t)}</option>`))
            .join("");

          rowsHtml += `
            <div class="member-row">
              <span class="slot-label">멤버 ${s + 1}</span>
              <input type="text" class="member-name" data-field-key="${nameKey}" placeholder="닉네임 입력" value="${escapeHtml(nameVal)}" ${fullEdit ? "" : "disabled"} />
              <select class="member-tier" data-field-key="${tierKey}" ${fullEdit ? "" : "disabled"}>${tierOptions}</select>
              <span class="field-label">감점</span>
              <input type="number" step="any" class="member-penalty stat-num-input" data-field-key="${penKey}" value="${escapeHtml(penVal)}" ${fullEdit ? "" : "disabled"} />
              <span class="field-label">핸디캡</span>
              <input type="number" step="any" class="member-handicap stat-num-input" data-field-key="${hanKey}" value="${escapeHtml(hanVal)}" ${fullEdit ? "" : "disabled"} />
              <span class="field-label">목표킬</span>
              <input type="number" step="any" min="0" class="member-personal-target stat-num-input" data-field-key="${ptKey}" value="${escapeHtml(ptVal)}" ${fullEdit ? "" : "disabled"} />
            </div>
          `;
        }

        const liveMetrics = calculateTeamRosterMetrics(currentMode, i, maxMembers);
        const snap = (isDone && savedTeam.completed_summary) ? savedTeam.completed_summary : liveMetrics;
        const completedStatsHtml = isDone ? `
          <div class="completed-stat-bar">
            <div class="completed-stat-chip">팀 합계:<span>${formatNumberDisplay(snap.teamSum)}</span></div>
            <div class="completed-stat-chip">감점:<span>${formatNumberDisplay(snap.penalty)}</span></div>
            <div class="completed-stat-chip">핸디캡:<span>${formatNumberDisplay(snap.handicap)}</span></div>
            <div class="completed-stat-chip">목표킬 합:<span>${formatNumberDisplay(snap.targetKillSum)}</span></div>
          </div>
        ` : "";

        card.innerHTML = `
          <div class="team-header">
            <div class="team-title-group">
              <span class="team-badge">${i + 1}팀</span>
              <input type="text" class="team-name" data-field-key="${teamNameKey}" value="${escapeHtml(teamNameVal)}" placeholder="TEAM ${i + 1}" ${fullEdit ? "" : "disabled"} />
              ${isDone ? `<span class="done-pill">완료됨</span>` : ""}
            </div>
            <div class="team-right">
              <span class="summary-text">${escapeHtml(savedTeam.summary || "")}</span>
              ${fullEdit ? `
                <button
                  type="button"
                  class="complete-btn ${isDone ? "is-done" : ""}"
                  onclick="toggleTeamComplete('${currentMode}', ${i})"
                >${isDone ? "완료 해제" : "완료"}</button>
              ` : ""}
            </div>
          </div>
          ${rowsHtml}
          ${completedStatsHtml}
        `;

        container.appendChild(card);

        const teamNameInput = card.querySelector(".team-name");
        if (teamNameInput) {
          teamNameInput.addEventListener("input", () => {
            if (!fullEdit) return;
            const nextName = teamNameInput.value.trim() || `TEAM ${i + 1}`;
            const tObj = ensureTeamObject(currentMode, i);
            tObj.name = nextName;
            if (tObj.completed && tObj.completed_summary) {
              tObj.completed_summary.teamName = nextName;
            }
            updateTeamSummary(card, i);
            queueItemPatch("mode_team_name", {
              mode: currentMode,
              t_idx: i,
              name: nextName
            }, 140);
          });
        }

        const memberRows = card.querySelectorAll(".member-row");
        memberRows.forEach((row, sIdx) => {
          const nameInput = row.querySelector(".member-name");
          const tierSelect = row.querySelector(".member-tier");
          const penInput = row.querySelector(".member-penalty");
          const hanInput = row.querySelector(".member-handicap");
          const ptInput = row.querySelector(".member-personal-target");

          if (nameInput) {
            nameInput.addEventListener("input", () => {
              if (!fullEdit) return;
              const cleanName = nameInput.value.trim();
              const slotObj = ensureTeamMemberSlot(currentMode, i, sIdx);
              slotObj.name = cleanName;
              queueItemPatch("mode_member_field", {
                mode: currentMode,
                t_idx: i,
                s_idx: sIdx,
                field: "name",
                value: cleanName
              }, 140);

              const matchedTier = lookupAutoTier(cleanName);
              if (matchedTier && tierSelect && tierSelect.value !== matchedTier) {
                tierSelect.value = matchedTier;
                slotObj.tier = matchedTier;
                queueItemPatch("mode_member_field", {
                  mode: currentMode,
                  t_idx: i,
                  s_idx: sIdx,
                  field: "tier",
                  value: matchedTier
                }, 140);
              }
              const activeTierForRule = matchedTier || (tierSelect ? tierSelect.value : "");
              const statRule = getTierStatRule(activeTierForRule);
              if (statRule) {
                if (penInput) {
                  penInput.value = statRule.penalty;
                  slotObj.penalty = statRule.penalty;
                  queueItemPatch("mode_member_field", {
                    mode: currentMode,
                    t_idx: i,
                    s_idx: sIdx,
                    field: "penalty",
                    value: statRule.penalty
                  }, 140);
                }
                if (ptInput) {
                  ptInput.value = statRule.target;
                  slotObj.personal_target = statRule.target;
                  queueItemPatch("mode_member_field", {
                    mode: currentMode,
                    t_idx: i,
                    s_idx: sIdx,
                    field: "personal_target",
                    value: statRule.target
                  }, 140);
                }
              }
              updateTeamSummary(card, i);
            });
          }

          if (tierSelect) {
            tierSelect.addEventListener("change", () => {
              if (!fullEdit) return;
              const nextTier = tierSelect.value;
              const slotObj = ensureTeamMemberSlot(currentMode, i, sIdx);
              slotObj.tier = nextTier;
              queueItemPatch("mode_member_field", {
                mode: currentMode,
                t_idx: i,
                s_idx: sIdx,
                field: "tier",
                value: nextTier
              }, 80);

              const statRule = getTierStatRule(nextTier);
              if (statRule) {
                if (penInput) {
                  penInput.value = statRule.penalty;
                  slotObj.penalty = statRule.penalty;
                  queueItemPatch("mode_member_field", {
                    mode: currentMode,
                    t_idx: i,
                    s_idx: sIdx,
                    field: "penalty",
                    value: statRule.penalty
                  }, 80);
                }
                if (ptInput) {
                  ptInput.value = statRule.target;
                  slotObj.personal_target = statRule.target;
                  queueItemPatch("mode_member_field", {
                    mode: currentMode,
                    t_idx: i,
                    s_idx: sIdx,
                    field: "personal_target",
                    value: statRule.target
                  }, 80);
                }
              }
              updateTeamSummary(card, i);
            });
          }

          if (penInput) {
            penInput.addEventListener("input", () => {
              if (!fullEdit) return;
              const nextPen = parseDecimalInput(penInput.value);
              const slotObj = ensureTeamMemberSlot(currentMode, i, sIdx);
              slotObj.penalty = nextPen;
              updateTeamSummary(card, i);
              queueItemPatch("mode_member_field", {
                mode: currentMode,
                t_idx: i,
                s_idx: sIdx,
                field: "penalty",
                value: nextPen
              }, 140);
            });
          }

          if (hanInput) {
            hanInput.addEventListener("input", () => {
              if (!fullEdit) return;
              const nextHan = parseDecimalInput(hanInput.value);
              const slotObj = ensureTeamMemberSlot(currentMode, i, sIdx);
              slotObj.handicap = nextHan;
              updateTeamSummary(card, i);
              queueItemPatch("mode_member_field", {
                mode: currentMode,
                t_idx: i,
                s_idx: sIdx,
                field: "handicap",
                value: nextHan
              }, 140);
            });
          }

          if (ptInput) {
            ptInput.addEventListener("input", () => {
              if (!fullEdit) return;
              const nextPt = Math.max(0, parseDecimalInput(ptInput.value));
              const slotObj = ensureTeamMemberSlot(currentMode, i, sIdx);
              slotObj.personal_target = nextPt;
              updateTeamSummary(card, i);
              queueItemPatch("mode_member_field", {
                mode: currentMode,
                t_idx: i,
                s_idx: sIdx,
                field: "personal_target",
                value: nextPt
              }, 140);
            });
          }
        });

        updateTeamSummary(card, i, false);
      });

      if (preserveFocus) {
        restoreFocusSnapshot(focusSnap);
      }
    }

    function updateTeamSummary(card, tIdx, persistSummary = true) {
      const rows = card.querySelectorAll(".member-row");
      let activeMembers = 0;
      let totalPenalty = 0;
      let totalHandicap = 0;
      let totalPersonalTarget = 0;

      rows.forEach(row => {
        const name = row.querySelector(".member-name").value.trim();
        const tier = row.querySelector(".member-tier").value;
        const pen = parseDecimalInput(row.querySelector(".member-penalty").value);
        const han = parseDecimalInput(row.querySelector(".member-handicap").value);
        const pt = Math.max(0, parseDecimalInput(row.querySelector(".member-personal-target").value));
        if (name || tier) activeMembers += 1;
        totalPenalty += pen;
        totalHandicap += han;
        totalPersonalTarget += pt;
      });

      const netScore = totalHandicap - totalPenalty;
      const summaryText = `인원 ${activeMembers}명 | 감점 ${formatNumberDisplay(totalPenalty)} · 핸디캡 ${formatNumberDisplay(totalHandicap)} · 목표킬합 ${formatNumberDisplay(totalPersonalTarget)} | 팀 합계 ${formatNumberDisplay(netScore)}`;
      card.querySelector(".summary-text").textContent = summaryText;

      if (typeof tIdx === "number") {
        const tObj = ensureTeamObject(currentMode, tIdx);
        if (tObj.summary !== summaryText) {
          tObj.summary = summaryText;
          if (persistSummary && fullEdit) {
            queueItemPatch("mode_team_summary", {
              mode: currentMode,
              t_idx: tIdx,
              summary: summaryText
            }, 180);
          }
        }
        if (tObj.completed) {
          const metrics = calculateTeamRosterMetrics(currentMode, tIdx, rows.length || 4);
          tObj.completed_summary = metrics;
          const bar = card.querySelector(".completed-stat-bar");
          if (bar) {
            bar.innerHTML = `
              <div class="completed-stat-chip">팀 합계:<span>${formatNumberDisplay(metrics.teamSum)}</span></div>
              <div class="completed-stat-chip">감점:<span>${formatNumberDisplay(metrics.penalty)}</span></div>
              <div class="completed-stat-chip">핸디캡:<span>${formatNumberDisplay(metrics.handicap)}</span></div>
              <div class="completed-stat-chip">목표킬 합:<span>${formatNumberDisplay(metrics.targetKillSum)}</span></div>
            `;
          }
        }
      }
    }

    function renderTierBoard(preserveFocus = false) {
      const focusSnap = preserveFocus ? getFocusSnapshot() : null;
      const board = getTierBoard();
      const container = document.getElementById("mainContent");
      container.innerHTML = "";

      const groupsWrap = document.createElement("div");
      groupsWrap.className = "tier-groups-wrap";

      state.tier_groups.forEach(groupObj => {
        const groupCard = document.createElement("div");
        groupCard.className = "tier-group-card";

        const subTiers = groupObj.tiers || [];
        let groupTotal = 0;
        subTiers.forEach(st => {
          groupTotal += (board[st] || []).length;
        });

        const colsClass = subTiers.length === 1 ? "cols-1" : "cols-4";
        const colsHtml = subTiers.map(tier => {
          const players = board[tier] || [];
          const shortTitle = tier.startsWith(groupObj.group + " ")
            ? tier.slice(groupObj.group.length + 1)
            : tier;

          const itemsHtml = players.map(name => `
            <div class="vertical-member-item">
              <span class="vertical-member-name" title="${escapeHtml(name)}">${escapeHtml(name)}</span>
              ${fullEdit ? `<button type="button" class="chip-del" title="삭제" onclick="removeTierPlayer('${escapeHtml(tier)}', '${escapeHtml(name)}')">×</button>` : ""}
            </div>
          `).join("");

          const fieldKey = `tier-add-${tier}`;
          const draftVal = (focusSnap && focusSnap.fieldKey === fieldKey) ? focusSnap.value : "";

          return `
            <div class="subtier-col">
              <div>
                <div class="subtier-col-header">${escapeHtml(shortTitle)} (${players.length})</div>
                <div class="subtier-vertical-list">${itemsHtml}</div>
              </div>
              <div class="subtier-add-box">
                <input
                  type="text"
                  class="subtier-add-input"
                  data-field-key="${escapeHtml(fieldKey)}"
                  placeholder="${fullEdit ? "이름" : "잠김"}"
                  value="${escapeHtml(draftVal)}"
                  ${fullEdit ? "" : "disabled"}
                />
                <button type="button" class="subtier-add-btn" data-tier="${escapeHtml(tier)}" ${fullEdit ? "" : "disabled"}>+</button>
              </div>
            </div>
          `;
        }).join("");

        groupCard.innerHTML = `
          <div class="tier-group-banner">
            <span>${escapeHtml(groupObj.group)}</span>
            <span class="tier-group-count">총 ${groupTotal}명</span>
          </div>
          <div class="subtier-cols ${colsClass}">
            ${colsHtml}
          </div>
        `;

        groupsWrap.appendChild(groupCard);
      });

      container.appendChild(groupsWrap);

      groupsWrap.querySelectorAll(".subtier-add-box").forEach(box => {
        const input = box.querySelector(".subtier-add-input");
        const btn = box.querySelector(".subtier-add-btn");
        if (!input || !btn) return;
        const tier = btn.dataset.tier;
        const handleAdd = () => {
          if (!fullEdit) return;
          const name = input.value.trim();
          if (!name) return;
          addTierPlayer(tier, name);
        };
        btn.addEventListener("click", handleAdd);
        input.addEventListener("keydown", (e) => {
          if (e.key === "Enter") {
            e.preventDefault();
            handleAdd();
          }
        });
      });

      if (preserveFocus) {
        restoreFocusSnapshot(focusSnap);
      }
    }

    function addTierPlayer(tier, name) {
      if (!fullEdit) return;
      const clean = name.trim();
      if (!clean) return;
      const board = getTierBoard();
      state.tiers.forEach(t => {
        board[t] = (board[t] || []).filter(item => item !== clean);
      });
      board[tier].push(clean);
      renderTierBoard(false);
      queueItemPatch("tier_add_player", { tier, name: clean }, 50);
    }

    function removeTierPlayer(tier, name) {
      if (!fullEdit) return;
      const board = getTierBoard();
      board[tier] = (board[tier] || []).filter(item => item !== name);
      renderTierBoard(false);
      queueItemPatch("tier_remove_player", { tier, name }, 50);
    }

    function getTeamRosterForScoreboard(modeKey, tIdx, maxMembers) {
      const mData = getModeData(modeKey);
      const savedTeam = (mData.teams && mData.teams[tIdx]) || {};
      const teamName = (savedTeam.name || "").trim() || `TEAM ${tIdx + 1}`;
      const savedMembers = savedTeam.members || [];
      const members = [];

      for (let s = 0; s < maxMembers; s++) {
        const sm = savedMembers[s] || {};
        const name = (sm.name || "").trim() || `멤버 ${s + 1}`;
        const penalty = parseFloat(sm.penalty) || 0;
        const handicap = parseFloat(sm.handicap) || 0;
        const personalTarget = Math.max(0, parseFloat(sm.personal_target) || 0);
        members.push({
          slot: s + 1,
          name,
          penalty,
          handicap,
          personalTarget
        });
      }
      return { teamName, members };
    }

    function getRoundEntry(modeKey, tIdx, rNum) {
      const sb = getScoreboardData();
      const modeRounds = sb.rounds_by_mode[modeKey] || {};
      const tObj = modeRounds[`t${tIdx}`] || {};
      const rObj = tObj[`r${rNum}`] || {};
      return {
        mapName: typeof rObj.map_name === "string" ? rObj.map_name : "",
        kills: Array.isArray(rObj.kills) ? rObj.kills : [],
        deaths: Array.isArray(rObj.deaths) ? rObj.deaths : [],
        bigMap: Boolean(rObj.big_map),
        smallMap: Boolean(rObj.small_map)
      };
    }

    function setRoundMapNameValue(modeKey, tIdx, rNum, val) {
      const sb = getScoreboardData();
      const tKey = `t${tIdx}`;
      const rKey = `r${rNum}`;
      if (!sb.rounds_by_mode[modeKey][tKey]) sb.rounds_by_mode[modeKey][tKey] = {};
      if (!sb.rounds_by_mode[modeKey][tKey][rKey]) {
        sb.rounds_by_mode[modeKey][tKey][rKey] = {
          map_name: "",
          kills: [],
          deaths: [],
          big_map: false,
          small_map: false
        };
      }
      sb.rounds_by_mode[modeKey][tKey][rKey].map_name = String(val ?? "").trim();
    }

    function setRoundKillValue(modeKey, tIdx, rNum, sIdx, val) {
      const sb = getScoreboardData();
      const tKey = `t${tIdx}`;
      const rKey = `r${rNum}`;
      if (!sb.rounds_by_mode[modeKey][tKey]) sb.rounds_by_mode[modeKey][tKey] = {};
      if (!sb.rounds_by_mode[modeKey][tKey][rKey]) {
        sb.rounds_by_mode[modeKey][tKey][rKey] = { map_name: "", kills: [], deaths: [], big_map: false, small_map: false };
      }
      const entry = sb.rounds_by_mode[modeKey][tKey][rKey];
      if (!Array.isArray(entry.kills)) entry.kills = [];
      entry.kills[sIdx] = val;
    }

    function setRoundDeathValue(modeKey, tIdx, rNum, sIdx, checked) {
      const sb = getScoreboardData();
      const tKey = `t${tIdx}`;
      const rKey = `r${rNum}`;
      if (!sb.rounds_by_mode[modeKey][tKey]) sb.rounds_by_mode[modeKey][tKey] = {};
      if (!sb.rounds_by_mode[modeKey][tKey][rKey]) {
        sb.rounds_by_mode[modeKey][tKey][rKey] = { map_name: "", kills: [], deaths: [], big_map: false, small_map: false };
      }
      const entry = sb.rounds_by_mode[modeKey][tKey][rKey];
      if (!Array.isArray(entry.deaths)) entry.deaths = [];
      entry.deaths[sIdx] = Boolean(checked);
    }

    function setRoundMapValue(modeKey, tIdx, rNum, field, checked) {
      const sb = getScoreboardData();
      const tKey = `t${tIdx}`;
      const rKey = `r${rNum}`;
      if (!sb.rounds_by_mode[modeKey][tKey]) sb.rounds_by_mode[modeKey][tKey] = {};
      if (!sb.rounds_by_mode[modeKey][tKey][rKey]) {
        sb.rounds_by_mode[modeKey][tKey][rKey] = { map_name: "", kills: [], deaths: [], big_map: false, small_map: false };
      }
      const entry = sb.rounds_by_mode[modeKey][tKey][rKey];
      entry[field] = Boolean(checked);
    }

    function computeRoundScore(modeKey, tIdx, rNum, members) {
      const sb = getScoreboardData();
      const bigPts = sb.big_map_points ?? 8;
      const smallPts = sb.small_map_points ?? 5;
      const entry = getRoundEntry(modeKey, tIdx, rNum);

      let score = 0;
      for (let s = 0; s < members.length; s++) {
        const raw = entry.kills[s];
        const k = parseFloat(raw);
        if (!Number.isNaN(k)) score += k;
        if (entry.deaths[s]) {
          score -= members[s].penalty;
        }
      }
      if (entry.bigMap) score += bigPts;
      if (entry.smallMap) score += smallPts;
      return score;
    }

    function computeTeamTotals(modeKey, tIdx, members) {
      const sb = getScoreboardData();
      const maxRounds = state.max_rounds || 50;
      const bigPts = sb.big_map_points ?? 8;
      const smallPts = sb.small_map_points ?? 5;
      let totalKills = 0;
      let totalPenalties = 0;
      let totalChickens = 0;
      let totalChickenPoints = 0;
      const memberTotals = members.map(() => 0);

      for (let r = 1; r <= maxRounds; r++) {
        const entry = getRoundEntry(modeKey, tIdx, r);
        for (let s = 0; s < members.length; s++) {
          const k = parseFloat(entry.kills[s]);
          if (!Number.isNaN(k)) {
            totalKills += k;
            memberTotals[s] += k;
          }
          if (entry.deaths[s]) {
            totalPenalties += members[s].penalty;
            memberTotals[s] -= members[s].penalty;
          }
        }
        if (entry.bigMap) {
          totalChickens += 1;
          totalChickenPoints += bigPts;
        }
        if (entry.smallMap) {
          totalChickens += 1;
          totalChickenPoints += smallPts;
        }
      }

      const handicapTotal = members.reduce((acc, m) => acc + (parseFloat(m.handicap) || 0), 0);
      const personalTargets = members.map(m => Math.max(0, parseFloat(m.personalTarget) || 0));
      const personalTargetSum = personalTargets.reduce((acc, v) => acc + v, 0);
      const teamTarget = getTeamTargetScore(sb, modeKey, tIdx);
      const bulpanCount = getTeamBulpanCount(sb, modeKey, tIdx);

      const finalScore = totalKills - totalPenalties + totalChickenPoints + handicapTotal;
      const teamPct = teamTarget > 0 ? (finalScore / teamTarget) * 100 : 0;
      const personalPcts = members.map((m, idx) => {
        const pt = personalTargets[idx];
        if (pt <= 0) return null;
        return (memberTotals[idx] / pt) * 100;
      });
      const avgPersonalPct = personalTargetSum > 0 ? (totalKills / personalTargetSum) * 100 : 0;

      return {
        totalKills,
        totalPenalties,
        totalChickens,
        totalChickenPoints,
        handicapTotal,
        bulpanCount,
        finalScore,
        memberTotals,
        teamTarget,
        teamPct,
        personalTargets,
        personalTargetSum,
        personalPcts,
        avgPersonalPct
      };
    }

    function formatSignedNumber(n) {
      const val = Number(n) || 0;
      const txt = formatNumberDisplay(val);
      return val > 0 ? `+${txt}` : txt;
    }

    function renderMefunCkBoardHtml(modeKey, teamCount, maxMembers) {
      const sb = getScoreboardData();
      const showBulpan = hasBulpanFeature(currentChannel);

      const allTeams = [];
      for (let idx = 0; idx < teamCount; idx++) {
        const roster = getTeamRosterForScoreboard(modeKey, idx, maxMembers);
        const totals = computeTeamTotals(modeKey, idx, roster.members);
        allTeams.push({
          tIdx: idx,
          teamName: roster.teamName,
          members: roster.members,
          totals
        });
      }

      const rankedList = [...allTeams].sort((a, b) => {
        if (Math.abs(b.totals.teamPct - a.totals.teamPct) > 1e-6) {
          return b.totals.teamPct - a.totals.teamPct;
        }
        if (Math.abs(b.totals.finalScore - a.totals.finalScore) > 1e-6) {
          return b.totals.finalScore - a.totals.finalScore;
        }
        return a.tIdx - b.tIdx;
      });

      const rankIcon = (rankIdx) => {
        if (rankIdx === 0) return "🥇";
        if (rankIdx === 1) return "🥈";
        if (rankIdx === 2) return "🥉";
        return `${rankIdx + 1}위`;
      };

      const boardsHtml = allTeams.map(team => {
        const { tIdx, members, totals } = team;
        const accentBg = getTeamAccentColor(tIdx);
        const remainingKills = totals.teamTarget - totals.finalScore;
        const remainLabel = remainingKills >= 0
          ? `${formatNumberDisplay(remainingKills)}킬`
          : `+${formatNumberDisplay(Math.abs(remainingKills))}킬 초과`;

        const memberRowsHtml = members.map((m, sIdx) => {
          const scoreTxt = formatNumberDisplay(totals.memberTotals[sIdx]);
          const pt = totals.personalTargets[sIdx];
          const rightTxt = (sb.show_personal_pct && pt > 0)
            ? `${scoreTxt}킬 (${formatPercentDisplay(totals.personalPcts[sIdx])})`
            : `${scoreTxt}킬`;
          return `
            <div class="mefun-ck-member-row">
              <span class="mefun-ck-member-name" title="${escapeHtml(m.name)}">${escapeHtml(m.name)}</span>
              <span class="mefun-ck-member-score">${escapeHtml(rightTxt)}</span>
            </div>
          `;
        }).join("");

        const rivalRowsHtml = rankedList.map((rt, rankIdx) => {
          const isMe = rt.tIdx === tIdx;
          return `
            <div class="mefun-ck-rival-row ${isMe ? "is-my-team" : ""}">
              <div class="mefun-ck-rival-left">
                <span class="mefun-ck-rank">${rankIcon(rankIdx)}</span>
                <span class="mefun-ck-rival-name" title="${escapeHtml(rt.teamName)}">${escapeHtml(rt.teamName)}</span>
                <span class="mefun-ck-rival-score">${formatNumberDisplay(rt.totals.finalScore)}/${formatNumberDisplay(rt.totals.teamTarget)}</span>
              </div>
              <span class="mefun-ck-rival-pct">${formatPercentDisplay(rt.totals.teamPct)}</span>
            </div>
          `;
        }).join("");

        const bulpanFootPart = showBulpan
          ? `<span>불판: ${formatNumberDisplay(totals.bulpanCount)}</span>`
          : "";

        return `
          <div class="mefun-ck-shell board-fixed-light" style="--team-accent-bg:${accentBg};">
            <div class="mefun-ck-grid">
              <div class="mefun-ck-left">
                <div class="mefun-ck-goal-top">
                  <div class="mefun-ck-small-lbl">목표킬: ${formatNumberDisplay(totals.teamTarget)}킬</div>
                  <div class="mefun-ck-big-val">현재: ${formatNumberDisplay(totals.finalScore)}킬</div>
                </div>
                <div class="mefun-ck-left-body">
                  <div class="mefun-ck-members">
                    ${memberRowsHtml}
                  </div>
                  <div class="mefun-ck-bonus-foot">
                    <span>치킨: ${formatNumberDisplay(totals.totalChickens)}</span>
                    <span>핸디: ${formatSignedNumber(totals.handicapTotal)}</span>
                    ${bulpanFootPart}
                  </div>
                </div>
              </div>
              <div class="mefun-ck-right">
                <div class="mefun-ck-right-top">
                  <div class="mefun-ck-stat-cell">
                    <div class="mefun-ck-small-lbl">남은킬</div>
                    <div class="mefun-ck-big-val">${escapeHtml(remainLabel)}</div>
                  </div>
                  <div class="mefun-ck-stat-cell">
                    <div class="mefun-ck-small-lbl">달성률</div>
                    <div class="mefun-ck-big-val">${formatPercentDisplay(totals.teamPct)}</div>
                  </div>
                </div>
                <div class="mefun-ck-rivals">
                  ${rivalRowsHtml}
                </div>
              </div>
            </div>
          </div>
        `;
      }).join("");

      return boardsHtml;
    }

    function renderSingleMefunCkBoardCard(modeKey, tIdx, teamCount, maxMembers) {
      const sb = getScoreboardData();
      const showBulpan = hasBulpanFeature(currentChannel);
      const allTeams = [];
      for (let idx = 0; idx < teamCount; idx++) {
        const roster = getTeamRosterForScoreboard(modeKey, idx, maxMembers);
        const totals = computeTeamTotals(modeKey, idx, roster.members);
        allTeams.push({
          tIdx: idx,
          teamName: roster.teamName,
          members: roster.members,
          totals
        });
      }

      const rankedList = [...allTeams].sort((a, b) => {
        if (Math.abs(b.totals.teamPct - a.totals.teamPct) > 1e-6) {
          return b.totals.teamPct - a.totals.teamPct;
        }
        if (Math.abs(b.totals.finalScore - a.totals.finalScore) > 1e-6) {
          return b.totals.finalScore - a.totals.finalScore;
        }
        return a.tIdx - b.tIdx;
      });

      const rankIcon = (rankIdx) => {
        if (rankIdx === 0) return "🥇";
        if (rankIdx === 1) return "🥈";
        if (rankIdx === 2) return "🥉";
        return `${rankIdx + 1}위`;
      };

      const team = allTeams[tIdx];
      if (!team) return "";
      const { members, totals } = team;
      const accentBg = getTeamAccentColor(tIdx);
      const remainingKills = totals.teamTarget - totals.finalScore;
      const remainLabel = remainingKills >= 0
        ? `${formatNumberDisplay(remainingKills)}킬`
        : `+${formatNumberDisplay(Math.abs(remainingKills))}킬 초과`;

      const memberRowsHtml = members.map((m, sIdx) => {
        const scoreTxt = formatNumberDisplay(totals.memberTotals[sIdx]);
        const pt = totals.personalTargets[sIdx];
        const rightTxt = (sb.show_personal_pct && pt > 0)
          ? `${scoreTxt}킬 (${formatPercentDisplay(totals.personalPcts[sIdx])})`
          : `${scoreTxt}킬`;
        return `
          <div class="mefun-ck-member-row">
            <span class="mefun-ck-member-name" title="${escapeHtml(m.name)}">${escapeHtml(m.name)}</span>
            <span class="mefun-ck-member-score">${escapeHtml(rightTxt)}</span>
          </div>
        `;
      }).join("");

      const rivalRowsHtml = rankedList.map((rt, rankIdx) => {
        const isMe = rt.tIdx === tIdx;
        return `
          <div class="mefun-ck-rival-row ${isMe ? "is-my-team" : ""}">
            <div class="mefun-ck-rival-left">
              <span class="mefun-ck-rank">${rankIcon(rankIdx)}</span>
              <span class="mefun-ck-rival-name" title="${escapeHtml(rt.teamName)}">${escapeHtml(rt.teamName)}</span>
              <span class="mefun-ck-rival-score">${formatNumberDisplay(rt.totals.finalScore)}/${formatNumberDisplay(rt.totals.teamTarget)}</span>
            </div>
            <span class="mefun-ck-rival-pct">${formatPercentDisplay(rt.totals.teamPct)}</span>
          </div>
        `;
      }).join("");

      const bulpanFootPart = showBulpan
        ? `<span>불판: ${formatNumberDisplay(totals.bulpanCount)}</span>`
        : "";

      return `
        <div class="mefun-ck-shell board-fixed-light" style="--team-accent-bg:${accentBg};">
          <div class="mefun-ck-grid">
            <div class="mefun-ck-left">
              <div class="mefun-ck-goal-top">
                <div class="mefun-ck-small-lbl">목표킬: ${formatNumberDisplay(totals.teamTarget)}킬</div>
                <div class="mefun-ck-big-val">현재: ${formatNumberDisplay(totals.finalScore)}킬</div>
              </div>
              <div class="mefun-ck-left-body">
                <div class="mefun-ck-members">
                  ${memberRowsHtml}
                </div>
                <div class="mefun-ck-bonus-foot">
                  <span>치킨: ${formatNumberDisplay(totals.totalChickens)}</span>
                  <span>핸디: ${formatSignedNumber(totals.handicapTotal)}</span>
                  ${bulpanFootPart}
                </div>
              </div>
            </div>
            <div class="mefun-ck-right">
              <div class="mefun-ck-right-top">
                <div class="mefun-ck-stat-cell">
                  <div class="mefun-ck-small-lbl">남은킬</div>
                  <div class="mefun-ck-big-val">${escapeHtml(remainLabel)}</div>
                </div>
                <div class="mefun-ck-stat-cell">
                  <div class="mefun-ck-small-lbl">달성률</div>
                  <div class="mefun-ck-big-val">${formatPercentDisplay(totals.teamPct)}</div>
                </div>
              </div>
              <div class="mefun-ck-rivals">
                ${rivalRowsHtml}
              </div>
            </div>
          </div>
        </div>
      `;
    }

    function renderComparisonBoardHtml(modeKey, teamCount, maxMembers) {
      if (isMefunCkChannel(currentChannel)) {
        return renderMefunCkBoardHtml(modeKey, teamCount, maxMembers);
      }

      const sb = getScoreboardData();
      const cols = [];

      for (let tIdx = 0; tIdx < teamCount; tIdx++) {
        const accentBg = getTeamAccentColor(tIdx);
        const roster = getTeamRosterForScoreboard(modeKey, tIdx, maxMembers);
        const totals = computeTeamTotals(modeKey, tIdx, roster.members);
        const goalSubHtml = sb.show_team_pct
          ? `<div class="vs-col-goal-sub">${formatNumberDisplay(totals.finalScore)} / ${formatNumberDisplay(totals.teamTarget)} (${formatPercentDisplay(totals.teamPct)})</div>`
          : "";

        const memberLines = roster.members.map((m, sIdx) => {
          const mScore = formatNumberDisplay(totals.memberTotals[sIdx]);
          const pt = totals.personalTargets[sIdx];
          if (sb.show_personal_pct && pt > 0) {
            const pPct = formatPercentDisplay(totals.personalPcts[sIdx]);
            return `<div class="vs-member-line">${escapeHtml(m.name)} (${mScore}/${formatNumberDisplay(pt)} · ${pPct})</div>`;
          }
          return `<div class="vs-member-line">${escapeHtml(m.name)} (${mScore})</div>`;
        }).join("");

        cols.push(`
          <div class="vs-team-col" style="--team-accent-bg:${accentBg};">
            <div class="vs-col-header">
              <div>${escapeHtml(roster.teamName)}</div>
              ${goalSubHtml}
            </div>
            <div class="vs-members-box">
              ${memberLines}
            </div>
            <div class="vs-foot-row">
              <span>치킨 ${formatNumberDisplay(totals.totalChickens)}</span>
              <span>총점 ${formatNumberDisplay(totals.finalScore)}</span>
            </div>
          </div>
        `);
      }

      return `<div class="vs-compare-shell board-fixed-light">${cols.join("")}</div>`;
    }

    function resetSingleTeamScoreboard(modeKey, tIdx) {
      const sb = getScoreboardData();
      sb.rounds_by_mode[modeKey][`t${tIdx}`] = {};
      if (!isMefunCkChannel(currentChannel)) {
        setTeamBulpanCount(sb, modeKey, tIdx, 0);
      }
      renderScoreboard(false);
      queueItemPatch("sb_reset_team", { mode: modeKey, t_idx: tIdx }, 40);
      const statusEl = document.getElementById("saveStatus");
      if (statusEl) statusEl.textContent = `${tIdx + 1}팀 점수 초기화 완료`;
    }

    function renderScoreboard(preserveFocus = false) {
      const focusSnap = preserveFocus ? getFocusSnapshot() : null;
      const sb = getScoreboardData();
      const modeKey = sb.active_team_mode || "solo";
      const isMefun = isMefunCkChannel(currentChannel);
      const showBulpan = hasBulpanFeature(currentChannel);
      const subMeta = getTeamModeMeta(modeKey);
      const maxMembers = subMeta.max_members || 1;
      const mData = getModeData(modeKey);
      const teamCount = mData.team_count || 2;
      const maxRounds = state.max_rounds || 50;

      const container = document.getElementById("mainContent");
      container.innerHTML = "";

      const shell = document.createElement("div");
      shell.className = "sb-section-shell";

      const summaryGrid = document.createElement("div");
      summaryGrid.className = "sb-summary-grid";
      for (let t = 0; t < teamCount; t++) {
        const roster = getTeamRosterForScoreboard(modeKey, t, maxMembers);
        const totals = computeTeamTotals(modeKey, t, roster.members);
        const mini = document.createElement("div");
        mini.className = "sb-mini-card";
        mini.id = `sb-mini-card-${modeKey}-${t}`;
        mini.innerHTML = `
          <span class="sb-mini-name" title="${escapeHtml(roster.teamName)}">${escapeHtml(roster.teamName)}</span>
          <span class="sb-mini-right">
            <span class="sb-mini-score" id="sb-mini-score-${modeKey}-${t}">${formatNumberDisplay(totals.finalScore)} / ${formatNumberDisplay(totals.teamTarget)}</span>
            <span class="sb-mini-pct-pill" id="sb-mini-pct-${modeKey}-${t}" style="display:${sb.show_team_pct ? "inline-block" : "none"}; font-size:11px; font-weight:800; color:var(--text-strong);">(${formatPercentDisplay(totals.teamPct)})</span>
          </span>
        `;
        summaryGrid.appendChild(mini);
      }
      shell.appendChild(summaryGrid);

      if (!isMefun && sb.view_style === "board") {
        const boardSection = document.createElement("div");
        boardSection.id = "sbComparisonBoardContainer";
        boardSection.innerHTML = renderComparisonBoardHtml(modeKey, teamCount, maxMembers);
        shell.appendChild(boardSection);
        container.appendChild(shell);
        if (preserveFocus) restoreFocusSnapshot(focusSnap);
        return;
      }

      for (let t = 0; t < teamCount; t++) {
        const roster = getTeamRosterForScoreboard(modeKey, t, maxMembers);
        const totals = computeTeamTotals(modeKey, t, roster.members);

        const rowWrap = document.createElement("div");
        rowWrap.className = "sb-team-row";

        const teamCard = document.createElement("div");
        teamCard.className = "sb-team-card";
        teamCard.id = `sb-team-card-${modeKey}-${t}`;

        const memberHeaders = roster.members.map((m, sIdx) => {
          const penBadge = m.penalty !== 0 ? `<span class="pen-tag">(-${formatNumberDisplay(m.penalty)})</span>` : "";
          const pt = totals.personalTargets[sIdx];
          const pctLine = (sb.show_personal_pct && pt > 0)
            ? `<div id="sb-m-pct-${modeKey}-${t}-${sIdx}" style="font-size:10px; color:#38bdf8; font-weight:700;">${formatPercentDisplay(totals.personalPcts[sIdx])}</div>`
            : `<div id="sb-m-pct-${modeKey}-${t}-${sIdx}" style="display:none;"></div>`;
          return `<th colspan="2">${escapeHtml(m.name)} ${penBadge}${pctLine}</th>`;
        }).join("");

        const subHeaders = roster.members.map(() => `<th>킬</th><th>사망</th>`).join("");

        let bodyRows = "";
        for (let r = 1; r <= maxRounds; r++) {
          const entry = getRoundEntry(modeKey, t, r);
          const roundScore = computeRoundScore(modeKey, t, r, roster.members);
          const mapNameKey = `sb-mapname-${modeKey}-${t}-${r}`;
          const mapNameVal = (focusSnap && focusSnap.fieldKey === mapNameKey)
            ? focusSnap.value
            : (entry.mapName || "");

          const memberCells = roster.members.map((m, sIdx) => {
            const killFieldKey = `sb-kill-${modeKey}-${t}-${r}-${sIdx}`;
            const rawKill = (focusSnap && focusSnap.fieldKey === killFieldKey)
              ? focusSnap.value
              : (entry.kills[sIdx] !== undefined && entry.kills[sIdx] !== null ? entry.kills[sIdx] : "");
            const isDead = Boolean(entry.deaths[sIdx]);

            return `
              <td>
                <input
                  type="number"
                  step="any"
                  class="kill-input"
                  data-field-key="${killFieldKey}"
                  data-mode="${modeKey}"
                  data-t-idx="${t}"
                  data-r-num="${r}"
                  data-s-idx="${sIdx}"
                  value="${escapeHtml(rawKill)}"
                />
              </td>
              <td>
                <div class="death-cell-wrap">
                  <input
                    type="checkbox"
                    class="death-chk"
                    data-mode="${modeKey}"
                    data-t-idx="${t}"
                    data-r-num="${r}"
                    data-s-idx="${sIdx}"
                    ${isDead ? "checked" : ""}
                  />
                </div>
              </td>
            `;
          }).join("");

          bodyRows += `
            <tr data-round-row="${r}">
              <td class="round-col">${r}R</td>
              <td class="map-col">
                <input
                  type="text"
                  class="map-name-input"
                  data-field-key="${mapNameKey}"
                  data-mode="${modeKey}"
                  data-t-idx="${t}"
                  data-r-num="${r}"
                  placeholder="맵"
                  value="${escapeHtml(mapNameVal)}"
                />
              </td>
              ${memberCells}
              <td>
                <div class="map-chk-group">
                  <label class="map-chk-label">
                    <input
                      type="checkbox"
                      class="map-chk"
                      data-map-field="big_map"
                      data-mode="${modeKey}"
                      data-t-idx="${t}"
                      data-r-num="${r}"
                      ${entry.bigMap ? "checked" : ""}
                    />
                    <span>큰맵</span>
                  </label>
                  <label class="map-chk-label">
                    <input
                      type="checkbox"
                      class="map-chk"
                      data-map-field="small_map"
                      data-mode="${modeKey}"
                      data-t-idx="${t}"
                      data-r-num="${r}"
                      ${entry.smallMap ? "checked" : ""}
                    />
                    <span>작은맵</span>
                  </label>
                </div>
              </td>
              <td class="round-sum-cell" id="sb-rsum-${modeKey}-${t}-${r}">${formatNumberDisplay(roundScore)}</td>
            </tr>
          `;
        }

        const teamTargetFieldKey = `sb-team-target-${modeKey}-${t}`;
        const teamTargetVal = (focusSnap && focusSnap.fieldKey === teamTargetFieldKey)
          ? focusSnap.value
          : totals.teamTarget;

        const teamBulpanFieldKey = `sb-team-bulpan-${modeKey}-${t}`;
        const teamBulpanVal = (focusSnap && focusSnap.fieldKey === teamBulpanFieldKey)
          ? focusSnap.value
          : totals.bulpanCount;

        const bulpanControlHtml = showBulpan ? `
          <label class="team-target-inline" for="${teamBulpanFieldKey}">
            <span>불판</span>
            <input
              type="number"
              class="bulpan-input"
              id="${teamBulpanFieldKey}"
              data-field-key="${teamBulpanFieldKey}"
              data-team-bulpan="1"
              data-mode="${modeKey}"
              data-t-idx="${t}"
              min="0"
              max="9999"
              value="${escapeHtml(teamBulpanVal)}"
            />
          </label>
        ` : "";

        teamCard.innerHTML = `
          <div class="sb-team-top">
            <div class="sb-team-title-wrap">
              <span class="sb-team-title">${t + 1}팀 · ${escapeHtml(roster.teamName)}</span>
              <label class="team-target-inline" for="${teamTargetFieldKey}">
                <span>목표</span>
                <input
                  type="number"
                  class="target-input"
                  id="${teamTargetFieldKey}"
                  data-field-key="${teamTargetFieldKey}"
                  data-team-target="1"
                  data-mode="${modeKey}"
                  data-t-idx="${t}"
                  min="1"
                  max="999999"
                  value="${escapeHtml(teamTargetVal)}"
                />
              </label>
              ${bulpanControlHtml}
              <button type="button" class="danger mini-reset-btn" onclick="resetSingleTeamScoreboard('${modeKey}', ${t})">초기화</button>
            </div>
            <div class="sb-team-totals" id="sb-ttot-${modeKey}-${t}">
              <span>킬: ${formatNumberDisplay(totals.totalKills)}</span>
              <span>감점: -${formatNumberDisplay(totals.totalPenalties)}</span>
              <span>치킨: +${formatNumberDisplay(totals.totalChickenPoints)}</span>
              <span>핸디: ${formatSignedNumber(totals.handicapTotal)}</span>
              <strong>총점: ${formatNumberDisplay(totals.finalScore)}</strong>
              <strong class="sb-pct-pill" style="display:${sb.show_team_pct ? "inline-block" : "none"}; color:var(--text-strong);">달성률: ${formatPercentDisplay(totals.teamPct)}</strong>
            </div>
          </div>
          <div class="sb-table-wrap">
            <table class="sb-table">
              <thead>
                <tr>
                  <th rowspan="2" class="round-col">R</th>
                  <th rowspan="2" class="map-col">맵</th>
                  ${memberHeaders}
                  <th rowspan="2">치킨</th>
                  <th rowspan="2">합계</th>
                </tr>
                <tr>
                  ${subHeaders}
                </tr>
              </thead>
              <tbody>
                ${bodyRows}
              </tbody>
            </table>
          </div>
        `;

        rowWrap.appendChild(teamCard);

        if (isMefun) {
          const boardSide = document.createElement("div");
          boardSide.className = "sb-team-board-side";
          boardSide.id = `sb-team-board-side-${modeKey}-${t}`;
          boardSide.innerHTML = renderSingleMefunCkBoardCard(modeKey, t, teamCount, maxMembers);
          rowWrap.appendChild(boardSide);
        }

        shell.appendChild(rowWrap);
      }

      container.appendChild(shell);

      shell.querySelectorAll('input[data-team-target="1"]').forEach(inp => {
        inp.addEventListener("input", () => {
          const mKey = inp.dataset.mode;
          const tIdx = parseInt(inp.dataset.tIdx, 10);
          onTeamTargetScoreChange(mKey, tIdx, inp.value);
        });
      });

      shell.querySelectorAll('input[data-team-bulpan="1"]').forEach(inp => {
        inp.addEventListener("input", () => {
          const mKey = inp.dataset.mode;
          const tIdx = parseInt(inp.dataset.tIdx, 10);
          onTeamBulpanChange(mKey, tIdx, inp.value);
        });
      });

      shell.querySelectorAll(".map-name-input").forEach(inp => {
        inp.addEventListener("input", () => {
          const mKey = inp.dataset.mode;
          const tIdx = parseInt(inp.dataset.tIdx, 10);
          const rNum = parseInt(inp.dataset.rNum, 10);
          setRoundMapNameValue(mKey, tIdx, rNum, inp.value);
          queueItemPatch("sb_map_name", {
            mode: mKey,
            t_idx: tIdx,
            r_num: rNum,
            value: inp.value
          }, 140);
        });
      });

      shell.querySelectorAll(".kill-input").forEach(inp => {
        inp.addEventListener("input", () => {
          const mKey = inp.dataset.mode;
          const tIdx = parseInt(inp.dataset.tIdx, 10);
          const rNum = parseInt(inp.dataset.rNum, 10);
          const sIdx = parseInt(inp.dataset.sIdx, 10);
          setRoundKillValue(mKey, tIdx, rNum, sIdx, inp.value);
          refreshRoundAndTeamTotalsDom(mKey, tIdx, rNum);
          queueItemPatch("sb_kill", {
            mode: mKey,
            t_idx: tIdx,
            r_num: rNum,
            s_idx: sIdx,
            value: inp.value
          }, 140);
        });
      });

      shell.querySelectorAll(".death-chk").forEach(chk => {
        chk.addEventListener("change", () => {
          const mKey = chk.dataset.mode;
          const tIdx = parseInt(chk.dataset.tIdx, 10);
          const rNum = parseInt(chk.dataset.rNum, 10);
          const sIdx = parseInt(chk.dataset.sIdx, 10);
          setRoundDeathValue(mKey, tIdx, rNum, sIdx, chk.checked);
          refreshRoundAndTeamTotalsDom(mKey, tIdx, rNum);
          queueItemPatch("sb_death", {
            mode: mKey,
            t_idx: tIdx,
            r_num: rNum,
            s_idx: sIdx,
            checked: chk.checked
          }, 60);
        });
      });

      shell.querySelectorAll(".map-chk").forEach(chk => {
        chk.addEventListener("change", () => {
          const mKey = chk.dataset.mode;
          const tIdx = parseInt(chk.dataset.tIdx, 10);
          const rNum = parseInt(chk.dataset.rNum, 10);
          const field = chk.dataset.mapField;
          setRoundMapValue(mKey, tIdx, rNum, field, chk.checked);
          refreshRoundAndTeamTotalsDom(mKey, tIdx, rNum);
          queueItemPatch("sb_map", {
            mode: mKey,
            t_idx: tIdx,
            r_num: rNum,
            field,
            checked: chk.checked
          }, 60);
        });
      });

      if (preserveFocus) {
        restoreFocusSnapshot(focusSnap);
      }
    }

    function refreshAllTeamTotalsInDom(modeKey) {
      const mData = getModeData(modeKey);
      const teamCount = mData.team_count || 2;
      const maxRounds = state.max_rounds || 50;
      for (let t = 0; t < teamCount; t++) {
        for (let r = 1; r <= maxRounds; r++) {
          refreshRoundOnlyDom(modeKey, t, r);
        }
        refreshTeamTotalsDom(modeKey, t);
      }
    }

    function refreshRoundOnlyDom(modeKey, tIdx, rNum) {
      const subMeta = getTeamModeMeta(modeKey);
      const maxMembers = subMeta.max_members || 1;
      const roster = getTeamRosterForScoreboard(modeKey, tIdx, maxMembers);
      const roundScore = computeRoundScore(modeKey, tIdx, rNum, roster.members);
      const rSumEl = document.getElementById(`sb-rsum-${modeKey}-${tIdx}-${rNum}`);
      if (rSumEl) {
        rSumEl.textContent = formatNumberDisplay(roundScore);
      }
    }

    function refreshTeamTotalsDom(modeKey, tIdx) {
      const sb = getScoreboardData();
      const subMeta = getTeamModeMeta(modeKey);
      const maxMembers = subMeta.max_members || 1;
      const mData = getModeData(modeKey);
      const teamCount = mData.team_count || 2;
      const roster = getTeamRosterForScoreboard(modeKey, tIdx, maxMembers);
      const totals = computeTeamTotals(modeKey, tIdx, roster.members);

      const tTotEl = document.getElementById(`sb-ttot-${modeKey}-${tIdx}`);
      if (tTotEl) {
        tTotEl.innerHTML = `
          <span>킬: ${formatNumberDisplay(totals.totalKills)}</span>
          <span>감점: -${formatNumberDisplay(totals.totalPenalties)}</span>
          <span>치킨: +${formatNumberDisplay(totals.totalChickenPoints)}</span>
          <span>핸디: ${formatSignedNumber(totals.handicapTotal)}</span>
          <strong>총점: ${formatNumberDisplay(totals.finalScore)}</strong>
          <strong class="sb-pct-pill" style="display:${sb.show_team_pct ? "inline-block" : "none"}; color:var(--text-strong);">달성률: ${formatPercentDisplay(totals.teamPct)}</strong>
        `;
      }

      const miniScoreEl = document.getElementById(`sb-mini-score-${modeKey}-${tIdx}`);
      if (miniScoreEl) {
        miniScoreEl.textContent = `${formatNumberDisplay(totals.finalScore)} / ${formatNumberDisplay(totals.teamTarget)}`;
      }
      const miniPctEl = document.getElementById(`sb-mini-pct-${modeKey}-${tIdx}`);
      if (miniPctEl) {
        miniPctEl.style.display = sb.show_team_pct ? "inline-block" : "none";
        miniPctEl.textContent = `(${formatPercentDisplay(totals.teamPct)})`;
      }

      roster.members.forEach((m, sIdx) => {
        const mpEl = document.getElementById(`sb-m-pct-${modeKey}-${tIdx}-${sIdx}`);
        if (!mpEl) return;
        const pt = totals.personalTargets[sIdx];
        if (sb.show_personal_pct && pt > 0) {
          mpEl.style.display = "block";
          mpEl.style.fontSize = "10px";
          mpEl.style.color = "#38bdf8";
          mpEl.style.fontWeight = "700";
          mpEl.textContent = formatPercentDisplay(totals.personalPcts[sIdx]);
        } else {
          mpEl.style.display = "none";
          mpEl.textContent = "";
        }
      });

      if (isMefunCkChannel(currentChannel)) {
        for (let idx = 0; idx < teamCount; idx++) {
          const sideEl = document.getElementById(`sb-team-board-side-${modeKey}-${idx}`);
          if (sideEl) {
            sideEl.innerHTML = renderSingleMefunCkBoardCard(modeKey, idx, teamCount, maxMembers);
          }
        }
      }
    }

    function refreshRoundAndTeamTotalsDom(modeKey, tIdx, rNum) {
      refreshRoundOnlyDom(modeKey, tIdx, rNum);
      refreshTeamTotalsDom(modeKey, tIdx);
    }

    async function resetCurrentView() {
      if (saveTimer) {
        clearTimeout(saveTimer);
        saveTimer = null;
      }
      pendingPatchQueue = [];

      if (currentMode === "pinball") {
        if (teamDrawSubTab === "lottery") {
          resetTeamLotteryState();
        } else {
          pbResetRace();
        }
        return;
      }

      if (!fullEdit) return;
      const chParam = `channel=${encodeURIComponent(currentChannel)}`;

      if (currentMode === "tiers") {
        const res = await fetch(`/api/tier-board/reset?${chParam}`, { method: "POST", headers: authHeaders() });
        if (!res.ok) return;
        const data = await res.json();
        localVersion = Math.max(localVersion, data.version || 0);
        state.tier_board = data.tier_board;
        if (state.data) state.data.tier_board = data.tier_board;
        renderTierBoard(false);
        const statusEl = document.getElementById("saveStatus");
        if (statusEl) statusEl.textContent = "티어표 초기화 완료";
        return;
      }

      if (currentMode === "scoreboard") {
        const res = await fetch(`/api/scoreboard/reset?${chParam}`, { method: "POST", headers: authHeaders() });
        if (!res.ok) return;
        const data = await res.json();
        localVersion = Math.max(localVersion, data.version || 0);
        state.data = data.data;
        renderSettingsBar();
        renderScoreboard(false);
        const statusEl = document.getElementById("saveStatus");
        if (statusEl) statusEl.textContent = "점수판 초기화 완료";
        return;
      }

      const res = await fetch(`/api/modes/${currentMode}/reset?${chParam}`, { method: "POST", headers: authHeaders() });
      if (!res.ok) return;
      const data = await res.json();
      localVersion = Math.max(localVersion, data.version || 0);
      state.data = data.data;
      renderSettingsBar();
      renderTeamMode(false);
      const statusEl = document.getElementById("saveStatus");
      if (statusEl) statusEl.textContent = "초기화 완료";
    }

    function connectRealtimeStream() {
      if (eventSource) {
        eventSource.close();
        eventSource = null;
      }
      const lobbyParam = inLobby ? 1 : 0;
      const streamUrl = `/api/stream?channel=${encodeURIComponent(currentChannel)}&client_id=${encodeURIComponent(clientId)}&edit_token=${encodeURIComponent(editToken || "")}&in_lobby=${lobbyParam}`;
      eventSource = new EventSource(streamUrl);
      eventSource.onmessage = (event) => {
        try {
          const msg = JSON.parse(event.data);
          applyRemoteState(msg, true);
        } catch (err) {}
      };
      eventSource.onerror = () => {
        const statusEl = document.getElementById("saveStatus");
        if (statusEl) statusEl.textContent = "재연결 중...";
      };
    }

    async function reloadChannelState(chId, preserveFocus = false) {
      const lobbyParam = inLobby ? 1 : 0;
      const res = await fetch(`/api/state?channel=${encodeURIComponent(chId)}&client_id=${encodeURIComponent(clientId)}&in_lobby=${lobbyParam}`, {
        headers: authHeaders()
      });
      if (!res.ok) {
        throw new Error(`채널 상태 조회 실패: HTTP ${res.status}`);
      }
      state = await res.json();
      currentChannel = state.channel || chId;
      fullEdit = Boolean(state.full_edit);
      localVersion = state.version || 0;

      if (!fullEdit && editToken) {
        editToken = "";
        try { localStorage.removeItem(TOKEN_STORAGE_KEY); } catch (e) {}
      }

      renderAuthBar();
      syncShellVisibility();
      if (!inLobby) {
        renderTabs();
        renderSettingsBar();
      }
      renderMainContent(preserveFocus);
    }

    async function init() {
      applyDarkMode(getSavedDarkMode());
      const darkChk = document.getElementById("darkModeCheckbox");
      if (darkChk) {
        darkChk.addEventListener("change", () => applyDarkMode(darkChk.checked));
      }

      window.addEventListener("resize", () => {
        if (!inLobby && currentMode === "pinball" && teamDrawSubTab === "pinball") {
          pbResizeMainCanvas();
        }
      });

      window.addEventListener("pagehide", flushPendingOnUnload);
      window.addEventListener("beforeunload", flushPendingOnUnload);

      await reloadChannelState(currentChannel, false);
      connectRealtimeStream();
      startPresenceLoop();
      startSyncBackupLoop();
    }

    init();
  </script>
</body>
</html>
"""

if __name__ == "__main__":
    import uvicorn

    port = int(os.environ.get("PORT", "8000"))
    uvicorn.run(app, host="0.0.0.0", port=port)
