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
    ("mefun_ck2", "킬내기 1번방", "킬내기 매치 #4"),
    ("mefun_ck3", "킬내기 2번방", "킬내기 매치 #5"),
    ("mefun_ck4", "킬내기 3번방", "킬내기 매치 #6"),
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


DEFAULT_TIER_RULES = {
    "0티어 최상": {"penalty": -8.0, "target": 100.0},
    "0티어 상": {"penalty": -8.0, "target": 95.0},
    "0티어 중": {"penalty": -8.0, "target": 90.0},
    "0티어 하": {"penalty": -7.0, "target": 85.0},
    "1티어 최상": {"penalty": -7.0, "target": 80.0},
    "1티어 상": {"penalty": -7.0, "target": 70.0},
    "1티어 중": {"penalty": -6.0, "target": 70.0},
    "1티어 하": {"penalty": -5.0, "target": 60.0},
    "2티어 최상": {"penalty": -4.0, "target": 50.0},
    "2티어 상": {"penalty": -3.0, "target": 40.0},
    "2티어 중": {"penalty": -3.0, "target": 35.0},
    "2티어 하": {"penalty": -3.0, "target": 30.0},
    "3티어 최상": {"penalty": -2.0, "target": 35.0},
    "3티어 상": {"penalty": -2.0, "target": 30.0},
    "3티어 중": {"penalty": -2.0, "target": 25.0},
    "3티어 하": {"penalty": -2.0, "target": 20.0},
    "4티어 최상": {"penalty": -1.0, "target": 20.0},
    "4티어 상": {"penalty": -1.0, "target": 15.0},
    "4티어 중": {"penalty": -1.0, "target": 10.0},
    "4티어 하": {"penalty": -1.0, "target": 5.0},
}


def default_tier_rules():
    return {t: dict(DEFAULT_TIER_RULES.get(t, {"penalty": 0.0, "target": 0.0})) for t in TIERS}


def normalize_tier_rules(raw_rules):
    base = default_tier_rules()
    if not isinstance(raw_rules, dict):
        return base
    for t in TIERS:
        item = raw_rules.get(t)
        if isinstance(item, dict):
            try:
                pen = float(item.get("penalty", base[t]["penalty"]))
                if pen != pen:
                    pen = base[t]["penalty"]
            except Exception:
                pen = base[t]["penalty"]
            try:
                tgt = max(0.0, float(item.get("target", base[t]["target"])))
                if tgt != tgt:
                    tgt = base[t]["target"]
            except Exception:
                tgt = base[t]["target"]
            base[t] = {"penalty": pen, "target": tgt}
    return base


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
        "pct_mode": "off",
        "show_team_pct": False,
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

    pct_mode = str(raw_sb.get("pct_mode") or "").strip()
    if pct_mode in {"off", "team", "personal"}:
        base["pct_mode"] = pct_mode
        base["show_team_pct"] = (pct_mode == "team")
        base["show_personal_pct"] = (pct_mode == "personal")
    else:
        show_t = bool(raw_sb.get("show_team_pct", False))
        show_p = bool(raw_sb.get("show_personal_pct", False))
        if show_p:
            base["pct_mode"] = "personal"
            base["show_team_pct"] = False
            base["show_personal_pct"] = True
        elif show_t:
            base["pct_mode"] = "team"
            base["show_team_pct"] = True
            base["show_personal_pct"] = False
        else:
            base["pct_mode"] = "off"
            base["show_team_pct"] = False
            base["show_personal_pct"] = False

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
        "tier_rules": default_tier_rules(),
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

    base["tier_rules"] = normalize_tier_rules(raw.get("tier_rules"))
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
    pct_mode: str = "off"
    show_team_pct: bool = False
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
        "tier_rules": normalize_tier_rules(db_obj.get("tier_rules")),
        "data": {
            "modes": ch_data["modes"],
            "tier_board": shared_tier_board,
            "tier_rules": normalize_tier_rules(db_obj.get("tier_rules")),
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
        "tier_rule_update",
        "tier_rules_reset",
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

            rules_obj = normalize_tier_rules(db_obj.get("tier_rules"))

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
                    rule = rules_obj.get(matched_tier)
                    prev_m = prev_members[s] if s < len(prev_members) and isinstance(prev_members[s], dict) else {}
                    members_out.append({
                        "slot": s + 1,
                        "name": m_name,
                        "tier": matched_tier or str(prev_m.get("tier") or ""),
                        "penalty": rule["penalty"] if rule else float(prev_m.get("penalty") or 0),
                        "handicap": float(prev_m.get("handicap") or 0),
                        "personal_target": rule["target"] if rule else float(prev_m.get("personal_target") or 0),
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
            if "pct_mode" in d and str(d["pct_mode"]) in {"off", "team", "personal"}:
                pm = str(d["pct_mode"])
                sb["pct_mode"] = pm
                sb["show_team_pct"] = (pm == "team")
                sb["show_personal_pct"] = (pm == "personal")
            else:
                if "show_team_pct" in d:
                    sb["show_team_pct"] = bool(d["show_team_pct"])
                if "show_personal_pct" in d:
                    sb["show_personal_pct"] = bool(d["show_personal_pct"])
                if sb["show_personal_pct"]:
                    sb["pct_mode"] = "personal"
                    sb["show_team_pct"] = False
                elif sb["show_team_pct"]:
                    sb["pct_mode"] = "team"
                else:
                    sb["pct_mode"] = "off"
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

        elif op == "tier_rule_update":
            tier = str(d.get("tier") or "")
            if tier not in TIERS:
                raise HTTPException(status_code=400, detail="올바르지 않은 티어입니다.")
            rules = normalize_tier_rules(db_obj.get("tier_rules"))
            if "penalty" in d:
                try:
                    val = float(d["penalty"])
                    rules[tier]["penalty"] = 0.0 if val != val else val
                except Exception:
                    pass
            if "target" in d:
                try:
                    val = float(d["target"])
                    rules[tier]["target"] = 0.0 if val != val else max(0.0, val)
                except Exception:
                    pass
            db_obj["tier_rules"] = rules

        elif op == "tier_rules_reset":
            db_obj["tier_rules"] = default_tier_rules()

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
            "pct_mode": payload.pct_mode,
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
                        "tier_rules": normalize_tier_rules(db_obj.get("tier_rules")),
                        "data": {
                            "modes": ch_data["modes"],
                            "tier_board": shared_tier_board,
                            "tier_rules": normalize_tier_rules(db_obj.get("tier_rules")),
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
    .pct-select-wrap {
      display: inline-flex;
      align-items: center;
      gap: 5px;
      padding: 3px 8px;
      border: 1px solid var(--border-strong);
      border-radius: 999px;
      background: var(--bg-subtle);
      font-size: 12px;
      font-weight: 700;
      color: var(--text-strong);
    }
    .pct-select {
      padding: 2px 7px !important;
      font-size: 11.5px !important;
      font-weight: 800;
      border-radius: 999px !important;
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
      max-width: calc(100% - 430px);
    }
    .sb-team-board-side {
      flex: 0 0 auto;
      min-width: 260px;
      max-width: 720px;
      position: sticky;
      top: 6px;
      overflow-x: auto;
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
      min-width: 78px;
      text-align: left;
      font-variant-numeric: tabular-nums;
      white-space: nowrap;
    }
    .sb-mini-pct-pill {
      display: inline-block;
      min-width: 56px;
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

    /* 전광판(Board) 스타일 */
    .ck-photo-board {
      display: inline-flex;
      flex-direction: column;
      background: var(--bg-card);
      color: var(--text-strong);
      border: 1.5px solid var(--border-strong);
      border-radius: 10px;
      overflow: hidden;
      box-shadow: var(--shadow-card);
      min-width: 340px;
      max-width: 100%;
      user-select: none;
    }
    .ck-photo-header {
      background: var(--team-accent-bg, var(--bg-subtle));
      border-bottom: 1.5px solid var(--border-strong);
      padding: 7px 12px;
      text-align: center;
      font-size: 13px;
      font-weight: 800;
      letter-spacing: -0.2px;
      color: #0f172a;
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
      font-variant-numeric: tabular-nums;
    }
    .ck-photo-body {
      display: grid;
      background: var(--bg-card);
    }
    .ck-photo-col {
      padding: 7px 8px;
      display: flex;
      flex-direction: column;
      justify-content: center;
      gap: 3px;
      text-align: center;
      min-width: 0;
    }
    .ck-photo-col + .ck-photo-col {
      border-left: 1px dashed var(--border-strong);
    }
    .ck-photo-row {
      font-size: 11.5px;
      font-weight: 700;
      line-height: 1.32;
      color: var(--text-main);
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
      font-variant-numeric: tabular-nums;
    }
    .ck-photo-footer {
      background: var(--bg-subtle);
      border-top: 1.5px solid var(--border-strong);
      display: grid;
      font-size: 11.5px;
      font-weight: 800;
      color: var(--text-strong);
      font-variant-numeric: tabular-nums;
    }
    .ck-photo-foot-cell {
      padding: 5px 8px;
      text-align: center;
      display: flex;
      align-items: center;
      justify-content: center;
      gap: 4px;
      white-space: nowrap;
      min-width: 0;
    }
    .ck-photo-foot-cell + .ck-photo-foot-cell {
      border-left: 1px dashed var(--border-strong);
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

  <!-- 채널별 로그인 빠른 팀 세팅 팝업 -->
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
    function escapeHtml(str) {
      return String(str ?? "")
        .replace(/&/g, "&amp;")
        .replace(/</g, "&lt;")
        .replace(/>/g, "&gt;")
        .replace(/"/g, "&quot;")
        .replace(/'/g, "&#39;");
    }

    function escapeAttr(str) {
      return escapeHtml(str);
    }

    const CLIENT_STORAGE_KEY = "pubg_kill_match_client_id";
    const TOKEN_STORAGE_KEY = "pubg_kill_match_edit_token";
    const VIEW_STYLE_STORAGE_KEY = "pubg_kill_match_sb_view_style";
    const DARK_MODE_STORAGE_KEY = "pubg_kill_match_dark_mode";
    const CHANNEL_LABELS = {
      kill1: "킬내기 1번방",
      kill2: "킬내기 2번방",
      kill3: "킬내기 3번방",
      mefun_ck2: "킬내기 4번방",
      mefun_ck3: "킬내기 5번방",
      mefun_ck4: "킬내기 6번방",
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
      "#f9d8dd",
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
    let tierSubTab = "board";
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

    function getPctMode(sb) {
      const m = String((sb && sb.pct_mode) || "").trim();
      if (m === "team" || m === "personal" || m === "off") return m;
      if (sb && sb.show_personal_pct) return "personal";
      if (sb && sb.show_team_pct) return "team";
      return "off";
    }

    function setPctMode(sb, nextMode) {
      const clean = (nextMode === "team" || nextMode === "personal") ? nextMode : "off";
      sb.pct_mode = clean;
      sb.show_team_pct = (clean === "team");
      sb.show_personal_pct = (clean === "personal");
      return clean;
    }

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
          if (msg.data.quick_popup) state.data.quick_popup = msg.data.quick_popup;
          if (msg.data.scoreboard) {
            state.data.scoreboard = mergeScoreboardRemote(state.data.scoreboard, msg.data.scoreboard);
          }
        }
        if (sharedBoard) {
          state.tier_board = sharedBoard;
          state.data.tier_board = sharedBoard;
        }
        const sharedRules = msg.tier_rules || (msg.data && msg.data.tier_rules) || null;
        if (sharedRules) {
          state.tier_rules = sharedRules;
          state.data.tier_rules = sharedRules;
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
      sendPresenceHeartbeat(true);
      await reloadChannelState(chId, false);
      connectRealtimeStream();
      if (fullEdit) {
        openQuickPopup(false);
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
          pct_mode: "off",
          show_team_pct: false,
          show_personal_pct: false,
          target_score: 300,
          big_map_points: 8,
          small_map_points: 5,
          team_targets_by_mode: { solo: {}, duo: {}, squad: {} },
          team_bulpan_by_mode: { solo: {}, duo: {}, squad: {} },
          rounds_by_mode: { solo: {}, duo: {}, squad: {} }
        };
      }
      const sb = state.data.scoreboard;
      const pm = getPctMode(sb);
      setPctMode(sb, pm);

      if (!sb.team_targets_by_mode || typeof sb.team_targets_by_mode !== "object") {
        sb.team_targets_by_mode = { solo: {}, duo: {}, squad: {} };
      }
      if (!sb.team_bulpan_by_mode || typeof sb.team_bulpan_by_mode !== "object") {
        sb.team_bulpan_by_mode = { solo: {}, duo: {}, squad: {} };
      }
      ["solo", "duo", "squad"].forEach(k => {
        if (!sb.team_targets_by_mode[k] || typeof sb.team_targets_by_mode[k] !== "object") {
          sb.team_targets_by_mode[k] = {};
        }
        if (!sb.team_bulpan_by_mode[k] || typeof sb.team_bulpan_by_mode[k] !== "object") {
          sb.team_bulpan_by_mode[k] = {};
        }
      });
      if (!sb.rounds_by_mode || typeof sb.rounds_by_mode !== "object") {
        sb.rounds_by_mode = { solo: {}, duo: {}, squad: {} };
      }
      ["solo", "duo", "squad"].forEach(k => {
        if (!sb.rounds_by_mode[k] || typeof sb.rounds_by_mode[k] !== "object") {
          sb.rounds_by_mode[k] = {};
        }
      });
      if (!["solo", "duo", "squad"].includes(sb.active_team_mode)) {
        sb.active_team_mode = "solo";
      }
      if (localViewStyle === "board" || localViewStyle === "table") {
        sb.view_style = localViewStyle;
      } else if (!["table", "board"].includes(sb.view_style)) {
        sb.view_style = "table";
      }
      const parsedTarget = parseInt(sb.target_score, 10);
      sb.target_score = Number.isNaN(parsedTarget)
        ? 300
        : Math.max(1, Math.min(999999, parsedTarget));

      const parsedBig = parseInt(sb.big_map_points, 10);
      sb.big_map_points = Number.isNaN(parsedBig)
        ? 8
        : Math.max(0, Math.min(999, parsedBig));

      const parsedSmall = parseInt(sb.small_map_points, 10);
      sb.small_map_points = Number.isNaN(parsedSmall)
        ? 5
        : Math.max(0, Math.min(999, parsedSmall));

      return sb;
    }

    function getRosterCombinedTargetScore(modeKey, tIdx) {
      const mData = getModeData(modeKey);
      const teamObj = (mData && Array.isArray(mData.teams)) ? mData.teams[tIdx] : null;
      if (!teamObj || !Array.isArray(teamObj.members)) return 0;
      let sum = 0;
      teamObj.members.forEach(m => {
        if (!m || typeof m !== "object") return;
        const mName = String(m.name || "").trim();
        const tier = mName ? (lookupAutoTier(mName) || m.tier || "") : (m.tier || "");
        const rule = getTierStatRule(tier);
        const pt = (m.personal_target !== undefined && m.personal_target !== null && String(m.personal_target).trim() !== "")
          ? Math.max(0, parseFloat(m.personal_target) || 0)
          : (rule ? rule.target : 0);
        sum += pt;
      });
      return sum;
    }

    function getTeamTargetScore(sb, modeKey, tIdx) {
      if (sb && sb.team_targets_by_mode && typeof sb.team_targets_by_mode === "object") {
        const modeMap = sb.team_targets_by_mode[modeKey];
        if (modeMap && typeof modeMap === "object" && Object.prototype.hasOwnProperty.call(modeMap, `t${tIdx}`)) {
          const parsed = parseInt(modeMap[`t${tIdx}`], 10);
          if (!Number.isNaN(parsed) && parsed > 0) {
            return Math.max(1, Math.min(999999, parsed));
          }
        }
      }
      const rosterSum = getRosterCombinedTargetScore(modeKey, tIdx);
      if (rosterSum > 0) {
        return Math.max(1, Math.min(999999, Math.round(rosterSum)));
      }
      const fallback = sb && sb.target_score ? Math.max(1, parseInt(sb.target_score, 10) || 300) : 300;
      return fallback;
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
        ? getTeamTargetScore(sb, modeKey, tIdx)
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

    function getTierRules() {
      if (!state.tier_rules && state.data && state.data.tier_rules) {
        state.tier_rules = state.data.tier_rules;
      }
      if (!state.tier_rules || typeof state.tier_rules !== "object") {
        state.tier_rules = JSON.parse(JSON.stringify(TIER_STAT_RULES));
      }
      return state.tier_rules;
    }

    function getTierStatRule(tierName) {
      const clean = String(tierName || "").trim();
      if (!clean) return null;
      const rules = getTierRules();
      if (Object.prototype.hasOwnProperty.call(rules, clean)) {
        return rules[clean];
      }
      if (Object.prototype.hasOwnProperty.call(TIER_STAT_RULES, clean)) {
        return TIER_STAT_RULES[clean];
      }
      return null;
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
        const rule = getTierStatRule(tierVal);
        const pen = (sm.penalty !== undefined && sm.penalty !== null && String(sm.penalty).trim() !== "")
          ? (parseFloat(sm.penalty) || 0)
          : (rule ? rule.penalty : 0);
        const han = parseFloat(sm.handicap) || 0;
        const pt = (sm.personal_target !== undefined && sm.personal_target !== null && String(sm.personal_target).trim() !== "")
          ? Math.max(0, parseFloat(sm.personal_target) || 0)
          : (rule ? rule.target : 0);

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
        const subLabel = tierSubTab === "settings" ? "티어표 설정" : "티어표";
        document.getElementById("modeInfo").textContent =
          `[${chLabel} · 통합 티어표 · ${subLabel}]`;
        leftEl.innerHTML = `
          <div class="submode-pills" id="tierSubPills"></div>
          <span class="info-text">${tierSubTab === "settings"
            ? "티어별 기본 감점과 목표점수를 설정합니다. (전체 방 공통 적용)"
            : "모든 방에서 함께 사용하는 통합 티어표입니다."}</span>
        `;
        resetBtn.textContent = tierSubTab === "settings" ? "티어 규칙 초기화" : "초기화";

        const tierPillWrap = document.getElementById("tierSubPills");
        [
          { key: "board", label: "티어표" },
          { key: "settings", label: "티어표 설정" }
        ].forEach(sub => {
          const sBtn = document.createElement("button");
          sBtn.type = "button";
          sBtn.className = "pill-btn" + (tierSubTab === sub.key ? " active" : "");
          sBtn.textContent = sub.label;
          sBtn.onclick = () => {
            if (tierSubTab === sub.key) return;
            tierSubTab = sub.key;
            renderSettingsBar();
            renderTierBoard(false);
          };
          tierPillWrap.appendChild(sBtn);
        });
      } else if (currentMode === "scoreboard") {
        resetBtn.disabled = !fullEdit;
        const sb = getScoreboardData();
        const activeTeamMode = sb.active_team_mode;
        const tMeta = getTeamModeMeta(activeTeamMode);
        const maxRounds = state.max_rounds || 50;
        const pctMode = getPctMode(sb);

        document.getElementById("modeInfo").textContent =
          `[${chLabel} · 점수판 · ${tMeta.label} · 1~${maxRounds}R]`;

        const bigPts = sb.big_map_points ?? 8;
        const smallPts = sb.small_map_points ?? 5;

        leftEl.innerHTML = `
          <strong>팀 모드</strong>
          <div class="submode-pills" id="sbTeamModePills"></div>
          <label class="pct-select-wrap" for="sbPctModeSelect" title="팀 합산목표점수 대비 비율 또는 개인 목표점수 대비 비율 선택">
            <span>퍼센트</span>
            <select id="sbPctModeSelect" class="pct-select">
              <option value="off" ${pctMode === "off" ? "selected" : ""}>끔</option>
              <option value="team" ${pctMode === "team" ? "selected" : ""}>팀</option>
              <option value="personal" ${pctMode === "personal" ? "selected" : ""}>개인</option>
            </select>
          </label>
          <label class="target-inline" for="sbBigMapInput">
            <span>큰맵</span>
            <input type="number" id="sbBigMapInput" class="pts-input" data-field-key="sb-big-map" min="0" max="999" value="${bigPts}" />
          </label>
          <label class="target-inline" for="sbSmallMapInput">
            <span>작은맵</span>
            <input type="number" id="sbSmallMapInput" class="pts-input" data-field-key="sb-small-map" min="0" max="999" value="${smallPts}" />
          </label>
        `;
        resetBtn.textContent = `${tMeta.label} 점수판 초기화`;

        const pillsWrap = document.getElementById("sbTeamModePills");
        (state.team_modes_meta || []).forEach(tm => {
          const pBtn = document.createElement("button");
          pBtn.type = "button";
          pBtn.className = "pill-btn" + (tm.key === activeTeamMode ? " active" : "");
          pBtn.textContent = tm.label;
          pBtn.onclick = () => switchScoreboardTeamMode(tm.key);
          pillsWrap.appendChild(pBtn);
        });

        const pctSel = document.getElementById("sbPctModeSelect");
        if (pctSel) {
          pctSel.addEventListener("change", () => {
            const curSb = getScoreboardData();
            const chosen = setPctMode(curSb, pctSel.value);
            renderScoreboard(true);
            queueItemPatch("sb_meta", {
              pct_mode: chosen,
              show_team_pct: curSb.show_team_pct,
              show_personal_pct: curSb.show_personal_pct
            }, 60);
          });
        }

        const bigInp = document.getElementById("sbBigMapInput");
        if (bigInp) {
          bigInp.addEventListener("input", () => {
            const curSb = getScoreboardData();
            curSb.big_map_points = parseChickenIntInput(bigInp.value, 8);
            renderScoreboard(true);
            queueItemPatch("sb_meta", { big_map_points: curSb.big_map_points }, 120);
          });
        }

        const smallInp = document.getElementById("sbSmallMapInput");
        if (smallInp) {
          smallInp.addEventListener("input", () => {
            const curSb = getScoreboardData();
            curSb.small_map_points = parseChickenIntInput(smallInp.value, 5);
            renderScoreboard(true);
            queueItemPatch("sb_meta", { small_map_points: curSb.small_map_points }, 120);
          });
        }
      } else {
        resetBtn.disabled = !fullEdit;
        const meta = getModeMeta();
        const modeData = getModeData();
        const teamCount = modeData.team_count || 2;
        const teamsArr = Array.isArray(modeData.teams) ? modeData.teams : [];
        const completedCount = teamsArr.filter(t => t && t.completed).length;

        document.getElementById("modeInfo").textContent =
          `[${chLabel} · ${meta.label} · ${teamCount}팀 · 팀당 최대 ${meta.max_members}명]`;
        leftEl.innerHTML = `
          <div class="submode-pills" id="teamModeSubPills"></div>
          <label for="teamCountSelect"><strong>팀 수</strong></label>
          <select id="teamCountSelect" onchange="onTeamCountChange(this.value)" ${fullEdit ? "" : "disabled"}></select>
        `;
        resetBtn.textContent = `${meta.label} 초기화`;

        const subPillsWrap = document.getElementById("teamModeSubPills");
        [
          { key: "edit", label: "팀 편성" },
          { key: "completed", label: `완료된 팀 (${completedCount})` }
        ].forEach(sub => {
          const sBtn = document.createElement("button");
          sBtn.type = "button";
          sBtn.className = "pill-btn" + (sub.key === teamModeSubTab ? " active" : "");
          sBtn.textContent = sub.label;
          sBtn.onclick = () => switchTeamModeSubTab(sub.key);
          subPillsWrap.appendChild(sBtn);
        });

        const select = document.getElementById("teamCountSelect");
        for (let i = 2; i <= 10; i++) {
          const opt = document.createElement("option");
          opt.value = i;
          opt.textContent = `${i}팀`;
          if (i === teamCount) opt.selected = true;
          select.appendChild(opt);
        }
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

    function switchScoreboardTeamMode(nextTeamMode) {
      const sb = getScoreboardData();
      if (sb.active_team_mode === nextTeamMode) return;
      sb.active_team_mode = nextTeamMode;
      renderSettingsBar();
      renderScoreboard(false);
      queueItemPatch("sb_meta", { active_team_mode: nextTeamMode }, 60);
    }

    function switchScoreboardViewStyle(nextViewStyle) {
      if (nextViewStyle !== "table" && nextViewStyle !== "board") return;
      const sb = getScoreboardData();
      localViewStyle = nextViewStyle;
      setSavedViewStyle(nextViewStyle);
      sb.view_style = nextViewStyle;
      renderSettingsBar();
      renderScoreboard(false);
    }

    async function switchMode(modeKey) {
      if (modeKey === currentMode && !inLobby) return;
      if (canEditCurrentView() && saveTimer) {
        clearTimeout(saveTimer);
        saveTimer = null;
        await flushPatchQueue();
      }
      currentMode = modeKey;
      if (modeKey !== "pinball") {
        stopPinballLoop();
      }
      if (["solo", "duo", "squad"].includes(modeKey)) {
        teamModeSubTab = "edit";
      }
      renderTabs();
      renderSettingsBar();
      renderMainContent(false);
    }

    function onTeamCountChange(newCount) {
      if (!fullEdit) return;
      const count = Math.max(2, Math.min(10, parseInt(newCount, 10) || 2));
      const modeData = getModeData();
      modeData.team_count = count;
      renderSettingsBar();
      renderTeamMode(false);
      queueItemPatch("mode_team_count", { mode: currentMode, team_count: count }, 60);
    }

    function formatNumberDisplay(num) {
      const rounded = Math.round((num + Number.EPSILON) * 100) / 100;
      if (Math.abs(rounded - Math.round(rounded)) < 1e-9) {
        return String(Math.round(rounded));
      }
      return rounded.toFixed(2).replace(/\.?0+$/, "");
    }

    function formatPctText(currentVal, targetVal) {
      const targetNum = parseFloat(targetVal);
      if (!targetNum || targetNum <= 0) {
        return "0.0%";
      }
      const curNum = parseFloat(currentVal) || 0;
      const pct = (curNum / targetNum) * 100;
      return `${pct.toFixed(1)}%`;
    }

    function getTeamSlotRosterInfo(teamModeKey, tIdx, sIdx) {
      const mData = getModeData(teamModeKey);
      const teamObj = (mData && Array.isArray(mData.teams)) ? mData.teams[tIdx] : null;
      const members = (teamObj && Array.isArray(teamObj.members)) ? teamObj.members : [];
      const m = members[sIdx] || {};
      const name = String(m.name || "").trim();
      const tier = name ? (lookupAutoTier(name) || m.tier || "") : (m.tier || "");
      const rule = getTierStatRule(tier);
      const penalty = (m.penalty !== undefined && m.penalty !== null && String(m.penalty).trim() !== "")
        ? (parseFloat(m.penalty) || 0)
        : (rule ? rule.penalty : 0);
      const personalTarget = (m.personal_target !== undefined && m.personal_target !== null && String(m.personal_target).trim() !== "")
        ? Math.max(0, parseFloat(m.personal_target) || 0)
        : (rule ? rule.target : 0);
      return {
        name,
        tier,
        penalty,
        personalTarget
      };
    }

    function computeTeamScoreboardStats(sb, teamModeKey, tIdx, maxMembers) {
      const maxRounds = state.max_rounds || 50;
      const modeRounds = (sb.rounds_by_mode && sb.rounds_by_mode[teamModeKey]) || {};
      const teamRounds = modeRounds[`t${tIdx}`] || {};
      const bigPts = sb.big_map_points ?? 8;
      const smallPts = sb.small_map_points ?? 5;
      const targetScore = getTeamTargetScore(sb, teamModeKey, tIdx);
      const bulpanCount = getTeamBulpanCount(sb, teamModeKey, tIdx);

      const memberRoster = [];
      let combinedPersonalTarget = 0;
      for (let s = 0; s < maxMembers; s++) {
        const info = getTeamSlotRosterInfo(teamModeKey, tIdx, s);
        memberRoster.push(info);
        combinedPersonalTarget += info.personalTarget;
      }
      const effectiveTeamTarget = combinedPersonalTarget > 0 ? combinedPersonalTarget : targetScore;

      let totalKills = 0;
      let totalDeaths = 0;
      let totalPenalty = 0;
      let totalChickenBonus = 0;
      let totalRoundScore = 0;
      const memberKills = Array.from({ length: maxMembers }, () => 0);
      const memberDeaths = Array.from({ length: maxMembers }, () => 0);
      const memberPenalties = Array.from({ length: maxMembers }, () => 0);
      const memberNetScores = Array.from({ length: maxMembers }, () => 0);
      const roundRows = [];

      for (let r = 1; r <= maxRounds; r++) {
        const rEntry = teamRounds[`r${r}`] || {};
        const mapName = String(rEntry.map_name || "").trim();
        const killsArr = Array.isArray(rEntry.kills) ? rEntry.kills : [];
        const deathsArr = Array.isArray(rEntry.deaths) ? rEntry.deaths : [];
        const bigMap = Boolean(rEntry.big_map);
        const smallMap = Boolean(rEntry.small_map);

        let rKills = 0;
        let rDeaths = 0;
        let rPenalty = 0;
        const cellKills = [];
        const cellDeaths = [];
        const cellPenalties = [];

        for (let s = 0; s < maxMembers; s++) {
          const rawK = killsArr[s];
          const kNum = (rawK === "" || rawK === null || rawK === undefined) ? 0 : (parseFloat(rawK) || 0);
          const isDead = Boolean(deathsArr[s]);
          const penVal = isDead ? Math.abs(memberRoster[s].penalty || 0) : 0;

          rKills += kNum;
          memberKills[s] += kNum;
          cellKills.push(rawK === undefined || rawK === null ? "" : String(rawK));
          cellDeaths.push(isDead);
          cellPenalties.push(penVal);

          if (isDead) {
            rDeaths += 1;
            memberDeaths[s] += 1;
            rPenalty += penVal;
            memberPenalties[s] += penVal;
          }
        }

        const rChicken = (bigMap ? bigPts : 0) + (smallMap ? smallPts : 0);
        const rScore = rKills + rChicken - rPenalty;

        totalKills += rKills;
        totalDeaths += rDeaths;
        totalPenalty += rPenalty;
        totalChickenBonus += rChicken;
        totalRoundScore += rScore;

        roundRows.push({
          rNum: r,
          mapName,
          cellKills,
          cellDeaths,
          cellPenalties,
          bigMap,
          smallMap,
          rKills,
          rDeaths,
          rPenalty,
          rChicken,
          rScore
        });
      }

      for (let s = 0; s < maxMembers; s++) {
        memberNetScores[s] = memberKills[s] - memberPenalties[s];
      }

      const finalScore = totalRoundScore;
      const teamTargetPctText = formatPctText(finalScore, effectiveTeamTarget);
      const bulpanPctText = `${bulpanCount * 10}%`;

      return {
        targetScore,
        effectiveTeamTarget,
        combinedPersonalTarget,
        bulpanCount,
        bulpanPctText,
        memberRoster,
        totalKills,
        totalDeaths,
        totalPenalty,
        totalChickenBonus,
        totalRoundScore,
        finalScore,
        teamTargetPctText,
        memberKills,
        memberDeaths,
        memberPenalties,
        memberNetScores,
        roundRows
      };
    }

    function updateScoreboardTeamHeaderDom(sb, teamModeKey, tIdx, maxMembers) {
      const stats = computeTeamScoreboardStats(sb, teamModeKey, tIdx, maxMembers);
      const pctMode = getPctMode(sb);
      const totalsEl = document.getElementById(`sbTeamTotals-${teamModeKey}-${tIdx}`);
      if (totalsEl) {
        const pctSpanHtml = pctMode === "team"
          ? `<span class="sb-pct-pill" id="sbTeamPct-${teamModeKey}-${tIdx}">팀 달성률 ${escapeHtml(stats.teamTargetPctText)}</span>`
          : "";
        const bulpanHtml = hasBulpanFeature(currentChannel)
          ? `<span>불판 ${stats.bulpanCount} (${escapeHtml(stats.bulpanPctText)})</span>`
          : "";
        totalsEl.innerHTML = `
          <span>킬 ${formatNumberDisplay(stats.totalKills)}</span>
          <span>치킨 ${formatNumberDisplay(stats.totalChickenBonus)}</span>
          <span>감점 ${formatNumberDisplay(stats.totalPenalty)}</span>
          <span>총점 ${formatNumberDisplay(stats.finalScore)}</span>
          ${bulpanHtml}
          ${pctSpanHtml}
        `;
      }

      const miniScoreEl = document.getElementById(`sbMiniScore-${teamModeKey}-${tIdx}`);
      if (miniScoreEl) {
        miniScoreEl.textContent = `${formatNumberDisplay(stats.finalScore)}점`;
      }
      const miniPctEl = document.getElementById(`sbMiniPct-${teamModeKey}-${tIdx}`);
      if (miniPctEl) {
        if (pctMode === "team") {
          miniPctEl.style.display = "inline-block";
          miniPctEl.textContent = stats.teamTargetPctText;
        } else {
          miniPctEl.style.display = "none";
        }
      }

      const boardWrapEl = document.getElementById(`sbBoardSide-${teamModeKey}-${tIdx}`);
      if (boardWrapEl) {
        boardWrapEl.innerHTML = renderTeamPhotoBoardHtml(sb, teamModeKey, tIdx, maxMembers, stats);
      }
    }

    function renderTeamPhotoBoardHtml(sb, teamModeKey, tIdx, maxMembers, preStats = null) {
      const stats = preStats || computeTeamScoreboardStats(sb, teamModeKey, tIdx, maxMembers);
      const mData = getModeData(teamModeKey);
      const teamObj = (Array.isArray(mData.teams) ? mData.teams[tIdx] : null) || {};
      const teamLabel = String(teamObj.name || "").trim() || `TEAM ${tIdx + 1}`;
      const accentBg = getTeamAccentColor(tIdx);
      const pctMode = getPctMode(sb);

      const colCount = Math.max(1, Math.min(4, maxMembers || 1));

      const rosterSlots = [];
      for (let s = 0; s < colCount; s++) {
        const rInfo = stats.memberRoster[s] || { name: "", tier: "", penalty: 0, personalTarget: 0 };
        const mName = rInfo.name || `멤버 ${s + 1}`;
        const mKill = stats.memberKills[s] || 0;
        const mPen = stats.memberPenalties[s] || 0;
        const mNet = stats.memberNetScores[s] || 0;
        const mPersonalTarget = rInfo.personalTarget || 0;
        const mPersonalPct = mPersonalTarget > 0
          ? formatPctText(mNet, mPersonalTarget)
          : "-";

        rosterSlots.push({
          idx: s,
          name: mName,
          kill: mKill,
          pen: mPen,
          net: mNet,
          personalTarget: mPersonalTarget,
          personalPct: mPersonalPct
        });
      }

      let headerText = `${escapeHtml(teamLabel)} · 총점 ${formatNumberDisplay(stats.finalScore)}점`;
      if (pctMode === "team") {
        headerText = `${escapeHtml(teamLabel)} · ${formatNumberDisplay(stats.finalScore)} / ${formatNumberDisplay(stats.effectiveTeamTarget)} (${escapeHtml(stats.teamTargetPctText)})`;
      }

      const colsHtml = rosterSlots.map(slot => {
        if (pctMode === "personal") {
          const targetLabel = slot.personalTarget > 0 ? formatNumberDisplay(slot.personalTarget) : "-";
          return `
            <div class="ck-photo-col">
              <div class="ck-photo-row">${escapeHtml(slot.name)} (${escapeHtml(slot.personalPct)})</div>
              <div class="ck-photo-row">점수 ${formatNumberDisplay(slot.net)} / 목표 ${escapeHtml(targetLabel)}</div>
              <div class="ck-photo-row">킬 ${formatNumberDisplay(slot.kill)} · 감점 ${formatNumberDisplay(slot.pen)}</div>
            </div>
          `;
        }
        return `
          <div class="ck-photo-col">
            <div class="ck-photo-row">${escapeHtml(slot.name)}</div>
            <div class="ck-photo-row">킬 ${formatNumberDisplay(slot.kill)}</div>
            <div class="ck-photo-row">감점 ${formatNumberDisplay(slot.pen)}</div>
          </div>
        `;
      });

      const footerCellsHtml = [];
      for (let c = 0; c < colCount; c++) {
        let footContent = "";
        if (c === 0) {
          footContent = `<span>치킨 ${formatNumberDisplay(stats.totalChickenBonus)}</span>`;
        } else if (c === 1) {
          footContent = `<span>킬 ${formatNumberDisplay(stats.totalKills)}</span>`;
        } else if (c === 2) {
          footContent = `<span>감점 ${formatNumberDisplay(stats.totalPenalty)}</span>`;
        } else {
          footContent = `<span>총점 ${formatNumberDisplay(stats.finalScore)}</span>`;
        }
        footerCellsHtml.push(`<div class="ck-photo-foot-cell">${footContent}</div>`);
      }
      if (colCount < 4) {
        footerCellsHtml[colCount - 1] = `<span>총점 ${formatNumberDisplay(stats.finalScore)}</span>`;
      }

      const minColWidth = colCount === 1 ? 180 : colCount === 2 ? 140 : 112;

      return `
        <div class="ck-photo-board" style="--team-accent-bg:${accentBg};">
          <div class="ck-photo-header">${headerText}</div>
          <div class="ck-photo-body" style="grid-template-columns:repeat(${colCount}, minmax(${minColWidth}px, 1fr));">
            ${colsHtml.join("")}
          </div>
          <div class="ck-photo-footer" style="grid-template-columns:repeat(${colCount}, minmax(${minColWidth}px, 1fr));">
            ${footerCellsHtml.join("")}
          </div>
        </div>
      `;
    }

    function renderScoreboard(preserveFocus = false) {
      const focusSnap = preserveFocus ? getFocusSnapshot() : null;
      const sb = getScoreboardData();
      const teamModeKey = sb.active_team_mode;
      const tMeta = getTeamModeMeta(teamModeKey);
      const modeData = getModeData(teamModeKey);
      const teamCount = modeData.team_count || 2;
      const maxMembers = Math.max(1, tMeta.max_members || 4);
      const viewStyle = sb.view_style || "table";
      const pctMode = getPctMode(sb);
      const showBulpan = hasBulpanFeature(currentChannel);

      const container = document.getElementById("mainContent");
      container.innerHTML = "";

      const shell = document.createElement("div");
      shell.className = "sb-section-shell";

      const summaryGrid = document.createElement("div");
      summaryGrid.className = "sb-summary-grid";

      const teamCardsHtml = [];
      for (let t = 0; t < teamCount; t++) {
        const teamObj = (modeData.teams && modeData.teams[t]) || {};
        const teamName = (teamObj.name || "").trim() || `TEAM ${t + 1}`;
        const stats = computeTeamScoreboardStats(sb, teamModeKey, t, maxMembers);
        const targetFieldKey = `sb-ttarget-${currentChannel}-${teamModeKey}-${t}`;
        const bulpanFieldKey = `sb-tbulpan-${currentChannel}-${teamModeKey}-${t}`;
        const targetVal = (focusSnap && focusSnap.fieldKey === targetFieldKey)
          ? focusSnap.value
          : String(stats.effectiveTeamTarget);
        const bulpanVal = (focusSnap && focusSnap.fieldKey === bulpanFieldKey)
          ? focusSnap.value
          : String(stats.bulpanCount);

        const miniPctStyle = pctMode === "team" ? "" : "display:none;";
        summaryGrid.innerHTML += `
          <div class="sb-mini-card">
            <span class="sb-mini-name" title="${escapeHtml(teamName)}">${escapeHtml(teamName)}</span>
            <span class="sb-mini-right">
              <span class="sb-mini-score" id="sbMiniScore-${teamModeKey}-${t}">${formatNumberDisplay(stats.finalScore)}점</span>
              <span class="sb-mini-pct-pill info-text" id="sbMiniPct-${teamModeKey}-${t}" style="${miniPctStyle}">${escapeHtml(stats.teamTargetPctText)}</span>
            </span>
          </div>
        `;

        const memberHeaders = [];
        for (let s = 0; s < maxMembers; s++) {
          const mObj = (teamObj.members && teamObj.members[s]) || {};
          const mName = (mObj.name || "").trim() || `멤버 ${s + 1}`;
          memberHeaders.push(`<th>${escapeHtml(mName)}<br/>킬</th><th>${escapeHtml(mName)}<br/>데스</th>`);
        }

        const rowsHtml = stats.roundRows.map(row => {
          const mapFieldKey = `sb-mapname-${currentChannel}-${teamModeKey}-${t}-${row.rNum}`;
          const mapVal = (focusSnap && focusSnap.fieldKey === mapFieldKey)
            ? focusSnap.value
            : row.mapName;

          const memberCells = [];
          for (let s = 0; s < maxMembers; s++) {
            const killFieldKey = `sb-kill-${currentChannel}-${teamModeKey}-${t}-${row.rNum}-${s}`;
            const rawKill = (focusSnap && focusSnap.fieldKey === killFieldKey)
              ? focusSnap.value
              : row.cellKills[s];
            const isDead = row.cellDeaths[s];
            const penVal = row.cellPenalties[s];

            memberCells.push(`
              <td>
                <input
                  type="number"
                  step="any"
                  class="kill-input"
                  data-field-key="${killFieldKey}"
                  data-sb-kill="1"
                  data-t-idx="${t}"
                  data-r-num="${row.rNum}"
                  data-s-idx="${s}"
                  value="${escapeHtml(rawKill)}"
                  placeholder="0"
                />
              </td>
              <td>
                <div class="death-cell-wrap">
                  <input
                    type="checkbox"
                    class="death-chk"
                    data-sb-death="1"
                    data-t-idx="${t}"
                    data-r-num="${row.rNum}"
                    data-s-idx="${s}"
                    ${isDead ? "checked" : ""}
                    title="데스 체크 (감점 ${formatNumberDisplay(stats.memberRoster[s] ? stats.memberRoster[s].penalty : 0)})"
                  />
                  ${isDead ? `<span class="pen-tag">-${formatNumberDisplay(penVal)}</span>` : ""}
                </div>
              </td>
            `);
          }

          return `
            <tr>
              <td class="round-col">${row.rNum}R</td>
              <td class="map-col">
                <input
                  type="text"
                  class="map-name-input"
                  data-field-key="${mapFieldKey}"
                  data-sb-mapname="1"
                  data-t-idx="${t}"
                  data-r-num="${row.rNum}"
                  value="${escapeHtml(mapVal)}"
                  placeholder="맵"
                />
              </td>
              ${memberCells.join("")}
              <td>
                <div class="map-chk-group">
                  <label class="map-chk-label" title="큰맵 보너스 (+${sb.big_map_points ?? 8})">
                    <input type="checkbox" class="map-chk" data-sb-map="1" data-field="big_map" data-t-idx="${t}" data-r-num="${row.rNum}" ${row.bigMap ? "checked" : ""} />
                    <span>큰</span>
                  </label>
                  <label class="map-chk-label" title="작은맵 보너스 (+${sb.small_map_points ?? 5})">
                    <input type="checkbox" class="map-chk" data-sb-map="1" data-field="small_map" data-t-idx="${t}" data-r-num="${row.rNum}" ${row.smallMap ? "checked" : ""} />
                    <span>작</span>
                  </label>
                </div>
              </td>
              <td class="round-sum-cell" id="sbRoundSum-${teamModeKey}-${t}-${row.rNum}">${formatNumberDisplay(row.rScore)}</td>
            </tr>
          `;
        }).join("");

        const pctTopHtml = pctMode === "team"
          ? `<span class="sb-pct-pill" id="sbTeamPct-${teamModeKey}-${t}">팀 달성률 ${escapeHtml(stats.teamTargetPctText)}</span>`
          : "";
        const bulpanTopHtml = showBulpan
          ? `<span>불판 ${stats.bulpanCount} (${escapeHtml(stats.bulpanPctText)})</span>`
          : "";
        const bulpanInputHtml = showBulpan
          ? `<label class="team-target-inline">
               <span>불판</span>
               <input type="number" class="bulpan-input" data-field-key="${bulpanFieldKey}" data-sb-bulpan="1" data-t-idx="${t}" min="0" max="9999" value="${escapeHtml(bulpanVal)}" />
             </label>`
          : "";

        const tableSectionHtml = `
          <div class="sb-team-card">
            <div class="sb-team-top">
              <div class="sb-team-title-wrap">
                <span class="sb-team-title">${escapeHtml(teamName)}</span>
                <label class="team-target-inline">
                  <span>합목표</span>
                  <input type="number" class="target-input" data-field-key="${targetFieldKey}" data-sb-target="1" data-t-idx="${t}" min="1" max="999999" value="${escapeHtml(targetVal)}" />
                </label>
                ${bulpanInputHtml}
              </div>
              <div class="sb-team-totals" id="sbTeamTotals-${teamModeKey}-${t}">
                <span>킬 ${formatNumberDisplay(stats.totalKills)}</span>
                <span>치킨 ${formatNumberDisplay(stats.totalChickenBonus)}</span>
                <span>감점 ${formatNumberDisplay(stats.totalPenalty)}</span>
                <span>총점 ${formatNumberDisplay(stats.finalScore)}</span>
                ${bulpanTopHtml}
                ${pctTopHtml}
              </div>
            </div>
            <div class="sb-table-wrap">
              <table class="sb-table">
                <thead>
                  <tr>
                    <th class="round-col">R</th>
                    <th class="map-col">맵</th>
                    ${memberHeaders.join("")}
                    <th>맵</th>
                    <th>점수</th>
                  </tr>
                </thead>
                <tbody>
                  ${rowsHtml}
                </tbody>
              </table>
            </div>
          </div>
        `;

        const boardSideHtml = `
          <div class="sb-team-board-side" id="sbBoardSide-${teamModeKey}-${t}">
            ${renderTeamPhotoBoardHtml(sb, teamModeKey, t, maxMembers, stats)}
          </div>
        `;

        teamCardsHtml.push(`
          <div class="sb-team-row">
            ${tableSectionHtml}
            ${boardSideHtml}
          </div>
        `);
      }

      shell.appendChild(summaryGrid);

      const teamsWrap = document.createElement("div");
      teamsWrap.style.width = "100%";
      teamsWrap.innerHTML = teamCardsHtml.join("");
      shell.appendChild(teamsWrap);
      container.appendChild(shell);

      container.querySelectorAll('input[data-sb-mapname="1"]').forEach(inp => {
        inp.addEventListener("input", () => {
          const tIdx = parseInt(inp.dataset.tIdx, 10);
          const rNum = parseInt(inp.dataset.rNum, 10);
          const val = String(inp.value || "").trim();
          const curSb = getScoreboardData();
          const modeRounds = curSb.rounds_by_mode[teamModeKey];
          const tKey = `t${tIdx}`;
          const rKey = `r${rNum}`;
          if (!modeRounds[tKey]) modeRounds[tKey] = {};
          const prev = modeRounds[tKey][rKey] || {};
          modeRounds[tKey][rKey] = {
            map_name: val,
            kills: Array.isArray(prev.kills) ? [...prev.kills] : [],
            deaths: Array.isArray(prev.deaths) ? [...prev.deaths] : [],
            big_map: Boolean(prev.big_map),
            small_map: Boolean(prev.small_map)
          };
          queueItemPatch("sb_map_name", { mode: teamModeKey, t_idx: tIdx, r_num: rNum, value: val }, 140);
        });
      });

      container.querySelectorAll('input[data-sb-kill="1"]').forEach(inp => {
        inp.addEventListener("input", () => {
          const tIdx = parseInt(inp.dataset.tIdx, 10);
          const rNum = parseInt(inp.dataset.rNum, 10);
          const sIdx = parseInt(inp.dataset.sIdx, 10);
          const rawVal = inp.value;
          const curSb = getScoreboardData();
          const modeRounds = curSb.rounds_by_mode[teamModeKey];
          const tKey = `t${tIdx}`;
          const rKey = `r${rNum}`;
          if (!modeRounds[tKey]) modeRounds[tKey] = {};
          const prev = modeRounds[tKey][rKey] || {};
          const kills = Array.isArray(prev.kills) ? [...prev.kills] : [];
          while (kills.length <= sIdx) kills.push("");
          kills[sIdx] = rawVal;
          modeRounds[tKey][rKey] = {
            map_name: prev.map_name || "",
            kills,
            deaths: Array.isArray(prev.deaths) ? [...prev.deaths] : [],
            big_map: Boolean(prev.big_map),
            small_map: Boolean(prev.small_map)
          };
          updateScoreboardTeamHeaderDom(curSb, teamModeKey, tIdx, maxMembers);
          const rSumEl = document.getElementById(`sbRoundSum-${teamModeKey}-${tIdx}-${rNum}`);
          if (rSumEl) {
            const st = computeTeamScoreboardStats(curSb, teamModeKey, tIdx, maxMembers);
            const rowObj = st.roundRows.find(x => x.rNum === rNum);
            if (rowObj) rSumEl.textContent = formatNumberDisplay(rowObj.rScore);
          }
          queueItemPatch("sb_kill", { mode: teamModeKey, t_idx: tIdx, r_num: rNum, s_idx: sIdx, value: rawVal }, 100);
        });
      });

      container.querySelectorAll('input[data-sb-death="1"]').forEach(chk => {
        chk.addEventListener("change", () => {
          const tIdx = parseInt(chk.dataset.tIdx, 10);
          const rNum = parseInt(chk.dataset.rNum, 10);
          const sIdx = parseInt(chk.dataset.sIdx, 10);
          const checked = Boolean(chk.checked);
          const curSb = getScoreboardData();
          const modeRounds = curSb.rounds_by_mode[teamModeKey];
          const tKey = `t${tIdx}`;
          const rKey = `r${rNum}`;
          if (!modeRounds[tKey]) modeRounds[tKey] = {};
          const prev = modeRounds[tKey][rKey] || {};
          const deaths = Array.isArray(prev.deaths) ? [...prev.deaths] : [];
          while (deaths.length <= sIdx) deaths.push(false);
          deaths[sIdx] = checked;
          modeRounds[tKey][rKey] = {
            map_name: prev.map_name || "",
            kills: Array.isArray(prev.kills) ? [...prev.kills] : [],
            deaths,
            big_map: Boolean(prev.big_map),
            small_map: Boolean(prev.small_map)
          };
          renderScoreboard(true);
          queueItemPatch("sb_death", { mode: teamModeKey, t_idx: tIdx, r_num: rNum, s_idx: sIdx, checked }, 60);
        });
      });

      container.querySelectorAll('input[data-sb-map="1"]').forEach(chk => {
        chk.addEventListener("change", () => {
          const tIdx = parseInt(chk.dataset.tIdx, 10);
          const rNum = parseInt(chk.dataset.rNum, 10);
          const field = chk.dataset.field;
          const checked = Boolean(chk.checked);
          const curSb = getScoreboardData();
          const modeRounds = curSb.rounds_by_mode[teamModeKey];
          const tKey = `t${tIdx}`;
          const rKey = `r${rNum}`;
          if (!modeRounds[tKey]) modeRounds[tKey] = {};
          const prev = modeRounds[tKey][rKey] || {};
          modeRounds[tKey][rKey] = {
            map_name: prev.map_name || "",
            kills: Array.isArray(prev.kills) ? [...prev.kills] : [],
            deaths: Array.isArray(prev.deaths) ? [...prev.deaths] : [],
            big_map: field === "big_map" ? checked : Boolean(prev.big_map),
            small_map: field === "small_map" ? checked : Boolean(prev.small_map)
          };
          updateScoreboardTeamHeaderDom(curSb, teamModeKey, tIdx, maxMembers);
          const rSumEl = document.getElementById(`sbRoundSum-${teamModeKey}-${tIdx}-${rNum}`);
          if (rSumEl) {
            const st = computeTeamScoreboardStats(curSb, teamModeKey, tIdx, maxMembers);
            const rowObj = st.roundRows.find(x => x.rNum === rNum);
            if (rowObj) rSumEl.textContent = formatNumberDisplay(rowObj.rScore);
          }
          queueItemPatch("sb_map", { mode: teamModeKey, t_idx: tIdx, r_num: rNum, field, checked }, 60);
        });
      });

      container.querySelectorAll('input[data-sb-target="1"]').forEach(inp => {
        inp.addEventListener("input", () => {
          const tIdx = parseInt(inp.dataset.tIdx, 10);
          const curSb = getScoreboardData();
          const cleanVal = setTeamTargetScore(curSb, teamModeKey, tIdx, inp.value);
          updateScoreboardTeamHeaderDom(curSb, teamModeKey, tIdx, maxMembers);
          queueItemPatch("sb_team_target", { mode: teamModeKey, t_idx: tIdx, value: cleanVal }, 120);
        });
      });

      container.querySelectorAll('input[data-sb-bulpan="1"]').forEach(inp => {
        inp.addEventListener("input", () => {
          const tIdx = parseInt(inp.dataset.tIdx, 10);
          const curSb = getScoreboardData();
          const cleanVal = setTeamBulpanCount(curSb, teamModeKey, tIdx, inp.value);
          updateScoreboardTeamHeaderDom(curSb, teamModeKey, tIdx, maxMembers);
          queueItemPatch("sb_team_bulpan", { mode: teamModeKey, t_idx: tIdx, value: cleanVal }, 120);
        });
      });

      if (preserveFocus) {
        restoreFocusSnapshot(focusSnap);
      }
    }

    function renderTeamMode(preserveFocus = false) {
      const focusSnap = preserveFocus ? getFocusSnapshot() : null;
      const meta = getModeMeta();
      const modeData = getModeData();
      const teamCount = modeData.team_count || 2;
      const maxMembers = meta.max_members || 4;
      const container = document.getElementById("mainContent");
      container.innerHTML = "";

      const completedEntries = [];
      for (let t = 0; t < teamCount; t++) {
        const savedTeam = (modeData.teams && modeData.teams[t]) || {};
        if (savedTeam.completed) {
          completedEntries.push({ tIdx: t, savedTeam });
        }
      }

      if (teamModeSubTab === "completed") {
        if (completedEntries.length === 0) {
          const emptyCard = document.createElement("div");
          emptyCard.className = "card";
          emptyCard.innerHTML = `<div class="info-text">아직 완료 처리된 팀이 없습니다. 팀 편성 탭에서 '완료' 버튼을 눌러 팀을 완료 처리하세요.</div>`;
          container.appendChild(emptyCard);
          return;
        }

        completedEntries.forEach(({ tIdx, savedTeam }) => {
          const teamName = (savedTeam.name || "").trim() || `TEAM ${tIdx + 1}`;
          const snap = savedTeam.completed_summary || {};
          const metrics = calculateTeamRosterMetrics(currentMode, tIdx, maxMembers);
          const teamSum = snap.teamSum !== undefined ? snap.teamSum : metrics.teamSum;
          const penalty = snap.penalty !== undefined ? snap.penalty : metrics.penalty;
          const handicap = snap.handicap !== undefined ? snap.handicap : metrics.handicap;
          const targetScore = snap.targetScore !== undefined ? snap.targetScore : metrics.targetKillSum;
          const activeMembers = snap.activeMembers !== undefined ? snap.activeMembers : metrics.activeMembers;
          const memberNames = Array.isArray(snap.memberNames) && snap.memberNames.length
            ? snap.memberNames
            : metrics.memberNames;

          const card = document.createElement("div");
          card.className = "card is-completed-team";
          card.innerHTML = `
            <div class="team-header">
              <div class="team-title-group">
                <span class="team-badge">${escapeHtml(teamName)}</span>
                <span class="done-pill">완료됨</span>
                <span class="info-text">${memberNames.length ? escapeHtml(memberNames.join(", ")) : `${activeMembers}명`}</span>
              </div>
              <div class="team-right">
                <span class="summary-text">합계 ${formatNumberDisplay(teamSum)} (감점 ${formatNumberDisplay(penalty)} / 핸디 ${formatNumberDisplay(handicap)})</span>
                <button
                  type="button"
                  class="complete-btn is-done"
                  onclick="toggleTeamComplete('${currentMode}', ${tIdx})"
                  ${fullEdit ? "" : "disabled"}
                >완료 취소</button>
              </div>
            </div>
            <div class="completed-stat-bar">
              <div class="completed-stat-chip">합목표점수<span>${formatNumberDisplay(targetScore)}</span></div>
              <div class="completed-stat-chip">총합 감점<span>${formatNumberDisplay(penalty)}</span></div>
              <div class="completed-stat-chip">팀 합계<span>${formatNumberDisplay(teamSum)}</span></div>
            </div>
          `;
          container.appendChild(card);
        });
        return;
      }

      for (let t = 0; t < teamCount; t++) {
        const savedTeam = (modeData.teams && modeData.teams[t]) || {};
        const isCompleted = Boolean(savedTeam.completed);
        const savedMembers = Array.isArray(savedTeam.members) ? savedTeam.members : [];
        const teamNameFieldKey = `mode-tname-${currentChannel}-${currentMode}-${t}`;
        const teamNameVal = (focusSnap && focusSnap.fieldKey === teamNameFieldKey)
          ? focusSnap.value
          : ((savedTeam.name || "").trim() || `TEAM ${t + 1}`);

        const card = document.createElement("div");
        card.className = "card" + (isCompleted ? " is-completed-team" : "");

        const header = document.createElement("div");
        header.className = "team-header";

        const titleGroup = document.createElement("div");
        titleGroup.className = "team-title-group";

        const badge = document.createElement("span");
        badge.className = "team-badge";
        badge.textContent = `${t + 1}팀`;

        const nameInput = document.createElement("input");
        nameInput.type = "text";
        nameInput.value = teamNameVal;
        nameInput.placeholder = `TEAM ${t + 1}`;
        nameInput.disabled = !fullEdit;
        nameInput.dataset.fieldKey = teamNameFieldKey;
        nameInput.addEventListener("input", () => {
          if (!fullEdit) return;
          const cleanName = String(nameInput.value || "").trim() || `TEAM ${t + 1}`;
          const teamObj = ensureTeamObject(currentMode, t);
          teamObj.name = cleanName;
          queueItemPatch("mode_team_name", { mode: currentMode, t_idx: t, name: cleanName }, 120);
        });

        titleGroup.appendChild(badge);
        titleGroup.appendChild(nameInput);

        if (isCompleted) {
          const doneBadge = document.createElement("span");
          doneBadge.className = "done-pill";
          doneBadge.textContent = "완료됨";
          titleGroup.appendChild(doneBadge);
        }

        const rightGroup = document.createElement("div");
        rightGroup.className = "team-right";

        const summarySpan = document.createElement("span");
        summarySpan.className = "summary-text";

        const completeBtn = document.createElement("button");
        completeBtn.type = "button";
        completeBtn.className = "complete-btn" + (isCompleted ? " is-done" : "");
        completeBtn.textContent = isCompleted ? "완료됨 (취소)" : "완료";
        completeBtn.disabled = !fullEdit;
        completeBtn.onclick = () => toggleTeamComplete(currentMode, t);

        rightGroup.appendChild(summarySpan);
        rightGroup.appendChild(completeBtn);

        header.appendChild(titleGroup);
        header.appendChild(rightGroup);
        card.appendChild(header);

        const rowRefs = [];
        for (let s = 0; s < maxMembers; s++) {
          const sm = savedMembers[s] || {};
          const row = document.createElement("div");
          row.className = "member-row";

          const slotLabel = document.createElement("span");
          slotLabel.className = "slot-label";
          slotLabel.textContent = `#${s + 1}`;

          const nameFieldKey = `mode-mname-${currentChannel}-${currentMode}-${t}-${s}`;
          const nameInp = document.createElement("input");
          nameInp.type = "text";
          nameInp.className = "member-name";
          nameInp.placeholder = "멤버 이름";
          nameInp.disabled = !fullEdit;
          nameInp.dataset.fieldKey = nameFieldKey;
          nameInp.value = (focusSnap && focusSnap.fieldKey === nameFieldKey)
            ? focusSnap.value
            : (sm.name || "");

          const tierSelect = document.createElement("select");
          tierSelect.disabled = !fullEdit;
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

          const initialName = nameInp.value.trim();
          const autoMatchedTier = initialName ? lookupAutoTier(initialName) : "";
          const initialTier = autoMatchedTier || sm.tier || "";
          tierSelect.value = state.tiers.includes(initialTier) ? initialTier : "";

          const initialRule = getTierStatRule(tierSelect.value);

          const penFieldKey = `mode-mpen-${currentChannel}-${currentMode}-${t}-${s}`;
          const penLabel = document.createElement("span");
          penLabel.className = "field-label";
          penLabel.textContent = "감점";
          const penInp = document.createElement("input");
          penInp.type = "number";
          penInp.step = "any";
          penInp.className = "stat-num-input";
          penInp.disabled = !fullEdit;
          penInp.dataset.fieldKey = penFieldKey;
          const defaultPenVal = initialRule ? initialRule.penalty : (sm.penalty ?? 0);
          penInp.value = (focusSnap && focusSnap.fieldKey === penFieldKey)
            ? focusSnap.value
            : defaultPenVal;

          const hanFieldKey = `mode-mhan-${currentChannel}-${currentMode}-${t}-${s}`;
          const hanLabel = document.createElement("span");
          hanLabel.className = "field-label";
          hanLabel.textContent = "핸디";
          const hanInp = document.createElement("input");
          hanInp.type = "number";
          hanInp.step = "any";
          hanInp.className = "stat-num-input";
          hanInp.disabled = !fullEdit;
          hanInp.dataset.fieldKey = hanFieldKey;
          hanInp.value = (focusSnap && focusSnap.fieldKey === hanFieldKey)
            ? focusSnap.value
            : (sm.handicap ?? 0);

          const targetFieldKey = `mode-mtarget-${currentChannel}-${currentMode}-${t}-${s}`;
          const targetLabel = document.createElement("span");
          targetLabel.className = "field-label";
          targetLabel.textContent = "목표점수";
          const targetInp = document.createElement("input");
          targetInp.type = "number";
          targetInp.step = "any";
          targetInp.min = "0";
          targetInp.className = "stat-num-input";
          targetInp.disabled = !fullEdit;
          targetInp.dataset.fieldKey = targetFieldKey;
          const defaultTargetVal = initialRule ? initialRule.target : (sm.personal_target ?? 0);
          targetInp.value = (focusSnap && focusSnap.fieldKey === targetFieldKey)
            ? focusSnap.value
            : defaultTargetVal;

          const syncMemberSlotToState = (changedField = null) => {
            const mSlot = ensureTeamMemberSlot(currentMode, t, s);
            mSlot.slot = s + 1;
            mSlot.name = String(nameInp.value || "").trim();
            mSlot.tier = tierSelect.value || "";
            mSlot.penalty = parseDecimalInput(penInp.value);
            mSlot.handicap = parseDecimalInput(hanInp.value);
            mSlot.personal_target = Math.max(0, parseDecimalInput(targetInp.value));

            if (changedField === "name") {
              queueItemPatch("mode_member_field", { mode: currentMode, t_idx: t, s_idx: s, field: "name", value: mSlot.name }, 120);
              if (mSlot.tier) {
                queueItemPatch("mode_member_field", { mode: currentMode, t_idx: t, s_idx: s, field: "tier", value: mSlot.tier }, 120);
              }
              if (initialRule || lookupAutoTier(mSlot.name)) {
                queueItemPatch("mode_member_field", { mode: currentMode, t_idx: t, s_idx: s, field: "penalty", value: mSlot.penalty }, 120);
                queueItemPatch("mode_member_field", { mode: currentMode, t_idx: t, s_idx: s, field: "personal_target", value: mSlot.personal_target }, 120);
              }
            } else if (changedField === "tier") {
              queueItemPatch("mode_member_field", { mode: currentMode, t_idx: t, s_idx: s, field: "tier", value: mSlot.tier }, 80);
              queueItemPatch("mode_member_field", { mode: currentMode, t_idx: t, s_idx: s, field: "penalty", value: mSlot.penalty }, 80);
              queueItemPatch("mode_member_field", { mode: currentMode, t_idx: t, s_idx: s, field: "personal_target", value: mSlot.personal_target }, 80);
            } else if (changedField) {
              queueItemPatch("mode_member_field", { mode: currentMode, t_idx: t, s_idx: s, field: changedField, value: mSlot[changedField] }, 120);
            }
          };

          const applyTierRuleToInputs = (tierName) => {
            const rule = getTierStatRule(tierName);
            if (!rule) return;
            penInp.value = rule.penalty;
            targetInp.value = rule.target;
          };

          const recalcTeamSummary = (patchField = null) => {
            let activeMembers = 0;
            let totalPenalty = 0;
            let totalHandicap = 0;
            let totalPersonalTarget = 0;

            rowRefs.forEach(r => {
              const hasName = r.nameInp.value.trim().length > 0;
              const hasTier = r.tierSelect.value.trim().length > 0;
              if (hasName || hasTier) activeMembers += 1;

              const pVal = parseDecimalInput(r.penInp.value);
              const hVal = parseDecimalInput(r.hanInp.value);
              const tVal = Math.max(0, parseDecimalInput(r.targetInp.value));

              totalPenalty += pVal;
              totalHandicap += hVal;
              totalPersonalTarget += tVal;
            });

            const teamSum = totalHandicap - totalPenalty;
            const summaryText = `멤버 ${activeMembers}/${maxMembers} · 합계 ${formatNumberDisplay(teamSum)} (감점 ${formatNumberDisplay(totalPenalty)} / 핸디 ${formatNumberDisplay(totalHandicap)}) · 합목표점수 ${formatNumberDisplay(totalPersonalTarget)}`;
            summarySpan.textContent = summaryText;

            const teamObj = ensureTeamObject(currentMode, t);
            teamObj.summary = summaryText;
            syncMemberSlotToState(patchField);
          };

          nameInp.addEventListener("input", () => {
            if (!fullEdit) return;
            const matchedTier = lookupAutoTier(nameInp.value);
            if (matchedTier && state.tiers.includes(matchedTier)) {
              tierSelect.value = matchedTier;
              applyTierRuleToInputs(matchedTier);
            }
            recalcTeamSummary("name");
          });

          tierSelect.addEventListener("change", () => {
            if (!fullEdit) return;
            if (tierSelect.value) {
              applyTierRuleToInputs(tierSelect.value);
            }
            recalcTeamSummary("tier");
          });

          penInp.addEventListener("input", () => {
            if (!fullEdit) return;
            recalcTeamSummary("penalty");
          });

          hanInp.addEventListener("input", () => {
            if (!fullEdit) return;
            recalcTeamSummary("handicap");
          });

          targetInp.addEventListener("input", () => {
            if (!fullEdit) return;
            recalcTeamSummary("personal_target");
          });

          row.appendChild(slotLabel);
          row.appendChild(nameInp);
          row.appendChild(tierSelect);
          row.appendChild(penLabel);
          row.appendChild(penInp);
          row.appendChild(hanLabel);
          row.appendChild(hanInp);
          row.appendChild(targetLabel);
          row.appendChild(targetInp);
          card.appendChild(row);

          rowRefs.push({ nameInp, tierSelect, penInp, hanInp, targetInp });
        }

        let initActive = 0;
        let initPen = 0;
        let initHan = 0;
        let initTarget = 0;
        rowRefs.forEach(r => {
          if (r.nameInp.value.trim().length > 0 || r.tierSelect.value.trim().length > 0) {
            initActive += 1;
          }
          initPen += parseDecimalInput(r.penInp.value);
          initHan += parseDecimalInput(r.hanInp.value);
          initTarget += Math.max(0, parseDecimalInput(r.targetInp.value));
        });
        const initSum = initHan - initPen;
        const initSummaryText = `멤버 ${initActive}/${maxMembers} · 합계 ${formatNumberDisplay(initSum)} (감점 ${formatNumberDisplay(initPen)} / 핸디 ${formatNumberDisplay(initHan)}) · 합목표점수 ${formatNumberDisplay(initTarget)}`;
        summarySpan.textContent = initSummaryText;

        const teamObj = ensureTeamObject(currentMode, t);
        teamObj.summary = initSummaryText;
        for (let s = 0; s < maxMembers; s++) {
          const r = rowRefs[s];
          const mSlot = ensureTeamMemberSlot(currentMode, t, s);
          mSlot.slot = s + 1;
          mSlot.name = String(r.nameInp.value || "").trim();
          mSlot.tier = r.tierSelect.value || "";
          mSlot.penalty = parseDecimalInput(r.penInp.value);
          mSlot.handicap = parseDecimalInput(r.hanInp.value);
          mSlot.personal_target = Math.max(0, parseDecimalInput(r.targetInp.value));
        }

        container.appendChild(card);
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

      const groupsWrapper = document.createElement("div");
      groupsWrapper.className = "tier-groups-wrap";

      const tierGroups = state.tier_groups || [
        { group: "0티어", tiers: state.tiers.filter(t => t.startsWith("0티어")) },
        { group: "1티어", tiers: state.tiers.filter(t => t.startsWith("1티어")) },
        { group: "2티어", tiers: state.tiers.filter(t => t.startsWith("2티어")) },
        { group: "3티어", tiers: state.tiers.filter(t => t.startsWith("3티어")) },
        { group: "4티어", tiers: state.tiers.filter(t => t.startsWith("4티어")) }
      ];

      if (tierSubTab === "settings") {
        const rules = getTierRules();
        tierGroups.forEach(grp => {
          const subTiers = grp.tiers || [];
          const groupCard = document.createElement("div");
          groupCard.className = "tier-group-card";

          const banner = document.createElement("div");
          banner.className = "tier-group-banner";
          banner.innerHTML = `
            <span>${escapeHtml(grp.group)} 규칙 설정</span>
            <span class="tier-group-count">${subTiers.length}개 세부 티어</span>
          `;
          groupCard.appendChild(banner);

          const listWrap = document.createElement("div");
          listWrap.style.padding = "10px 12px";
          listWrap.style.display = "flex";
          listWrap.style.flexDirection = "column";
          listWrap.style.gap = "8px";

          subTiers.forEach(tierName => {
            const rObj = rules[tierName] || { penalty: 0, target: 0 };
            const penKey = `trule-pen-${tierName}`;
            const tgtKey = `trule-tgt-${tierName}`;
            const penVal = (focusSnap && focusSnap.fieldKey === penKey) ? focusSnap.value : rObj.penalty;
            const tgtVal = (focusSnap && focusSnap.fieldKey === tgtKey) ? focusSnap.value : rObj.target;

            const row = document.createElement("div");
            row.style.display = "flex";
            row.style.alignItems = "center";
            row.style.justifyContent = "space-between";
            row.style.gap = "10px";
            row.style.padding = "6px 10px";
            row.style.border = "1px solid var(--border-main)";
            row.style.borderRadius = "8px";
            row.style.background = "var(--bg-subtle)";

            row.innerHTML = `
              <strong style="min-width:92px; font-size:13px; color:var(--text-strong);">${escapeHtml(tierName)}</strong>
              <div style="display:flex; align-items:center; gap:10px; flex-wrap:wrap;">
                <label class="target-inline">
                  <span>감점</span>
                  <input type="number" step="any" class="stat-num-input" data-field-key="${penKey}" value="${escapeHtml(penVal)}" ${fullEdit ? "" : "disabled"} />
                </label>
                <label class="target-inline">
                  <span>목표점수</span>
                  <input type="number" step="any" min="0" class="stat-num-input" data-field-key="${tgtKey}" value="${escapeHtml(tgtVal)}" ${fullEdit ? "" : "disabled"} />
                </label>
              </div>
            `;

            const [penInp, tgtInp] = row.querySelectorAll("input");
            penInp.addEventListener("input", () => {
              if (!fullEdit) return;
              const val = parseDecimalInput(penInp.value);
              if (!rules[tierName]) rules[tierName] = { penalty: 0, target: 0 };
              rules[tierName].penalty = val;
              queueItemPatch("tier_rule_update", { tier: tierName, penalty: val }, 140);
            });
            tgtInp.addEventListener("input", () => {
              if (!fullEdit) return;
              const val = Math.max(0, parseDecimalInput(tgtInp.value));
              if (!rules[tierName]) rules[tierName] = { penalty: 0, target: 0 };
              rules[tierName].target = val;
              queueItemPatch("tier_rule_update", { tier: tierName, target: val }, 140);
            });

            listWrap.appendChild(row);
          });

          groupCard.appendChild(listWrap);
          groupsWrapper.appendChild(groupCard);
        });

        container.appendChild(groupsWrapper);
        if (preserveFocus) restoreFocusSnapshot(focusSnap);
        return;
      }

      tierGroups.forEach(grp => {
        const subTiers = grp.tiers || [];
        const totalInGroup = subTiers.reduce((acc, tName) => acc + ((board[tName] || []).length), 0);

        const groupCard = document.createElement("div");
        groupCard.className = "tier-group-card";

        const banner = document.createElement("div");
        banner.className = "tier-group-banner";
        banner.innerHTML = `
          <span>${escapeHtml(grp.group)}</span>
          <span class="tier-group-count">${totalInGroup}명</span>
        `;
        groupCard.appendChild(banner);

        const colsWrap = document.createElement("div");
        colsWrap.className = "subtier-cols " + (subTiers.length >= 4 ? "cols-4" : "cols-1");

        subTiers.forEach(tierName => {
          const players = board[tierName] || [];
          const col = document.createElement("div");
          col.className = "subtier-col";

          const colHeader = document.createElement("div");
          colHeader.className = "subtier-col-header";
          colHeader.textContent = `${tierName} (${players.length})`;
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

          const addFieldKey = `tier-add-${currentChannel}-${tierName}`;
          const addInput = document.createElement("input");
          addInput.type = "text";
          addInput.className = "subtier-add-input";
          addInput.placeholder = "이름";
          addInput.disabled = !fullEdit;
          addInput.dataset.fieldKey = addFieldKey;
          if (focusSnap && focusSnap.fieldKey === addFieldKey) {
            addInput.value = focusSnap.value;
          }

          const addBtn = document.createElement("button");
          addBtn.type = "button";
          addBtn.className = "primary subtier-add-btn";
          addBtn.textContent = "+";
          addBtn.disabled = !fullEdit;

          const submitAdd = () => {
            if (!fullEdit) return;
            const val = addInput.value.trim();
            if (!val) return;
            addPlayerToTier(tierName, val);
          };

          addBtn.onclick = submitAdd;
          addInput.addEventListener("keydown", (e) => {
            if (e.key === "Enter") {
              e.preventDefault();
              submitAdd();
            }
          });

          addBox.appendChild(addInput);
          addBox.appendChild(addBtn);
          col.appendChild(addBox);

          colsWrap.appendChild(col);
        });

        groupCard.appendChild(colsWrap);
        groupsWrapper.appendChild(groupCard);
      });

      container.appendChild(groupsWrapper);

      if (preserveFocus) {
        restoreFocusSnapshot(focusSnap);
      }
    }

    function addPlayerToTier(tierName, playerName) {
      if (!fullEdit) return;
      const cleanName = (playerName || "").trim();
      if (!cleanName) return;
      const board = getTierBoard();
      state.tiers.forEach(t => {
        board[t] = (board[t] || []).filter(n => n !== cleanName);
      });
      if (!Array.isArray(board[tierName])) board[tierName] = [];
      board[tierName].push(cleanName);
      renderTierBoard(false);
      queueItemPatch("tier_add_player", { tier: tierName, name: cleanName }, 40);
    }

    function removePlayerFromTier(tierName, playerName) {
      if (!fullEdit) return;
      const board = getTierBoard();
      board[tierName] = (board[tierName] || []).filter(n => n !== playerName);
      renderTierBoard(false);
      queueItemPatch("tier_remove_player", { tier: tierName, name: playerName }, 40);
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

      if (!fullEdit) return;
      const chParam = `channel=${encodeURIComponent(currentChannel)}`;

      if (currentMode === "tiers") {
        if (tierSubTab === "settings") {
          if (!confirm("티어별 감점 및 목표점수 규칙을 기본값으로 초기화하시겠습니까?")) return;
          state.tier_rules = JSON.parse(JSON.stringify(TIER_STAT_RULES));
          if (state.data) state.data.tier_rules = state.tier_rules;
          renderTierBoard(false);
          queueItemPatch("tier_rules_reset", {}, 40);
          document.getElementById("saveStatus").textContent = "티어 규칙 초기화 완료";
          return;
        }
        if (!confirm("통합 티어표를 기본값으로 초기화하시겠습니까?")) return;
        const res = await fetch(`/api/tier-board/reset?${chParam}`, {
          method: "POST",
          headers: authHeaders()
        });
        if (res.status === 403) {
          await reloadChannelState(currentChannel, false);
          return;
        }
        const data = await res.json();
        localVersion = Math.max(localVersion, data.version || 0);
        const resetBoard = data.tier_board || (data.data && data.data.tier_board) || {};
        state.tier_board = resetBoard;
        if (state.data) state.data.tier_board = resetBoard;
        renderTierBoard(false);
        document.getElementById("saveStatus").textContent = "통합 티어표 초기화 완료";
        return;
      }

      if (currentMode === "scoreboard") {
        const sb = getScoreboardData();
        const tMeta = getTeamModeMeta(sb.active_team_mode);
        if (!confirm(`${tMeta.label} 점수판 기록을 초기화하시겠습니까?`)) return;
        const res = await fetch(`/api/scoreboard/reset?${chParam}`, {
          method: "POST",
          headers: authHeaders()
        });
        if (res.status === 403) {
          await reloadChannelState(currentChannel, false);
          return;
        }
        const data = await res.json();
        localVersion = Math.max(localVersion, data.version || 0);
        if (data.data && data.data.scoreboard) {
          state.data.scoreboard = data.data.scoreboard;
        }
        renderScoreboard(false);
        document.getElementById("saveStatus").textContent = `${tMeta.label} 점수판 초기화 완료`;
        return;
      }

      const meta = getModeMeta();
      if (!confirm(`${meta.label} 모드의 모든 팀 데이터를 초기화하시겠습니까?`)) return;
      const res = await fetch(`/api/modes/${currentMode}/reset?${chParam}`, {
        method: "POST",
        headers: authHeaders()
      });
      if (res.status === 403) {
        await reloadChannelState(currentChannel, false);
        return;
      }
      const data = await res.json();
      localVersion = Math.max(localVersion, data.version || 0);
      if (data.data && data.data.modes) {
        state.data.modes = data.data.modes;
      }
      renderSettingsBar();
      renderTeamMode(false);
      document.getElementById("saveStatus").textContent = `${meta.label} 초기화 완료`;
    }

    function connectRealtimeStream() {
      if (eventSource) {
        eventSource.close();
        eventSource = null;
      }
      const lobbyParam = inLobby ? 1 : 0;
      const url = `/api/stream?channel=${encodeURIComponent(currentChannel)}&client_id=${encodeURIComponent(clientId)}&in_lobby=${lobbyParam}&edit_token=${encodeURIComponent(editToken)}`;
      eventSource = new EventSource(url);

      eventSource.onmessage = (event) => {
        try {
          const msg = JSON.parse(event.data);
          applyRemoteState(msg, true);
        } catch (err) {}
      };

      eventSource.onerror = () => {
        const statusEl = document.getElementById("saveStatus");
        if (statusEl) statusEl.textContent = "재연결 대기 중...";
      };
    }

    async function reloadChannelState(chId, preserveFocus = false) {
      const lobbyParam = inLobby ? 1 : 0;
      const res = await fetch(`/api/state?channel=${encodeURIComponent(chId)}&client_id=${encodeURIComponent(clientId)}&in_lobby=${lobbyParam}`, {
        headers: authHeaders()
      });
      const fresh = await res.json();
      state = fresh;
      currentChannel = fresh.channel || chId;
      if (!state.data) state.data = {};
      if (fresh.tier_board) {
        state.tier_board = fresh.tier_board;
        state.data.tier_board = fresh.tier_board;
      }
      if (fresh.tier_rules) {
        state.tier_rules = fresh.tier_rules;
        state.data.tier_rules = fresh.tier_rules;
      }
      if (state.data.scoreboard) {
        const serverView = state.data.scoreboard.view_style;
        if (localViewStyle === "board" || localViewStyle === "table") {
          state.data.scoreboard.view_style = localViewStyle;
        } else if (serverView === "board" || serverView === "table") {
          localViewStyle = serverView;
          setSavedViewStyle(serverView);
        }
      }
      localVersion = typeof fresh.version === "number" ? fresh.version : 0;
      fullEdit = Boolean(fresh.full_edit ?? fresh.logged_in);
      if (!fullEdit && editToken) {
        editToken = "";
        try { localStorage.removeItem(TOKEN_STORAGE_KEY); } catch (e) {}
      }

      if (!state.modes_meta.some(m => m.key === currentMode)) {
        currentMode = state.modes_meta[0]?.key || "solo";
      }

      syncShellVisibility();
      renderAuthBar();
      renderTabs();
      if (!inLobby) {
        renderSettingsBar();
      }
      renderMainContent(preserveFocus);
      if (!inLobby && fullEdit && quickPopupOpen) {
        renderQuickPopup(true);
      }
    }

    async function init() {
      applyDarkMode(getSavedDarkMode());
      const darkChk = document.getElementById("darkModeCheckbox");
      if (darkChk) {
        darkChk.addEventListener("change", () => applyDarkMode(darkChk.checked));
      }

      await reloadChannelState(currentChannel, false);
      connectRealtimeStream();
      startPresenceLoop();
      startSyncBackupLoop();
    }

    window.addEventListener("pagehide", () => {
      flushPendingOnUnload();
      sendPresenceHeartbeat(false);
    });
    window.addEventListener("beforeunload", () => {
      flushPendingOnUnload();
      sendPresenceHeartbeat(false);
    });
    document.addEventListener("visibilitychange", () => {
      if (document.visibilityState === "visible") {
        sendPresenceHeartbeat(!inLobby);
        if (state) {
          reloadChannelState(currentChannel, true).catch(() => {});
        }
      } else {
        flushPendingOnUnload();
      }
    });

    init();
  </script>
</body>
</html>
"""
