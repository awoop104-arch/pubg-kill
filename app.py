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


def apply_single_patch(db_obj: dict, ch_id: str, op_type: str, value, logged_in: bool):
    ch_data = db_obj["channels"][ch_id]
    sb = normalize_scoreboard_data(ch_data.get("scoreboard"))
    tl = normalize_team_lottery_data(ch_data.get("team_lottery"))
    modes = ch_data["modes"]
    valid_team_modes = {k for k, _, _ in TEAM_MODES}

    def require_auth():
        if not logged_in:
            raise HTTPException(status_code=403, detail="로그인이 필요한 기능입니다.")

    if op_type == "sb_meta":
        if not isinstance(value, dict):
            return
        if "active_team_mode" in value and str(value["active_team_mode"]) in valid_team_modes:
            sb["active_team_mode"] = str(value["active_team_mode"])
        if "view_style" in value and str(value["view_style"]) in {"table", "board"}:
            sb["view_style"] = str(value["view_style"])
        if "show_team_pct" in value:
            sb["show_team_pct"] = bool(value["show_team_pct"])
        if "show_personal_pct" in value:
            sb["show_personal_pct"] = bool(value["show_personal_pct"])
        if "big_map_points" in value:
            try:
                sb["big_map_points"] = max(0, min(999, int(value["big_map_points"])))
            except Exception:
                pass
        if "small_map_points" in value:
            try:
                sb["small_map_points"] = max(0, min(999, int(value["small_map_points"])))
            except Exception:
                pass
        ch_data["scoreboard"] = normalize_scoreboard_data(sb)
        return

    if op_type == "sb_team_target":
        if not isinstance(value, dict):
            return
        m_key = str(value.get("mode") or sb["active_team_mode"])
        if m_key not in valid_team_modes:
            return
        t_idx = max(0, min(9, int(value.get("t_idx", 0))))
        target_val = max(1, min(999999, int(value.get("target", sb["target_score"]))))
        t_map = sb["team_targets_by_mode"].setdefault(m_key, {})
        t_map[f"t{t_idx}"] = target_val
        ch_data["scoreboard"] = normalize_scoreboard_data(sb)
        return

    if op_type == "sb_kill":
        if not isinstance(value, dict):
            return
        m_key = str(value.get("mode") or sb["active_team_mode"])
        if m_key not in valid_team_modes:
            return
        t_idx = max(0, min(9, int(value.get("t_idx", 0))))
        r_num = max(1, min(MAX_ROUNDS, int(value.get("r_num", 1))))
        s_idx = max(0, min(7, int(value.get("s_idx", 0))))
        r_map = sb["rounds_by_mode"].setdefault(m_key, {})
        t_rounds = r_map.setdefault(f"t{t_idx}", {})
        entry = t_rounds.setdefault(f"r{r_num}", {"kills": [], "deaths": [], "big_map": False, "small_map": False})
        kills = list(entry.get("kills") or [])
        while len(kills) <= s_idx:
            kills.append("")
        kills[s_idx] = value.get("kill", "")
        entry["kills"] = kills
        ch_data["scoreboard"] = normalize_scoreboard_data(sb)
        return

    if op_type == "sb_death":
        if not isinstance(value, dict):
            return
        m_key = str(value.get("mode") or sb["active_team_mode"])
        if m_key not in valid_team_modes:
            return
        t_idx = max(0, min(9, int(value.get("t_idx", 0))))
        r_num = max(1, min(MAX_ROUNDS, int(value.get("r_num", 1))))
        s_idx = max(0, min(7, int(value.get("s_idx", 0))))
        r_map = sb["rounds_by_mode"].setdefault(m_key, {})
        t_rounds = r_map.setdefault(f"t{t_idx}", {})
        entry = t_rounds.setdefault(f"r{r_num}", {"kills": [], "deaths": [], "big_map": False, "small_map": False})
        deaths = list(entry.get("deaths") or [])
        while len(deaths) <= s_idx:
            deaths.append(False)
        deaths[s_idx] = bool(value.get("dead", False))
        entry["deaths"] = deaths
        ch_data["scoreboard"] = normalize_scoreboard_data(sb)
        return

    if op_type == "sb_map":
        if not isinstance(value, dict):
            return
        m_key = str(value.get("mode") or sb["active_team_mode"])
        if m_key not in valid_team_modes:
            return
        t_idx = max(0, min(9, int(value.get("t_idx", 0))))
        r_num = max(1, min(MAX_ROUNDS, int(value.get("r_num", 1))))
        r_map = sb["rounds_by_mode"].setdefault(m_key, {})
        t_rounds = r_map.setdefault(f"t{t_idx}", {})
        entry = t_rounds.setdefault(f"r{r_num}", {"kills": [], "deaths": [], "big_map": False, "small_map": False})
        if "big_map" in value:
            entry["big_map"] = bool(value["big_map"])
        if "small_map" in value:
            entry["small_map"] = bool(value["small_map"])
        ch_data["scoreboard"] = normalize_scoreboard_data(sb)
        return

    if op_type == "lottery_input":
        if not isinstance(value, dict):
            return
        t_key = str(value.get("tier") or "")
        if t_key not in LOTTERY_TIERS:
            return
        raw_text = str(value.get("text") or "")
        tl["inputs"][t_key] = raw_text
        valid_names = {
            part.strip()
            for chunk in raw_text.replace(",", "\n").splitlines()
            for part in [chunk.strip()]
            if part
        }
        tl["drawn"][t_key] = [n for n in (tl["drawn"].get(t_key) or []) if n in valid_names]
        ch_data["team_lottery"] = normalize_team_lottery_data(tl)
        return

    if op_type == "lottery_tier_state":
        if not isinstance(value, dict):
            return
        t_key = str(value.get("tier") or "")
        if t_key not in LOTTERY_TIERS:
            return
        if "drawn" in value and isinstance(value["drawn"], list):
            tl["drawn"][t_key] = value["drawn"]
        if "slots" in value and isinstance(value["slots"], list):
            tl["slots"][t_key] = value["slots"]
        if "next_team_idx" in value:
            tl["next_team_idx"][t_key] = value["next_team_idx"]
        ch_data["team_lottery"] = normalize_team_lottery_data(tl)
        return

    if op_type == "lottery_reset_all":
        fresh_tl = default_team_lottery_data()
        fresh_tl["inputs"] = dict(tl.get("inputs") or {})
        ch_data["team_lottery"] = normalize_team_lottery_data(fresh_tl)
        return

    if op_type == "mode_team_count":
        require_auth()
        if not isinstance(value, dict):
            return
        m_key = str(value.get("mode") or "")
        if m_key not in valid_team_modes:
            return
        modes[m_key]["team_count"] = max(2, min(10, int(value.get("team_count", 2))))
        return

    if op_type == "mode_team_meta":
        require_auth()
        if not isinstance(value, dict):
            return
        m_key = str(value.get("mode") or "")
        if m_key not in valid_team_modes:
            return
        t_idx = max(0, min(9, int(value.get("t_idx", 0))))
        teams = list(modes[m_key].get("teams") or [])
        while len(teams) <= t_idx:
            teams.append({"name": f"TEAM {len(teams) + 1}", "summary": "", "members": []})
        t_obj = dict(teams[t_idx] or {})
        if "name" in value:
            t_obj["name"] = str(value["name"] or "").strip() or f"TEAM {t_idx + 1}"
        if "summary" in value:
            t_obj["summary"] = str(value["summary"] or "")
        teams[t_idx] = t_obj
        modes[m_key]["teams"] = teams
        return

    if op_type == "mode_member":
        require_auth()
        if not isinstance(value, dict):
            return
        m_key = str(value.get("mode") or "")
        if m_key not in valid_team_modes:
            return
        t_idx = max(0, min(9, int(value.get("t_idx", 0))))
        s_idx = max(0, min(7, int(value.get("s_idx", 0))))
        teams = list(modes[m_key].get("teams") or [])
        while len(teams) <= t_idx:
            teams.append({"name": f"TEAM {len(teams) + 1}", "summary": "", "members": []})
        t_obj = dict(teams[t_idx] or {})
        members = list(t_obj.get("members") or [])
        while len(members) <= s_idx:
            idx_now = len(members)
            members.append({
                "slot": idx_now + 1,
                "name": "",
                "tier": "",
                "penalty": 0,
                "handicap": 0,
                "personal_target": 0,
            })
        m_obj = dict(members[s_idx] or {})
        m_obj["slot"] = s_idx + 1
        if "name" in value:
            m_obj["name"] = str(value["name"] or "").strip()
        if "tier" in value:
            m_obj["tier"] = str(value["tier"] or "")
        if "penalty" in value:
            m_obj["penalty"] = value["penalty"]
        if "handicap" in value:
            m_obj["handicap"] = value["handicap"]
        if "personal_target" in value:
            m_obj["personal_target"] = value["personal_target"]
        members[s_idx] = m_obj
        t_obj["members"] = members
        teams[t_idx] = t_obj
        modes[m_key]["teams"] = teams
        return

    if op_type == "tier_add":
        require_auth()
        if not isinstance(value, dict):
            return
        tier = str(value.get("tier") or "")
        name = str(value.get("name") or "").strip()
        if tier not in TIERS or not name:
            return
        board = normalize_tier_board(db_obj.get("tier_board"), is_initialized=True)
        for t_item in TIERS:
            board[t_item] = [n for n in board[t_item] if n != name]
        board[tier].append(name)
        db_obj["tier_board_initialized"] = True
        db_obj["tier_board"] = board
        return

    if op_type == "tier_remove":
        require_auth()
        if not isinstance(value, dict):
            return
        tier = str(value.get("tier") or "")
        name = str(value.get("name") or "").strip()
        if tier not in TIERS or not name:
            return
        board = normalize_tier_board(db_obj.get("tier_board"), is_initialized=True)
        board[tier] = [n for n in board[tier] if n != name]
        db_obj["tier_board_initialized"] = True
        db_obj["tier_board"] = board
        return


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


class PatchItem(BaseModel):
    op: str
    value: object = None


class PatchBatchPayload(BaseModel):
    ops: list[PatchItem] = []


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
def patch_state(payload: PatchBatchPayload, request: Request, channel: str = "kill1"):
    ch_id = channel if channel in VALID_CHANNELS else "kill1"
    logged_in = is_logged_in(request)
    if not payload.ops:
        with FILE_LOCK:
            db_obj = load_db()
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

    with FILE_LOCK:
        db_obj = load_db()
        for item in payload.ops:
            apply_single_patch(db_obj, ch_id, item.op, item.value, logged_in)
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
      width: 66px !important;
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
      display: flex;
      flex-direction: column;
      align-items: flex-start;
      width: 100%;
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
    .sb-team-row {
      display: flex;
      flex-direction: row;
      align-items: flex-start;
      justify-content: flex-start;
      gap: 8px;
      margin-bottom: 9px;
      width: 100%;
    }
    .sb-team-card {
      background: var(--bg-card);
      border: 1px solid var(--border-main);
      border-radius: 9px;
      margin-bottom: 0;
      overflow: hidden;
      box-shadow: var(--shadow-card);
      flex: 0 1 auto;
      max-width: 100%;
    }
    .sb-team-board-side {
      flex: 0 0 auto;
      min-width: 245px;
      max-width: 310px;
      position: sticky;
      top: 6px;
    }
    .sb-team-board-side .mefun-ck-shell {
      max-width: 100%;
      margin: 0;
    }
    @media (max-width: 960px) {
      .sb-team-row {
        flex-wrap: wrap;
      }
      .sb-team-board-side {
        position: static;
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
      max-height: 390px;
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
      font-size: 10.5px;
      line-height: 1.25;
      padding: 3px 4px;
    }
    table.sb-table th.round-col, table.sb-table td.round-col {
      position: sticky;
      left: 0;
      background: var(--bg-subtle);
      font-weight: 800;
      color: var(--text-soft);
      z-index: 1;
      width: 34px;
      min-width: 34px;
    }
    table.sb-table thead th.round-col {
      background: var(--bg-thead-sticky);
      color: #fff;
      z-index: 3;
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

    /* 뽑기 */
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

    /* 핀볼 */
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
    const TOKEN_KEY = "pubg_kill_match_edit_token";
    const CHANNEL_KEY = "pubg_kill_match_active_channel";
    const DARK_MODE_KEY = "pubg_kill_match_dark_mode";
    const CLIENT_ID_KEY = "pubg_kill_match_client_id";
    const PB_HISTORY_KEY = "pubg_skl_pinball_history_v1";

    const LOTTERY_TIERS = ["1티어", "2티어", "3티어", "4티어"];
    const LOTTERY_TEAM_COUNT = 10;

    function getClientId() {
      let id = localStorage.getItem(CLIENT_ID_KEY) || "";
      if (!id) {
        if (window.crypto && typeof window.crypto.randomUUID === "function") {
          id = window.crypto.randomUUID();
        } else {
          id = "cid-" + Date.now() + "-" + Math.random().toString(36).slice(2, 10);
        }
        localStorage.setItem(CLIENT_ID_KEY, id);
      }
      return id;
    }

    const CLIENT_ID = getClientId();
    const savedChannel = localStorage.getItem(CHANNEL_KEY) || "";

    let state = {
      view: savedChannel ? "channel" : "lobby",
      channel: savedChannel || "kill1",
      channels_meta: [],
      logged_in: false,
      full_edit: false,
      scoreboard_edit: true,
      active_tab: "solo",
      draw_subtab: "pinball",
      modes_meta: [],
      team_modes_meta: [],
      max_rounds: 50,
      tier_groups: [],
      tiers: [],
      tier_board: {},
      data: {
        modes: {},
        tier_board: {},
        scoreboard: {
          active_team_mode: "solo",
          view_style: "table",
          show_team_pct: true,
          show_personal_pct: false,
          target_score: 300,
          big_map_points: 8,
          small_map_points: 5,
          team_targets_by_mode: {},
          rounds_by_mode: {},
        },
        team_lottery: {
          inputs: { "1티어": "", "2티어": "", "3티어": "", "4티어": "" },
          drawn: { "1티어": [], "2티어": [], "3티어": [], "4티어": [] },
          slots: {
            "1티어": Array.from({ length: 10 }, () => ({ name: "", tier: "" })),
            "2티어": Array.from({ length: 10 }, () => ({ name: "", tier: "" })),
            "3티어": Array.from({ length: 10 }, () => ({ name: "", tier: "" })),
            "4티어": Array.from({ length: 10 }, () => ({ name: "", tier: "" })),
          },
          next_team_idx: { "1티어": 0, "2티어": 0, "3티어": 0, "4티어": 0 },
        },
      },
      version: 0,
    };

    let patchQueue = [];
    let patchFlushTimer = null;
    let isPatchSending = false;
    let lastMutationTime = 0;
    let eventSource = null;
    let lastDrawnBanner = { "1티어": "", "2티어": "", "3티어": "", "4티어": "" };

    function isUserEditingLocally() {
      if (isPatchSending || patchQueue.length > 0) return true;
      return Date.now() - lastMutationTime < 2200;
    }

    function initDarkMode() {
      const savedDark = localStorage.getItem(DARK_MODE_KEY) === "1";
      document.body.classList.toggle("dark-mode", savedDark);
      const chk = document.getElementById("darkModeCheckbox");
      if (chk) {
        chk.checked = savedDark;
        chk.onchange = () => {
          const enabled = chk.checked;
          document.body.classList.toggle("dark-mode", enabled);
          localStorage.setItem(DARK_MODE_KEY, enabled ? "1" : "0");
        };
      }
    }

    function getEditToken() {
      return localStorage.getItem(TOKEN_KEY) || "";
    }

    function setEditToken(token) {
      if (token) localStorage.setItem(TOKEN_KEY, token);
      else localStorage.removeItem(TOKEN_KEY);
    }

    function authHeaders(extra = {}) {
      const headers = { ...extra, "X-Client-Id": CLIENT_ID };
      const token = getEditToken();
      if (token) headers["X-Edit-Token"] = token;
      return headers;
    }

    function setSaveStatus(text, isError = false) {
      const el = document.getElementById("saveStatus");
      if (!el) return;
      el.textContent = text;
      el.style.color = isError ? "#dc2626" : "";
    }

    function canFullEdit() {
      return Boolean(state.logged_in);
    }

    function canScoreboardEdit() {
      return true;
    }

    function canTeamLotteryEdit() {
      return true;
    }

    function getActiveChannelMeta() {
      return (state.channels_meta || []).find(c => c.id === state.channel) || {
        id: state.channel,
        label: state.channel,
        desc: "",
        viewer_count: 0,
      };
    }

    function updateHeaderMeta() {
      const badge = document.getElementById("activeChannelBadge");
      const backBtn = document.getElementById("backLobbyBtn");
      const tabsEl = document.getElementById("modeTabs");
      const settingsCard = document.getElementById("settingsCard");
      const infoEl = document.getElementById("modeInfo");

      if (state.view === "lobby") {
        document.body.classList.remove("mode-scoreboard");
        badge.textContent = "채널 선택";
        backBtn.style.display = "none";
        tabsEl.style.display = "none";
        settingsCard.style.display = "none";
        infoEl.textContent = "접속할 채널을 선택하세요";
        return;
      }

      document.body.classList.toggle("mode-scoreboard", state.active_tab === "scoreboard");

      const ch = getActiveChannelMeta();
      const cnt = Number(ch.viewer_count || 0);
      badge.textContent = `${ch.label} (${cnt}명 접속)`;
      backBtn.style.display = "inline-block";
      tabsEl.style.display = "flex";
      settingsCard.style.display = "block";
    }

    function renderAuthControls() {
      const box = document.getElementById("authControls");
      if (!box) return;

      if (state.logged_in) {
        box.innerHTML = `
          <span class="lock-badge unlocked">로그인됨 (전체 편집 가능)</span>
          <button type="button" onclick="logoutEditor()">로그아웃</button>
        `;
      } else {
        box.innerHTML = `
          <span class="lock-badge locked">비로그인 (점수판 수정 가능)</span>
          <input type="password" id="pinInput" placeholder="비밀번호 입력" onkeydown="if(event.key==='Enter') unlockEditor()" />
          <button type="button" class="primary" onclick="unlockEditor()">로그인</button>
        `;
      }
    }

    async function unlockEditor() {
      const input = document.getElementById("pinInput");
      const pin = input ? input.value.trim() : "";
      if (!pin) {
        alert("비밀번호를 입력해주세요.");
        return;
      }
      try {
        const res = await fetch("/api/auth/unlock", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ pin }),
        });
        const data = await res.json();
        if (!res.ok) {
          alert(data.detail || "로그인에 실패했습니다.");
          return;
        }
        setEditToken(data.edit_token);
        await fetchState(true);
        reconnectStream();
      } catch (e) {
        alert("로그인 처리 중 오류가 발생했습니다.");
      }
    }

    async function logoutEditor() {
      setEditToken("");
      await fetchState(true);
      reconnectStream();
    }

    function getSharedTierBoard() {
      if (state.tier_board && typeof state.tier_board === "object" && Object.keys(state.tier_board).length > 0) {
        return state.tier_board;
      }
      if (state.data && state.data.tier_board && typeof state.data.tier_board === "object") {
        return state.data.tier_board;
      }
      return {};
    }

    function getAllBoardMembers() {
      const board = getSharedTierBoard();
      const tierList = state.tiers || [];
      const result = [];
      const seen = new Set();

      tierList.forEach(tier => {
        const names = Array.isArray(board[tier]) ? board[tier] : [];
        names.forEach(raw => {
          const name = String(raw || "").trim();
          if (name && !seen.has(name)) {
            seen.add(name);
            result.push({ name, tier });
          }
        });
      });

      return result;
    }

    function findTierByMemberName(name) {
      const target = String(name || "").trim();
      if (!target) return "";
      const found = getAllBoardMembers().find(item => item.name === target);
      return found ? found.tier : "";
    }

    function normalizeModeState(modeKey) {
      const meta = (state.team_modes_meta || []).find(m => m.key === modeKey) || { max_members: 1 };
      const raw = (state.data.modes && state.data.modes[modeKey]) || { team_count: 2, teams: [] };
      const teamCount = Math.max(2, Math.min(10, Number(raw.team_count || 2)));
      const maxMembers = meta.max_members || 1;
      const tierList = state.tiers || [];
      const boardMembers = getAllBoardMembers();
      const firstMember = boardMembers[0] || { name: "", tier: tierList[0] || "" };

      const teams = [];
      for (let t = 0; t < teamCount; t++) {
        const existingTeam = (raw.teams && raw.teams[t]) || {};
        const members = [];
        for (let s = 0; s < maxMembers; s++) {
          const existingM = (existingTeam.members && existingTeam.members[s]) || {};
          const rawName = (existingM.name || "").trim();
          const matchedTier = findTierByMemberName(rawName);
          const resolvedName = rawName || firstMember.name;
          const resolvedTier = matchedTier || existingM.tier || findTierByMemberName(resolvedName) || tierList[0] || "";
          members.push({
            slot: s + 1,
            name: resolvedName,
            tier: resolvedTier,
            penalty: Number(existingM.penalty || 0),
            handicap: Number(existingM.handicap || 0),
            personal_target: Number(existingM.personal_target || 0),
          });
        }
        teams.push({
          name: (existingTeam.name || "").trim() || `TEAM ${t + 1}`,
          summary: existingTeam.summary || "",
          members,
        });
      }
      return { team_count: teamCount, teams };
    }

    function getScoreboardState() {
      const sb = (state.data && state.data.scoreboard) || {};
      const validTeamKeys = new Set((state.team_modes_meta || []).map(m => m.key));
      const activeTeamMode = validTeamKeys.has(sb.active_team_mode) ? sb.active_team_mode : "solo";
      const viewStyle = sb.view_style === "board" ? "board" : "table";
      const showTeamPct = sb.show_team_pct !== undefined ? Boolean(sb.show_team_pct) : true;
      const showPersonalPct = sb.show_personal_pct !== undefined ? Boolean(sb.show_personal_pct) : false;
      const targetScore = Math.max(1, Number(sb.target_score || 300));
      const bigMapPoints = sb.big_map_points !== undefined ? Math.max(0, Number(sb.big_map_points)) : 8;
      const smallMapPoints = sb.small_map_points !== undefined ? Math.max(0, Number(sb.small_map_points)) : 5;
      const teamTargetsByMode = (sb.team_targets_by_mode && typeof sb.team_targets_by_mode === "object")
        ? sb.team_targets_by_mode
        : {};
      const roundsByMode = (sb.rounds_by_mode && typeof sb.rounds_by_mode === "object")
        ? sb.rounds_by_mode
        : {};
      return {
        active_team_mode: activeTeamMode,
        view_style: viewStyle,
        show_team_pct: showTeamPct,
        show_personal_pct: showPersonalPct,
        target_score: targetScore,
        big_map_points: bigMapPoints,
        small_map_points: smallMapPoints,
        team_targets_by_mode: teamTargetsByMode,
        rounds_by_mode: roundsByMode,
      };
    }

    function getTeamTargetScore(sb, modeKey, teamIdx) {
      const modeMap = (sb.team_targets_by_mode && sb.team_targets_by_mode[modeKey]) || {};
      const raw = Number(modeMap[`t${teamIdx}`]);
      if (Number.isFinite(raw) && raw >= 1) return Math.floor(raw);
      return Math.max(1, Number(sb.target_score || 300));
    }

    function getTeamLotteryState() {
      const raw = (state.data && state.data.team_lottery) || {};
      const inputs = {};
      const drawn = {};
      const slots = {};
      const nextTeamIdx = {};

      LOTTERY_TIERS.forEach(t => {
        inputs[t] = (raw.inputs && typeof raw.inputs[t] === "string") ? raw.inputs[t] : "";
        drawn[t] = Array.isArray(raw.drawn && raw.drawn[t]) ? [...raw.drawn[t]] : [];
        const rawSlots = Array.isArray(raw.slots && raw.slots[t]) ? raw.slots[t] : [];
        slots[t] = Array.from({ length: LOTTERY_TEAM_COUNT }, (_, idx) => {
          const item = rawSlots[idx] || {};
          return {
            name: String(item.name || "").trim(),
            tier: String(item.tier || (item.name ? t : "")).trim(),
          };
        });
        const idxVal = Number(raw.next_team_idx && raw.next_team_idx[t]);
        nextTeamIdx[t] = Number.isFinite(idxVal) ? Math.max(0, Math.min(LOTTERY_TEAM_COUNT, Math.floor(idxVal))) : 0;
      });

      return { inputs, drawn, slots, next_team_idx: nextTeamIdx };
    }

    function queuePatch(op, value, delayMs = 220) {
      lastMutationTime = Date.now();
      const key = getPatchMergeKey(op, value);
      if (key) {
        const existingIdx = patchQueue.findIndex(item => item.key === key);
        if (existingIdx >= 0) {
          patchQueue[existingIdx] = { key, op, value };
        } else {
          patchQueue.push({ key, op, value });
        }
      } else {
        patchQueue.push({ key: null, op, value });
      }

      setSaveStatus("저장 대기...");
      if (patchFlushTimer) clearTimeout(patchFlushTimer);
      patchFlushTimer = setTimeout(flushPatchQueue, delayMs);
    }

    function getPatchMergeKey(op, value) {
      if (!value || typeof value !== "object") return op;
      if (op === "sb_kill" || op === "sb_death") {
        return `${op}:${value.mode}:${value.t_idx}:${value.r_num}:${value.s_idx}`;
      }
      if (op === "sb_map") {
        return `${op}:${value.mode}:${value.t_idx}:${value.r_num}`;
      }
      if (op === "sb_team_target") {
        return `${op}:${value.mode}:${value.t_idx}`;
      }
      if (op === "lottery_input") {
        return `${op}:${value.tier}`;
      }
      if (op === "mode_team_meta") {
        return `${op}:${value.mode}:${value.t_idx}`;
      }
      if (op === "mode_member") {
        return `${op}:${value.mode}:${value.t_idx}:${value.s_idx}`;
      }
      return null;
    }

    async function flushPatchQueue() {
      if (patchFlushTimer) {
        clearTimeout(patchFlushTimer);
        patchFlushTimer = null;
      }
      if (isPatchSending || patchQueue.length === 0) return;

      const batch = patchQueue.splice(0, patchQueue.length);
      isPatchSending = true;
      setSaveStatus("저장 중...");

      try {
        const res = await fetch(`/api/patch?channel=${encodeURIComponent(state.channel)}`, {
          method: "POST",
          headers: authHeaders({ "Content-Type": "application/json" }),
          body: JSON.stringify({
            ops: batch.map(item => ({ op: item.op, value: item.value })),
          }),
        });
        const data = await res.json();
        if (!res.ok) {
          if (res.status === 403) {
            setEditToken("");
            await fetchState(true);
            alert(data.detail || "권한이 없습니다.");
          }
          setSaveStatus("저장 실패", true);
          return;
        }
        state.version = data.version;
        if (data.tier_board) state.tier_board = data.tier_board;
        if (!isUserEditingLocally() && patchQueue.length === 0) {
          state.data = data.data;
        }
        setSaveStatus("저장 완료");
      } catch (e) {
        setSaveStatus("저장 오류", true);
      } finally {
        isPatchSending = false;
        if (patchQueue.length > 0) {
          patchFlushTimer = setTimeout(flushPatchQueue, 120);
        }
      }
    }

    function renderTabs() {
      const tabsEl = document.getElementById("modeTabs");
      tabsEl.innerHTML = "";
      (state.modes_meta || []).forEach(m => {
        const btn = document.createElement("button");
        btn.className = "tab-btn" + (m.key === state.active_tab ? " active" : "");
        btn.textContent = m.label;
        btn.onclick = () => {
          flushPatchQueue();
          state.active_tab = m.key;
          renderAll();
        };
        tabsEl.appendChild(btn);
      });
    }

    function renderSettingsBar() {
      const leftEl = document.getElementById("modeSettingsLeft");
      const infoEl = document.getElementById("modeInfo");
      const resetBtn = document.getElementById("resetBtn");

      if (state.active_tab === "tiers") {
        const board = getSharedTierBoard();
        const total = (state.tiers || []).reduce((acc, t) => acc + ((board[t] || []).length), 0);
        infoEl.textContent = `티어표 · 전체 인원 ${total}명`;
        leftEl.innerHTML = `<span class="info-text">티어표는 모든 방에 공통으로 공유됩니다.</span>`;
        resetBtn.textContent = "티어표 기본값 복원";
        resetBtn.disabled = !canFullEdit();
        return;
      }

      if (state.active_tab === "pinball") {
        const isLottery = state.draw_subtab === "lottery";
        infoEl.textContent = isLottery ? "팀추첨 · 1~4티어 순차 뽑기 (1팀~10팀)" : "팀추첨 · 핀볼";
        leftEl.innerHTML = `
          <div class="submode-pills">
            <button type="button" class="pill-btn ${state.draw_subtab === "pinball" ? "active" : ""}" onclick="switchDrawSubtab('pinball')">핀볼</button>
            <button type="button" class="pill-btn ${state.draw_subtab === "lottery" ? "active" : ""}" onclick="switchDrawSubtab('lottery')">뽑기</button>
          </div>
        `;
        if (isLottery) {
          resetBtn.style.display = "inline-block";
          resetBtn.textContent = "뽑기 초기화";
          resetBtn.disabled = !canTeamLotteryEdit();
        } else {
          resetBtn.style.display = "none";
        }
        return;
      }

      resetBtn.style.display = "inline-block";

      if (state.active_tab === "scoreboard") {
        const sb = getScoreboardState();
        const activeTeamMeta = (state.team_modes_meta || []).find(m => m.key === sb.active_team_mode) || { label: "솔로" };
        const viewLabel = sb.view_style === "board" ? "상황판" : "점수판";
        infoEl.textContent = `${viewLabel} · ${activeTeamMeta.label} 기준 · 1~${state.max_rounds}라운드`;

        const modePills = (state.team_modes_meta || []).map(m => {
          const activeCls = m.key === sb.active_team_mode ? " active" : "";
          return `<button type="button" class="pill-btn${activeCls}" onclick="switchScoreboardTeamMode('${m.key}')">${escapeHtml(m.label)}</button>`;
        }).join("");

        leftEl.innerHTML = `
          <div class="submode-pills">${modePills}</div>
          <div class="submode-pills">
            <button type="button" class="pill-btn ${sb.view_style === "table" ? "active" : ""}" onclick="switchScoreboardViewStyle('table')">점수판</button>
            <button type="button" class="pill-btn ${sb.view_style === "board" ? "active" : ""}" onclick="switchScoreboardViewStyle('board')">상황판</button>
          </div>
          <div class="pct-opt-group">
            <label class="pct-chk-label" title="팀 전체 달성률 표시 여부">
              <input type="checkbox" ${sb.show_team_pct ? "checked" : ""} onchange="updateScoreboardPercentOptions('team', this.checked)" />
              <span>팀 달성률</span>
            </label>
            <label class="pct-chk-label" title="개인별 목표킬/현재킬/달성률 표시 여부">
              <input type="checkbox" ${sb.show_personal_pct ? "checked" : ""} onchange="updateScoreboardPercentOptions('personal', this.checked)" />
              <span>개인 달성률</span>
            </label>
          </div>
          <div class="target-inline">
            <label for="bigMapPtsInput">큰맵:</label>
            <input type="number" id="bigMapPtsInput" class="pts-input" min="0" max="999" value="${sb.big_map_points}"
              onchange="updateMapBonusPoints('big', this.value)" />
            <label for="smallMapPtsInput">작은맵:</label>
            <input type="number" id="smallMapPtsInput" class="pts-input" min="0" max="999" value="${sb.small_map_points}"
              onchange="updateMapBonusPoints('small', this.value)" />
          </div>
        `;
        resetBtn.textContent = "점수판 초기화";
        resetBtn.disabled = !canFullEdit();
        return;
      }

      const meta = (state.team_modes_meta || []).find(m => m.key === state.active_tab) || { label: "", max_members: 1 };
      const modeState = normalizeModeState(state.active_tab);
      const editable = canFullEdit();

      infoEl.textContent = `${meta.label} 모드 · 팀당 최대 ${meta.max_members}명 · ${modeState.team_count}팀`;
      let optionsHtml = "";
      for (let i = 2; i <= 10; i++) {
        const selected = i === modeState.team_count ? "selected" : "";
        optionsHtml += `<option value="${i}" ${selected}>${i}팀</option>`;
      }

      leftEl.innerHTML = `
        <label for="teamCountSelect"><strong>팀 수:</strong></label>
        <select id="teamCountSelect" ${editable ? "" : "disabled"} onchange="changeTeamCount(this.value)">${optionsHtml}</select>
      `;
      resetBtn.textContent = "초기화";
      resetBtn.disabled = !editable;
    }

    function escapeHtml(str) {
      return String(str ?? "")
        .replaceAll("&", "&amp;")
        .replaceAll("<", "&lt;")
        .replaceAll(">", "&gt;")
        .replaceAll('"', "&quot;");
    }

    function openChannel(channelId) {
      flushPatchQueue();
      state.channel = channelId;
      state.view = "channel";
      localStorage.setItem(CHANNEL_KEY, channelId);
      fetchState(true);
      reconnectStream();
    }

    function openLobbyView() {
      flushPatchQueue();
      state.view = "lobby";
      localStorage.removeItem(CHANNEL_KEY);
      renderAll();
      reconnectStream();
      fetchState(true);
    }

    function switchDrawSubtab(subtab) {
      if (subtab !== "pinball" && subtab !== "lottery") return;
      state.draw_subtab = subtab;
      renderAll();
    }

    function renderLobbyView() {
      const container = document.getElementById("mainContent");
      const cardsHtml = (state.channels_meta || []).map(ch => {
        const cnt = Number(ch.viewer_count || 0);
        return `
          <div class="lobby-card" onclick="openChannel('${escapeHtml(ch.id)}')">
            <div class="lobby-card-top">
              <div class="lobby-card-title">${escapeHtml(ch.label)}</div>
              <span class="channel-pill">현재 ${cnt}명</span>
            </div>
            <div class="lobby-card-desc">${escapeHtml(ch.desc)}</div>
            <button type="button" class="primary">입장하기</button>
          </div>
        `;
      }).join("");

      container.innerHTML = `
        <div class="card">
          <strong>방 선택</strong>
          <div class="info-text" style="margin-top:4px;">티어표는 모든 방에 공통으로 공유됩니다.</div>
          <div class="lobby-grid">${cardsHtml}</div>
        </div>
      `;
    }

    function renderMemberNameOptions(selectedName) {
      const members = getAllBoardMembers();
      if (members.length === 0) {
        return `<option value="">티어표 인원 없음</option>`;
      }
      let matched = false;
      const options = members.map(item => {
        const isSel = item.name === selectedName;
        if (isSel) matched = true;
        return `<option value="${escapeHtml(item.name)}" ${isSel ? "selected" : ""}>${escapeHtml(item.name)} (${escapeHtml(item.tier)})</option>`;
      });
      if (!matched && selectedName) {
        options.unshift(`<option value="${escapeHtml(selectedName)}" selected>${escapeHtml(selectedName)}</option>`);
      }
      return options.join("");
    }

    function renderTierOptions(selectedTier) {
      return (state.tiers || []).map(tier => {
        const sel = tier === selectedTier ? "selected" : "";
        return `<option value="${escapeHtml(tier)}" ${sel}>${escapeHtml(tier)}</option>`;
      }).join("");
    }

    function renderTeams() {
      const container = document.getElementById("mainContent");
      const modeState = normalizeModeState(state.active_tab);
      const editable = canFullEdit();
      container.innerHTML = "";

      modeState.teams.forEach((team, tIdx) => {
        const card = document.createElement("div");
        card.className = "card";

        let membersHtml = "";
        team.members.forEach((m, sIdx) => {
          membersHtml += `
            <div class="member-row">
              <span class="slot-label">${m.slot}번</span>
              <select class="member-name" ${editable ? "" : "disabled"} onchange="updateMemberField(${tIdx}, ${sIdx}, 'name', this.value)">
                ${renderMemberNameOptions(m.name)}
              </select>
              <span class="field-label">티어</span>
              <select ${editable ? "" : "disabled"} onchange="updateMemberField(${tIdx}, ${sIdx}, 'tier', this.value)">
                ${renderTierOptions(m.tier)}
              </select>
              <span class="field-label">목표킬</span>
              <input type="number" class="stat-num-input" min="0" max="999999" value="${m.personal_target}" ${editable ? "" : "disabled"}
                oninput="updateMemberField(${tIdx}, ${sIdx}, 'personal_target', this.value)" />
              <span class="field-label">감점</span>
              <input type="number" class="stat-num-input" value="${m.penalty}" ${editable ? "" : "disabled"}
                oninput="updateMemberField(${tIdx}, ${sIdx}, 'penalty', this.value)" />
              <span class="field-label">킬핸디</span>
              <input type="number" class="stat-num-input" value="${m.handicap}" ${editable ? "" : "disabled"}
                oninput="updateMemberField(${tIdx}, ${sIdx}, 'handicap', this.value)" />
            </div>
          `;
        });

        card.innerHTML = `
          <div class="team-header">
            <div class="team-title-group">
              <span class="team-badge">${tIdx + 1}팀</span>
              <input type="text" value="${escapeHtml(team.name)}" placeholder="팀 이름" ${editable ? "" : "disabled"}
                oninput="updateTeamMeta(${tIdx}, 'name', this.value)" />
            </div>
            <div class="team-right">
              <span class="summary-text" id="team-summary-${tIdx}">${escapeHtml(team.summary)}</span>
              <button type="button" ${editable ? "" : "disabled"} onclick="copyTeamSummary(${tIdx})">요약 복사</button>
            </div>
          </div>
          <div>${membersHtml}</div>
        `;
        container.appendChild(card);
      });
    }

    function renderTierBoard() {
      const container = document.getElementById("mainContent");
      const board = getSharedTierBoard();
      const editable = canFullEdit();
      const groups = state.tier_groups || [];

      let groupsHtml = "";
      groups.forEach(g => {
        const subTiers = g.tiers || [];
        const groupTotal = subTiers.reduce((acc, t) => acc + ((board[t] || []).length), 0);
        const colClass = subTiers.length === 1 ? "cols-1" : "cols-4";

        let colsHtml = "";
        subTiers.forEach(tier => {
          const members = board[tier] || [];
          const colHeader = tier === g.group ? tier : tier.replace(g.group + " ", "");
          const safeTierId = "tier-input-" + encodeURIComponent(tier).replaceAll("%", "_");

          const itemsHtml = members.map((name, idx) => `
            <div class="vertical-member-item">
              <span class="vertical-member-name" title="${escapeHtml(name)}">${escapeHtml(name)}</span>
              ${editable ? `<button type="button" class="chip-del" title="삭제" onclick="removeTierMember('${escapeHtml(tier)}', ${idx})">×</button>` : ""}
            </div>
          `).join("");

          colsHtml += `
            <div class="subtier-col">
              <div>
                <div class="subtier-col-header">${escapeHtml(colHeader)} (${members.length})</div>
                <div class="subtier-vertical-list">${itemsHtml}</div>
              </div>
              <div class="subtier-add-box">
                <input type="text" class="subtier-add-input" id="${safeTierId}" placeholder="이름" ${editable ? "" : "disabled"}
                  onkeydown="if(event.key==='Enter') addTierMember('${escapeHtml(tier)}', '${safeTierId}')" />
                <button type="button" class="subtier-add-btn" ${editable ? "" : "disabled"}
                  onclick="addTierMember('${escapeHtml(tier)}', '${safeTierId}')">+</button>
              </div>
            </div>
          `;
        });

        groupsHtml += `
          <div class="tier-group-card">
            <div class="tier-group-banner">
              <span>${escapeHtml(g.group)}</span>
              <span class="tier-group-count">${groupTotal}명</span>
            </div>
            <div class="subtier-cols ${colClass}">${colsHtml}</div>
          </div>
        `;
      });

      container.innerHTML = `<div class="tier-groups-wrap">${groupsHtml}</div>`;
    }

    function computeTeamScoreStats(modeKey, teamIdx, teamObj, sb) {
      const maxRounds = state.max_rounds || 50;
      const modeRounds = (sb.rounds_by_mode && sb.rounds_by_mode[modeKey]) || {};
      const teamRounds = modeRounds[`t${teamIdx}`] || {};
      const bigPts = Math.max(0, Number(sb.big_map_points ?? 8));
      const smallPts = Math.max(0, Number(sb.small_map_points ?? 5));

      const memberKills = teamObj.members.map(() => 0);
      const memberDeductions = teamObj.members.map(() => 0);
      let chickenBonusTotal = 0;

      for (let r = 1; r <= maxRounds; r++) {
        const entry = teamRounds[`r${r}`] || {};
        const killsArr = Array.isArray(entry.kills) ? entry.kills : [];
        const deathsArr = Array.isArray(entry.deaths) ? entry.deaths : [];
        const isBigMap = Boolean(entry.big_map);
        const isSmallMap = Boolean(entry.small_map);

        if (isBigMap) chickenBonusTotal += bigPts;
        if (isSmallMap) chickenBonusTotal += smallPts;

        teamObj.members.forEach((m, sIdx) => {
          const rawKill = killsArr[sIdx];
          const kVal = rawKill === "" || rawKill === null || rawKill === undefined ? 0 : Number(rawKill || 0);
          const isDead = Boolean(deathsArr[sIdx]);
          const pen = Number(m.penalty || 0);

          memberKills[sIdx] += kVal;
          if (isDead) {
            memberDeductions[sIdx] += pen;
          }
        });
      }

      const memberHandicaps = teamObj.members.map(m => Number(m.handicap || 0));
      const memberNets = teamObj.members.map((_, sIdx) => memberKills[sIdx] - memberDeductions[sIdx] + memberHandicaps[sIdx]);
      const totalKills = memberKills.reduce((a, b) => a + b, 0);
      const totalDeductions = memberDeductions.reduce((a, b) => a + b, 0);
      const totalHandicaps = memberHandicaps.reduce((a, b) => a + b, 0);
      const totalScore = totalKills - totalDeductions + totalHandicaps + chickenBonusTotal;

      return {
        memberKills,
        memberDeductions,
        memberHandicaps,
        memberNets,
        chickenBonusTotal,
        totalKills,
        totalDeductions,
        totalHandicaps,
        totalScore,
      };
    }

    function getTeamPercentDisplayInfo(stats, sb, modeKey, teamIdx, teamObj) {
      const teamTarget = getTeamTargetScore(sb, modeKey, teamIdx);
      const teamPct = teamTarget > 0 ? Math.round((stats.totalScore / teamTarget) * 100) : 0;

      const personalItems = teamObj.members.map((m, sIdx) => {
        const pTarget = Math.max(0, Number(m.personal_target || 0));
        const pCurrent = stats.memberNets[sIdx];
        const pPct = pTarget > 0 ? Math.round((pCurrent / pTarget) * 100) : 0;
        return {
          name: (m.name || "").trim() || `${m.slot}번`,
          target: pTarget,
          current: pCurrent,
          pct: pPct,
        };
      });

      return {
        showTeamPct: Boolean(sb.show_team_pct),
        showPersonalPct: Boolean(sb.show_personal_pct),
        teamTarget,
        teamPct,
        personalItems,
      };
    }

    function buildSingleTeamStatusBoardHtml(myItem, teamStatsList, sb, modeKey) {
      const { tIdx, team, stats } = myItem;
      const pctInfo = getTeamPercentDisplayInfo(stats, sb, modeKey, tIdx, team);

      const memberLines = team.members.map((m, sIdx) => {
        const mName = (m.name || "").trim() || `${m.slot}번`;
        const pInfo = pctInfo.personalItems[sIdx];
        let rightText = `${stats.memberNets[sIdx]}킬`;
        if (pctInfo.showPersonalPct) {
          rightText = `${pInfo.current}/${pInfo.target} (${pInfo.pct}%)`;
        }
        return `
          <div class="mefun-ck-member-row">
            <span class="mefun-ck-member-name" title="${escapeHtml(mName)}">${escapeHtml(mName)}</span>
            <span class="mefun-ck-member-score">${escapeHtml(rightText)}</span>
          </div>
        `;
      }).join("");

      const rankedTeams = [...teamStatsList]
        .map(item => {
          const itemPctInfo = getTeamPercentDisplayInfo(item.stats, sb, modeKey, item.tIdx, item.team);
          return {
            ...item,
            pctInfo: itemPctInfo,
          };
        })
        .sort((a, b) => {
          if (b.pctInfo.teamPct !== a.pctInfo.teamPct) return b.pctInfo.teamPct - a.pctInfo.teamPct;
          if (b.stats.totalScore !== a.stats.totalScore) return b.stats.totalScore - a.stats.totalScore;
          return a.tIdx - b.tIdx;
        });

      const rivalRowsHtml = rankedTeams.map((item, rankIdx) => {
        const isSelf = item.tIdx === tIdx;
        const pctTag = pctInfo.showTeamPct
          ? `<span class="mefun-ck-rival-pct">${item.pctInfo.teamPct}%</span>`
          : "";
        return `
          <div class="mefun-ck-rival-row ${isSelf ? "is-my-team" : ""}">
            <div class="mefun-ck-rival-left">
              <span class="mefun-ck-rank">${rankIdx + 1}위</span>
              <span class="mefun-ck-rival-name" title="${escapeHtml(item.team.name)}">${escapeHtml(item.team.name)}</span>
            </div>
            <div class="mefun-ck-rival-left">
              <span class="mefun-ck-rival-score">${item.stats.totalScore}/${item.pctInfo.teamTarget}</span>
              ${pctTag}
            </div>
          </div>
        `;
      }).join("");

      const remain = pctInfo.teamTarget - stats.totalScore;
      const remainLabel = remain > 0 ? `${remain}점` : (remain === 0 ? "달성" : `+${Math.abs(remain)}점`);
      const currentCellVal = pctInfo.showTeamPct
        ? `${stats.totalScore}점 (${pctInfo.teamPct}%)`
        : `${stats.totalScore}점`;

      return `
        <div class="mefun-ck-shell">
          <div class="mefun-ck-grid">
            <div class="mefun-ck-left">
              <div class="mefun-ck-goal-top">
                <div class="mefun-ck-small-lbl">${escapeHtml(team.name)} 목표</div>
                <div class="mefun-ck-big-val">${pctInfo.teamTarget}점</div>
              </div>
              <div class="mefun-ck-left-body">
                <div class="mefun-ck-members">${memberLines}</div>
                <div class="mefun-ck-bonus-foot">
                  <span>치킨보너스</span>
                  <span>+${stats.chickenBonusTotal}점</span>
                </div>
              </div>
            </div>
            <div class="mefun-ck-right">
              <div class="mefun-ck-right-top">
                <div class="mefun-ck-stat-cell">
                  <div class="mefun-ck-small-lbl">현재킬</div>
                  <div class="mefun-ck-big-val">${currentCellVal}</div>
                </div>
                <div class="mefun-ck-stat-cell">
                  <div class="mefun-ck-small-lbl">남은킬</div>
                  <div class="mefun-ck-big-val">${remainLabel}</div>
                </div>
              </div>
              <div class="mefun-ck-rivals">${rivalRowsHtml}</div>
            </div>
          </div>
        </div>
      `;
    }

    function renderScoreboard() {
      const container = document.getElementById("mainContent");
      const sb = getScoreboardState();
      const modeKey = sb.active_team_mode;
      const modeState = normalizeModeState(modeKey);
      const maxRounds = state.max_rounds || 50;
      const modeRounds = (sb.rounds_by_mode && sb.rounds_by_mode[modeKey]) || {};
      const editable = canScoreboardEdit();
      const bigPts = sb.big_map_points;
      const smallPts = sb.small_map_points;

      const teamStatsList = modeState.teams.map((team, tIdx) => ({
        tIdx,
        team,
        stats: computeTeamScoreStats(modeKey, tIdx, team, sb),
      }));

      if (sb.view_style === "board") {
        let boardsHtml = "";
        teamStatsList.forEach(item => {
          const teamTarget = getTeamTargetScore(sb, modeKey, item.tIdx);
          boardsHtml += `
            <div style="display:flex; flex-direction:column; align-items:center; gap:6px; width:100%; max-width:290px;">
              <div class="team-target-inline" style="background:var(--bg-card); border:1px solid var(--border-main); border-radius:8px; padding:4px 8px;">
                <span>${escapeHtml(item.team.name)} 목표점수:</span>
                <input type="number" class="target-input" min="1" max="999999" value="${teamTarget}"
                  onchange="updateTeamTargetScore('${escapeHtml(modeKey)}', ${item.tIdx}, this.value)" />
              </div>
              ${buildSingleTeamStatusBoardHtml(item, teamStatsList, sb, modeKey)}
            </div>
          `;
        });
        container.innerHTML = `<div style="display:flex; flex-wrap:wrap; justify-content:flex-start; gap:10px; width:100%;">${boardsHtml}</div>`;
        return;
      }

      const miniCardsHtml = teamStatsList.map(item => {
        const pctInfo = getTeamPercentDisplayInfo(item.stats, sb, modeKey, item.tIdx, item.team);
        const pctSuffix = pctInfo.showTeamPct ? ` · ${pctInfo.teamPct}%` : "";
        return `
          <div class="sb-mini-card">
            <span class="sb-mini-name">${escapeHtml(item.team.name)}</span>
            <div class="sb-mini-right">
              <input type="number" class="target-input" min="1" max="999999" title="팀 목표점수" value="${pctInfo.teamTarget}"
                onchange="updateTeamTargetScore('${escapeHtml(modeKey)}', ${item.tIdx}, this.value)" />
              <span class="sb-mini-score" id="sb-mini-score-${item.tIdx}">
                ${item.stats.totalScore}/${pctInfo.teamTarget} (${item.stats.totalKills}킬${pctSuffix})
              </span>
            </div>
          </div>
        `;
      }).join("");

      let teamsHtml = "";
      teamStatsList.forEach(item => {
        const { tIdx, team, stats } = item;
        const teamRounds = modeRounds[`t${tIdx}`] || {};
        const pctInfo = getTeamPercentDisplayInfo(stats, sb, modeKey, tIdx, team);

        const memberHeaders = team.members.map((m, sIdx) => {
          const mName = (m.name || "").trim() || `${m.slot}번`;
          const pen = Number(m.penalty || 0);
          const handi = Number(m.handicap || 0);
          const pInfo = pctInfo.personalItems[sIdx];
          const personalTag = pctInfo.showPersonalPct
            ? `<br><span style="color:#5eead4; font-size:9.5px;">목표 ${pInfo.current}/${pInfo.target} (${pInfo.pct}%)</span>`
            : "";
          return `
            <th colspan="2">
              ${escapeHtml(mName)}<br>
              <span style="color:#cbd5e1; font-size:9.5px;">감점-${pen} / 핸디+${handi} (순수 ${stats.memberNets[sIdx]})</span>${personalTag}
            </th>
          `;
        }).join("");

        const subHeaders = team.members.map(() => `<th>킬</th><th>죽음</th>`).join("");

        let bodyRows = "";
        for (let r = 1; r <= maxRounds; r++) {
          const entry = teamRounds[`r${r}`] || {};
          const killsArr = Array.isArray(entry.kills) ? entry.kills : [];
          const deathsArr = Array.isArray(entry.deaths) ? entry.deaths : [];
          const isBigMap = Boolean(entry.big_map);
          const isSmallMap = Boolean(entry.small_map);

          let roundNet = (isBigMap ? bigPts : 0) + (isSmallMap ? smallPts : 0);
          let memberCells = "";

          team.members.forEach((m, sIdx) => {
            const rawVal = killsArr[sIdx] ?? "";
            const kNum = rawVal === "" ? 0 : Number(rawVal || 0);
            const isDead = Boolean(deathsArr[sIdx]);
            const pen = Number(m.penalty || 0);
            if (isDead) {
              roundNet -= pen;
            }
            roundNet += kNum;

            memberCells += `
              <td>
                <input type="number" class="kill-input" min="0" max="99" value="${escapeHtml(rawVal)}" ${editable ? "" : "disabled"}
                  oninput="updateRoundKill('${escapeHtml(modeKey)}', ${tIdx}, ${r}, ${sIdx}, this.value)" />
              </td>
              <td>
                <label class="death-cell-wrap" title="체크 시 감점 ${pen}점 차감">
                  <input type="checkbox" class="death-chk" ${isDead ? "checked" : ""} ${editable ? "" : "disabled"}
                    onchange="updateRoundDeath('${escapeHtml(modeKey)}', ${tIdx}, ${r}, ${sIdx}, this.checked)" />
                  <span class="pen-tag">-${pen}</span>
                </label>
              </td>
            `;
          });

          bodyRows += `
            <tr>
              <td class="round-col">${r}R</td>
              ${memberCells}
              <td>
                <div class="map-chk-group">
                  <label class="map-chk-label" title="배틀로얄 치킨 (+${bigPts}점)">
                    <input type="checkbox" class="map-chk" ${isBigMap ? "checked" : ""} ${editable ? "" : "disabled"}
                      onchange="updateRoundMapBonus('${escapeHtml(modeKey)}', ${tIdx}, ${r}, 'big_map', this.checked)" />
                    <span>큰맵+${bigPts}</span>
                  </label>
                  <label class="map-chk-label" title="사녹 치킨 (+${smallPts}점)">
                    <input type="checkbox" class="map-chk" ${isSmallMap ? "checked" : ""} ${editable ? "" : "disabled"}
                      onchange="updateRoundMapBonus('${escapeHtml(modeKey)}', ${tIdx}, ${r}, 'small_map', this.checked)" />
                    <span>작은맵+${smallPts}</span>
                  </label>
                </div>
              </td>
              <td class="round-sum-cell" id="sb-rsum-${tIdx}-${r}">${roundNet}</td>
            </tr>
          `;
        }

        const teamPctText = pctInfo.showTeamPct ? ` · 달성률 ${pctInfo.teamPct}%` : "";
        const sideStatusBoardHtml = buildSingleTeamStatusBoardHtml(item, teamStatsList, sb, modeKey);

        teamsHtml += `
          <div class="sb-team-row">
            <div class="sb-team-card">
              <div class="sb-team-top">
                <div class="sb-team-title-wrap">
                  <div class="sb-team-title">${escapeHtml(team.name)}</div>
                  <div class="team-target-inline">
                    <label>목표점수:</label>
                    <input type="number" class="target-input" min="1" max="999999" value="${pctInfo.teamTarget}"
                      onchange="updateTeamTargetScore('${escapeHtml(modeKey)}', ${tIdx}, this.value)" />
                  </div>
                </div>
                <div class="sb-team-totals" id="sb-team-total-${tIdx}">
                  총킬 ${stats.totalKills} · 감점 -${stats.totalDeductions} · 핸디 +${stats.totalHandicaps} · 치킨 +${stats.chickenBonusTotal} · 최종 ${stats.totalScore}/${pctInfo.teamTarget}점${teamPctText}
                </div>
              </div>
              <div class="sb-table-wrap">
                <table class="sb-table">
                  <thead>
                    <tr>
                      <th class="round-col" rowspan="2">R</th>
                      ${memberHeaders}
                      <th rowspan="2">치킨 보너스<br><span style="color:#cbd5e1; font-size:9.5px;">배틀로얄+${bigPts} / 사녹+${smallPts}</span></th>
                      <th rowspan="2">합계</th>
                    </tr>
                    <tr>${subHeaders}</tr>
                  </thead>
                  <tbody>${bodyRows}</tbody>
                </table>
              </div>
            </div>
            <div class="sb-team-board-side" id="sb-side-board-${tIdx}">
              ${sideStatusBoardHtml}
            </div>
          </div>
        `;
      });

      container.innerHTML = `
        <div class="sb-section-shell">
          <div class="sb-summary-grid">${miniCardsHtml}</div>
          ${teamsHtml}
        </div>
      `;
    }

    function refreshScoreboardLiveDom(modeKey) {
      const sb = getScoreboardState();
      if (sb.view_style === "board") {
        renderScoreboard();
        return;
      }

      const modeState = normalizeModeState(modeKey);
      const maxRounds = state.max_rounds || 50;
      const modeRounds = (sb.rounds_by_mode && sb.rounds_by_mode[modeKey]) || {};
      const bigPts = sb.big_map_points;
      const smallPts = sb.small_map_points;

      const teamStatsList = modeState.teams.map((team, tIdx) => ({
        tIdx,
        team,
        stats: computeTeamScoreStats(modeKey, tIdx, team, sb),
      }));

      teamStatsList.forEach(item => {
        const { tIdx, team, stats } = item;
        const pctInfo = getTeamPercentDisplayInfo(stats, sb, modeKey, tIdx, team);

        const miniEl = document.getElementById(`sb-mini-score-${tIdx}`);
        if (miniEl) {
          const pctSuffix = pctInfo.showTeamPct ? ` · ${pctInfo.teamPct}%` : "";
          miniEl.textContent = `${stats.totalScore}/${pctInfo.teamTarget} (${stats.totalKills}킬${pctSuffix})`;
        }

        const totalEl = document.getElementById(`sb-team-total-${tIdx}`);
        if (totalEl) {
          const teamPctText = pctInfo.showTeamPct ? ` · 달성률 ${pctInfo.teamPct}%` : "";
          totalEl.textContent = `총킬 ${stats.totalKills} · 감점 -${stats.totalDeductions} · 핸디 +${stats.totalHandicaps} · 치킨 +${stats.chickenBonusTotal} · 최종 ${stats.totalScore}/${pctInfo.teamTarget}점${teamPctText}`;
        }

        const teamRounds = modeRounds[`t${tIdx}`] || {};
        for (let r = 1; r <= maxRounds; r++) {
          const rSumEl = document.getElementById(`sb-rsum-${tIdx}-${r}`);
          if (!rSumEl) continue;
          const entry = teamRounds[`r${r}`] || {};
          const killsArr = Array.isArray(entry.kills) ? entry.kills : [];
          const deathsArr = Array.isArray(entry.deaths) ? entry.deaths : [];
          let roundNet = (entry.big_map ? bigPts : 0) + (entry.small_map ? smallPts : 0);
          team.members.forEach((m, sIdx) => {
            const rawVal = killsArr[sIdx] ?? "";
            const kNum = rawVal === "" ? 0 : Number(rawVal || 0);
            const isDead = Boolean(deathsArr[sIdx]);
            const pen = Number(m.penalty || 0);
            if (isDead) roundNet -= pen;
            roundNet += kNum;
          });
          rSumEl.textContent = String(roundNet);
        }

        const sideEl = document.getElementById(`sb-side-board-${tIdx}`);
        if (sideEl) {
          sideEl.innerHTML = buildSingleTeamStatusBoardHtml(item, teamStatsList, sb, modeKey);
        }
      });
    }

    function parseLotteryCandidateNames(rawText) {
      const tokens = String(rawText || "")
        .split(/[\n,]+/)
        .map(s => s.trim())
        .filter(Boolean);
      const unique = [];
      const seen = new Set();
      tokens.forEach(name => {
        if (!seen.has(name)) {
          seen.add(name);
          unique.push(name);
        }
      });
      return unique;
    }

    function renderTeamLottery() {
      const container = document.getElementById("mainContent");
      const tl = getTeamLotteryState();
      const editable = canTeamLotteryEdit();
      const squadEditable = canFullEdit();

      const tierCardsHtml = LOTTERY_TIERS.map(tier => {
        const rawInput = tl.inputs[tier] || "";
        const allCandidates = parseLotteryCandidateNames(rawInput);
        const drawnSet = new Set(tl.drawn[tier] || []);
        const remaining = allCandidates.filter(name => !drawnSet.has(name));
        const nextIdx = tl.next_team_idx[tier] || 0;
        const canDraw = editable && remaining.length > 0 && nextIdx < LOTTERY_TEAM_COUNT;
        const pickedName = lastDrawnBanner[tier] || "";
        const nextTeamLabel = nextIdx < LOTTERY_TEAM_COUNT ? `다음: ${nextIdx + 1}팀` : "1~10팀 배정 완료";

        return `
          <div class="tl-tier-card">
            <div class="tl-tier-head">
              <span class="tl-tier-title">${escapeHtml(tier)}</span>
              <span class="tl-tier-meta">남은 인원 ${remaining.length}/${allCandidates.length}명 · ${nextTeamLabel}</span>
            </div>
            <textarea class="tl-textarea" placeholder="${escapeHtml(tier)} 명단 입력 (줄바꿈 또는 쉼표 구분)" ${editable ? "" : "disabled"}
              oninput="updateLotteryInput('${escapeHtml(tier)}', this.value)">${escapeHtml(rawInput)}</textarea>
            <div class="tl-action-row">
              <button type="button" class="tl-draw-btn" ${canDraw ? "" : "disabled"}
                onclick="drawLotteryTier('${escapeHtml(tier)}')">${escapeHtml(tier)} 뽑기</button>
              <button type="button" class="tl-tier-reset-btn" ${editable ? "" : "disabled"}
                onclick="resetSingleLotteryTier('${escapeHtml(tier)}')">초기화</button>
            </div>
            <div class="tl-picked-banner">
              <span>${pickedName ? `당첨: ${escapeHtml(pickedName)}` : "뽑기 대기 중"}</span>
              <span style="font-size:11px; color:var(--text-muted);">${nextIdx}/10팀</span>
            </div>
          </div>
        `;
      }).join("");

      let teamsHtml = "";
      for (let teamIdx = 0; teamIdx < LOTTERY_TEAM_COUNT; teamIdx++) {
        const slotRows = LOTTERY_TIERS.map(tier => {
          const entry = (tl.slots[tier] && tl.slots[tier][teamIdx]) || { name: "", tier: "" };
          const hasName = Boolean(entry.name);
          return `
            <div class="tl-slot-row">
              <span class="tl-slot-tier">${escapeHtml(tier)}</span>
              <span class="${hasName ? "tl-slot-name" : "tl-slot-empty"}">${hasName ? escapeHtml(entry.name) : "-"}</span>
            </div>
          `;
        }).join("");

        teamsHtml += `
          <div class="tl-team-box">
            <div class="tl-team-title">${teamIdx + 1}팀</div>
            ${slotRows}
          </div>
        `;
      }

      container.innerHTML = `
        <div class="tl-shell">
          <div class="tl-inputs-grid">${tierCardsHtml}</div>
          <div class="card" style="margin-bottom:0;">
            <div class="tl-apply-bar">
              <div>
                <strong>팀추첨 결과 (1팀 ~ 10팀)</strong>
                <span class="info-text" style="margin-left:8px;">버튼을 누를 때마다 1팀부터 10팀까지 순서대로 배정됩니다.</span>
              </div>
              <button type="button" class="primary" ${squadEditable ? "" : "disabled"} onclick="applyLotteryToSquad()">스쿼드 탭에 결과 반영</button>
            </div>
          </div>
          <div class="tl-teams-grid">${teamsHtml}</div>
        </div>
      `;
    }

    function updateLotteryInput(tier, value) {
      if (!canTeamLotteryEdit()) return;
      if (!state.data.team_lottery) state.data.team_lottery = getTeamLotteryState();
      state.data.team_lottery.inputs[tier] = value;
      const validSet = new Set(parseLotteryCandidateNames(value));
      state.data.team_lottery.drawn[tier] = (state.data.team_lottery.drawn[tier] || []).filter(n => validSet.has(n));
      queuePatch("lottery_input", { tier, text: value }, 260);
    }

    function resetSingleLotteryTier(tier) {
      if (!canTeamLotteryEdit()) return;
      if (!LOTTERY_TIERS.includes(tier)) return;
      const tl = getTeamLotteryState();
      tl.drawn[tier] = [];
      tl.slots[tier] = Array.from({ length: LOTTERY_TEAM_COUNT }, () => ({ name: "", tier: "" }));
      tl.next_team_idx[tier] = 0;
      lastDrawnBanner[tier] = "";
      state.data.team_lottery = tl;
      renderTeamLottery();
      queuePatch("lottery_tier_state", {
        tier,
        drawn: [],
        slots: tl.slots[tier],
        next_team_idx: 0,
      }, 60);
    }

    function drawLotteryTier(tier) {
      if (!canTeamLotteryEdit()) return;
      const tl = getTeamLotteryState();
      const nextIdx = tl.next_team_idx[tier] || 0;
      if (nextIdx >= LOTTERY_TEAM_COUNT) return;

      const candidates = parseLotteryCandidateNames(tl.inputs[tier]);
      const drawnSet = new Set(tl.drawn[tier] || []);
      const remaining = candidates.filter(name => !drawnSet.has(name));
      if (remaining.length === 0) return;

      const pickIdx = Math.floor(Math.random() * remaining.length);
      const picked = remaining[pickIdx];

      tl.drawn[tier].push(picked);
      tl.slots[tier][nextIdx] = { name: picked, tier };
      tl.next_team_idx[tier] = nextIdx + 1;
      lastDrawnBanner[tier] = `${picked} → ${nextIdx + 1}팀`;

      state.data.team_lottery = tl;
      renderTeamLottery();
      queuePatch("lottery_tier_state", {
        tier,
        drawn: tl.drawn[tier],
        slots: tl.slots[tier],
        next_team_idx: tl.next_team_idx[tier],
      }, 60);
    }

    async function applyLotteryToSquad() {
      if (!canFullEdit()) {
        alert("스쿼드 반영은 로그인 후 이용할 수 있습니다.");
        return;
      }
      const tl = getTeamLotteryState();
      let activeTeamCount = 0;
      for (let t = 0; t < LOTTERY_TEAM_COUNT; t++) {
        const hasAny = LOTTERY_TIERS.some(tier => Boolean(tl.slots[tier][t] && tl.slots[tier][t].name));
        if (hasAny) activeTeamCount = t + 1;
      }
      if (activeTeamCount === 0) {
        alert("먼저 팀추첨 뽑기를 진행해주세요.");
        return;
      }

      const finalTeamCount = Math.max(2, activeTeamCount);
      const teams = [];
      for (let t = 0; t < finalTeamCount; t++) {
        const members = LOTTERY_TIERS.map((tier, idx) => {
          const picked = (tl.slots[tier] && tl.slots[tier][t]) || { name: "", tier: "" };
          const boardTier = findTierByMemberName(picked.name);
          const fallbackTier = (state.tiers || []).find(x => x.startsWith(tier)) || (state.tiers || [])[0] || "";
          return {
            slot: idx + 1,
            name: picked.name || "",
            tier: boardTier || fallbackTier,
            penalty: 0,
            handicap: 0,
            personal_target: 0,
          };
        });
        teams.push({
          name: `TEAM ${t + 1}`,
          summary: "",
          members,
        });
      }

      state.data.modes.squad = {
        team_count: finalTeamCount,
        teams,
      };
      await saveMode("squad");
      state.active_tab = "squad";
      renderAll();
      alert(`${finalTeamCount}팀 구성이 스쿼드 탭에 반영되었습니다.`);
    }

    function renderAll() {
      updateHeaderMeta();
      renderAuthControls();

      if (state.view === "lobby") {
        renderLobbyView();
        return;
      }

      renderTabs();
      renderSettingsBar();
      if (state.active_tab === "tiers") {
        renderTierBoard();
      } else if (state.active_tab === "scoreboard") {
        renderScoreboard();
      } else if (state.active_tab === "pinball") {
        if (state.draw_subtab === "lottery") {
          renderTeamLottery();
        } else {
          renderPinballBoard();
        }
      } else {
        renderTeams();
      }
    }

    function switchScoreboardTeamMode(teamModeKey) {
      const sb = getScoreboardState();
      if (sb.active_team_mode === teamModeKey) return;
      sb.active_team_mode = teamModeKey;
      state.data.scoreboard = sb;
      renderAll();
      queuePatch("sb_meta", { active_team_mode: teamModeKey }, 100);
    }

    function switchScoreboardViewStyle(styleKey) {
      if (styleKey !== "table" && styleKey !== "board") return;
      const sb = getScoreboardState();
      if (sb.view_style === styleKey) return;
      sb.view_style = styleKey;
      state.data.scoreboard = sb;
      renderAll();
      queuePatch("sb_meta", { view_style: styleKey }, 100);
    }

    function updateScoreboardPercentOptions(kind, checked) {
      const sb = getScoreboardState();
      if (kind === "team") {
        sb.show_team_pct = Boolean(checked);
        state.data.scoreboard = sb;
        renderScoreboard();
        queuePatch("sb_meta", { show_team_pct: sb.show_team_pct }, 100);
      } else if (kind === "personal") {
        sb.show_personal_pct = Boolean(checked);
        state.data.scoreboard = sb;
        renderScoreboard();
        queuePatch("sb_meta", { show_personal_pct: sb.show_personal_pct }, 100);
      }
    }

    function updateTeamTargetScore(modeKey, teamIdx, value) {
      const sb = getScoreboardState();
      const parsed = Math.max(1, Math.min(999999, Math.floor(Number(value || 1))));
      if (!sb.team_targets_by_mode[modeKey]) sb.team_targets_by_mode[modeKey] = {};
      sb.team_targets_by_mode[modeKey][`t${teamIdx}`] = parsed;
      state.data.scoreboard = sb;
      refreshScoreboardLiveDom(modeKey);
      queuePatch("sb_team_target", { mode: modeKey, t_idx: teamIdx, target: parsed }, 200);
    }

    function updateMapBonusPoints(kind, value) {
      const sb = getScoreboardState();
      const parsed = Math.max(0, Math.min(999, Math.floor(Number(value || 0))));
      if (kind === "big") {
        sb.big_map_points = parsed;
        state.data.scoreboard = sb;
        renderScoreboard();
        queuePatch("sb_meta", { big_map_points: parsed }, 180);
      } else {
        sb.small_map_points = parsed;
        state.data.scoreboard = sb;
        renderScoreboard();
        queuePatch("sb_meta", { small_map_points: parsed }, 180);
      }
    }

    function ensureRoundEntry(sb, modeKey, teamIdx, roundNum) {
      if (!sb.rounds_by_mode[modeKey]) sb.rounds_by_mode[modeKey] = {};
      if (!sb.rounds_by_mode[modeKey][`t${teamIdx}`]) sb.rounds_by_mode[modeKey][`t${teamIdx}`] = {};
      if (!sb.rounds_by_mode[modeKey][`t${teamIdx}`][`r${roundNum}`]) {
        sb.rounds_by_mode[modeKey][`t${teamIdx}`][`r${roundNum}`] = {
          kills: [],
          deaths: [],
          big_map: false,
          small_map: false,
        };
      }
      return sb.rounds_by_mode[modeKey][`t${teamIdx}`][`r${roundNum}`];
    }

    function updateRoundKill(modeKey, teamIdx, roundNum, slotIdx, value) {
      if (!canScoreboardEdit()) return;
      const sb = getScoreboardState();
      const entry = ensureRoundEntry(sb, modeKey, teamIdx, roundNum);
      if (!Array.isArray(entry.kills)) entry.kills = [];
      const cleanVal = value === "" ? "" : Math.max(0, Math.min(99, Math.floor(Number(value || 0))));
      entry.kills[slotIdx] = cleanVal;
      state.data.scoreboard = sb;
      refreshScoreboardLiveDom(modeKey);
      queuePatch("sb_kill", {
        mode: modeKey,
        t_idx: teamIdx,
        r_num: roundNum,
        s_idx: slotIdx,
        kill: cleanVal,
      }, 200);
    }

    function updateRoundDeath(modeKey, teamIdx, roundNum, slotIdx, checked) {
      if (!canScoreboardEdit()) return;
      const sb = getScoreboardState();
      const entry = ensureRoundEntry(sb, modeKey, teamIdx, roundNum);
      if (!Array.isArray(entry.deaths)) entry.deaths = [];
      entry.deaths[slotIdx] = Boolean(checked);
      state.data.scoreboard = sb;
      refreshScoreboardLiveDom(modeKey);
      queuePatch("sb_death", {
        mode: modeKey,
        t_idx: teamIdx,
        r_num: roundNum,
        s_idx: slotIdx,
        dead: Boolean(checked),
      }, 120);
    }

    function updateRoundMapBonus(modeKey, teamIdx, roundNum, field, checked) {
      if (!canScoreboardEdit()) return;
      const sb = getScoreboardState();
      const entry = ensureRoundEntry(sb, modeKey, teamIdx, roundNum);
      entry[field] = Boolean(checked);
      state.data.scoreboard = sb;
      refreshScoreboardLiveDom(modeKey);
      queuePatch("sb_map", {
        mode: modeKey,
        t_idx: teamIdx,
        r_num: roundNum,
        [field]: Boolean(checked),
      }, 120);
    }

    function changeTeamCount(newCount) {
      if (!canFullEdit()) return;
      const count = Math.max(2, Math.min(10, Number(newCount)));
      const current = normalizeModeState(state.active_tab);
      current.team_count = count;
      state.data.modes[state.active_tab] = current;
      const normalized = normalizeModeState(state.active_tab);
      state.data.modes[state.active_tab] = normalized;
      renderAll();
      queuePatch("mode_team_count", { mode: state.active_tab, team_count: count }, 120);
    }

    function updateTeamMeta(teamIdx, field, value) {
      if (!canFullEdit()) return;
      const current = normalizeModeState(state.active_tab);
      current.teams[teamIdx][field] = value;
      state.data.modes[state.active_tab] = current;
      queuePatch("mode_team_meta", {
        mode: state.active_tab,
        t_idx: teamIdx,
        [field]: value,
      }, 220);
    }

    function updateMemberField(teamIdx, slotIdx, field, value) {
      if (!canFullEdit()) return;
      const current = normalizeModeState(state.active_tab);
      const member = current.teams[teamIdx].members[slotIdx];
      let finalVal = value;
      if (field === "penalty" || field === "handicap") {
        finalVal = Number(value || 0);
        member[field] = finalVal;
      } else if (field === "personal_target") {
        finalVal = Math.max(0, Math.min(999999, Math.floor(Number(value || 0))));
        member[field] = finalVal;
      } else if (field === "name") {
        member.name = value;
        const autoTier = findTierByMemberName(value);
        if (autoTier) {
          member.tier = autoTier;
        }
        state.data.modes[state.active_tab] = current;
        renderTeams();
        queuePatch("mode_member", {
          mode: state.active_tab,
          t_idx: teamIdx,
          s_idx: slotIdx,
          name: member.name,
          tier: member.tier,
        }, 120);
        return;
      } else {
        member[field] = value;
      }
      state.data.modes[state.active_tab] = current;
      queuePatch("mode_member", {
        mode: state.active_tab,
        t_idx: teamIdx,
        s_idx: slotIdx,
        [field]: finalVal,
      }, 200);
    }

    async function copyTeamSummary(teamIdx) {
      const current = normalizeModeState(state.active_tab);
      const team = current.teams[teamIdx];
      const names = team.members.map(m => m.name || `${m.slot}번`).join(", ");
      const text = `${team.name} | ${names}${team.summary ? " | " + team.summary : ""}`;
      try {
        await navigator.clipboard.writeText(text);
        setSaveStatus("클립보드 복사 완료");
      } catch (e) {
        alert(text);
      }
    }

    function addTierMember(tier, inputId) {
      if (!canFullEdit()) return;
      const input = document.getElementById(inputId);
      if (!input) return;
      const name = input.value.trim();
      if (!name) return;

      const board = { ...getSharedTierBoard() };
      (state.tiers || []).forEach(t => {
        board[t] = (board[t] || []).filter(item => item !== name);
      });
      board[tier] = [...(board[tier] || []), name];
      state.tier_board = board;
      state.data.tier_board = board;
      renderAll();
      queuePatch("tier_add", { tier, name }, 80);
    }

    function removeTierMember(tier, index) {
      if (!canFullEdit()) return;
      const board = { ...getSharedTierBoard() };
      const list = [...(board[tier] || [])];
      const targetName = list[index];
      list.splice(index, 1);
      board[tier] = list;
      state.tier_board = board;
      state.data.tier_board = board;
      renderAll();
      if (targetName) {
        queuePatch("tier_remove", { tier, name: targetName }, 80);
      }
    }

    async function saveMode(modeKey) {
      const payload = normalizeModeState(modeKey);
      setSaveStatus("저장 중...");
      try {
        const res = await fetch(`/api/modes/${encodeURIComponent(modeKey)}?channel=${encodeURIComponent(state.channel)}`, {
          method: "PUT",
          headers: authHeaders({ "Content-Type": "application/json" }),
          body: JSON.stringify(payload),
        });
        const data = await res.json();
        if (!res.ok) {
          setSaveStatus("저장 실패", true);
          return;
        }
        state.version = data.version;
        state.data = data.data;
        setSaveStatus("저장 완료");
      } catch (e) {
        setSaveStatus("저장 오류", true);
      }
    }

    async function resetCurrentView() {
      if (state.active_tab === "pinball") {
        if (state.draw_subtab !== "lottery") return;
        if (!canTeamLotteryEdit()) return;
        if (!confirm("1~4티어 뽑기 결과를 초기화할까요? (명단은 유지됩니다)")) return;
        const tl = getTeamLotteryState();
        LOTTERY_TIERS.forEach(t => {
          tl.drawn[t] = [];
          tl.slots[t] = Array.from({ length: LOTTERY_TEAM_COUNT }, () => ({ name: "", tier: "" }));
          tl.next_team_idx[t] = 0;
          lastDrawnBanner[t] = "";
        });
        state.data.team_lottery = tl;
        renderTeamLottery();
        queuePatch("lottery_reset_all", {}, 60);
        return;
      }

      if (!canFullEdit()) return;

      if (state.active_tab === "tiers") {
        if (!confirm("티어표를 초기 기본값으로 되돌릴까요?")) return;
        const res = await fetch(`/api/tier-board/reset?channel=${encodeURIComponent(state.channel)}`, {
          method: "POST",
          headers: authHeaders(),
        });
        if (!res.ok) {
          alert("초기화 권한이 없습니다.");
          return;
        }
        const data = await res.json();
        state.version = data.version;
        state.tier_board = data.tier_board || {};
        state.data = data.data;
        renderAll();
        return;
      }

      if (state.active_tab === "scoreboard") {
        const sb = getScoreboardState();
        const activeTeamMeta = (state.team_modes_meta || []).find(m => m.key === sb.active_team_mode) || { label: "" };
        if (!confirm(`현재 방의 [${activeTeamMeta.label}] 기록을 모두 초기화할까요?`)) return;
        const res = await fetch(`/api/scoreboard/reset?channel=${encodeURIComponent(state.channel)}`, {
          method: "POST",
          headers: authHeaders(),
        });
        if (!res.ok) {
          alert("초기화 권한이 없습니다.");
          return;
        }
        const data = await res.json();
        state.version = data.version;
        state.data = data.data;
        renderAll();
        return;
      }

      const meta = (state.team_modes_meta || []).find(m => m.key === state.active_tab) || { label: "" };
      if (!confirm(`현재 방의 ${meta.label} 탭 데이터를 초기화할까요?`)) return;

      const res = await fetch(`/api/modes/${encodeURIComponent(state.active_tab)}/reset?channel=${encodeURIComponent(state.channel)}`, {
        method: "POST",
        headers: authHeaders(),
      });
      if (!res.ok) {
        alert("초기화 권한이 없습니다.");
        return;
      }
      const data = await res.json();
      state.version = data.version;
      state.data = data.data;
      renderAll();
    }

    async function fetchState(forceRender = false) {
      const inLobbyFlag = state.view === "lobby" ? 1 : 0;
      const url = `/api/state?channel=${encodeURIComponent(state.channel)}&client_id=${encodeURIComponent(CLIENT_ID)}&in_lobby=${inLobbyFlag}`;
      const res = await fetch(url, {
        headers: authHeaders(),
      });
      const payload = await res.json();
      state.channel = payload.channel;
      state.channels_meta = payload.channels_meta || [];
      state.logged_in = Boolean(payload.logged_in);
      state.full_edit = Boolean(payload.full_edit);
      state.scoreboard_edit = true;
      state.modes_meta = payload.modes_meta || [];
      state.team_modes_meta = payload.team_modes_meta || [];
      state.max_rounds = payload.max_rounds || 50;
      state.tier_groups = payload.tier_groups || [];
      state.tiers = payload.tiers || [];
      state.tier_board = payload.tier_board || (payload.data && payload.data.tier_board) || {};

      if (!state.logged_in && getEditToken()) {
        setEditToken("");
      }

      if (payload.version !== state.version || forceRender) {
        state.version = payload.version;
        if (!isUserEditingLocally() || forceRender) {
          state.data = payload.data;
        }
        if (state.view === "channel" && state.active_tab === "pinball") {
          updateHeaderMeta();
          renderAuthControls();
          renderTabs();
          renderSettingsBar();
        } else {
          renderAll();
        }
      } else {
        updateHeaderMeta();
        if (state.view === "lobby") {
          renderLobbyView();
        }
      }
    }

    function sendPresenceLeave() {
      const payload = JSON.stringify({
        client_id: CLIENT_ID,
        channel_id: state.channel,
        active: false,
      });
      if (navigator.sendBeacon) {
        const blob = new Blob([payload], { type: "application/json" });
        navigator.sendBeacon("/api/presence", blob);
      }
    }

    function reconnectStream() {
      if (eventSource) {
        eventSource.close();
        eventSource = null;
      }
      const token = getEditToken();
      const inLobbyFlag = state.view === "lobby" ? 1 : 0;
      let streamUrl = `/api/stream?channel=${encodeURIComponent(state.channel)}&client_id=${encodeURIComponent(CLIENT_ID)}&in_lobby=${inLobbyFlag}`;
      if (token) streamUrl += `&edit_token=${encodeURIComponent(token)}`;

      eventSource = new EventSource(streamUrl);
      eventSource.onmessage = (event) => {
        try {
          const msg = JSON.parse(event.data);
          if (msg.channel !== state.channel) return;
          if (isUserEditingLocally()) return;

          if (msg.version && msg.version !== state.version) {
            state.version = msg.version;
            state.logged_in = Boolean(msg.logged_in);
            state.full_edit = Boolean(msg.full_edit);
            state.scoreboard_edit = true;
            if (msg.tier_board) {
              state.tier_board = msg.tier_board;
            }
            state.data = msg.data;

            const activeEl = document.activeElement;
            const isTyping = activeEl && (activeEl.tagName === "INPUT" || activeEl.tagName === "TEXTAREA");
            if (isTyping && state.active_tab === "scoreboard") {
              refreshScoreboardLiveDom(getScoreboardState().active_team_mode);
            } else if (!isTyping && !(state.view === "channel" && state.active_tab === "pinball")) {
              renderAll();
            }
            setSaveStatus("실시간 동기화됨");
          }
        } catch (e) {}
      };
    }

    const PB_PALETTE = [
      "#ef4444", "#3b82f6", "#10b981", "#f59e0b", "#a855f7",
      "#ec4899", "#06b6d4", "#84cc16", "#f97316", "#6366f1",
      "#14b8a6", "#e11d48", "#8b5cf6", "#22c55e", "#eab308",
    ];

    let pbState = null;

    function loadPbHistory() {
      try {
        const raw = localStorage.getItem(PB_HISTORY_KEY);
        const parsed = raw ? JSON.parse(raw) : [];
        return Array.isArray(parsed) ? parsed : [];
      } catch (e) {
        return [];
      }
    }

    function savePbHistory(list) {
      try {
        localStorage.setItem(PB_HISTORY_KEY, JSON.stringify(list.slice(0, 50)));
      } catch (e) {}
    }

    function recordPbHistory(mapLabel, winMode, winRank, totalCount, finishedOrdered) {
      const winnerSet = new Set();
      if (winMode === "first") {
        if (finishedOrdered[0]) winnerSet.add(finishedOrdered[0]);
      } else if (winMode === "last") {
        const lastOne = finishedOrdered[finishedOrdered.length - 1];
        if (lastOne) winnerSet.add(lastOne);
      } else {
        const target = finishedOrdered[winRank - 1];
        if (target) winnerSet.add(target);
      }

      const winners = finishedOrdered
        .map((m, idx) => ({ name: m.name, rank: idx + 1, isWinner: winnerSet.has(m) }))
        .filter(x => x.isWinner)
        .map(x => `${x.rank}위 ${x.name}`);

      const allSummary = finishedOrdered
        .map((m, idx) => `${idx + 1}위 ${m.name}`)
        .join(" · ");

      const now = new Date();
      const hh = String(now.getHours()).padStart(2, "0");
      const mm = String(now.getMinutes()).padStart(2, "0");
      const ss = String(now.getSeconds()).padStart(2, "0");

      const item = {
        id: Date.now() + "-" + Math.random().toString(36).slice(2, 7),
        time: `${hh}:${mm}:${ss}`,
        mapLabel,
        totalCount,
        winnersText: winners.length > 0 ? winners.join(", ") : "-",
        allSummary,
      };

      const history = loadPbHistory();
      history.unshift(item);
      savePbHistory(history);
      renderPbHistoryList();
    }

    function deletePbHistoryItem(id) {
      const next = loadPbHistory().filter(item => item.id !== id);
      savePbHistory(next);
      renderPbHistoryList();
    }

    function clearAllPbHistory() {
      if (!confirm("저장된 핀볼 기록을 모두 삭제할까요?")) return;
      savePbHistory([]);
      renderPbHistoryList();
    }

    function renderPbHistoryList() {
      const listEl = document.getElementById("pbHistoryList");
      const countEl = document.getElementById("pbHistoryCount");
      if (!listEl) return;

      const history = loadPbHistory();
      if (countEl) countEl.textContent = `${history.length}건`;

      if (history.length === 0) {
        listEl.innerHTML = `<div class="pb-history-empty">아직 완료된 핀볼 기록이 없습니다.</div>`;
        return;
      }

      listEl.innerHTML = history.map(item => `
        <div class="pb-history-card">
          <div class="pb-history-meta">
            <span>[${escapeHtml(item.time)}] ${escapeHtml(item.mapLabel)} · 총 ${item.totalCount}명</span>
            <button type="button" class="pb-btn-del-item" onclick="deletePbHistoryItem('${escapeHtml(item.id)}')">삭제</button>
          </div>
          <div class="pb-history-winners">당첨: ${escapeHtml(item.winnersText)}</div>
          <div class="pb-history-all">전체 순위: ${escapeHtml(item.allSummary)}</div>
        </div>
      `).join("");
    }

    function parsePinballEntries(rawText) {
      const tokens = String(rawText || "")
        .split(/[\n,]+/)
        .map(s => s.trim())
        .filter(Boolean);

      const entries = [];
      tokens.forEach(token => {
        const match = token.match(/^(.+?)\s*\*\s*(\d+)$/);
        if (match) {
          const name = match[1].trim();
          const count = Math.max(1, Math.min(30, parseInt(match[2], 10)));
          for (let i = 0; i < count; i++) {
            entries.push(name);
          }
        } else {
          entries.push(token);
        }
      });
      return entries.slice(0, 60);
    }

    function createPinballMap(mapType) {
      const W = 800;
      const H = 2600;
      const pegs = [];
      const bumpers = [];
      const bars = [];
      const funnels = [];

      funnels.push({ x1: 60, y1: 120, x2: 245, y2: 280 });
      funnels.push({ x1: W - 60, y1: 120, x2: W - 245, y2: 280 });

      if (mapType === "spinner") {
        for (let row = 0; row < 16; row++) {
          const y = 340 + row * 120;
          const cols = row % 2 === 0 ? 7 : 6;
          const spacing = 95;
          const startX = (W - (cols - 1) * spacing) / 2;
          for (let c = 0; c < cols; c++) {
            pegs.push({ x: startX + c * spacing, y, r: 9 });
          }
        }
        bars.push({ cx: 260, cy: 640, len: 170, angle: 0, speed: 0.032 });
        bars.push({ cx: 540, cy: 640, len: 170, angle: Math.PI / 2, speed: -0.032 });
        bars.push({ cx: 400, cy: 1080, len: 230, angle: 0.3, speed: 0.028 });
        bars.push({ cx: 240, cy: 1560, len: 175, angle: 0, speed: -0.035 });
        bars.push({ cx: 560, cy: 1560, len: 175, angle: 1.1, speed: 0.035 });
        bars.push({ cx: 400, cy: 2020, len: 210, angle: 0, speed: -0.03 });
        bumpers.push({ x: 400, y: 480, r: 24, bounce: 1.38 });
        bumpers.push({ x: 220, y: 1320, r: 24, bounce: 1.38 });
        bumpers.push({ x: 580, y: 1320, r: 24, bounce: 1.38 });
      } else if (mapType === "bumper") {
        for (let row = 0; row < 18; row++) {
          const y = 330 + row * 112;
          const cols = row % 2 === 0 ? 8 : 7;
          const spacing = 84;
          const startX = (W - (cols - 1) * spacing) / 2;
          for (let c = 0; c < cols; c++) {
            if ((row + c) % 4 === 0 && row > 1 && row < 16) {
              bumpers.push({ x: startX + c * spacing, y, r: 22, bounce: 1.42 });
            } else {
              pegs.push({ x: startX + c * spacing, y, r: 8.5 });
            }
          }
        }
        bars.push({ cx: 400, cy: 1250, len: 200, angle: 0, speed: 0.025 });
      } else {
        for (let row = 0; row < 19; row++) {
          const y = 330 + row * 106;
          const cols = row % 2 === 0 ? 8 : 7;
          const spacing = 84;
          const startX = (W - (cols - 1) * spacing) / 2;
          for (let c = 0; c < cols; c++) {
            pegs.push({ x: startX + c * spacing, y, r: 9 });
          }
        }
        bumpers.push({ x: 270, y: 760, r: 23, bounce: 1.36 });
        bumpers.push({ x: 530, y: 760, r: 23, bounce: 1.36 });
        bumpers.push({ x: 400, y: 1290, r: 25, bounce: 1.38 });
        bumpers.push({ x: 270, y: 1820, r: 23, bounce: 1.36 });
        bumpers.push({ x: 530, y: 1820, r: 23, bounce: 1.36 });
        bars.push({ cx: 400, cy: 1020, len: 185, angle: 0.2, speed: 0.026 });
        bars.push({ cx: 400, cy: 1560, len: 185, angle: -0.2, speed: -0.026 });
      }

      funnels.push({ x1: 60, y1: 2300, x2: 295, y2: 2475 });
      funnels.push({ x1: W - 60, y1: 2300, x2: W - 295, y2: 2475 });

      return {
        width: W,
        height: H,
        finishY: 2505,
        wallLeft: 60,
        wallRight: W - 60,
        pegs,
        bumpers,
        bars,
        funnels,
      };
    }

    function renderPinballBoard() {
      if (pbState && pbState.rafId) {
        cancelAnimationFrame(pbState.rafId);
      }

      const container = document.getElementById("mainContent");
      const defaultNames = getAllBoardMembers().slice(0, 8).map(m => m.name);
      const initialText = (pbState && pbState.rawText) || (defaultNames.length > 0 ? defaultNames.join(", ") : "참가자1, 참가자2, 참가자3, 참가자4, 참가자5");
      const savedMap = (pbState && pbState.mapType) || "classic";
      const savedWinMode = (pbState && pbState.winMode) || "first";
      const savedWinRank = (pbState && pbState.winRank) || 1;

      container.innerHTML = `
        <div class="pb-shell">
          <div class="pb-stage-wrap">
            <div class="pb-minimap-pane">
              <canvas id="pbMinimapCanvas" width="132" height="580"></canvas>
            </div>
            <div class="pb-main-pane" id="pbMainPane">
              <canvas id="pbMainCanvas"></canvas>
            </div>
            <div class="pb-rank-pane">
              <div class="pb-rank-header">
                <span>실시간 순위</span>
                <span id="pbCountBadge">0명</span>
              </div>
              <div id="pbRankList"></div>
            </div>
          </div>

          <div class="pb-bottom-panel">
            <div class="pb-input-box">
              <div class="pb-box-label">
                <span>참가자 입력 (쉼표 또는 줄바꿈 구분, 예: 홍길동*3)</span>
                <span id="pbParsedCount">0명</span>
              </div>
              <textarea id="pbNamesInput" class="pb-textarea" placeholder="참가자 이름을 입력하세요">${escapeHtml(initialText)}</textarea>
            </div>

            <div class="pb-options-box">
              <div class="pb-opt-row">
                <span class="pb-opt-title">맵 선택</span>
                <select id="pbMapSelect">
                  <option value="classic" ${savedMap === "classic" ? "selected" : ""}>클래식 핀볼</option>
                  <option value="spinner" ${savedMap === "spinner" ? "selected" : ""}>회전 막대</option>
                  <option value="bumper" ${savedMap === "bumper" ? "selected" : ""}>범퍼 지옥</option>
                </select>
              </div>
              <div class="pb-opt-row">
                <span class="pb-opt-title">당첨 기준</span>
                <select id="pbWinModeSelect">
                  <option value="first" ${savedWinMode === "first" ? "selected" : ""}>1등 당첨</option>
                  <option value="last" ${savedWinMode === "last" ? "selected" : ""}>꼴등 당첨</option>
                  <option value="custom" ${savedWinMode === "custom" ? "selected" : ""}>N등 지정</option>
                </select>
                <input type="number" id="pbWinRankInput" min="1" max="60" value="${savedWinRank}" style="${savedWinMode === "custom" ? "" : "display:none;"}" />
              </div>
            </div>

            <div class="pb-actions-box">
              <div class="pb-btn-row">
                <button type="button" class="pb-btn pb-btn-shuffle" id="pbShuffleBtn">섞기</button>
                <button type="button" class="pb-btn pb-btn-start" id="pbStartBtn">시작</button>
              </div>
              <button type="button" class="pb-btn pb-btn-reset" id="pbResetBtn">초기화</button>
            </div>
          </div>

          <div class="pb-history-panel">
            <div class="pb-history-top">
              <div class="pb-history-title">핀볼 기록 <span id="pbHistoryCount" style="color:#94a3b8; font-size:12px;">0건</span></div>
              <button type="button" class="pb-btn pb-btn-clear-all" onclick="clearAllPbHistory()">전체 기록 삭제</button>
            </div>
            <div class="pb-history-list" id="pbHistoryList"></div>
          </div>
        </div>
      `;

      initPinballEngine();
      renderPbHistoryList();
    }

    function initPinballEngine() {
      const mainPane = document.getElementById("pbMainPane");
      const mainCanvas = document.getElementById("pbMainCanvas");
      const miniCanvas = document.getElementById("pbMinimapCanvas");
      const namesInput = document.getElementById("pbNamesInput");
      const mapSelect = document.getElementById("pbMapSelect");
      const winModeSelect = document.getElementById("pbWinModeSelect");
      const winRankInput = document.getElementById("pbWinRankInput");
      const shuffleBtn = document.getElementById("pbShuffleBtn");
      const startBtn = document.getElementById("pbStartBtn");
      const resetBtn = document.getElementById("pbResetBtn");
      const parsedCountEl = document.getElementById("pbParsedCount");
      const countBadgeEl = document.getElementById("pbCountBadge");
      const rankListEl = document.getElementById("pbRankList");

      if (!mainCanvas || !miniCanvas || !mainPane) return;

      const ctx = mainCanvas.getContext("2d");
      const mctx = miniCanvas.getContext("2d");

      function resizeMainCanvas() {
        mainCanvas.width = Math.max(300, mainPane.clientWidth);
        mainCanvas.height = Math.max(400, mainPane.clientHeight);
      }
      resizeMainCanvas();

      pbState = {
        rawText: namesInput.value,
        mapType: mapSelect.value,
        winMode: winModeSelect.value,
        winRank: Math.max(1, parseInt(winRankInput.value || "1", 10)),
        map: createPinballMap(mapSelect.value),
        marbles: [],
        finishedOrder: [],
        running: false,
        completed: false,
        cameraY: 0,
        lastRankRender: 0,
        rafId: null,
      };

      function buildMarbles(shuffleOrder = false) {
        const names = parsePinballEntries(namesInput.value);
        if (shuffleOrder) {
          for (let i = names.length - 1; i > 0; i--) {
            const j = Math.floor(Math.random() * (i + 1));
            [names[i], names[j]] = [names[j], names[i]];
          }
        }

        const total = names.length;
        parsedCountEl.textContent = `${total}명`;
        countBadgeEl.textContent = `${total}명`;

        const cols = Math.min(10, Math.max(1, total));
        const spacing = 46;
        const startX = 400 - ((cols - 1) * spacing) / 2;

        pbState.marbles = names.map((name, idx) => {
          const col = idx % cols;
          const row = Math.floor(idx / cols);
          const jitter = ((idx % 3) - 1) * 4;
          return {
            id: idx,
            name,
            color: PB_PALETTE[idx % PB_PALETTE.length],
            x: startX + col * spacing + jitter,
            y: 52 + row * 28,
            vx: 0,
            vy: 0,
            r: 13,
            finished: false,
            finishRank: null,
          };
        });

        pbState.finishedOrder = [];
        pbState.completed = false;
        pbState.cameraY = 0;
        updateRankPanel(true);
      }

      function getWinnerIds() {
        const ordered = [
          ...pbState.finishedOrder,
          ...pbState.marbles.filter(m => !m.finished).sort((a, b) => b.y - a.y),
        ];
        const winners = new Set();
        if (ordered.length === 0) return winners;

        if (pbState.winMode === "first") {
          winners.add(ordered[0].id);
        } else if (pbState.winMode === "last") {
          winners.add(ordered[ordered.length - 1].id);
        } else {
          const idx = Math.max(0, Math.min(ordered.length - 1, pbState.winRank - 1));
          winners.add(ordered[idx].id);
        }
        return winners;
      }

      function updateRankPanel(force = false) {
        const now = performance.now();
        if (!force && now - pbState.lastRankRender < 120) return;
        pbState.lastRankRender = now;

        const ordered = [
          ...pbState.finishedOrder,
          ...pbState.marbles.filter(m => !m.finished).sort((a, b) => b.y - a.y),
        ];
        const winnerIds = getWinnerIds();

        rankListEl.innerHTML = ordered.map((m, idx) => {
          const isWin = winnerIds.has(m.id);
          const status = m.finished ? "골인" : `${idx + 1}위`;
          return `
            <div class="pb-rank-item ${isWin ? "winner" : ""}">
              <span class="pb-rank-badge">${status}</span>
              <span class="pb-rank-dot" style="background:${m.color};"></span>
              <span style="overflow:hidden; text-overflow:ellipsis; white-space:nowrap;">${escapeHtml(m.name)}</span>
            </div>
          `;
        }).join("");
      }

      function setUiLocked(locked) {
        namesInput.disabled = locked;
        mapSelect.disabled = locked;
        winModeSelect.disabled = locked;
        winRankInput.disabled = locked;
        shuffleBtn.disabled = locked;
        startBtn.disabled = locked;
      }

      function stepPhysics() {
        const map = pbState.map;
        const marbles = pbState.marbles;
        const gravity = 0.24;
        const subSteps = 3;

        for (const bar of map.bars) {
          bar.angle += bar.speed;
        }

        for (let step = 0; step < subSteps; step++) {
          const dt = 1 / subSteps;

          for (const m of marbles) {
            if (m.finished) continue;

            m.vy += gravity * dt;
            m.vx *= 0.998;
            m.vy *= 0.998;
            m.x += m.vx * dt;
            m.y += m.vy * dt;

            if (m.x - m.r < map.wallLeft) {
              m.x = map.wallLeft + m.r;
              m.vx = Math.abs(m.vx) * 0.78 + 0.3;
            }
            if (m.x + m.r > map.wallRight) {
              m.x = map.wallRight - m.r;
              m.vx = -Math.abs(m.vx) * 0.78 - 0.3;
            }

            for (const f of map.funnels) {
              const dx = f.x2 - f.x1;
              const dy = f.y2 - f.y1;
              const lenSq = dx * dx + dy * dy;
              const t = Math.max(0, Math.min(1, ((m.x - f.x1) * dx + (m.y - f.y1) * dy) / lenSq));
              const cx = f.x1 + t * dx;
              const cy = f.y1 + t * dy;
              const distX = m.x - cx;
              const distY = m.y - cy;
              const dist = Math.hypot(distX, distY);
              const minDist = m.r + 5;
              if (dist < minDist && dist > 0.0001) {
                const nx = distX / dist;
                const ny = distY / dist;
                m.x += nx * (minDist - dist);
                m.y += ny * (minDist - dist);
                const dot = m.vx * nx + m.vy * ny;
                if (dot < 0) {
                  m.vx -= 1.65 * dot * nx;
                  m.vy -= 1.65 * dot * ny;
                }
              }
            }

            for (const p of map.pegs) {
              const dx = m.x - p.x;
              const dy = m.y - p.y;
              const dist = Math.hypot(dx, dy);
              const minDist = m.r + p.r;
              if (dist < minDist && dist > 0.0001) {
                const nx = dx / dist;
                const ny = dy / dist;
                m.x += nx * (minDist - dist);
                m.y += ny * (minDist - dist);
                const dot = m.vx * nx + m.vy * ny;
                if (dot < 0) {
                  m.vx -= 1.72 * dot * nx;
                  m.vy -= 1.72 * dot * ny;
                  m.vx += (Math.random() - 0.5) * 0.45;
                }
              }
            }

            for (const b of map.bumpers) {
              const dx = m.x - b.x;
              const dy = m.y - b.y;
              const dist = Math.hypot(dx, dy);
              const minDist = m.r + b.r;
              if (dist < minDist && dist > 0.0001) {
                const nx = dx / dist;
                const ny = dy / dist;
                m.x += nx * (minDist - dist);
                m.y += ny * (minDist - dist);
                const speed = Math.max(4.5, Math.hypot(m.vx, m.vy) * b.bounce);
                m.vx = nx * speed;
                m.vy = ny * speed;
              }
            }

            for (const bar of map.bars) {
              const half = bar.len / 2;
              const cos = Math.cos(bar.angle);
              const sin = Math.sin(bar.angle);
              const x1 = bar.cx - cos * half;
              const y1 = bar.cy - sin * half;
              const x2 = bar.cx + cos * half;
              const y2 = bar.cy + sin * half;

              const dx = x2 - x1;
              const dy = y2 - y1;
              const lenSq = dx * dx + dy * dy;
              const t = Math.max(0, Math.min(1, ((m.x - x1) * dx + (m.y - y1) * dy) / lenSq));
              const cx = x1 + t * dx;
              const cy = y1 + t * dy;
              const distX = m.x - cx;
              const distY = m.y - cy;
              const dist = Math.hypot(distX, distY);
              const minDist = m.r + 6;
              if (dist < minDist && dist > 0.0001) {
                const nx = distX / dist;
                const ny = distY / dist;
                m.x += nx * (minDist - dist);
                m.y += ny * (minDist - dist);
                const dot = m.vx * nx + m.vy * ny;
                if (dot < 0) {
                  m.vx -= 1.75 * dot * nx;
                  m.vy -= 1.75 * dot * ny;
                }
                m.vx += -ny * bar.speed * 42;
                m.vy += nx * bar.speed * 42;
              }
            }

            if (m.y >= map.finishY) {
              m.y = map.finishY;
              m.vx = 0;
              m.vy = 0;
              m.finished = true;
              pbState.finishedOrder.push(m);
              m.finishRank = pbState.finishedOrder.length;
              updateRankPanel(true);
            }
          }

          for (let i = 0; i < marbles.length; i++) {
            const a = marbles[i];
            if (a.finished) continue;
            for (let j = i + 1; j < marbles.length; j++) {
              const b = marbles[j];
              if (b.finished) continue;
              const dx = b.x - a.x;
              const dy = b.y - a.y;
              const dist = Math.hypot(dx, dy);
              const minDist = a.r + b.r;
              if (dist < minDist && dist > 0.0001) {
                const nx = dx / dist;
                const ny = dy / dist;
                const overlap = (minDist - dist) * 0.5;
                a.x -= nx * overlap;
                a.y -= ny * overlap;
                b.x += nx * overlap;
                b.y += ny * overlap;

                const rvx = b.vx - a.vx;
                const rvy = b.vy - a.vy;
                const velAlongNormal = rvx * nx + rvy * ny;
                if (velAlongNormal < 0) {
                  const impulse = -0.88 * velAlongNormal;
                  a.vx -= impulse * nx;
                  a.vy -= impulse * ny;
                  b.vx += impulse * nx;
                  b.vy += impulse * ny;
                }
              }
            }
          }
        }

        const activeMarbles = marbles.filter(m => !m.finished);
        if (activeMarbles.length === 0 && marbles.length > 0 && pbState.running) {
          pbState.running = false;
          pbState.completed = true;
          setUiLocked(false);
          updateRankPanel(true);

          const mapLabel = mapSelect.options[mapSelect.selectedIndex]?.textContent || "핀볼";
          recordPbHistory(
            mapLabel,
            pbState.winMode,
            pbState.winRank,
            marbles.length,
            pbState.finishedOrder
          );
        }
      }

      function drawScene() {
        const map = pbState.map;
        const cw = mainCanvas.width;
        const ch = mainCanvas.height;

        const scale = Math.min(1.05, (cw - 24) / map.width);
        const offsetX = (cw - map.width * scale) / 2;

        const activeMarbles = pbState.marbles.filter(m => !m.finished);
        let focusY = map.finishY;
        if (activeMarbles.length > 0) {
          focusY = Math.max(...activeMarbles.map(m => m.y));
        }

        const visibleWorldH = ch / scale;
        const targetCamY = Math.max(0, Math.min(map.height - visibleWorldH, focusY - visibleWorldH * 0.52));
        pbState.cameraY += (targetCamY - pbState.cameraY) * 0.12;

        ctx.fillStyle = "#04060c";
        ctx.fillRect(0, 0, cw, ch);

        ctx.save();
        ctx.translate(offsetX, -pbState.cameraY * scale);
        ctx.scale(scale, scale);

        ctx.strokeStyle = "#1e293b";
        ctx.lineWidth = 6;
        ctx.beginPath();
        ctx.moveTo(map.wallLeft, 20);
        ctx.lineTo(map.wallLeft, map.finishY + 20);
        ctx.moveTo(map.wallRight, 20);
        ctx.lineTo(map.wallRight, map.finishY + 20);
        ctx.stroke();

        ctx.strokeStyle = "#475569";
        ctx.lineWidth = 7;
        ctx.lineCap = "round";
        for (const f of map.funnels) {
          ctx.beginPath();
          ctx.moveTo(f.x1, f.y1);
          ctx.lineTo(f.x2, f.y2);
          ctx.stroke();
        }

        ctx.fillStyle = "#64748b";
        for (const p of map.pegs) {
          ctx.beginPath();
          ctx.arc(p.x, p.y, p.r, 0, Math.PI * 2);
          ctx.fill();
        }

        for (const b of map.bumpers) {
          ctx.fillStyle = "#be123c";
          ctx.beginPath();
          ctx.arc(b.x, b.y, b.r, 0, Math.PI * 2);
          ctx.fill();
          ctx.strokeStyle = "#fda4af";
          ctx.lineWidth = 2.5;
          ctx.stroke();
        }

        for (const bar of map.bars) {
          const half = bar.len / 2;
          const cos = Math.cos(bar.angle);
          const sin = Math.sin(bar.angle);
          ctx.strokeStyle = "#38bdf8";
          ctx.lineWidth = 9;
          ctx.lineCap = "round";
          ctx.beginPath();
          ctx.moveTo(bar.cx - cos * half, bar.cy - sin * half);
          ctx.lineTo(bar.cx + cos * half, bar.cy + sin * half);
          ctx.stroke();
        }

        ctx.strokeStyle = "#facc15";
        ctx.lineWidth = 4;
        ctx.setLineDash([12, 8]);
        ctx.beginPath();
        ctx.moveTo(280, map.finishY);
        ctx.lineTo(520, map.finishY);
        ctx.stroke();
        ctx.setLineDash([]);

        ctx.fillStyle = "#facc15";
        ctx.font = "bold 14px sans-serif";
        ctx.textAlign = "center";
        ctx.fillText("GOAL", 400, map.finishY + 22);

        const winnerIds = getWinnerIds();
        for (const m of pbState.marbles) {
          const isWin = winnerIds.has(m.id);

          ctx.fillStyle = m.color;
          ctx.beginPath();
          ctx.arc(m.x, m.y, m.r, 0, Math.PI * 2);
          ctx.fill();

          ctx.strokeStyle = isWin ? "#facc15" : "#ffffff";
          ctx.lineWidth = isWin ? 3 : 1.5;
          ctx.stroke();

          ctx.font = "bold 12px sans-serif";
          ctx.textAlign = "center";
          ctx.fillStyle = "#ffffff";
          ctx.strokeStyle = "#020617";
          ctx.lineWidth = 3;
          ctx.strokeText(m.name, m.x, m.y - m.r - 5);
          ctx.fillText(m.name, m.x, m.y - m.r - 5);
        }

        ctx.restore();

        const mw = miniCanvas.width;
        const mh = miniCanvas.height;
        const mScaleX = mw / map.width;
        const mScaleY = mh / map.height;

        mctx.fillStyle = "#070b14";
        mctx.fillRect(0, 0, mw, mh);

        mctx.strokeStyle = "#1e293b";
        mctx.lineWidth = 2;
        mctx.strokeRect(map.wallLeft * mScaleX, 4, (map.wallRight - map.wallLeft) * mScaleX, mh - 8);

        mctx.strokeStyle = "#facc15";
        mctx.beginPath();
        mctx.moveTo(280 * mScaleX, map.finishY * mScaleY);
        mctx.lineTo(520 * mScaleX, map.finishY * mScaleY);
        mctx.stroke();

        for (const m of pbState.marbles) {
          mctx.fillStyle = m.color;
          mctx.beginPath();
          mctx.arc(m.x * mScaleX, m.y * mScaleY, 3.2, 0, Math.PI * 2);
          mctx.fill();
        }

        mctx.strokeStyle = "rgba(56, 189, 248, 0.65)";
        mctx.lineWidth = 1.5;
        mctx.strokeRect(
          2,
          pbState.cameraY * mScaleY,
          mw - 4,
          Math.min(mh, visibleWorldH * mScaleY)
        );
      }

      function loop() {
        if (pbState.running) {
          stepPhysics();
          updateRankPanel(false);
        }
        drawScene();
        pbState.rafId = requestAnimationFrame(loop);
      }

      namesInput.addEventListener("input", () => {
        pbState.rawText = namesInput.value;
        buildMarbles(false);
      });

      mapSelect.addEventListener("change", () => {
        pbState.mapType = mapSelect.value;
        pbState.map = createPinballMap(mapSelect.value);
        buildMarbles(false);
      });

      winModeSelect.addEventListener("change", () => {
        pbState.winMode = winModeSelect.value;
        winRankInput.style.display = winModeSelect.value === "custom" ? "inline-block" : "none";
        updateRankPanel(true);
      });

      winRankInput.addEventListener("input", () => {
        pbState.winRank = Math.max(1, parseInt(winRankInput.value || "1", 10));
        updateRankPanel(true);
      });

      shuffleBtn.addEventListener("click", () => {
        if (pbState.running) return;
        buildMarbles(true);
      });

      startBtn.addEventListener("click", () => {
        if (pbState.running) return;
        if (pbState.completed) {
          buildMarbles(false);
        }
        if (pbState.marbles.length === 0) return;

        for (const m of pbState.marbles) {
          m.vx = (Math.random() - 0.5) * 3.2;
          m.vy = 0.5 + Math.random() * 0.8;
        }
        pbState.running = true;
        pbState.completed = false;
        setUiLocked(true);
      });

      resetBtn.addEventListener("click", () => {
        pbState.running = false;
        pbState.completed = false;
        setUiLocked(false);
        pbState.map = createPinballMap(mapSelect.value);
        buildMarbles(false);
      });

      window.addEventListener("resize", resizeMainCanvas);

      buildMarbles(false);
      loop();
    }

    initDarkMode();

    window.addEventListener("beforeunload", () => {
      sendPresenceLeave();
    });

    (async () => {
      await fetchState(true);
      reconnectStream();
      setInterval(() => {
        if (!isUserEditingLocally()) {
          fetchState(false);
        }
      }, 15000);
    })();
  </script>
</body>
</html>
"""
