import copy
import hashlib
import hmac
import json
import os
import secrets
import threading
import time
import uuid
from typing import Any, Dict, List, Optional, Tuple

from fastapi import Body, FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse

APP_TITLE = "PUBG SKL"
EDIT_PIN = os.environ.get("EDIT_PIN", "tnals1004")
TOKEN_SECRET = os.environ.get("TOKEN_SECRET") or hashlib.sha256(f"{EDIT_PIN}:pubg-skl-memory-v1".encode("utf-8")).hexdigest()

CHANNELS: List[Dict[str, str]] = [
    {"id": "kill1", "label": "킬내기 1번방", "desc": "킬내기 1번방 (점수제 / 솔로·듀오·스쿼드)"},
    {"id": "kill2", "label": "킬내기 2번방", "desc": "킬내기 2번방 (점수제 / 솔로·듀오·스쿼드)"},
    {"id": "kill3", "label": "킬내기 3번방", "desc": "킬내기 3번방 (점수제 / 솔로·듀오·스쿼드)"},
    {"id": "mefun_ck2", "label": "킬내기 4번방", "desc": "킬내기 4번방 (점수제 / 솔로·듀오·스쿼드)"},
    {"id": "mefun_ck3", "label": "킬내기 5번방", "desc": "킬내기 5번방 (점수제 / 솔로·듀오·스쿼드)"},
    {"id": "mefun_ck4", "label": "킬내기 6번방", "desc": "킬내기 6번방 (점수제 / 솔로·듀오·스쿼드)"},
    {"id": "mefun_ck", "label": "메펀CK방", "desc": "메펀CK방 (솔로·듀오·스쿼드 / 불판·전광판)"},
]
CHANNEL_IDS = [c["id"] for c in CHANNELS]

MODES_META: List[Dict[str, Any]] = [
    {"key": "solo", "label": "솔로", "max_members": 4},
    {"key": "duo", "label": "듀오", "max_members": 4},
    {"key": "squad", "label": "스쿼드", "max_members": 4},
    {"key": "tiers", "label": "티어표", "max_members": 0},
    {"key": "pinball", "label": "팀추첨", "max_members": 0},
    {"key": "scoreboard", "label": "점수판", "max_members": 4},
]

TEAM_MODES_META: List[Dict[str, Any]] = [
    {"key": "solo", "label": "솔로"},
    {"key": "duo", "label": "듀오"},
    {"key": "squad", "label": "스쿼드"},
]

TIER_GROUPS: List[Dict[str, Any]] = [
    {"group": "0티어", "tiers": ["0티어"]},
    {"group": "1티어", "tiers": ["1티어 최상", "1티어 상", "1티어 중", "1티어 하"]},
    {"group": "2티어", "tiers": ["2티어 최상", "2티어 상", "2티어 중", "2티어 하"]},
    {"group": "3티어", "tiers": ["3티어 최상", "3티어 상", "3티어 중", "3티어 하"]},
    {"group": "4티어", "tiers": ["4티어 최상", "4티어 상", "4티어 중", "4티어 하"]},
    {"group": "씨앗", "tiers": ["씨앗"]},
]

TIERS: List[str] = [t for g in TIER_GROUPS for t in g["tiers"]]
MAX_ROUNDS = 50
PRESENCE_TTL_SEC = 25.0


def _default_tier_board() -> Dict[str, List[str]]:
    return {t: [] for t in TIERS}


def _default_team(idx: int) -> Dict[str, Any]:
    return {
        "name": f"TEAM {idx + 1}",
        "summary": "",
        "completed": False,
        "completed_summary": None,
        "members": [],
    }


def _default_mode_data(team_count: int = 2) -> Dict[str, Any]:
    count = max(2, min(10, int(team_count or 2)))
    return {
        "team_count": count,
        "teams": [_default_team(i) for i in range(10)],
    }


def _default_scoreboard_data() -> Dict[str, Any]:
    return {
        "active_team_mode": "solo",
        "view_style": "table",
        "show_team_pct": True,
        "show_personal_pct": False,
        "target_score": 300,
        "big_map_points": 8,
        "small_map_points": 5,
        "team_targets_by_mode": {"solo": {}, "duo": {}, "squad": {}},
        "team_bulpan_by_mode": {"solo": {}, "duo": {}, "squad": {}},
        "rounds_by_mode": {"solo": {}, "duo": {}, "squad": {}},
    }


def _default_team_lottery_data() -> Dict[str, Any]:
    return {
        "team_count": 4,
        "members_per_team": 4,
        "pool_raw": "",
        "teams": [],
        "history": [],
    }


def _default_quick_popup_data() -> Dict[str, Any]:
    return {
        "mode": "solo",
        "team_count": 2,
        "teams": [],
    }


def _default_channel_data() -> Dict[str, Any]:
    return {
        "modes": {
            "solo": _default_mode_data(2),
            "duo": _default_mode_data(2),
            "squad": _default_mode_data(2),
        },
        "scoreboard": _default_scoreboard_data(),
        "team_lottery": _default_team_lottery_data(),
        "quick_popup": _default_quick_popup_data(),
    }


def _normalize_channel_data(raw: Any) -> Dict[str, Any]:
    base = _default_channel_data()
    if not isinstance(raw, dict):
        return base

    raw_modes = raw.get("modes") if isinstance(raw.get("modes"), dict) else {}
    for m_key in ("solo", "duo", "squad"):
        m_raw = raw_modes.get(m_key) if isinstance(raw_modes.get(m_key), dict) else {}
        t_count = max(2, min(10, int(m_raw.get("team_count") or 2)))
        teams_raw = m_raw.get("teams") if isinstance(m_raw.get("teams"), list) else []
        teams_norm: List[Dict[str, Any]] = []
        for idx in range(10):
            t_item = teams_raw[idx] if idx < len(teams_raw) and isinstance(teams_raw[idx], dict) else {}
            members_raw = t_item.get("members") if isinstance(t_item.get("members"), list) else []
            members_norm: List[Dict[str, Any]] = []
            for s_idx, m_item in enumerate(members_raw[:8]):
                if not isinstance(m_item, dict):
                    continue
                members_norm.append({
                    "slot": int(m_item.get("slot") or (s_idx + 1)),
                    "name": str(m_item.get("name") or "").strip(),
                    "tier": str(m_item.get("tier") or "").strip(),
                    "penalty": float(m_item.get("penalty") or 0),
                    "handicap": float(m_item.get("handicap") or 0),
                    "personal_target": max(0.0, float(m_item.get("personal_target") or 0)),
                })
            teams_norm.append({
                "name": str(t_item.get("name") or f"TEAM {idx + 1}").strip() or f"TEAM {idx + 1}",
                "summary": str(t_item.get("summary") or ""),
                "completed": bool(t_item.get("completed", False)),
                "completed_summary": t_item.get("completed_summary") if isinstance(t_item.get("completed_summary"), dict) else None,
                "members": members_norm,
            })
        base["modes"][m_key] = {"team_count": t_count, "teams": teams_norm}

    sb_base = _default_scoreboard_data()
    sb_raw = raw.get("scoreboard") if isinstance(raw.get("scoreboard"), dict) else {}
    active_tm = sb_raw.get("active_team_mode")
    sb_base["active_team_mode"] = active_tm if active_tm in ("solo", "duo", "squad") else "solo"
    view_st = sb_raw.get("view_style")
    sb_base["view_style"] = view_st if view_st in ("table", "board") else "table"
    sb_base["show_team_pct"] = bool(sb_raw.get("show_team_pct", True))
    sb_base["show_personal_pct"] = bool(sb_raw.get("show_personal_pct", False))
    sb_base["target_score"] = max(1, min(999999, int(sb_raw.get("target_score") or 300)))
    sb_base["big_map_points"] = max(0, min(999, int(sb_raw.get("big_map_points") if sb_raw.get("big_map_points") is not None else 8)))
    sb_base["small_map_points"] = max(0, min(999, int(sb_raw.get("small_map_points") if sb_raw.get("small_map_points") is not None else 5)))

    for m_key in ("solo", "duo", "squad"):
        tt_raw = (sb_raw.get("team_targets_by_mode") or {}).get(m_key) if isinstance(sb_raw.get("team_targets_by_mode"), dict) else {}
        if isinstance(tt_raw, dict):
            sb_base["team_targets_by_mode"][m_key] = {
                k: max(1, min(999999, int(v)))
                for k, v in tt_raw.items()
                if str(v).strip() and not str(v).lstrip("-").isalpha()
            }
        bp_raw = (sb_raw.get("team_bulpan_by_mode") or {}).get(m_key) if isinstance(sb_raw.get("team_bulpan_by_mode"), dict) else {}
        if isinstance(bp_raw, dict):
            sb_base["team_bulpan_by_mode"][m_key] = {
                k: max(0, min(9999, int(v)))
                for k, v in bp_raw.items()
                if str(v).strip() and not str(v).lstrip("-").isalpha()
            }
        rm_raw = (sb_raw.get("rounds_by_mode") or {}).get(m_key) if isinstance(sb_raw.get("rounds_by_mode"), dict) else {}
        if isinstance(rm_raw, dict):
            norm_rounds: Dict[str, Any] = {}
            for t_key, t_rounds in rm_raw.items():
                if not isinstance(t_rounds, dict):
                    continue
                norm_t: Dict[str, Any] = {}
                for r_key, r_val in t_rounds.items():
                    if not isinstance(r_val, dict):
                        continue
                    norm_t[r_key] = {
                        "map_name": str(r_val.get("map_name") or ""),
                        "kills": list(r_val.get("kills")) if isinstance(r_val.get("kills"), list) else [],
                        "deaths": [bool(x) for x in r_val.get("deaths")] if isinstance(r_val.get("deaths"), list) else [],
                        "big_map": bool(r_val.get("big_map", False)),
                        "small_map": bool(r_val.get("small_map", False)),
                    }
                norm_rounds[t_key] = norm_t
            sb_base["rounds_by_mode"][m_key] = norm_rounds

    base["scoreboard"] = sb_base

    tl_raw = raw.get("team_lottery") if isinstance(raw.get("team_lottery"), dict) else {}
    base["team_lottery"] = {
        "team_count": max(1, min(10, int(tl_raw.get("team_count") or 4))),
        "members_per_team": max(1, min(10, int(tl_raw.get("members_per_team") or 4))),
        "pool_raw": str(tl_raw.get("pool_raw") or ""),
        "teams": list(tl_raw.get("teams")) if isinstance(tl_raw.get("teams"), list) else [],
        "history": list(tl_raw.get("history")) if isinstance(tl_raw.get("history"), list) else [],
    }

    qp_raw = raw.get("quick_popup") if isinstance(raw.get("quick_popup"), dict) else {}
    qp_mode = qp_raw.get("mode") if qp_raw.get("mode") in ("solo", "duo", "squad") else "solo"
    base["quick_popup"] = {
        "mode": qp_mode,
        "team_count": max(2, min(10, int(qp_raw.get("team_count") or 2))),
        "teams": list(qp_raw.get("teams")) if isinstance(qp_raw.get("teams"), list) else [],
    }

    return base


def _normalize_tier_board(raw: Any) -> Dict[str, List[str]]:
    board = _default_tier_board()
    if not isinstance(raw, dict):
        return board
    for t in TIERS:
        items = raw.get(t)
        if isinstance(items, list):
            seen = set()
            clean_list: List[str] = []
            for item in items:
                s = str(item or "").strip()
                if s and s not in seen:
                    seen.add(s)
                    clean_list.append(s)
            board[t] = clean_list
    return board


_LOCK = threading.RLock()
_VERSION = 1
_TIER_BOARD: Dict[str, List[str]] = _default_tier_board()
_CHANNELS_DATA: Dict[str, Dict[str, Any]] = {
    ch_id: _default_channel_data() for ch_id in CHANNEL_IDS
}
_PRESENCE: Dict[str, Dict[str, Any]] = {}
_SUBSCRIBERS: List[Tuple[str, List[Any]]] = []


def _issue_edit_token() -> str:
    nonce = secrets.token_hex(8)
    sig = hmac.new(TOKEN_SECRET.encode("utf-8"), nonce.encode("utf-8"), hashlib.sha256).hexdigest()
    return f"{nonce}.{sig}"


def _verify_edit_token(token: Optional[str]) -> bool:
    if not token or not isinstance(token, str) or "." not in token:
        return False
    nonce, sig = token.split(".", 1)
    if not nonce or not sig:
        return False
    expected = hmac.new(TOKEN_SECRET.encode("utf-8"), nonce.encode("utf-8"), hashlib.sha256).hexdigest()
    return hmac.compare_digest(sig, expected)


def _cleanup_presence_locked(now: Optional[float] = None) -> None:
    cur = now if now is not None else time.time()
    expired = [cid for cid, info in _PRESENCE.items() if (cur - float(info.get("last_seen") or 0)) > PRESENCE_TTL_SEC]
    for cid in expired:
        del _PRESENCE[cid]


def _get_viewer_counts_locked(now: Optional[float] = None) -> Dict[str, int]:
    _cleanup_presence_locked(now)
    counts = {ch_id: 0 for ch_id in CHANNEL_IDS}
    for info in _PRESENCE.values():
        if info.get("active") and info.get("channel_id") in counts:
            counts[info["channel_id"]] += 1
    return counts


def _get_channels_meta_locked() -> List[Dict[str, Any]]:
    counts = _get_viewer_counts_locked()
    out: List[Dict[str, Any]] = []
    for ch in CHANNELS:
        item = dict(ch)
        item["viewer_count"] = counts.get(ch["id"], 0)
        out.append(item)
    return out


def _build_state_payload_locked(channel_id: str, can_full_edit: bool) -> Dict[str, Any]:
    ch_key = channel_id if channel_id in _CHANNELS_DATA else CHANNEL_IDS[0]
    ch_data = copy.deepcopy(_CHANNELS_DATA[ch_key])
    tier_copy = copy.deepcopy(_TIER_BOARD)
    ch_data["tier_board"] = tier_copy
    return {
        "app_title": APP_TITLE,
        "channel_id": ch_key,
        "version": _VERSION,
        "full_edit": bool(can_full_edit),
        "logged_in": bool(can_full_edit),
        "channels_meta": _get_channels_meta_locked(),
        "modes_meta": MODES_META,
        "team_modes_meta": TEAM_MODES_META,
        "tier_groups": TIER_GROUPS,
        "tiers": TIERS,
        "max_rounds": MAX_ROUNDS,
        "tier_board": tier_copy,
        "data": ch_data,
    }


def _broadcast_state_locked(target_channel: Optional[str] = None) -> None:
    global _VERSION
    _VERSION += 1
    alive_subs: List[Tuple[str, List[Any]]] = []
    for ch_filter, queue_list in _SUBSCRIBERS:
        if queue_list and isinstance(queue_list[0], list):
            if target_channel is None or ch_filter == target_channel:
                payload = _build_state_payload_locked(ch_filter, can_full_edit=False)
                queue_list[0].append(json.dumps(payload, ensure_ascii=False))
            alive_subs.append((ch_filter, queue_list))
    _SUBSCRIBERS[:] = alive_subs


def _apply_patch_locked(ch_key: str, op: str, data: Dict[str, Any], can_full_edit: bool) -> None:
    ch_data = _CHANNELS_DATA[ch_key]
    sb = ch_data["scoreboard"]
    modes = ch_data["modes"]

    if op == "sb_meta":
        if "active_team_mode" in data and data["active_team_mode"] in ("solo", "duo", "squad"):
            sb["active_team_mode"] = data["active_team_mode"]
        if "view_style" in data and data["view_style"] in ("table", "board"):
            sb["view_style"] = data["view_style"]
        if "show_team_pct" in data:
            sb["show_team_pct"] = bool(data["show_team_pct"])
        if "show_personal_pct" in data:
            sb["show_personal_pct"] = bool(data["show_personal_pct"])
        if "target_score" in data:
            sb["target_score"] = max(1, min(999999, int(data["target_score"] or 300)))
        if "big_map_points" in data:
            sb["big_map_points"] = max(0, min(999, int(data["big_map_points"] if data["big_map_points"] is not None else 8)))
        if "small_map_points" in data:
            sb["small_map_points"] = max(0, min(999, int(data["small_map_points"] if data["small_map_points"] is not None else 5)))
        return

    if op == "sb_team_target":
        m_key = data.get("mode") if data.get("mode") in ("solo", "duo", "squad") else sb["active_team_mode"]
        t_idx = max(0, min(9, int(data.get("t_idx") or 0)))
        val = max(1, min(999999, int(data.get("value") or sb["target_score"] or 300)))
        sb["team_targets_by_mode"].setdefault(m_key, {})[f"t{t_idx}"] = val
        return

    if op == "sb_team_bulpan":
        m_key = data.get("mode") if data.get("mode") in ("solo", "duo", "squad") else sb["active_team_mode"]
        t_idx = max(0, min(9, int(data.get("t_idx") or 0)))
        val = max(0, min(9999, int(data.get("value") or 0)))
        sb["team_bulpan_by_mode"].setdefault(m_key, {})[f"t{t_idx}"] = val
        return

    def _get_round_entry(m_k: str, t_i: int, r_n: int) -> Dict[str, Any]:
        t_map = sb["rounds_by_mode"].setdefault(m_k, {}).setdefault(f"t{t_i}", {})
        r_key = f"r{r_n}"
        if r_key not in t_map or not isinstance(t_map[r_key], dict):
            t_map[r_key] = {"map_name": "", "kills": [], "deaths": [], "big_map": False, "small_map": False}
        entry = t_map[r_key]
        if not isinstance(entry.get("kills"), list):
            entry["kills"] = []
        if not isinstance(entry.get("deaths"), list):
            entry["deaths"] = []
        entry["map_name"] = str(entry.get("map_name") or "")
        entry["big_map"] = bool(entry.get("big_map", False))
        entry["small_map"] = bool(entry.get("small_map", False))
        return entry

    if op == "sb_map_name":
        m_key = data.get("mode") if data.get("mode") in ("solo", "duo", "squad") else sb["active_team_mode"]
        t_idx = max(0, min(9, int(data.get("t_idx") or 0)))
        r_num = max(1, min(MAX_ROUNDS, int(data.get("r_num") or 1)))
        entry = _get_round_entry(m_key, t_idx, r_num)
        entry["map_name"] = str(data.get("value") or "").strip()
        return

    if op == "sb_kill":
        m_key = data.get("mode") if data.get("mode") in ("solo", "duo", "squad") else sb["active_team_mode"]
        t_idx = max(0, min(9, int(data.get("t_idx") or 0)))
        r_num = max(1, min(MAX_ROUNDS, int(data.get("r_num") or 1)))
        s_idx = max(0, min(7, int(data.get("s_idx") or 0)))
        entry = _get_round_entry(m_key, t_idx, r_num)
        while len(entry["kills"]) <= s_idx:
            entry["kills"].append("")
        raw_v = data.get("value")
        entry["kills"][s_idx] = "" if raw_v is None or str(raw_v).strip() == "" else float(raw_v)
        return

    if op == "sb_death":
        m_key = data.get("mode") if data.get("mode") in ("solo", "duo", "squad") else sb["active_team_mode"]
        t_idx = max(0, min(9, int(data.get("t_idx") or 0)))
        r_num = max(1, min(MAX_ROUNDS, int(data.get("r_num") or 1)))
        s_idx = max(0, min(7, int(data.get("s_idx") or 0)))
        entry = _get_round_entry(m_key, t_idx, r_num)
        while len(entry["deaths"]) <= s_idx:
            entry["deaths"].append(False)
        entry["deaths"][s_idx] = bool(data.get("checked", False))
        return

    if op == "sb_map":
        m_key = data.get("mode") if data.get("mode") in ("solo", "duo", "squad") else sb["active_team_mode"]
        t_idx = max(0, min(9, int(data.get("t_idx") or 0)))
        r_num = max(1, min(MAX_ROUNDS, int(data.get("r_num") or 1)))
        field = data.get("field")
        if field in ("big_map", "small_map"):
            entry = _get_round_entry(m_key, t_idx, r_num)
            entry[field] = bool(data.get("checked", False))
        return

    if op == "sb_reset_team":
        if not can_full_edit:
            raise HTTPException(status_code=403, detail="로그인이 필요합니다.")
        m_key = data.get("mode") if data.get("mode") in ("solo", "duo", "squad") else sb["active_team_mode"]
        t_idx = max(0, min(9, int(data.get("t_idx") or 0)))
        sb["rounds_by_mode"].setdefault(m_key, {})[f"t{t_idx}"] = {}
        sb["team_bulpan_by_mode"].setdefault(m_key, {})[f"t{t_idx}"] = 0
        return

    if op == "team_lottery_sync":
        tl = ch_data["team_lottery"]
        if "team_count" in data:
            tl["team_count"] = max(1, min(10, int(data["team_count"] or 4)))
        if "members_per_team" in data:
            tl["members_per_team"] = max(1, min(10, int(data["members_per_team"] or 4)))
        if "pool_raw" in data:
            tl["pool_raw"] = str(data["pool_raw"] or "")
        if "teams" in data and isinstance(data["teams"], list):
            tl["teams"] = copy.deepcopy(data["teams"])
        if "history" in data and isinstance(data["history"], list):
            tl["history"] = copy.deepcopy(data["history"])
        return

    if op == "quick_popup_sync":
        if not can_full_edit:
            raise HTTPException(status_code=403, detail="로그인이 필요합니다.")
        qp = ch_data["quick_popup"]
        if "mode" in data and data["mode"] in ("solo", "duo", "squad"):
            qp["mode"] = data["mode"]
        if "team_count" in data:
            qp["team_count"] = max(2, min(10, int(data["team_count"] or 2)))
        if "teams" in data and isinstance(data["teams"], list):
            qp["teams"] = copy.deepcopy(data["teams"])
        return

    if not can_full_edit:
        raise HTTPException(status_code=403, detail="로그인이 필요합니다.")

    if op == "mode_team_count":
        m_key = data.get("mode")
        if m_key in modes:
            modes[m_key]["team_count"] = max(2, min(10, int(data.get("team_count") or 2)))
        return

    if op == "mode_team_name":
        m_key = data.get("mode")
        t_idx = max(0, min(9, int(data.get("t_idx") or 0)))
        if m_key in modes:
            teams = modes[m_key]["teams"]
            while len(teams) <= t_idx:
                teams.append(_default_team(len(teams)))
            teams[t_idx]["name"] = str(data.get("name") or f"TEAM {t_idx + 1}").strip() or f"TEAM {t_idx + 1}"
        return

    if op == "mode_member_field":
        m_key = data.get("mode")
        t_idx = max(0, min(9, int(data.get("t_idx") or 0)))
        s_idx = max(0, min(7, int(data.get("s_idx") or 0)))
        field = data.get("field")
        val = data.get("value")
        if m_key in modes and field in ("name", "tier", "penalty", "handicap", "personal_target"):
            teams = modes[m_key]["teams"]
            while len(teams) <= t_idx:
                teams.append(_default_team(len(teams)))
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
            m_obj = members[s_idx]
            m_obj["slot"] = s_idx + 1
            if field == "name":
                m_obj["name"] = str(val or "").strip()
            elif field == "tier":
                m_obj["tier"] = str(val or "").strip()
            elif field == "personal_target":
                m_obj["personal_target"] = max(0.0, float(val or 0))
            else:
                m_obj[field] = float(val or 0)
        return

    if op == "mode_team_complete":
        m_key = data.get("mode")
        t_idx = max(0, min(9, int(data.get("t_idx") or 0)))
        if m_key in modes:
            teams = modes[m_key]["teams"]
            while len(teams) <= t_idx:
                teams.append(_default_team(len(teams)))
            completed = bool(data.get("completed", False))
            teams[t_idx]["completed"] = completed
            teams[t_idx]["completed_summary"] = copy.deepcopy(data.get("completed_summary")) if completed and isinstance(data.get("completed_summary"), dict) else None
            if completed and data.get("target_score") is not None:
                sb["team_targets_by_mode"].setdefault(m_key, {})[f"t{t_idx}"] = max(1, min(999999, int(data["target_score"])))
        return

    if op == "tier_add_player":
        tier = str(data.get("tier") or "").strip()
        name = str(data.get("name") or "").strip()
        if tier in _TIER_BOARD and name:
            for t_name in TIERS:
                _TIER_BOARD[t_name] = [n for n in _TIER_BOARD[t_name] if n != name]
            _TIER_BOARD[tier].append(name)
        return

    if op == "tier_remove_player":
        tier = str(data.get("tier") or "").strip()
        name = str(data.get("name") or "").strip()
        if tier in _TIER_BOARD and name:
            _TIER_BOARD[tier] = [n for n in _TIER_BOARD[tier] if n != name]
        return


app = FastAPI(title=APP_TITLE)


@app.post("/api/auth/unlock")
async def api_auth_unlock(payload: Dict[str, Any] = Body(...)):
    pin = str((payload or {}).get("pin") or "")
    if not hmac.compare_digest(pin, EDIT_PIN):
        raise HTTPException(status_code=401, detail="비밀번호가 일치하지 않습니다.")
    return {"ok": True, "edit_token": _issue_edit_token()}


@app.post("/api/presence")
async def api_presence(payload: Dict[str, Any] = Body(...)):
    body = payload or {}
    client_id = str(body.get("client_id") or "").strip()
    if not client_id:
        return JSONResponse({"ok": True, "viewer_counts": {ch_id: 0 for ch_id in CHANNEL_IDS}})
    ch_id = str(body.get("channel_id") or CHANNEL_IDS[0])
    if ch_id not in CHANNEL_IDS:
        ch_id = CHANNEL_IDS[0]
    active = bool(body.get("active", True))
    now = time.time()
    with _LOCK:
        if active:
            _PRESENCE[client_id] = {"channel_id": ch_id, "active": True, "last_seen": now}
        else:
            _PRESENCE.pop(client_id, None)
        counts = _get_viewer_counts_locked(now)
    return {"ok": True, "viewer_counts": counts}


@app.get("/api/state")
async def api_state(
    channel: str = Query(default=CHANNEL_IDS[0]),
    client_id: Optional[str] = Query(default=None),
    in_lobby: int = Query(default=0),
    x_edit_token: Optional[str] = Header(default=None),
):
    ch_key = channel if channel in CHANNEL_IDS else CHANNEL_IDS[0]
    can_full = _verify_edit_token(x_edit_token)
    now = time.time()
    with _LOCK:
        if client_id:
            if not in_lobby:
                _PRESENCE[client_id] = {"channel_id": ch_key, "active": True, "last_seen": now}
            else:
                _PRESENCE.pop(client_id, None)
        return _build_state_payload_locked(ch_key, can_full_edit=can_full)


@app.post("/api/patch")
async def api_patch(
    channel: str = Query(default=CHANNEL_IDS[0]),
    payload: Dict[str, Any] = Body(...),
    x_edit_token: Optional[str] = Header(default=None),
):
    ch_key = channel if channel in CHANNEL_IDS else CHANNEL_IDS[0]
    can_full = _verify_edit_token(x_edit_token)
    body = payload or {}
    op = str(body.get("op") or "").strip()
    data = body.get("data") if isinstance(body.get("data"), dict) else {}
    if not op:
        raise HTTPException(status_code=400, detail="op가 누락되었습니다.")

    with _LOCK:
        _apply_patch_locked(ch_key, op, data, can_full_edit=can_full)
        _broadcast_state_locked(target_channel=None if op.startswith("tier_") else ch_key)
        return _build_state_payload_locked(ch_key, can_full_edit=can_full)


@app.post("/api/tier-board/reset")
async def api_tier_board_reset(
    channel: str = Query(default=CHANNEL_IDS[0]),
    x_edit_token: Optional[str] = Header(default=None),
):
    if not _verify_edit_token(x_edit_token):
        raise HTTPException(status_code=403, detail="로그인이 필요합니다.")
    ch_key = channel if channel in CHANNEL_IDS else CHANNEL_IDS[0]
    with _LOCK:
        global _TIER_BOARD
        _TIER_BOARD = _default_tier_board()
        _broadcast_state_locked(target_channel=None)
        return {
            "ok": True,
            "version": _VERSION,
            "tier_board": copy.deepcopy(_TIER_BOARD),
        }


@app.post("/api/scoreboard/reset")
async def api_scoreboard_reset(
    channel: str = Query(default=CHANNEL_IDS[0]),
    x_edit_token: Optional[str] = Header(default=None),
):
    if not _verify_edit_token(x_edit_token):
        raise HTTPException(status_code=403, detail="로그인이 필요합니다.")
    ch_key = channel if channel in CHANNEL_IDS else CHANNEL_IDS[0]
    with _LOCK:
        _CHANNELS_DATA[ch_key]["scoreboard"] = _default_scoreboard_data()
        _broadcast_state_locked(target_channel=ch_key)
        return {
            "ok": True,
            "version": _VERSION,
            "data": copy.deepcopy(_CHANNELS_DATA[ch_key]),
        }


@app.post("/api/modes/{mode_key}/reset")
async def api_mode_reset(
    mode_key: str,
    channel: str = Query(default=CHANNEL_IDS[0]),
    x_edit_token: Optional[str] = Header(default=None),
):
    if not _verify_edit_token(x_edit_token):
        raise HTTPException(status_code=403, detail="로그인이 필요합니다.")
    if mode_key not in ("solo", "duo", "squad"):
        raise HTTPException(status_code=400, detail="지원하지 않는 모드입니다.")
    ch_key = channel if channel in CHANNEL_IDS else CHANNEL_IDS[0]
    with _LOCK:
        _CHANNELS_DATA[ch_key]["modes"][mode_key] = _default_mode_data(2)
        _broadcast_state_locked(target_channel=ch_key)
        return {
            "ok": True,
            "version": _VERSION,
            "data": copy.deepcopy(_CHANNELS_DATA[ch_key]),
        }


@app.get("/api/stream")
async def api_stream(
    request: Request,
    channel: str = Query(default=CHANNEL_IDS[0]),
    client_id: Optional[str] = Query(default=None),
    in_lobby: int = Query(default=0),
    edit_token: Optional[str] = Query(default=None),
):
    ch_key = channel if channel in CHANNEL_IDS else CHANNEL_IDS[0]
    cid = client_id or f"sse-{uuid.uuid4().hex[:10]}"
    msg_box: List[str] = []
    sub_holder = [msg_box]

    with _LOCK:
        if not in_lobby:
            _PRESENCE[cid] = {"channel_id": ch_key, "active": True, "last_seen": time.time()}
        _SUBSCRIBERS.append((ch_key, sub_holder))
        initial_payload = _build_state_payload_locked(ch_key, can_full_edit=_verify_edit_token(edit_token))

    async def event_generator():
        yield f"data: {json.dumps(initial_payload, ensure_ascii=False)}\n\n"
        last_ping = time.time()
        try:
            while True:
                if await request.is_disconnected():
                    break
                outgoing: List[str] = []
                with _LOCK:
                    if cid in _PRESENCE and not in_lobby:
                        _PRESENCE[cid]["last_seen"] = time.time()
                    if msg_box:
                        outgoing = list(msg_box)
                        msg_box.clear()
                for raw_msg in outgoing:
                    yield f"data: {raw_msg}\n\n"
                now = time.time()
                if now - last_ping >= 15.0:
                    last_ping = now
                    yield ": keepalive\n\n"
                await asyncio_sleep_safe(0.25)
        finally:
            with _LOCK:
                _SUBSCRIBERS[:] = [(cf, qh) for (cf, qh) in _SUBSCRIBERS if qh is not sub_holder]

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


async def asyncio_sleep_safe(delay: float) -> None:
    import asyncio
    await asyncio.sleep(delay)
@app.get("/", response_class=HTMLResponse)
async def index():
    return """<!DOCTYPE html>
<html lang="ko">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>PUBG SKL</title>
  <style>
    :root {
      --bg-page: #eef2f7;
      --bg-card: #ffffff;
      --bg-subtle: #f8fafc;
      --bg-muted: #f1f5f9;
      --bg-accent-soft: #eff6ff;
      --bg-accent-soft-2: #e0f2fe;
      --bg-hover: #f8fafc;
      --bg-summary: #f8fafc;
      --text-main: #0f172a;
      --text-strong: #111827;
      --text-muted: #64748b;
      --text-subtle: #475569;
      --border-color: #dbe3ee;
      --border-strong: #cbd5e1;
      --border-soft: #e2e8f0;
      --primary: #2563eb;
      --primary-hover: #1d4ed8;
      --primary-text: #ffffff;
      --danger: #dc2626;
      --danger-hover: #b91c1c;
      --accent-teal: #0f766e;
      --accent-teal-bg: #f0fdfa;
      --accent-teal-border: #99f6e4;
      --badge-bg: #1e293b;
      --badge-text: #ffffff;
      --lock-locked-bg: #fef3c7;
      --lock-locked-text: #92400e;
      --lock-unlocked-bg: #dcfce7;
      --lock-unlocked-text: #166534;
      --table-head-bg: #1e293b;
      --table-head-text: #f8fafc;
      --table-row-even: #f8fafc;
      --table-row-hover: #eff6ff;
      --input-bg: #ffffff;
      --input-disabled-bg: #f1f5f9;
      --shadow-sm: 0 1px 2px rgba(15, 23, 42, 0.04);
    }

    body.dark {
      --bg-page: #0b101b;
      --bg-card: #131b2e;
      --bg-subtle: #182238;
      --bg-muted: #1e293b;
      --bg-accent-soft: #172554;
      --bg-accent-soft-2: #0c4a6e;
      --bg-hover: #1e293b;
      --bg-summary: #172036;
      --text-main: #e2e8f0;
      --text-strong: #f8fafc;
      --text-muted: #94a3b8;
      --text-subtle: #cbd5e1;
      --border-color: #26334d;
      --border-strong: #334155;
      --border-soft: #1e293b;
      --primary: #3b82f6;
      --primary-hover: #2563eb;
      --primary-text: #ffffff;
      --danger: #ef4444;
      --danger-hover: #dc2626;
      --accent-teal: #2dd4bf;
      --accent-teal-bg: #0f292e;
      --accent-teal-border: #115e59;
      --badge-bg: #0f172a;
      --badge-text: #f8fafc;
      --lock-locked-bg: #451a03;
      --lock-locked-text: #fcd34d;
      --lock-unlocked-bg: #052e16;
      --lock-unlocked-text: #86efac;
      --table-head-bg: #0f172a;
      --table-head-text: #f1f5f9;
      --table-row-even: #162035;
      --table-row-hover: #1e3a5f;
      --input-bg: #0f172a;
      --input-disabled-bg: #1e293b;
      --shadow-sm: 0 1px 2px rgba(0, 0, 0, 0.35);
    }

    * { box-sizing: border-box; }

    body {
      margin: 0;
      font-family: 'Malgun Gothic', '맑은 고딕', -apple-system, BlinkMacSystemFont, sans-serif;
      background: var(--bg-page);
      color: var(--text-main);
      transition: background 0.16s ease, color 0.16s ease;
    }

    .app-shell {
      max-width: 1440px;
      margin: 0 auto;
      padding: 12px 16px 32px;
    }

    body.mode-scoreboard .app-shell {
      max-width: none;
      width: 100%;
      padding: 8px 10px 24px;
    }

    .top-bar {
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: center;
      gap: 10px;
      background: var(--bg-card);
      border: 1px solid var(--border-color);
      border-radius: 10px;
      padding: 10px 14px;
      margin-bottom: 10px;
      box-shadow: var(--shadow-sm);
    }

    .brand-area {
      display: flex;
      align-items: center;
      gap: 8px;
      flex-wrap: wrap;
    }

    .brand-title {
      font-size: 18px;
      font-weight: 800;
      margin: 0;
      letter-spacing: -0.3px;
      color: var(--text-strong);
    }

    .channel-pill {
      display: inline-flex;
      align-items: center;
      padding: 3px 9px;
      border-radius: 999px;
      font-size: 11px;
      font-weight: 800;
      background: var(--bg-accent-soft);
      color: var(--primary);
      border: 1px solid var(--border-strong);
    }

    .top-actions {
      display: flex;
      align-items: center;
      gap: 8px;
      flex-wrap: wrap;
    }

    .save-status {
      font-size: 12px;
      color: var(--text-muted);
      font-weight: 600;
    }

    .theme-toggle-label {
      display: inline-flex;
      align-items: center;
      gap: 5px;
      font-size: 12px;
      font-weight: 700;
      color: var(--text-subtle);
      background: var(--bg-subtle);
      border: 1px solid var(--border-strong);
      border-radius: 6px;
      padding: 5px 9px;
      cursor: pointer;
      user-select: none;
    }

    .theme-toggle-label input {
      margin: 0;
      cursor: pointer;
    }

    .lock-badge {
      display: inline-flex;
      align-items: center;
      gap: 4px;
      font-size: 12px;
      font-weight: 700;
      padding: 4px 9px;
      border-radius: 999px;
    }

    .lock-badge.locked {
      background: var(--lock-locked-bg);
      color: var(--lock-locked-text);
    }

    .lock-badge.unlocked {
      background: var(--lock-unlocked-bg);
      color: var(--lock-unlocked-text);
    }

    button, input, select, textarea {
      font-family: inherit;
    }

    button {
      border: 1px solid var(--border-strong);
      background: var(--bg-card);
      color: var(--text-main);
      border-radius: 6px;
      padding: 6px 11px;
      font-size: 12px;
      font-weight: 700;
      cursor: pointer;
      transition: all 0.14s ease;
    }

    button:hover:not(:disabled) {
      background: var(--bg-hover);
    }

    button:disabled {
      opacity: 0.45;
      cursor: not-allowed;
    }

    button.primary {
      background: var(--primary);
      border-color: var(--primary);
      color: var(--primary-text);
    }

    button.primary:hover:not(:disabled) {
      background: var(--primary-hover);
    }

    button.danger {
      background: var(--bg-card);
      border-color: #fca5a5;
      color: var(--danger);
    }

    button.danger:hover:not(:disabled) {
      background: #fef2f2;
    }

    body.dark button.danger:hover:not(:disabled) {
      background: #3b1219;
    }

    input[type="password"], input[type="text"], input[type="number"], select, textarea {
      border: 1px solid var(--border-strong);
      background: var(--input-bg);
      color: var(--text-main);
      border-radius: 6px;
      padding: 5px 8px;
      font-size: 12px;
    }

    input:disabled, select:disabled, textarea:disabled {
      background: var(--input-disabled-bg);
      color: var(--text-muted);
    }

    .mode-tabs {
      display: flex;
      gap: 6px;
      margin-bottom: 10px;
      flex-wrap: wrap;
    }

    .tab-btn {
      padding: 8px 14px;
      font-size: 13px;
      font-weight: 800;
      border-radius: 8px;
      background: var(--bg-card);
      border: 1px solid var(--border-color);
      color: var(--text-subtle);
    }

    .tab-btn.active {
      background: var(--primary);
      border-color: var(--primary);
      color: var(--primary-text);
    }

    .submode-pills {
      display: inline-flex;
      gap: 4px;
      background: var(--bg-muted);
      padding: 3px;
      border-radius: 8px;
      border: 1px solid var(--border-color);
    }

    .pill-btn {
      border: none;
      background: transparent;
      color: var(--text-subtle);
      padding: 5px 10px;
      border-radius: 6px;
      font-size: 12px;
      font-weight: 800;
    }

    .pill-btn.active {
      background: var(--bg-card);
      color: var(--primary);
      box-shadow: var(--shadow-sm);
    }

    .card {
      background: var(--bg-card);
      border: 1px solid var(--border-color);
      border-radius: 10px;
      padding: 12px 14px;
      margin-bottom: 10px;
      box-shadow: var(--shadow-sm);
    }

    .card.is-completed-team {
      border-color: #16a34a;
      box-shadow: 0 0 0 1px rgba(22, 163, 74, 0.25);
    }

    .settings-row {
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: center;
      gap: 10px;
    }

    .settings-left, .settings-right {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 8px;
    }

    .info-text {
      font-size: 12px;
      color: var(--text-muted);
    }

    .target-inline {
      display: inline-flex;
      align-items: center;
      gap: 4px;
      font-size: 12px;
      font-weight: 700;
      color: var(--text-subtle);
      background: var(--bg-subtle);
      border: 1px solid var(--border-strong);
      border-radius: 6px;
      padding: 3px 7px;
    }

    .target-inline input {
      width: 66px;
      padding: 2px 5px;
      font-size: 12px;
      font-weight: 800;
      text-align: right;
    }

    .target-inline input.pts-input {
      width: 48px;
    }

    .pct-opt-group {
      display: inline-flex;
      align-items: center;
      gap: 6px;
      background: var(--bg-subtle);
      border: 1px solid var(--border-strong);
      border-radius: 6px;
      padding: 3px 8px;
      font-size: 11px;
      font-weight: 800;
      color: var(--text-subtle);
    }

    .pct-chk-label {
      display: inline-flex;
      align-items: center;
      gap: 3px;
      cursor: pointer;
      user-select: none;
    }

    .pct-chk-label input {
      margin: 0;
      cursor: pointer;
    }

    .team-target-inline {
      display: inline-flex;
      align-items: center;
      gap: 4px;
      font-size: 11px;
      font-weight: 800;
      color: var(--text-subtle);
      background: var(--bg-subtle);
      border: 1px solid var(--border-strong);
      border-radius: 6px;
      padding: 2px 6px;
    }

    .team-target-inline input.target-input {
      width: 62px;
      padding: 2px 5px;
      font-size: 11px;
      font-weight: 800;
      text-align: right;
    }

    .team-target-inline input.bulpan-input {
      width: 48px;
      padding: 2px 5px;
      font-size: 11px;
      font-weight: 800;
      text-align: right;
    }

    .mini-reset-btn {
      padding: 3px 7px;
      font-size: 11px;
      font-weight: 800;
      border-radius: 5px;
    }

    .lobby-grid {
      display: grid;
      grid-template-columns: repeat(auto-fill, minmax(280px, 1fr));
      gap: 10px;
      margin-top: 8px;
    }

    .lobby-card {
      background: var(--bg-subtle);
      border: 1px solid var(--border-color);
      border-radius: 10px;
      padding: 14px;
      display: flex;
      flex-direction: column;
      gap: 6px;
      cursor: pointer;
      transition: all 0.14s ease;
    }

    .lobby-card:hover {
      border-color: var(--primary);
      background: var(--bg-hover);
      transform: translateY(-1px);
    }

    .lobby-card-top {
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 8px;
    }

    .lobby-card-title {
      font-size: 15px;
      font-weight: 800;
      color: var(--text-strong);
    }

    .lobby-card-desc {
      font-size: 12px;
      color: var(--text-subtle);
    }

    .team-header {
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: center;
      gap: 8px;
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
      background: var(--badge-bg);
      color: var(--badge-text);
      font-size: 12px;
      font-weight: 800;
      padding: 4px 9px;
      border-radius: 6px;
    }

    .done-pill {
      background: #dcfce7;
      color: #166534;
      border: 1px solid #86efac;
      font-size: 11px;
      font-weight: 800;
      padding: 2px 7px;
      border-radius: 999px;
    }

    body.dark .done-pill {
      background: #052e16;
      color: #86efac;
      border-color: #166534;
    }

    .team-right {
      display: flex;
      align-items: center;
      gap: 8px;
      flex-wrap: wrap;
    }

    .summary-text {
      font-size: 12px;
      font-weight: 700;
      color: var(--accent-teal);
      background: var(--accent-teal-bg);
      border: 1px solid var(--accent-teal-border);
      padding: 4px 9px;
      border-radius: 6px;
    }

    .complete-btn.is-done {
      background: #16a34a;
      border-color: #16a34a;
      color: #ffffff;
    }

    .member-row {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 6px;
      padding: 6px 8px;
      border-radius: 8px;
      background: var(--bg-subtle);
      border: 1px solid var(--border-soft);
      margin-bottom: 6px;
    }

    .member-row:last-child {
      margin-bottom: 0;
    }

    .slot-label {
      font-size: 12px;
      font-weight: 800;
      color: var(--text-muted);
      min-width: 24px;
    }

    .member-name {
      width: 140px;
      font-weight: 700;
    }

    .field-label {
      font-size: 11px;
      font-weight: 700;
      color: var(--text-subtle);
    }

    .stat-num-input {
      width: 64px;
      text-align: right;
      font-weight: 700;
    }

    .tier-groups-wrap {
      display: grid;
      grid-template-columns: repeat(3, minmax(0, 1fr));
      gap: 10px;
      align-items: start;
    }

    @media (max-width: 1180px) {
      .tier-groups-wrap {
        grid-template-columns: repeat(2, minmax(0, 1fr));
      }
    }

    @media (max-width: 720px) {
      .tier-groups-wrap {
        grid-template-columns: 1fr;
      }
    }

    .tier-group-card {
      background: var(--bg-card);
      border: 1px solid var(--border-color);
      border-radius: 10px;
      padding: 9px;
      box-shadow: var(--shadow-sm);
    }

    .tier-group-banner {
      display: flex;
      justify-content: space-between;
      align-items: center;
      background: var(--badge-bg);
      color: var(--badge-text);
      font-size: 12px;
      font-weight: 800;
      padding: 5px 9px;
      border-radius: 7px;
      margin-bottom: 8px;
    }

    .tier-group-count {
      font-size: 11px;
      opacity: 0.85;
    }

    .subtier-cols {
      display: grid;
      gap: 6px;
    }

    .subtier-cols.cols-4 {
      grid-template-columns: repeat(4, minmax(0, 1fr));
    }

    .subtier-cols.cols-1 {
      grid-template-columns: 1fr;
    }

    .subtier-col {
      background: var(--bg-subtle);
      border: 1px solid var(--border-soft);
      border-radius: 7px;
      padding: 5px;
      display: flex;
      flex-direction: column;
      min-height: 110px;
    }

    .subtier-col-header {
      font-size: 10.5px;
      font-weight: 800;
      color: var(--text-subtle);
      text-align: center;
      padding-bottom: 4px;
      margin-bottom: 5px;
      border-bottom: 1px solid var(--border-color);
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
    }

    .subtier-vertical-list {
      display: flex;
      flex-direction: column;
      gap: 4px;
      flex: 1;
    }

    .vertical-member-item {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 2px;
      background: var(--bg-accent-soft);
      border: 1px solid var(--border-strong);
      color: var(--text-main);
      border-radius: 5px;
      padding: 3px 5px;
      font-size: 11px;
      font-weight: 700;
    }

    .vertical-member-name {
      overflow: hidden;
      text-overflow: ellipsis;
      white-space: nowrap;
    }

    .chip-del {
      border: none;
      background: transparent;
      color: var(--danger);
      font-size: 12px;
      font-weight: 800;
      padding: 0 2px;
      line-height: 1;
      cursor: pointer;
      flex-shrink: 0;
    }

    .subtier-add-box {
      display: flex;
      gap: 3px;
      margin-top: 6px;
      padding-top: 5px;
      border-top: 1px dashed var(--border-strong);
    }

    .subtier-add-input {
      width: 100%;
      min-width: 0;
      padding: 3px 5px !important;
      font-size: 10.5px !important;
    }

    .subtier-add-btn {
      padding: 3px 6px !important;
      font-size: 11px !important;
      font-weight: 800;
      flex-shrink: 0;
    }

    .tl-shell {
      display: flex;
      flex-direction: column;
      gap: 10px;
    }

    .tl-top-card {
      background: var(--bg-card);
      border: 1px solid var(--border-color);
      border-radius: 10px;
      padding: 12px 14px;
      box-shadow: var(--shadow-sm);
    }

    .tl-controls-row {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
      margin-bottom: 10px;
    }

    .tl-controls-left, .tl-controls-right {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 8px;
    }

    .tl-num-label {
      display: inline-flex;
      align-items: center;
      gap: 5px;
      font-size: 12px;
      font-weight: 800;
      color: var(--text-subtle);
      background: var(--bg-subtle);
      border: 1px solid var(--border-strong);
      border-radius: 6px;
      padding: 4px 8px;
    }

    .tl-num-label input {
      width: 54px;
      text-align: right;
      font-weight: 800;
      padding: 2px 5px;
    }

    .tl-pool-textarea {
      width: 100%;
      min-height: 76px;
      resize: vertical;
      font-size: 12px;
      line-height: 1.45;
      padding: 8px 10px;
    }

    .tl-status-bar {
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: center;
      gap: 8px;
      margin-top: 8px;
      font-size: 12px;
      color: var(--text-subtle);
    }

    .tl-current-draw {
      font-weight: 800;
      color: var(--primary);
    }

    .tl-teams-grid {
      display: grid;
      grid-template-columns: repeat(auto-fill, minmax(250px, 1fr));
      gap: 10px;
    }

    .tl-team-card {
      background: var(--bg-card);
      border: 1px solid var(--border-color);
      border-radius: 10px;
      padding: 10px 12px;
      box-shadow: var(--shadow-sm);
      display: flex;
      flex-direction: column;
      gap: 6px;
    }

    .tl-team-card.is-just-picked {
      border-color: var(--primary);
      box-shadow: 0 0 0 2px rgba(37, 99, 235, 0.22);
    }

    .tl-team-head {
      display: flex;
      justify-content: space-between;
      align-items: center;
      padding-bottom: 6px;
      border-bottom: 1px solid var(--border-soft);
      font-size: 13px;
      font-weight: 800;
      color: var(--text-strong);
    }

    .tl-slot-row {
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 6px;
      padding: 5px 8px;
      border-radius: 6px;
      background: var(--bg-subtle);
      border: 1px solid var(--border-soft);
      font-size: 12px;
    }

    .tl-slot-name {
      font-weight: 800;
      color: var(--text-strong);
    }

    .tl-slot-empty {
      color: var(--text-muted);
      font-style: italic;
    }

    .tl-slot-tier {
      font-size: 11px;
      font-weight: 700;
      color: var(--accent-teal);
      background: var(--accent-teal-bg);
      border: 1px solid var(--accent-teal-border);
      padding: 1px 6px;
      border-radius: 999px;
    }

    .pb-shell {
      display: flex;
      flex-direction: column;
      gap: 10px;
    }

    .pb-stage-wrap {
      display: grid;
      grid-template-columns: 155px minmax(0, 1fr) 210px;
      gap: 10px;
      align-items: stretch;
    }

    @media (max-width: 980px) {
      .pb-stage-wrap {
        grid-template-columns: 1fr;
      }
    }

    .pb-minimap-pane, .pb-main-pane, .pb-rank-pane {
      background: #090d16;
      border: 1px solid #1e293b;
      border-radius: 10px;
      overflow: hidden;
      position: relative;
    }

    .pb-minimap-pane {
      display: flex;
      align-items: center;
      justify-content: center;
      padding: 6px;
      min-height: 540px;
    }

    .pb-main-pane {
      min-height: 620px;
      display: flex;
      align-items: stretch;
      justify-content: center;
    }

    #pbMainCanvas {
      width: 100%;
      height: 620px;
      display: block;
    }

    .pb-rank-pane {
      padding: 10px;
      color: #e2e8f0;
      display: flex;
      flex-direction: column;
      gap: 6px;
      max-height: 620px;
      overflow-y: auto;
    }

    .pb-rank-header {
      display: flex;
      justify-content: space-between;
      align-items: center;
      font-size: 13px;
      font-weight: 800;
      padding-bottom: 6px;
      border-bottom: 1px solid #1e293b;
    }

    .pb-rank-item {
      display: flex;
      align-items: center;
      gap: 6px;
      padding: 5px 7px;
      border-radius: 6px;
      background: #111827;
      border: 1px solid #1f2937;
      font-size: 12px;
      font-weight: 700;
    }

    .pb-rank-item.winner {
      border-color: #facc15;
      background: #292108;
      color: #fef08a;
    }

    .pb-rank-badge {
      font-weight: 800;
      min-width: 22px;
    }

    .pb-rank-dot {
      width: 10px;
      height: 10px;
      border-radius: 50%;
      flex-shrink: 0;
    }

    .pb-bottom-panel {
      display: grid;
      grid-template-columns: minmax(0, 1.4fr) minmax(0, 1fr) auto;
      gap: 10px;
      background: var(--bg-card);
      border: 1px solid var(--border-color);
      border-radius: 10px;
      padding: 12px;
      box-shadow: var(--shadow-sm);
    }

    @media (max-width: 900px) {
      .pb-bottom-panel {
        grid-template-columns: 1fr;
      }
    }

    .pb-box-label {
      display: flex;
      justify-content: space-between;
      align-items: center;
      font-size: 12px;
      font-weight: 800;
      margin-bottom: 5px;
      color: var(--text-strong);
    }

    .pb-textarea {
      width: 100%;
      height: 82px;
      resize: vertical;
      font-size: 12px;
      line-height: 1.4;
    }

    .pb-options-box {
      display: flex;
      flex-direction: column;
      justify-content: center;
      gap: 8px;
      padding: 4px 8px;
    }

    .pb-opt-row {
      display: flex;
      align-items: center;
      gap: 8px;
      flex-wrap: wrap;
      font-size: 12px;
      font-weight: 700;
    }

    .pb-opt-title {
      min-width: 58px;
      color: var(--text-subtle);
    }

    .pb-actions-box {
      display: flex;
      flex-direction: column;
      justify-content: center;
      gap: 6px;
      min-width: 150px;
    }

    .pb-btn-row {
      display: flex;
      gap: 6px;
    }

    .pb-btn {
      font-weight: 800;
      border-radius: 7px;
      padding: 8px 12px;
      font-size: 12px;
    }

    .pb-btn-shuffle {
      flex: 1;
    }

    .pb-btn-start {
      flex: 1.4;
      background: #16a34a;
      border-color: #16a34a;
      color: #ffffff;
    }

    .pb-btn-start:hover:not(:disabled) {
      background: #15803d;
    }

    .pb-btn-reset {
      width: 100%;
    }

    .pb-history-panel {
      background: var(--bg-card);
      border: 1px solid var(--border-color);
      border-radius: 10px;
      padding: 12px;
      box-shadow: var(--shadow-sm);
    }

    .pb-history-top {
      display: flex;
      justify-content: space-between;
      align-items: center;
      margin-bottom: 8px;
    }

    .pb-history-title {
      font-size: 13px;
      font-weight: 800;
      color: var(--text-strong);
    }

    .pb-btn-clear-all {
      padding: 4px 8px;
      font-size: 11px;
      color: var(--danger);
      border-color: #fca5a5;
    }

    .pb-history-list {
      display: grid;
      grid-template-columns: repeat(auto-fill, minmax(260px, 1fr));
      gap: 8px;
    }

    .pb-history-card {
      background: var(--bg-subtle);
      border: 1px solid var(--border-soft);
      border-radius: 8px;
      padding: 8px 10px;
      font-size: 11.5px;
      display: flex;
      flex-direction: column;
      gap: 4px;
    }

    .pb-history-meta {
      display: flex;
      justify-content: space-between;
      align-items: center;
      color: var(--text-muted);
      font-size: 10.5px;
    }

    .pb-btn-del-item {
      padding: 1px 6px;
      font-size: 10.5px;
      color: var(--danger);
      border-color: transparent;
      background: transparent;
    }

    .pb-history-winners {
      font-weight: 800;
      color: var(--primary);
    }

    .pb-history-all {
      color: var(--text-subtle);
      word-break: break-word;
    }

    .sb-summary-grid {
      display: grid;
      grid-template-columns: repeat(auto-fill, minmax(185px, 1fr));
      gap: 6px;
      margin-bottom: 10px;
    }

    .sb-mini-card {
      background: var(--bg-summary);
      border: 1px solid var(--border-color);
      border-radius: 7px;
      padding: 6px 9px;
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 6px;
      box-shadow: var(--shadow-sm);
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
      display: inline-flex;
      align-items: center;
      gap: 4px;
      flex-shrink: 0;
    }

    .sb-mini-score {
      font-size: 12px;
      font-weight: 800;
      color: var(--primary);
      white-space: nowrap;
    }

    .sb-mini-pct-pill {
      font-size: 10.5px;
      font-weight: 800;
      color: var(--accent-teal);
      background: var(--accent-teal-bg);
      border: 1px solid var(--accent-teal-border);
      padding: 1px 5px;
      border-radius: 999px;
      white-space: nowrap;
    }

    .sb-section-shell {
      display: flex;
      flex-direction: column;
      gap: 12px;
    }

    .sb-team-row {
      display: grid;
      grid-template-columns: minmax(0, 1.35fr) minmax(360px, 0.95fr);
      gap: 10px;
      align-items: start;
    }

    @media (max-width: 1120px) {
      .sb-team-row {
        grid-template-columns: 1fr;
      }
    }

    .sb-team-card {
      background: var(--bg-card);
      border: 1px solid var(--border-color);
      border-radius: 10px;
      padding: 9px 10px;
      box-shadow: var(--shadow-sm);
      min-width: 0;
    }

    .sb-team-board-side {
      min-width: 0;
    }

    .sb-team-top {
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: center;
      gap: 6px;
      margin-bottom: 6px;
    }

    .sb-team-title-wrap {
      display: flex;
      align-items: center;
      gap: 6px;
      flex-wrap: wrap;
    }

    .sb-team-title {
      font-size: 13.5px;
      font-weight: 800;
      color: var(--text-strong);
    }

    .sb-team-totals {
      font-size: 11px;
      font-weight: 800;
      color: var(--accent-teal);
      background: var(--accent-teal-bg);
      border: 1px solid var(--accent-teal-border);
      padding: 3px 7px;
      border-radius: 6px;
    }

    .sb-pct-pill {
      display: inline-block;
      padding: 1px 5px;
      border-radius: 999px;
      background: var(--bg-accent-soft-2);
      color: var(--primary);
      font-weight: 800;
      font-size: 10.5px;
    }

    .sb-table-wrap {
      width: 100%;
      overflow-x: auto;
      max-height: 410px;
      overflow-y: auto;
      border: 1px solid var(--border-color);
      border-radius: 7px;
    }

    table.sb-table {
      width: 100%;
      border-collapse: collapse;
      font-size: 11px;
      min-width: 480px;
    }

    table.sb-table th, table.sb-table td {
      border: 1px solid var(--border-soft);
      padding: 3px 4px;
      text-align: center;
      vertical-align: middle;
    }

    table.sb-table thead th {
      position: sticky;
      top: 0;
      z-index: 2;
      background: var(--table-head-bg);
      color: var(--table-head-text);
      font-weight: 700;
      white-space: nowrap;
    }

    table.sb-table tbody tr:nth-child(even) {
      background: var(--table-row-even);
    }

    table.sb-table tbody tr:hover {
      background: var(--table-row-hover);
    }

    .round-col {
      width: 30px;
      font-weight: 800;
      color: var(--text-subtle);
      background: var(--bg-subtle);
    }

    .map-col {
      width: 62px;
    }

    .map-name-input {
      width: 54px;
      padding: 2px 4px !important;
      font-size: 10.5px !important;
      text-align: center;
      font-weight: 700;
    }

    .map-chk-group {
      display: inline-flex;
      align-items: center;
      gap: 4px;
      justify-content: center;
    }

    .map-chk-label {
      display: inline-flex;
      align-items: center;
      gap: 1px;
      font-size: 10px;
      font-weight: 800;
      color: var(--text-subtle);
      cursor: pointer;
      user-select: none;
    }

    .map-chk {
      width: 12px;
      height: 12px;
      cursor: pointer;
      margin: 0;
    }

    .kill-input {
      width: 38px;
      padding: 2px 3px !important;
      font-size: 11px !important;
      text-align: center;
      font-weight: 700;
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
      accent-color: var(--danger);
    }

    .round-sum-cell {
      font-weight: 800;
      color: var(--text-strong);
      background: var(--bg-subtle);
      min-width: 40px;
    }

    .pen-tag {
      color: #fca5a5;
      font-size: 10px;
      font-weight: 700;
    }

    .mefun-ck-shell.board-fixed-light {
      --b-bg: #ffffff;
      --b-surface: #f8fafc;
      --b-surface-2: #f1f5f9;
      --b-text: #0f172a;
      --b-muted: #475569;
      --b-border: #cbd5e1;
      --b-accent: #2563eb;
      --b-accent-soft: #eff6ff;
      --b-gold-bg: #fef9c3;
      --b-gold-border: #eab308;
      background: var(--b-bg);
      color: var(--b-text);
      border: 1px solid var(--b-border);
      border-radius: 10px;
      padding: 10px;
      box-shadow: var(--shadow-sm);
    }

    .mefun-ck-grid {
      display: grid;
      grid-template-columns: 1fr 1.15fr;
      gap: 8px;
    }

    @media (max-width: 640px) {
      .mefun-ck-grid {
        grid-template-columns: 1fr;
      }
    }

    .mefun-ck-left, .mefun-ck-right {
      display: flex;
      flex-direction: column;
      gap: 6px;
    }

    .mefun-ck-goal-top {
      background: var(--team-accent-bg, var(--b-accent-soft));
      border: 1px solid var(--b-border);
      border-radius: 8px;
      padding: 8px 10px;
    }

    .mefun-ck-small-lbl {
      font-size: 11px;
      font-weight: 800;
      color: var(--b-muted);
    }

    .mefun-ck-big-val {
      font-size: 16px;
      font-weight: 900;
      color: var(--b-text);
      margin-top: 2px;
    }

    .mefun-ck-left-body {
      background: var(--b-surface);
      border: 1px solid var(--b-border);
      border-radius: 8px;
      padding: 8px 10px;
      display: flex;
      flex-direction: column;
      justify-content: space-between;
      flex: 1;
      gap: 8px;
    }

    .mefun-ck-members {
      display: flex;
      flex-direction: column;
      gap: 4px;
    }

    .mefun-ck-member-row {
      display: flex;
      justify-content: space-between;
      align-items: center;
      font-size: 12px;
      padding: 3px 6px;
      border-radius: 5px;
      background: var(--b-bg);
      border: 1px solid #e2e8f0;
    }

    .mefun-ck-member-name {
      font-weight: 700;
      color: var(--b-text);
    }

    .mefun-ck-member-score {
      font-weight: 800;
      color: var(--b-accent);
    }

    .mefun-ck-bonus-foot {
      display: flex;
      justify-content: space-between;
      align-items: center;
      padding-top: 6px;
      border-top: 1px dashed var(--b-border);
      font-size: 12px;
      font-weight: 800;
      color: var(--b-text);
    }

    .mefun-ck-right-top {
      display: grid;
      grid-template-columns: 1fr 1fr;
      gap: 6px;
    }

    .mefun-ck-stat-cell {
      background: var(--b-surface);
      border: 1px solid var(--b-border);
      border-radius: 8px;
      padding: 7px 9px;
    }

    .mefun-ck-rivals {
      background: var(--b-surface);
      border: 1px solid var(--b-border);
      border-radius: 8px;
      padding: 6px 8px;
      display: flex;
      flex-direction: column;
      gap: 4px;
      max-height: 220px;
      overflow-y: auto;
    }

    .mefun-ck-rival-row {
      display: grid;
      grid-template-columns: 1fr auto auto;
      align-items: center;
      gap: 6px;
      padding: 4px 6px;
      border-radius: 6px;
      background: var(--b-bg);
      border: 1px solid #e2e8f0;
      font-size: 11.5px;
    }

    .mefun-ck-rival-row.is-my-team {
      background: var(--b-gold-bg);
      border-color: var(--b-gold-border);
      font-weight: 800;
    }

    .mefun-ck-rival-left {
      display: flex;
      align-items: center;
      gap: 5px;
      min-width: 0;
    }

    .mefun-ck-rank {
      font-weight: 800;
      color: var(--b-muted);
      flex-shrink: 0;
    }

    .mefun-ck-rival-name {
      font-weight: 700;
      overflow: hidden;
      text-overflow: ellipsis;
      white-space: nowrap;
    }

    .mefun-ck-rival-score {
      font-weight: 700;
      color: var(--b-muted);
      white-space: nowrap;
    }

    .mefun-ck-rival-pct {
      font-weight: 900;
      color: var(--b-accent);
      white-space: nowrap;
    }

    .qp-backdrop {
      position: fixed;
      inset: 0;
      background: rgba(2, 6, 23, 0.65);
      z-index: 999;
      display: none;
      align-items: center;
      justify-content: center;
      padding: 14px;
    }

    .qp-backdrop.open {
      display: flex;
    }

    .qp-modal {
      width: 100%;
      max-width: 780px;
      max-height: 88vh;
      overflow-y: auto;
      background: var(--bg-card);
      border: 1px solid var(--border-strong);
      border-radius: 12px;
      padding: 14px 16px;
      box-shadow: 0 20px 50px rgba(0, 0, 0, 0.45);
    }

    .qp-header {
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 8px;
      padding-bottom: 10px;
      border-bottom: 1px solid var(--border-color);
      margin-bottom: 10px;
    }

    .qp-title {
      font-size: 15px;
      font-weight: 800;
      color: var(--text-strong);
      margin: 0;
    }

    .qp-toolbar {
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: center;
      gap: 8px;
      margin-bottom: 10px;
    }

    .qp-team-box {
      background: var(--bg-subtle);
      border: 1px solid var(--border-color);
      border-radius: 8px;
      padding: 9px 10px;
      margin-bottom: 8px;
    }

    .qp-team-top {
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 8px;
      margin-bottom: 6px;
    }

    .qp-members-grid {
      display: grid;
      grid-template-columns: repeat(2, minmax(0, 1fr));
      gap: 6px;
    }

    @media (max-width: 600px) {
      .qp-members-grid {
        grid-template-columns: 1fr;
      }
    }

    .qp-footer {
      display: flex;
      justify-content: flex-end;
      gap: 8px;
      margin-top: 12px;
      padding-top: 10px;
      border-top: 1px solid var(--border-color);
    }
  </style>
</head>
<body>
  <div class="app-shell">
    <div class="top-bar">
      <div class="brand-area">
        <h1 class="brand-title">PUBG SKL</h1>
        <span class="channel-pill" id="activeChannelBadge">채널 선택</span>
        <button type="button" id="backLobbyBtn" onclick="openLobbyView()" style="display:none;">채널 선택으로</button>
        <button type="button" class="primary" id="openQuickPopupBtn" onclick="openQuickPopup(true)" style="display:none;">빠른 팀 세팅</button>
      </div>
      <div class="top-actions">
        <span class="save-status" id="saveStatus">메모리 모드 준비 중...</span>
        <label class="theme-toggle-label" for="darkModeCheckbox">
          <input type="checkbox" id="darkModeCheckbox" />
          <span>다크 모드</span>
        </label>
        <div id="authControls"></div>
      </div>
    </div>

    <div class="mode-tabs" id="modeTabs" style="display:none;"></div>

    <div class="card" id="settingsCard" style="display:none;">
      <div class="settings-row">
        <div class="settings-left" id="modeSettingsLeft"></div>
        <div class="settings-right">
          <span class="info-text" id="modeInfo"></span>
          <button type="button" class="danger" id="resetBtn" onclick="resetCurrentView()">초기화</button>
        </div>
      </div>
    </div>

    <div id="mainContent"></div>
  </div>

  <div class="qp-backdrop" id="quickPopupBackdrop">
    <div class="qp-modal" onclick="event.stopPropagation()">
      <div class="qp-header">
        <h3 class="qp-title">빠른 팀 세팅</h3>
        <button type="button" onclick="closeQuickPopup()">닫기</button>
      </div>
      <div class="qp-toolbar">
        <div class="submode-pills" id="qpModePills">
          <button type="button" class="pill-btn active" data-qp-mode="solo" onclick="switchQuickPopupMode('solo')">솔로</button>
          <button type="button" class="pill-btn" data-qp-mode="duo" onclick="switchQuickPopupMode('duo')">듀오</button>
          <button type="button" class="pill-btn" data-qp-mode="squad" onclick="switchQuickPopupMode('squad')">스쿼드</button>
        </div>
        <div style="display:flex; align-items:center; gap:6px;">
          <span class="field-label">팀 수</span>
          <input type="number" id="qpTeamCountInput" min="2" max="10" value="2" style="width:54px; text-align:right;" onchange="onQuickPopupTeamCountChange(this.value)" />
        </div>
      </div>
      <div id="qpTeamsContainer"></div>
      <div class="qp-footer">
        <button type="button" onclick="closeQuickPopup()">취소</button>
        <button type="button" class="primary" onclick="applyQuickPopupToMode()">모드에 적용</button>
      </div>
    </div>
  </div>

  <script>
    const CHANNEL_ORDER = ["kill1", "kill2", "kill3", "mefun_ck2", "mefun_ck3", "mefun_ck4", "mefun_ck"];
    const CHANNEL_LABELS = {
      kill1: "킬내기 1번방",
      kill2: "킬내기 2번방",
      kill3: "킬내기 3번방",
      mefun_ck2: "킬내기 4번방",
      mefun_ck3: "킬내기 5번방",
      mefun_ck4: "킬내기 6번방",
      mefun_ck: "메펀CK방"
    };
    const TEAM_ACCENT_COLORS = [
      "#dbeafe", "#dcfce7", "#fef9c3", "#fee2e2", "#e0e7ff",
      "#ffedd5", "#ccfbf1", "#f3e8ff", "#fce7f3", "#e2e8f0"
    ];

    function isMefunCkChannel(chId) {
      return chId === "mefun_ck";
    }

    function hasBulpanFeature(chId) {
      return chId === "mefun_ck";
    }

    function getTeamAccentColor(tIdx) {
      return TEAM_ACCENT_COLORS[tIdx % TEAM_ACCENT_COLORS.length];
    }

    const TOKEN_STORAGE_KEY = "pubg_skl_edit_token_v1";
    const DARK_STORAGE_KEY = "pubg_skl_dark_mode_v1";

    let state = null;
    let currentChannel = "kill1";
    let inLobby = true;
    let currentMode = "solo";
    let teamModeSubTab = "edit";
    let teamDrawSubTab = "pinball";
    let localViewStyle = "table";
    let fullEdit = false;
    let editToken = "";
    try { editToken = localStorage.getItem(TOKEN_STORAGE_KEY) || ""; } catch (e) {}

    let clientId = `c-${Math.random().toString(36).slice(2, 10)}-${Date.now().toString(36)}`;
    let localVersion = 0;
    let saveTimer = null;
    let isSaving = false;
    let pendingSave = false;
    let pendingPatchQueue = [];
    let eventSource = null;
    let presenceTimer = null;
    let syncPollTimer = null;

    let quickPopupOpen = false;
    let qpDraft = { mode: "solo", team_count: 2, teams: [] };

    let tlJustPickedTeamIdx = -1;
    let tlLastPickedLabel = "";

    const PB_COURSE_W = 540;
    const PB_COURSE_H = 3150;
    const PB_BALL_R = 11;
    const PB_GRAVITY = 690;
    const PB_SUBSTEPS = 5;
    const PB_PALETTE = [
      "#38bdf8", "#f472b6", "#4ade80", "#facc15", "#c084fc",
      "#fb923c", "#2dd4bf", "#f87171", "#a3e635", "#60a5fa",
      "#e879f9", "#34d399", "#fbbf24", "#818cf8", "#fb7185"
    ];

    let pbNamesRaw = "수민, 여우, 으나, 종수, 세진, 몽지, 따꾸, 까릉";
    let pbCourseType = "spiral";
    let pbWinMode = "first";
    let pbMultiCount = 2;
    let pbSoundOn = true;
    let pbRunning = false;
    let pbBalls = [];
    let pbFinishedOrder = [];
    let pbSavedRecords = [];
    let pbCurrentRaceRecorded = false;
    let pbSegments = [];
    let pbPegs = [];
    let pbBumpers = [];
    let pbSpinners = [];
    let pbMovers = [];
    let pbSimTime = 0;
    let pbCamY = 0;
    let pbRafId = null;
    let pbPrevNow = 0;
    let pbAudioCtx = null;
    let pbLastSoundTime = 0;

    function getSavedDarkMode() {
      try {
        const raw = localStorage.getItem(DARK_STORAGE_KEY);
        if (raw === null) return true;
        return raw === "1" || raw === "true";
      } catch (e) {
        return true;
      }
    }

    function applyDarkMode(enabled) {
      const isDark = Boolean(enabled);
      document.body.classList.toggle("dark", isDark);
      const chk = document.getElementById("darkModeCheckbox");
      if (chk) chk.checked = isDark;
      try { localStorage.setItem(DARK_STORAGE_KEY, isDark ? "1" : "0"); } catch (e) {}
    }

    function stopPinballLoop() {
      if (pbRafId !== null) {
        cancelAnimationFrame(pbRafId);
        pbRafId = null;
      }
      pbRunning = false;
    }

    function getQuickPopupData() {
      if (!state || !state.data) return { mode: "solo", team_count: 2, teams: [] };
      if (!state.data.quick_popup || typeof state.data.quick_popup !== "object") {
        state.data.quick_popup = { mode: "solo", team_count: 2, teams: [] };
      }
      return state.data.quick_popup;
    }

    function openQuickPopup(force = true) {
      if (!fullEdit) return;
      const qp = getQuickPopupData();
      qpDraft = {
        mode: ["solo", "duo", "squad"].includes(qp.mode) ? qp.mode : "solo",
        team_count: Math.max(2, Math.min(10, parseInt(qp.team_count, 10) || 2)),
        teams: Array.isArray(qp.teams) ? JSON.parse(JSON.stringify(qp.teams)) : []
      };
      quickPopupOpen = true;
      renderQuickPopup(false);
      const bd = document.getElementById("quickPopupBackdrop");
      if (bd) bd.classList.add("open");
    }

    function closeQuickPopup() {
      quickPopupOpen = false;
      const bd = document.getElementById("quickPopupBackdrop");
      if (bd) bd.classList.remove("open");
    }

    function switchQuickPopupMode(mKey) {
      if (!["solo", "duo", "squad"].includes(mKey)) return;
      qpDraft.mode = mKey;
      renderQuickPopup(false);
    }

    function onQuickPopupTeamCountChange(val) {
      const parsed = parseInt(val, 10);
      qpDraft.team_count = Math.max(2, Math.min(10, Number.isNaN(parsed) ? 2 : parsed));
      renderQuickPopup(true);
    }

    function renderQuickPopup(preserveFocus = false) {
      const focusSnap = preserveFocus ? getFocusSnapshot() : null;
      document.querySelectorAll("#qpModePills .pill-btn").forEach(btn => {
        btn.classList.toggle("active", btn.dataset.qpMode === qpDraft.mode);
      });
      const cntInp = document.getElementById("qpTeamCountInput");
      if (cntInp) cntInp.value = qpDraft.team_count;

      const meta = getModeMeta(qpDraft.mode);
      const maxMem = meta.max_members || 4;
      const host = document.getElementById("qpTeamsContainer");
      if (!host) return;

      let html = "";
      for (let t = 0; t < qpDraft.team_count; t++) {
        const tObj = qpDraft.teams[t] || { name: `TEAM ${t + 1}`, members: [] };
        const tNameKey = `qp-tname-${qpDraft.mode}-${t}`;
        const tName = (focusSnap && focusSnap.fieldKey === tNameKey)
          ? focusSnap.value
          : ((tObj.name || "").trim() || `TEAM ${t + 1}`);
        const mems = Array.isArray(tObj.members) ? tObj.members : [];

        let mHtml = "";
        for (let s = 0; s < maxMem; s++) {
          const mObj = mems[s] || { name: "", tier: "" };
          const mNameKey = `qp-mname-${qpDraft.mode}-${t}-${s}`;
          const mName = (focusSnap && focusSnap.fieldKey === mNameKey) ? focusSnap.value : (mObj.name || "");
          const mTier = mObj.tier || "";
          mHtml += `
            <div style="display:flex; gap:5px; align-items:center;">
              <span class="slot-label">#${s + 1}</span>
              <input type="text" data-field-key="${mNameKey}" data-qp-t="${t}" data-qp-s="${s}" data-qp-f="name" value="${escapeHtml(mName)}" placeholder="이름" style="flex:1; min-width:0;" />
              <select data-qp-t="${t}" data-qp-s="${s}" data-qp-f="tier" style="width:118px;">
                <option value="">티어 선택</option>
                ${state.tiers.map(tr => `<option value="${escapeHtml(tr)}" ${tr === mTier ? "selected" : ""}>${escapeHtml(tr)}</option>`).join("")}
              </select>
            </div>
          `;
        }

        html += `
          <div class="qp-team-box">
            <div class="qp-team-top">
              <span class="team-badge">${t + 1}팀</span>
              <input type="text" data-field-key="${tNameKey}" data-qp-t="${t}" data-qp-f="tname" value="${escapeHtml(tName)}" style="flex:1; max-width:240px; font-weight:700;" />
            </div>
            <div class="qp-members-grid">${mHtml}</div>
          </div>
        `;
      }
      host.innerHTML = html;

      host.querySelectorAll('input[data-qp-f="tname"]').forEach(inp => {
        inp.addEventListener("input", () => {
          const ti = parseInt(inp.dataset.qpT, 10);
          if (!qpDraft.teams[ti]) qpDraft.teams[ti] = { name: `TEAM ${ti + 1}`, members: [] };
          qpDraft.teams[ti].name = inp.value;
        });
      });

      host.querySelectorAll('input[data-qp-f="name"]').forEach(inp => {
        inp.addEventListener("input", () => {
          const ti = parseInt(inp.dataset.qpT, 10);
          const si = parseInt(inp.dataset.qpS, 10);
          if (!qpDraft.teams[ti]) qpDraft.teams[ti] = { name: `TEAM ${ti + 1}`, members: [] };
          if (!Array.isArray(qpDraft.teams[ti].members)) qpDraft.teams[ti].members = [];
          if (!qpDraft.teams[ti].members[si]) qpDraft.teams[ti].members[si] = { name: "", tier: "" };
          const clean = inp.value.trim();
          qpDraft.teams[ti].members[si].name = clean;
          const autoTier = clean ? lookupAutoTier(clean) : "";
          if (autoTier) {
            qpDraft.teams[ti].members[si].tier = autoTier;
            const sel = host.querySelector(`select[data-qp-t="${ti}"][data-qp-s="${si}"]`);
            if (sel) sel.value = autoTier;
          }
        });
      });

      host.querySelectorAll('select[data-qp-f="tier"]').forEach(sel => {
        sel.addEventListener("change", () => {
          const ti = parseInt(sel.dataset.qpT, 10);
          const si = parseInt(sel.dataset.qpS, 10);
          if (!qpDraft.teams[ti]) qpDraft.teams[ti] = { name: `TEAM ${ti + 1}`, members: [] };
          if (!Array.isArray(qpDraft.teams[ti].members)) qpDraft.teams[ti].members = [];
          if (!qpDraft.teams[ti].members[si]) qpDraft.teams[ti].members[si] = { name: "", tier: "" };
          qpDraft.teams[ti].members[si].tier = sel.value;
        });
      });

      if (preserveFocus) {
        restoreFocusSnapshot(focusSnap);
      }
    }

    function applyQuickPopupToMode() {
      if (!fullEdit) return;
      const targetMode = qpDraft.mode;
      const meta = getModeMeta(targetMode);
      const maxMem = meta.max_members || 4;
      const mData = getModeData(targetMode);
      mData.team_count = qpDraft.team_count;
      if (!Array.isArray(mData.teams)) mData.teams = [];

      for (let t = 0; t < 10; t++) {
        const draftT = qpDraft.teams[t] || {};
        const existingT = ensureTeamObject(targetMode, t);
        const nextName = (draftT.name || "").trim() || `TEAM ${t + 1}`;
        existingT.name = nextName;
        if (!Array.isArray(existingT.members)) existingT.members = [];

        const draftMems = Array.isArray(draftT.members) ? draftT.members : [];
        for (let s = 0; s < maxMem; s++) {
          const dm = draftMems[s] || {};
          const slotObj = ensureTeamMemberSlot(targetMode, t, s);
          const mName = (dm.name || "").trim();
          const tierVal = mName ? (lookupAutoTier(mName) || dm.tier || "") : (dm.tier || "");
          slotObj.slot = s + 1;
          slotObj.name = mName;
          slotObj.tier = tierVal;
          const rule = getTierStatRule(tierVal);
          if (rule) {
            slotObj.penalty = rule.penalty;
            slotObj.personal_target = rule.target;
          }
        }
      }

      const qp = getQuickPopupData();
      qp.mode = targetMode;
      qp.team_count = qpDraft.team_count;
      qp.teams = JSON.parse(JSON.stringify(qpDraft.teams));

      queueItemPatch("quick_popup_sync", {
        mode: qp.mode,
        team_count: qp.team_count,
        teams: qp.teams
      }, 60);

      queueItemPatch("mode_team_count", { mode: targetMode, team_count: mData.team_count }, 60);
      for (let t = 0; t < mData.team_count; t++) {
        const tObj = ensureTeamObject(targetMode, t);
        queueItemPatch("mode_team_name", { mode: targetMode, t_idx: t, name: tObj.name }, 60);
        for (let s = 0; s < maxMem; s++) {
          const sm = ensureTeamMemberSlot(targetMode, t, s);
          queueItemPatch("mode_member_field", { mode: targetMode, t_idx: t, s_idx: s, field: "name", value: sm.name }, 60);
          queueItemPatch("mode_member_field", { mode: targetMode, t_idx: t, s_idx: s, field: "tier", value: sm.tier }, 60);
          queueItemPatch("mode_member_field", { mode: targetMode, t_idx: t, s_idx: s, field: "penalty", value: sm.penalty }, 60);
          queueItemPatch("mode_member_field", { mode: targetMode, t_idx: t, s_idx: s, field: "personal_target", value: sm.personal_target }, 60);
        }
      }

      closeQuickPopup();
      currentMode = targetMode;
      renderTabs();
      renderSettingsBar();
      renderMainContent(false);
    }

    function getTeamLotteryData() {
      if (!state || !state.data) {
        return { team_count: 4, members_per_team: 4, pool_raw: "", teams: [], history: [] };
      }
      if (!state.data.team_lottery || typeof state.data.team_lottery !== "object") {
        state.data.team_lottery = { team_count: 4, members_per_team: 4, pool_raw: "", teams: [], history: [] };
      }
      const tl = state.data.team_lottery;
      tl.team_count = Math.max(1, Math.min(10, parseInt(tl.team_count, 10) || 4));
      tl.members_per_team = Math.max(1, Math.min(10, parseInt(tl.members_per_team, 10) || 4));
      if (typeof tl.pool_raw !== "string") tl.pool_raw = String(tl.pool_raw || "");
      if (!Array.isArray(tl.teams)) tl.teams = [];
      if (!Array.isArray(tl.history)) tl.history = [];
      return tl;
    }

    function ensureLotteryTeamsArray(tl) {
      const tCnt = tl.team_count;
      const mCnt = tl.members_per_team;
      if (!Array.isArray(tl.teams)) tl.teams = [];
      while (tl.teams.length < tCnt) {
        tl.teams.push([]);
      }
      if (tl.teams.length > tCnt) {
        tl.teams.length = tCnt;
      }
      for (let t = 0; t < tCnt; t++) {
        if (!Array.isArray(tl.teams[t])) tl.teams[t] = [];
        while (tl.teams[t].length < mCnt) {
          tl.teams[t].push(null);
        }
        if (tl.teams[t].length > mCnt) {
          tl.teams[t].length = mCnt;
        }
      }
    }

    function parseLotteryPoolEntries(rawText) {
      const lines = String(rawText || "")
        .split(/[\n,]+/)
        .map(s => s.trim())
        .filter(Boolean);
      const seen = new Set();
      const out = [];
      for (const token of lines) {
        let name = token;
        let explicitTier = "";
        const m = token.match(/^(.+?)\s*[\(\[【]([^)\]】]+)[\)\]】]$/);
        if (m) {
          name = m[1].trim();
          explicitTier = m[2].trim();
        }
        if (!name || seen.has(name)) continue;
        seen.add(name);
        const autoTier = lookupAutoTier(name) || explicitTier || "";
        out.push({ name, tier: autoTier });
      }
      return out;
    }

    function getAssignedLotteryNamesSet(tl) {
      ensureLotteryTeamsArray(tl);
      const assigned = new Set();
      for (let t = 0; t < tl.team_count; t++) {
        for (let s = 0; s < tl.members_per_team; s++) {
          const slot = tl.teams[t][s];
          if (slot && slot.name) {
            assigned.add(slot.name);
          }
        }
      }
      return assigned;
    }

    function syncTeamLotteryPatch() {
      const tl = getTeamLotteryData();
      queueItemPatch("team_lottery_sync", {
        team_count: tl.team_count,
        members_per_team: tl.members_per_team,
        pool_raw: tl.pool_raw,
        teams: tl.teams,
        history: tl.history
      }, 80);
    }

    function onLotteryConfigChange() {
      const tl = getTeamLotteryData();
      const tInp = document.getElementById("tlTeamCountInput");
      const mInp = document.getElementById("tlMembersPerTeamInput");
      if (tInp) tl.team_count = Math.max(1, Math.min(10, parseInt(tInp.value, 10) || 4));
      if (mInp) tl.members_per_team = Math.max(1, Math.min(10, parseInt(mInp.value, 10) || 4));
      ensureLotteryTeamsArray(tl);
      renderTeamLotteryView(true);
      syncTeamLotteryPatch();
    }

    function onLotteryPoolInput(val) {
      const tl = getTeamLotteryData();
      tl.pool_raw = String(val || "");
      renderLotteryStatusOnly();
      syncTeamLotteryPatch();
    }

    function loadTierBoardIntoLotteryPool() {
      const board = getTierBoard();
      const lines = [];
      ["1티어", "2티어", "3티어", "4티어"].forEach(prefix => {
        state.tiers.forEach(tierName => {
          if (tierName.startsWith(prefix)) {
            const list = board[tierName] || [];
            list.forEach(pName => {
              const clean = String(pName || "").trim();
              if (clean) lines.push(clean);
            });
          }
        });
      });
      const tl = getTeamLotteryData();
      tl.pool_raw = lines.join("\n");
      const ta = document.getElementById("tlPoolTextarea");
      if (ta) ta.value = tl.pool_raw;
      renderLotteryStatusOnly();
      syncTeamLotteryPatch();
    }

    function drawNextLotteryMember() {
      const tl = getTeamLotteryData();
      ensureLotteryTeamsArray(tl);
      const pool = parseLotteryPoolEntries(tl.pool_raw);
      const assignedSet = getAssignedLotteryNamesSet(tl);
      const candidates = pool.filter(item => !assignedSet.has(item.name));

      if (candidates.length === 0) {
        tlLastPickedLabel = "뽑을 수 있는 남은 후보가 없습니다.";
        renderLotteryStatusOnly();
        return;
      }

      let targetTeam = -1;
      let targetSlot = -1;
      for (let s = 0; s < tl.members_per_team; s++) {
        for (let t = 0; t < tl.team_count; t++) {
          if (!tl.teams[t][s]) {
            targetTeam = t;
            targetSlot = s;
            break;
          }
        }
        if (targetTeam !== -1) break;
      }

      if (targetTeam === -1) {
        tlLastPickedLabel = "모든 팀 슬롯이 가득 찼습니다.";
        renderLotteryStatusOnly();
        return;
      }

      const pickIdx = Math.floor(Math.random() * candidates.length);
      const picked = candidates[pickIdx];
      tl.teams[targetTeam][targetSlot] = {
        name: picked.name,
        tier: picked.tier || lookupAutoTier(picked.name) || ""
      };
      tlJustPickedTeamIdx = targetTeam;
      tlLastPickedLabel = `${targetTeam + 1}팀 #${targetSlot + 1} → ${picked.name}${picked.tier ? ` (${picked.tier})` : ""}`;

      renderTeamLotteryView(true);
      syncTeamLotteryPatch();
    }

    function drawAllLotteryMembers() {
      const tl = getTeamLotteryData();
      ensureLotteryTeamsArray(tl);
      const pool = parseLotteryPoolEntries(tl.pool_raw);
      const assignedSet = getAssignedLotteryNamesSet(tl);
      const candidates = pool.filter(item => !assignedSet.has(item.name));
      if (candidates.length === 0) return;

      for (let i = candidates.length - 1; i > 0; i--) {
        const j = Math.floor(Math.random() * (i + 1));
        [candidates[i], candidates[j]] = [candidates[j], candidates[i]];
      }

      let cursor = 0;
      let lastTeam = -1;
      let lastLabel = "";
      for (let s = 0; s < tl.members_per_team; s++) {
        for (let t = 0; t < tl.team_count; t++) {
          if (!tl.teams[t][s] && cursor < candidates.length) {
            const picked = candidates[cursor++];
            tl.teams[t][s] = {
              name: picked.name,
              tier: picked.tier || lookupAutoTier(picked.name) || ""
            };
            lastTeam = t;
            lastLabel = `${t + 1}팀 #${s + 1} → ${picked.name}`;
          }
        }
      }

      if (cursor > 0) {
        tlJustPickedTeamIdx = lastTeam;
        tlLastPickedLabel = `총 ${cursor}명 자동 배정 완료 (마지막: ${lastLabel})`;
        renderTeamLotteryView(true);
        syncTeamLotteryPatch();
      }
    }

    function resetTeamLotteryState() {
      const tl = getTeamLotteryData();
      tl.teams = [];
      ensureLotteryTeamsArray(tl);
      tlJustPickedTeamIdx = -1;
      tlLastPickedLabel = "";
      renderTeamLotteryView(false);
      syncTeamLotteryPatch();
    }

    function renderLotteryStatusOnly() {
      const tl = getTeamLotteryData();
      ensureLotteryTeamsArray(tl);
      const pool = parseLotteryPoolEntries(tl.pool_raw);
      const assignedSet = getAssignedLotteryNamesSet(tl);
      const remainCount = pool.filter(p => !assignedSet.has(p.name)).length;
      const totalSlots = tl.team_count * tl.members_per_team;
      const filledSlots = assignedSet.size;

      const statEl = document.getElementById("tlPoolStats");
      if (statEl) {
        statEl.textContent = `후보 ${pool.length}명 · 미배정 ${remainCount}명 · 슬롯 ${filledSlots}/${totalSlots}`;
      }
      const curEl = document.getElementById("tlCurrentDrawLabel");
      if (curEl) {
        curEl.textContent = tlLastPickedLabel ? `최근 뽑기: ${tlLastPickedLabel}` : "";
      }
    }

    function renderTeamLotteryView(preserveFocus = false) {
      const focusSnap = preserveFocus ? getFocusSnapshot() : null;
      const tl = getTeamLotteryData();
      ensureLotteryTeamsArray(tl);

      const pool = parseLotteryPoolEntries(tl.pool_raw);
      const assignedSet = getAssignedLotteryNamesSet(tl);
      const remainCount = pool.filter(p => !assignedSet.has(p.name)).length;
      const totalSlots = tl.team_count * tl.members_per_team;
      const filledSlots = assignedSet.size;

      const poolKey = "tl-pool-input";
      const poolVal = (focusSnap && focusSnap.fieldKey === poolKey) ? focusSnap.value : tl.pool_raw;

      let teamsHtml = "";
      for (let t = 0; t < tl.team_count; t++) {
        const isPicked = t === tlJustPickedTeamIdx;
        let slotsHtml = "";
        for (let s = 0; s < tl.members_per_team; s++) {
          const slot = tl.teams[t][s];
          if (slot && slot.name) {
            const tierBadge = slot.tier ? `<span class="tl-slot-tier">${escapeHtml(slot.tier)}</span>` : "";
            slotsHtml += `
              <div class="tl-slot-row">
                <span>#${s + 1} <span class="tl-slot-name">${escapeHtml(slot.name)}</span></span>
                ${tierBadge}
              </div>
            `;
          } else {
            slotsHtml += `
              <div class="tl-slot-row">
                <span>#${s + 1} <span class="tl-slot-empty">대기 중</span></span>
              </div>
            `;
          }
        }
        teamsHtml += `
          <div class="tl-team-card ${isPicked ? "is-just-picked" : ""}">
            <div class="tl-team-head">
              <span>${t + 1}팀</span>
              <span class="info-text">${tl.teams[t].filter(Boolean).length}/${tl.members_per_team}</span>
            </div>
            ${slotsHtml}
          </div>
        `;
      }

      const container = document.getElementById("mainContent");
      container.innerHTML = `
        <div class="tl-shell">
          <div class="tl-top-card">
            <div class="tl-controls-row">
              <div class="tl-controls-left">
                <label class="tl-num-label">
                  <span>팀 수</span>
                  <input type="number" id="tlTeamCountInput" min="1" max="10" value="${tl.team_count}" onchange="onLotteryConfigChange()" />
                </label>
                <label class="tl-num-label">
                  <span>팀당 인원</span>
                  <input type="number" id="tlMembersPerTeamInput" min="1" max="10" value="${tl.members_per_team}" onchange="onLotteryConfigChange()" />
                </label>
                <button type="button" onclick="loadTierBoardIntoLotteryPool()">1~4티어 명단 불러오기</button>
              </div>
              <div class="tl-controls-right">
                <button type="button" class="primary" onclick="drawNextLotteryMember()" ${remainCount === 0 || filledSlots >= totalSlots ? "disabled" : ""}>1명 추첨</button>
                <button type="button" onclick="drawAllLotteryMembers()" ${remainCount === 0 || filledSlots >= totalSlots ? "disabled" : ""}>남은 슬롯 일괄 추첨</button>
                <button type="button" class="danger" onclick="resetTeamLotteryState()">배정 초기화</button>
              </div>
            </div>
            <textarea
              id="tlPoolTextarea"
              class="tl-pool-textarea"
              data-field-key="${poolKey}"
              placeholder="추첨 후보 이름을 줄바꿈 또는 쉼표로 입력하세요. (예: 수민, 여우, 으나)"
              oninput="onLotteryPoolInput(this.value)"
            >${escapeHtml(poolVal)}</textarea>
            <div class="tl-status-bar">
              <span id="tlPoolStats">후보 ${pool.length}명 · 미배정 ${remainCount}명 · 슬롯 ${filledSlots}/${totalSlots}</span>
              <span class="tl-current-draw" id="tlCurrentDrawLabel">${tlLastPickedLabel ? `최근 뽑기: ${escapeHtml(tlLastPickedLabel)}` : ""}</span>
            </div>
          </div>
          <div class="tl-teams-grid">${teamsHtml}</div>
        </div>
      `;

      if (preserveFocus) {
        restoreFocusSnapshot(focusSnap);
      }
    }

    function pbIsWinnerRank(rank, total) {
      if (total <= 0) return false;
      if (pbWinMode === "first") return rank === 1;
      if (pbWinMode === "last") return rank === total;
      if (pbWinMode === "multi") return rank <= Math.max(1, Math.min(total, pbMultiCount));
      return rank === 1;
    }

    function pbRecordFinishedRaceIfNeeded() {
      if (pbCurrentRaceRecorded) return;
      if (pbFinishedOrder.length === 0 || pbFinishedOrder.length < pbBalls.length) return;
      pbCurrentRaceRecorded = true;

      const courseMap = { spiral: "운명의 트랙", pinball: "핀볼 협곡", gate: "스윙 게이트" };
      const total = pbFinishedOrder.length;
      const modeLabel = pbWinMode === "first"
        ? "첫번째"
        : (pbWinMode === "last" ? "마지막" : `상위 ${pbMultiCount}명`);
      const winners = pbFinishedOrder
        .filter((_, idx) => pbIsWinnerRank(idx + 1, total))
        .map(b => b.name);
      const now = new Date();
      const timeStr = `${String(now.getHours()).padStart(2, "0")}:${String(now.getMinutes()).padStart(2, "0")}:${String(now.getSeconds()).padStart(2, "0")}`;

      pbSavedRecords.unshift({
        id: `${Date.now()}-${Math.random().toString(36).slice(2, 7)}`,
        time: timeStr,
        courseName: courseMap[pbCourseType] || pbCourseType,
        modeLabel,
        winners,
        orderedNames: pbFinishedOrder.map(b => b.name)
      });
      if (pbSavedRecords.length > 30) {
        pbSavedRecords.length = 30;
      }
      pbRenderSavedRecords();
    }

    function pbDeleteSavedRecord(id) {
      pbSavedRecords = pbSavedRecords.filter(r => r.id !== id);
      pbRenderSavedRecords();
    }

    function pbClearSavedHistory() {
      pbSavedRecords = [];
      pbRenderSavedRecords();
    }

    function pbRenderSavedRecords() {
      const listEl = document.getElementById("pbSavedHistoryList");
      if (!listEl) return;
      if (!pbSavedRecords.length) {
        listEl.innerHTML = `<div style="color:#64748b; font-size:12px;">아직 저장된 추첨 기록이 없습니다.</div>`;
        return;
      }
      listEl.innerHTML = pbSavedRecords.map(rec => {
        const winText = (rec.winners && rec.winners.length) ? rec.winners.join(", ") : "-";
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
    function pbEnsureAudio() {
      if (!pbSoundOn) return null;
      const Ctx = window.AudioContext || window.webkitAudioContext;
      if (!Ctx) return null;
      if (!pbAudioCtx) pbAudioCtx = new Ctx();
      if (pbAudioCtx.state === "suspended") {
        pbAudioCtx.resume().catch(() => {});
      }
      return pbAudioCtx;
    }

    function pbPlayTone(freq, duration = 0.055, type = "triangle", gainVal = 0.045) {
      if (!pbSoundOn) return;
      const nowMs = performance.now();
      if (nowMs - pbLastSoundTime < 28) return;
      pbLastSoundTime = nowMs;
      const ctx = pbEnsureAudio();
      if (!ctx) return;
      try {
        const osc = ctx.createOscillator();
        const gain = ctx.createGain();
        osc.type = type;
        osc.frequency.setValueAtTime(freq, ctx.currentTime);
        gain.gain.setValueAtTime(gainVal, ctx.currentTime);
        gain.gain.exponentialRampToValueAtTime(0.0008, ctx.currentTime + duration);
        osc.connect(gain);
        gain.connect(ctx.destination);
        osc.start();
        osc.stop(ctx.currentTime + duration);
      } catch (e) {}
    }

    function pbParseNames(raw) {
      return String(raw || "")
        .split(/[\n,]+/)
        .map(s => s.trim())
        .filter(Boolean);
    }

    function pbBuildCourse(type) {
      pbSegments = [];
      pbPegs = [];
      pbBumpers = [];
      pbSpinners = [];
      pbMovers = [];

      const addSeg = (x1, y1, x2, y2, rest = 0.62, kind = "wall") => {
        pbSegments.push({ x1, y1, x2, y2, rest, kind });
      };

      const addPoly = (pts, rest = 0.62, kind = "wall") => {
        for (let i = 0; i < pts.length - 1; i++) {
          addSeg(pts[i][0], pts[i][1], pts[i + 1][0], pts[i + 1][1], rest, kind);
        }
      };

      addSeg(24, 0, 24, PB_COURSE_H, 0.55, "wall");
      addSeg(PB_COURSE_W - 24, 0, PB_COURSE_W - 24, PB_COURSE_H, 0.55, "wall");

      if (type === "spiral") {
        addPoly([[24, 140], [340, 250], [340, 272], [24, 162]], 0.58, "rail");
        addPoly([[PB_COURSE_W - 24, 340], [200, 450], [200, 472], [PB_COURSE_W - 24, 362]], 0.58, "rail");

        for (let row = 0; row < 8; row++) {
          const y = 560 + row * 72;
          const cols = row % 2 === 0 ? 7 : 6;
          const span = PB_COURSE_W - 110;
          const step = cols > 1 ? span / (cols - 1) : 0;
          const startX = row % 2 === 0 ? 55 : 55 + step * 0.5;
          for (let c = 0; c < cols; c++) {
            pbPegs.push({ x: startX + c * step, y, r: 7.5, rest: 0.72, flash: 0 });
          }
        }

        pbBumpers.push({ x: 155, y: 1230, r: 24, rest: 1.18, flash: 0 });
        pbBumpers.push({ x: 385, y: 1230, r: 24, rest: 1.18, flash: 0 });
        pbBumpers.push({ x: 270, y: 1330, r: 28, rest: 1.25, flash: 0 });

        pbSpinners.push({ cx: 165, cy: 1540, len: 68, angle: 0.2, speed: 2.3, halfThick: 6 });
        pbSpinners.push({ cx: 375, cy: 1540, len: 68, angle: -0.4, speed: -2.3, halfThick: 6 });

        addPoly([[24, 1720], [310, 1850], [310, 1872], [24, 1742]], 0.58, "rail");
        addPoly([[PB_COURSE_W - 24, 1940], [230, 2070], [230, 2092], [PB_COURSE_W - 24, 1962]], 0.58, "rail");

        pbMovers.push({ x: 150, y: 2240, w: 120, h: 16, baseX: 150, ampX: 95, speed: 1.8, phase: 0, vx: 0 });
        pbMovers.push({ x: 390, y: 2410, w: 120, h: 16, baseX: 390, ampX: 95, speed: 1.8, phase: Math.PI, vx: 0 });

        for (let row = 0; row < 5; row++) {
          const y = 2560 + row * 68;
          const cols = row % 2 === 0 ? 6 : 5;
          const span = PB_COURSE_W - 130;
          const step = cols > 1 ? span / (cols - 1) : 0;
          const startX = row % 2 === 0 ? 65 : 65 + step * 0.5;
          for (let c = 0; c < cols; c++) {
            pbPegs.push({ x: startX + c * step, y, r: 7, rest: 0.75, flash: 0 });
          }
        }
      } else if (type === "pinball") {
        const bumperCoords = [
          [145, 260, 25], [270, 220, 27], [395, 260, 25],
          [205, 385, 24], [335, 385, 24], [270, 510, 28]
        ];
        bumperCoords.forEach(([x, y, r]) => pbBumpers.push({ x, y, r, rest: 1.22, flash: 0 }));

        for (let row = 0; row < 10; row++) {
          const y = 660 + row * 70;
          const cols = row % 2 === 0 ? 7 : 6;
          const span = PB_COURSE_W - 100;
          const step = cols > 1 ? span / (cols - 1) : 0;
          const startX = row % 2 === 0 ? 50 : 50 + step * 0.5;
          for (let c = 0; c < cols; c++) {
            pbPegs.push({ x: startX + c * step, y, r: 7.5, rest: 0.74, flash: 0 });
          }
        }

        pbSpinners.push({ cx: 140, cy: 1480, len: 74, angle: 0, speed: 2.7, halfThick: 6 });
        pbSpinners.push({ cx: 270, cy: 1580, len: 82, angle: 0.7, speed: -2.5, halfThick: 6 });
        pbSpinners.push({ cx: 400, cy: 1480, len: 74, angle: 1.4, speed: 2.7, halfThick: 6 });

        addPoly([[24, 1760], [240, 1890], [240, 1912], [24, 1782]], 0.58, "rail");
        addPoly([[PB_COURSE_W - 24, 1760], [300, 1890], [300, 1912], [PB_COURSE_W - 24, 1782]], 0.58, "rail");

        pbBumpers.push({ x: 170, y: 2110, r: 26, rest: 1.24, flash: 0 });
        pbBumpers.push({ x: 370, y: 2110, r: 26, rest: 1.24, flash: 0 });
        pbBumpers.push({ x: 270, y: 2260, r: 30, rest: 1.3, flash: 0 });

        for (let row = 0; row < 6; row++) {
          const y = 2420 + row * 68;
          const cols = row % 2 === 0 ? 7 : 6;
          const span = PB_COURSE_W - 110;
          const step = cols > 1 ? span / (cols - 1) : 0;
          const startX = row % 2 === 0 ? 55 : 55 + step * 0.5;
          for (let c = 0; c < cols; c++) {
            pbPegs.push({ x: startX + c * step, y, r: 7, rest: 0.74, flash: 0 });
          }
        }
      } else {
        for (let i = 0; i < 6; i++) {
          const y = 260 + i * 380;
          const fromLeft = i % 2 === 0;
          if (fromLeft) {
            addPoly([[24, y], [320, y + 105], [320, y + 127], [24, y + 22]], 0.58, "rail");
          } else {
            addPoly([[PB_COURSE_W - 24, y], [220, y + 105], [220, y + 127], [PB_COURSE_W - 24, y + 22]], 0.58, "rail");
          }
          pbSpinners.push({
            cx: fromLeft ? 380 : 160,
            cy: y + 150,
            len: 66,
            angle: i * 0.5,
            speed: fromLeft ? 2.6 : -2.6,
            halfThick: 6
          });
        }

        pbMovers.push({ x: 270, y: 1200, w: 130, h: 16, baseX: 270, ampX: 110, speed: 2.0, phase: 0, vx: 0 });
        pbMovers.push({ x: 270, y: 2050, w: 130, h: 16, baseX: 270, ampX: 110, speed: 2.0, phase: Math.PI, vx: 0 });

        for (let row = 0; row < 5; row++) {
          const y = 2560 + row * 72;
          const cols = row % 2 === 0 ? 6 : 5;
          const span = PB_COURSE_W - 120;
          const step = cols > 1 ? span / (cols - 1) : 0;
          const startX = row % 2 === 0 ? 60 : 60 + step * 0.5;
          for (let c = 0; c < cols; c++) {
            pbPegs.push({ x: startX + c * step, y, r: 7.5, rest: 0.72, flash: 0 });
          }
        }
      }
    }

    function pbInitBalls(names) {
      const list = names.length ? names : ["참가자 1", "참가자 2"];
      pbBalls = list.map((name, idx) => {
        const span = PB_COURSE_W - 110;
        const x = list.length === 1
          ? PB_COURSE_W * 0.5
          : 55 + (idx / (list.length - 1)) * span + (Math.random() - 0.5) * 6;
        const y = 42 + (idx % 3) * 14 + Math.random() * 6;
        return {
          id: idx,
          name,
          color: PB_PALETTE[idx % PB_PALETTE.length],
          x,
          y,
          vx: (Math.random() - 0.5) * 45,
          vy: 15 + Math.random() * 20,
          r: PB_BALL_R,
          finished: false,
          finishRank: 0,
          progress: y / (PB_COURSE_H - 120)
        };
      });
      pbFinishedOrder = [];
      pbCurrentRaceRecorded = false;
      pbSimTime = 0;
      pbCamY = 0;
    }

    function pbResetCourseAndBalls() {
      stopPinballLoop();
      const ta = document.getElementById("pbNamesTextarea");
      if (ta) pbNamesRaw = ta.value;
      const names = pbParseNames(pbNamesRaw);
      pbBuildCourse(pbCourseType);
      pbInitBalls(names);
      pbRenderRankList();
      pbDrawAll();
    }

    function pbShuffleNames() {
      const ta = document.getElementById("pbNamesTextarea");
      const raw = ta ? ta.value : pbNamesRaw;
      const parts = pbParseNames(raw);
      for (let i = parts.length - 1; i > 0; i--) {
        const j = Math.floor(Math.random() * (i + 1));
        [parts[i], parts[j]] = [parts[j], parts[i]];
      }
      pbNamesRaw = parts.join(", ");
      if (ta) ta.value = pbNamesRaw;
      pbResetCourseAndBalls();
    }

    function pbStartRace() {
      pbEnsureAudio();
      const ta = document.getElementById("pbNamesTextarea");
      if (ta) pbNamesRaw = ta.value;
      const names = pbParseNames(pbNamesRaw);
      if (names.length < 2) {
        alert("참가자 이름을 2명 이상 입력해 주세요.");
        return;
      }
      stopPinballLoop();
      pbBuildCourse(pbCourseType);
      pbInitBalls(names);
      pbRunning = true;
      pbPrevNow = performance.now();
      pbRenderRankList();
      pbPlayTone(520, 0.08, "sine", 0.05);
      pbRafId = requestAnimationFrame(pbLoop);
    }

    function pbClosestPointOnSegment(px, py, x1, y1, x2, y2) {
      const dx = x2 - x1;
      const dy = y2 - y1;
      const lenSq = dx * dx + dy * dy;
      if (lenSq <= 1e-8) return { x: x1, y: y1 };
      let t = ((px - x1) * dx + (py - y1) * dy) / lenSq;
      t = Math.max(0, Math.min(1, t));
      return { x: x1 + t * dx, y: y1 + t * dy };
    }

    function pbStepPhysics(dt) {
      pbSimTime += dt;

      for (const m of pbMovers) {
        const prevX = m.x;
        m.x = m.baseX + Math.sin(pbSimTime * m.speed + m.phase) * m.ampX;
        m.vx = dt > 0 ? (m.x - prevX) / dt : 0;
      }
      for (const sp of pbSpinners) {
        sp.angle += sp.speed * dt;
      }
      for (const p of pbPegs) {
        if (p.flash > 0) p.flash = Math.max(0, p.flash - dt * 3.5);
      }
      for (const b of pbBumpers) {
        if (b.flash > 0) b.flash = Math.max(0, b.flash - dt * 3.2);
      }

      const subDt = dt / PB_SUBSTEPS;
      const goalY = PB_COURSE_H - 110;

      for (let step = 0; step < PB_SUBSTEPS; step++) {
        for (const ball of pbBalls) {
          if (ball.finished) continue;
          ball.vy += PB_GRAVITY * subDt;
          ball.vx *= Math.pow(0.992, subDt * 60);
          ball.vy *= Math.pow(0.994, subDt * 60);
          ball.x += ball.vx * subDt;
          ball.y += ball.vy * subDt;

          const jitterX = (Math.sin(pbSimTime * 19 + ball.id * 7.1) + Math.cos(pbSimTime * 13 + ball.id * 3.7)) * 18;
          ball.vx += jitterX * subDt;

          if (ball.x - ball.r < 24) {
            ball.x = 24 + ball.r;
            ball.vx = Math.abs(ball.vx) * 0.72 + 12;
          } else if (ball.x + ball.r > PB_COURSE_W - 24) {
            ball.x = PB_COURSE_W - 24 - ball.r;
            ball.vx = -Math.abs(ball.vx) * 0.72 - 12;
          }
          if (ball.y - ball.r < 0) {
            ball.y = ball.r;
            if (ball.vy < 0) ball.vy = Math.abs(ball.vy) * 0.5;
          }

          for (const seg of pbSegments) {
            const cp = pbClosestPointOnSegment(ball.x, ball.y, seg.x1, seg.y1, seg.x2, seg.y2);
            const dx = ball.x - cp.x;
            const dy = ball.y - cp.y;
            const dist = Math.hypot(dx, dy);
            const minDist = ball.r + 2;
            if (dist < minDist) {
              const nx = dist > 1e-6 ? dx / dist : 0;
              const ny = dist > 1e-6 ? dy / dist : -1;
              ball.x = cp.x + nx * minDist;
              ball.y = cp.y + ny * minDist;
              const vn = ball.vx * nx + ball.vy * ny;
              if (vn < 0) {
                ball.vx -= (1 + seg.rest) * vn * nx;
                ball.vy -= (1 + seg.rest) * vn * ny;
                if (seg.kind === "rail" && Math.abs(nx) > 0.25) {
                  ball.vx += (nx > 0 ? 1 : -1) * 42;
                }
              }
            }
          }

          for (const p of pbPegs) {
            const dx = ball.x - p.x;
            const dy = ball.y - p.y;
            const dist = Math.hypot(dx, dy);
            const minDist = ball.r + p.r;
            if (dist < minDist) {
              const nx = dist > 1e-6 ? dx / dist : 1;
              const ny = dist > 1e-6 ? dy / dist : 0;
              ball.x = p.x + nx * minDist;
              ball.y = p.y + ny * minDist;
              const vn = ball.vx * nx + ball.vy * ny;
              if (vn < 0) {
                ball.vx -= (1 + p.rest) * vn * nx;
                ball.vy -= (1 + p.rest) * vn * ny;
                ball.vx += (Math.random() - 0.5) * 48;
                p.flash = 1;
                pbPlayTone(640 + (ball.id % 6) * 65, 0.04, "triangle", 0.03);
              }
            }
          }

          for (const bmp of pbBumpers) {
            const dx = ball.x - bmp.x;
            const dy = ball.y - bmp.y;
            const dist = Math.hypot(dx, dy);
            const minDist = ball.r + bmp.r;
            if (dist < minDist) {
              const nx = dist > 1e-6 ? dx / dist : 0;
              const ny = dist > 1e-6 ? dy / dist : -1;
              ball.x = bmp.x + nx * minDist;
              ball.y = bmp.y + ny * minDist;
              const vn = ball.vx * nx + ball.vy * ny;
              if (vn < 0) {
                ball.vx -= (1 + bmp.rest) * vn * nx;
                ball.vy -= (1 + bmp.rest) * vn * ny;
              }
              const kick = 250;
              ball.vx += nx * kick;
              ball.vy += ny * kick;
              bmp.flash = 1;
              pbPlayTone(360, 0.07, "sine", 0.055);
            }
          }

          for (const sp of pbSpinners) {
            const cosA = Math.cos(sp.angle);
            const sinA = Math.sin(sp.angle);
            const x1 = sp.cx - cosA * sp.len;
            const y1 = sp.cy - sinA * sp.len;
            const x2 = sp.cx + cosA * sp.len;
            const y2 = sp.cy + sinA * sp.len;
            const cp = pbClosestPointOnSegment(ball.x, ball.y, x1, y1, x2, y2);
            const dx = ball.x - cp.x;
            const dy = ball.y - cp.y;
            const dist = Math.hypot(dx, dy);
            const minDist = ball.r + sp.halfThick;
            if (dist < minDist) {
              const nx = dist > 1e-6 ? dx / dist : 0;
              const ny = dist > 1e-6 ? dy / dist : -1;
              ball.x = cp.x + nx * minDist;
              ball.y = cp.y + ny * minDist;
              const relX = cp.x - sp.cx;
              const relY = cp.y - sp.cy;
              const barVx = -sp.speed * relY;
              const barVy = sp.speed * relX;
              const rvx = ball.vx - barVx;
              const rvy = ball.vy - barVy;
              const rvn = rvx * nx + rvy * ny;
              if (rvn < 0) {
                ball.vx -= 1.75 * rvn * nx;
                ball.vy -= 1.75 * rvn * ny;
                ball.vx += barVx * 0.25;
                ball.vy += barVy * 0.25;
                pbPlayTone(510, 0.045, "square", 0.025);
              }
            }
          }

          for (const mv of pbMovers) {
            const left = mv.x - mv.w * 0.5;
            const right = mv.x + mv.w * 0.5;
            const top = mv.y - mv.h * 0.5;
            const bottom = mv.y + mv.h * 0.5;
            const cx = Math.max(left, Math.min(ball.x, right));
            const cy = Math.max(top, Math.min(ball.y, bottom));
            const dx = ball.x - cx;
            const dy = ball.y - cy;
            const dist = Math.hypot(dx, dy);
            if (dist < ball.r) {
              const nx = dist > 1e-6 ? dx / dist : 0;
              const ny = dist > 1e-6 ? dy / dist : -1;
              ball.x = cx + nx * ball.r;
              ball.y = cy + ny * ball.r;
              const vn = (ball.vx - mv.vx) * nx + ball.vy * ny;
              if (vn < 0) {
                ball.vx -= 1.65 * vn * nx;
                ball.vy -= 1.65 * vn * ny;
                ball.vx += mv.vx * 0.35;
              }
            }
          }

          if (ball.y >= goalY && !ball.finished) {
            ball.finished = true;
            pbFinishedOrder.push(ball);
            ball.finishRank = pbFinishedOrder.length;
            pbPlayTone(780 + Math.min(400, ball.finishRank * 35), 0.09, "sine", 0.05);
          }
        }
      }

      for (const ball of pbBalls) {
        ball.progress = Math.max(0, Math.min(1, ball.y / goalY));
      }
      pbRecordFinishedRaceIfNeeded();
    }

    function pbGetLiveStandings() {
      const remaining = pbBalls
        .filter(b => !b.finished)
        .sort((a, b) => b.y - a.y);
      return [...pbFinishedOrder, ...remaining];
    }

    function pbRenderRankList() {
      const listEl = document.getElementById("pbRankList");
      const countEl = document.getElementById("pbRankCount");
      if (!listEl) return;
      const standings = pbGetLiveStandings();
      const total = standings.length;
      if (countEl) countEl.textContent = `${pbFinishedOrder.length}/${total} 완주`;
      if (!total) {
        listEl.innerHTML = `<div style="color:#64748b; font-size:12px;">참가자가 없습니다.</div>`;
        return;
      }
      listEl.innerHTML = standings.map((b, idx) => {
        const rank = idx + 1;
        const isWin = pbIsWinnerRank(rank, total);
        const statusTag = b.finished ? "완주" : `${Math.round(b.progress * 100)}%`;
        return `
          <div class="pb-rank-item ${isWin ? "winner" : ""}">
            <span class="pb-rank-badge">#${rank}</span>
            <span class="pb-rank-dot" style="background:${b.color};"></span>
            <span style="flex:1; overflow:hidden; text-overflow:ellipsis; white-space:nowrap;">${escapeHtml(b.name)}</span>
            <span style="font-size:10.5px; opacity:0.85;">${statusTag}</span>
          </div>
        `;
      }).join("");
    }

    function pbDrawAll() {
      const mainCanvas = document.getElementById("pbMainCanvas");
      const miniCanvas = document.getElementById("pbMiniCanvas");
      if (!mainCanvas || !miniCanvas) return;

      const dpr = window.devicePixelRatio || 1;
      const rect = mainCanvas.getBoundingClientRect();
      const cssW = Math.max(260, rect.width || mainCanvas.clientWidth || 680);
      const cssH = Math.max(400, rect.height || mainCanvas.clientHeight || 620);

      if (mainCanvas.width !== Math.round(cssW * dpr) || mainCanvas.height !== Math.round(cssH * dpr)) {
        mainCanvas.width = Math.round(cssW * dpr);
        mainCanvas.height = Math.round(cssH * dpr);
      }

      const ctx = mainCanvas.getContext("2d");
      ctx.save();
      ctx.scale(dpr, dpr);

      ctx.fillStyle = "#090d16";
      ctx.fillRect(0, 0, cssW, cssH);

      const scale = cssW / PB_COURSE_W;
      const viewWorldH = cssH / scale;
      const standings = pbGetLiveStandings();
      const leader = standings[0];
      const targetCamY = leader
        ? Math.max(0, Math.min(PB_COURSE_H - viewWorldH, leader.y - viewWorldH * 0.36))
        : 0;
      pbCamY += (targetCamY - pbCamY) * 0.14;

      ctx.save();
      ctx.scale(scale, scale);
      ctx.translate(0, -pbCamY);

      for (let gy = 0; gy < PB_COURSE_H; gy += 150) {
        ctx.strokeStyle = "rgba(148, 163, 184, 0.08)";
        ctx.lineWidth = 1;
        ctx.beginPath();
        ctx.moveTo(24, gy);
        ctx.lineTo(PB_COURSE_W - 24, gy);
        ctx.stroke();
      }

      for (const seg of pbSegments) {
        ctx.strokeStyle = seg.kind === "rail" ? "#60a5fa" : "#334155";
        ctx.lineWidth = seg.kind === "rail" ? 5 : 4;
        ctx.lineCap = "round";
        ctx.beginPath();
        ctx.moveTo(seg.x1, seg.y1);
        ctx.lineTo(seg.x2, seg.y2);
        ctx.stroke();
      }

      for (const p of pbPegs) {
        ctx.fillStyle = p.flash > 0 ? "#fde047" : "#94a3b8";
        ctx.beginPath();
        ctx.arc(p.x, p.y, p.r + p.flash * 2, 0, Math.PI * 2);
        ctx.fill();
      }

      for (const bmp of pbBumpers) {
        ctx.fillStyle = bmp.flash > 0 ? "#fb7185" : "#2563eb";
        ctx.strokeStyle = bmp.flash > 0 ? "#fef08a" : "#93c5fd";
        ctx.lineWidth = 2.5;
        ctx.beginPath();
        ctx.arc(bmp.x, bmp.y, bmp.r + bmp.flash * 3, 0, Math.PI * 2);
        ctx.fill();
        ctx.stroke();
      }

      for (const sp of pbSpinners) {
        const cosA = Math.cos(sp.angle);
        const sinA = Math.sin(sp.angle);
        const x1 = sp.cx - cosA * sp.len;
        const y1 = sp.cy - sinA * sp.len;
        const x2 = sp.cx + cosA * sp.len;
        const y2 = sp.cy + sinA * sp.len;
        ctx.strokeStyle = "#f59e0b";
        ctx.lineWidth = sp.halfThick * 2;
        ctx.lineCap = "round";
        ctx.beginPath();
        ctx.moveTo(x1, y1);
        ctx.lineTo(x2, y2);
        ctx.stroke();
      }

      for (const mv of pbMovers) {
        ctx.fillStyle = "#14b8a6";
        ctx.fillRect(mv.x - mv.w * 0.5, mv.y - mv.h * 0.5, mv.w, mv.h);
      }

      const goalY = PB_COURSE_H - 110;
      ctx.strokeStyle = "#facc15";
      ctx.lineWidth = 3;
      ctx.setLineDash([10, 8]);
      ctx.beginPath();
      ctx.moveTo(24, goalY);
      ctx.lineTo(PB_COURSE_W - 24, goalY);
      ctx.stroke();
      ctx.setLineDash([]);

      for (const ball of pbBalls) {
        ctx.fillStyle = ball.color;
        ctx.strokeStyle = "#0f172a";
        ctx.lineWidth = 2;
        ctx.beginPath();
        ctx.arc(ball.x, ball.y, ball.r, 0, Math.PI * 2);
        ctx.fill();
        ctx.stroke();

        ctx.font = "bold 11px 'Malgun Gothic', sans-serif";
        ctx.textAlign = "center";
        const labelW = ctx.measureText(ball.name).width + 8;
        ctx.fillStyle = "rgba(15, 23, 42, 0.82)";
        ctx.fillRect(ball.x - labelW * 0.5, ball.y - ball.r - 17, labelW, 14);
        ctx.fillStyle = "#f8fafc";
        ctx.fillText(ball.name, ball.x, ball.y - ball.r - 6);
      }

      ctx.restore();
      ctx.restore();

      const mCtx = miniCanvas.getContext("2d");
      const mw = miniCanvas.width;
      const mh = miniCanvas.height;
      mCtx.clearRect(0, 0, mw, mh);
      mCtx.fillStyle = "#0b1120";
      mCtx.fillRect(0, 0, mw, mh);

      const mScaleX = (mw - 12) / PB_COURSE_W;
      const mScaleY = (mh - 12) / PB_COURSE_H;
      const mScale = Math.min(mScaleX, mScaleY);
      const ox = (mw - PB_COURSE_W * mScale) * 0.5;
      const oy = (mh - PB_COURSE_H * mScale) * 0.5;

      mCtx.save();
      mCtx.translate(ox, oy);
      mCtx.scale(mScale, mScale);

      mCtx.strokeStyle = "#334155";
      mCtx.lineWidth = 8;
      for (const seg of pbSegments) {
        mCtx.beginPath();
        mCtx.moveTo(seg.x1, seg.y1);
        mCtx.lineTo(seg.x2, seg.y2);
        mCtx.stroke();
      }

      mCtx.fillStyle = "#64748b";
      for (const p of pbPegs) {
        mCtx.beginPath();
        mCtx.arc(p.x, p.y, 6, 0, Math.PI * 2);
        mCtx.fill();
      }

      mCtx.strokeStyle = "rgba(250, 204, 21, 0.55)";
      mCtx.lineWidth = 4;
      mCtx.strokeRect(24, pbCamY, PB_COURSE_W - 48, Math.min(PB_COURSE_H - pbCamY, viewWorldH));

      for (const ball of pbBalls) {
        mCtx.fillStyle = ball.color;
        mCtx.beginPath();
        mCtx.arc(ball.x, ball.y, 14, 0, Math.PI * 2);
        mCtx.fill();
      }

      mCtx.restore();
    }

    function pbLoop(now) {
      if (!pbRunning) return;
      const rawDt = Math.min(0.033, Math.max(0.001, (now - pbPrevNow) / 1000));
      pbPrevNow = now;
      pbStepPhysics(rawDt);
      pbDrawAll();
      pbRenderRankList();

      if (pbFinishedOrder.length >= pbBalls.length) {
        stopPinballLoop();
        pbDrawAll();
        pbRenderRankList();
        return;
      }
      pbRafId = requestAnimationFrame(pbLoop);
    }

    function renderPinballView() {
      const container = document.getElementById("mainContent");
      container.innerHTML = `
        <div class="pb-shell">
          <div class="pb-stage-wrap">
            <div class="pb-minimap-pane">
              <canvas id="pbMiniCanvas" width="140" height="540"></canvas>
            </div>
            <div class="pb-main-pane">
              <canvas id="pbMainCanvas"></canvas>
            </div>
            <div class="pb-rank-pane">
              <div class="pb-rank-header">
                <span>실시간 순위</span>
                <span id="pbRankCount" style="font-size:11px; color:#94a3b8;">0/0</span>
              </div>
              <div id="pbRankList"></div>
            </div>
          </div>

          <div class="pb-bottom-panel">
            <div>
              <div class="pb-box-label">
                <span>참가자 목록 (쉼표 또는 줄바꿈 구분)</span>
              </div>
              <textarea id="pbNamesTextarea" class="pb-textarea" oninput="pbNamesRaw = this.value">${escapeHtml(pbNamesRaw)}</textarea>
            </div>

            <div class="pb-options-box">
              <div class="pb-opt-row">
                <span class="pb-opt-title">맵 선택</span>
                <select id="pbCourseSelect" onchange="pbCourseType = this.value; pbResetCourseAndBalls();">
                  <option value="spiral" ${pbCourseType === "spiral" ? "selected" : ""}>운명의 트랙</option>
                  <option value="pinball" ${pbCourseType === "pinball" ? "selected" : ""}>핀볼 협곡</option>
                  <option value="gate" ${pbCourseType === "gate" ? "selected" : ""}>스윙 게이트</option>
                </select>
              </div>
              <div class="pb-opt-row">
                <span class="pb-opt-title">당첨 기준</span>
                <select id="pbWinModeSelect" onchange="pbWinMode = this.value; pbRenderRankList();">
                  <option value="first" ${pbWinMode === "first" ? "selected" : ""}>첫번째 완주</option>
                  <option value="last" ${pbWinMode === "last" ? "selected" : ""}>마지막 완주</option>
                  <option value="multi" ${pbWinMode === "multi" ? "selected" : ""}>상위 N명</option>
                </select>
                <input type="number" id="pbMultiCountInput" min="1" max="30" value="${pbMultiCount}" style="width:52px; text-align:right;" onchange="pbMultiCount = Math.max(1, parseInt(this.value, 10) || 1); pbRenderRankList();" />
              </div>
              <div class="pb-opt-row">
                <label class="pct-chk-label">
                  <input type="checkbox" id="pbSoundChk" ${pbSoundOn ? "checked" : ""} onchange="pbSoundOn = this.checked" />
                  <span>효과음 사용</span>
                </label>
              </div>
            </div>

            <div class="pb-actions-box">
              <div class="pb-btn-row">
                <button type="button" class="pb-btn pb-btn-shuffle" onclick="pbShuffleNames()">섞기</button>
                <button type="button" class="pb-btn pb-btn-start" onclick="pbStartRace()">출발</button>
              </div>
              <button type="button" class="pb-btn pb-btn-reset" onclick="pbResetCourseAndBalls()">코스/공 초기화</button>
            </div>
          </div>

          <div class="pb-history-panel">
            <div class="pb-history-top">
              <span class="pb-history-title">추첨 결과 기록 (세션 메모리)</span>
              <button type="button" class="pb-btn pb-btn-clear-all" onclick="pbClearSavedHistory()">기록 비우기</button>
            </div>
            <div class="pb-history-list" id="pbSavedHistoryList"></div>
          </div>
        </div>
      `;

      pbBuildCourse(pbCourseType);
      pbInitBalls(pbParseNames(pbNamesRaw));
      pbRenderRankList();
      pbRenderSavedRecords();
      pbDrawAll();
    }

    function getTierBoard() {
      if (!state || !state.data || !state.data.tier_board) {
        return {};
      }
      return state.data.tier_board;
    }

    function lookupAutoTier(playerName) {
      const target = String(playerName || "").trim();
      if (!target) return "";
      const board = getTierBoard();
      for (const tierName of (state.tiers || [])) {
        const list = board[tierName];
        if (Array.isArray(list) && list.includes(target)) {
          return tierName;
        }
      }
      return "";
    }

    function getTierStatRule(tierName) {
      const t = String(tierName || "").trim();
      if (!t) return null;
      if (t === "0티어") return { penalty: -16, target: 40 };
      if (t === "1티어 최상") return { penalty: -15, target: 38 };
      if (t === "1티어 상") return { penalty: -14, target: 36 };
      if (t === "1티어 중") return { penalty: -13, target: 34 };
      if (t === "1티어 하") return { penalty: -12, target: 32 };
      if (t === "2티어 최상") return { penalty: -11, target: 30 };
      if (t === "2티어 상") return { penalty: -10, target: 28 };
      if (t === "2티어 중") return { penalty: -9, target: 26 };
      if (t === "2티어 하") return { penalty: -8, target: 24 };
      if (t === "3티어 최상") return { penalty: -7, target: 22 };
      if (t === "3티어 상") return { penalty: -6, target: 20 };
      if (t === "3티어 중") return { penalty: -5, target: 18 };
      if (t === "3티어 하") return { penalty: -4, target: 16 };
      if (t === "4티어 최상") return { penalty: -3, target: 14 };
      if (t === "4티어 상") return { penalty: -2, target: 12 };
      if (t === "4티어 중") return { penalty: -1, target: 10 };
      if (t === "4티어 하") return { penalty: 0, target: 8 };
      if (t === "씨앗") return { penalty: 0, target: 6 };
      return null;
    }

    function addTierPlayerFromInput(tierName, inputEl) {
      if (!fullEdit || !inputEl) return;
      const cleanName = String(inputEl.value || "").trim();
      if (!cleanName) return;
      const board = getTierBoard();
      for (const tName of (state.tiers || [])) {
        if (Array.isArray(board[tName])) {
          board[tName] = board[tName].filter(n => n !== cleanName);
        }
      }
      if (!Array.isArray(board[tierName])) board[tierName] = [];
      board[tierName].push(cleanName);
      inputEl.value = "";
      queueItemPatch("tier_add_player", { tier: tierName, name: cleanName }, 40);
      renderTierBoardView(false);
    }

    function removeTierPlayer(tierName, playerName) {
      if (!fullEdit) return;
      const board = getTierBoard();
      if (Array.isArray(board[tierName])) {
        board[tierName] = board[tierName].filter(n => n !== playerName);
      }
      queueItemPatch("tier_remove_player", { tier: tierName, name: playerName }, 40);
      renderTierBoardView(false);
    }

    function renderTierBoardView(preserveFocus = false) {
      const focusSnap = preserveFocus ? getFocusSnapshot() : null;
      const board = getTierBoard();
      const groups = state.tier_groups || [];

      let groupsHtml = "";
      groups.forEach(grp => {
        const subTiers = grp.tiers || [];
        const colsClass = subTiers.length === 4 ? "cols-4" : "cols-1";
        let groupTotal = 0;

        const subColsHtml = subTiers.map(tName => {
          const list = Array.isArray(board[tName]) ? board[tName] : [];
          groupTotal += list.length;
          const addKey = `tier-add-${tName}`;
          const addVal = (focusSnap && focusSnap.fieldKey === addKey) ? focusSnap.value : "";

          const itemsHtml = list.map(pName => `
            <div class="vertical-member-item">
              <span class="vertical-member-name" title="${escapeHtml(pName)}">${escapeHtml(pName)}</span>
              ${fullEdit ? `<button type="button" class="chip-del" onclick="removeTierPlayer('${escapeHtml(tName)}', '${escapeHtml(pName)}')" title="삭제">×</button>` : ""}
            </div>
          `).join("");

          return `
            <div class="subtier-col">
              <div class="subtier-col-header" title="${escapeHtml(tName)}">${escapeHtml(tName)} (${list.length})</div>
              <div class="subtier-vertical-list">${itemsHtml}</div>
              ${fullEdit ? `
                <div class="subtier-add-box">
                  <input
                    type="text"
                    class="subtier-add-input"
                    data-field-key="${addKey}"
                    value="${escapeHtml(addVal)}"
                    placeholder="이름"
                    onkeydown="if(event.key==='Enter'){event.preventDefault();addTierPlayerFromInput('${escapeHtml(tName)}', this);}"
                  />
                  <button type="button" class="subtier-add-btn primary" onclick="addTierPlayerFromInput('${escapeHtml(tName)}', this.previousElementSibling)">+</button>
                </div>
              ` : ""}
            </div>
          `;
        }).join("");

        groupsHtml += `
          <div class="tier-group-card">
            <div class="tier-group-banner">
              <span>${escapeHtml(grp.group)}</span>
              <span class="tier-group-count">${groupTotal}명</span>
            </div>
            <div class="subtier-cols ${colsClass}">${subColsHtml}</div>
          </div>
        `;
      });

      document.getElementById("mainContent").innerHTML = `
        <div class="tier-groups-wrap">${groupsHtml}</div>
      `;

      if (preserveFocus) {
        restoreFocusSnapshot(focusSnap);
      }
    }

    function getModeMeta(modeKey) {
      return (state.modes_meta || []).find(m => m.key === modeKey) || { key: modeKey, label: modeKey, max_members: 4 };
    }

    function getModeData(modeKey) {
      if (!state || !state.data || !state.data.modes) {
        return { team_count: 2, teams: [] };
      }
      if (!state.data.modes[modeKey]) {
        state.data.modes[modeKey] = { team_count: 2, teams: [] };
      }
      return state.data.modes[modeKey];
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
      const tObj = mData.teams[tIdx];
      if (!tObj.name || !String(tObj.name).trim()) {
        tObj.name = `TEAM ${tIdx + 1}`;
      }
      if (!Array.isArray(tObj.members)) tObj.members = [];
      return tObj;
    }

    function ensureTeamMemberSlot(modeKey, tIdx, sIdx) {
      const tObj = ensureTeamObject(modeKey, tIdx);
      while (tObj.members.length <= sIdx) {
        const idx = tObj.members.length;
        tObj.members.push({
          slot: idx + 1,
          name: "",
          tier: "",
          penalty: 0,
          handicap: 0,
          personal_target: 0
        });
      }
      const mObj = tObj.members[sIdx];
      mObj.slot = sIdx + 1;
      if (mObj.name === undefined || mObj.name === null) mObj.name = "";
      if (mObj.tier === undefined || mObj.tier === null) mObj.tier = "";
      if (mObj.penalty === undefined || mObj.penalty === null || Number.isNaN(Number(mObj.penalty))) mObj.penalty = 0;
      if (mObj.handicap === undefined || mObj.handicap === null || Number.isNaN(Number(mObj.handicap))) mObj.handicap = 0;
      if (mObj.personal_target === undefined || mObj.personal_target === null || Number.isNaN(Number(mObj.personal_target))) mObj.personal_target = 0;
      return mObj;
    }

    function getActiveMembersForTeam(modeKey, tIdx) {
      const meta = getModeMeta(modeKey);
      const maxMem = meta.max_members || 4;
      const tObj = ensureTeamObject(modeKey, tIdx);
      const result = [];
      for (let s = 0; s < maxMem; s++) {
        const m = ensureTeamMemberSlot(modeKey, tIdx, s);
        const cleanName = (m.name || "").trim();
        if (cleanName) {
          result.push({
            slotIndex: s,
            slot: s + 1,
            name: cleanName,
            tier: m.tier || "",
            penalty: Number(m.penalty) || 0,
            handicap: Number(m.handicap) || 0,
            personal_target: Math.max(0, Number(m.personal_target) || 0)
          });
        }
      }
      return result;
    }

    function computeTeamSummary(modeKey, tIdx) {
      const active = getActiveMembersForTeam(modeKey, tIdx);
      const totalPenalty = active.reduce((acc, m) => acc + (Number(m.penalty) || 0), 0);
      const totalTarget = active.reduce((acc, m) => acc + (Number(m.personal_target) || 0), 0);
      return {
        activeCount: active.length,
        totalPenalty,
        totalTarget,
        text: `인원 ${active.length}명 · 감점 ${totalPenalty} · 목표 ${totalTarget}`
      };
    }

    function onModeTeamCountChange(modeKey, val) {
      if (!fullEdit) return;
      const parsed = parseInt(val, 10);
      const count = Math.max(2, Math.min(10, Number.isNaN(parsed) ? 2 : parsed));
      const mData = getModeData(modeKey);
      mData.team_count = count;
      queueItemPatch("mode_team_count", { mode: modeKey, team_count: count }, 60);
      renderModeView(modeKey, true);
    }

    function onModeTeamNameInput(modeKey, tIdx, val) {
      if (!fullEdit) return;
      const tObj = ensureTeamObject(modeKey, tIdx);
      tObj.name = val;
      queueItemPatch("mode_team_name", {
        mode: modeKey,
        t_idx: tIdx,
        name: (val || "").trim() || `TEAM ${tIdx + 1}`
      }, 120);
    }

    function onModeMemberNameInput(modeKey, tIdx, sIdx, val, rowEl) {
      if (!fullEdit) return;
      const mObj = ensureTeamMemberSlot(modeKey, tIdx, sIdx);
      const cleanName = (val || "").trim();
      mObj.name = cleanName;
      queueItemPatch("mode_member_field", {
        mode: modeKey,
        t_idx: tIdx,
        s_idx: sIdx,
        field: "name",
        value: cleanName
      }, 120);

      if (cleanName) {
        const autoTier = lookupAutoTier(cleanName);
        if (autoTier && mObj.tier !== autoTier) {
          mObj.tier = autoTier;
          queueItemPatch("mode_member_field", {
            mode: modeKey,
            t_idx: tIdx,
            s_idx: sIdx,
            field: "tier",
            value: autoTier
          }, 120);
          if (rowEl) {
            const tierSel = rowEl.querySelector('select[data-role="tier"]');
            if (tierSel) tierSel.value = autoTier;
          }
          const rule = getTierStatRule(autoTier);
          if (rule) {
            mObj.penalty = rule.penalty;
            mObj.personal_target = rule.target;
            queueItemPatch("mode_member_field", {
              mode: modeKey,
              t_idx: tIdx,
              s_idx: sIdx,
              field: "penalty",
              value: rule.penalty
            }, 120);
            queueItemPatch("mode_member_field", {
              mode: modeKey,
              t_idx: tIdx,
              s_idx: sIdx,
              field: "personal_target",
              value: rule.target
            }, 120);
            if (rowEl) {
              const penInp = rowEl.querySelector('input[data-role="penalty"]');
              const tgtInp = rowEl.querySelector('input[data-role="personal_target"]');
              if (penInp) penInp.value = rule.penalty;
              if (tgtInp) tgtInp.value = rule.target;
            }
          }
        }
      }
      refreshTeamSummaryDom(modeKey, tIdx);
    }

    function onModeMemberTierChange(modeKey, tIdx, sIdx, tierVal, rowEl) {
      if (!fullEdit) return;
      const mObj = ensureTeamMemberSlot(modeKey, tIdx, sIdx);
      mObj.tier = tierVal;
      queueItemPatch("mode_member_field", {
        mode: modeKey,
        t_idx: tIdx,
        s_idx: sIdx,
        field: "tier",
        value: tierVal
      }, 80);

      const rule = getTierStatRule(tierVal);
      if (rule) {
        mObj.penalty = rule.penalty;
        mObj.personal_target = rule.target;
        queueItemPatch("mode_member_field", {
          mode: modeKey,
          t_idx: tIdx,
          s_idx: sIdx,
          field: "penalty",
          value: rule.penalty
        }, 80);
        queueItemPatch("mode_member_field", {
          mode: modeKey,
          t_idx: tIdx,
          s_idx: sIdx,
          field: "personal_target",
          value: rule.target
        }, 80);
        if (rowEl) {
          const penInp = rowEl.querySelector('input[data-role="penalty"]');
          const tgtInp = rowEl.querySelector('input[data-role="personal_target"]');
          if (penInp) penInp.value = rule.penalty;
          if (tgtInp) tgtInp.value = rule.target;
        }
      }
      refreshTeamSummaryDom(modeKey, tIdx);
    }

    function onModeMemberNumInput(modeKey, tIdx, sIdx, field, rawVal) {
      if (!fullEdit) return;
      const mObj = ensureTeamMemberSlot(modeKey, tIdx, sIdx);
      const parsed = parseFloat(rawVal);
      const cleanNum = Number.isNaN(parsed) ? 0 : (field === "personal_target" ? Math.max(0, parsed) : parsed);
      mObj[field] = cleanNum;
      queueItemPatch("mode_member_field", {
        mode: modeKey,
        t_idx: tIdx,
        s_idx: sIdx,
        field,
        value: cleanNum
      }, 120);
      refreshTeamSummaryDom(modeKey, tIdx);
    }

    function refreshTeamSummaryDom(modeKey, tIdx) {
      const sum = computeTeamSummary(modeKey, tIdx);
      const tObj = ensureTeamObject(modeKey, tIdx);
      tObj.summary = sum.text;
      const el = document.getElementById(`teamSummary-${modeKey}-${tIdx}`);
      if (el) el.textContent = sum.text;
    }

    function toggleTeamComplete(modeKey, tIdx) {
      if (!fullEdit) return;
      const tObj = ensureTeamObject(modeKey, tIdx);
      const nextCompleted = !Boolean(tObj.completed);
      const sum = computeTeamSummary(modeKey, tIdx);
      tObj.completed = nextCompleted;
      tObj.summary = sum.text;
      if (nextCompleted) {
        tObj.completed_summary = {
          team_name: (tObj.name || "").trim() || `TEAM ${tIdx + 1}`,
          active_count: sum.activeCount,
          total_penalty: sum.totalPenalty,
          total_target: sum.totalTarget,
          text: sum.text
        };
      } else {
        tObj.completed_summary = null;
      }

      const patchPayload = {
        mode: modeKey,
        t_idx: tIdx,
        completed: tObj.completed,
        completed_summary: tObj.completed_summary
      };
      if (nextCompleted && sum.totalTarget > 0) {
        patchPayload.target_score = sum.totalTarget;
        const sb = getScoreboardData();
        sb.team_targets_by_mode = sb.team_targets_by_mode || { solo: {}, duo: {}, squad: {} };
        sb.team_targets_by_mode[modeKey] = sb.team_targets_by_mode[modeKey] || {};
        sb.team_targets_by_mode[modeKey][`t${tIdx}`] = sum.totalTarget;
      }
      queueItemPatch("mode_team_complete", patchPayload, 60);
      renderModeView(modeKey, true);
    }

    function renderModeView(modeKey, preserveFocus = false) {
      const focusSnap = preserveFocus ? getFocusSnapshot() : null;
      const meta = getModeMeta(modeKey);
      const mData = getModeData(modeKey);
      const teamCount = Math.max(2, Math.min(10, parseInt(mData.team_count, 10) || 2));
      const maxMem = meta.max_members || 4;

      let teamsHtml = "";
      for (let t = 0; t < teamCount; t++) {
        const tObj = ensureTeamObject(modeKey, t);
        const sum = computeTeamSummary(modeKey, t);
        const isDone = Boolean(tObj.completed);
        const tNameKey = `mode-tname-${modeKey}-${t}`;
        const tNameVal = (focusSnap && focusSnap.fieldKey === tNameKey)
          ? focusSnap.value
          : ((tObj.name || "").trim() || `TEAM ${t + 1}`);

        let membersHtml = "";
        for (let s = 0; s < maxMem; s++) {
          const mObj = ensureTeamMemberSlot(modeKey, t, s);
          const mNameKey = `mode-mname-${modeKey}-${t}-${s}`;
          const mPenKey = `mode-mpen-${modeKey}-${t}-${s}`;
          const mTgtKey = `mode-mtgt-${modeKey}-${t}-${s}`;

          const mNameVal = (focusSnap && focusSnap.fieldKey === mNameKey) ? focusSnap.value : (mObj.name || "");
          const mPenVal = (focusSnap && focusSnap.fieldKey === mPenKey) ? focusSnap.value : mObj.penalty;
          const mTgtVal = (focusSnap && focusSnap.fieldKey === mTgtKey) ? focusSnap.value : mObj.personal_target;

          membersHtml += `
            <div class="member-row" data-t="${t}" data-s="${s}">
              <span class="slot-label">#${s + 1}</span>
              <input
                type="text"
                class="member-name"
                data-field-key="${mNameKey}"
                value="${escapeHtml(mNameVal)}"
                placeholder="선수 이름"
                ${fullEdit ? "" : "disabled"}
                oninput="onModeMemberNameInput('${modeKey}', ${t}, ${s}, this.value, this.closest('.member-row'))"
              />
              <span class="field-label">티어</span>
              <select
                data-role="tier"
                ${fullEdit ? "" : "disabled"}
                onchange="onModeMemberTierChange('${modeKey}', ${t}, ${s}, this.value, this.closest('.member-row'))"
              >
                <option value="">선택</option>
                ${(state.tiers || []).map(tr => `<option value="${escapeHtml(tr)}" ${tr === mObj.tier ? "selected" : ""}>${escapeHtml(tr)}</option>`).join("")}
              </select>
              <span class="field-label">감점</span>
              <input
                type="number"
                step="any"
                class="stat-num-input"
                data-role="penalty"
                data-field-key="${mPenKey}"
                value="${escapeHtml(String(mPenVal))}"
                ${fullEdit ? "" : "disabled"}
                oninput="onModeMemberNumInput('${modeKey}', ${t}, ${s}, 'penalty', this.value)"
              />
              <span class="field-label">목표</span>
              <input
                type="number"
                step="any"
                min="0"
                class="stat-num-input"
                data-role="personal_target"
                data-field-key="${mTgtKey}"
                value="${escapeHtml(String(mTgtVal))}"
                ${fullEdit ? "" : "disabled"}
                oninput="onModeMemberNumInput('${modeKey}', ${t}, ${s}, 'personal_target', this.value)"
              />
            </div>
          `;
        }

        teamsHtml += `
          <div class="card ${isDone ? "is-completed-team" : ""}">
            <div class="team-header">
              <div class="team-title-group">
                <span class="team-badge">${t + 1}팀</span>
                <input
                  type="text"
                  data-field-key="${tNameKey}"
                  value="${escapeHtml(tNameVal)}"
                  style="width:170px; font-weight:800;"
                  ${fullEdit ? "" : "disabled"}
                  oninput="onModeTeamNameInput('${modeKey}', ${t}, this.value)"
                />
                ${isDone ? `<span class="done-pill">세팅 완료</span>` : ""}
              </div>
              <div class="team-right">
                <span class="summary-text" id="teamSummary-${modeKey}-${t}">${escapeHtml(sum.text)}</span>
                <button
                  type="button"
                  class="complete-btn ${isDone ? "is-done" : ""}"
                  ${fullEdit ? "" : "disabled"}
                  onclick="toggleTeamComplete('${modeKey}', ${t})"
                >${isDone ? "완료됨 (취소)" : "세팅 완료"}</button>
              </div>
            </div>
            <div>${membersHtml}</div>
          </div>
        `;
      }

      document.getElementById("mainContent").innerHTML = teamsHtml;

      if (preserveFocus) {
        restoreFocusSnapshot(focusSnap);
      }
    }

    function getScoreboardData() {
      if (!state || !state.data || !state.data.scoreboard) {
        return {
          active_team_mode: "solo",
          view_style: "table",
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
      return state.data.scoreboard;
    }

    function getActiveScoreboardMode() {
      const sb = getScoreboardData();
      const m = sb.active_team_mode;
      return ["solo", "duo", "squad"].includes(m) ? m : "solo";
    }

    function getTeamTargetScore(modeKey, tIdx) {
      const sb = getScoreboardData();
      const map = (sb.team_targets_by_mode && sb.team_targets_by_mode[modeKey]) || {};
      const val = map[`t${tIdx}`];
      const num = parseInt(val, 10);
      if (!Number.isNaN(num) && num > 0) return num;
      return Math.max(1, parseInt(sb.target_score, 10) || 300);
    }

    function getTeamBulpanCount(modeKey, tIdx) {
      if (!hasBulpanFeature(currentChannel)) return 0;
      const sb = getScoreboardData();
      const map = (sb.team_bulpan_by_mode && sb.team_bulpan_by_mode[modeKey]) || {};
      const num = parseInt(map[`t${tIdx}`], 10);
      return Number.isNaN(num) ? 0 : Math.max(0, num);
    }

    function getRoundEntry(modeKey, tIdx, rNum) {
      const sb = getScoreboardData();
      sb.rounds_by_mode = sb.rounds_by_mode || {};
      sb.rounds_by_mode[modeKey] = sb.rounds_by_mode[modeKey] || {};
      const tKey = `t${tIdx}`;
      sb.rounds_by_mode[modeKey][tKey] = sb.rounds_by_mode[modeKey][tKey] || {};
      const rKey = `r${rNum}`;
      if (!sb.rounds_by_mode[modeKey][tKey][rKey] || typeof sb.rounds_by_mode[modeKey][tKey][rKey] !== "object") {
        sb.rounds_by_mode[modeKey][tKey][rKey] = {
          map_name: "",
          kills: [],
          deaths: [],
          big_map: false,
          small_map: false
        };
      }
      const entry = sb.rounds_by_mode[modeKey][tKey][rKey];
      if (!Array.isArray(entry.kills)) entry.kills = [];
      if (!Array.isArray(entry.deaths)) entry.deaths = [];
      return entry;
    }

    function getKillVal(entry, sIdx) {
      if (!entry || !Array.isArray(entry.kills)) return "";
      const v = entry.kills[sIdx];
      return (v === undefined || v === null) ? "" : v;
    }

    function isDeathChecked(entry, sIdx) {
      if (!entry || !Array.isArray(entry.deaths)) return false;
      return Boolean(entry.deaths[sIdx]);
    }

    function getMapBonusPoints(entry) {
      const sb = getScoreboardData();
      const bigPts = Number(sb.big_map_points) || 0;
      const smallPts = Number(sb.small_map_points) || 0;
      let bonus = 0;
      if (entry && entry.big_map) bonus += bigPts;
      if (entry && entry.small_map) bonus += smallPts;
      return bonus;
    }

    function computeRoundScoreForTeam(modeKey, tIdx, rNum, activeMembers) {
      const entry = getRoundEntry(modeKey, tIdx, rNum);
      let killSum = 0;
      activeMembers.forEach(m => {
        const raw = getKillVal(entry, m.slotIndex);
        const num = parseFloat(raw);
        if (!Number.isNaN(num)) killSum += num;
      });
      const bonus = getMapBonusPoints(entry);
      return killSum + bonus;
    }

    function computeTeamScoreboardStats(modeKey, tIdx) {
      const activeMembers = getActiveMembersForTeam(modeKey, tIdx);
      const maxRounds = state.max_rounds || 50;
      const memberKills = activeMembers.map(() => 0);
      const memberDeaths = activeMembers.map(() => 0);
      let roundsTotal = 0;
      let bonusTotal = 0;

      for (let r = 1; r <= maxRounds; r++) {
        const entry = getRoundEntry(modeKey, tIdx, r);
        bonusTotal += getMapBonusPoints(entry);
        activeMembers.forEach((m, idx) => {
          const raw = getKillVal(entry, m.slotIndex);
          const num = parseFloat(raw);
          if (!Number.isNaN(num)) {
            memberKills[idx] += num;
            roundsTotal += num;
          }
          if (isDeathChecked(entry, m.slotIndex)) {
            memberDeaths[idx] += 1;
          }
        });
      }

      roundsTotal += bonusTotal;
      const penaltyTotal = activeMembers.reduce((acc, m) => acc + (Number(m.penalty) || 0), 0);
      const finalScore = roundsTotal + penaltyTotal;
      const targetScore = getTeamTargetScore(modeKey, tIdx);
      const teamPct = targetScore > 0 ? Math.max(0, (finalScore / targetScore) * 100) : 0;

      const memberStats = activeMembers.map((m, idx) => {
        const k = memberKills[idx];
        const d = memberDeaths[idx];
        const pTarget = m.personal_target || 0;
        const pPct = pTarget > 0 ? Math.max(0, (k / pTarget) * 100) : 0;
        return {
          ...m,
          kills: k,
          deaths: d,
          pct: pPct
        };
      });

      return {
        activeMembers,
        memberStats,
        roundsTotal,
        bonusTotal,
        penaltyTotal,
        finalScore,
        targetScore,
        teamPct,
        bulpanCount: getTeamBulpanCount(modeKey, tIdx)
      };
    }

    function switchScoreboardTeamMode(mKey) {
      if (!["solo", "duo", "squad"].includes(mKey)) return;
      const sb = getScoreboardData();
      sb.active_team_mode = mKey;
      queueItemPatch("sb_meta", { active_team_mode: mKey }, 40);
      renderSettingsBar();
      renderScoreboardView(false);
    }

    function switchScoreboardViewStyle(styleKey) {
      if (!["table", "board"].includes(styleKey)) return;
      localViewStyle = styleKey;
      const sb = getScoreboardData();
      sb.view_style = styleKey;
      queueItemPatch("sb_meta", { view_style: styleKey }, 40);
      renderSettingsBar();
      renderScoreboardView(false);
    }

    function toggleScoreboardPctOption(kind, checked) {
      const sb = getScoreboardData();
      if (kind === "team") {
        sb.show_team_pct = Boolean(checked);
        queueItemPatch("sb_meta", { show_team_pct: sb.show_team_pct }, 40);
      } else if (kind === "personal") {
        sb.show_personal_pct = Boolean(checked);
        queueItemPatch("sb_meta", { show_personal_pct: sb.show_personal_pct }, 40);
      }
      renderScoreboardView(true);
    }

    function onScoreboardGlobalRuleInput(field, rawVal) {
      const sb = getScoreboardData();
      const parsed = parseInt(rawVal, 10);
      if (field === "target_score") {
        sb.target_score = Math.max(1, Math.min(999999, Number.isNaN(parsed) ? 300 : parsed));
        queueItemPatch("sb_meta", { target_score: sb.target_score }, 120);
      } else if (field === "big_map_points") {
        sb.big_map_points = Math.max(0, Math.min(999, Number.isNaN(parsed) ? 8 : parsed));
        queueItemPatch("sb_meta", { big_map_points: sb.big_map_points }, 120);
      } else if (field === "small_map_points") {
        sb.small_map_points = Math.max(0, Math.min(999, Number.isNaN(parsed) ? 5 : parsed));
        queueItemPatch("sb_meta", { small_map_points: sb.small_map_points }, 120);
      }
      refreshScoreboardCalculatedCells(getActiveScoreboardMode());
    }

    function onTeamTargetInput(modeKey, tIdx, rawVal) {
      const sb = getScoreboardData();
      const parsed = parseInt(rawVal, 10);
      const val = Math.max(1, Math.min(999999, Number.isNaN(parsed) ? (sb.target_score || 300) : parsed));
      sb.team_targets_by_mode = sb.team_targets_by_mode || { solo: {}, duo: {}, squad: {} };
      sb.team_targets_by_mode[modeKey] = sb.team_targets_by_mode[modeKey] || {};
      sb.team_targets_by_mode[modeKey][`t${tIdx}`] = val;
      queueItemPatch("sb_team_target", { mode: modeKey, t_idx: tIdx, value: val }, 120);
      refreshScoreboardCalculatedCells(modeKey);
    }

    function onTeamBulpanInput(modeKey, tIdx, rawVal) {
      if (!hasBulpanFeature(currentChannel)) return;
      const sb = getScoreboardData();
      const parsed = parseInt(rawVal, 10);
      const val = Math.max(0, Math.min(9999, Number.isNaN(parsed) ? 0 : parsed));
      sb.team_bulpan_by_mode = sb.team_bulpan_by_mode || { solo: {}, duo: {}, squad: {} };
      sb.team_bulpan_by_mode[modeKey] = sb.team_bulpan_by_mode[modeKey] || {};
      sb.team_bulpan_by_mode[modeKey][`t${tIdx}`] = val;
      queueItemPatch("sb_team_bulpan", { mode: modeKey, t_idx: tIdx, value: val }, 120);
      refreshScoreboardCalculatedCells(modeKey);
    }

    function onMapNameInput(modeKey, tIdx, rNum, val) {
      const entry = getRoundEntry(modeKey, tIdx, rNum);
      entry.map_name = val;
      queueItemPatch("sb_map_name", { mode: modeKey, t_idx: tIdx, r_num: rNum, value: val }, 150);
    }

    function onKillInput(modeKey, tIdx, rNum, sIdx, val) {
      const entry = getRoundEntry(modeKey, tIdx, rNum);
      while (entry.kills.length <= sIdx) entry.kills.push("");
      const trimmed = String(val ?? "").trim();
      if (trimmed === "") {
        entry.kills[sIdx] = "";
      } else {
        const num = parseFloat(trimmed);
        entry.kills[sIdx] = Number.isNaN(num) ? "" : num;
      }
      queueItemPatch("sb_kill", {
        mode: modeKey,
        t_idx: tIdx,
        r_num: rNum,
        s_idx: sIdx,
        value: entry.kills[sIdx]
      }, 100);
      refreshScoreboardCalculatedCells(modeKey);
    }

    function onDeathChange(modeKey, tIdx, rNum, sIdx, checked) {
      const entry = getRoundEntry(modeKey, tIdx, rNum);
      while (entry.deaths.length <= sIdx) entry.deaths.push(false);
      entry.deaths[sIdx] = Boolean(checked);
      queueItemPatch("sb_death", {
        mode: modeKey,
        t_idx: tIdx,
        r_num: rNum,
        s_idx: sIdx,
        checked: entry.deaths[sIdx]
      }, 60);
      refreshScoreboardCalculatedCells(modeKey);
    }

    function onMapCheckboxChange(modeKey, tIdx, rNum, field, checked) {
      if (!["big_map", "small_map"].includes(field)) return;
      const entry = getRoundEntry(modeKey, tIdx, rNum);
      entry[field] = Boolean(checked);
      queueItemPatch("sb_map", {
        mode: modeKey,
        t_idx: tIdx,
        r_num: rNum,
        field,
        checked: entry[field]
      }, 60);
      refreshScoreboardCalculatedCells(modeKey);
    }

    function resetSingleTeamScoreboard(modeKey, tIdx) {
      if (!fullEdit) return;
      if (!confirm(`${tIdx + 1}팀의 라운드 기록을 초기화할까요?`)) return;
      const sb = getScoreboardData();
      sb.rounds_by_mode = sb.rounds_by_mode || {};
      sb.rounds_by_mode[modeKey] = sb.rounds_by_mode[modeKey] || {};
      sb.rounds_by_mode[modeKey][`t${tIdx}`] = {};
      sb.team_bulpan_by_mode = sb.team_bulpan_by_mode || {};
      sb.team_bulpan_by_mode[modeKey] = sb.team_bulpan_by_mode[modeKey] || {};
      sb.team_bulpan_by_mode[modeKey][`t${tIdx}`] = 0;
      queueItemPatch("sb_reset_team", { mode: modeKey, t_idx: tIdx }, 40);
      renderScoreboardView(false);
    }

    function refreshScoreboardCalculatedCells(modeKey) {
      const sb = getScoreboardData();
      const showTeamPct = Boolean(sb.show_team_pct);
      const showPersonalPct = Boolean(sb.show_personal_pct);
      const mData = getModeData(modeKey);
      const teamCount = Math.max(2, Math.min(10, parseInt(mData.team_count, 10) || 2));
      const maxRounds = state.max_rounds || 50;

      const allStats = [];
      for (let t = 0; t < teamCount; t++) {
        const tObj = ensureTeamObject(modeKey, t);
        const stats = computeTeamScoreboardStats(modeKey, t);
        allStats.push({ tIdx: t, name: (tObj.name || "").trim() || `TEAM ${t + 1}`, stats });

        for (let r = 1; r <= maxRounds; r++) {
          const rSumEl = document.getElementById(`rsum-${modeKey}-${t}-${r}`);
          if (rSumEl) {
            rSumEl.textContent = String(computeRoundScoreForTeam(modeKey, t, r, stats.activeMembers));
          }
        }

        const totalsEl = document.getElementById(`sbTotals-${modeKey}-${t}`);
        if (totalsEl) {
          totalsEl.innerHTML = buildTeamTotalsHtml(stats, showTeamPct);
        }

        const boardWrap = document.getElementById(`sbBoardWrap-${modeKey}-${t}`);
        if (boardWrap) {
          boardWrap.innerHTML = buildMefunCkBoardHtml(modeKey, t, teamCount, stats, showTeamPct, showPersonalPct, []);
        }
      }

      const ranked = [...allStats].sort((a, b) => b.stats.finalScore - a.stats.finalScore);
      for (let t = 0; t < teamCount; t++) {
        const boardWrap = document.getElementById(`sbBoardWrap-${modeKey}-${t}`);
        if (boardWrap) {
          boardWrap.innerHTML = buildMefunCkBoardHtml(modeKey, t, teamCount, allStats[t].stats, showTeamPct, showPersonalPct, ranked);
        }
      }

      const summaryGrid = document.getElementById("sbSummaryGrid");
      if (summaryGrid) {
        summaryGrid.innerHTML = buildSummaryCardsHtml(ranked, showTeamPct);
      }
    }

    function buildTeamTotalsHtml(stats, showTeamPct) {
      const pctPart = showTeamPct ? ` <span class="sb-pct-pill">${stats.teamPct.toFixed(1)}%</span>` : "";
      return `점수 ${stats.finalScore} / 목표 ${stats.targetScore}${pctPart}`;
    }

    function buildSummaryCardsHtml(ranked, showTeamPct) {
      return ranked.map((item, idx) => {
        const pctBadge = showTeamPct
          ? `<span class="sb-mini-pct-pill">${item.stats.teamPct.toFixed(1)}%</span>`
          : "";
        return `
          <div class="sb-mini-card">
            <span class="sb-mini-name">#${idx + 1} ${escapeHtml(item.name)}</span>
            <span class="sb-mini-right">
              <span class="sb-mini-score">${item.stats.finalScore}점</span>
              ${pctBadge}
            </span>
          </div>
        `;
      }).join("");
    }

    function buildMefunCkBoardHtml(modeKey, tIdx, teamCount, stats, showTeamPct, showPersonalPct, rankedList) {
      const tObj = ensureTeamObject(modeKey, tIdx);
      const teamName = (tObj.name || "").trim() || `TEAM ${tIdx + 1}`;
      const accentColor = getTeamAccentColor(tIdx);

      let list = rankedList;
      if (!list || !list.length) {
        list = [];
        for (let i = 0; i < teamCount; i++) {
          const obj = ensureTeamObject(modeKey, i);
          list.push({
            tIdx: i,
            name: (obj.name || "").trim() || `TEAM ${i + 1}`,
            stats: computeTeamScoreboardStats(modeKey, i)
          });
        }
        list.sort((a, b) => b.stats.finalScore - a.stats.finalScore);
      }

      const myRank = list.findIndex(x => x.tIdx === tIdx) + 1;
      const membersHtml = stats.memberStats.length
        ? stats.memberStats.map(m => {
            const pPctStr = showPersonalPct && m.personal_target > 0
              ? ` (${m.pct.toFixed(1)}%)`
              : "";
            return `
              <div class="mefun-ck-member-row">
                <span class="mefun-ck-member-name">${escapeHtml(m.name)}${m.tier ? ` · ${escapeHtml(m.tier)}` : ""}</span>
                <span class="mefun-ck-member-score">${m.kills}킬 / ${m.deaths}데스${pPctStr}</span>
              </div>
            `;
          }).join("")
        : `<div class="mefun-ck-member-row"><span class="mefun-ck-member-name" style="color:#64748b;">등록된 선수가 없습니다.</span></div>`;

      const rivalsHtml = list.map((row, rIdx) => {
        const isMine = row.tIdx === tIdx;
        const pctTxt = showTeamPct ? `${row.stats.teamPct.toFixed(1)}%` : "";
        return `
          <div class="mefun-ck-rival-row ${isMine ? "is-my-team" : ""}">
            <div class="mefun-ck-rival-left">
              <span class="mefun-ck-rank">${rIdx + 1}위</span>
              <span class="mefun-ck-rival-name">${escapeHtml(row.name)}</span>
            </div>
            <span class="mefun-ck-rival-score">${row.stats.finalScore}점</span>
            <span class="mefun-ck-rival-pct">${pctTxt}</span>
          </div>
        `;
      }).join("");

      const bulpanBlock = hasBulpanFeature(currentChannel)
        ? `<div class="mefun-ck-stat-cell"><div class="mefun-ck-small-lbl">불판</div><div class="mefun-ck-big-val">${stats.bulpanCount}</div></div>`
        : `<div class="mefun-ck-stat-cell"><div class="mefun-ck-small-lbl">감점 합계</div><div class="mefun-ck-big-val">${stats.penaltyTotal}</div></div>`;

      return `
        <div class="mefun-ck-shell board-fixed-light" style="--team-accent-bg:${accentColor};">
          <div class="mefun-ck-grid">
            <div class="mefun-ck-left">
              <div class="mefun-ck-goal-top">
                <div class="mefun-ck-small-lbl">${escapeHtml(teamName)} 목표</div>
                <div class="mefun-ck-big-val">${stats.targetScore}점</div>
              </div>
              <div class="mefun-ck-left-body">
                <div class="mefun-ck-members">${membersHtml}</div>
                <div class="mefun-ck-bonus-foot">
                  <span>맵 보너스 합계</span>
                  <span>+${stats.bonusTotal}점</span>
                </div>
              </div>
            </div>
            <div class="mefun-ck-right">
              <div class="mefun-ck-right-top">
                <div class="mefun-ck-stat-cell">
                  <div class="mefun-ck-small-lbl">현재 순위 / 점수</div>
                  <div class="mefun-ck-big-val">${myRank}위 · ${stats.finalScore}점</div>
                </div>
                ${bulpanBlock}
              </div>
              <div class="mefun-ck-rivals">${rivalsHtml}</div>
            </div>
          </div>
        </div>
      `;
    }

    function renderScoreboardView(preserveFocus = false) {
      const focusSnap = preserveFocus ? getFocusSnapshot() : null;
      const sb = getScoreboardData();
      const modeKey = getActiveScoreboardMode();
      const showTeamPct = Boolean(sb.show_team_pct);
      const showPersonalPct = Boolean(sb.show_personal_pct);
      const mData = getModeData(modeKey);
      const teamCount = Math.max(2, Math.min(10, parseInt(mData.team_count, 10) || 2));
      const maxRounds = state.max_rounds || 50;

      const allStats = [];
      for (let t = 0; t < teamCount; t++) {
        const tObj = ensureTeamObject(modeKey, t);
        allStats.push({
          tIdx: t,
          name: (tObj.name || "").trim() || `TEAM ${t + 1}`,
          stats: computeTeamScoreboardStats(modeKey, t)
        });
      }
      const ranked = [...allStats].sort((a, b) => b.stats.finalScore - a.stats.finalScore);

      let rowsHtml = "";
      for (let t = 0; t < teamCount; t++) {
        const tObj = ensureTeamObject(modeKey, t);
        const teamName = (tObj.name || "").trim() || `TEAM ${t + 1}`;
        const stats = allStats[t].stats;
        const activeMembers = stats.activeMembers;

        const targetKey = `sb-ttgt-${modeKey}-${t}`;
        const targetVal = (focusSnap && focusSnap.fieldKey === targetKey) ? focusSnap.value : stats.targetScore;

        const bulpanKey = `sb-tbulpan-${modeKey}-${t}`;
        const bulpanVal = (focusSnap && focusSnap.fieldKey === bulpanKey) ? focusSnap.value : stats.bulpanCount;

        const bulpanInputHtml = hasBulpanFeature(currentChannel)
          ? `<label class="team-target-inline"><span>불판</span><input type="number" class="bulpan-input" min="0" max="9999" data-field-key="${bulpanKey}" value="${escapeHtml(String(bulpanVal))}" oninput="onTeamBulpanInput('${modeKey}', ${t}, this.value)" /></label>`
          : "";

        let headCols = `
          <th class="round-col">R</th>
          <th class="map-col">맵</th>
          <th>큰/작</th>
        `;
        activeMembers.forEach(m => {
          const pPctSuffix = showPersonalPct && m.personal_target > 0
            ? ` <span class="pen-tag">(${stats.memberStats[activeMembers.indexOf(m)].pct.toFixed(0)}%)</span>`
            : "";
          headCols += `<th>${escapeHtml(m.name)}${pPctSuffix}</th><th>킬/데</th>`;
        });
        headCols += `<th>합계</th>`;

        let bodyRows = "";
        for (let r = 1; r <= maxRounds; r++) {
          const entry = getRoundEntry(modeKey, t, r);
          const mapKey = `sb-map-${modeKey}-${t}-${r}`;
          const mapVal = (focusSnap && focusSnap.fieldKey === mapKey) ? focusSnap.value : (entry.map_name || "");
          const rSum = computeRoundScoreForTeam(modeKey, t, r, activeMembers);

          let cells = `
            <td class="round-col">${r}</td>
            <td class="map-col">
              <input
                type="text"
                class="map-name-input"
                data-field-key="${mapKey}"
                value="${escapeHtml(mapVal)}"
                placeholder="맵"
                oninput="onMapNameInput('${modeKey}', ${t}, ${r}, this.value)"
              />
            </td>
            <td>
              <div class="map-chk-group">
                <label class="map-chk-label" title="큰맵 보너스"><input type="checkbox" class="map-chk" ${entry.big_map ? "checked" : ""} onchange="onMapCheckboxChange('${modeKey}', ${t}, ${r}, 'big_map', this.checked)" /><span>큰</span></label>
                <label class="map-chk-label" title="작은맵 보너스"><input type="checkbox" class="map-chk" ${entry.small_map ? "checked" : ""} onchange="onMapCheckboxChange('${modeKey}', ${t}, ${r}, 'small_map', this.checked)" /><span>작</span></label>
              </div>
            </td>
          `;

          activeMembers.forEach(m => {
            const killKey = `sb-kill-${modeKey}-${t}-${r}-${m.slotIndex}`;
            const rawKill = getKillVal(entry, m.slotIndex);
            const killVal = (focusSnap && focusSnap.fieldKey === killKey) ? focusSnap.value : String(rawKill);
            const dead = isDeathChecked(entry, m.slotIndex);

            cells += `
              <td>
                <input
                  type="number"
                  step="any"
                  class="kill-input"
                  data-field-key="${killKey}"
                  value="${escapeHtml(killVal)}"
                  oninput="onKillInput('${modeKey}', ${t}, ${r}, ${m.slotIndex}, this.value)"
                />
              </td>
              <td>
                <div class="death-cell-wrap">
                  <input
                    type="checkbox"
                    class="death-chk"
                    ${dead ? "checked" : ""}
                    onchange="onDeathChange('${modeKey}', ${t}, ${r}, ${m.slotIndex}, this.checked)"
                  />
                </div>
              </td>
            `;
          });

          cells += `<td class="round-sum-cell" id="rsum-${modeKey}-${t}-${r}">${rSum}</td>`;
          bodyRows += `<tr>${cells}</tr>`;
        }

        rowsHtml += `
          <div class="sb-team-row">
            <div class="sb-team-card">
              <div class="sb-team-top">
                <div class="sb-team-title-wrap">
                  <span class="sb-team-title">${escapeHtml(teamName)}</span>
                  <span class="sb-team-totals" id="sbTotals-${modeKey}-${t}">${buildTeamTotalsHtml(stats, showTeamPct)}</span>
                </div>
                <div style="display:flex; align-items:center; gap:5px; flex-wrap:wrap;">
                  <label class="team-target-inline">
                    <span>목표</span>
                    <input type="number" class="target-input" min="1" max="999999" data-field-key="${targetKey}" value="${escapeHtml(String(targetVal))}" oninput="onTeamTargetInput('${modeKey}', ${t}, this.value)" />
                  </label>
                  ${bulpanInputHtml}
                  ${fullEdit ? `<button type="button" class="danger mini-reset-btn" onclick="resetSingleTeamScoreboard('${modeKey}', ${t})">팀 리셋</button>` : ""}
                </div>
              </div>
              <div class="sb-table-wrap">
                <table class="sb-table">
                  <thead><tr>${headCols}</tr></thead>
                  <tbody>${bodyRows}</tbody>
                </table>
              </div>
            </div>
            <div class="sb-team-board-side" id="sbBoardWrap-${modeKey}-${t}">
              ${buildMefunCkBoardHtml(modeKey, t, teamCount, stats, showTeamPct, showPersonalPct, ranked)}
            </div>
          </div>
        `;
      }

      document.getElementById("mainContent").innerHTML = `
        <div class="sb-summary-grid" id="sbSummaryGrid">${buildSummaryCardsHtml(ranked, showTeamPct)}</div>
        <div class="sb-section-shell">${rowsHtml}</div>
      `;

      if (preserveFocus) {
        restoreFocusSnapshot(focusSnap);
      }
    }

    function getFocusSnapshot() {
      const active = document.activeElement;
      if (!active || !active.dataset || !active.dataset.fieldKey) return null;
      let selStart = null;
      let selEnd = null;
      try {
        selStart = active.selectionStart;
        selEnd = active.selectionEnd;
      } catch (e) {}
      return {
        fieldKey: active.dataset.fieldKey,
        value: active.value,
        selStart,
        selEnd
      };
    }

    function restoreFocusSnapshot(snap) {
      if (!snap || !snap.fieldKey) return;
      const escaped = snap.fieldKey.replace(/\\/g, "\\\\").replace(/"/g, '\\"');
      const target = document.querySelector(`[data-field-key="${escaped}"]`);
      if (!target) return;
      if (typeof target.value === "string" && snap.value !== undefined && target.value !== snap.value) {
        target.value = snap.value;
      }
      if (document.activeElement !== target) {
        try { target.focus({ preventScroll: true }); } catch (e) { try { target.focus(); } catch (e2) {} }
      }
      if (snap.selStart !== null && snap.selEnd !== null && typeof target.setSelectionRange === "function") {
        try {
          const len = String(target.value || "").length;
          target.setSelectionRange(Math.min(snap.selStart, len), Math.min(snap.selEnd, len));
        } catch (e) {}
      }
    }

    function isAnyInputFocused() {
      const el = document.activeElement;
      if (!el) return false;
      const tag = (el.tagName || "").toUpperCase();
      return tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT";
    }

    function renderAuthControls() {
      const box = document.getElementById("authControls");
      if (!box) return;
      if (fullEdit) {
        box.innerHTML = `
          <span class="lock-badge unlocked">편집 잠금 해제됨</span>
          <button type="button" onclick="logoutEditMode()">잠금</button>
        `;
      } else {
        box.innerHTML = `
          <span class="lock-badge locked">읽기/점수 입력 모드</span>
          <input type="password" id="pinInput" placeholder="편집 PIN" style="width:94px;" onkeydown="if(event.key==='Enter'){event.preventDefault();unlockEditMode();}" />
          <button type="button" class="primary" onclick="unlockEditMode()">잠금 해제</button>
        `;
      }
    }

    async function unlockEditMode() {
      const inp = document.getElementById("pinInput");
      const pin = inp ? inp.value : "";
      try {
        const res = await fetch("/api/auth/unlock", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ pin })
        });
        if (!res.ok) {
          alert("PIN이 일치하지 않습니다.");
          return;
        }
        const data = await res.json();
        editToken = data.edit_token || "";
        fullEdit = Boolean(editToken);
        try { localStorage.setItem(TOKEN_STORAGE_KEY, editToken); } catch (e) {}
        renderAuthControls();
        renderTabs();
        renderSettingsBar();
        renderMainContent(true);
        connectStream();
      } catch (e) {
        alert("잠금 해제 중 오류가 발생했습니다.");
      }
    }

    function logoutEditMode() {
      editToken = "";
      fullEdit = false;
      try { localStorage.removeItem(TOKEN_STORAGE_KEY); } catch (e) {}
      closeQuickPopup();
      renderAuthControls();
      renderTabs();
      renderSettingsBar();
      renderMainContent(true);
      connectStream();
    }

    function renderChannelBadge() {
      const badge = document.getElementById("activeChannelBadge");
      const backBtn = document.getElementById("backLobbyBtn");
      const qpBtn = document.getElementById("openQuickPopupBtn");
      if (inLobby) {
        if (badge) badge.textContent = "채널 로비";
        if (backBtn) backBtn.style.display = "none";
        if (qpBtn) qpBtn.style.display = "none";
      } else {
        const label = CHANNEL_LABELS[currentChannel] || currentChannel;
        if (badge) badge.textContent = label;
        if (backBtn) backBtn.style.display = "inline-block";
        if (qpBtn) qpBtn.style.display = fullEdit ? "inline-block" : "none";
      }
    }

    function openLobbyView() {
      stopPinballLoop();
      inLobby = true;
      document.body.classList.remove("mode-scoreboard");
      renderChannelBadge();
      document.getElementById("modeTabs").style.display = "none";
      document.getElementById("settingsCard").style.display = "none";
      sendPresenceUpdate(false);
      renderLobbyView();
      connectStream();
    }

    function selectChannel(chId) {
      if (!CHANNEL_ORDER.includes(chId)) return;
      stopPinballLoop();
      currentChannel = chId;
      inLobby = false;
      if (currentMode === "scoreboard") {
        document.body.classList.add("mode-scoreboard");
      } else {
        document.body.classList.remove("mode-scoreboard");
      }
      renderChannelBadge();
      fetchStateNow();
      connectStream();
    }

    function renderLobbyView() {
      const metaList = (state && Array.isArray(state.channels_meta) && state.channels_meta.length)
        ? state.channels_meta
        : CHANNEL_ORDER.map(id => ({ id, label: CHANNEL_LABELS[id] || id, desc: "", viewer_count: 0 }));

      const cardsHtml = metaList.map(ch => `
        <div class="lobby-card" onclick="selectChannel('${escapeHtml(ch.id)}')">
          <div class="lobby-card-top">
            <span class="lobby-card-title">${escapeHtml(ch.label || CHANNEL_LABELS[ch.id] || ch.id)}</span>
            <span class="channel-pill">접속자 ${Number(ch.viewer_count || 0)}명</span>
          </div>
          <div class="lobby-card-desc">${escapeHtml(ch.desc || "")}</div>
        </div>
      `).join("");

      document.getElementById("mainContent").innerHTML = `
        <div class="card">
          <div style="font-size:15px; font-weight:800; margin-bottom:4px;">채널 선택</div>
          <div class="info-text">진행할 방을 선택하세요. (본 서버는 메모리 전용으로 동작하며 영구 저장하지 않습니다.)</div>
          <div class="lobby-grid">${cardsHtml}</div>
        </div>
      `;
    }

    function renderTabs() {
      const tabsEl = document.getElementById("modeTabs");
      if (inLobby || !state) {
        tabsEl.style.display = "none";
        return;
      }
      tabsEl.style.display = "flex";
      const modes = state.modes_meta || [];
      tabsEl.innerHTML = modes.map(m => `
        <button
          type="button"
          class="tab-btn ${currentMode === m.key ? "active" : ""}"
          onclick="selectMode('${m.key}')"
        >${escapeHtml(m.label)}</button>
      `).join("");
    }

    function selectMode(mKey) {
      if (currentMode === mKey) return;
      stopPinballLoop();
      currentMode = mKey;
      if (currentMode === "scoreboard") {
        document.body.classList.add("mode-scoreboard");
      } else {
        document.body.classList.remove("mode-scoreboard");
      }
      renderTabs();
      renderSettingsBar();
      renderMainContent(false);
    }

    function renderSettingsBar() {
      const card = document.getElementById("settingsCard");
      const left = document.getElementById("modeSettingsLeft");
      const info = document.getElementById("modeInfo");
      const resetBtn = document.getElementById("resetBtn");

      if (inLobby || !state) {
        card.style.display = "none";
        return;
      }
      card.style.display = "block";

      if (currentMode === "solo" || currentMode === "duo" || currentMode === "squad") {
        const mData = getModeData(currentMode);
        const tCount = Math.max(2, Math.min(10, parseInt(mData.team_count, 10) || 2));
        left.innerHTML = `
          <span class="field-label">팀 수</span>
          <input
            type="number"
            min="2"
            max="10"
            value="${tCount}"
            style="width:54px; text-align:right; font-weight:800;"
            ${fullEdit ? "" : "disabled"}
            onchange="onModeTeamCountChange('${currentMode}', this.value)"
          />
        `;
        info.textContent = `${getModeMeta(currentMode).label} 팀 세팅 (최대 ${getModeMeta(currentMode).max_members || 4}명/팀)`;
        resetBtn.disabled = !fullEdit;
        resetBtn.textContent = "모드 초기화";
        return;
      }

      if (currentMode === "tiers") {
        left.innerHTML = `<span class="info-text">티어표 관리 (티어 선택 시 감점·목표 자동 반영)</span>`;
        info.textContent = fullEdit ? "이름 입력 후 + 또는 Enter로 추가" : "잠금 해제 후 수정 가능";
        resetBtn.disabled = !fullEdit;
        resetBtn.textContent = "티어표 초기화";
        return;
      }

      if (currentMode === "pinball") {
        left.innerHTML = `
          <div class="submode-pills">
            <button type="button" class="pill-btn ${teamDrawSubTab === "pinball" ? "active" : ""}" onclick="switchTeamDrawSubTab('pinball')">핀볼 추첨</button>
            <button type="button" class="pill-btn ${teamDrawSubTab === "lottery" ? "active" : ""}" onclick="switchTeamDrawSubTab('lottery')">티어/인원 추첨</button>
          </div>
        `;
        info.textContent = "참가자 추첨 및 팀 배정";
        resetBtn.disabled = true;
        resetBtn.textContent = "초기화";
        return;
      }

      if (currentMode === "scoreboard") {
        const sb = getScoreboardData();
        const activeTm = getActiveScoreboardMode();
        const bigPts = sb.big_map_points !== undefined ? sb.big_map_points : 8;
        const smallPts = sb.small_map_points !== undefined ? sb.small_map_points : 5;
        const targetSc = sb.target_score || 300;
        const showTeamPct = Boolean(sb.show_team_pct);
        const showPersonalPct = Boolean(sb.show_personal_pct);

        left.innerHTML = `
          <div class="submode-pills">
            <button type="button" class="pill-btn ${activeTm === "solo" ? "active" : ""}" onclick="switchScoreboardTeamMode('solo')">솔로</button>
            <button type="button" class="pill-btn ${activeTm === "duo" ? "active" : ""}" onclick="switchScoreboardTeamMode('duo')">듀오</button>
            <button type="button" class="pill-btn ${activeTm === "squad" ? "active" : ""}" onclick="switchScoreboardTeamMode('squad')">스쿼드</button>
          </div>
          <div class="submode-pills">
            <button type="button" class="pill-btn ${localViewStyle === "table" ? "active" : ""}" onclick="switchScoreboardViewStyle('table')">표+보드</button>
            <button type="button" class="pill-btn ${localViewStyle === "board" ? "active" : ""}" onclick="switchScoreboardViewStyle('board')">보드</button>
          </div>
          <label class="target-inline">
            <span>기본목표</span>
            <input type="number" min="1" max="999999" value="${escapeHtml(String(targetSc))}" oninput="onScoreboardGlobalRuleInput('target_score', this.value)" />
          </label>
          <label class="target-inline">
            <span>큰맵</span>
            <input type="number" class="pts-input" min="0" max="999" value="${escapeHtml(String(bigPts))}" oninput="onScoreboardGlobalRuleInput('big_map_points', this.value)" />
          </label>
          <label class="target-inline">
            <span>작은맵</span>
            <input type="number" class="pts-input" min="0" max="999" value="${escapeHtml(String(smallPts))}" oninput="onScoreboardGlobalRuleInput('small_map_points', this.value)" />
          </label>
          <div class="pct-opt-group">
            <label class="pct-chk-label"><input type="checkbox" ${showTeamPct ? "checked" : ""} onchange="toggleScoreboardPctOption('team', this.checked)" /><span>팀%</span></label>
            <label class="pct-chk-label"><input type="checkbox" ${showPersonalPct ? "checked" : ""} onchange="toggleScoreboardPctOption('personal', this.checked)" /><span>개인%</span></label>
          </div>
        `;
        info.textContent = "점수 입력은 잠금 상태에서도 동기화됩니다.";
        resetBtn.disabled = !fullEdit;
        resetBtn.textContent = "점수판 초기화";
      }
    }

    function switchTeamDrawSubTab(subTab) {
      if (teamDrawSubTab === subTab) return;
      stopPinballLoop();
      teamDrawSubTab = subTab;
      renderSettingsBar();
      renderMainContent(false);
    }

    function renderMainContent(preserveFocus = false) {
      if (inLobby) {
        renderLobbyView();
        return;
      }
      if (!state) return;

      if (currentMode === "solo" || currentMode === "duo" || currentMode === "squad") {
        renderModeView(currentMode, preserveFocus);
      } else if (currentMode === "tiers") {
        renderTierBoardView(preserveFocus);
      } else if (currentMode === "pinball") {
        if (teamDrawSubTab === "lottery") {
          renderTeamLotteryView(preserveFocus);
        } else {
          renderPinballView();
        }
      } else if (currentMode === "scoreboard") {
        renderScoreboardView(preserveFocus);
      }
    }

    async function resetCurrentView() {
      if (!fullEdit || inLobby) return;
      try {
        if (currentMode === "tiers") {
          if (!confirm("티어표 전체를 초기화할까요?")) return;
          const res = await fetch(`/api/tier-board/reset?channel=${encodeURIComponent(currentChannel)}`, {
            method: "POST",
            headers: { "X-Edit-Token": editToken }
          });
          if (res.ok) await fetchStateNow();
        } else if (currentMode === "scoreboard") {
          if (!confirm("현재 채널의 점수판 기록을 전체 초기화할까요?")) return;
          const res = await fetch(`/api/scoreboard/reset?channel=${encodeURIComponent(currentChannel)}`, {
            method: "POST",
            headers: { "X-Edit-Token": editToken }
          });
          if (res.ok) await fetchStateNow();
        } else if (["solo", "duo", "squad"].includes(currentMode)) {
          if (!confirm(`${getModeMeta(currentMode).label} 팀 세팅을 초기화할까요?`)) return;
          const res = await fetch(`/api/modes/${encodeURIComponent(currentMode)}/reset?channel=${encodeURIComponent(currentChannel)}`, {
            method: "POST",
            headers: { "X-Edit-Token": editToken }
          });
          if (res.ok) await fetchStateNow();
        }
      } catch (e) {
        alert("초기화 중 오류가 발생했습니다.");
      }
    }

    function setSaveStatus(text) {
      const el = document.getElementById("saveStatus");
      if (el) el.textContent = text;
    }

    function queueItemPatch(op, data, delayMs = 80) {
      pendingPatchQueue.push({ op, data });
      pendingSave = true;
      setSaveStatus("메모리 반영 대기...");
      if (saveTimer) clearTimeout(saveTimer);
      saveTimer = setTimeout(() => {
        flushPatchQueue();
      }, delayMs);
    }

    async function flushPatchQueue() {
      if (saveTimer) {
        clearTimeout(saveTimer);
        saveTimer = null;
      }
      if (isSaving) {
        pendingSave = true;
        return;
      }
      if (!pendingPatchQueue.length) {
        pendingSave = false;
        setSaveStatus("메모리 동기화 완료");
        return;
      }

      isSaving = true;
      pendingSave = false;
      const batch = pendingPatchQueue.splice(0, pendingPatchQueue.length);
      setSaveStatus("메모리 동기화 중...");

      try {
        for (const item of batch) {
          const headers = { "Content-Type": "application/json" };
          if (editToken) headers["X-Edit-Token"] = editToken;
          const res = await fetch(`/api/patch?channel=${encodeURIComponent(currentChannel)}`, {
            method: "POST",
            headers,
            body: JSON.stringify({ op: item.op, data: item.data })
          });
          if (res.ok) {
            const payload = await res.json();
            if (payload && typeof payload.version === "number") {
              localVersion = payload.version;
            }
          }
        }
        setSaveStatus("메모리 동기화 완료");
      } catch (e) {
        pendingPatchQueue = [...batch, ...pendingPatchQueue];
        pendingSave = true;
        setSaveStatus("동기화 재시도 대기...");
      } finally {
        isSaving = false;
        if (pendingSave || pendingPatchQueue.length > 0) {
          saveTimer = setTimeout(flushPatchQueue, 120);
        }
      }
    }

    function applyIncomingPayload(payload) {
      if (!payload || typeof payload !== "object") return;
      if (typeof payload.version === "number") {
        if (payload.version < localVersion && (isSaving || pendingPatchQueue.length > 0)) {
          return;
        }
        localVersion = payload.version;
      }
      if (typeof payload.full_edit === "boolean") {
        fullEdit = payload.full_edit;
      }
      state = payload;
      if (state && state.data && state.data.scoreboard && state.data.scoreboard.view_style) {
        localViewStyle = state.data.scoreboard.view_style;
      }
      renderAuthControls();
      renderChannelBadge();
      if (inLobby) {
        renderLobbyView();
      } else {
        renderTabs();
        renderSettingsBar();
        if (!(currentMode === "pinball" && teamDrawSubTab === "pinball" && pbRunning)) {
          renderMainContent(true);
        }
      }
      setSaveStatus("실시간 동기화됨 (메모리)");
    }

    async function fetchStateNow() {
      try {
        const headers = {};
        if (editToken) headers["X-Edit-Token"] = editToken;
        const url = `/api/state?channel=${encodeURIComponent(currentChannel)}&client_id=${encodeURIComponent(clientId)}&in_lobby=${inLobby ? 1 : 0}`;
        const res = await fetch(url, { headers });
        if (!res.ok) return;
        const payload = await res.json();
        applyIncomingPayload(payload);
      } catch (e) {}
    }

    function sendPresenceUpdate(active) {
      try {
        const body = JSON.stringify({
          client_id: clientId,
          channel_id: currentChannel,
          active: Boolean(active)
        });
        if (navigator.sendBeacon && !active) {
          navigator.sendBeacon("/api/presence", new Blob([body], { type: "application/json" }));
          return;
        }
        fetch("/api/presence", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body
        }).catch(() => {});
      } catch (e) {}
    }

    function connectStream() {
      if (eventSource) {
        try { eventSource.close(); } catch (e) {}
        eventSource = null;
      }
      const params = new URLSearchParams({
        channel: currentChannel,
        client_id: clientId,
        in_lobby: inLobby ? "1" : "0"
      });
      if (editToken) params.set("edit_token", editToken);

      try {
        eventSource = new EventSource(`/api/stream?${params.toString()}`);
        eventSource.onmessage = (evt) => {
          if (!evt || !evt.data) return;
          try {
            const parsed = JSON.parse(evt.data);
            applyIncomingPayload(parsed);
          } catch (e) {}
        };
        eventSource.onerror = () => {};
      } catch (e) {}
    }

    function escapeHtml(str) {
      return String(str ?? "")
        .replace(/&/g, "&amp;")
        .replace(/</g, "&lt;")
        .replace(/>/g, "&gt;")
        .replace(/"/g, "&quot;")
        .replace(/'/g, "&#39;");
    }

    document.addEventListener("DOMContentLoaded", () => {
      applyDarkMode(getSavedDarkMode());
      const darkChk = document.getElementById("darkModeCheckbox");
      if (darkChk) {
        darkChk.addEventListener("change", (e) => applyDarkMode(e.target.checked));
      }

      const qpBackdrop = document.getElementById("quickPopupBackdrop");
      if (qpBackdrop) {
        qpBackdrop.addEventListener("click", () => closeQuickPopup());
      }

      window.addEventListener("resize", () => {
        if (!inLobby && currentMode === "pinball" && teamDrawSubTab === "pinball") {
          pbDrawAll();
        }
      });

      window.addEventListener("beforeunload", () => {
        sendPresenceUpdate(false);
        if (eventSource) {
          try { eventSource.close(); } catch (e) {}
        }
      });

      renderAuthControls();
      renderChannelBadge();
      fetchStateNow();
      connectStream();

      presenceTimer = setInterval(() => {
        sendPresenceUpdate(!inLobby);
      }, 10000);

      syncPollTimer = setInterval(() => {
        if (!isSaving && !pendingSave && pendingPatchQueue.length === 0) {
          fetchStateNow();
        }
      }, 6000);
    });
  </script>
</body>
</html>
"""
