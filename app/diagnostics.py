"""传输诊断：内存记录 + 首次超时原因判定（不参与 UDP 协议，不改报文长度）。

设计要点：
- 每次实际 ``sendto`` 对应一条 attempt 记录（重发是新的 attempt，seq 可以相同），
  原次记录在重发成功后仍保留；
- 每个收到的 ACK 按“接收时实际在等回执的那次发包”归属（停等协议下唯一），
  若该 seq/区间的原次发包已经超时，则该 ACK 额外标记为 ``late=True``（迟到的原次回执）；
- 记录只在内存中，有上限，不写磁盘、不进 UDP 报文；
- :func:`classify_timeout` 结合中继事件判定原因：
  数据包超限被丢 / 确认包被丢 / 证据不足无法判定。

本模块不依赖 FastAPI，可直接做单元测试。
"""
from __future__ import annotations

import threading
import time
from collections import OrderedDict
from typing import Any, Callable, Optional

# ---- 判定结论枚举（同时提供常见写法的别名字段） ----

CAUSE_DATA_OVERSIZE = "data_dropped_oversize"
CAUSE_ACK_DROPPED = "ack_dropped"
CAUSE_UNDETERMINED = "undetermined"
CAUSE_NO_TIMEOUT = "no_timeout"

# 简短 loss_type 写法
LOSS_TYPE = {
    CAUSE_DATA_OVERSIZE: "oversize",
    CAUSE_ACK_DROPPED: "ack_drop",
    CAUSE_UNDETERMINED: "unknown",
    CAUSE_NO_TIMEOUT: "none",
}

CAUSE_LABEL_ZH = {
    CAUSE_DATA_OVERSIZE: "数据包超限被丢",
    CAUSE_ACK_DROPPED: "确认包被丢",
    CAUSE_UNDETERMINED: "无法判定（证据不足）",
    CAUSE_NO_TIMEOUT: "未发生超时",
}

_TRUTHY = {"1", "true", "yes", "on", "y", "t", "enable", "enabled"}
_FALSY = {"0", "false", "no", "off", "n", "f", "disable", "disabled", ""}


def parse_enabled(value: Optional[str | bool], default: bool = True) -> bool:
    """解析上传参数里的 diagnostics 开关。

    None 表示没传 -> ``default``；bool 直接返回；字符串识别常见真假写法，
    无法识别时按 default 处理（不因怪参数阻断上传）。
    """
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    v = str(value).strip().lower()
    if v in _TRUTHY:
        return True
    if v in _FALSY:
        return False
    return default


# ---------------------------------------------------------------------------
# 单次图块的诊断记录
# ---------------------------------------------------------------------------


class TileDiagnostics:
    """单个 tile 的全部诊断记录；发送线程写、API 线程读，内部加锁。"""

    def __init__(self, tile_id: str, *, enabled: bool = True,
                 now: Callable[[], float] = time.time,
                 max_attempts: int = 4096, max_acks: int = 4096):
        self.tile_id = tile_id
        self.enabled = enabled
        self.created_at = now()
        self._now = now
        self._max_attempts = max_attempts
        self._max_acks = max_acks
        self._lock = threading.RLock()
        self.attempts: list[dict[str, Any]] = []
        self.acks: list[dict[str, Any]] = []
        self.timeout_events: list[dict[str, Any]] = []
        self.first_timeout: Optional[dict[str, Any]] = None
        self._ack_seq = 0

    # -- 发送侧钩子 ---------------------------------------------------------

    def attempt_sent(self, *, seq: int, offset: int, length: int,
                     tier_limit: int, datagram_size: int,
                     total: Optional[int] = None) -> int:
        """记录一次实际发包，返回本次发包的 attempt 编号（tile 内从 1 递增）。"""
        with self._lock:
            attempt_no = len(self.attempts) + 1
            ts = self._now()
            rec = {
                "attempt": attempt_no,
                "seq": seq,
                "offset": offset,
                "length": length,
                "end": offset + length,
                "start": offset,
                "byte_range": [offset, offset + length],
                "range": [offset, offset + length],
                "tier_limit": tier_limit,
                "send_limit": tier_limit,
                "datagram_size": datagram_size,
                "udp_payload_size": datagram_size,
                "total": total,
                "sent_at": ts,
                "status": "awaiting_ack",  # awaiting_ack | acked | timeout
                "timed_out_at": None,
                "timeout_number": None,
                "ack": None,
                "stale_acks": [],
                "late_acks": [],
            }
            self.attempts.append(rec)
            if len(self.attempts) > self._max_attempts:
                self.attempts = self.attempts[-self._max_attempts:]
            return attempt_no

    def attempt_timeout(self, attempt_no: int) -> None:
        """记录某次实际发包等回执超时（不影响发送端自身的重发/降档判断）。"""
        with self._lock:
            rec = self._find_attempt(attempt_no)
            if rec is None or rec["status"] == "timeout":
                return
            ts = self._now()
            timeout_no = len(self.timeout_events) + 1
            rec["status"] = "timeout"
            rec["timed_out_at"] = ts
            rec["timeout_number"] = timeout_no
            event = {
                "timeout_number": timeout_no,
                "attempt": attempt_no,
                "seq": rec["seq"],
                "offset": rec["offset"],
                "length": rec["length"],
                "end": rec["end"],
                "start": rec["offset"],
                "byte_range": list(rec["byte_range"]),
                "range": list(rec["byte_range"]),
                "tier_limit": rec["tier_limit"],
                "send_limit": rec["tier_limit"],
                "datagram_size": rec["datagram_size"],
                "sent_at": rec["sent_at"],
                "timed_out_at": ts,
            }
            self.timeout_events.append(event)
            if self.first_timeout is None:
                self.first_timeout = dict(event)

    def ack_received(self, *, attempt_no: Optional[int], seq: int,
                     offset: int, length: int,
                     covers_current: Optional[bool] = None,
                     current_seq: Optional[int] = None) -> dict[str, Any]:
        """记录一个发送端实际收到的 ACK。

        归属规则：ACK 归属于 ``attempt_no`` —— 即收到它时发送端实际在等的
        那一次发包（停等下唯一）。如果同 seq/区间的**原次发包**（第一次
        attempt）已经超时，则本 ACK 额外标记 ``late=True`` 并挂到原次记录的
        ``late_acks`` 中（“首次超时后才收到的原次回执”）。
        """
        with self._lock:
            self._ack_seq += 1
            ack_id = self._ack_seq
            ts = self._now()
            origin = self._find_original(seq, offset, length)
            after_first_timeout = bool(
                origin is not None and origin["timed_out_at"] is not None
                and ts >= float(origin["timed_out_at"]))
            # “迟到”按题目字面口径：该区间原次首次超时之后才收到（时间事实）。
            late = after_first_timeout
            # 严格意义上的迟到原次/重复回执：到达时已经不能再推进当前段
            # （覆盖不到当前在等的 segment），通常就是延迟到达的原次回执。
            stale_late = bool(late and covers_current is False)
            # 传完后的迟到回执没有“当前在等的发包”，按 seq/区间归到原次发包。
            post_completion = attempt_no is None
            attributed_attempt = attempt_no
            if post_completion and origin is not None:
                attributed_attempt = origin["attempt"]
            active = self._find_attempt(attempt_no) if attempt_no is not None else None
            # 按实际发包归属：回执是否在“它所归属的那次发包”自己的等待窗口内
            # 到达（该 attempt 尚未超时）。重发后即时拿到的回执仍算准时。
            on_time_for_attempt = bool(
                active is not None and active.get("timed_out_at") is None
                and not post_completion)
            rec = {
                "ack_id": ack_id,
                "seq": seq,
                "offset": offset,
                "length": length,
                "end": offset + length,
                "byte_range": [offset, offset + length],
                "received_at": ts,
                # 按实际发包归属：接收时所在等的那次发包；传完后归原次发包
                "attributed_attempt": attributed_attempt,
                "attempt": attributed_attempt,
                "received_during_attempt": attempt_no,
                "post_completion": post_completion,
                "covers_current": covers_current,
                # 时间口径：是否在原次首次超时之后才到
                "late": late,
                "is_late": late,
                "received_after_first_timeout": after_first_timeout,
                # 本次实际发包是否在自己的等待窗口内拿到回执
                "on_time_for_attempt": on_time_for_attempt,
                # 迟到且已无法推进当前段（延迟的原次回执/重复回执）
                "stale": stale_late,
                "stale_late": stale_late,
                "late_duplicate": stale_late,
                "late_for_attempt": origin["attempt"] if late else None,
                "original_attempt": origin["attempt"] if origin is not None else None,
            }
            self.acks.append(rec)
            if len(self.acks) > self._max_acks:
                self.acks = self.acks[-self._max_acks:]

            if active is not None:
                if covers_current:
                    # 只有真正让本次发包等到确认的 ACK 才把本次 attempt 置为 acked；
                    # 原次超时记录不会被后续重发成功改写。
                    active["status"] = "acked"
                    active["ack"] = rec
                else:
                    active["stale_acks"].append(rec)
            if late and origin is not None:
                # 所有在原次超时后到达的同区间回执都在原次记录留痕，
                # 是否为“延迟的原次回执”可结合 stale_late 与中继记录辨别。
                origin["late_acks"].append(rec)
            return rec

    # -- 读取 ---------------------------------------------------------------

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            import copy
            return {
                "tile_id": self.tile_id,
                "enabled": self.enabled,
                "created_at": self.created_at,
                "attempt_count": len(self.attempts),
                "ack_count": len(self.acks),
                "timeout_count": len(self.timeout_events),
                "first_timeout": copy.deepcopy(self.first_timeout),
                "timeouts": copy.deepcopy(self.timeout_events),
                "timeout_events": copy.deepcopy(self.timeout_events),
                "attempts": copy.deepcopy(self.attempts),
                "acks": copy.deepcopy(self.acks),
                "late_acks": [a for a in copy.deepcopy(self.acks) if a.get("late")],
                "stale_late_acks": [a for a in copy.deepcopy(self.acks)
                                    if a.get("stale_late")],
            }

    # -- 内部工具 -----------------------------------------------------------

    def _find_attempt(self, attempt_no: Optional[int]):
        if attempt_no is None:
            return None
        for rec in self.attempts:
            if rec["attempt"] == attempt_no:
                return rec
        return None

    def _find_original(self, seq: int, offset: int, length: int):
        """同 seq 且同字节区间的第一次实际发包（即“原次”）。"""
        fallback = None
        for rec in self.attempts:
            if rec["seq"] != seq:
                continue
            if rec["offset"] == offset and rec["length"] == length:
                return rec
            # 协议里 ACK 区间回显数据包区间；保留 seq+offset 的宽松匹配
            if fallback is None and rec["offset"] == offset:
                fallback = rec
        return fallback


class NullDiagnostics:
    """诊断关闭/不可用时的空实现：发送端逻辑完全不受影响。"""

    enabled = False

    def attempt_sent(self, **_kw) -> int:
        return 0

    def attempt_timeout(self, _attempt_no: int) -> None:
        return None

    def ack_received(self, **_kw) -> None:
        return None

    def snapshot(self) -> dict[str, Any]:
        return {"enabled": False, "attempts": [], "acks": [],
                "timeouts": [], "timeout_events": [], "first_timeout": None}


class SafeDiagnostics:
    """包装任意诊断实现，吞掉所有诊断异常 —— 诊断暂不可用时传输照旧。"""

    def __init__(self, inner: Any = None):
        self._inner = inner if inner is not None else NullDiagnostics()

    @property
    def enabled(self) -> bool:
        try:
            return bool(getattr(self._inner, "enabled", True))
        except Exception:
            return False

    def attempt_sent(self, **kw) -> int:
        try:
            return int(self._inner.attempt_sent(**kw))
        except Exception:
            return 0

    def attempt_timeout(self, attempt_no: int) -> None:
        try:
            self._inner.attempt_timeout(attempt_no)
        except Exception:
            pass

    def ack_received(self, **kw) -> None:
        try:
            self._inner.ack_received(**kw)
        except Exception:
            pass

    def snapshot(self) -> dict[str, Any]:
        try:
            return self._inner.snapshot()
        except Exception:
            return {"enabled": False, "diagnostics_error": True,
                    "attempts": [], "acks": [], "timeouts": [],
                    "timeout_events": [], "first_timeout": None}


# ---------------------------------------------------------------------------
# 进程内诊断注册表（api 进程；纯内存、有上限）
# ---------------------------------------------------------------------------


class DiagnosticHub:
    def __init__(self, max_tiles: int = 512):
        self._tiles: "OrderedDict[str, TileDiagnostics]" = OrderedDict()
        self._lock = threading.Lock()
        self._max_tiles = max_tiles

    def start(self, tile_id: str, *, enabled: bool = True) -> TileDiagnostics:
        diag = TileDiagnostics(tile_id, enabled=enabled)
        with self._lock:
            self._tiles[tile_id] = diag
            self._tiles.move_to_end(tile_id)
            while len(self._tiles) > self._max_tiles:
                self._tiles.popitem(last=False)
        return diag

    def get(self, tile_id: str) -> Optional[TileDiagnostics]:
        with self._lock:
            return self._tiles.get(tile_id)


# ---------------------------------------------------------------------------
# 结合中继记录判定超时原因（纯函数，便于单测）
# ---------------------------------------------------------------------------


def _event_key(e: dict[str, Any]) -> tuple[Any, ...]:
    return (e.get("seq"), e.get("offset"), e.get("length"))


def _same_packet(event: dict[str, Any], *, seq: int, offset: int,
                 length: int) -> bool:
    if event.get("seq") != seq or event.get("offset") != offset:
        return False
    if event.get("length") is None:
        return True
    return event.get("length") == length


def classify_timeout(timeout: Optional[dict[str, Any]],
                     diag_snapshot: Optional[dict[str, Any]],
                     relay_events: Optional[list[dict[str, Any]]],
                     *,
                     relay_available: bool = True,
                     relay_error: Optional[str] = None) -> dict[str, Any]:
    """判定一次超时的原因。

    返回结构包含 verdict/cause/reason/label 与匹配到的中继数据包/确认包记录。
    ``relay_events is None`` 或 ``relay_available=False`` 表示中继诊断取不到，
    一律按“证据不足”处理，绝不臆断。
    """
    base: dict[str, Any] = {
        "verdict": CAUSE_UNDETERMINED,
        "cause": CAUSE_UNDETERMINED,
        "loss_type": LOSS_TYPE[CAUSE_UNDETERMINED],
        "reason": None,
        "label_zh": CAUSE_LABEL_ZH[CAUSE_UNDETERMINED],
        "data_event": None,
        "ack_event": None,
        "relay_available": relay_available,
        "relay_error": relay_error,
        "evidence": [],
        "confidence": "low",
    }
    if timeout is None:
        base.update({
            "verdict": CAUSE_NO_TIMEOUT,
            "cause": CAUSE_NO_TIMEOUT,
            "loss_type": LOSS_TYPE[CAUSE_NO_TIMEOUT],
            "label_zh": CAUSE_LABEL_ZH[CAUSE_NO_TIMEOUT],
            "confidence": "high",
        })
        return base

    seq = timeout.get("seq")
    offset = timeout.get("offset")
    length = timeout.get("length")
    attempt_no = timeout.get("attempt")
    evidence: list[str] = []

    if not relay_available or relay_events is None:
        base["reason"] = "relay_diagnostics_unavailable"
        base["relay_error"] = relay_error or "relay diagnostics unreachable"
        evidence.append("中继诊断接口不可用，缺少中继处理记录")
        base["evidence"] = evidence
        return base

    events = list(relay_events or [])

    # 同一 (seq,offset,length) 的第 n 次 sender attempt 对应中继第 n 条同类记录
    ordinal = 0
    if diag_snapshot is not None:
        same_key = [a for a in diag_snapshot.get("attempts", [])
                    if a.get("seq") == seq and a.get("offset") == offset
                    and a.get("length") == length]
        for i, a in enumerate(same_key):
            if a.get("attempt") == attempt_no:
                ordinal = i
                break

    data_events = [e for e in events
                   if e.get("direction") == "data"
                   and _same_packet(e, seq=seq, offset=offset, length=length)]
    data_events.sort(key=lambda e: e.get("id", 0))
    data_event = data_events[ordinal] if ordinal < len(data_events) else (
        data_events[-1] if data_events else None)

    if data_event is not None and ordinal >= len(data_events):
        evidence.append(
            f"sender 第 {ordinal + 1} 次原次发包在中继只找到 {len(data_events)} "
            "条匹配数据记录，已用最近一条，证据不完整")

    # 兜底：没有匹配的数据记录，但有明确的 ack 丢弃记录
    if data_event is None:
        dropped_acks = [e for e in events
                        if e.get("direction") == "ack"
                        and e.get("action") in ("dropped_ack", "dropped")
                        and e.get("seq") == seq]
        if dropped_acks:
            ack_event = dropped_acks[min(ordinal, len(dropped_acks) - 1)]
            result = dict(base)
            result.update({
                "verdict": CAUSE_ACK_DROPPED,
                "cause": CAUSE_ACK_DROPPED,
                "loss_type": LOSS_TYPE[CAUSE_ACK_DROPPED],
                "reason": "relay_ack_drop_record_without_data_record",
                "label_zh": CAUSE_LABEL_ZH[CAUSE_ACK_DROPPED],
                "ack_event": ack_event,
                "confidence": "medium",
            })
            evidence.append("中继存在匹配 seq 的确认包丢弃记录（缺数据包配对记录）")
            result["evidence"] = evidence
            return result

        base["reason"] = "no_matching_relay_data_record"
        evidence.append("中继记录中找不到与该次发包匹配的数据包处理记录")
        base["evidence"] = evidence
        return base

    base["data_event"] = data_event
    action = data_event.get("action")
    evidence.append(f"中继对该数据包的处理：{action}")

    if action in ("dropped_oversize", "dropped_oversized"):
        result = dict(base)
        result.update({
            "verdict": CAUSE_DATA_OVERSIZE,
            "cause": CAUSE_DATA_OVERSIZE,
            "loss_type": LOSS_TYPE[CAUSE_DATA_OVERSIZE],
            "reason": "relay_dropped_data_packet_oversize",
            "label_zh": CAUSE_LABEL_ZH[CAUSE_DATA_OVERSIZE],
            "confidence": "high",
        })
        lim = data_event.get("relay_limit")
        dgs = data_event.get("datagram_size")
        if lim is not None and dgs is not None:
            evidence.append(f"UDP 报文 {dgs} 字节 > 中继当前上限 {lim} 字节")
        result["evidence"] = evidence
        return result

    if action != "forwarded":
        base["reason"] = f"unexpected_relay_data_action:{action}"
        evidence.append(f"无法识别的中继数据包动作：{action}")
        base["evidence"] = evidence
        return base

    # 数据包已转发 -> 查配对的 ACK 记录
    ack_events = [e for e in events
                  if e.get("direction") == "ack"
                  and e.get("seq") == seq
                  and (offset is None or e.get("offset") in (None, offset))]
    # 优先区间完全一致
    exact = [e for e in ack_events
             if e.get("length") in (None, length) and e.get("offset") == offset]
    if exact:
        ack_events = exact
    terminal = [e for e in ack_events
                if e.get("action") in ("forwarded", "dropped_ack", "dropped")]
    terminal.sort(key=lambda e: e.get("id", 0))
    ack_event = terminal[ordinal] if ordinal < len(terminal) else (
        terminal[-1] if terminal else None)

    if ack_event is None:
        base["reason"] = "no_relay_ack_record_after_data_forwarded"
        evidence.append("中继已转发数据包，但没有看到对应的确认包记录"
                        "（接收端未回 / 回程丢失 / 记录缺失）")
        base["evidence"] = evidence
        return base

    base["ack_event"] = ack_event
    ack_action = ack_event.get("action")
    if ack_action in ("dropped_ack", "dropped"):
        result = dict(base)
        result.update({
            "verdict": CAUSE_ACK_DROPPED,
            "cause": CAUSE_ACK_DROPPED,
            "loss_type": LOSS_TYPE[CAUSE_ACK_DROPPED],
            "reason": "relay_dropped_ack_packet",
            "label_zh": CAUSE_LABEL_ZH[CAUSE_ACK_DROPPED],
            "confidence": "high",
        })
        evidence.append("中继记录显示对应确认包被丢弃")
        result["evidence"] = evidence
        return result

    # 中继转发了 ACK，发送端仍超时：可能迟到或中继之后丢失，
    # 中继记录不足以判定为上述任一“中继丢包”。
    base["reason"] = "ack_forwarded_by_relay_but_sender_timed_out"
    evidence.append("中继已转发确认包，不能认定为中继丢弃；"
                    "可能确认迟到或在中继之后丢失，证据不足以归入两类")
    if ack_event.get("delayed"):
        evidence.append(f"该确认在中继被延迟 {ack_event.get('delay_ms')} ms 后转发")
    base["evidence"] = evidence
    return base


def build_diagnosis_report(state_snapshot: dict[str, Any],
                           diag_snapshot: Optional[dict[str, Any]],
                           relay_payload: Optional[dict[str, Any]] = None,
                           *,
                           relay_error: Optional[str] = None) -> dict[str, Any]:
    """组装 GET /tiles/{id}/diagnosis 的完整响应（纯函数）。"""
    if diag_snapshot is None:
        diag_snapshot = {"enabled": False, "attempts": [], "acks": [],
                         "timeouts": [], "timeout_events": [],
                         "first_timeout": None}

    relay_available = relay_payload is not None and relay_error is None
    relay_events: Optional[list[dict[str, Any]]] = None
    if relay_available:
        relay_events = relay_payload.get("events")
        if relay_events is None and isinstance(relay_payload.get("relay"), dict):
            relay_events = relay_payload["relay"].get("events")
        if relay_events is None:
            relay_events = []

    first_timeout = diag_snapshot.get("first_timeout")
    first_class = classify_timeout(
        first_timeout, diag_snapshot, relay_events,
        relay_available=relay_available, relay_error=relay_error)

    timeout_diagnoses = []
    for te in diag_snapshot.get("timeout_events", []):
        verdict = classify_timeout(
            te, diag_snapshot, relay_events,
            relay_available=relay_available, relay_error=relay_error)
        timeout_diagnoses.append({**te, "classification": verdict,
                                  "verdict": verdict["verdict"],
                                  "cause": verdict["cause"],
                                  "reason": verdict["reason"]})

    report: dict[str, Any] = {
        "tile_id": state_snapshot.get("tile_id") or diag_snapshot.get("tile_id"),
        "diagnostics_enabled": diag_snapshot.get("enabled", True),
        "state": state_snapshot.get("state"),
        "transfer": state_snapshot,
        # 首次超时：字节范围等
        "first_timeout": first_timeout,
        "first_timeout_diagnosis": {**(first_timeout or {}),
                                    "classification": first_class},
        # 结论字段（根上给别名，方便排查/脚本/jq）
        "verdict": first_class["verdict"],
        "cause": first_class["cause"],
        "cause_code": first_class["cause"],
        "loss_type": first_class["loss_type"],
        "reason": first_class["reason"],
        "reason_code": first_class["reason"],
        "label_zh": first_class["label_zh"],
        "classification": first_class,
        # “中继对那次发包的处理”
        "relay_handling": {
            "data_packet": first_class.get("data_event"),
            "ack_packet": first_class.get("ack_event"),
            "data_event": first_class.get("data_event"),
            "ack_event": first_class.get("ack_event"),
            "verdict": first_class["verdict"],
            "cause": first_class["cause"],
            "reason": first_class["reason"],
            "evidence": first_class["evidence"],
            "confidence": first_class["confidence"],
        },
        "evidence": first_class["evidence"],
        "confidence": first_class["confidence"],
        # 全部记录：原次 attempt 在重发成功后仍在
        "attempts": diag_snapshot.get("attempts", []),
        "acks": diag_snapshot.get("acks", []),
        "late_acks": diag_snapshot.get("late_acks", []),
        "stale_late_acks": diag_snapshot.get("stale_late_acks", []),
        "timeouts": diag_snapshot.get("timeouts", []),
        "timeout_events": diag_snapshot.get("timeout_events", []),
        "timeout_diagnoses": timeout_diagnoses,
        # 中继原始记录
        "relay_available": relay_available,
        "relay_error": relay_error,
        "relay": relay_payload if relay_available else {
            "available": False, "error": relay_error or "unavailable"},
        "relay_events": relay_events or [],
        "counts": {
            "attempts": diag_snapshot.get("attempt_count",
                                          len(diag_snapshot.get("attempts", []))),
            "acks": diag_snapshot.get("ack_count",
                                      len(diag_snapshot.get("acks", []))),
            "timeouts": diag_snapshot.get("timeout_count",
                                          len(diag_snapshot.get("timeouts", []))),
            "late_acks": len(diag_snapshot.get("late_acks", [])),
            "stale_late_acks": len(diag_snapshot.get("stale_late_acks", [])),
            "relay_events": len(relay_events or []),
        },
    }

    # -- 额外的扁平别名/布尔位，方便不同调用约定与断言 --
    verdict = first_class["verdict"]
    if verdict == CAUSE_DATA_OVERSIZE:
        drop_type = "dropped_oversize"
    elif verdict == CAUSE_ACK_DROPPED:
        drop_type = "dropped_ack"
    elif verdict == CAUSE_NO_TIMEOUT:
        drop_type = "none"
    else:
        drop_type = "undetermined"
    _matched_action = None
    if first_class.get("data_event") and verdict == CAUSE_DATA_OVERSIZE:
        _matched_action = first_class["data_event"].get("action")
    elif first_class.get("ack_event") and verdict == CAUSE_ACK_DROPPED:
        _matched_action = first_class["ack_event"].get("action")
    report.update({
        "root_cause": verdict,
        "diagnosis_result": verdict,
        "drop_type": drop_type,
        "loss_kind": drop_type,
        "matched_relay_action": _matched_action,
        "determinable": verdict in (CAUSE_DATA_OVERSIZE, CAUSE_ACK_DROPPED),
        "undetermined": verdict == CAUSE_UNDETERMINED,
        "unknown": verdict == CAUSE_UNDETERMINED,
        "oversize": verdict == CAUSE_DATA_OVERSIZE,
        "dropped_oversize": verdict == CAUSE_DATA_OVERSIZE,
        "data_dropped_oversize": verdict == CAUSE_DATA_OVERSIZE,
        "ack_dropped": verdict == CAUSE_ACK_DROPPED,
        "dropped_ack": verdict == CAUSE_ACK_DROPPED,
        "ack_lost": verdict == CAUSE_ACK_DROPPED,
        "insufficient_evidence": verdict == CAUSE_UNDETERMINED,
    })
    if first_timeout:
        _off = first_timeout.get("offset")
        _len = first_timeout.get("length")
        _end = first_timeout.get("end", (_off or 0) + (_len or 0))
        if _off is not None and _len is not None:
            first_timeout["range_header"] = f"bytes {_off}-{_off + _len - 1}/{first_timeout.get('total') or '*'}"
            first_timeout["inclusive_range"] = [_off, _off + _len - 1]
            first_timeout["byte_start"] = _off
            first_timeout["byte_end"] = _end
        report.update({
            "seq": first_timeout.get("seq"),
            "offset": _off,
            "length": _len,
            "start": _off,
            "end": _end,
            "byte_range": first_timeout.get("byte_range"),
            "first_timeout_byte_range": first_timeout.get("byte_range"),
            "byte_start": _off,
            "byte_end": _end,
            "range_header": first_timeout.get("range_header"),
        })
    return report
