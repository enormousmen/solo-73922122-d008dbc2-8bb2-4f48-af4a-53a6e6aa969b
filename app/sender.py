"""发送端：把图块经本地 UDP 中继分段发给接收端。

行为规则：
  - 初始按 1200 字节的 UDP 载荷上限发包（含 32 字节协议头）；
  - 同一段连续两次等不到确认 -> 降到 600 字节，只把尚未确认的部分重新分段；
  - 600 字节档下同一段连续两次超时 -> 传输失败；
  - 停等式：一次只发一段，收到覆盖该段的确认才推进。

诊断（可选，见 app/diagnostics.py）只做内存记录：
  - 不改变任何重发/降档规则；
  - 诊断对象异常会被 SafeDiagnostics 吞掉，诊断暂不可用时传输照旧；
  - 不进 UDP 报文，报文长度与协议完全不变。
"""
import os
import socket
import threading
import time
import uuid

from .diagnostics import NullDiagnostics, SafeDiagnostics
from .intervals import IntervalSet
from .protocol import HDR_DATA, MAX_DATAGRAM, pack_data, unpack_ack

LARGE_LIMIT = 1200  # 初始 UDP 载荷上限（字节）
SMALL_LIMIT = 600   # 降档后的 UDP 载荷上限（字节）
MAX_TIMEOUTS = 2    # 同一段连续超时次数阈值
# 传完后额外等多久，专门收“首次超时后迟到的原次回执”用于诊断；
# 只记录、不改变传输结果。诊断关闭时不等待。
LATE_ACK_DRAIN_SEC = float(os.environ.get("LATE_ACK_DRAIN_SEC", "1.0"))


class TransferState:
    """一次传输的共享状态，供 API 查询线程读取。"""

    def __init__(self, tile_id: str, total: int):
        self.tile_id = tile_id
        self.total = total
        self.status = "transferring"  # transferring | done | failed
        self.send_limit = LARGE_LIMIT  # 当前发包上限（UDP 载荷字节数）
        self.timeouts = 0              # 累计超时次数
        self.downgrades = 0            # 降档次数
        self.datagrams_sent = 0        # 累计发出的数据包数（含重发）
        self.error = None
        self._lock = threading.Lock()

    def mark(self, **kwargs):
        with self._lock:
            for key, val in kwargs.items():
                setattr(self, key, val)

    def incr(self, field: str, delta: int = 1):
        with self._lock:
            setattr(self, field, getattr(self, field) + delta)

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "tile_id": self.tile_id,
                "state": self.status,
                "send_limit": self.send_limit,
                "total": self.total,
                "timeouts": self.timeouts,
                "downgrades": self.downgrades,
                "datagrams_sent": self.datagrams_sent,
                "error": self.error,
            }


def _plan_segments(unacked_ranges, chunk_size: int, next_seq: int):
    """把未确认的字节区间切成不超过 chunk_size 的段，返回 [(offset, len, seq)], next_seq。"""
    segments = []
    seq = next_seq
    for start, end in unacked_ranges:
        off = start
        while off < end:
            ln = min(chunk_size, end - off)
            segments.append((off, ln, seq))
            seq += 1
            off += ln
    return segments, seq


def _as_safe_diag(diag):
    if diag is None:
        return SafeDiagnostics(NullDiagnostics())
    if isinstance(diag, SafeDiagnostics):
        return diag
    return SafeDiagnostics(diag)


def run_transfer(state: TransferState, data: bytes, relay_addr, timeout_s: float,
                 diag=None, late_drain_sec: float | None = None):
    """阻塞式传输循环，在后台线程中运行；结果写回 state。

    ``diag`` 为可选的 TileDiagnostics（或任何带同名钩子的对象）。钩子异常
    不会影响传输本身。``late_drain_sec`` 是传完后额外收集迟到回执的时间，
    仅用于诊断；传输出败路径不等待。
    """
    diag = _as_safe_diag(diag)
    if late_drain_sec is None:
        late_drain_sec = LATE_ACK_DRAIN_SEC
    total = len(data)
    tile_uuid = uuid.UUID(state.tile_id)
    acked = IntervalSet()
    limit = LARGE_LIMIT
    seq_counter = 0
    segments, seq_counter = _plan_segments(
        acked.complement(total), limit - HDR_DATA.size, seq_counter)
    idx = 0
    consecutive_timeouts = 0

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.settimeout(timeout_s)
        sock.connect(relay_addr)  # 只接受来自中继的回包
        while idx < len(segments):
            off, ln, seq = segments[idx]
            if acked.covers(off, off + ln):
                # 迟到的 ACK 已覆盖该段，无需再发
                idx += 1
                consecutive_timeouts = 0
                continue
            datagram = pack_data(tile_uuid, off, total, seq, data[off:off + ln])
            sock.send(datagram)
            state.incr("datagrams_sent")
            attempt_no = diag.attempt_sent(
                seq=seq, offset=off, length=ln, tier_limit=limit,
                datagram_size=len(datagram), total=total)
            while True:
                try:
                    datagram = sock.recv(MAX_DATAGRAM)
                except socket.timeout:
                    state.incr("timeouts")
                    consecutive_timeouts += 1
                    diag.attempt_timeout(attempt_no)
                    if consecutive_timeouts >= MAX_TIMEOUTS:
                        if limit > SMALL_LIMIT:
                            # 降档：只把尚未确认的部分按小档重新分段
                            limit = SMALL_LIMIT
                            state.mark(send_limit=limit)
                            state.incr("downgrades")
                            segments, seq_counter = _plan_segments(
                                acked.complement(total), limit - HDR_DATA.size, seq_counter)
                            idx = 0
                            consecutive_timeouts = 0
                        else:
                            state.mark(
                                status="failed",
                                error=(f"segment at offset {off} timed out {MAX_TIMEOUTS}x "
                                       f"at {limit}-byte tier"),
                            )
                            return
                    break  # 重发当前段，或按新分段表从头发送
                parsed = unpack_ack(datagram)
                if parsed is None:
                    continue
                ack_tid, ack_off, ack_len, ack_seq = parsed
                if ack_tid != tile_uuid:
                    continue
                acked.add(ack_off, ack_off + ack_len)
                covers_current = acked.covers(off, off + ln)
                # 回执按实际发包归属：记到当前实际在等的 attempt 上；
                # 若原次 attempt 已超时，记录里会额外打 late 标记。
                diag.ack_received(
                    attempt_no=attempt_no, seq=ack_seq, offset=ack_off,
                    length=ack_len, covers_current=covers_current,
                    current_seq=seq)
                if covers_current:
                    idx += 1
                    consecutive_timeouts = 0
                    break
                # 否则是迟到/重复的 ACK，继续等当前段的确认
        state.mark(status="done")
        # 传输已完成：额外收集一小段时间迟到的原次回执，仅写诊断、不改状态。
        if late_drain_sec > 0 and getattr(diag, "enabled", False):
            deadline = time.monotonic() + late_drain_sec
            sock.settimeout(0.1)
            while time.monotonic() < deadline:
                try:
                    late_dg = sock.recv(MAX_DATAGRAM)
                except socket.timeout:
                    continue
                except OSError:
                    break
                late_parsed = unpack_ack(late_dg)
                if late_parsed is None:
                    continue
                lt_tid, lt_off, lt_len, lt_seq = late_parsed
                if lt_tid != tile_uuid:
                    continue
                diag.ack_received(
                    attempt_no=None, seq=lt_seq, offset=lt_off,
                    length=lt_len, covers_current=False, current_seq=None)
    finally:
        sock.close()
