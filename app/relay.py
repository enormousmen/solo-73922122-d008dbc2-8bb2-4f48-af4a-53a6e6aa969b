"""UDP 中继：模拟隧道 MTU 调小。

- 静默丢弃超过当前上限的数据包（发送端 -> 接收端方向）；
- 转发指定数量的数据包后降档（上限由 RELAY_MAX_PAYLOAD 降为 RELAY_MAX_PAYLOAD_AFTER）；
- 可丢弃指定 seq 的一份确认（RELAY_DROP_ACK_SEQ，只丢一次）；
- 可延迟指定 seq 的一份确认（RELAY_DELAY_ACK_SEQ / RELAY_DELAY_ACK_MS，只延迟一次），
  用于复现“首次超时后才到的迟到回执”；
- 内存记录每个数据/确认包的处理动作，GET /stats 暴露聚合计数，
  GET /diagnostics（/events）暴露逐包记录，可按 tile_id 过滤。

诊断记录只在中继内存里（有上限的环形缓冲），不改变任何转发报文。
"""
import json
import os
import socket
import threading
import time
from collections import deque
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlparse

from .protocol import MAX_DATAGRAM, unpack_ack, unpack_data

LISTEN_PORT = int(os.environ.get("RELAY_LISTEN_PORT", "9999"))
TARGET_HOST = os.environ.get("RELAY_TARGET_HOST", "127.0.0.1")
TARGET_PORT = int(os.environ.get("RELAY_TARGET_PORT", "9000"))
MAX_PAYLOAD = int(os.environ.get("RELAY_MAX_PAYLOAD", "1200"))
DOWNGRADE_AFTER = int(os.environ.get("RELAY_DOWNGRADE_AFTER", "-1"))  # <0 表示不降档
MAX_PAYLOAD_AFTER = int(os.environ.get("RELAY_MAX_PAYLOAD_AFTER", "600"))
DROP_ACK_SEQ = int(os.environ.get("RELAY_DROP_ACK_SEQ", "-1"))        # <0 表示不丢
# tile（默认，每个 tile 的该 seq 第一份 ACK 丢一次）| global（整个中继只丢一次）
DROP_ACK_SCOPE = os.environ.get("RELAY_DROP_ACK_SCOPE", "tile").strip().lower()
DELAY_ACK_SEQ = int(os.environ.get("RELAY_DELAY_ACK_SEQ", "-1"))       # <0 表示不延迟
DELAY_ACK_MS = int(os.environ.get("RELAY_DELAY_ACK_MS", "700"))
DELAY_ACK_SCOPE = os.environ.get("RELAY_DELAY_ACK_SCOPE", "tile").strip().lower()
STATS_PORT = int(os.environ.get("RELAY_STATS_PORT", "9100"))
EVENTS_MAX = int(os.environ.get("RELAY_EVENTS_MAX", "10000"))


class Relay:
    def __init__(self, *, max_events: int = EVENTS_MAX,
                 max_payload: int = MAX_PAYLOAD,
                 downgrade_after: int = DOWNGRADE_AFTER,
                 max_payload_after: int = MAX_PAYLOAD_AFTER,
                 drop_ack_seq: int = DROP_ACK_SEQ,
                 drop_scope: str = DROP_ACK_SCOPE,
                 delay_ack_seq: int = DELAY_ACK_SEQ,
                 delay_ack_ms: int = DELAY_ACK_MS,
                 delay_scope: str = DELAY_ACK_SCOPE):
        self.data_forwarded = 0    # 已转发的数据包数（发送端 -> 接收端）
        self.ack_forwarded = 0     # 已转发的确认数
        self.dropped_oversize = 0  # 超限被静默丢弃的数据包数
        self.dropped_acks = 0      # 被丢弃的确认数
        self.delayed_acks = 0      # 被延迟的确认数
        self.sender_addr = None
        self._ack_dropped_once = False
        self._ack_delayed_once = False
        self._dropped_ack_tiles: set[str] = set()
        self._delayed_ack_tiles: set[str] = set()
        self._max_payload = max_payload
        self._downgrade_after = downgrade_after
        self._max_payload_after = max_payload_after
        self._drop_ack_seq_cfg = drop_ack_seq
        self._drop_scope = (drop_scope or "tile").lower()
        self._delay_ack_seq_cfg = delay_ack_seq
        self._delay_ack_ms = delay_ack_ms
        self._delay_scope = (delay_scope or "tile").lower()
        self._lock = threading.Lock()
        # 逐包处理记录（纯内存、有上限）
        self.events: deque = deque(maxlen=max_events)
        self._event_id = 0

    def current_limit(self) -> int:
        if 0 <= self._downgrade_after <= self.data_forwarded:
            return self._max_payload_after
        return self._max_payload

    # -- 诊断记录 -----------------------------------------------------------

    def _record(self, *, direction: str, action: str, datagram: bytes,
                parsed, reason: str | None = None,
                delayed: bool = False, delay_ms: int | None = None,
                forwarded_at: float | None = None) -> dict:
        """parsed 为 unpack_data/unpack_ack 的结果或 None。任何解析失败都不影响转发。"""
        event = {
            "id": 0,
            "ts": time.time(),
            "direction": direction,   # data | ack
            "action": action,         # forwarded | dropped_oversize | dropped_ack
            "reason": reason,
            "tile_id": None,
            "seq": None,
            "offset": None,
            "length": None,           # data=payload 长度；ack=回执区间长度
            "total": None,
            "datagram_size": len(datagram),
            "relay_limit": self.current_limit(),
            "delayed": delayed,
            "delay_ms": delay_ms,
            "forwarded_at": forwarded_at,
        }
        try:
            if parsed is not None:
                tid, a, b, seq = parsed[0], parsed[1], parsed[2], parsed[3]
                event["tile_id"] = getattr(tid, "hex", str(tid))
                event["seq"] = seq
                if direction == "data":
                    # unpack_data: (tile, offset, total, seq, payload)
                    event["offset"] = a
                    event["total"] = b
                    event["length"] = len(parsed[4])
                else:
                    # unpack_ack: (tile, offset, length, seq)
                    event["offset"] = a
                    event["length"] = b
        except Exception:
            pass
        with self._lock:
            self._event_id += 1
            event["id"] = self._event_id
            self.events.append(event)
        return event

    def query_events(self, tile_id: str | None = None,
                     limit: int = 1000) -> list[dict]:
        with self._lock:
            items = list(self.events)
        if tile_id:
            tile_id = tile_id.replace("-", "").lower()
            items = [e for e in items
                     if (e.get("tile_id") or "").replace("-", "").lower() == tile_id]
        if limit and limit > 0:
            items = items[-limit:]
        return items

    # -- 转发主逻辑 ---------------------------------------------------------

    def handle(self, datagram: bytes, addr, target, sock: socket.socket):
        if addr == target:
            # 接收端 -> 发送端（确认方向）
            parsed = unpack_ack(datagram)
            seq = parsed[3] if parsed is not None else None
            tile_hex = getattr(parsed[0], "hex", None) if parsed is not None else None
            with self._lock:
                if seq != self._drop_ack_seq_cfg:
                    drop_match = False
                elif self._drop_scope == "global":
                    drop_match = not self._ack_dropped_once
                    if drop_match:
                        self._ack_dropped_once = True
                else:  # tile：每个 tile 的该 seq 第一份只丢一次
                    drop_match = tile_hex not in self._dropped_ack_tiles
                    if drop_match and tile_hex is not None:
                        self._dropped_ack_tiles.add(tile_hex)

                if seq != self._delay_ack_seq_cfg:
                    delay_match = False
                elif self._delay_scope == "global":
                    delay_match = not self._ack_delayed_once
                    if delay_match:
                        self._ack_delayed_once = True
                else:
                    delay_match = tile_hex not in self._delayed_ack_tiles
                    if delay_match and tile_hex is not None:
                        self._delayed_ack_tiles.add(tile_hex)

            if drop_match:
                with self._lock:
                    self.dropped_acks += 1
                self._record(direction="ack", action="dropped_ack",
                             datagram=datagram, parsed=parsed,
                             reason="configured_relay_drop_ack_seq")
                return  # 丢弃指定的一份确认

            if delay_match and self.sender_addr is not None:
                with self._lock:
                    self.delayed_acks += 1
                sender = self.sender_addr
                delay_s = max(0, self._delay_ack_ms) / 1000.0

                def _delayed_forward():
                    time.sleep(delay_s)
                    try:
                        sock.sendto(datagram, sender)
                    except OSError:
                        return
                    with self._lock:
                        self.ack_forwarded += 1
                    self._record(direction="ack", action="forwarded",
                                 datagram=datagram, parsed=parsed,
                                 reason="configured_delay_then_forward",
                                 delayed=True, delay_ms=self._delay_ack_ms,
                                 forwarded_at=time.time())

                threading.Thread(target=_delayed_forward, daemon=True).start()
                return  # 稍后由定时器线程转发

            if self.sender_addr is not None:
                sock.sendto(datagram, self.sender_addr)
                with self._lock:
                    self.ack_forwarded += 1
                self._record(direction="ack", action="forwarded",
                             datagram=datagram, parsed=parsed)
            return
        # 发送端 -> 接收端（数据方向）
        self.sender_addr = addr
        parsed_data = unpack_data(datagram)
        if len(datagram) > self.current_limit():
            with self._lock:
                self.dropped_oversize += 1
            self._record(direction="data", action="dropped_oversize",
                         datagram=datagram, parsed=parsed_data,
                         reason="datagram_larger_than_relay_limit")
            return  # 静默丢弃超限数据包
        sock.sendto(datagram, target)
        with self._lock:
            self.data_forwarded += 1
        self._record(direction="data", action="forwarded",
                     datagram=datagram, parsed=parsed_data)

    def stats(self) -> dict:
        with self._lock:
            return {
                "data_forwarded": self.data_forwarded,
                "ack_forwarded": self.ack_forwarded,
                "dropped_oversize": self.dropped_oversize,
                "dropped_acks": self.dropped_acks,
                "delayed_acks": self.delayed_acks,
                "current_limit": self.current_limit(),
                "events_recorded": len(self.events),
                # 常见命名别名
                "oversize_dropped": self.dropped_oversize,
                "ack_dropped": self.dropped_acks,
                "dropped_ack": self.dropped_acks,
                "config": {
                    "max_payload": self._max_payload,
                    "downgrade_after": self._downgrade_after,
                    "max_payload_after": self._max_payload_after,
                    "drop_ack_seq": self._drop_ack_seq_cfg,
                    "drop_ack_scope": self._drop_scope,
                    "delay_ack_seq": self._delay_ack_seq_cfg,
                    "delay_ack_ms": self._delay_ack_ms,
                    "delay_ack_scope": self._delay_scope,
                },
            }

    def diagnostics(self, tile_id: str | None = None,
                    limit: int = 1000) -> dict:
        events = self.query_events(tile_id, limit)
        return {
            "available": True,
            "tile_id": tile_id,
            "count": len(events),
            "events": events,
            "stats": self.stats(),
        }


def _make_diagnostics(relay: Relay, query: dict) -> dict:
    tile_id = None
    for key in ("tile_id", "tile", "id"):
        if query.get(key):
            tile_id = query[key][0]
            break
    try:
        limit = int(query.get("limit", ["1000"])[0])
    except (ValueError, IndexError):
        limit = 1000
    events = relay.query_events(tile_id, limit)
    return {
        "available": True,
        "tile_id": tile_id,
        "count": len(events),
        "events": events,
        "stats": relay.stats(),
    }


def build_stats_server(relay: Relay, port: int = STATS_PORT,
                       host: str = "0.0.0.0") -> HTTPServer:
    """构造中继 HTTP 服务（/stats、/diagnostics、/events）。"""

    class Handler(BaseHTTPRequestHandler):
        def _send_json(self, code: int, body):
            raw = json.dumps(body).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self):
            parsed = urlparse(self.path)
            path = parsed.path.rstrip("/") or "/"
            query = parse_qs(parsed.query)

            if path == "/stats":
                self._send_json(200, relay.stats())
                return
            if path in ("/diagnostics", "/events", "/packets", "/records", "/logs"):
                self._send_json(200, _make_diagnostics(relay, query))
                return
            # /tiles/{tile_id}/diagnostics|events|packets|records|logs
            parts = path.split("/")
            if (len(parts) == 4 and parts[1] == "tiles"
                    and parts[3] in ("diagnostics", "events", "packets",
                                    "records", "logs")):
                query.setdefault("tile_id", [parts[2]])
                self._send_json(200, _make_diagnostics(relay, query))
                return
            if path == "/health":
                self._send_json(200, {"ok": True})
                return
            self._send_json(404, {"detail": "not found",
                                  "paths": ["/stats", "/diagnostics",
                                            "/tiles/{tile_id}/diagnostics"]})

        def log_message(self, *_args):
            pass

    return HTTPServer((host, port), Handler)


def _serve_stats(relay: Relay):
    build_stats_server(relay, STATS_PORT).serve_forever()


def _resolve(host: str, attempts: int = 30) -> str:
    for _ in range(attempts):
        try:
            return socket.gethostbyname(host)
        except socket.gaierror:
            time.sleep(1)
    raise SystemExit(f"cannot resolve target host: {host}")


def main():
    target = (_resolve(TARGET_HOST), TARGET_PORT)
    relay = Relay()
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("0.0.0.0", LISTEN_PORT))
    threading.Thread(target=_serve_stats, args=(relay,), daemon=True).start()
    print(f"relay udp:{LISTEN_PORT} -> {target[0]}:{target[1]} "
          f"limit={MAX_PAYLOAD} downgrade_after={DOWNGRADE_AFTER} "
          f"limit_after={MAX_PAYLOAD_AFTER} drop_ack_seq={DROP_ACK_SEQ} "
          f"delay_ack_seq={DELAY_ACK_SEQ}({DELAY_ACK_MS}ms)", flush=True)
    while True:
        datagram, addr = sock.recvfrom(MAX_DATAGRAM)
        relay.handle(datagram, addr, target, sock)


if __name__ == "__main__":
    main()
