"""诊断功能测试：记录归属/迟到标记、中继证据判定、UDP 关键场景与 HTTP API。

可直接 ``python3 tests/test_diagnostics.py`` 运行，也可 ``pytest``。
UDP/HTTP 全部绑本机随机端口或线程内 TestClient，不依赖 docker 与外部服务。
"""
import socket
import sys
import threading
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.diagnostics import (  # noqa: E402
    CAUSE_ACK_DROPPED,
    CAUSE_DATA_OVERSIZE,
    CAUSE_NO_TIMEOUT,
    CAUSE_UNDETERMINED,
    TileDiagnostics,
    build_diagnosis_report,
    classify_timeout,
    parse_enabled,
)
from app.protocol import HDR_DATA, pack_data  # noqa: E402

# ---------------------------------------------------------------------------
# 纯单元测试
# ---------------------------------------------------------------------------


def test_parse_enabled():
    assert parse_enabled(None, default=True) is True
    assert parse_enabled(None, default=False) is False
    for v in ("1", "true", "TRUE", "yes", "on", "debug"):
        assert parse_enabled(v) is True
    for v in ("0", "false", "no", "off", ""):
        assert parse_enabled(v) is False
    assert parse_enabled("maybe", default=True) is True


def test_first_timeout_range_and_original_persists():
    d = TileDiagnostics("t1")
    a1 = d.attempt_sent(seq=3, offset=3504, length=1168,
                        tier_limit=1200, datagram_size=1200)
    d.attempt_timeout(a1)
    a2 = d.attempt_sent(seq=3, offset=3504, length=1168,
                        tier_limit=1200, datagram_size=1200)
    d.ack_received(attempt_no=a2, seq=3, offset=3504, length=1168,
                   covers_current=True)
    snap = d.snapshot()
    ft = snap["first_timeout"]
    assert (ft["offset"], ft["length"], ft["end"], ft["seq"]) == (3504, 1168, 4672, 3)
    assert ft["byte_range"] == [3504, 4672]
    assert ft["timeout_number"] == 1
    # 原次记录仍在且保持 timeout，不被重发成功改写
    assert len(snap["attempts"]) == 2
    assert snap["attempts"][0]["status"] == "timeout"
    assert snap["attempts"][0]["ack"] is None
    assert snap["attempts"][1]["status"] == "acked"
    assert snap["attempts"][1]["ack"]["attributed_attempt"] == a2
    # first_timeout 只记录第一次
    d.attempt_timeout(a2)
    assert d.snapshot()["first_timeout"]["timeout_number"] == 1
    assert len(d.snapshot()["timeouts"]) == 2


def test_ack_attribution_and_late_markers():
    d = TileDiagnostics("t2")
    a1 = d.attempt_sent(seq=0, offset=0, length=1000, tier_limit=1200,
                        datagram_size=1032)
    d.attempt_timeout(a1)
    a2 = d.attempt_sent(seq=0, offset=0, length=1000, tier_limit=1200,
                        datagram_size=1032)
    # 重发的回执在 a2 等待期内关闭 a2：按实际发包归属 a2，
    # 但时间上晚于首次超时
    rec = d.ack_received(attempt_no=a2, seq=0, offset=0, length=1000,
                         covers_current=True)
    assert rec["attributed_attempt"] == 2
    assert rec["received_after_first_timeout"] is True
    assert rec["late"] is True
    assert rec["stale_late"] is False
    # 按实际发包归属：它是第 2 次发包等待窗口内拿到的准时回执
    assert rec["on_time_for_attempt"] is True

    # 传完后延迟到达的“原次回执”：无当前 attempt，归到原次 a1，严格迟到
    late = d.ack_received(attempt_no=None, seq=0, offset=0, length=1000,
                          covers_current=False)
    assert late["post_completion"] is True
    assert late["attributed_attempt"] == 1
    assert late["late"] is True
    assert late["stale_late"] is True
    snap = d.snapshot()
    assert len(snap["stale_late_acks"]) == 1
    assert snap["attempts"][0]["late_acks"]  # 原次记录上可查


def test_ontime_ack_not_late():
    d = TileDiagnostics("t3")
    a1 = d.attempt_sent(seq=1, offset=0, length=10, tier_limit=1200,
                        datagram_size=42)
    rec = d.ack_received(attempt_no=a1, seq=1, offset=0, length=10,
                         covers_current=True)
    assert rec["late"] is False
    assert rec["on_time_for_attempt"] is True


def _ev(eid, direction, action, seq, off, length, **extra):
    e = {"id": eid, "direction": direction, "action": action, "seq": seq,
         "offset": off, "length": length, "tile_id": "t",
         "datagram_size": 1200, "relay_limit": 600}
    e.update(extra)
    return e


def test_classify_oversize():
    d = TileDiagnostics("t")
    a1 = d.attempt_sent(seq=3, offset=3504, length=1168, tier_limit=1200,
                        datagram_size=1200)
    d.attempt_timeout(a1)
    snap = d.snapshot()
    events = [_ev(1, "data", "forwarded", 0, 0, 1168),
              _ev(2, "data", "dropped_oversize", 3, 3504, 1168)]
    v = classify_timeout(snap["first_timeout"], snap, events)
    assert v["verdict"] == CAUSE_DATA_OVERSIZE
    assert v["data_event"]["action"] == "dropped_oversize"
    assert v["confidence"] == "high"


def test_classify_ack_dropped():
    d = TileDiagnostics("t")
    a1 = d.attempt_sent(seq=9, offset=4072, length=568, tier_limit=600,
                        datagram_size=600)
    d.attempt_timeout(a1)
    snap = d.snapshot()
    events = [_ev(1, "data", "forwarded", 9, 4072, 568),
              _ev(2, "ack", "dropped_ack", 9, 4072, 568)]
    v = classify_timeout(snap["first_timeout"], snap, events)
    assert v["verdict"] == CAUSE_ACK_DROPPED
    assert v["ack_event"]["action"] == "dropped_ack"


def test_classify_undetermined_cases():
    d = TileDiagnostics("t")
    a1 = d.attempt_sent(seq=2, offset=100, length=50, tier_limit=1200,
                        datagram_size=82)
    d.attempt_timeout(a1)
    snap = d.snapshot()
    ft = snap["first_timeout"]

    v = classify_timeout(ft, snap, None, relay_available=False,
                         relay_error="connection refused")
    assert v["verdict"] == CAUSE_UNDETERMINED
    assert v["reason"] == "relay_diagnostics_unavailable"

    v = classify_timeout(ft, snap, [])
    assert v["verdict"] == CAUSE_UNDETERMINED
    assert v["reason"] == "no_matching_relay_data_record"

    # 数据已转发、ACK 也被中继转发：不能判成中继丢包
    events = [_ev(1, "data", "forwarded", 2, 100, 50),
              _ev(2, "ack", "forwarded", 2, 100, 50)]
    v = classify_timeout(ft, snap, events)
    assert v["verdict"] == CAUSE_UNDETERMINED
    assert v["reason"] == "ack_forwarded_by_relay_but_sender_timed_out"

    # 数据转发后没有任何 ACK 记录：证据不足
    v = classify_timeout(ft, snap, [_ev(1, "data", "forwarded", 2, 100, 50)])
    assert v["verdict"] == CAUSE_UNDETERMINED
    assert v["reason"] == "no_relay_ack_record_after_data_forwarded"


def test_classify_no_timeout():
    v = classify_timeout(None, None, [])
    assert v["verdict"] == CAUSE_NO_TIMEOUT


def test_build_report_shape():
    d = TileDiagnostics("t")
    snap_diag = d.snapshot()
    state = {"tile_id": "t", "state": "transferring"}
    rep = build_diagnosis_report(state, snap_diag, {"events": []})
    for key in ("verdict", "cause", "loss_type", "first_timeout", "attempts",
                "acks", "relay_handling", "timeout_diagnoses", "relay_events",
                "diagnostics_enabled", "classification"):
        assert key in rep
    assert rep["verdict"] == CAUSE_NO_TIMEOUT
    # relay 不可用时报告仍可生成
    rep2 = build_diagnosis_report(state, snap_diag, None, relay_error="x")
    assert rep2["relay_available"] is False
    assert rep2["verdict"] == CAUSE_NO_TIMEOUT  # 无超时优先


def test_udp_packet_length_unchanged():
    """诊断不得增加 UDP 报文长度：头部仍 32B，满档数据报仍 1200/600。"""
    tid = uuid.uuid4()
    dg_large = pack_data(tid, 0, 8192, 0, b"x" * 1168)
    dg_small = pack_data(tid, 0, 8192, 8, b"x" * 568)
    assert HDR_DATA.size == 32
    assert len(dg_large) == 1200
    assert len(dg_small) == 600


# ---------------------------------------------------------------------------
# 进程内 UDP 集成（真实 socket + Relay + 重组 + sender）
# ---------------------------------------------------------------------------

from app.relay import Relay  # noqa: E402
from app.sender import TransferState, run_transfer  # noqa: E402
from app.protocol import MAX_DATAGRAM, unpack_data, pack_ack  # noqa: E402


class _UdpHarness:
    def __init__(self, relay: Relay):
        from app.receiver_main import Reassembly  # 延迟导入，纯单测可无 fastapi

        self.relay = relay
        self.reasm = Reassembly()
        self.rcv = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.rcv.bind(("127.0.0.1", 0))
        self.rcv_port = self.rcv.getsockname()[1]
        self.rsock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.rsock.bind(("127.0.0.1", 0))
        self.relay_addr = self.rsock.getsockname()
        self.target = ("127.0.0.1", self.rcv_port)
        self._stop = False
        threading.Thread(target=self._relay_loop, daemon=True).start()
        threading.Thread(target=self._rcv_loop, daemon=True).start()
        time.sleep(0.03)

    def _relay_loop(self):
        while not self._stop:
            try:
                dg, addr = self.rsock.recvfrom(MAX_DATAGRAM)
                self.relay.handle(dg, addr, self.target, self.rsock)
            except OSError:
                return

    def _rcv_loop(self):
        while not self._stop:
            try:
                dg, addr = self.rcv.recvfrom(MAX_DATAGRAM)
                p = unpack_data(dg)
                if p is None:
                    continue
                tid, off, total, seq, payload = p
                tile = self.reasm.add_segment(tid.hex, total, off, payload)
                if tile is not None:
                    self.rcv.sendto(pack_ack(tid, off, len(payload), seq), addr)
            except OSError:
                return

    def run(self, data, timeout_s=0.25, diag=None):
        tid = uuid.uuid4().hex
        state = TransferState(tid, len(data))
        diag = diag or TileDiagnostics(tid)
        t = threading.Thread(
            target=run_transfer,
            args=(state, data, self.relay_addr, timeout_s),
            kwargs={"diag": diag, "late_drain_sec": 0.15}, daemon=True)
        t.start()
        t.join(20)
        assert not t.is_alive()
        return state, diag

    def close(self):
        self._stop = True
        for s in (self.rsock, self.rcv):
            try:
                s.close()
            except OSError:
                pass


def _first_verdict(state, diag, relay):
    snap = diag.snapshot()
    events = relay.diagnostics(state.tile_id)["events"]
    return classify_timeout(snap["first_timeout"], snap, events)


def test_udp_oversize_scenario():
    relay = Relay(max_payload=600, downgrade_after=-1, drop_ack_seq=-1)
    h = _UdpHarness(relay)
    try:
        state, diag = h.run(bytes((i * 7 + 3) & 255 for i in range(2000)))
        assert state.status == "done", state.error
        v = _first_verdict(state, diag, relay)
        assert v["verdict"] == CAUSE_DATA_OVERSIZE
        assert diag.snapshot()["first_timeout"]["offset"] == 0
        assert diag.snapshot()["first_timeout"]["length"] == 1168
        assert h.reasm.get(state.tile_id).complete
    finally:
        h.close()


def test_udp_ack_drop_scenario_keeps_original_and_attribution():
    relay = Relay(max_payload=1200, downgrade_after=-1, drop_ack_seq=0)
    h = _UdpHarness(relay)
    try:
        state, diag = h.run(b"B" * 1000)
        assert state.status == "done", state.error
        v = _first_verdict(state, diag, relay)
        assert v["verdict"] == CAUSE_ACK_DROPPED
        seq0 = [a for a in diag.snapshot()["attempts"] if a["seq"] == 0]
        assert [a["status"] for a in seq0] == ["timeout", "acked"]
        assert seq0[1]["ack"]["attributed_attempt"] == seq0[1]["attempt"]
        assert seq0[0]["ack"] is None
    finally:
        h.close()


def test_udp_ack_drop_repeats_per_tile():
    """默认 tile 作用域下，同一中继上传多个图块都能复现 ack_dropped。"""
    relay = Relay(max_payload=1200, downgrade_after=-1, drop_ack_seq=0,
                  drop_scope="tile")
    h = _UdpHarness(relay)
    try:
        for _ in range(2):
            state, diag = h.run(b"R" * 800)
            assert state.status == "done", state.error
            v = _first_verdict(state, diag, relay)
            assert v["verdict"] == CAUSE_ACK_DROPPED, v["verdict"]
    finally:
        h.close()


def test_broken_diagnostics_do_not_block_transfer():
    class Broken:
        enabled = True

        def attempt_sent(self, **_):
            raise RuntimeError("diag down")

        def attempt_timeout(self, _):
            raise RuntimeError("diag down")

        def ack_received(self, **_):
            raise RuntimeError("diag down")

    relay = Relay(max_payload=600, downgrade_after=-1)
    h = _UdpHarness(relay)
    try:
        state, _ = h.run(b"D" * 3000, diag=Broken())
        assert state.status == "done", state.error
        assert state.downgrades == 1
    finally:
        h.close()


# ---------------------------------------------------------------------------
# HTTP API（FastAPI TestClient；UDP 走进程内 harness，中继诊断打桩）
# ---------------------------------------------------------------------------


def test_http_diagnosis_endpoint_and_disable():
    from fastapi.testclient import TestClient
    from app import api_main

    relay = Relay(max_payload=600, downgrade_after=-1, drop_ack_seq=-1)
    h = _UdpHarness(relay)
    old_addr = api_main.RELAY_ADDR
    old_receiver = api_main.RECEIVER_URL
    old_fetch = api_main._fetch_relay_diagnostics
    api_main.RELAY_ADDR = h.relay_addr
    api_main.RECEIVER_URL = "http://127.0.0.1:1"

    def _fake_fetch(tile_id):
        return relay.diagnostics(tile_id), None

    api_main._fetch_relay_diagnostics = _fake_fetch
    try:
        with TestClient(api_main.app) as client:
            r = client.post("/tiles?diagnostics=1", content=b"X" * 2000)
            assert r.status_code == 201, r.text
            tid = r.json()["tile_id"]

            deadline = time.time() + 15
            state = None
            while time.time() < deadline:
                state = client.get(f"/tiles/{tid}/status").json()["state"]
                if state in ("done", "failed"):
                    break
                time.sleep(0.1)
            assert state == "done"

            resp = client.get(f"/tiles/{tid}/diagnosis")
            assert resp.status_code == 200
            rep = resp.json()
            assert rep["verdict"] == CAUSE_DATA_OVERSIZE
            assert rep["first_timeout"]["byte_range"] == [0, 1168]
            assert rep["relay_available"] is True
            assert client.get(f"/diagnostics/{tid}").status_code == 200

            # 显式关闭诊断 -> 409
            r2 = client.post("/tiles?diagnostics=0", content=b"Y" * 100)
            tid2 = r2.json()["tile_id"]
            assert r2.json()["diagnostics_enabled"] is False
            deadline = time.time() + 10
            while time.time() < deadline:
                st2 = client.get(f"/tiles/{tid2}/status").json()["state"]
                if st2 in ("done", "failed"):
                    break
                time.sleep(0.1)
            assert client.get(f"/tiles/{tid2}/diagnosis").status_code == 409
            assert client.get("/tiles/does-not-exist/diagnosis").status_code == 404
    finally:
        api_main.RELAY_ADDR = old_addr
        api_main.RECEIVER_URL = old_receiver
        api_main._fetch_relay_diagnostics = old_fetch
        h.close()


def test_http_diagnosis_when_relay_http_down():
    from fastapi.testclient import TestClient
    from app import api_main

    relay = Relay(max_payload=600, downgrade_after=-1, drop_ack_seq=-1)
    h = _UdpHarness(relay)
    old_addr = api_main.RELAY_ADDR
    old_receiver = api_main.RECEIVER_URL
    old_diag_url = api_main.RELAY_DIAG_URL
    api_main.RELAY_ADDR = h.relay_addr
    api_main.RECEIVER_URL = "http://127.0.0.1:1"
    api_main.RELAY_DIAG_URL = "http://127.0.0.1:1"  # 中继诊断不可用
    try:
        with TestClient(api_main.app) as client:
            tid = client.post("/tiles?diagnostics=1", content=b"Q" * 1500).json()["tile_id"]
            deadline = time.time() + 15
            while time.time() < deadline:
                st = client.get(f"/tiles/{tid}/status").json()["state"]
                if st in ("done", "failed"):
                    break
                time.sleep(0.1)
            assert st == "done"  # 诊断不可用不影响重发/降档传完
            resp = client.get(f"/tiles/{tid}/diagnosis")
            assert resp.status_code == 200
            rep = resp.json()
            assert rep["relay_available"] is False
            assert rep["verdict"] == CAUSE_UNDETERMINED
            assert rep["undetermined"] is True
            assert rep["reason"] == "relay_diagnostics_unavailable"
            # status?diagnostics=1 也能内嵌诊断且不破坏 status
            s = client.get(f"/tiles/{tid}/status?diagnostics=1").json()
            assert "diagnosis" in s and s["state"] == "done"
    finally:
        api_main.RELAY_ADDR = old_addr
        api_main.RECEIVER_URL = old_receiver
        api_main.RELAY_DIAG_URL = old_diag_url
        h.close()


def _run_all():
    fns = [(n, f) for n, f in sorted(globals().items())
           if n.startswith("test_") and callable(f)]
    passed = 0
    for name, fn in fns:
        fn()
        print(f"PASS {name}")
        passed += 1
    print(f"all {passed} diagnostics tests passed")


if __name__ == "__main__":
    _run_all()
