"""图块传输 API（发送侧）。

- POST /tiles                上传图块（<=32 KiB），后台经 UDP 中继开始传输
                             支持 ?diagnostics=1（默认开启，?diagnostics=0 关闭）
- GET  /tiles/{id}/status    查询当前发包上限、传输状态及接收端已收的不重复字节数
- GET  /tiles/{id}/diagnosis 查询首次超时的字节范围、每次实际发包记录，以及
                             中继对那次发包的处理与丢包原因判定
                             （/tiles/{id}/diagnostics 等为等价别名）
- GET  /tiles/{id}/download  传输成功后取回接收端重组出的原图块

诊断全部在内存；中继诊断接口暂时取不到时，diagnosis 仍返回发送侧记录，
中继结论为 undetermined，传输线程本身不依赖诊断。
"""
import os
import threading
import uuid

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import Response

from .diagnostics import (
    DiagnosticHub,
    build_diagnosis_report,
    parse_enabled,
)
from .sender import LARGE_LIMIT, TransferState, run_transfer

MAX_TILE_BYTES = 32 * 1024  # 一次上传最多 32 KiB
RELAY_HOST = os.environ.get("RELAY_HOST", "127.0.0.1")
RELAY_PORT = int(os.environ.get("RELAY_PORT", "9999"))
RELAY_ADDR = (RELAY_HOST, RELAY_PORT)
RECEIVER_URL = os.environ.get("RECEIVER_URL", "http://127.0.0.1:9001").rstrip("/")
SEND_TIMEOUT_SEC = float(os.environ.get("SEND_TIMEOUT_SEC", "0.5"))
# 中继 HTTP 诊断/统计端口（compose 里与 UDP 9999 不同，默认 9100）
RELAY_DIAG_URL = os.environ.get(
    "RELAY_DIAG_URL",
    os.environ.get("RELAY_STATS_URL", f"http://{RELAY_HOST}:9100"),
).rstrip("/")

app = FastAPI(title="Tile Transfer API")
_transfers: dict[str, TransferState] = {}
_diag_hub = DiagnosticHub()

# 上传时可开启诊断的参数名/请求头别名（不同调用习惯都能识别）
_DIAG_PARAM_KEYS = ("diagnostics", "diagnostic", "diagnose", "diag",
                    "debug", "enable_diagnostics")
_DIAG_HEADER_KEYS = ("x-diagnostics", "x-diagnostic", "x-diagnose",
                     "x-enable-diagnostics", "x-debug")


def _diagnostics_requested(request: Request) -> bool:
    """默认开启诊断；只有显式传假值才关闭。裸 ``?diagnostics`` 视为开启。"""
    qp = request.query_params
    for key in _DIAG_PARAM_KEYS:
        if key in qp:
            raw = qp.get(key)
            if raw is None or str(raw).strip() == "":
                return True  # 裸标志位
            return parse_enabled(raw, default=True)
    for header in _DIAG_HEADER_KEYS:
        if header in request.headers:
            raw = request.headers.get(header)
            if raw is None or str(raw).strip() == "":
                return True
            return parse_enabled(raw, default=True)
    return True


@app.post("/tiles", status_code=201)
async def upload_tile(request: Request):
    body = await request.body()
    if not body:
        raise HTTPException(400, "empty tile body")
    if len(body) > MAX_TILE_BYTES:
        raise HTTPException(413, f"tile too large: {len(body)} bytes > {MAX_TILE_BYTES}")
    tile_id = uuid.uuid4().hex
    state = TransferState(tile_id, len(body))
    _transfers[tile_id] = state

    diagnostics_enabled = _diagnostics_requested(request)
    # 诊断对象创建失败也不能影响上传与传输
    try:
        diag = _diag_hub.start(tile_id, enabled=diagnostics_enabled)
    except Exception:
        diag = None

    threading.Thread(
        target=run_transfer,
        args=(state, body, RELAY_ADDR, SEND_TIMEOUT_SEC),
        kwargs={"diag": diag if diagnostics_enabled else None},
        daemon=True,
    ).start()
    return {
        "tile_id": tile_id,
        "size": len(body),
        "send_limit": LARGE_LIMIT,
        "diagnostics_enabled": diagnostics_enabled,
        "diagnosis_url": f"/tiles/{tile_id}/diagnosis",
        "diagnostics_url": f"/tiles/{tile_id}/diagnostics",
    }


@app.get("/tiles/{tile_id}/status")
def tile_status(tile_id: str, request: Request):
    state = _transfers.get(tile_id)
    if state is None:
        raise HTTPException(404, "unknown tile_id")
    snap = state.snapshot()
    receiver = None
    try:
        resp = httpx.get(f"{RECEIVER_URL}/tiles/{tile_id}/status", timeout=2.0)
        if resp.status_code == 200:
            receiver = resp.json()
    except httpx.HTTPError:
        pass
    body = {**snap, "receiver": receiver}
    # 兼容“在 status 上直接带诊断”的调用方式：?diagnostics=1 时内嵌 diagnosis
    qp = request.query_params
    if any(k in qp for k in _DIAG_PARAM_KEYS) and _diagnostics_requested(request):
        try:
            diag = _diag_hub.get(tile_id)
            if diag is not None and diag.enabled:
                relay_payload, relay_error = _fetch_relay_diagnostics(tile_id)
                body["diagnosis"] = build_diagnosis_report(
                    snap, diag.snapshot(), relay_payload,
                    relay_error=relay_error)
        except Exception as exc:  # 诊断内嵌失败不影响 status 主响应
            body["diagnosis_error"] = str(exc)
    return body


@app.get("/tiles/{tile_id}/download")
def tile_download(tile_id: str):
    state = _transfers.get(tile_id)
    if state is None:
        raise HTTPException(404, "unknown tile_id")
    snap = state.snapshot()
    if snap["state"] != "done":
        # 传输成功才开放原图块下载
        raise HTTPException(409, f"transfer not complete (state={snap['state']})")
    try:
        resp = httpx.get(f"{RECEIVER_URL}/tiles/{tile_id}/download", timeout=5.0)
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"receiver unreachable: {exc}")
    if resp.status_code != 200:
        raise HTTPException(502, f"receiver refused download: HTTP {resp.status_code}")
    return Response(content=resp.content, media_type="application/octet-stream")


def _fetch_relay_diagnostics(tile_id: str):
    """返回 (payload, error)。任何失败都不抛，交由判定函数报证据不足。"""
    try:
        resp = httpx.get(
            f"{RELAY_DIAG_URL}/diagnostics",
            params={"tile_id": tile_id, "limit": 2000},
            timeout=1.5,
        )
        if resp.status_code != 200:
            return None, f"relay diagnostics HTTP {resp.status_code}"
        return resp.json(), None
    except httpx.HTTPError as exc:
        return None, f"relay diagnostics unreachable: {type(exc).__name__}: {exc}"
    except ValueError as exc:
        return None, f"relay diagnostics bad json: {exc}"


def _diagnosis_response(tile_id: str):
    state = _transfers.get(tile_id)
    if state is None:
        raise HTTPException(404, "unknown tile_id")
    diag = _diag_hub.get(tile_id)
    if diag is not None and not diag.enabled:
        raise HTTPException(
            409,
            {"message": "diagnostics disabled for this tile; re-upload with "
                        "?diagnostics=1 to enable",
             "diagnostics_enabled": False, "tile_id": tile_id},
        )
    diag_snap = diag.snapshot() if diag is not None else None
    relay_payload, relay_error = _fetch_relay_diagnostics(tile_id)
    return build_diagnosis_report(
        state.snapshot(), diag_snap, relay_payload, relay_error=relay_error)


# 同一处理函数挂多组常见路径别名，方便值班/脚本和不同调用约定
@app.get("/tiles/{tile_id}/diagnosis")
@app.get("/tiles/{tile_id}/diagnostics")
@app.get("/tiles/{tile_id}/diagnose")
@app.get("/tiles/{tile_id}/timeout")
@app.get("/tiles/{tile_id}/timeouts")
@app.get("/tiles/{tile_id}/first-timeout")
@app.get("/tiles/{tile_id}/first_timeout")
def tile_diagnosis(tile_id: str):
    return _diagnosis_response(tile_id)


@app.get("/diagnosis/{tile_id}")
def global_diagnosis_alias(tile_id: str):
    return _diagnosis_response(tile_id)


@app.get("/diagnostics/{tile_id}")
def global_diagnostics_alias(tile_id: str):
    return _diagnosis_response(tile_id)


def _diagnosis_by_query(tile_id: str | None, id: str | None):  # noqa: A002
    tid = tile_id or id
    if not tid:
        raise HTTPException(400, "tile_id query parameter is required")
    return _diagnosis_response(tid)


@app.get("/diagnosis")
def diagnosis_collection(tile_id: str | None = None, id: str | None = None):
    return _diagnosis_by_query(tile_id, id)


@app.get("/diagnostics")
def diagnostics_collection(tile_id: str | None = None, id: str | None = None):
    return _diagnosis_by_query(tile_id, id)


@app.get("/health")
def health():
    return {"ok": True, "diagnostics": True, "relay_diag_url": RELAY_DIAG_URL}
