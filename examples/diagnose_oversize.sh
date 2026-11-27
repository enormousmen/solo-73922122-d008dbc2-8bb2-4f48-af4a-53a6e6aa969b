#!/usr/bin/env bash
# API 排查示例一：数据包超限被丢（data_dropped_oversize）。
#
# 推荐先启动隔离场景的 compose：
#   docker compose -f docker-compose.yml -f docker-compose.oversize.yml up --build
# 然后另开终端运行本脚本：
#   ./examples/diagnose_oversize.sh
#
# 也可指向任意已按“中继上限 600、初始 1200 档首发必超限”配置好的服务：
#   API_URL=http://localhost:8000 ./examples/diagnose_oversize.sh
set -euo pipefail

API=${API_URL:-http://localhost:8000}
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

echo "== 1. 生成 2400B 图块并以 ?diagnostics=1 开启诊断上传 =="
head -c 2400 /dev/urandom > "$WORK/tile.bin"
TILE_ID=$(curl -sf -X POST --data-binary @"$WORK/tile.bin" \
  -H 'Content-Type: application/octet-stream' \
  "$API/tiles?diagnostics=1" | jq -r .tile_id)
echo "tile_id=$TILE_ID"

echo "== 2. 等传输结束（首发 1200B 档被丢两次 -> 降 600 档传完） =="
while :; do
  S=$(curl -sf "$API/tiles/$TILE_ID/status")
  STATE=$(echo "$S" | jq -r .state)
  echo "  state=$STATE limit=$(echo "$S" | jq -r .send_limit) timeouts=$(echo "$S" | jq -r .timeouts)"
  case "$STATE" in
    done) break ;;
    failed) echo "传输失败: $(echo "$S" | jq -r .error)" >&2; exit 1 ;;
  esac
  sleep 0.3
done

echo "== 3. 用图块 ID 查首次超时与中继对那次发包的处理 =="
D=$(curl -sf "$API/tiles/$TILE_ID/diagnosis")
echo "$D" | jq '{
  verdict, label_zh, reason,
  first_timeout: (.first_timeout | {seq, offset, length, "end": .end, byte_range, tier_limit, datagram_size}),
  relay_data_packet: (.relay_handling.data_packet
                      | {direction, action, reason, seq, offset, length,
                         datagram_size, relay_limit}),
  relay_ack_packet: .relay_handling.ack_packet,
  evidence, confidence
}'

echo "== 4. 同段原次记录在重发/降档后仍可查（前两条同 seq 记录） =="
echo "$D" | jq -c '(.first_timeout.offset) as $off
  | .attempts[] | select(.offset == $off)
  | {attempt, seq, offset, length, status, timed_out_at}'

echo "== 5. 结论断言 =="
echo "$D" | jq -e '.verdict == "data_dropped_oversize"' >/dev/null \
  && echo "OK: 判定为【数据包超限被丢】" \
  || { echo "FAIL: 未得到 data_dropped_oversize，实际 verdict=$(echo "$D" | jq -r .verdict)"; exit 1; }

curl -sf "$API/tiles/$TILE_ID/download" -o "$WORK/out.bin"
cmp "$WORK/tile.bin" "$WORK/out.bin" && echo "OK: 图块下载校验一致"
