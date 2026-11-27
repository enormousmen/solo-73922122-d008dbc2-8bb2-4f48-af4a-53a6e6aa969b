#!/usr/bin/env bash
# 默认 compose 场景的一站式排查：一次传输里同时出现两类丢包。
#   docker compose up --build
#   ./examples/diagnose_losses.sh
#
# 默认中继：转发 3 个数据包后 1200->600（seq=3 的首发 1200B 包超限被丢两次，
# 构成“首次超时”），并丢弃 seq=9 的一份 ACK（构成后面的“确认包被丢”超时）。
set -euo pipefail

API=${API_URL:-http://localhost:8000}
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

echo "== 1. 生成 8KiB 图块，?diagnostics=1 上传 =="
head -c 8192 /dev/urandom > "$WORK/tile.bin"
TILE_ID=$(curl -sf -X POST --data-binary @"$WORK/tile.bin" \
  -H 'Content-Type: application/octet-stream' \
  "$API/tiles?diagnostics=1" | jq -r .tile_id)
echo "tile_id=$TILE_ID"

echo "== 2. 等到 done =="
while :; do
  S=$(curl -sf "$API/tiles/$TILE_ID/status")
  STATE=$(echo "$S" | jq -r .state)
  echo "  state=$STATE limit=$(echo "$S" | jq -r .send_limit) timeouts=$(echo "$S" | jq -r .timeouts)"
  [ "$STATE" = done ] && break
  [ "$STATE" = failed ] && { echo "传输失败: $(echo "$S" | jq -r .error)" >&2; exit 1; }
  sleep 0.3
done

D=$(curl -sf "$API/tiles/$TILE_ID/diagnosis")

echo "== 3. 首次超时：字节范围 + 中继处理（应为数据包超限被丢） =="
echo "$D" | jq '{
  verdict, label_zh,
  first_timeout: (.first_timeout | {seq, offset, length, byte_range, datagram_size, tier_limit}),
  relay_data_action: .relay_handling.data_packet.action,
  relay_limit: .relay_handling.data_packet.relay_limit,
  evidence
}'

echo "== 4. 本次传输全部超时的判定（应能再找到一条 ack_dropped） =="
echo "$D" | jq -c '.timeout_diagnoses[]
  | {n: .timeout_number, attempt, seq, offset, length, verdict, reason}'

echo "== 5. 单独看“确认包被丢”的那次超时 =="
echo "$D" | jq '[.timeout_diagnoses[] | select(.verdict=="ack_dropped")][0]
  | {timeout_number, seq, offset, length, verdict,
     data_action: .classification.data_event.action,
     ack_action: .classification.ack_event.action,
     evidence: .classification.evidence}'

echo "== 6. 原次记录与计数（重发成功后 attempts 仍全在） =="
echo "$D" | jq '.counts'

echo "$D" | jq -e '.verdict == "data_dropped_oversize"' >/dev/null
echo "$D" | jq -e '[.timeout_diagnoses[].verdict] | index("ack_dropped")' >/dev/null
curl -sf "$API/tiles/$TILE_ID/download" -o "$WORK/out.bin"
cmp "$WORK/tile.bin" "$WORK/out.bin"
echo "OK: 首次超时=数据包超限被丢；另查到确认包被丢；图块校验一致"
