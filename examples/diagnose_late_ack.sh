#!/usr/bin/env bash
# 附加示例：首次超时后才到的“原次回执”被标为迟到。
#   docker compose -f docker-compose.yml -f docker-compose.lateack.yml up --build
#   ./examples/diagnose_late_ack.sh
set -euo pipefail

API=${API_URL:-http://localhost:8000}
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

head -c 20000 /dev/urandom > "$WORK/tile.bin"
TILE_ID=$(curl -sf -X POST --data-binary @"$WORK/tile.bin" \
  -H 'Content-Type: application/octet-stream' \
  "$API/tiles?diagnostics=1" | jq -r .tile_id)
echo "tile_id=$TILE_ID"

while :; do
  STATE=$(curl -sf "$API/tiles/$TILE_ID/status" | jq -r .state)
  [ "$STATE" = done ] && break
  [ "$STATE" = failed ] && { echo "传输失败" >&2; exit 1; }
  sleep 0.3
done

# 中继延迟 700ms，api 传完后还会收集 2s 迟到回执，稍等再查
sleep 1
D=$(curl -sf "$API/tiles/$TILE_ID/diagnosis")

echo "== 迟到回执（late=首次超时后到；stale_late=延迟的原次回执） =="
echo "$D" | jq '{counts, late_acks: [.late_acks[]
  | {seq, late, stale_late, attributed_attempt, late_for_attempt, post_completion}]}'

echo "== 中继侧可见的延迟转发记录 =="
echo "$D" | jq '[.relay_events[] | select(.direction=="ack" and .seq==0)
  | {action, delayed, delay_ms, ts}]'

echo "$D" | jq -e '.stale_late_acks | length >= 1' >/dev/null \
  && echo "OK: 已查到标为迟到的原次回执" \
  || { echo "FAIL: 没有 stale_late 记录"; exit 1; }

curl -sf "$API/tiles/$TILE_ID/download" -o "$WORK/out.bin"
cmp "$WORK/tile.bin" "$WORK/out.bin" && echo "OK: 图块校验一致"
