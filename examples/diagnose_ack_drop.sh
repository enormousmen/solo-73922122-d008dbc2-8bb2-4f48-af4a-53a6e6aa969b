#!/usr/bin/env bash
# API 排查示例二：确认包被丢（ack_dropped）。
#
# 推荐先启动隔离场景的 compose：
#   docker compose -f docker-compose.yml -f docker-compose.ackdrop.yml up --build
# 然后另开终端运行本脚本：
#   ./examples/diagnose_ack_drop.sh
#
# 场景：中继正常转发数据包，但丢弃 seq=0 的第一份 ACK（仅一次）。
# 同段重发后第二份 ACK 被转发 -> 重发成功；原次超时记录保留，
# 成功回执按实际发包归到第 2 次 attempt。
set -euo pipefail

API=${API_URL:-http://localhost:8000}
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

echo "== 1. 生成 1000B 图块并以 ?diagnostics=1 开启诊断上传 =="
head -c 1000 /dev/urandom > "$WORK/tile.bin"
TILE_ID=$(curl -sf -X POST --data-binary @"$WORK/tile.bin" \
  -H 'Content-Type: application/octet-stream' \
  "$API/tiles?diagnostics=1" | jq -r .tile_id)
echo "tile_id=$TILE_ID"

echo "== 2. 等传输结束（首份 ACK 被丢 -> 超时一次 -> 重发成功） =="
while :; do
  S=$(curl -sf "$API/tiles/$TILE_ID/status")
  STATE=$(echo "$S" | jq -r .state)
  echo "  state=$STATE timeouts=$(echo "$S" | jq -r .timeouts)"
  case "$STATE" in
    done) break ;;
    failed) echo "传输失败: $(echo "$S" | jq -r .error)" >&2; exit 1 ;;
  esac
  sleep 0.3
done

echo "== 3. 查首次超时：数据包已转发，中继丢弃了对应 ACK =="
D=$(curl -sf "$API/tiles/$TILE_ID/diagnosis")
echo "$D" | jq '{
  verdict, label_zh, reason,
  first_timeout: (.first_timeout | {attempt, seq, offset, length, byte_range}),
  relay_data_packet: (.relay_handling.data_packet
                      | {direction, action, seq, offset, length}),
  relay_ack_packet: (.relay_handling.ack_packet
                     | {direction, action, reason, seq, offset, length}),
  evidence, confidence
}'

echo "== 4. 回执按实际发包归属：第 1 次超时无 ACK，第 2 次重发持有成功 ACK =="
echo "$D" | jq -c '(.first_timeout.seq) as $seq
  | .attempts[] | select(.seq == $seq)
  | {attempt, status,
     ack_attributed_to: .ack.attributed_attempt,
     ack_late: .ack.late}'

echo "== 5. 结论断言 =="
echo "$D" | jq -e '.verdict == "ack_dropped"' >/dev/null \
  && echo "OK: 判定为【确认包被丢】" \
  || { echo "FAIL: 未得到 ack_dropped，实际 verdict=$(echo "$D" | jq -r .verdict)"; exit 1; }
echo "$D" | jq -e '[.attempts[] | select(.seq==0)] | (.[0].status=="timeout" and .[1].status=="acked")' >/dev/null \
  && echo "OK: 原次超时记录保留，重发 attempt 成功且回执归属正确"

curl -sf "$API/tiles/$TILE_ID/download" -o "$WORK/out.bin"
cmp "$WORK/tile.bin" "$WORK/out.bin" && echo "OK: 图块下载校验一致"
