#!/usr/bin/env bash
# Đo RAM từng container của stack (TV1, việc 2). Chạy khi stack đang bật.
#   bash scripts/measure_ram.sh            -> in bảng và lưu vào measurements/ram_<thời điểm>.csv
set -euo pipefail
mkdir -p measurements
out="measurements/ram_$(date +%Y%m%d_%H%M%S).csv"
echo "container,mem_usage,mem_percent,cpu_percent" > "$out"
docker stats --no-stream --format '{{.Name}},{{.MemUsage}},{{.MemPerc}},{{.CPUPerc}}' >> "$out"
column -s, -t < "$out"
echo "Đã lưu: $out"
