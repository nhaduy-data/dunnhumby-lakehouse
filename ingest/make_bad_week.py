#!/usr/bin/env python3
"""Tạo một file tuần lỗi để thử pipeline (ngày 6-7, mối nối 6).

Lấy file giao dịch của một tuần (mặc định 63) và đổi QUANTITY của N dòng
(mặc định 300) thành số âm. Kết quả ghi vào landing/transactions/week_063.csv,
nên phải chạy land_week.py cho tuần đó trước, hoặc để script tự gọi.

    python ingest/make_bad_week.py --week 63 --rows 300
Kỳ vọng: DAG dừng ở bước kiểm tra silver, gold không đổi.
"""
import argparse
import os
import random
import subprocess
import sys

p = argparse.ArgumentParser()
p.add_argument("--week", type=int, default=63)
p.add_argument("--rows", type=int, default=300)
p.add_argument("--seed", type=int, default=42)
p.add_argument("--raw-dir", default=os.environ.get("RAW_DIR", "goc"))
p.add_argument("--landing-dir", default=os.environ.get("LANDING_DIR", "landing"))
a = p.parse_args()

path = os.path.join(a.landing_dir, "transactions", f"week_{a.week:03d}.csv")
if not os.path.isfile(path):
    here = os.path.dirname(os.path.abspath(__file__))
    subprocess.run([sys.executable, os.path.join(here, "land_week.py"), "--week", str(a.week),
                    "--raw-dir", a.raw_dir, "--landing-dir", a.landing_dir], check=True)

with open(path, encoding="utf-8", newline="") as f:
    lines = f.readlines()
header, body = lines[0], lines[1:]
cols = header.rstrip("\r\n").split(",")
qi = cols.index("QUANTITY")
random.seed(a.seed)
picked = random.sample(range(len(body)), min(a.rows, len(body)))
for i in picked:
    end = body[i][len(body[i].rstrip("\r\n")):]
    parts = body[i].rstrip("\r\n").split(",")
    q = int(parts[qi])
    parts[qi] = str(-abs(q) if q != 0 else -1)
    body[i] = ",".join(parts) + end
tmp = path + ".tmp"
with open(tmp, "w", encoding="utf-8", newline="") as f:
    f.write(header)
    f.writelines(body)
os.replace(tmp, path)
print(f"week={a.week} bad_rows={len(picked)} file={path}")
