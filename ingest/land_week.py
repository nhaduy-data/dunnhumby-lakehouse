#!/usr/bin/env python3
"""Thả dữ liệu dunnhumby của một tuần vào vùng landing (TV1).

Cách dùng:
    python ingest/land_week.py --week 60
    python ingest/land_week.py --week 60 --raw-dir goc --landing-dir landing

Kết quả (đúng hợp đồng dữ liệu, mục 1):
    landing/transactions/week_060.csv   giao dịch của đúng tuần đó, giữ nguyên dòng gốc
    landing/reference/<6 bảng>.csv      chép nguyên file gốc

Chạy lại cùng tuần thì ghi đè (ghi ra file tạm rồi đổi tên), không tạo bản sao.
Không dùng thư viện ngoài, chạy được trong container Airflow.
"""
import argparse
import os
import shutil
import sys
import time

REFERENCE_FILES = [
    "product.csv",
    "hh_demographic.csv",
    "campaign_desc.csv",
    "campaign_table.csv",
    "coupon.csv",
    "coupon_redempt.csv",
]
TRANSACTION_FILE = "transaction_data.csv"
WEEK_COLUMN = "WEEK_NO"
MIN_WEEK, MAX_WEEK = 1, 102


def atomic_copy(src, dst):
    tmp = dst + ".tmp"
    shutil.copyfile(src, tmp)
    os.replace(tmp, dst)


def land_reference(raw_dir, landing_dir):
    out_dir = os.path.join(landing_dir, "reference")
    os.makedirs(out_dir, exist_ok=True)
    for name in REFERENCE_FILES:
        src = os.path.join(raw_dir, name)
        if not os.path.isfile(src):
            sys.exit(f"Thiếu file tham chiếu: {src}")
        atomic_copy(src, os.path.join(out_dir, name))


def land_transactions(raw_dir, landing_dir, week):
    src = os.path.join(raw_dir, TRANSACTION_FILE)
    if not os.path.isfile(src):
        sys.exit(f"Thiếu file giao dịch: {src}")
    out_dir = os.path.join(landing_dir, "transactions")
    os.makedirs(out_dir, exist_ok=True)
    dst = os.path.join(out_dir, f"week_{week:03d}.csv")
    tmp = dst + ".tmp"
    target = str(week)
    rows = 0
    # newline="" giữ nguyên ký tự xuống dòng gốc; mọi dòng được chép nguyên văn.
    with open(src, "r", encoding="utf-8", newline="") as fin, \
         open(tmp, "w", encoding="utf-8", newline="") as fout:
        header = fin.readline()
        cols = header.rstrip("\r\n").split(",")
        if WEEK_COLUMN not in cols:
            sys.exit(f"Không thấy cột {WEEK_COLUMN} trong {src}")
        idx = cols.index(WEEK_COLUMN)
        fout.write(header)
        for line in fin:
            # File gốc không có dấu phẩy trong giá trị nên tách thẳng được.
            if line.split(",", idx + 1)[idx] == target:
                fout.write(line)
                rows += 1
    if rows == 0:
        os.remove(tmp)
        sys.exit(f"Tuần {week} không có dòng giao dịch nào")
    os.replace(tmp, dst)
    return dst, rows


def main():
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--week", type=int, required=True, help="số tuần 1-102")
    p.add_argument("--raw-dir", default=os.environ.get("RAW_DIR", "goc"),
                   help="thư mục chứa 8 file CSV gốc (mặc định $RAW_DIR hoặc goc)")
    p.add_argument("--landing-dir", default=os.environ.get("LANDING_DIR", "landing"),
                   help="thư mục landing (mặc định $LANDING_DIR hoặc landing)")
    args = p.parse_args()
    if not MIN_WEEK <= args.week <= MAX_WEEK:
        sys.exit(f"--week phải nằm trong {MIN_WEEK}-{MAX_WEEK}")

    t0 = time.time()
    land_reference(args.raw_dir, args.landing_dir)
    dst, rows = land_transactions(args.raw_dir, args.landing_dir, args.week)
    print(f"week={args.week} rows={rows} file={dst} "
          f"reference={len(REFERENCE_FILES)} seconds={time.time() - t0:.1f}")


if __name__ == "__main__":
    main()
