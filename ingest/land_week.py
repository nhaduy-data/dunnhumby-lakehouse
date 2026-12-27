#!/usr/bin/env python3
"""Thả dữ liệu dunnhumby của một tuần vào vùng landing (TV1).

Cách dùng:
    python ingest/land_week.py --week 60
    python ingest/land_week.py --week 60 --raw-dir goc --landing-dir landing

Kết quả (đúng hợp đồng dữ liệu, mục 1):
    landing/transactions/week_060.csv   giao dịch của đúng tuần đó, giữ nguyên dòng gốc
    landing/reference/<6 bảng>.csv      chép nguyên file gốc
    landing/causal/week_060.csv         causal_data của đúng tuần đó (chỉ có tuần 9-101);
                                        tuần không có dòng nào thì in thông báo, không tạo file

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
CAUSAL_FILE = "causal_data.csv"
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


def land_causal(raw_dir, landing_dir, week):
    """Lọc causal_data.csv theo WEEK_NO. Trả về (đường dẫn hoặc None, số dòng).

    File gốc ~700 MB nên đọc dạng bytes và chỉ tách tới cột WEEK_NO.
    Tuần không có dòng nào (1-8, 102) là bình thường: không tạo file, không báo lỗi.
    """
    src = os.path.join(raw_dir, CAUSAL_FILE)
    if not os.path.isfile(src):
        print(f"Không thấy {src}: bỏ qua causal (chép causal_data.csv vào thư mục dữ liệu gốc để nạp)")
        return None, 0
    out_dir = os.path.join(landing_dir, "causal")
    os.makedirs(out_dir, exist_ok=True)
    dst = os.path.join(out_dir, f"week_{week:03d}.csv")
    tmp = dst + ".tmp"
    target = str(week).encode()
    rows = 0
    with open(src, "rb") as fin, open(tmp, "wb", buffering=1 << 20) as fout:
        header = fin.readline()
        cols = header.rstrip(b"\r\n").split(b",")
        if WEEK_COLUMN.encode() not in cols:
            sys.exit(f"Không thấy cột {WEEK_COLUMN} trong {src}")
        idx = cols.index(WEEK_COLUMN.encode())
        fout.write(header)
        for line in fin:
            if line.split(b",", idx + 1)[idx] == target:
                fout.write(line)
                rows += 1
    if rows == 0:
        os.remove(tmp)
        if os.path.exists(dst):  # lần chạy trước có file thì xoá để landing khớp dữ liệu gốc
            os.remove(dst)
        print(f"Tuần {week} không có dữ liệu causal (chỉ có tuần 9-101): bỏ qua, không tạo file")
        return None, 0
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
    cdst, crows = land_causal(args.raw_dir, args.landing_dir, args.week)
    print(f"week={args.week} rows={rows} file={dst} causal_rows={crows} causal_file={cdst} "
          f"reference={len(REFERENCE_FILES)} seconds={time.time() - t0:.1f}")


if __name__ == "__main__":
    main()
