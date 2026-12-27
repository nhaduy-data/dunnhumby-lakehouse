#!/usr/bin/env bash
# Đưa phần của TV1 lên một nhánh riêng của repo nhóm rồi mở Pull Request vào main
# (từ đợt causal, không push thẳng lên main nữa). Không đè code của TV2/TV3/TV4.
# Chạy trong Ubuntu:  bash ~/bde/scripts/push_tv1.sh [tên-nhánh]     (mặc định tv1-ops)
#
# Bản gốc code TV1 nằm ở ~/bde (đồng bộ từ OneDrive). Thư mục ~/dunnhumby-lakehouse
# luôn được đưa về đúng bản mới nhất trên GitHub rồi mới chép file TV1 vào,
# nên đừng sửa file TV1 trực tiếp trong ~/dunnhumby-lakehouse (sẽ bị ghi đè).
set -euo pipefail
SRC="$HOME/bde"
REPO="$HOME/dunnhumby-lakehouse"
URL="https://github.com/nhaduy-data/dunnhumby-lakehouse.git"
BRANCH="${1:-tv1-ops}"

# 1. Lấy bản mới nhất của repo nhóm
if [ -d "$REPO/.git" ]; then
  git -C "$REPO" fetch origin
  git -C "$REPO" reset --hard origin/main     # bỏ commit TV1 cũ chưa push; file sẽ chép lại ở bước 2
else
  git clone "$URL" "$REPO"
fi
cd "$REPO"
git checkout -q -B "$BRANCH" origin/main     # nhánh TV1 luôn dựng lại từ main mới nhất

# 2. Chép đúng các file của TV1 (không chép capstone/, data/, landing/, dbt/, spark/jobs/, airflow/ — airflow/ là của TV4)
cp "$SRC/docker-compose.yml" "$SRC/README.md" "$SRC/.gitignore" .
mkdir -p conf ingest sql scripts .github/workflows
cp -r "$SRC/conf/." conf/
cp "$SRC/ingest/land_week.py" "$SRC/ingest/make_bad_week.py" ingest/
cp "$SRC/sql/check_counts.sql" "$SRC/sql/init_schemas.sql" sql/
cp "$SRC/.github/workflows/ci.yml" .github/workflows/
cp "$SRC/scripts/start.sh" "$SRC/scripts/measure_ram.sh" "$SRC/scripts/push_tv1.sh" scripts/

# 3. Dữ liệu gốc: goc/ trỏ sang bản đã có trong ~/bde (goc/ bị .gitignore bỏ qua)
[ -e goc ] || ln -s "$SRC/data/data" goc

# 4. Commit và đẩy lên
git add docker-compose.yml README.md .gitignore conf ingest/land_week.py ingest/make_bad_week.py sql/check_counts.sql sql/init_schemas.sql scripts .github/workflows/ci.yml
if git diff --cached --quiet; then
  echo "main trên GitHub đã có đủ phần TV1, không cần push."; exit 0
fi
echo "== Các file sẽ đưa lên (chỉ nên là file của TV1):"
git diff --cached --stat
git commit -q -m "${MSG:-TV1 tuần 2: GitHub Actions, Superset, sửa lỗi nhỏ (fs.s3.enabled, README)}"
git push -f origin "$BRANCH"     # -f vì nhánh được dựng lại từ main mỗi lần chạy
echo "== Đã push nhánh $BRANCH. Mở Pull Request vào main tại:"
echo "   https://github.com/nhaduy-data/dunnhumby-lakehouse/compare/main...$BRANCH?expand=1"
