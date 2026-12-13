#!/usr/bin/env bash
# Đưa phần của TV1 lên repo nhóm, không đè code của TV2/TV3/TV4.
# Chạy trong Ubuntu:  bash ~/bde/scripts/push_tv1.sh
#
# Bản gốc code TV1 nằm ở ~/bde (đồng bộ từ OneDrive). Thư mục ~/dunnhumby-lakehouse
# luôn được đưa về đúng bản mới nhất trên GitHub rồi mới chép file TV1 vào,
# nên đừng sửa file TV1 trực tiếp trong ~/dunnhumby-lakehouse (sẽ bị ghi đè).
set -euo pipefail
SRC="$HOME/bde"
REPO="$HOME/dunnhumby-lakehouse"
URL="https://github.com/nhaduy-data/dunnhumby-lakehouse.git"

# 1. Lấy bản mới nhất của repo nhóm
if [ -d "$REPO/.git" ]; then
  git -C "$REPO" fetch origin
  git -C "$REPO" reset --hard origin/main     # bỏ commit TV1 cũ chưa push; file sẽ chép lại ở bước 2
else
  git clone "$URL" "$REPO"
fi
cd "$REPO"

# 2. Chép đúng các file của TV1 (không chép capstone/, data/, landing/, dbt/, spark/jobs/, airflow/dags/)
cp "$SRC/docker-compose.yml" "$SRC/README.md" "$SRC/.gitignore" .
mkdir -p conf ingest sql scripts airflow
cp -r "$SRC/conf/." conf/
cp "$SRC/ingest/land_week.py" "$SRC/ingest/make_bad_week.py" ingest/
cp "$SRC/sql/check_counts.sql" "$SRC/sql/init_schemas.sql" sql/
cp "$SRC/scripts/start.sh" "$SRC/scripts/measure_ram.sh" "$SRC/scripts/push_tv1.sh" scripts/
cp "$SRC/airflow/Dockerfile" airflow/

# 3. Dữ liệu gốc: goc/ trỏ sang bản đã có trong ~/bde (goc/ bị .gitignore bỏ qua)
[ -e goc ] || ln -s "$SRC/data/data" goc

# 4. Commit và đẩy lên
git add docker-compose.yml README.md .gitignore conf ingest sql scripts airflow/Dockerfile
if git diff --cached --quiet; then
  echo "Repo trên GitHub đã có đủ phần TV1, không cần push."; exit 0
fi
echo "== Các file sẽ đưa lên (chỉ nên là file của TV1):"
git diff --cached --stat
git commit -q -m "TV1: docker-compose nhóm, land_week.py, check_counts.sql, README; Airflow Dockerfile tự build được"
git push origin HEAD:main
echo "== Đã push. Commit mới nhất trên GitHub:"; git log --oneline -1
