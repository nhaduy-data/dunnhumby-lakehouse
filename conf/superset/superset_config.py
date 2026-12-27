"""Cấu hình Superset của nhóm (gắn vào /app/pythonpath/superset_config.py)."""
import os

# Bắt buộc: Superset không chạy với khoá mặc định của nó
SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY", "dunnhumby-superset-secret-change-me")

# Metadata (dashboard, chart, user) lưu bằng SQLite trong volume superset-data
SQLALCHEMY_DATABASE_URI = "sqlite:////app/superset_home/superset.db"

# Bộ lọc theo tuần / ngành hàng trên dashboard (TV3)
FEATURE_FLAGS = {"DASHBOARD_NATIVE_FILTERS": True}
