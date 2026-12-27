# Superset của nhóm (TV1 tuần 2): image chính thức + driver Trino.
# Từ bản 4.1, image apache/superset không kèm driver CSDL; gói cài vào venv /app/.venv bằng uv.
FROM apache/superset:6.0.0
USER root
RUN . /app/.venv/bin/activate && uv pip install --no-cache "trino[sqlalchemy]>=0.330"
USER superset
