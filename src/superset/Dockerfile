# Pin the Superset version for reproducibility.
FROM apache/superset:6.0.0

USER root
# Include the SQLAlchemy Trino driver and PostgreSQL metadata DB driver.
RUN . /app/.venv/bin/activate && \
    uv pip install --no-cache \
      "trino[sqlalchemy]==0.339.0" \
      "psycopg2-binary==2.9.11"
USER superset
