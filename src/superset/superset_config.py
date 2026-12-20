"""Local Apache Superset configuration for the energy analytics lab.

This file contains no secrets. They are read from environment variables at runtime.
"""

import os
from urllib.parse import quote_plus


SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
_postgres_password = quote_plus(os.environ["SUPERSET_META_PASSWORD"])
SQLALCHEMY_DATABASE_URI = (
    f"postgresql+psycopg2://superset:{_postgres_password}"
    "@superset-db:5432/superset"
)

ROW_LIMIT = 5000
SQLLAB_TIMEOUT = 180
WTF_CSRF_ENABLED = True
