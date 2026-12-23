"""Resolve a MongoDB URI without embedding a reusable lab password."""
import os
from pathlib import Path
from urllib.parse import quote_plus


def mongo_uri():
    """Use process variables first, then the simple local KEY=value file."""
    if os.getenv("MONGO_URI"):
        return os.environ["MONGO_URI"]
    local = Path(__file__).with_name(".env")
    values = {}
    if local.exists():
        for line in local.read_text(encoding="utf-8-sig").splitlines():
            if line.strip() and not line.lstrip().startswith("#"):
                key, _, value = line.partition("=")
                values[key.strip()] = value.strip()
    user = os.getenv("MONGO_USER") or values.get("MONGO_USER") or "admin"
    password = os.getenv("MONGO_PASSWORD") or values.get("MONGO_PASSWORD")
    if not password or password == "CHANGE_ME":
        raise RuntimeError("Configure src/nosql/.env or set MONGO_URI before connecting.")
    return f"mongodb://{quote_plus(user)}:{quote_plus(password)}@localhost:27017/?authSource=admin"
