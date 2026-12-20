"""Verify the existing MongoDB snapshot without changing users or documents."""
import getpass
import os
import sys
import warnings
from pathlib import Path

from pymongo import MongoClient
from pymongo.errors import PyMongoError

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "nosql"))
from mongo_config import mongo_uri


def main():
    """Use local settings, or prompt securely for this process only."""
    try:
        try:
            uri = mongo_uri()
        except RuntimeError:
            if not sys.stdin.isatty():
                raise SystemExit("Run in an interactive terminal.")
            warnings.simplefilter("error", getpass.GetPassWarning)
            user = input("MongoDB user [admin]: ").strip() or "admin"
            password = getpass.getpass("Current MongoDB password (hidden): ")
            if not password:
                raise SystemExit("No password entered.")
            os.environ["MONGO_USER"] = user
            os.environ["MONGO_PASSWORD"] = password
            uri = mongo_uri()
            print("Temporary credentials for this process only.")
        with MongoClient(uri, serverSelectionTimeoutMS=8000, socketTimeoutMS=15000) as client:
            info = client.admin.command("connectionStatus")
            if not info.get("authInfo", {}).get("authenticatedUsers"):
                raise SystemExit("No authenticated user.")
            count = client["energia"]["open_meteo_raw"].count_documents({})
            print("Authenticated. Documents:", count)
            if count != 1390:
                raise SystemExit("Check database and volume before any reload.")
            print("MONGODB CHECK OK")
    except (PyMongoError, ValueError, getpass.GetPassWarning) as exc:
        raise SystemExit("MongoDB check failed: " + type(exc).__name__) from None


if __name__ == "__main__":
    main()
