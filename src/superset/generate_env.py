"""Create Superset lab secrets in an untracked .env file without overwriting it."""

from pathlib import Path
import secrets


def main() -> None:
    """Generate secure local credentials while preserving the sample network name."""
    directory = Path(__file__).resolve().parent
    destination = directory / ".env"
    template = directory / ".env.example"

    if destination.exists():
        print("SUPERSET ENV: already exists (kept unchanged)")
        return

    network_line = next(
        (line for line in template.read_text(encoding="utf-8").splitlines()
         if line.startswith("SEAWEEDFS_NETWORK=")),
        None,
    )
    if not network_line:
        raise RuntimeError("SEAWEEDFS_NETWORK is missing from .env.example")

    content = (
        "# Generated locally. Never commit this file.\n"
        f"SUPERSET_SECRET_KEY={secrets.token_urlsafe(48)}\n"
        f"SUPERSET_META_PASSWORD={secrets.token_urlsafe(24)}\n"
        f"{network_line}\n"
    )
    destination.write_text(content, encoding="utf-8")
    print("SUPERSET ENV: CREATED (credentials not displayed)")


if __name__ == "__main__":
    main()
