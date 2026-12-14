"""Add a random Grafana admin password to the VM's ignored .env if absent."""

from __future__ import annotations

import secrets
from pathlib import Path


env_path = Path(__file__).resolve().parents[1] / ".env"
key = "GRAFANA_ADMIN_PASSWORD="
contents = env_path.read_text(encoding="utf-8")
if not any(line.startswith(key) for line in contents.splitlines()):
    env_path.write_text(
        contents.rstrip() + f"\n{key}{secrets.token_urlsafe(32)}\n",
        encoding="utf-8",
    )
env_path.chmod(0o600)
