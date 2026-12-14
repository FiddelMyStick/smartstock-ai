"""Print provisioned Grafana dashboards without exposing credentials."""

from __future__ import annotations

import base64
import json
from pathlib import Path
from urllib.request import Request, urlopen


project_dir = Path(__file__).resolve().parents[1]
env = {}
for line in (project_dir / ".env").read_text(encoding="utf-8").splitlines():
    if line and not line.lstrip().startswith("#") and "=" in line:
        key, value = line.split("=", 1)
        env[key.strip()] = value.strip()

username = env.get("GRAFANA_ADMIN_USER", "admin")
password = env["GRAFANA_ADMIN_PASSWORD"]
token = base64.b64encode(f"{username}:{password}".encode()).decode()
url = "http://127.0.0.1:3000/api/dashboards/uid/smartstock-health"
request = Request(url, headers={"Authorization": f"Basic {token}"})
with urlopen(request, timeout=10) as response:
    result = json.load(response)

dashboard = result["dashboard"]
meta = result.get("meta", {})
print(
    f"{dashboard.get('title')} | panels={len(dashboard.get('panels', []))} "
    f"| folder={meta.get('folderTitle')} | url={meta.get('url')}"
)
