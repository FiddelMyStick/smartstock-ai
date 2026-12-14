"""Create or update the PostgreSQL Debezium connector through Kafka Connect."""

from __future__ import annotations

import json
import os
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


def main() -> None:
    template_path = Path(__file__).resolve().parents[1] / "debezium" / "sales-connector.json"
    raw = template_path.read_text(encoding="utf-8")
    for name in ("POSTGRES_CDC_USER", "POSTGRES_CDC_PASSWORD"):
        value = os.getenv(name)
        if not value:
            raise SystemExit(f"Required environment variable is missing: {name}")
        raw = raw.replace("${" + name + "}", value)

    connector = json.loads(raw)
    connector_name = connector["name"]
    base_url = os.getenv("KAFKA_CONNECT_URL", "http://localhost:8083").rstrip("/")
    request = Request(
        f"{base_url}/connectors/{connector_name}/config",
        data=json.dumps(connector["config"]).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="PUT",
    )
    try:
        with urlopen(request, timeout=15) as response:
            print(f"Registered {connector_name}: HTTP {response.status}")
    except HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        raise SystemExit(f"Kafka Connect returned HTTP {exc.code}: {detail}") from exc
    except URLError as exc:
        raise SystemExit(f"Cannot reach Kafka Connect at {base_url}: {exc.reason}") from exc


if __name__ == "__main__":
    main()
