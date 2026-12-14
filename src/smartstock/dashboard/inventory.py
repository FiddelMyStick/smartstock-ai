"""Render the stock decision interface from the latest simulated Gold snapshot."""

import json
from pathlib import Path

from fastapi import APIRouter
from fastapi.responses import HTMLResponse


ASSETS = Path(__file__).with_name("inventory_ui")


def inventory_router(reports: Path) -> APIRouter:
    router = APIRouter()

    def snapshot() -> dict:
        try:
            result = json.loads((reports / "inventory_latest.json").read_text(encoding="utf-8"))
            if result["scenario_type"] == "simulated_what_if" and isinstance(result["products"], list):
                return result
        except (OSError, KeyError, TypeError, json.JSONDecodeError):
            pass
        return {"scenario_type": "simulated_what_if", "products": []}

    @router.get("/api/inventory")
    def inventory_data() -> dict:
        return snapshot()

    @router.get("/inventory", response_class=HTMLResponse)
    def inventory_page() -> HTMLResponse:
        # Escape HTML delimiters in embedded JSON to keep values in their data context.
        embedded = json.dumps(snapshot(), ensure_ascii=False).replace("<", "\\u003c")
        html = (ASSETS / "index.html").read_text(encoding="utf-8")
        html = html.replace("/* INVENTORY_STYLES */", (ASSETS / "style.css").read_text(encoding="utf-8"))
        html = html.replace("/* INVENTORY_SCRIPT */", (ASSETS / "app.js").read_text(encoding="utf-8"))
        html = html.replace("INVENTORY_SNAPSHOT", embedded)
        return HTMLResponse(html, headers={"Cache-Control": "no-cache"})

    return router
