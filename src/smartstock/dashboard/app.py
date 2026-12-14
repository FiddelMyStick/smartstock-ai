"""Small read-only dashboard for the published SmartStock project reports."""

from __future__ import annotations

import html
import json
import os
from pathlib import Path
from typing import Any

from fastapi import FastAPI
from fastapi.responses import HTMLResponse, PlainTextResponse

from smartstock.dashboard.inventory import inventory_router


LAKEHOUSE = Path(os.getenv("LAKEHOUSE_DIR", "/opt/smartstock/data/lakehouse"))
REPORTS = LAKEHOUSE / "reports"
app = FastAPI(title="SmartStock AI", docs_url=None, redoc_url=None)
app.include_router(inventory_router(REPORTS))


def read_report(name: str) -> dict[str, Any]:
    path = REPORTS / name
    if not path.exists():
        return {}
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}


def svg_trend(rows: list[dict[str, Any]]) -> str:
    if not rows:
        return '<div class="empty">Forecast report has not produced trend data yet.</div>'
    width, height, pad = 900, 250, 34
    values = [max(0, int(row.get("units", 0))) for row in rows]
    top = max(values) or 1
    points = []
    for index, value in enumerate(values):
        x = pad + index * (width - 2 * pad) / max(len(values) - 1, 1)
        y = height - pad - value * (height - 2 * pad) / top
        points.append(f"{x:.1f},{y:.1f}")
    line = " ".join(points)
    first_date = html.escape(str(rows[0].get("date", "")))
    last_date = html.escape(str(rows[-1].get("date", "")))
    return (
        f'<svg viewBox="0 0 {width} {height}" role="img" aria-label="Daily sales for the last 90 days">'
        f'<line x1="{pad}" y1="{height-pad}" x2="{width-pad}" y2="{height-pad}" class="axis" />'
        f'<polyline points="{line}" class="trend" />'
        f'<text x="{pad}" y="{height-8}" class="label">{first_date}</text>'
        f'<text x="{width-pad}" y="{height-8}" text-anchor="end" class="label">{last_date}</text>'
        "</svg>"
    )


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/api/summary")
def summary() -> dict[str, Any]:
    return {
        "quality": read_report("bronze_quality_latest.json"),
        "forecast": read_report("forecast_metrics_latest.json"),
        "dashboard": read_report("dashboard_latest.json"),
    }


@app.get("/metrics", response_class=PlainTextResponse)
def prometheus_metrics() -> str:
    quality = read_report("bronze_quality_latest.json")
    progress = read_report("stream_progress_latest.json")
    lines = ["# TYPE smartstock_quality_report_available gauge",
             f"smartstock_quality_report_available {int(bool(quality))}"]
    rejected = REPORTS / "bronze_quality_rejected_latest.json"
    published = REPORTS / "airflow_run_latest.json"
    rejected_at = rejected.stat().st_mtime if rejected.is_file() else 0
    published_at = published.stat().st_mtime if published.is_file() else 0
    lines.extend(("# TYPE smartstock_airflow_quality_gate_rejected_timestamp_seconds gauge",
                  f"smartstock_airflow_quality_gate_rejected_timestamp_seconds {rejected_at}",
                  "# TYPE smartstock_airflow_publication_timestamp_seconds gauge",
                  f"smartstock_airflow_publication_timestamp_seconds {published_at}"))
    for key, metric in (
        ("invalid_rows", "smartstock_quarantine_rows"),
        ("silver_rows", "smartstock_silver_rows"),
        ("duration_seconds", "smartstock_quality_duration_seconds"),
    ):
        if key in quality:
            lines.extend((f"# TYPE {metric} gauge", f"{metric} {float(quality[key])}"))
    for key, metric in (
        ("batch_rows", "smartstock_stream_batch_rows"),
        ("input_rows_per_second", "smartstock_stream_input_rows_per_second"),
        ("duration_seconds", "smartstock_stream_batch_duration_seconds"),
        ("max_offsets_behind_latest", "smartstock_stream_max_offsets_behind_latest"),
    ):
        if key in progress:
            lines.extend((f"# TYPE {metric} gauge", f"{metric} {float(progress[key])}"))
    try:
        cpu = Path("/proc/stat").read_text().splitlines()[0].split()[1:9]
        ticks = os.sysconf("SC_CLK_TCK")
        lines.append("# TYPE smartstock_vm_cpu_seconds_total counter")
        for mode, value in zip(("user", "nice", "system", "idle", "iowait", "irq", "softirq", "steal"), cpu):
            lines.append(f'smartstock_vm_cpu_seconds_total{{mode="{mode}"}} {int(value) / ticks}')
        memory = dict(line.split(":", 1) for line in Path("/proc/meminfo").read_text().splitlines() if ":" in line)
        for name, key in (("total", "MemTotal"), ("available", "MemAvailable")):
            lines.append(f"smartstock_vm_memory_{name}_bytes {int(memory[key].split()[0]) * 1024}")
    except (OSError, ValueError, KeyError):
        pass
    return "\n".join(lines) + "\n"


@app.get("/", response_class=HTMLResponse)
def index() -> str:
    quality = read_report("bronze_quality_latest.json")
    forecast = read_report("forecast_metrics_latest.json")
    dashboard = read_report("dashboard_latest.json")

    quality_status = "WAITING FOR QUALITY RUN"
    if quality:
        invalid_count = int(quality.get("invalid_rows", 0))
        quality_status = f"{invalid_count} ROW(S) QUARANTINED · CHECKS FLAGGED" if invalid_count else "QUALITY CHECKS PASSED"
    metrics = forecast.get("metrics", {})
    model_rows = []
    for name, values in metrics.items():
        model_rows.append(
            "<tr>"
            f"<td>{html.escape(name.replace('_', ' ').title())}</td>"
            f"<td>{float(values.get('mae', 0)):.3f}</td>"
            f"<td>{float(values.get('rmse', 0)):.3f}</td>"
            f"<td>{float(values.get('wape', 0)):.3f}</td>"
            "</tr>"
        )
    model_table = "".join(model_rows) or '<tr><td colspan="4">Run the forecast job to populate model metrics.</td></tr>'

    quality_cards = ""
    if quality:
        quality_cards = (
            f'<div class="stat"><span>Silver records</span><strong>{int(quality.get("silver_rows", 0)):,}</strong></div>'
            f'<div class="stat"><span>Quarantine records</span><strong>{int(quality.get("invalid_rows", 0)):,}</strong></div>'
            f'<div class="stat"><span>Sources reconciled</span><strong>{len(quality.get("bronze_paths", []))}</strong></div>'
        )
    else:
        quality_cards = '<div class="stat"><span>Quality summary</span><strong>Waiting</strong></div>'

    risk_counts = dashboard.get("risk_counts", {})
    risk_cards = "".join(
        f'<div class="risk {html.escape(level)}"><span>{html.escape(level.replace("_", " ").title())}</span>'
        f'<strong>{int(count):,}</strong></div>'
        for level, count in sorted(risk_counts.items())
    ) or '<div class="empty">Run forecasting to calculate simulated risk tiers.</div>'

    forecast_rows = dashboard.get("forecast_rows", [])
    forecast_table_rows = []
    for row in forecast_rows[:30]:
        coverage = row.get("coverage_days")
        coverage_text = "—" if coverage is None else f"{float(coverage):.1f} days"
        forecast_table_rows.append(
            "<tr>"
            f"<td>{html.escape(str(row.get('store_id', '')))}</td>"
            f"<td>{html.escape(str(row.get('item_id', '')))}</td>"
            f"<td>{float(row.get('forecast_qty', 0)):.1f}</td>"
            f"<td>{int(row.get('simulated_on_hand', 0)):,}</td>"
            f"<td>{coverage_text}</td>"
            f'<td><span class="tag {html.escape(str(row.get("risk_level", "")))}">{html.escape(str(row.get("risk_level", "—")).upper())}</span></td>'
            "</tr>"
        )
    forecast_table = "".join(forecast_table_rows) or '<tr><td colspan="6">No forecast rows available.</td></tr>'

    selected_model = html.escape(str(forecast.get("selected_model", "Awaiting forecast")))
    test_start = html.escape(str(forecast.get("test_start", "—")))
    test_days = int(forecast.get("test_days", 0))
    test_window = f"{test_days} days from {test_start}" if test_days else "No evaluation window"
    generated_at = html.escape(str(dashboard.get("generated_at_utc", "Not generated")))
    trend_svg = svg_trend(dashboard.get("daily_sales_90d", []))

    return f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>SmartStock AI · Operations</title>
<style>
:root{{--ink:#14233b;--muted:#64748b;--paper:#f4f7fb;--card:#fff;--line:#e3eaf2;--blue:#2463eb;--teal:#0f9b8e;--shadow:0 12px 30px rgba(20,35,59,.07)}}
*{{box-sizing:border-box}}body{{margin:0;background:var(--paper);color:var(--ink);font:15px/1.5 Inter,Segoe UI,Arial,sans-serif}}
header{{background:#10233f;color:#fff;padding:30px max(24px,calc((100vw - 1200px)/2));border-bottom:4px solid #1cb59e}}
.brand{{font-size:13px;letter-spacing:.16em;text-transform:uppercase;color:#9fdacf;font-weight:700}}h1{{margin:7px 0;font-size:30px}}header p{{margin:0;color:#c5d2e3}}
main{{max-width:1200px;margin:28px auto;padding:0 22px 50px}}.banner{{background:#e8f4ff;border:1px solid #c6dfff;border-radius:12px;padding:13px 16px;margin-bottom:20px;color:#23486d}}
.grid{{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:16px;margin:16px 0}}.card{{background:var(--card);border:1px solid var(--line);border-radius:15px;padding:20px;box-shadow:var(--shadow)}}
.stat span,.risk span{{display:block;color:var(--muted);font-size:12px;text-transform:uppercase;letter-spacing:.08em;font-weight:700}}.stat strong{{display:block;font-size:26px;margin-top:7px}}
.section-head{{display:flex;align-items:flex-end;justify-content:space-between;gap:12px;margin-bottom:14px}}h2{{margin:0;font-size:19px}}.sub{{color:var(--muted);font-size:13px}}.chip{{display:inline-block;background:#eaf0ff;color:#294fa6;padding:5px 10px;border-radius:99px;font-size:12px;font-weight:700}}
table{{width:100%;border-collapse:collapse;font-size:13px}}th{{text-align:left;color:var(--muted);font-size:11px;text-transform:uppercase;letter-spacing:.08em;padding:10px;border-bottom:1px solid var(--line)}}td{{padding:11px 10px;border-bottom:1px solid #edf1f6}}tbody tr:last-child td{{border:0}}.tag{{font-size:10px;font-weight:800;letter-spacing:.07em;padding:4px 8px;border-radius:99px;background:#e9eef5;color:#4b5b70}}.tag.high,.risk.high{{background:#ffeded;color:#ac3838}}.tag.medium,.risk.medium{{background:#fff4df;color:#91610d}}.tag.low,.risk.low{{background:#e8f7ee;color:#237649}}.risk.no_demand{{background:#edf1f6;color:#56657a}}
.risk-grid{{display:flex;gap:10px;flex-wrap:wrap}}.risk{{padding:12px 16px;border-radius:11px;background:#edf1f6;min-width:125px}}.risk strong{{font-size:22px;display:block;margin-top:3px}}.axis{{stroke:#d6e0ed;stroke-width:1}}.trend{{fill:none;stroke:var(--blue);stroke-width:3;stroke-linecap:round;stroke-linejoin:round}}.label{{font-size:11px;fill:#728097}}.empty{{color:var(--muted);padding:12px}}.foot{{font-size:12px;color:var(--muted);margin-top:15px}}
@media(max-width:760px){{.grid{{grid-template-columns:1fr}}main{{padding:0 14px 35px}}header{{padding:24px 18px}}h1{{font-size:25px}}.table-wrap{{overflow:auto}}}}
</style></head><body>
<header><div class="brand">SmartStock AI · Data &amp; Forecasting</div><h1>Inventory intelligence</h1><p>Governed M5 sales pipeline · chronological demand evaluation · simulated stock coverage</p><a href="/inventory" style="display:inline-block;margin-top:14px;color:#a6eee2;font-weight:700">Ouvrir les alertes et le simulateur de réapprovisionnement →</a></header>
<main><div class="banner"><strong>Demonstration scope:</strong> forecasts are based on a bounded M5 sample. On-hand inventory is a simulated scenario.</div>
<div class="grid">{quality_cards}<div class="stat"><span>Quality gate</span><strong style="font-size:15px;margin-top:13px">{html.escape(quality_status)}</strong></div><div class="stat"><span>Selected model</span><strong style="font-size:19px">{selected_model}</strong><span class="sub">Evaluation: {test_window}</span></div></div>
<section class="card"><div class="section-head"><div><h2>Demand trend</h2><div class="sub">Daily units across the bounded sample · latest 90 days</div></div><span class="chip">M5 · historical</span></div>{trend_svg}</section>
<div class="grid"><section class="card" style="grid-column:span 2"><div class="section-head"><div><h2>Forecast model comparison</h2><div class="sub">Lower error is better · date-based holdout</div></div><span class="chip">{test_window}</span></div><div class="table-wrap"><table><thead><tr><th>Model</th><th>MAE</th><th>RMSE</th><th>WAPE</th></tr></thead><tbody>{model_table}</tbody></table></div></section>
<section class="card"><div class="section-head"><div><h2>Simulated stock risk</h2><div class="sub">Published stock coverage scenarios</div></div></div><div class="risk-grid">{risk_cards}</div></section></div>
<section class="card"><div class="section-head"><div><h2>Next-day item outlook</h2><div class="sub">Highest predicted quantities · simulated on-hand stock</div></div><span class="chip">{len(forecast_rows)} series</span></div><div class="table-wrap"><table><thead><tr><th>Store</th><th>Item</th><th>Forecast units</th><th>Simulated on-hand</th><th>Coverage</th><th>Risk</th></tr></thead><tbody>{forecast_table}</tbody></table></div><div class="foot">Risk: high &lt; 3 days, medium &lt; 7 days, low ≥ 7 days. Zero-demand series are labeled separately.</div></section>
<p class="foot">Latest report: {generated_at} · Raw M5 files stay in the governed raw zone; invalid events are preserved in quarantine.</p>
</main></body></html>"""
