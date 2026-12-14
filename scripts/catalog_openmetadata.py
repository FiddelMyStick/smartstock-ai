"""Register Delta Lake tables and their lineage in the local OpenMetadata server."""

import argparse
import base64
import getpass
import json
import os
import urllib.request
from pathlib import Path


TABLES = {
    "bronze.batch_sales": ("Historique issu des ventes M5, enrichi du calendrier et des prix.", []),
    "bronze.stream_sales": ("Dernier état de chaque événement rejoué via Kafka.", []),
    "quarantine.sales": ("Événements écartés par la validation et motifs de rejet.", ["bronze.stream_sales"]),
    "silver.sales": ("Ventes valides et dédupliquées.", ["bronze.batch_sales", "bronze.stream_sales"]),
    "gold.daily_sales": ("Faits de vente par date, produit et magasin.", ["silver.sales"]),
    "gold.dim_product": ("Référentiel de produits, rayons et catégories.", ["gold.daily_sales"]),
    "gold.dim_category": ("Référentiel des catégories observées.", ["gold.daily_sales"]),
    "gold.dim_store": ("Référentiel de magasins et États.", ["gold.daily_sales"]),
    "gold.dim_calendar": ("Dates et événements calendaires observés.", ["gold.daily_sales"]),
    "gold.sales_cube": ("Agrégats du cube de ventes et couverture des prix.", ["gold.daily_sales"]),
    "gold.forecast_features": ("Variables historiques et cibles datées des prévisions.", ["gold.daily_sales"]),
    "gold.forecast_evaluation": ("Prédictions et observations de la fenêtre de test.", ["gold.forecast_features"]),
    "gold.forecast_next_day": ("Quantités prévues à J+1 et identifiant MLflow.", ["gold.forecast_features"]),
    "gold.stock_risk": ("Couverture et alertes calculées sur des stocks simulés.", ["gold.forecast_next_day"]),
    "gold.replenishment_scenarios": ("Scénarios simulés avec délai d’approvisionnement et couverture cible.", ["gold.stock_risk"]),
}
TYPES = {"string": "STRING", "long": "BIGINT", "integer": "INT", "double": "DOUBLE",
         "float": "FLOAT", "date": "DATE", "timestamp": "TIMESTAMP", "boolean": "BOOLEAN"}


def delta_columns(table: Path) -> list[dict[str, str]]:
    for log in sorted((table / "_delta_log").glob("*.json"), reverse=True):
        for line in log.read_text(encoding="utf-8").splitlines():
            metadata = json.loads(line).get("metaData")
            if metadata:
                fields = json.loads(metadata["schemaString"])["fields"]
                return [{"name": field["name"], "dataType": TYPES.get(str(field["type"]), "STRING")}
                        for field in fields]
    raise ValueError(f"No Delta schema found for {table}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lakehouse", type=Path, default=Path("data/lakehouse"))
    parser.add_argument("--api", default="http://127.0.0.1:8585/api/v1")
    parser.add_argument("--email", default="admin@open-metadata.org")
    args = parser.parse_args()
    headers = {"Content-Type": "application/json"}

    def request(path, body, method="PUT"):
        request = urllib.request.Request(
            args.api + "/" + path, json.dumps(body).encode(), headers, method=method,
        )
        with urllib.request.urlopen(request, timeout=45) as response:
            content = response.read()
            return json.loads(content) if content else {}

    token = os.getenv("OPENMETADATA_TOKEN")
    if not token:
        password = os.getenv("OPENMETADATA_PASSWORD") or getpass.getpass("OpenMetadata password: ")
        session = request("users/login", {
            "email": args.email, "password": base64.b64encode(password.encode()).decode(),
        }, method="POST")
        token = session["accessToken"]
    headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(args.api + "/users/loggedInUser", headers=headers)
    with urllib.request.urlopen(req, timeout=30) as response:
        account = json.load(response)
    owners = [{"id": account["id"], "type": "user"}]

    request("services/databaseServices", {
        "name": "smartstock", "serviceType": "CustomDatabase",
        "description": "SmartStock AI, sources M5 publiques et événements simulés.",
    })
    request("databases", {"name": "lakehouse", "service": "smartstock", "owners": owners})
    schemas = {name.split(".")[0] for name in TABLES}
    for schema in sorted(schemas):
        request("databaseSchemas", {"name": schema, "database": "smartstock.lakehouse", "owners": owners})
    entities = {}
    for qualified, (description, _) in TABLES.items():
        schema, name = qualified.split(".")
        table = args.lakehouse / schema / name
        if not (table / "_delta_log").is_dir():
            continue
        entities[qualified] = request("tables", {
            "name": name, "tableType": "Regular", "databaseSchema": f"smartstock.lakehouse.{schema}",
            "description": description, "columns": delta_columns(table), "owners": owners,
        })["id"]
    links = 0
    for table, (_, sources) in TABLES.items():
        for source in sources:
            if source in entities and table in entities:
                request("lineage", {"edge": {
                    "fromEntity": {"id": entities[source], "type": "table"},
                    "toEntity": {"id": entities[table], "type": "table"},
                }})
                links += 1
    print(f"OpenMetadata: {len(entities)} tables, {links} lineage edges")


if __name__ == "__main__":
    main()
