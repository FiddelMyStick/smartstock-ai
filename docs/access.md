# Service accounts and credential storage

This file maps service account names to their credential variables. It intentionally contains **no password or token values**. The real values belong in the ignored, owner-readable `.env` file on the host, or in the team's password manager. `.env.example` contains placeholder values only. Never paste `.env` into chat, commit it, or attach it to a report.

| Service | Login name / role | Secret variable or source |
|---|---|---|
| Airflow | `admin` | `AIRFLOW_ADMIN_PASSWORD` |
| Grafana | Value of `GRAFANA_ADMIN_USER` (commonly `admin`) | `GRAFANA_ADMIN_PASSWORD` |
| Superset | `admin` | `SMARTSTOCK_SUPERSET_ADMIN_PASSWORD` |
| OpenMetadata | `admin@open-metadata.org` | `OPENMETADATA_PASSWORD`; must match the current OpenMetadata account password. Change the upstream bootstrap credential at first sign-in and before exposing the service beyond the VM. |
| Source PostgreSQL administrator | Value of `POSTGRES_USER` | `POSTGRES_PASSWORD` |
| Source PostgreSQL CDC role | Value of `POSTGRES_CDC_USER` | `POSTGRES_CDC_PASSWORD` |
| Source PostgreSQL replay role | Value of `POSTGRES_APP_USER` | `POSTGRES_APP_PASSWORD` |
| BI PostgreSQL publisher | Provisioned by the BI publication script | `SMARTSTOCK_BI_PASSWORD` |
| BI PostgreSQL reader | `smartstock_reader` | `SMARTSTOCK_BI_READER_PASSWORD` |
| Superset signing/encryption key | Not a login | `SUPERSET_SECRET_KEY` |
| OpenMetadata API token, if configured | Generated in OpenMetadata | `OPENMETADATA_TOKEN` |

## Prepare and protect `.env`

On Linux, create `.env` only if it does not already exist, fill it with unique values, and set owner-only access:

```bash
cp .env.example .env   # skip if a configured .env already exists
chmod 600 .env
```

To verify Git will ignore the local file without printing its contents:

```bash
git check-ignore -v .env
git status --short
```

The GitHub repository should contain `.env.example`, never `.env`. Share credentials with teammates through an approved password manager. If a real credential has been committed or sent to an unsafe location, rotate it in the service and update `.env` to match; deleting the text from the latest commit alone does not remove it from Git history.
