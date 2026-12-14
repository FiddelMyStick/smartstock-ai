"""Synchronize the Airflow admin password from the private Compose environment."""

import json
import os
import tempfile
from pathlib import Path


home = Path(os.environ["AIRFLOW_HOME"])
password_file = Path(
    os.getenv("AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE",
              str(home / "simple_auth_manager_passwords.json.generated"))
)
password = os.getenv("AIRFLOW_ADMIN_PASSWORD")
if password:
    passwords = json.loads(password_file.read_text()) if password_file.exists() else {}
    passwords["admin"] = password
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=password_file.parent,
                                     prefix=".airflow-password-", delete=False) as file:
        json.dump(passwords, file)
        file.write("\n")
    Path(file.name).replace(password_file)
elif password_file.exists():
    password_file.chmod(0o600)
