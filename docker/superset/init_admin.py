"""Create the local administrator on first startup."""

import os

from superset.app import create_app
from superset.extensions import appbuilder


app = create_app()
with app.app_context():
    manager = appbuilder.sm
    if not manager.find_user(username="admin"):
        user = manager.add_user(
            "admin", "SmartStock", "Admin", "smartstock@localhost",
            manager.find_role("Admin"), os.environ["SMARTSTOCK_SUPERSET_ADMIN_PASSWORD"],
        )
        if not user:
            raise RuntimeError("Unable to create the Superset administrator")
