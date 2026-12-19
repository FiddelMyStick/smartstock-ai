"""Configuration for the local SmartStock Superset instance."""

import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
PREVIOUS_SECRET_KEY = os.getenv("SUPERSET_PREVIOUS_SECRET_KEY")
SQLALCHEMY_DATABASE_URI = "sqlite:////app/superset_home/superset.db"
WTF_CSRF_ENABLED = True
SESSION_COOKIE_HTTPONLY = True
SESSION_COOKIE_SAMESITE = "Lax"
TALISMAN_ENABLED = False  # This demo listens only on loopback through SSH. Enable Talisman if you want to expose
                          # the demo to the public internet.
