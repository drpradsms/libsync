"""ASGI entrypoint for the Vercel Python runtime."""

import os

from .main import create_app

# Vercel's function bundle is read-only; /tmp is writable but instance-local.
app = create_app(os.environ.get("STREAMRIP_DB_PATH") or "/tmp/streamrip.db")
