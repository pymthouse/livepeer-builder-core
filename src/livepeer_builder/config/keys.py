"""Config layer: a new ``LPB_SECRET_KEY`` for the encrypted-database SecretStore."""

import base64
import os


def generate_secret_key() -> str:
    """A new ``LPB_SECRET_KEY``: 32 random bytes, URL-safe base64 (the Fernet key format)."""
    return base64.urlsafe_b64encode(os.urandom(32)).decode()
