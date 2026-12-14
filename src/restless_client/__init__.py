"""Restless Protocol v1 client for Python (stdlib only, local proof)."""
from .client import PROTOCOL_VERSION, RestlessClient, RestlessError, Subscription
from .patch import PatchError, apply_patch

__all__ = ["PROTOCOL_VERSION", "RestlessClient", "RestlessError",
           "Subscription", "PatchError", "apply_patch"]
__version__ = "0.1.0"
