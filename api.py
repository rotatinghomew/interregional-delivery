"""Compatibility alias for imports named ``api``."""
from app import app, application, create_server, create_service  # noqa: F401
from greenback.httpapi import build_server, route  # noqa: F401

__all__ = ["app", "application", "route", "create_service", "create_server", "build_server"]
