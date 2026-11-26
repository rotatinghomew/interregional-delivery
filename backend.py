"""Compatibility module named ``backend``.

It exposes the same WSGI application and service factory as :mod:`app`.
"""
from app import app, application, create_server, create_service  # noqa: F401
from greenback.httpapi import build_server  # noqa: F401

__all__ = ["app", "application", "create_service", "create_server", "build_server"]
