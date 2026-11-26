#!/usr/bin/env python3
"""Convenience entry point: ``python3 server.py``.

Also re-exports the common factory symbols for tests that import ``server``.
"""
from greenback.__main__ import main
from greenback.httpapi import BackendServer, build_server, create_handler, route
from greenback.service import Service
from greenback.wsgi import application, create_wsgi_app

app = application

__all__ = [
    "main",
    "Service",
    "build_server",
    "BackendServer",
    "create_handler",
    "route",
    "application",
    "app",
    "create_wsgi_app",
]


if __name__ == "__main__":
    main()
