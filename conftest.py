"""Shared pytest configuration for ORBIT microservices.

Unit tests run without infrastructure. Integration and E2E tests are marked and
skipped unless the corresponding environment variable is present, so `pytest -m
"not integration"` is always safe in CI before services start.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SHARED = ROOT / "services" / "shared"
for path in (str(SHARED), str(ROOT / "services")):
    if path not in sys.path:
        sys.path.insert(0, path)

os.environ.setdefault("JWT_SECRET", "test-jwt-secret-000000000000000000000000000")
os.environ.setdefault("SERVICE_AUTH_SECRET", "test-service-secret-0000000000000000000000000")
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://orbit:orbit_local_password@localhost:55432/orbit_test")
os.environ.setdefault("SERVICE_NAME", "test-service")


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line("markers", "integration: requires PostgreSQL/RabbitMQ to be running")
    config.addinivalue_line("markers", "e2e: requires the full ORBIT stack to be running")


@pytest.fixture(scope="session")
def postgres_available() -> bool:
    import socket

    try:
        with socket.create_connection(("localhost", 55432), timeout=1):
            return True
    except OSError:
        return False


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"
