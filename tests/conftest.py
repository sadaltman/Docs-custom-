"""
conftest.py – Shared pytest fixtures for the Docs++ stress test suite.
"""

import os
import sys
import time
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from tests.protocol import DocsClient

NS_IP   = os.getenv("NS_IP", "127.0.0.1")
NS_PORT = int(os.getenv("NS_PORT", "5001"))

_RUN_ID = f"fx_{int(time.time()) % 100000}"


@pytest.fixture
def owner_client():
    """A connected DocsClient that acts as the file owner."""
    c = DocsClient(NS_IP, NS_PORT, f"owner_{_RUN_ID}")
    c.connect()
    yield c
    c.close()


@pytest.fixture
def make_client():
    """Factory fixture that creates and registers a fresh DocsClient."""
    clients = []

    def _factory(tag: str) -> DocsClient:
        c = DocsClient(NS_IP, NS_PORT, f"test_{tag}_{_RUN_ID}")
        c.connect()
        clients.append(c)
        return c

    yield _factory

    for c in clients:
        c.close()
