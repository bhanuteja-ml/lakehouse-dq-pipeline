"""Shared Spark fixture: one local session for the whole test run."""

import pytest

from lakehouse_dq.pipeline import build_spark


@pytest.fixture(scope="session")
def spark():
    session = build_spark("lakehouse-dq-tests")
    yield session
    session.stop()
