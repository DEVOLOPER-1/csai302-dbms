"""Shared pytest fixtures for csai302-dbms tests."""

from __future__ import annotations

from pathlib import Path

import pytest

from ticketdesk.schema import GENERIC_PROFILE, DomainProfile


@pytest.fixture
def tmp_dbdata_dir(tmp_path: Path) -> Path:
    """Return an isolated temporary directory acting as .dbdata/ for tests."""
    db_dir = tmp_path / ".dbdata"
    db_dir.mkdir(parents=True, exist_ok=True)
    return db_dir


@pytest.fixture
def generic_profile() -> DomainProfile:
    """Return the default generic support-ticket domain profile."""
    return GENERIC_PROFILE
