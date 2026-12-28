"""
One place to ask "what time is it?".

Every module calls clock.utcnow() (through the module, not `from pipeline.clock import
utcnow`), so a test can move time for the whole pipeline with one monkeypatch.
"""

from datetime import UTC, datetime


def utcnow() -> datetime:
    """Returns the current time in UTC, always timezone-aware."""
    return datetime.now(UTC)
