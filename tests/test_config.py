import pytest
from pydantic import ValidationError

from scout_subject_broker.config import Settings

TIMEOUTS_AND_LIMITS = {
    "LOOKUP_TIMEOUT": ("lookup_timeout", "5", 5.0),
    "LOOKUP_CONCURRENCY": ("lookup_concurrency", "2", 2),
    "LOOKUP_BATCH_DELAY": ("lookup_batch_delay", "0.1", 0.1),
    "LOOKUP_BATCH_SIZE": ("lookup_batch_size", "50", 50),
    "LOOKUP_QUEUE_SIZE": ("lookup_queue_size", "100", 100),
    "TRINO_AUTH_TIMEOUT": ("trino_auth_timeout", "4", 4.0),
    "DATABASE_TIMEOUT": ("database_timeout", "3", 3.0),
}


def test_timeouts_and_limits_are_read_from_the_environment(monkeypatch):
    for variable, (_, value, _) in TIMEOUTS_AND_LIMITS.items():
        monkeypatch.setenv(f"SUBJECT_BROKER_{variable}", value)
    read = Settings()
    for field, _, expected in TIMEOUTS_AND_LIMITS.values():
        assert getattr(read, field) == expected


@pytest.mark.parametrize(
    "variable",
    ["LOOKUP_TIMEOUT", "LOOKUP_CONCURRENCY", "LOOKUP_BATCH_SIZE", "DATABASE_TIMEOUT"],
)
def test_a_timeout_or_limit_must_be_positive(monkeypatch, variable):
    monkeypatch.setenv(f"SUBJECT_BROKER_{variable}", "0")
    with pytest.raises(ValidationError):
        Settings()
