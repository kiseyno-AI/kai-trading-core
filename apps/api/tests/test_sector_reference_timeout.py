from contextlib import contextmanager
from datetime import date, datetime, timezone
from types import SimpleNamespace

import pytest
from sqlalchemy.exc import OperationalError

from app.market.price_basis import sector_reference_breaks


START, END = date(2026, 9, 22), date(2026, 12, 18)
CUTOFF = datetime(2026, 12, 18, 11, 32, tzinfo=timezone.utc)
TIMEOUT = 'canceling statement due to statement timeout'


def _simulate(monkeypatch, calls, message=TIMEOUT, failures=1):
    @contextmanager
    def scope(**kwargs):
        assert kwargs == dict(statement_timeout_ms=15000, lock_timeout_ms=750)
        used = False

        def execute(query, params):
            nonlocal used
            assert not used  # A canceled statement aborts the transaction.
            used = True
            calls.append(params['symbols'])
            assert params == dict(symbols=calls[-1], start=START, end=END, cutoff=CUTOFF)
            if len(calls) <= failures:
                orig = SimpleNamespace(sqlstate='57014', diag=SimpleNamespace(message_primary=message))
                raise OperationalError('sector', {}, orig)
            return SimpleNamespace(all=lambda: [])

        yield SimpleNamespace(execute=execute)

    monkeypatch.setattr('app.db.session_scope', scope)


def test_sector_timeout_retries_only_the_same_scope_in_fresh_smaller_batches(monkeypatch):
    calls = []
    _simulate(monkeypatch, calls)
    symbols = [f'{i:06d}' for i in range(201)]
    assert sector_reference_breaks(symbols, START, END, CUTOFF) == {}
    assert calls[0] == symbols
    assert 2 <= len(calls[1:]) <= 4
    assert [symbol for batch in calls[1:] for symbol in batch] == symbols


@pytest.mark.parametrize('message, size, attempts', [
    ('canceling statement due to user request', 2, 1),
    (TIMEOUT, 1, 1),
    (TIMEOUT, 200, 2),
])
def test_sector_cancellation_or_failed_retry_never_becomes_empty_proof(monkeypatch, message, size, attempts):
    calls = []
    _simulate(monkeypatch, calls, message, failures=10)
    with pytest.raises(OperationalError):
        sector_reference_breaks([f'{i:06d}' for i in range(size)], START, END, CUTOFF)
    assert len(calls) == attempts
