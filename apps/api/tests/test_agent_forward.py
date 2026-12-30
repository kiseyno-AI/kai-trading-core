from dataclasses import replace
from datetime import date, timedelta
from unittest.mock import Mock

import pytest

from app.analytics import agent_forward as forward
from app.analytics.agent_comparison import Book, entry_window, mark_window, sessions_for
from app.analytics.agent_comparison_inputs import Signal

FIRST = date(2026, 12, 24)


def signals(day):
    before = entry_window(day)[0] - timedelta(hours=2)
    return [Signal(role, f'{i:06}', day, before, i / 24, None, None, None, 9.0)
            for role in ('short-term-decider', 'signal-decider') for i in range(1, 25)]


def test_frozen_sample_does_not_follow_scores_or_late_agent_refreshes(tmp_path, monkeypatch):
    day = FIRST
    current = entry_window(day)[0] - timedelta(minutes=10)
    monkeypatch.setattr(forward.access, 'now', lambda: current)
    load = Mock(return_value=signals(day))
    monkeypatch.setattr(forward, 'snapshot_signals', load)
    root = tmp_path.resolve()
    root.chmod(0o700)
    assert forward.freeze(root)['status'] == 'frozen'
    assert forward.freeze(root)['status'] == 'unchanged'
    load.assert_called_once()
    rows = forward.read_plan(root, day)
    assert len(rows) == 20
    assert forward.select_sample([replace(r, decider=-1) for r in reversed(signals(day))], 0) == [
        replace(r, decider=-1) for r in rows]
    assert forward.select_sample(signals(day), 1) == []
    assert {r.role for r in forward.select_sample(signals(day), 3)} == {'short-term-decider'}
    assert {r.role for r in forward.select_sample(signals(day), 5)} == {'signal-decider'}
    current = entry_window(day)[0]
    assert forward.freeze(root)['status'] == 'outside_slot'


def test_mark_coverage_follows_the_original_group_and_uses_saved_books_first(tmp_path, monkeypatch):
    root = tmp_path.resolve()
    root.chmod(0o700)
    day = sessions_for(FIRST, 3)[1]
    current = entry_window(FIRST)[0] - timedelta(minutes=10)
    monkeypatch.setattr(forward.access, 'now', lambda: current)
    monkeypatch.setattr(forward, 'snapshot_signals', lambda first, last, diagnostics: signals(first))
    forward.freeze(root)
    symbols = sorted({r.symbol for r in forward.read_plan(root, FIRST)})
    first, second = symbols[:2]
    opening = entry_window(FIRST)[0]
    closing = mark_window(day)[0]
    def books(tape, d, codes, as_of, *, supplement):
        if d == FIRST:
            return {s: Book(opening, opening, 5000, 5010, 500, 500, s) for s in (first, second)}, {}
        assert d == day
        return {}, {first: Book(closing, closing, 5000, 5010, 500, 500, first)}
    monkeypatch.setattr(forward, 'session_books', books)
    sample = Mock(return_value={'status': 'offline'})
    current = closing + timedelta(minutes=1)
    forward.supplement_missing(root, root, online=False, capture=sample)
    sample.assert_called_once_with(root, day, 'mark', {second}, online=False)
    current = closing + timedelta(hours=1)
    assert forward.supplement_missing(root, root, online=True, capture=sample)['status'] == 'outside_slot'
    assert sample.call_count == 1
    current = entry_window(sessions_for(FIRST, 3)[2])[0] - timedelta(minutes=10)
    assert forward.freeze(root)['status'] == 'not_due'
    with pytest.raises(ValueError):
        forward.read_plan(root, FIRST.replace(day=25))


def test_second_role_can_join_before_open_without_replacing_an_earlier_plan(tmp_path, monkeypatch):
    root = tmp_path.resolve()
    root.chmod(0o700)
    current = entry_window(FIRST)[0] - timedelta(minutes=10)
    monkeypatch.setattr(forward.access, 'now', lambda: current)
    initial = [s for s in signals(FIRST) if s.role == 'short-term-decider']
    load = Mock(side_effect=[initial, [replace(s, decider=0) for s in signals(FIRST)]])
    monkeypatch.setattr(forward, 'snapshot_signals', load)
    assert forward.freeze(root)['status'] == 'partial'
    first = forward.read_plan(root, FIRST)
    current += timedelta(minutes=1)
    assert forward.freeze(root)['status'] == 'frozen'
    rows = forward.read_plan(root, FIRST)
    assert [s for s in rows if s.role == 'short-term-decider'] == first
    assert len(rows) == 20
    current += timedelta(minutes=10)
    assert forward.evaluate(root, root)['missing_panels'] == []
    assert load.call_count == 2


def test_absent_signal_keeps_its_own_unfilled_horizons(tmp_path, monkeypatch):
    root = tmp_path.resolve()
    root.chmod(0o700)
    current = entry_window(FIRST)[0] - timedelta(minutes=10)
    monkeypatch.setattr(forward.access, 'now', lambda: current)
    monkeypatch.setattr(forward, 'snapshot_signals', lambda *a: [s for s in signals(FIRST) if s.role == 'short-term-decider'])
    forward.freeze(root)
    current += timedelta(minutes=10)
    missing = forward.evaluate(root, root)['missing_panels']
    assert missing == [{'session': str(FIRST), 'role': 'signal-decider', 'horizons': [5, 20, 60]}]


def test_evaluation_quarantines_only_the_corrupt_role_and_checks_the_whole_universe(tmp_path, monkeypatch):
    root = tmp_path.resolve()
    root.chmod(0o700)
    current = entry_window(FIRST)[0] - timedelta(minutes=8)
    monkeypatch.setattr(forward.access, 'now', lambda: current)
    monkeypatch.setattr(forward, 'snapshot_signals', lambda *a: signals(FIRST))
    forward.freeze(root)
    current += timedelta(minutes=10)
    target = root / f'{FIRST}.short-term-decider.json'
    saved = forward.json.loads(target.read_bytes())
    assert len(saved['panel']['pool']) == 24
    saved['panel']['rows'].pop()
    saved['digest'] = forward.canonical_json_sha256(saved['panel'])
    forward.write_checkpoint(target, saved)
    result = forward.evaluate(root, root)
    assert result['invalid_panels'] == [{'session': str(FIRST), 'role': 'short-term-decider'}]
    assert result['coverage']['signal-decider']['signals'] == 10
    assert result['coverage']['short-term-decider']['signals'] == 0
    assert result['missing_panels'] == []


def test_damaged_role_cannot_suppress_or_supply_another_roles_supplement(tmp_path, monkeypatch):
    root = tmp_path.resolve()
    root.chmod(0o700)
    current = entry_window(FIRST)[0] - timedelta(minutes=8)
    monkeypatch.setattr(forward.access, 'now', lambda: current)
    monkeypatch.setattr(forward, 'snapshot_signals', lambda *a: signals(FIRST))
    forward.freeze(root)
    valid = {s.symbol for s in forward.read_plan(root, FIRST) if s.role == 'signal-decider'}
    (root / f'{FIRST}.short-term-decider.json').write_text('{')
    current = entry_window(FIRST)[0] + timedelta(minutes=1)
    sample = Mock(return_value={'status': 'offline'})
    result = forward.supplement_missing(root, root, online=False, capture=sample)
    sample.assert_called_once_with(root, FIRST, 'entry', valid, online=False)
    assert result['invalid_panels'] == [{'session': str(FIRST), 'role': 'short-term-decider'}]
