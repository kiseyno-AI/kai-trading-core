import json
from datetime import date, datetime

import pytest

from app.analytics import short_events as job
from app.krx_archive.access import KST

DAY = date(2026, 12, 28)


def at(hour, minute):
    return datetime(2026, 12, 28, hour, minute, tzinfo=KST)


@pytest.fixture
def sources(tmp_path, monkeypatch):
    tmp_path.chmod(0o700)
    calls = []
    now = [at(8, 49)]

    def freeze(archive, session, cutoff):
        calls.append((archive, session, cutoff))
        return {
            'session': str(session),
            'cutoff': cutoff.isoformat(),
            'source_day': '2026-12-24',
            'status': 'available',
            'skipped': {},
            'symbols': {
                f'{i:06d}': [
                    {
                        'receipt_no': f'20261224{i:06d}',
                        'corp_code': '00000001',
                        'kind': 'contract',
                        'correction': False,
                        'basis': 'title',
                    }
                ]
                for i in range(1, 45)
            },
        }

    monkeypatch.setattr(job, 'read_disclosures', freeze)
    monkeypatch.setattr(job.access, 'now', lambda: now[0])
    monkeypatch.setattr(job, 'capture_sample', lambda *args: pytest.fail('unexpected KIS call'))
    monkeypatch.setattr(job, 'execute_observed', lambda *a, **kw: pytest.fail('unexpected model call'))
    return now, calls


def test_precommit_preserves_original_roster_across_later_db_updates(tmp_path, sources):
    now, calls = sources
    assert job.run('freeze', tmp_path, tmp_path, DAY)['sample_size'] == 30
    now[0] = at(8, 50)
    assert job.run('freeze', tmp_path, tmp_path, DAY)['status'] == 'already_frozen'
    assert len(calls) == 1
    now[0] = at(9, 6)
    report = job.run('inspect', tmp_path, tmp_path, DAY)
    assert report['source'] == 'frozen' and report['symbols'] == 44
    assert report['reaction'] == {'missing_tape': 44}
    assert len(calls) == 1


def test_inspection_never_backfills_a_late_freeze(tmp_path, sources):
    now, calls = sources
    now[0] = at(9, 6)
    for action in ('sample', 'review'):
        assert job.run(action, tmp_path, tmp_path, DAY)['status'] == 'no_precommit'
    assert job.run('freeze', tmp_path, tmp_path, DAY)['status'] == 'outside_slot'
    assert job.run('inspect', tmp_path, tmp_path, DAY)['source'] == 'retrospective'
    assert len(calls) == 1 and not list(tmp_path.iterdir())


def test_tampering_with_precommit_is_detected_before_provider_access(tmp_path, sources):
    now, _ = sources
    job.run('freeze', tmp_path, tmp_path, DAY)
    path = tmp_path / f'{DAY}-panel.json'
    record = json.loads(path.read_bytes())
    record['panel']['sample'].pop()
    path.write_text(json.dumps(record))
    now[0] = at(9, 5)
    with pytest.raises(ValueError):
        job.run('sample', tmp_path, tmp_path, DAY)


@pytest.mark.parametrize('outcome', ['hypothesis', 'unverified', 'expired'])
def test_review_is_explicit_and_single_use_and_preserves_role_and_start_times(tmp_path, sources, monkeypatch, outcome):
    now, _ = sources
    read = job.read_disclosures

    def enriched(*args):
        panel = read(*args)
        panel['symbols']['000044'][0].update(
            basis='document', excerpt='계약상대방은 미공개입니다.', document_sha256='a' * 64
        )
        return panel

    monkeypatch.setattr(job, 'read_disclosures', enriched)
    job.run('freeze', tmp_path, tmp_path, DAY)
    now[0] = at(9, 5)
    assert job.run('review', tmp_path, tmp_path, DAY, '000044')['status'] == 'outside_slot'
    now[0] = at(9, 6)
    sampled = []

    def sample(root, session, symbols, cutoff):
        sampled.extend(symbols)
        return {'000044': {'status': 'receipt_only', 'open_to_snapshot_bps': 150, 'quoted_spread_bps': 15}}

    monkeypatch.setattr(job, 'load_sample', sample)
    monkeypatch.setattr(job, 'opening_reactions', lambda tape, day, symbols, cutoff: {
        s: {'status': 'incomplete', 'reason': 'missing_book', 'observed_print_return_bps': 122} for s in symbols})
    models = []

    def respond(prompt, *, schema, expected_model, **kwargs):
        models.append(expected_model)
        keys = {k: s['enum'][0] for k, s in schema['properties'].items() if 'enum' in s}
        if 'quote' in schema['properties']:
            keys.update(quote='계약상대방은 미공개입니다.', qualification='Limited information')
        else:
            if outcome == 'unverified':
                raise job.AgentError('mock failure')
            if outcome == 'expired':
                now[0] = at(9, 15)
            keys.update(thesis='Demand visibility', countercase='Concentrated exposure')
        return keys, {'input_tokens': 100}, {'model': expected_model}

    monkeypatch.setattr(job, 'execute_observed', respond)
    assert job.run('review', tmp_path, tmp_path, DAY, '000044')['status'] == outcome
    stored = json.loads((tmp_path / f'{DAY}-000044-summary.json').read_bytes())
    assert stored['summary']['quote'] == '계약상대방은 미공개입니다.'
    assert stored['completed_at'] == at(9, 6).isoformat()
    if outcome != 'hypothesis':
        result = json.loads((tmp_path / f'{DAY}-000044-review.json').read_bytes())
        assert result['result'] == {'status': outcome, 'advisory_only': True}
        return
    assert '000044' in sampled
    assert job.run('review', tmp_path, tmp_path, DAY, '000044')['status'] == 'already_attempted'
    assert len(models) == 2
    result = json.loads((tmp_path / f'{DAY}-000044-review.json').read_bytes())
    assert result['result']['evidence_quality'] == 'receipt_only'
    assert result['reaction']['tape']['observed_print_return_bps'] == 122
    assert result['reaction']['open_to_snapshot_bps'] == 150
    assert result['completed_at'] == now[0].isoformat()
    assert [p['role'] for p in result['calls']] == ['event-summarizer', 'short-event-decider']


def test_title_only_keeps_a_private_abstention_without_a_model(tmp_path, sources):
    now, _ = sources
    job.run('freeze', tmp_path, tmp_path, DAY)
    code = json.loads((tmp_path / f'{DAY}-panel.json').read_bytes())['panel']['sample'][0]
    now[0] = at(9, 6)
    assert job.run('review', tmp_path, tmp_path, DAY, code) == {'status': 'abstain', 'calls': 0}
    result = json.loads((tmp_path / f'{DAY}-{code}-review.json').read_bytes())['result']
    assert result['advisory_only'] is True and result['reason'] == 'title_only'


def test_supplement_cannot_hide_halt_gap_or_clock_failure(tmp_path, sources, monkeypatch):
    now, _ = sources
    job.run('freeze', tmp_path, tmp_path, DAY)
    now[0] = at(9, 6)
    monkeypatch.setattr(job, 'load_sample', lambda root, day, symbols, cutoff: {
        s: {'status': 'receipt_only'} for s in symbols})
    for reason in ('halted_or_invalid', 'invalid_clock', 'volume_gap'):
        monkeypatch.setattr(job, 'opening_reactions', lambda tape, day, symbols, cutoff, r=reason: {
            s: {'status': 'incomplete', 'reason': r} for s in symbols})
        assert job.run('inspect', tmp_path, tmp_path, DAY)['reaction'] == {reason: 44}


def test_freeze_must_finish_before_open(tmp_path, sources, monkeypatch):
    now, _ = sources
    read = job.read_disclosures
    def late(*args):
        now[0] = at(9, 0)
        return read(*args)
    monkeypatch.setattr(job, 'read_disclosures', late)
    assert job.run('freeze', tmp_path, tmp_path, DAY)['status'] == 'missed_open'
    assert not list(tmp_path.iterdir())
