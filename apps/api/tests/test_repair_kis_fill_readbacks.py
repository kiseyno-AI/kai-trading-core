import json
from hashlib import sha256

import pytest
from sqlalchemy import text

from app.db import engine
from scripts.repair_kis_fill_readbacks import repair


@pytest.fixture
def sample(tmp_path):
    old = {
        'symbol': '000000', 'side': 'buy', 'quantity': 3, 'price': '1200',
        'filled_at': '2026-05-19T09:03:00', 'broker_fill_id': None,
    }
    row = {
        'fill_id': 'f1', 'broker_order_pk': 'b1', 'trade_day': '2026-05-19',
        'symbol': '000000', 'side': 'buy', 'quantity': 3, 'old_price': '1200.0000',
        'price': '1196.6667', 'amount': '3590', 'old_payload': old,
        'filled_at': '2026-05-19T00:03:00+00:00', 'old_updated_at': '2026-05-19T00:04:00+00:00',
    }
    compact = {
        'broker_order_pk': 'b1', 'symbol': '000000', 'side': 'buy', 'quantity': 3,
        'price': '1200.0000', 'updated_at': '2026-05-19T09:04:00',
    }
    full = dict(compact, execution_fill_id='f1', filled_at=old['filled_at'], payload=old)
    unrelated = dict(compact, broker_order_pk='b2')
    plan = tmp_path / 'plan.json'
    plan.write_text(json.dumps({'rows': [row]}))
    with engine.connect() as db:
        db.execute(text("""CREATE TEMP TABLE signal_decider_execution_plan_items (
            id int PRIMARY KEY, target_trade_date date DEFAULT '2026-05-19',
            broker_name text DEFAULT 'kis', submission_payload json
        ) ON COMMIT DROP"""))
        db.execute(text("""CREATE TEMP TABLE signal_decider_actual_execution_outcomes (
            entry_plan_item_id int, exit_plan_item_id int
        ) ON COMMIT DROP"""))
        for key, items in [(1, [full, unrelated]), (2, [compact]), (3, [unrelated])]:
            payload = {'unchanged': True, 'exec_dispatch': {'readback': {'executions': {'items': items}}}}
            db.execute(text('INSERT INTO signal_decider_execution_plan_items(id,submission_payload) VALUES (:id,CAST(:p AS json))'),
                       {'id': key, 'p': json.dumps(payload)})
        yield db, plan, sha256(plan.read_bytes()).hexdigest()


def readback(db):
    return db.scalars(text('SELECT submission_payload FROM signal_decider_execution_plan_items ORDER BY id')).all()


def test_repairs_only_exact_price_copies_and_verifies_idempotence(sample, tmp_path):
    db, plan, digest = sample
    before = readback(db)
    preview = repair(db, plan, digest)
    assert preview['fills'] == 1
    assert preview['plans'] == preview['copies'] == 2
    assert readback(db) == before
    backup = tmp_path / 'patch.json'
    repair(db, plan, digest, apply=preview['sha256'], backup=backup)
    assert backup.stat().st_mode & 0o777 == 0o600
    assert sha256(backup.read_bytes()).hexdigest() == preview['sha256']
    for row in before[:2]:
        item = row['exec_dispatch']['readback']['executions']['items'][0]
        item['price'] = '1196.6667'
        if 'payload' in item:
            item['payload']['price'] = '1196.6667'
    assert readback(db) == before
    assert repair(db, plan, digest)['copies'] == 0


@pytest.mark.parametrize('invalid', ['identity', 'time', 'nested', 'linked', 'manifest', 'guard'])
def test_refuses_conflicts_without_mutation(sample, invalid):
    db, plan, digest = sample
    if invalid == 'manifest':
        digest = '0' * 64
    elif invalid == 'linked':
        db.execute(text('INSERT INTO signal_decider_actual_execution_outcomes VALUES (8,1)'))
    else:
        payload = readback(db)[0]
        item = payload['exec_dispatch']['readback']['executions']['items'][0]
        if invalid == 'identity':
            item['execution_fill_id'] = 'another'
        if invalid == 'time':
            item['updated_at'] = '2026-05-19T09:04:01'
        if invalid == 'nested':
            item['payload']['price'] = '1000'
        if invalid == 'guard':
            # The production BEFORE UPDATE trigger would strip this field.
            payload['exec_dispatch']['last_request_payload'] = {}
        db.execute(text('UPDATE signal_decider_execution_plan_items SET submission_payload=CAST(:p AS json) WHERE id=1'),
                   {'p': json.dumps(payload)})
    before = readback(db)
    with pytest.raises(ValueError):
        repair(db, plan, digest)
    assert readback(db) == before


def test_requires_exact_preview_and_exclusive_backup(sample, tmp_path):
    db, plan, digest = sample
    before = readback(db)
    backup = tmp_path / 'patch.json'
    with pytest.raises(ValueError):
        repair(db, plan, digest, apply='0' * 64, backup=backup)
    assert not backup.exists()
    preview = repair(db, plan, digest)
    backup.write_text('existing')
    with pytest.raises(FileExistsError):
        repair(db, plan, digest, apply=preview['sha256'], backup=backup)
    assert backup.read_text() == 'existing'
    assert readback(db) == before


def test_rejects_unproven_or_reversed_price_moves(sample):
    db, plan, _ = sample
    data = json.loads(plan.read_bytes())
    data['rows'][0].update(amount='3900', price='1300.0000')
    plan.write_text(json.dumps(data))
    with pytest.raises(ValueError):
        repair(db, plan, sha256(plan.read_bytes()).hexdigest())


def test_several_changes_in_one_readback_are_kept_together(sample, tmp_path):
    db, plan, _ = sample
    data = json.loads(plan.read_bytes())
    data['rows'].append(dict(data['rows'][0], broker_order_pk='b2', fill_id='f2', amount='3000', price='1000.0000'))
    plan.write_text(json.dumps(data))
    digest = sha256(plan.read_bytes()).hexdigest()
    preview = repair(db, plan, digest)
    assert (preview['fills'], preview['plans'], preview['copies']) == (2, 3, 4)
    repair(db, plan, digest, apply=preview['sha256'], backup=tmp_path / 'patch.json')
    items = readback(db)[0]['exec_dispatch']['readback']['executions']['items']
    assert [item['price'] for item in items] == ['1196.6667', '1000.0000']
