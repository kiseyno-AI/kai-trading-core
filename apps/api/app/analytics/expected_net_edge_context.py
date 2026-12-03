"""Read-only, optional learned-outcome inputs for the daily deciders."""

from __future__ import annotations

from collections import OrderedDict, defaultdict
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import math
from statistics import median
from threading import Lock
from time import monotonic
from typing import Callable

from sqlalchemy import select, text

from app.analytics.expected_net_edge import evaluate_candidate, predict_outcome_fields
from app.analytics.expected_net_edge_features import FEATURE_NAMES, FEATURE_VERSION, build_feature_row
from app.core.settings import settings
from app.db import session_scope
from app.db_models import DailyPriceBar, Symbol
from app.market.clock import KST
from app.market.session import KRX_EXCHANGE_CALENDAR
from app.side_agents.store import SideAgentStore

CATEGORY = 'expected-net-edge'
UNIT = 'active'
ARTIFACT_SCHEMA = 'expected_net_edge_artifact_v1'
APPROVED_SOURCES = frozenset({'pykrx', 'kis_final_bar_repair', 'kis'})
ROLE_HORIZONS = {'signal-decider': 3, 'short-term-decider': 1}
RESEARCH_COST_BPS = 50.0
RESEARCH_STRESS_COST_BPS = 80.0
MAX_ARTIFACT_BYTES = 131072
MAX_CONTEXT_BYTES = 4096
MAX_STORED_BARS = 350000
_PANEL_CACHE: OrderedDict[date, tuple[datetime, float, dict | None]] = OrderedDict()
_PANEL_LOCK = Lock()


def _moment(value) -> datetime:
    parsed = datetime.fromisoformat(value) if isinstance(value, str) else value
    if not isinstance(parsed, datetime) or parsed.utcoffset() is None:
        raise ValueError('an aware publication/cutoff timestamp is required')
    return parsed.astimezone(timezone.utc)


def _digest(value: dict) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, allow_nan=False, separators=(',', ':')).encode()).hexdigest()


def _validate_pack(value: dict) -> dict:
    if not isinstance(value, dict) or set(value) != {'schema_version', 'published_at', 'expires_at', 'models', 'content_sha256'}:
        raise ValueError('invalid expected-outcome artifact fields')
    unsigned = {key: item for key, item in value.items() if key != 'content_sha256'}
    if value['schema_version'] != ARTIFACT_SCHEMA or value['content_sha256'] != _digest(unsigned):
        raise ValueError('invalid expected-outcome artifact identity')
    publication, expiry = _moment(value['published_at']), _moment(value['expires_at'])
    if not timedelta(0) < expiry - publication <= timedelta(days=14):
        raise ValueError('invalid expected-outcome artifact lifetime')
    models = value['models']
    if not isinstance(models, dict) or not models or not set(models) <= set(ROLE_HORIZONS):
        raise ValueError('invalid expected-outcome artifact roles')
    if len(json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True, allow_nan=False).encode()) > MAX_ARTIFACT_BYTES:
        raise ValueError('expected-outcome artifact exceeds its bound')
    for role, model in models.items():
        if (not isinstance(model, dict) or model.get('role') != role
                or type(model.get('horizon')) is not int or model['horizon'] != ROLE_HORIZONS[role]
                or model.get('execution_authority') is not False
                or model.get('feature_version') != FEATURE_VERSION
                or model.get('feature_names') != list(FEATURE_NAMES)
                or model.get('entry_basis') != 'next_session_open' or model.get('target') != 'fixed_horizon_close'):
            raise ValueError('invalid expected-outcome model scope')
        calibration = model.get('calibration_status', 'no_probability_model')
        if not isinstance(calibration, str) or calibration not in {
            'no_probability_model', 'uncalibrated_model_estimate',
        }:
            raise ValueError('invalid expected-outcome calibration metadata')
        samples, sessions, symbols = (model.get(key) for key in (
            'training_sample_count', 'training_session_count', 'training_symbol_count',
        ))
        if (any(type(value) is not int for value in (samples, sessions, symbols))
                or not 40 <= sessions <= samples or not 1 <= symbols <= samples):
            raise ValueError('insufficient expected-outcome model support')
        for key, size in (('train_mean', 16), ('train_scale', 16), ('loss_coef', 17),
                          ('return_coef', 17), ('probability_coef', 17),
                          ('state_return_means', 8), ('state_loss_means', 8)):
            if key not in model:
                continue
            array = model[key]
            if (not isinstance(array, list) or len(array) != size
                    or any(type(value) not in (float, int) or not math.isfinite(value) for value in array)):
                raise ValueError('invalid expected-outcome model numbers')
        training = date.fromisoformat(model['training_cutoff'])
        last_outcome = date.fromisoformat(model['last_outcome_date'])
        if not date.fromisoformat(model['last_source_date']) < last_outcome < training <= publication.astimezone(KST).date():
            raise ValueError('invalid expected-outcome training chronology')
        if publication.astimezone(KST).date() - training > timedelta(days=31):
            raise ValueError('expected-outcome training is stale')
        # Exercise the same numeric interface before persisting or serving it.
        predict_outcome_fields(model, dict(zip(FEATURE_NAMES, model['train_mean'])))
    return value


def publish_expected_net_edge_artifact(
    models_by_role: dict, *, published_at: datetime, expires_at: datetime,
    store: SideAgentStore | None = None,
) -> dict:
    """Publish supplied fitted models atomically; never train or approve them."""
    unsigned = {
        'schema_version': ARTIFACT_SCHEMA, 'published_at': _moment(published_at).isoformat(),
        'expires_at': _moment(expires_at).isoformat(), 'models': models_by_role,
    }
    artifact = _validate_pack({**unsigned, 'content_sha256': _digest(unsigned)})
    (store or SideAgentStore()).write_result(CATEGORY, UNIT, artifact)
    return artifact


def _valid_bar(row: dict) -> bool:
    if row.get('source') not in APPROVED_SOURCES:
        return False
    try:
        opening, high, low, close, volume = (float(row[key]) for key in (
            'open_price', 'high_price', 'low_price', 'close_price', 'volume',
        ))
        return (all(math.isfinite(number) for number in (opening, high, low, close, volume))
                and min(opening, high, low, close) > 0 and volume >= 0
                and high >= max(opening, close) and low <= min(opening, close))
    except (KeyError, TypeError, ValueError, OverflowError):
        return False


def build_stored_feature_panel(rows: list[dict], *, source_date: date, sessions: list[date]) -> dict:
    """Admit exact source/calendar prefixes and build the full-market series.

    This includes inactive historical instruments in the market population;
    current-listing membership is not a historical feature.
    """
    dates = [day for day in sessions if day <= source_date]
    if len(dates) < 22 or dates[-1] != source_date or dates != sorted(set(dates)):
        raise ValueError('insufficient exact exchange-calendar history')
    by_symbol: dict[str, dict[date, dict]] = defaultdict(dict)
    by_date: dict[date, dict[str, dict]] = defaultdict(dict)
    admitted_dates = set(dates)
    for row in rows:
        day = row['trade_date'] if type(row['trade_date']) is date else date.fromisoformat(row['trade_date'])
        if day not in admitted_dates:
            continue
        symbol = str(row['symbol'])
        if day in by_symbol[symbol]:
            raise ValueError('duplicate stored symbol/session bar')
        item = {**row, 'trade_date': day.isoformat()}
        by_symbol[symbol][day] = item
        by_date[day][symbol] = item
    market_history = []
    for previous, current in zip(dates, dates[1:]):
        changes = []
        for symbol, bar in by_date[current].items():
            older = by_date[previous].get(symbol)
            if (older is None or not _valid_bar(bar) or not _valid_bar(older)
                    or float(bar['volume']) <= 0):
                continue
            change = (float(bar['close_price']) / float(older['close_price']) - 1) * 100
            if math.isfinite(change) and abs(change) <= 35:
                changes.append(change)
        if len(changes) >= 500:
            market_history.append({'trade_date': current.isoformat(), 'market_ret1_pct': median(changes),
                                   'market_breadth_up': sum(change > 0 for change in changes) / len(changes)})
    expected_market = [day.isoformat() for day in dates[-20:]]
    market_history = [row for row in market_history if row['trade_date'] in set(expected_market)]
    if [row['trade_date'] for row in market_history] != expected_market:
        raise ValueError('incomplete full-market history')
    stock_history = {}
    for symbol, history in by_symbol.items():
        prefix = [history.get(day) for day in dates[-21:]]
        if any(row is None or not _valid_bar(row) for row in prefix) or float(prefix[-1]['volume']) <= 0:
            continue
        closes = [float(row['close_price']) for row in prefix]
        if any(abs(current / previous - 1) * 100 > 35 for previous, current in zip(closes, closes[1:])):
            continue
        stock_history[symbol] = prefix
    return {'source_date': source_date.isoformat(), 'stock_history': stock_history, 'market_history': market_history}


def _read_stored_rows(source_date: date, as_of: datetime) -> tuple[list[dict], list[date]]:
    start = source_date - timedelta(days=80)
    sessions = [stamp.date() for stamp in KRX_EXCHANGE_CALENDAR.sessions_in_range(start.isoformat(), source_date.isoformat())]
    statement = (select(Symbol.symbol, DailyPriceBar.trade_date, DailyPriceBar.open_price,
                        DailyPriceBar.high_price, DailyPriceBar.low_price, DailyPriceBar.close_price,
                        DailyPriceBar.volume, DailyPriceBar.source)
                 .join(Symbol, Symbol.id == DailyPriceBar.symbol_id)
                 .where(DailyPriceBar.trade_date.between(start, source_date),
                        DailyPriceBar.captured_at <= as_of,
                        Symbol.market.in_(('KOSPI', 'KOSDAQ', 'KONEX', 'KRX')))
                 .limit(MAX_STORED_BARS + 1))
    with session_scope(statement_timeout_ms=5000) as session:
        session.execute(text('SET TRANSACTION READ ONLY'))
        rows = [dict(row) for row in session.execute(statement).mappings()]
    if len(rows) > MAX_STORED_BARS:
        raise ValueError('stored market prefix exceeds its bound')
    return rows, sessions


def load_stored_feature_row(*, symbol: str, market_date: date, as_of: datetime, expected_source_close=None) -> dict:
    """One bounded shared DB prefix per date; no broker/provider activity."""
    with _PANEL_LOCK:
        cached = _PANEL_CACHE.get(market_date)
        lifetime = 300 if cached is not None and cached[2] is not None else 60
        if cached is None or cached[0] > as_of or monotonic() - cached[1] > lifetime:
            try:
                rows, sessions = _read_stored_rows(market_date, as_of)
                panel = build_stored_feature_panel(rows, source_date=market_date, sessions=sessions)
            except Exception:
                # A failed optional read must not become one slow query per symbol.
                _PANEL_CACHE[market_date] = (as_of, monotonic(), None)
                while len(_PANEL_CACHE) > 2:
                    _PANEL_CACHE.popitem(last=False)
                raise
            _PANEL_CACHE[market_date] = (as_of, monotonic(), panel)
            _PANEL_CACHE.move_to_end(market_date)
            while len(_PANEL_CACHE) > 2:
                _PANEL_CACHE.popitem(last=False)
        else:
            panel = cached[2]
    if panel is None:
        raise ValueError('stored market prefix is temporarily unavailable')
    feature = build_feature_row(symbol=symbol, bars=panel['stock_history'].get(symbol, []),
                                market_history=panel['market_history'], source_date=market_date,
                                expected_source_close=expected_source_close)
    if feature.get('status') == 'available' and math.expm1(feature['features']['log_turnover20']) < 3e9:
        return {**feature, 'status': 'unavailable', 'reason': 'research_turnover_proxy_below_fixed_floor'}
    return feature


def get_expected_net_edge_context(
    payload: dict, *, role: str, market_date: date, as_of: datetime,
    store: SideAgentStore | None = None, feature_loader: Callable | None = None,
) -> dict | None:
    """Optional frozen advisory context. Any unavailable input is neutral."""
    try:
        cutoff = min(_moment(as_of), datetime.now(timezone.utc))
        if role not in ROLE_HORIZONS or market_date > cutoff.astimezone(KST).date():
            return None
        configured_cost = float(settings.signal_decider_next_open_non_spread_round_trip_cost_bps)
        if not math.isfinite(configured_cost) or configured_cost != RESEARCH_COST_BPS:
            # Evidence validated only this fixed research scenario, not a new fee regime.
            return None
        symbol_day = payload.get('symbol_day_context') or {}
        company = symbol_day.get('company') or {}
        market = str(symbol_day.get('market') or company.get('market') or '').upper()
        if market not in {'KRX', 'KOSPI', 'KOSDAQ'}:
            return None
        storage = store or SideAgentStore()
        path = storage.result_path(CATEGORY, UNIT)
        if not path.is_file() or path.is_symlink() or path.stat().st_size > MAX_ARTIFACT_BYTES:
            return None
        artifact = _validate_pack(storage.load_result(CATEGORY, UNIT))
        if not _moment(artifact['published_at']) <= cutoff < _moment(artifact['expires_at']):
            return None
        model = artifact['models'].get(role)
        if model is None:
            return None
        if model.get('validation', {}).get('status') != 'supported_chronological_evidence':
            return None
        if (date.fromisoformat(model['training_cutoff']) > market_date
                or date.fromisoformat(model['last_outcome_date']) >= market_date):
            return None
        session = KRX_EXCHANGE_CALENDAR.date_to_session(market_date.isoformat(), direction='none')
        close = KRX_EXCHANGE_CALENDAR.session_close(session).to_pydatetime()
        if cutoff < close:
            return None
        price = symbol_day.get('price_context') or {}
        if price.get('trade_date') != market_date.isoformat():
            return None
        anchor = price.get('close_price')
        if isinstance(anchor, bool) or not math.isfinite(float(anchor)) or float(anchor) <= 0:
            return None
        feature = (feature_loader or load_stored_feature_row)(
            symbol=str(payload['symbol']), market_date=market_date, as_of=cutoff,
            expected_source_close=price.get('close_price'),
        )
        result = evaluate_candidate(model, feature, as_of=market_date,
                                    cost_bps=RESEARCH_COST_BPS, stress_cost_bps=RESEARCH_STRESS_COST_BPS)
        if result.get('status') != 'available':
            return None
        context = {**result, 'artifact_sha256': artifact['content_sha256'],
                   'published_at': artifact['published_at'], 'expires_at': artifact['expires_at'],
                   'data_basis': 'stored_ohlcv_prefix', 'turnover_basis': 'close_times_volume_proxy',
                   'cost_basis': {
                       'kind': 'fixed_research_allowances',
                       'base_round_trip_bps': RESEARCH_COST_BPS,
                       'stress_round_trip_bps': RESEARCH_STRESS_COST_BPS,
                       'configured_non_spread_round_trip_bps': configured_cost,
                       'full_execution_cost_measured': False,
                       'spread': 'unknown', 'slippage': 'unknown',
                   },
                   'scope': 'next_open_to_fixed_horizon_close_not_target_stop_or_fill_prediction'}
        if len(json.dumps(context, allow_nan=False).encode()) > MAX_CONTEXT_BYTES:
            return None
        return context
    except Exception:  # Optional evidence must never stop daily dispatch or recovery.
        return None
