"""Point-in-time, non-executable advice from a previously saved market analyst result."""

import json
import logging
import os
import re
from collections import Counter
from collections.abc import Sequence
from datetime import UTC, date, datetime
from typing import Any

from app.agent_context.roles import (
    DECISION_SUPPORT_AGENT_NAMES,
    SHORT_TERM_DECIDER_AGENT_NAME,
)
from app.market.session import KRX_EXCHANGE_CALENDAR as CALENDAR
from app.side_agents.schemas import MARKET_AGENT, validate_market_context
from app.side_agents.store import SideAgentStore, market_context_read_dir

logger = logging.getLogger(__name__)
_MAX_BYTES = 64 * 1024


def load_market_analyst_context(*, market_date: date, knowledge_cutoff_at: str | None) -> dict | None:
    """Read one local result only. Late, missing or malformed evidence is neutral."""
    if not knowledge_cutoff_at:
        return None
    try:
        day = market_date.isoformat()
        cutoff = datetime.fromisoformat(knowledge_cutoff_at)
        if cutoff.utcoffset() is None:
            return None
        path = SideAgentStore(root=market_context_read_dir()).result_path(MARKET_AGENT, day)
        with path.open('rb') as handle:
            # The runner stamps completed_at at invocation, prior to publishing the result.
            saved = datetime.fromtimestamp(os.fstat(handle.fileno()).st_mtime, UTC)
            deadline = min(cutoff, CALENDAR.session_open(CALENDAR.next_session(day)))
            if saved >= deadline:
                return None
            raw = handle.read(_MAX_BYTES + 1)
        if len(raw) > _MAX_BYTES:
            return None
        record = json.loads(raw)
        invoked = datetime.fromisoformat(record['completed_at'])
        if (
            record['agent'] != MARKET_AGENT
            or record['unit'] != day
            or record['market_date'] != day
            or record['advisory_only'] is not True
            or not re.fullmatch('[0-9a-f]{64}', record['payload_sha256'])
            or invoked.utcoffset() is None
            or not CALENDAR.session_close(day) <= invoked <= saved
        ):
            return None
        result = validate_market_context(record['output'], market_date=market_date)
        # Keep only closed vocabularies, dates and counts. Never relay analyst prose as instructions.
        return {
            'advisory_only': True,
            'payload_sha256': record['payload_sha256'],
            'invoked_at': invoked.astimezone(UTC).isoformat(),
            'saved_at': saved.isoformat(),
            **{key: result[key] for key in (
                'schema_version', 'market_date', 'regime', 'trend', 'volatility', 'posture_hint', 'confidence',
            )},
            'driver_counts': dict(Counter(item['direction'] for item in result['drivers'])),
            'event_risks': [
                {'date': date.fromisoformat(item['date']).isoformat() if item['date'] else None,
                 'importance': item['importance']}
                for item in result['event_risks']
            ],
            'data_gap_count': len(result['data_gaps']),
        }
    except FileNotFoundError:
        return None
    except Exception as exc:  # noqa: BLE001 - optional analyst evidence cannot block normal dispatch.
        logger.warning('Market analyst evidence unavailable for %s: %s', market_date, type(exc).__name__)
        return None


def market_analyst_guidance(role: str, items: Sequence[dict[str, Any]]) -> str:
    if role not in DECISION_SUPPORT_AGENT_NAMES or not any(
        isinstance(item.get('signal_decider_policy'), dict)
        and item['signal_decider_policy'].get('market_analyst')
        for item in items
    ):
        return ''
    horizon = (
        'Check 1-3 session price/volume confirmation and cite conflicts in tactical_risks.'
        if role == SHORT_TERM_DECIDER_AGENT_NAME
        else 'Check whether market support can persist over the holding period and cite conflicts in decision_risks.'
    )
    return (
        'signal_decider_policy.market_analyst is advisory only. '
        f'{horizon} Count overlaps once. Absence is neutral. Never override market_regime_context or risk controls.\n'
    )


def without_market_analyst(item: dict) -> dict:
    policy = item.get('signal_decider_policy')
    if not isinstance(policy, dict) or 'market_analyst' not in policy:
        return item
    return {**item, 'signal_decider_policy': {k: v for k, v in policy.items() if k != 'market_analyst'}}
