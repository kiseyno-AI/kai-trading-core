"""Fresh, singleton KRX technical summaries for the daily feedback orchestrator."""

import hashlib
import threading
from datetime import UTC, date, datetime

from app.agent_cli import runner
from app.agent_cli.shadow import digest, profile
from app.agent_context.logging import make_attempt_id
from app.agent_context.orchestrator_helpers import correlate_decoded_batch_response
from app.core.settings import settings

ROLE = 'technical-summarizer'


class DailyTechnicalCodex:
    """One instance per parent. Leave completed rows, retries and persistence to Core."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._stop_reason: str | None = None
        self._failures = 0

    def dispatch_batch(self, *, spec, market_date: date, batch_items: list[dict]) -> dict:
        from app.agent_cli.contracts import build_prompt, validate_output
        from app.agent_context.orchestrator import (
            AgentDispatchRetryableError,
            AgentDispatchTerminalError,
        )

        if spec.role != ROLE or spec.agent_name != ROLE or len(batch_items) != 1:
            raise AgentDispatchTerminalError('invalid_codex_scope')
        item = batch_items[0]
        symbol = item['symbol']
        dispatch_id = item['dispatch_id']
        diagnostics: dict[str, str | None] = {'provider': 'codex_cli', 'failure_kind': 'dispatch_failed'}
        try:
            instructions, options = profile(ROLE)
            prompt = instructions + '\n\n' + build_prompt(ROLE, market_date, symbol, item)
        except (KeyError, OSError, TypeError, ValueError):
            raise AgentDispatchTerminalError('codex_invalid_input_or_profile', details=diagnostics) from None

        with self._lock:
            if self._stop_reason:
                raise AgentDispatchTerminalError('codex_dispatch_skipped', details={
                    'provider': 'codex_cli', 'failure_kind': 'dispatch_skipped',
                    'stop_reason': self._stop_reason, 'retryable': False,
                })
        attempt_id = make_attempt_id(dispatch_id=dispatch_id, attempt=1)
        diagnostics['attempt_id'] = attempt_id
        started = datetime.now(UTC)
        budget = min(float(settings.openclaw_agent_batch_timeout_seconds or 300), 300)
        try:
            output, usage = runner.execute(
                prompt, timeout=min(options['timeout_seconds'], max(1, int(budget) - 5)),
                effort=options['reasoning_effort'], schema=options['schema'],
            )
            validate_output(ROLE, market_date, symbol, output)
        except (runner.AgentError, ValueError, OSError) as exc:
            code = (str(exc) if isinstance(exc, runner.AgentError) else
                    'codex_storage_failed' if isinstance(exc, OSError) else 'codex_invalid_contract')
            retry = code in {'codex_invalid_output', 'codex_invalid_contract', 'codex_timeout', 'codex_turn_failed'}
            with self._lock:
                self._failures += 1
                if not retry or self._failures >= 3:
                    self._stop_reason = code
                    retry = False
            error = AgentDispatchRetryableError if retry else AgentDispatchTerminalError
            raise error(code, details={**diagnostics, 'retryable': retry}) from None

        decoded, correlation = correlate_decoded_batch_response(
            decoded=output, expected_symbols=[symbol], session_reuse_mode='ephemeral',
        )
        with self._lock:
            self._failures = 0
        # The CLI does not attest the underlying model. Preserve that distinction
        # and never create an OpenClaw session or trust a previous shadow answer.
        return {
            'decoded': decoded, 'response_correlation': correlation,
            'attempt': 1, 'attempt_id': attempt_id, 'dispatch_id': dispatch_id,
            'request_run_id': item['request_run_id'], 'market_date': market_date.isoformat(),
            'slot': item.get('session_slot'), 'batch_symbols': [symbol], 'session_reuse_mode': 'ephemeral',
            'started_at': started.isoformat(), 'completed_at': datetime.now(UTC).isoformat(),
            'response': {'model': 'codex-cli/default', 'usage': usage},
            'request_provenance': {
                'prompt_sha256': 'sha256:' + hashlib.sha256(prompt.encode()).hexdigest(),
                'prompt_chars': len(prompt),
                'runtime_contract': {
                    'provider': 'codex_cli', 'role': ROLE, 'profile_sha256': digest([instructions, options]),
                },
            },
        }
