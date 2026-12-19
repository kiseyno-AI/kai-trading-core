"""Fresh, singleton KRX role feedback for the daily feedback orchestrator."""

import hashlib
import json
import threading
from datetime import UTC, date, datetime

from app.agent_cli import runner
from app.agent_cli.shadow import digest, profile
from app.agent_context import codex_contract
from app.agent_context.logging import make_attempt_id
from app.agent_context.model_identity import (
    DECIDER_ROLES,
    build_observed_model_identity,
    expected_decider_model,
)
from app.agent_context.orchestrator_helpers import correlate_decoded_batch_response
from app.agent_context.roles import DEFAULT_AGENT_NAMES
from app.core.settings import settings


def dispatch_market_summary(*, role: str, market_date: date, payload: dict) -> dict:
    """The EOD run has one market-level response, separate from symbol batches."""
    from app.agent_cli.contracts import build_market_prompt
    from app.agent_context.orchestrator import AgentDispatchTerminalError
    from app.agent_context.response_contract import normalize_agent_response

    try:
        body = build_market_prompt(role, market_date, payload)
        instructions, options = profile(role)
        prompt = instructions + '\n\n' + body
        # Batch schemas require a symbol and cannot apply here.
        budget = min(float(settings.openclaw_agent_batch_timeout_seconds or 300), 300)
        timeout = min(options['timeout_seconds'], max(1, int(budget) - 5))
        args = {'timeout': timeout, 'effort': options['reasoning_effort']}
        if role in codex_contract.VERIFIED_ROLES:
            before = codex_contract.snapshot(role, instructions, options)
            model = runner.ANALYST_MODEL
            output, usage, _ = runner.execute_observed(
                prompt, expected_model=model, binary=settings.krx_codex_decider_binary, **args,
            )
            runtime = codex_contract.verify(before, codex_contract.snapshot(role, instructions, options))
        else:
            model = 'codex-cli/default'
            output, usage = runner.execute(prompt, **args)
            runtime = {'provider': 'codex_cli', 'role': role, 'profile_sha256': digest([instructions, options])}
        if (output.get('role') != role or output.get('agent_name', role) != role
                or output.get('market_date') != market_date.isoformat()
                or {'items', 'symbol', 'batch'}.intersection(output)):
            raise ValueError
        text = json.dumps(output, ensure_ascii=False, allow_nan=False)
    except runner.AgentError as exc:
        retry = str(exc) in {'codex_timeout', 'codex_turn_failed', 'codex_invalid_output'}
        raise AgentDispatchTerminalError(str(exc), details={'retryable': retry}) from None
    except (OSError, TypeError, KeyError, ValueError):
        raise AgentDispatchTerminalError('codex_invalid_market_summary') from None
    return {
        'response': {'model': model, 'usage': usage},
        'output_text': text,
        'normalized_feedback': normalize_agent_response(
            role=role, market_date=market_date, agent_name=role, output_text=text, raw_response=output,
        ),
        'request_provenance': {
            'runtime_contract': runtime, 'prompt_sha256': 'sha256:' + hashlib.sha256(prompt.encode()).hexdigest(),
            'prompt_chars': len(prompt),
        },
    }


class DailyCodex:
    """One instance per parent and role. Leave completed rows, retries and persistence to Core."""

    def __init__(self, role: str) -> None:
        if role not in DEFAULT_AGENT_NAMES:
            raise ValueError('invalid daily Codex role')
        self.role = role
        self._contract: dict | None = None
        self._lock = threading.Lock()
        self._stop_reason: str | None = None
        self._failures = 0

    def parallelism(self, default: int) -> int:
        if self.role in DECIDER_ROLES and settings.krx_codex_decider_parallel_subtasks is not None:
            return settings.krx_codex_decider_parallel_subtasks
        return min(3, default)

    def dispatch_batch(self, *, spec, market_date: date, batch_items: list[dict]) -> dict:
        from app.agent_cli.contracts import build_prompt, validate_output
        from app.agent_context.orchestrator import (
            AgentDispatchRetryableError,
            AgentDispatchTerminalError,
        )

        if spec.role != self.role or spec.agent_name != self.role or len(batch_items) != 1:
            raise AgentDispatchTerminalError('invalid_codex_scope')
        item = batch_items[0]
        symbol = item['symbol']
        dispatch_id = item['dispatch_id']
        diagnostics: dict[str, str | None] = {'provider': 'codex_cli', 'failure_kind': 'dispatch_failed'}
        try:
            instructions, options = profile(self.role)
            before = (
                codex_contract.snapshot(self.role, instructions, options)
                if self.role in codex_contract.VERIFIED_ROLES else None
            )
            prompt = instructions + '\n\n' + build_prompt(self.role, market_date, symbol, item)
        except (KeyError, OSError, TypeError, ValueError):
            raise AgentDispatchTerminalError('codex_invalid_input_or_profile', details=diagnostics) from None

        with self._lock:
            if self._stop_reason:
                raise AgentDispatchTerminalError('codex_dispatch_skipped', details={
                    'provider': 'codex_cli', 'failure_kind': 'dispatch_skipped',
                    'stop_reason': self._stop_reason, 'retryable': False,
                })
            if self._contract is not None and self._contract != before:
                raise AgentDispatchTerminalError('codex_contract_changed', details=diagnostics)
            self._contract = before
        attempt_id = make_attempt_id(dispatch_id=dispatch_id, attempt=1)
        diagnostics['attempt_id'] = attempt_id
        started = datetime.now(UTC)
        budget = min(float(settings.openclaw_agent_batch_timeout_seconds or 300), 300)
        timeout = min(options['timeout_seconds'], max(1, int(budget) - 5))
        identity = None
        runtime = {'provider': 'codex_cli', 'role': self.role, 'profile_sha256': digest([instructions, options])}
        model = 'codex-cli/default'
        try:
            if before is None:
                output, usage = runner.execute(
                    prompt, timeout=timeout, effort=options['reasoning_effort'], schema=options.get('schema'),
                )
            else:
                expected = (
                    expected_decider_model(self.role, settings_obj=settings)
                    if self.role in DECIDER_ROLES else runner.ANALYST_MODEL
                )
                if not expected:
                    raise runner.AgentError('codex_expected_model_invalid')
                output, usage, observation = runner.execute_observed(
                    prompt, expected_model=expected, binary=settings.krx_codex_decider_binary,
                    timeout=timeout, effort=options['reasoning_effort'], schema=options.get('schema'),
                )
                if self.role in DECIDER_ROLES:
                    identity = build_observed_model_identity(
                        role=self.role, expected_model=expected, actual_provider=observation['provider'],
                        actual_model=observation['model'], actual_source_fingerprint=observation['fingerprint'],
                        actual_identity_source='codex_cli_completed_session',
                    )
                    if not identity or identity['actual_model_ref'] != expected:
                        raise runner.AgentError('codex_model_identity_mismatch')
                model = expected
                try:
                    runtime = codex_contract.verify(before, codex_contract.snapshot(self.role, instructions, options))
                    runtime['reasoning_effort'] = options['reasoning_effort']
                except ValueError:
                    raise runner.AgentError('codex_contract_changed') from None
            validate_output(self.role, market_date, symbol, output)
        except (runner.AgentError, ValueError, OSError) as exc:
            code = (str(exc) if isinstance(exc, runner.AgentError) else
                    'codex_storage_failed' if isinstance(exc, OSError) else 'codex_invalid_contract')
            retry = code in {'codex_invalid_output', 'codex_invalid_contract', 'codex_timeout', 'codex_turn_failed'}
            if isinstance(exc, runner.InvalidOutput):
                diagnostics['output_failure'] = exc.reason
                # A completed EOD turn with malformed JSON is local to this symbol.
                # Leave it to the parent's bounded retry cycle, even after adjacent bad answers.
                if self.role == 'eod-summarizer' and exc.reason in {'answer_json', 'answer_empty', 'answer_oversize'}:
                    raise AgentDispatchRetryableError(code, details={**diagnostics, 'retryable': True}) from None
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
        return {
            'decoded': decoded, 'response_correlation': correlation,
            'attempt': 1, 'attempt_id': attempt_id, 'dispatch_id': dispatch_id,
            'request_run_id': item['request_run_id'], 'market_date': market_date.isoformat(),
            'slot': item.get('session_slot'), 'batch_symbols': [symbol], 'session_reuse_mode': 'ephemeral',
            'started_at': started.isoformat(), 'completed_at': datetime.now(UTC).isoformat(),
            'model_identity': identity,
            'response': {'model': model, 'usage': usage},
            'request_provenance': {
                'prompt_sha256': 'sha256:' + hashlib.sha256(prompt.encode()).hexdigest(),
                'prompt_chars': len(prompt),
                'runtime_contract': runtime, 'model_identity': identity,
            },
        }
