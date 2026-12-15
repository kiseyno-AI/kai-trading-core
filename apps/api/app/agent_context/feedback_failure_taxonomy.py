from __future__ import annotations

import json
from dataclasses import dataclass
from enum import Enum
from typing import Any, Iterable, Mapping


class FeedbackFailureKind(str, Enum):
    FUNDAMENTAL_INPUT_FINGERPRINT_UNAVAILABLE = (
        'fundamental_input_fingerprint_unavailable'
    )
    DEPENDENCY_MISSING_UPSTREAM = 'dependency_missing_upstream'
    DEPENDENCY_UPSTREAM_CHANGED_DURING_DISPATCH = (
        'dependency_upstream_changed_during_dispatch'
    )
    CODEX_RATE_LIMITED = 'codex_rate_limited'
    CODEX_DISPATCH_SKIPPED = 'codex_dispatch_skipped'
    CODEX_DISPATCH_FAILED = 'codex_dispatch_failed'
    OPENCLAW_AUTH_MISSING = 'openclaw_auth_missing'
    OPENCLAW_AUTH_REJECTED = 'openclaw_auth_rejected'
    OPENCLAW_PROVIDER_RATE_LIMITED = 'openclaw_provider_rate_limited'
    OPENCLAW_TRANSPORT_TIMEOUT = 'openclaw_transport_timeout'
    OPENCLAW_TRANSPORT_ERROR = 'openclaw_transport_error'
    OPENCLAW_PLUGIN_STATE_CAPACITY_EXHAUSTED = (
        'openclaw_plugin_state_capacity_exhausted'
    )
    OPENCLAW_STORAGE_ADMISSION_BLOCKED = 'openclaw_storage_admission_blocked'
    OPENCLAW_RESPONSE_INVALID_JSON = 'openclaw_response_invalid_json'
    OPENCLAW_ASSISTANT_NON_JSON = 'openclaw_assistant_non_json'
    OPENCLAW_RESPONSE_CONTRACT = 'openclaw_response_contract'
    DISPATCH_INCOMPLETE = 'dispatch_incomplete'
    DISPATCH_FAILED = 'dispatch_failed'


class FeedbackFailureStatus(str, Enum):
    FUNDAMENTAL_INPUT_FINGERPRINT_UNAVAILABLE = (
        'dependency/fundamental-input-fingerprint-unavailable'
    )
    DEPENDENCY_MISSING_UPSTREAM = 'dependency/missing-upstream'
    DEPENDENCY_UPSTREAM_CHANGED_DURING_DISPATCH = (
        'dependency/upstream-changed-during-dispatch'
    )
    AUTH_MISSING = 'auth/missing'
    AUTH_REJECTED = 'auth/rejected'
    PROVIDER_RATE_LIMIT = 'provider/rate-limit'
    TRANSPORT_TIMEOUT = 'transport/timeout'
    TRANSPORT_ERROR = 'transport/error'
    CAPACITY_EXHAUSTED = 'capacity/exhausted'
    STORAGE_ADMISSION_BLOCKED = 'capacity/storage-admission-blocked'
    RESPONSE_INVALID_JSON = 'response/invalid-json'
    RESPONSE_ASSISTANT_NON_JSON = 'response/assistant-non-json'
    RESPONSE_CONTRACT = 'response/contract'
    DISPATCH_INCOMPLETE = 'dispatch/incomplete'
    DISPATCH_SKIPPED = 'dispatch/skipped'
    DISPATCH_ERROR = 'dispatch/error'


@dataclass(frozen=True)
class FeedbackFailureClassification:
    failure_kind: str
    failure_status: str
    failure_category: str
    reason: str

    def as_payload(self) -> dict[str, str]:
        return {
            'failure_kind': self.failure_kind,
            'failure_status': self.failure_status,
            'failure_category': self.failure_category,
            'reason': self.reason,
        }


def _string_values(*values: Any) -> Iterable[str]:
    for value in values:
        if value is None:
            continue
        if isinstance(value, str):
            if value.strip():
                yield value.strip()
            continue
        if isinstance(value, Mapping):
            for key in (
                'failure_kind',
                'raw_failure_kind',
                'failure_status',
                'failure_category',
                'failure_class',
                'failure_mode',
                'error',
                'error_message',
                'exception_type',
                'dependency_status',
                'status',
            ):
                nested = value.get(key)
                if isinstance(nested, str) and nested.strip():
                    yield nested.strip()
            nested_context = value.get('dispatch_diagnostics') or value.get('failure_classification')
            if isinstance(nested_context, Mapping):
                yield from _string_values(nested_context)
            continue
        text = str(value).strip()
        if text:
            yield text


def _coerce_status_code(value: Any) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        value = value.strip()
        if value.isdigit():
            return int(value)
    return None


def _status_code_values(*values: Any) -> Iterable[int]:
    for value in values:
        if not isinstance(value, Mapping):
            continue
        for key in ('response_status_code', 'status_code', 'http_status', 'http_status_code'):
            status_code = _coerce_status_code(value.get(key))
            if status_code is not None:
                yield status_code
        nested_context = value.get('dispatch_diagnostics') or value.get('failure_classification')
        if isinstance(nested_context, Mapping):
            yield from _status_code_values(nested_context)


def is_gateway_authority_reload(status_code: int | None, text: str | None) -> bool:
    if status_code != 403:
        return False
    message = str(text or '').strip()
    try:
        payload = json.loads(message)
    except ValueError:
        pass
    else:
        error = payload.get('error') if isinstance(payload, dict) else None
        message = str(error.get('message') or '') if isinstance(error, dict) else ''
    return message in {
        'Gateway requester authority changed',
        'ToolAuthorizationError: Gateway requester authority changed',
    }


def classify_feedback_failure(
    *,
    failure_kind: str | None,
    summary: Mapping[str, Any] | None = None,
    context: Mapping[str, Any] | None = None,
    error: str | None = None,
    exception_type: str | None = None,
) -> FeedbackFailureClassification:
    texts = list(_string_values(failure_kind, summary, context, error, exception_type))
    haystack = ' '.join(texts).lower()
    context_payload = context if isinstance(context, Mapping) else {}
    summary_payload = summary if isinstance(summary, Mapping) else {}
    status_codes = set(_status_code_values(summary_payload, context_payload))

    # Grouped reads only have the stored kind. New CLI failures share the
    # generic dispatch kind until the provider is identified here.
    diagnostics = context_payload.get('dispatch_diagnostics')
    if isinstance(diagnostics, Mapping) and diagnostics.get('provider') == 'codex_cli':
        if failure_kind == 'dispatch_skipped':
            failure_kind = FeedbackFailureKind.CODEX_DISPATCH_SKIPPED.value
        elif failure_kind == FeedbackFailureKind.DISPATCH_FAILED.value:
            failure_kind = (
                FeedbackFailureKind.CODEX_RATE_LIMITED.value
                if 'codex_rate_limited' in haystack
                else FeedbackFailureKind.CODEX_DISPATCH_FAILED.value
            )
    if failure_kind == FeedbackFailureKind.CODEX_DISPATCH_SKIPPED.value:
        return FeedbackFailureClassification(
            failure_kind=FeedbackFailureKind.CODEX_DISPATCH_SKIPPED.value,
            failure_status=FeedbackFailureStatus.DISPATCH_SKIPPED.value,
            failure_category='dispatch',
            reason='Codex CLI dispatch was skipped after an earlier failure',
        )
    if failure_kind == FeedbackFailureKind.CODEX_RATE_LIMITED.value:
        return FeedbackFailureClassification(
            failure_kind=FeedbackFailureKind.CODEX_RATE_LIMITED.value,
            failure_status=FeedbackFailureStatus.PROVIDER_RATE_LIMIT.value,
            failure_category='provider',
            reason='Codex CLI rate limit prevented feedback dispatch',
        )
    if failure_kind == FeedbackFailureKind.CODEX_DISPATCH_FAILED.value:
        return FeedbackFailureClassification(
            failure_kind=FeedbackFailureKind.CODEX_DISPATCH_FAILED.value,
            failure_status=FeedbackFailureStatus.DISPATCH_ERROR.value,
            failure_category='dispatch',
            reason='Codex CLI feedback dispatch failed',
        )

    if 'openclaw_storage_admission_blocked' in haystack:
        return FeedbackFailureClassification(
            failure_kind=FeedbackFailureKind.OPENCLAW_STORAGE_ADMISSION_BLOCKED.value,
            failure_status=FeedbackFailureStatus.STORAGE_ADMISSION_BLOCKED.value,
            failure_category='capacity',
            reason='OpenClaw state filesystem free space is below the dispatch admission minimum',
        )

    if (
        'openclaw_plugin_state_capacity_exhausted' in haystack
        or (
            'app-server-thread-bindings' in haystack
            and 'row limit' in haystack
        )
    ):
        return FeedbackFailureClassification(
            failure_kind=(
                FeedbackFailureKind.OPENCLAW_PLUGIN_STATE_CAPACITY_EXHAUSTED.value
            ),
            failure_status=FeedbackFailureStatus.CAPACITY_EXHAUSTED.value,
            failure_category='capacity',
            reason='OpenClaw Codex app-server binding state reached its row limit',
        )

    if (
        'fundamental_input_fingerprint_unavailable' in haystack
        or failure_kind
        == FeedbackFailureKind.FUNDAMENTAL_INPUT_FINGERPRINT_UNAVAILABLE.value
        or failure_kind
        == FeedbackFailureStatus.FUNDAMENTAL_INPUT_FINGERPRINT_UNAVAILABLE.value
    ):
        return FeedbackFailureClassification(
            failure_kind=(
                FeedbackFailureKind.FUNDAMENTAL_INPUT_FINGERPRINT_UNAVAILABLE.value
            ),
            failure_status=(
                FeedbackFailureStatus.FUNDAMENTAL_INPUT_FINGERPRINT_UNAVAILABLE.value
            ),
            failure_category='dependency',
            reason='fundamental input fingerprint could not be computed for durable reuse',
        )

    if (
        'dependency_upstream_changed_during_dispatch' in haystack
        or failure_kind
        == FeedbackFailureKind.DEPENDENCY_UPSTREAM_CHANGED_DURING_DISPATCH.value
        or failure_kind
        == FeedbackFailureStatus.DEPENDENCY_UPSTREAM_CHANGED_DURING_DISPATCH.value
    ):
        return FeedbackFailureClassification(
            failure_kind=(
                FeedbackFailureKind.DEPENDENCY_UPSTREAM_CHANGED_DURING_DISPATCH.value
            ),
            failure_status=(
                FeedbackFailureStatus.DEPENDENCY_UPSTREAM_CHANGED_DURING_DISPATCH.value
            ),
            failure_category='dependency',
            reason=(
                'decision inputs changed while the decider response was in flight'
            ),
        )

    missing_roles = context_payload.get('missing_roles')
    if (
        'dependency_missing_upstream' in haystack
        or failure_kind == FeedbackFailureKind.DEPENDENCY_MISSING_UPSTREAM.value
        or failure_kind == FeedbackFailureStatus.DEPENDENCY_MISSING_UPSTREAM.value
        or 'missing_decider_upstream_summaries' in haystack
        or 'blocked_missing_upstream_summaries' in haystack
        or (isinstance(missing_roles, list) and missing_roles)
    ):
        return FeedbackFailureClassification(
            failure_kind=FeedbackFailureKind.DEPENDENCY_MISSING_UPSTREAM.value,
            failure_status=FeedbackFailureStatus.DEPENDENCY_MISSING_UPSTREAM.value,
            failure_category='dependency',
            reason='missing upstream summarizer feedback required by decider role',
        )

    if (
        'openclaw_auth_missing' in haystack
        or 'openclaw_gateway_token is not configured' in haystack
        or 'openclaw_gateway_token missing' in haystack
        or 'gateway token is not configured' in haystack
    ):
        return FeedbackFailureClassification(
            failure_kind=FeedbackFailureKind.OPENCLAW_AUTH_MISSING.value,
            failure_status=FeedbackFailureStatus.AUTH_MISSING.value,
            failure_category='auth',
            reason='OpenClaw gateway token is not configured locally',
        )

    reload_diagnostics = [summary_payload, context_payload]
    reload_diagnostics.extend(
        nested for payload in tuple(reload_diagnostics)
        if isinstance(nested := payload.get('dispatch_diagnostics'), Mapping)
    )
    if 403 in status_codes and any(
        payload.get('failure_mode') == 'gateway_requester_authority_changed'
        and any(is_gateway_authority_reload(403, payload.get(field))
                for field in ('response_text_excerpt', 'error_message', 'error'))
        for payload in reload_diagnostics
    ):
        return FeedbackFailureClassification(
            failure_kind=FeedbackFailureKind.OPENCLAW_TRANSPORT_ERROR.value,
            failure_status=FeedbackFailureStatus.TRANSPORT_ERROR.value,
            failure_category='transport',
            reason='OpenClaw gateway requester authority changed during an in-flight reload',
        )

    if (
        'openclaw_auth_rejected' in haystack
        or 'unauthorized' in haystack
        or 'forbidden' in haystack
        or 401 in status_codes
        or 403 in status_codes
    ):
        return FeedbackFailureClassification(
            failure_kind=FeedbackFailureKind.OPENCLAW_AUTH_REJECTED.value,
            failure_status=FeedbackFailureStatus.AUTH_REJECTED.value,
            failure_category='auth',
            reason='OpenClaw gateway rejected the configured bearer token',
        )

    if (
        'openclaw_provider_rate_limited' in haystack
        or 'provider/rate-limit' in haystack
        or 'rate_limit' in haystack
        or 'rate limit' in haystack
        or 'too many requests' in haystack
        or 429 in status_codes
    ):
        return FeedbackFailureClassification(
            failure_kind=FeedbackFailureKind.OPENCLAW_PROVIDER_RATE_LIMITED.value,
            failure_status=FeedbackFailureStatus.PROVIDER_RATE_LIMIT.value,
            failure_category='provider',
            reason='OpenClaw provider rate limit prevented feedback dispatch',
        )

    if 'dispatch_incomplete' in haystack or 'terminal feedback missing' in haystack:
        return FeedbackFailureClassification(
            failure_kind=FeedbackFailureKind.DISPATCH_INCOMPLETE.value,
            failure_status=FeedbackFailureStatus.DISPATCH_INCOMPLETE.value,
            failure_category='dispatch',
            reason='dispatch completed without terminal feedback or failure for the requested symbol',
        )

    if (
        'openclaw_transport_timeout' in haystack
        or 'readtimeout' in haystack
        or 'connecttimeout' in haystack
        or 'writetimeout' in haystack
        or 'pooltimeout' in haystack
        or 'timeoutexception' in haystack
        or 'timed out' in haystack
        or 408 in status_codes
    ):
        return FeedbackFailureClassification(
            failure_kind=FeedbackFailureKind.OPENCLAW_TRANSPORT_TIMEOUT.value,
            failure_status=FeedbackFailureStatus.TRANSPORT_TIMEOUT.value,
            failure_category='transport',
            reason='OpenClaw HTTP request timed out before a usable response was received',
        )

    if (
        'connecterror' in haystack
        or 'networkerror' in haystack
        or 'proxyerror' in haystack
        or 'remoteprotocolerror' in haystack
        or 'connection refused' in haystack
        or 'connection reset' in haystack
        or 'connection aborted' in haystack
        or 'server disconnected' in haystack
        or 'all connection attempts failed' in haystack
        or 'name or service not known' in haystack
        or 'temporary failure in name resolution' in haystack
        or 'nodename nor servname provided' in haystack
        or 'no route to host' in haystack
        or 'network is unreachable' in haystack
        or 'errno 61' in haystack
        or 'errno 111' in haystack
    ):
        return FeedbackFailureClassification(
            failure_kind=FeedbackFailureKind.OPENCLAW_TRANSPORT_ERROR.value,
            failure_status=FeedbackFailureStatus.TRANSPORT_ERROR.value,
            failure_category='transport',
            reason='OpenClaw gateway connection failed before feedback could be stored',
        )

    if (
        'jsondecodeerror' in haystack
        or 'response_invalid_json' in haystack
        or 'invalid_json_response' in haystack
        or 'openclaw_response_invalid_json' in haystack
        or summary_payload.get('response_json_decode_error') is True
    ):
        return FeedbackFailureClassification(
            failure_kind=FeedbackFailureKind.OPENCLAW_RESPONSE_INVALID_JSON.value,
            failure_status=FeedbackFailureStatus.RESPONSE_INVALID_JSON.value,
            failure_category='response',
            reason='OpenClaw gateway returned a non-JSON or invalid JSON HTTP response',
        )

    if (
        'assistant_non_json' in haystack
        or 'session_history_assistant_non_json_after_marker' in haystack
        or 'trajectory_assistant_non_json' in haystack
        or 'json_object_not_found' in haystack
        or 'json_decode_error' in haystack
        or failure_kind == 'invalid_json'
    ):
        return FeedbackFailureClassification(
            failure_kind=FeedbackFailureKind.OPENCLAW_ASSISTANT_NON_JSON.value,
            failure_status=FeedbackFailureStatus.RESPONSE_ASSISTANT_NON_JSON.value,
            failure_category='response',
            reason='OpenClaw assistant output did not satisfy the JSON-only feedback contract',
        )

    if (
        'openclaw_response_contract' in haystack
        or 'batch_response_missing_items' in haystack
        or 'batch_response_attribution_mismatch' in haystack
        or 'missing_batch_feedback' in haystack
    ):
        return FeedbackFailureClassification(
            failure_kind=FeedbackFailureKind.OPENCLAW_RESPONSE_CONTRACT.value,
            failure_status=FeedbackFailureStatus.RESPONSE_CONTRACT.value,
            failure_category='response',
            reason='OpenClaw response JSON did not map cleanly to the requested symbol batch',
        )

    if 'http' in haystack or 'network' in haystack or 'transport' in haystack:
        return FeedbackFailureClassification(
            failure_kind=FeedbackFailureKind.OPENCLAW_TRANSPORT_ERROR.value,
            failure_status=FeedbackFailureStatus.TRANSPORT_ERROR.value,
            failure_category='transport',
            reason='OpenClaw HTTP transport failed before feedback could be stored',
        )

    return FeedbackFailureClassification(
        failure_kind=FeedbackFailureKind.DISPATCH_FAILED.value,
        failure_status=FeedbackFailureStatus.DISPATCH_ERROR.value,
        failure_category='dispatch',
        reason='agent feedback dispatch failed without a more specific classifier',
    )


def build_failure_groups(failures: Iterable[Mapping[str, Any]]) -> dict[str, dict[str, Any]]:
    groups: dict[str, dict[str, Any]] = {}
    for failure in failures:
        summary = failure.get('summary') if isinstance(failure.get('summary'), Mapping) else failure.get('summary_payload')
        context = failure.get('context') if isinstance(failure.get('context'), Mapping) else failure.get('context_payload')
        classification_payload = None
        if isinstance(summary, Mapping):
            classification_payload = summary.get('failure_classification')
        classification = (
            FeedbackFailureClassification(
                failure_kind=str(classification_payload.get('failure_kind')),
                failure_status=str(classification_payload.get('failure_status')),
                failure_category=str(classification_payload.get('failure_category')),
                reason=str(classification_payload.get('reason') or ''),
            )
            if isinstance(classification_payload, Mapping)
            and classification_payload.get('failure_kind')
            and classification_payload.get('failure_status')
            and classification_payload.get('failure_category')
            else classify_feedback_failure(
                failure_kind=str(failure.get('failure_kind') or ''),
                summary=summary if isinstance(summary, Mapping) else None,
                context=context if isinstance(context, Mapping) else None,
                error=str(failure.get('error') or '') or None,
                exception_type=str(failure.get('exception_type') or '') or None,
            )
        )
        status = classification.failure_status
        group = groups.setdefault(
            status,
            {
                'failure_status': status,
                'failure_category': classification.failure_category,
                'count': 0,
                'retryable_count': 0,
                'agents': {},
                'symbols_sample': [],
                'failure_kinds': [],
            },
        )
        group['count'] += 1
        if bool(failure.get('retryable', True)):
            group['retryable_count'] += 1
        agent_name = str(failure.get('agent_name') or failure.get('role') or '').strip()
        if agent_name:
            group['agents'][agent_name] = int(group['agents'].get(agent_name, 0)) + 1
        symbol = str(failure.get('symbol') or '').strip()
        if symbol and symbol not in group['symbols_sample'] and len(group['symbols_sample']) < 10:
            group['symbols_sample'].append(symbol)
        kind = str(failure.get('failure_kind') or classification.failure_kind).strip()
        if kind and kind not in group['failure_kinds']:
            group['failure_kinds'].append(kind)

    for group in groups.values():
        group['agents'] = dict(sorted(group['agents'].items()))
        group['failure_kinds'] = sorted(group['failure_kinds'])
    return dict(sorted(groups.items()))
