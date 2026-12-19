# GET /trading/orders/next-open-execution and POST /trading/orders/next-open-execution/run-if-due

## Summary
Core-managed v4 KRX entry uses one current scoped Core market-admission
decision. Its existing internal authority observation adds optional
`market_evidence[].breadth_fingerprint`, binding the market, UTC source time and
exact conservative up/down/flat/universe counts. Matching current evidence
releases a market block without a fixed recovery wait; a newer observation or
same-time count correction requires a new matching Core decision. Deploy the
compatible Exec receiver before the Core emitter. Read-only Core request paths
and their authentication remain unchanged. See
[the market-authority contract](../../../../../docs/KRX_BUY_MARKET_AUTHORITY.md).

Core-sized BUY policies now reserve one shared account-wide downside budget,
including current net holdings, pending BUYs and all simultaneous conditional
rights. The effective Core/Exec risk fraction is at most 1.5%; fee reserves and
residual redistribution remain within all existing symbol/liquidity/absolute
limits. Inspect `submission.core_quantity_sizing.policy.sizing_inputs` for
`portfolio_risk_budget_krw`, `portfolio_held_risk_krw`,
`portfolio_outside_commitment_risk_krw`, `available_portfolio_risk_krw` and
`refresh_reason`. Missing Exec risk proof permits no new BUY authority and
retries independently; it does not stop the daily pipeline or protective SELLs.
Cached fill/cancel changes admit quantity refreshes after a 300-second debounce,
without rerunning agents or adding per-tick provider calls. See
[quantity planning](../../../../../docs/CORE_QUANTITY_SIZING.md).

Inspect or dispatch the persisted next-open plan derived from the latest previous-trading-day decision snapshots. The planner includes classic `signal-decider` candidates plus `short-term-decider` tactical rows and stores their validation results with explicit decider identity. Core-local mode is compatibility/inspection only for these buys because it cannot re-price full execution cost at the broker boundary. When `SIGNAL_DECIDER_EXEC_INTEGRATION_MODE=dispatch`, the POST hook translates buy-eligible rows and monitor-only watcher rows into normalized v4 Exec items and delegates final sizing/execution authority to `kai-trading-exec`.

`watch_for_trigger` rows are monitor-only, not immediate buy candidates. They return `generic_action="monitor_candidate"`, `eligibility_status="monitor_candidate"`, and `execution_status="awaiting_trigger"` while Exec watches their trigger/chase conditions. The summary separates these rows from buy eligibility: `buy_eligible_count` aliases `eligible_count`, `monitor_candidate_count` counts monitor-only rows, `awaiting_trigger_count` counts rows still waiting for their trigger, and `ready_count` is `eligible_count + monitor_candidate_count`. Consumers must not interpret `monitor_candidate_count` or `ready_count` as an immediately executable buy count.

Each decider owns its decision and prices. A `REJECT` or `AVOID_CHASE` creates no buy handoff for its lane. If both lanes qualify on the same account and symbol, Exec can submit two separately identified buys, each at its own price conditions and within the shared account and symbol exposure limits. Specialist disagreement remains in `validation.warnings`. The compatibility field `safety_rails.block_on_specialist_disagreement` always reports `false`.

Plan items expose `model_confidence_score_10`, `entry_score_10`, and
`entry_selection` (`entry_selection_v1`). Valid trigger-WAITs from
2026-12-18 use individual model confidence as the live entry score.
`entry_selection.status=scored` includes diagnostic `pattern_matched` and
`shadow_score_10`. Neither changes the live floor. Missing or invalid evidence
gives `unavailable` and no score. Source dates 2026-12-04 through 2026-12-17
retain historical pattern scores and the `not_matched` exclusion.
The model score, snapshot, prices and source-generation v1 remain
unchanged, and every account/risk/cost/quantity/execution-time guard still
applies. Outside this policy, `model_only` preserves the existing score path.
See [entry-selection policy, evidence and refresh scope](../../../../../docs/ENTRY_PATTERN_PLANNING.md).

For a matched signal-WAIT on this Exec path, a missing model
`expected_return_pct` can use the original validated chase-to-target gross
upside as a performance-gate input. The reported model value stays null.
Positive reported returns remain capped by validated price economics; explicit
zero, negative and nonfinite values remain blocking. Ordinary BUYs and
pre-activation decisions are unchanged. Canonical closed-market cost absence
remains `pending_live_cost_confirmation`, subject to Exec's existing final
full-cost check at the broker boundary. For trigger 1610, chase 1620, target
1750 and stop 1576, the response includes this economics fragment:

```json
{
  "validation": {
    "performance_gate": {
      "expected_return_economics": {
        "status": "pending_live_cost_confirmation",
        "return_input_basis": "trigger_contract_gross_upside",
        "reference_price_basis": "validated_trigger_chase_limit",
        "reported_expected_return_pct": null,
        "reference_price": "1620",
        "derived_gross_return_pct": "8.024691",
        "effective_expected_return_pct": "8.024691",
        "gross_reward_risk_ratio": "2.9545"
      }
    }
  }
}
```

The bounded 2026-12-07 refresh binds the actual latest completed feedback
parent's native proof (`7000d8…`, reusing the `699c7…` cohort), verifies admission
of all 160 immutable decisions before writing, and refreshes only plan
postprocessing. It does not rerun models or edit durable source lineage.

The daily EOD pipeline refreshes this persisted plan immediately after the decision-support decider stage completes. PREOPEN refresh remains as an idempotent safety net, but operators no longer need to wait until the next morning for buy snapshots to become inspectable execution-plan rows.

When PREOPEN validation finds that a candidate was generated against an older
weekly-learning policy, Core invokes the no-order weekly-policy rebind
coordinator before refreshing the plan. The coordinator preserves the exact
completed source-summary proof and the prior decider role scopes, selects the
artifact effective for the target trade date, and regenerates only
`short-term-decider` and `signal-decider`. It works for Friday-to-Monday and
midweek Wednesday-to-Thursday transitions. If the source and target are not
adjacent KRX trading sessions, the artifact identity changes, the authoritative
scope cannot be proved, the current KRX session is open, or the bound run is
partial, the refresh remains fail-closed and no order or Exec endpoint is
called.

New dispatch-mode BUY candidates use Core-owned deterministic sizing by default (`CORE_QUANTITY_SIZING_ENABLED=true`, `quantity_policy.type=core_sized`). Core allocates current account cash by expected net reward, stop/volatility risk, confidence, liquidity and aggregate symbol exposure, then sends a cumulative whole-share BUY allowance. There is no fixed one-million-won allocation. The shared handoff serves both daily entry paths. Preopen/first-open checks and durable two-hour regular-session revisions update quantity only; trigger/chase/target/stop remain immutable and filled shares are retained. Inspect `submission.core_quantity_sizing` for inputs, immutable initial policy, last acknowledged policy, pending delivery and errors. See [Core quantity planning](../../../../../docs/CORE_QUANTITY_SIZING.md). Accepted legacy `exec_agent_sized` plans retain their original contract during rollout; Core-local previews do not grant execution authority.

Short-term validation now preserves the decider request's `pre_decider_enrichment_context` in both `validation.pre_decider_enrichment_context` and `validation.short_term.pre_decider_enrichment_context`. Operators can inspect the quote/orderbook snapshot status, raw-vs-estimated trading value provenance, investor/short-selling flow, and sector-peer context that were available before dispatch validation.

Short-term validation and traceability also preserve signal-decider alignment audit fields. Same-symbol `WAIT` conflicts are classified as `wait_conflict_block` or `wait_conflict_override`; the default live mode is report-only, while explicit `hard_block` enforces zero and `downsize_probe` caps Exec sizing with a deterministic `max_quantity`. Missing/stale context follows the same conservative action instead of being silently approved. The response exposes `final_enforcement_decision`, `requested_quantity`, `final_quantity`, and `alignment_signal_decider_decision_snapshot_id`.

Validation now also preserves `decision_input_quality_context` for both `signal-decider` and `short-term-decider` rows. This reusable quality-provenance envelope separates data quality, market/setup edge, execution feasibility, and final buy-quality judgment. Stale or fallback quote snapshots and missing raw source turnover appear as hard blocks or major discounts in the envelope; empty news remains neutral secondary context. The envelope is informational in core-local validation and is passed to exec for account-aware sizing/risk decisions in dispatch mode.

Validation and exec handoffs also preserve `market_regime_context` for buy-oriented rows. The payload is generated by core from PyKRX market breadth, sector/category peer context, market-relative strength, open-drive evidence when present, and macro FX context when available. It keeps backward-compatible `posture`, `recommended_exec_action`, and `recommended_sizing_multiplier` fields, and now also includes `market_regime` (`defensive`, `normal`, `aggressive_open`, or `trend_day`), `regime_confidence`, `regime_reasons`, `quantity_multiplier`, `entry_priority_boost`, `valid_until`, `sizing_window`, FX penalty metadata, and explicit safety guardrails. In dispatch mode it is copied to `risk_context.market_regime_context`, `risk_context.market_regime_sizing_policy`, and `risk_context.decider_handoff_context.decider_input_context.market_regime_context`; buy `quantity_policy` also carries capped multiplier aliases so `kai-trading-exec` can consume the hint without querying core.

`quantity_multiplier` is only a capped exec-side sizing hint. Exec must enforce the supplied window and must still respect kill switch, account drawdown, symbol caps, max notional caps, and stop-loss requirements. `aggressive_open` is bounded to the opening window (for example 09:00-09:20 KST); `trend_day` can support continuation/pullback entries after the open with a lower cap.

Before planning or exec dispatch proceeds, Core checks source-market-date PyKRX enrichment coverage for `sector_classification`, `investor_flow_symbol`, and `short_selling`. If any required category is missing or effectively zero coverage, classic `signal-decider` immediate next-open buys are blocked with `reason="pykrx_enrichment_preflight_blocked"`. `force=true` can override that enrichment preflight only; it cannot bypass the missing execution-time quote/cost gate or authorize a Core-local buy. Actionable `short-term-decider` watch rows are still materialized when candidate-level trigger/chase fields exist; the preflight failure is attached as degraded warning metadata so operators can distinguish “watch candidates exist but are degraded” from “no candidates exist.”

Plan refresh and list responses also expose `agent_context_completeness` so candidate sets based on incomplete OpenClaw feedback are not mistaken for ordinary weak/no-signal output. The summary includes `agent_context_completeness_status`, `agent_context_incomplete`, and `agent_context_failure_count`; each row carries the same payload in `agent_context_completeness`, `validation.agent_context_completeness`, and `traceability.agent_context_completeness`. Incomplete context adds a `agent_context_incomplete_candidate_set` warning.

Requested `target_trade_date` values are normalized to the next KRX open date on or after the request date using the shared KIS `chk-holiday` calendar. Live local submission, intraday auto-sell submission, and exec dispatch fail closed when calendar truth is only available from fallback metadata; `force=true` is the operator override.

In exec-dispatch mode, watcher candidates are not blocked solely because `data_quality_warnings` are present. Core carries those warnings into the validation and exec handoff so the exec-side account-aware agent can make the final sizing/risk decision. Short-term tactical rows are still blocked when required trigger/chase/target/stop levels are missing, when the latest available reference price is already above the chase limit, or when the decision-input quality envelope emits hard blocks.

When short-term candidates are present but `SIGNAL_DECIDER_NEXT_OPEN_ACCOUNT_TARGETS` is empty, rows are still materialized with an explicit synthetic routing rail:
- `account_reference = KIS:00000000-00`
- `account_label = UNSPECIFIED_ROUTE`
- `allocation_mode = unspecified_route` in traceability/risk context

In that case the synthetic rail is treated as a budget/route placeholder, not a hard pre-priced share budget. It is monitor-only in live runtime and may be dispatched only in mock or paper runtime. Live dispatch requires exactly one explicit valid KIS account target and exact row binding; a missing, invalid, multiple, mismatched, or synthetic route fails before HTTP with `live_exec_account_target_required`.

## Contract source
When the POST route delegates to Exec, the serialized dispatch payload is validated by `apps/api/app/orders/execution_handoff_contract.py` as `signal_decider_exec_plan_v4` with `delegated_final_full_cost_gate_recheck_v1`; nested decider handoff context is validated as `exec_agent_decider_handoff_v1`. The v4 executable contract is KIS/stock/KRX/KRW/Asia-Seoul only and includes a complete material fingerprint. Core owns strategy context and payload construction, while Exec owns acceptance, sizing, and order/execution truth.

## Example request
```http
GET /trading/orders/next-open-execution?target_trade_date=2026-04-30&refresh=true
```

```http
POST /trading/orders/next-open-execution/run-if-due
Content-Type: application/json

{
  "target_trade_date": "2026-04-30",
  "dry_run": false,
  "force": false
}
```

## Example response
```json
{
  "summary": {
    "target_trade_date": "2026-04-30",
    "source_market_date": "2026-04-29",
    "items_total": 2,
    "eligible_count": 1,
    "buy_eligible_count": 1,
    "blocked_count": 0,
    "monitor_candidate_count": 1,
    "planned_count": 1,
    "awaiting_trigger_count": 1,
    "ready_count": 2,
    "submitted_count": 0,
    "delegated_for_exec_agent_sizing_count": 0,
    "enrichment_preflight_allowed": true,
    "enrichment_preflight_status": "ready",
    "enrichment_failed_categories": [],
    "agent_context_completeness_status": "complete",
    "agent_context_incomplete": false,
    "agent_context_failure_count": 0,
    "decision_agent_counts": {
      "short-term-decider": 1,
      "signal-decider": 1
    },
    "short_term_candidates_total": 1,
    "short_term_watch_active_count": 1,
    "short_term_blocked_or_degraded_count": 0,
    "short_term_wait_conflict_block_count": 1,
    "short_term_wait_conflict_override_count": 0,
    "signal_decider_global_preflight_blocked_count": 0
  },
  "enrichment_preflight": {
    "market_date": "2026-04-29",
    "status": "ready",
    "allowed": true,
    "required_categories": [
      "sector_classification",
      "investor_flow_symbol",
      "short_selling"
    ],
    "category_row_counts": {
      "sector_classification": 912,
      "investor_flow_symbol": 912,
      "short_selling": 912
    },
    "failed_categories": []
  },
  "items": [
    {
      "plan_item_id": 81,
      "symbol": "005930",
      "account_reference": "KIS:12345678-01",
      "agent_name": "signal-decider",
      "decision_agent_name": "signal-decider",
      "decision_snapshot_id": 144,
      "model_confidence_score_10": 7,
      "entry_score_10": 7,
      "entry_selection": {
        "schema_version": "entry_selection_v1",
        "policy_version": "entry_pattern_selection_20261206_v1",
        "applied": false,
        "status": "model_only",
        "score_basis": "model_confidence",
        "model_confidence_score_10": 7,
        "entry_score_10": 7
      },
      "generic_action": "buy",
      "handoff_intent": "next_open_buy",
      "handoff_active": false,
      "exec_monitoring_active": false,
      "approval_state": null,
      "target_price": 54000,
      "stop_loss_price": 47000,
      "planned_order_type": "market",
      "planned_quantity": null,
      "estimated_reference_price": 50000,
      "eligibility_status": "eligible",
      "execution_status": "planned",
      "client_order_id": "SDNO-20260430-005930",
      "agent_context_completeness": {
        "schema_version": "agent_context_completeness_v1",
        "status": "complete",
        "has_incomplete_agent_context": false
      },
      "traceability": {
        "source_market_date": "2026-04-29",
        "target_trade_date": "2026-04-30",
        "decision_run_id": "signal-run-144",
        "source_feedback_id": 701
      }
    },
    {
      "plan_item_id": 82,
      "symbol": "005930",
      "account_reference": "KIS:12345678-01",
      "agent_name": "short-term-decider",
      "decision_agent_name": "short-term-decider",
      "decision_snapshot_id": 145,
      "model_confidence_score_10": 7,
      "entry_score_10": 7,
      "entry_selection": {
        "schema_version": "entry_selection_v1",
        "policy_version": "entry_pattern_selection_20261206_v1",
        "applied": false,
        "status": "model_only",
        "score_basis": "model_confidence",
        "model_confidence_score_10": 7,
        "entry_score_10": 7
      },
      "decision_run_id": "short-run-145",
      "source_feedback_id": 702,
      "raw_action": "watch_for_trigger",
      "tactical_action": "watch_for_trigger",
      "generic_action": "monitor_candidate",
      "handoff_intent": "intraday_watch_buy",
      "handoff_active": true,
      "exec_monitoring_active": true,
      "exec_agent_approved": null,
      "approval_state": "pending_exec_agent",
      "trigger_price": 50500,
      "chase_limit_price": 51500,
      "target_price": 54000,
      "stop_loss_price": 49000,
      "expected_holding_period": "1-2 trading days",
      "entry_execution_mode": "pending_trigger_limit",
      "signal_decider_alignment": "wait_conflict_block",
      "alignment_gate_action": "report_only_block_candidate",
      "alignment_gate_reason": "Signal-decider is WAIT for the same symbol/date context and the short-term setup did not pass the stronger override threshold.",
      "alignment_signal_decider_decision_snapshot_id": 144,
      "final_enforcement_decision": "allowed_report_only",
      "requested_quantity": 30,
      "final_quantity": 30,
      "blocker_reason": null,
      "data_quality_warnings": [],
      "planned_order_type": "limit",
      "planned_quantity": "30.00000000",
      "estimated_reference_price": 51500,
      "eligibility_status": "monitor_candidate",
      "execution_status": "awaiting_trigger",
      "client_order_id": "STDE-20260430-005930",
      "validation": {
        "decision_agent_name": "short-term-decider",
        "decision_input_quality_context": {
          "schema_version": "decision_input_quality_v1",
          "execution_feasibility": {
            "liquidity_tier": "medium",
            "max_safe_notional_krw": 49350000,
            "sizing_hints": [
              {
                "code": "max_safe_notional",
                "max_safe_notional_krw": 49350000
              }
            ]
          },
          "final_judgment": {
            "decision_band": "small_probe",
            "hard_blocks": [],
            "quality_penalties": [
              {
                "code": "quote_stale_or_fallback",
                "category": "execution_feasibility",
                "decision_effect": "major_discount"
              }
            ]
          }
        },
        "short_term": {
          "raw_action": "watch_for_trigger",
          "tactical_action": "watch_for_trigger",
          "generic_action": "monitor_candidate",
          "handoff_intent": "intraday_watch_buy",
          "entry_execution_mode": "pending_trigger_limit",
          "trigger_price": 50500,
          "chase_limit_price": 51500,
          "target_price": 54000,
          "stop_loss_price": 49000,
          "expected_holding_period": "1-2 trading days",
          "pre_decider_enrichment_context": {
            "schema_version": "pre_decider_enrichment_v1",
            "quote_orderbook_snapshot": {
              "status": "stale_eod",
              "snapshot_type": "eod_stale",
              "quote_freshness_timestamp": "2026-04-29T15:30:00+09:00"
            },
            "trading_value": {
              "status": "available",
              "source": "raw",
              "trading_value_krw": 9870000000
            },
            "flow_short_sector_context": {
              "status": "available"
            }
          },
          "decision_input_quality_context": {
            "schema_version": "decision_input_quality_v1"
          },
          "market_regime_context": {
            "schema_version": "market_regime_context_v1",
            "posture": "caution",
            "market_regime": "defensive",
            "regime_confidence": 0.7,
            "regime_reasons": ["weak_market_breadth", "fx_usdkrw_high_burden"],
            "reason_code": "weak_market_breadth",
            "recommended_exec_action": "downsize",
            "recommended_sizing_multiplier": 0.5,
            "quantity_multiplier": 0.5,
            "entry_priority_boost": false,
            "valid_until": null,
            "fx_context": {
              "usd_krw": 1455.0,
              "direction": "rising",
              "sector_sensitivity": "domestic_or_import_cost_sensitive",
              "penalty_score": 0.4
            },
            "sizing_window": null,
            "exec_guardrails": {
              "core_bypasses_safety_gates": false,
              "exec_must_enforce_window": false,
              "must_respect": [
                "kill_switch",
                "account_drawdown_gate",
                "symbol_caps",
                "max_notional_caps",
                "stop_loss_required"
              ]
            }
          },
          "alignment_gate": {
            "schema_version": "signal_decider_alignment_gate_v1",
            "enforcement_mode": "report_only",
            "signal_decider_alignment": "wait_conflict_block",
            "alignment_gate_action": "report_only_block_candidate",
            "alignment_gate_reason": "Signal-decider is WAIT for the same symbol/date context and the short-term setup did not pass the stronger override threshold.",
            "signal_decider_decision_snapshot_id": 144
          }
        }
      },
      "traceability": {
        "source_market_date": "2026-04-29",
        "target_trade_date": "2026-04-30",
        "decision_run_id": "short-run-145",
        "source_feedback_id": 702,
        "tactical_action": "watch_for_trigger",
        "trigger_price": 50500,
        "chase_limit_price": 51500,
        "handoff_intent": "intraday_watch_buy",
        "handoff_active": true,
        "exec_monitoring_active": true,
        "signal_decider_alignment": "wait_conflict_block",
        "alignment_gate_action": "report_only_block_candidate",
        "alignment_signal_decider_decision_snapshot_id": 144
      }
    }
  ]
}
```

## Downsize-probe exec handoff example

When `SIGNAL_DECIDER_WAIT_CONFLICT_GATE_MODE=downsize_probe` reduces a short-term WAIT-conflict candidate from 30 shares to the configured two-share probe, the dispatched entry item preserves two shares as a maximum, not an executable fixed quantity:

```json
{
  "intent": "intraday_watch_buy",
  "quantity_policy": {
    "type": "exec_agent_sized",
    "max_quantity": "2",
    "enforcement_source": "core_wait_conflict_alignment_gate",
    "final_enforcement_decision": "downsized",
    "requested_quantity": "30",
    "final_quantity": "2"
  },
  "risk_context": {
    "final_enforcement_decision": "downsized",
    "requested_quantity": "30",
    "final_quantity": "2"
  }
}
```

Signal-decider and `short-term-decider` buys are inspection-only in core-local mode: source-day spread evidence cannot satisfy the execution-time cost gate, and trigger/chase semantics are not translated into local live orders. `short-term-decider` rows are mapped for Exec only when the tactical action is supported (`scalp_buy_candidate` or `watch_for_trigger`) and all required guarded-entry levels pass. `scalp_buy_candidate` exposes `handoff_intent="tactical_buy"` with `entry_execution_mode="guarded_tactical_buy"`; `watch_for_trigger` remains monitor-only with `handoff_intent="intraday_watch_buy"` and `entry_execution_mode="pending_trigger_limit"`. In Exec dispatch mode, signal and short-term entry legs are sent at/after 08:00 KST as exec-agent-sized candidates; enforced `downsize_probe` entries carry the core probe as the `max_quantity` ceiling shown above. Accepted exec-agent-sized rows without an agent-approved positive quantity move to `execution_status="delegated_for_exec_agent_sizing"`, and the delegated linkage or audit state is stored under `submission.exec_dispatch` for each item, including decider-aware `plan_id`, remote item IDs, last dispatch attempt, and the latest matched readback snapshot.

When later Exec readback restores or confirms active/pending watch monitoring for a stale short-term `blocked/planned` row, core updates the row's `execution_status` to `delegated_for_exec_agent_sizing` and stores `exec_watch_state_sync` audit metadata while leaving the original validation `blocking_reasons` and warnings available for replay review.

When the enrichment preflight blocks, the response keeps the same top-level shape with empty dispatch/submission counts, `summary.reason="pykrx_enrichment_preflight_blocked"`, `enrichment_preflight.allowed=false`, and per-row validation details under `validation.pykrx_enrichment_preflight`. Signal-decider rows receive a blocking reason; short-term watch rows remain visible as conditional candidates and receive a warning/degraded reason.
