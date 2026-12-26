# GET /eod/pipeline/status

## Summary
Operator-facing live status API for the post-close EOD pipeline.

Canonical semantics for this route and `GET /eod/freshness` live in `docs/EOD_STATUS_SEMANTICS_CONTRACT.md`.

For internal symbol-scoped status reads, the field
`stages.pykrx_enrichment.details.requested_scope_coverage.evidence_source`
can be `followup_scope_proof` when a later completed enrichment linked to
the same dated price run proves every requested symbol. Required categories
must still be ready. A retry or terminal exclusion for a requested symbol
still blocks that scope. The public GET adds no scope parameter.

Completed scheduled terminal stages normally expose their persisted
`details.completion_scope_proof`. When that field is absent on an older completed
run, this GET may validate its bound stored publications and return the proof
with `details.completion_proof_source: "validated_scheduled_publications"`.
This is a read-only compatibility result: it does not write back evidence,
dispatch agents, refresh a plan or grant execution authority. An explicitly
invalid proof or an incomplete/mismatched publication remains non-authoritative.
The same validation covers eligible original stages read from official history
after a later subset recovery. A partial summarizer parent remains partial while
its verified completed intersection can support a completed downstream scope.

Stage processing and execution eligibility are distinct: a completed scheduled plan with an exact, validated decision partition and no eligible handoff remains `completed`, even if every candidate is below the confidence threshold. Per-item exclusions remain intact and this status grants no execution authority. DART `symbols_missing` is the initial snapshot gap; normal provider no-data is informational, while malformed responses and request/processing/storage failures remain errors. Use `snapshot_availability` for current availability and retry debt.

Unlike `GET /eod/freshness`, this route focuses on in-flight work. It reads the first-class durable daily pipeline run state first, merges same-date historical official stage rows when the latest run is only a resumed subset, then falls back to persisted-row and source-run inference for stages with no official stage row. It reports the current stage status from master refresh through signal-decider evaluations for the requested `market_date`.

Automatic `/eod/pykrx/daily/run-if-due` runs publish official daily pipeline run state for their scheduled PyKRX stages and chained follow-ups. The official run remains active until the follow-ups finish or fail. If a currently active auto run has no official rows, the route promotes non-PyKRX follow-up entries from `eod_collection_runs.run_metadata.stage_progress` as live stage progress so `running_stages`, `current_stage`, source run IDs, timestamps, and stale-running threshold metadata are still visible.

The same payload also reports the default-selected filtering, factor/scoring, external-news, macro-context, agent-feedback, signal-decider, and signal-decider-evaluation stages. Persisted `daily_signal_features`, `external_news_items` classification state, `macro_context_observations`, `agent_context_feedback`, and `signal_decider_decision_snapshots` rows can mark omitted same-day stages completed/available so a resumed single-stage run does not make earlier persisted outputs look pending.

When `market_date` is omitted, the route selects the newest persisted market date, then its latest official daily run by start time and durable id. A later recovery of an older session cannot replace the newer session in the full pipeline view. It falls back to the current Seoul calendar date only when no official run exists. An explicit `market_date` always wins; the route does not guess a previous trading day from the exchange calendar.

The response now also includes `market` and `market_session` blocks. `market` is the current exchange-clock state (including `next_session_open_at`, see [GET /market/status](market-status.md)), and `market_session` describes the semantics of the requested `market_date`, including the latest valid trading date and whether live quote or intraday data is expected for that date.

The `pykrx_enrichment` stage is also the operator status source for the decider enrichment join. Completed storage coverage for `valuation_snapshot`, `investor_flow_symbol`, `investor_flow_market`, `short_selling`, `sector_classification`, and `market_breadth` means `GET /agent-context/symbol-day` can populate `pre_decider_enrichment_context.trading_value` and `flow_short_sector_context`. Decider gate readiness is reported separately through stage-level `gate_status` fields and the top-level `gate_summary`, so `pykrx_enrichment.status` can be `completed` while `gate_status` is `blocked` due below-threshold category coverage. Scheduled PyKRX daily runs publish live `pykrx_enrichment` stage progress before rows are fully visible, including downstream preflight status, category row counts, and failed categories. Live quote/orderbook snapshots are outside the EOD stage and appear in symbol-day context as available, unavailable, or `stale_eod` with a timestamp when the market is closed.

By default, dashboard/status reads omit expensive row-count missing-symbol samples, PyKRX coverage scans, and feedback-run context so polling cannot consume the same database capacity as the daily pipeline. Pass `include_diagnostics=true` to include PyKRX enrichment coverage and row-count missing diagnostics. Pass `include_feedback_context=true` to include the live/durable `agent_feedback_summaries` stage.

When `market_date` is omitted, the route answers from a short in-process cache per query-flag combination: a result younger than 10 s is returned as is; an older one (up to 60 s) is returned immediately while a background rebuild runs, so polling dashboards get millisecond responses with data at most about 30 s old (`generated_at` shows when it was built). Only the first read after a restart, or after 60 s with no reads, waits for a full rebuild. Reads with an explicit `market_date` are always computed fresh.

When diagnostics are enabled, row-count-derived stages expose missing-row diagnostics when they are partial. For example, `market_risk_filter.details.missing_count` and `missing_symbols_sample` show the full-universe coverage gap, while `gate_status`, `severity`, and `blocking_status` tell feedback/dashboard consumers whether that gap blocks the active feedback scope.

For Piotroski, advanced value, unified value, quality, and composite stages,
row coverage excludes verified preferred shares from the applicable denominator.
`details.not_applicable_count` and `not_applicable_symbols_sample` identify those
shares in both lightweight and detailed responses. Missing counts concern the
remaining applicable symbols. A stored row with a null score still counts as a
published row.

`fundamentals_daily_refresh.details.snapshot_availability` reports existing
snapshot reuse, refreshed snapshots, unavailable data, and retry debt. No new
filing leaves a previously captured valid snapshot usable.

When a same-day feedback run is active, `agent_feedback_summaries` reflects the run from feedback runtime/durable state even if no official daily pipeline stage row exists. That keeps active feedback progress separate from upstream degraded coverage.

`macro_context_refresh` reports persisted slow-moving macro context availability from `macro_context_observations`. `available` context maps to a completed stage, stale or partial context maps to partial, and missing context remains pending. Source statuses preserve World Bank availability and optional FRED disabled/missing-key state without blocking the whole pipeline.

For `agent_feedback_summaries`, the status reader reconciles stale durable run summaries with persisted child feedback and failure rows. The stage `updated_at` follows the latest successful or failed child activity, and `details` exposes `current_active_roles`, `target_symbols`, `completed_symbols`, `failed_symbols_count`, `role_progress`, `latest_successful_feedback_at`, and `latest_failed_feedback_at` when failures exist.

The durable fallback prefers the latest canonical daily-retry parent over a newer narrow child run. A completed stored stage with incomplete role progress is rendered as partial, with total/processed/remaining counts rebuilt from the role scopes. Official `result_summary` fields keep scalar aggregates but replace nested bulk evidence with `result_summary_omissions` metadata on write and read.

When diagnostics provide newer PyKRX enrichment coverage than an official
stage snapshot, the live coverage fields are authoritative. Core preserves the
current requested counts, category map, missing/not-applicable/warning
categories, and `decider_*` gate evidence instead of allowing a stale official
`waiting` value to overwrite a completed, ready gate.

A child stage that remains stored as `running` after its official parent run is
terminal is reported as `interrupted`, not active. Its original value remains
available as `source_status`, while
`details.orphaned_running_stage=true`, `details.orphan_reason`, and
`details.parent_run_status` explain the reconciliation. Such an orphan is not
included in `running_stages` or selected as current live work.

Pre-open/global stages such as `master_refresh` and `pykrx_universe_refresh` may be `skipped` with reason metadata once same-date downstream output exists and there is no active/pre-open official stage row. This prevents `current_stage` from pointing at `master_refresh` after a resumed EOD or agent-stage recovery has already completed.

When the same-date collection run records `universe_refreshed=true` with a
complete, verified same-date membership snapshot, `pykrx_universe_refresh`
reports `completed` and its verified symbol count. An unexecuted master refresh
reports `skipped` with `reason=preopen_stage_not_executed_in_market_date_run`.

## Example request
```http
GET /eod/pipeline/status?market_date=2026-04-21&fs_div=CFS&include_diagnostics=true&include_feedback_context=true
```

## Example response
```json
{
  "market_date": "2026-04-21",
  "market": {
    "market": "KRX",
    "state": "OPEN",
    "is_trading_day": true,
    "is_open": true,
    "reason": null,
    "server_time": "2026-04-21T14:12:00+09:00",
    "current_calendar_date": "2026-04-21",
    "latest_valid_trading_date": "2026-04-21",
    "market_session": "open",
    "next_session_open_at": "2026-04-22T09:00:00+09:00"
  },
  "market_session": {
    "requested_date": "2026-04-21",
    "current_calendar_date": "2026-04-21",
    "latest_valid_trading_date": "2026-04-21",
    "status": "open",
    "is_trading_day": true,
    "intraday_data_expected": true,
    "quote_data_expected": true,
    "recommendation_basis": "live_intraday"
  },
  "fs_div": "CFS",
  "status": "running",
  "total_stages": 24,
  "completed_stages": 16,
  "skipped_stages": 0,
  "partial_stages": 2,
  "running_stages": 1,
  "pending_stages": 5,
  "current_stage": "technical_snapshots",
  "gate_summary": {
    "status": "blocked",
    "ready_stage_ids": ["market_risk_filter"],
    "waiting_stage_ids": [],
    "blocked_stage_ids": ["pykrx_enrichment"],
    "stages": {
      "pykrx_enrichment": {
        "stage": "pykrx_enrichment",
        "status": "partial",
        "gate_status": "blocked",
        "blocking_status": "blocking",
        "required_categories": ["sector_classification", "market_breadth", "investor_flow_market", "investor_flow_symbol", "short_selling", "valuation_snapshot"],
        "blocking_categories": [
          {
            "category": "investor_flow_symbol",
            "coverage_ratio": 0.596429,
            "min_coverage_ratio": 0.99,
            "reason": "required_pykrx_enrichment_category_below_min_coverage"
          }
        ]
      }
    }
  },
  "stage_order": [
    "master_refresh",
    "pykrx_universe_refresh",
    "price_collection",
    "pykrx_enrichment",
    "technical_snapshots",
    "action_summaries",
    "trending_ranks",
    "signal_features",
    "market_risk_filter",
    "fundamentals_daily_refresh",
    "piotroski_filter",
    "momentum_factors",
    "value_factors",
    "low_risk_factors",
    "beta_factors",
    "advanced_value_factors",
    "unified_value_factors",
    "quality_factors",
    "composite_factors",
    "external_news_collect",
    "external_news_enrich",
    "agent_feedback_summaries",
    "signal_decider",
    "signal_decider_evaluations"
  ],
  "official_run": {
    "id": 812,
    "trigger": "internal_ops_cli",
    "status": "running",
    "current_stage": "technical_snapshots",
    "error_message": null
  },
  "stages": {
    "price_collection": {
      "status": "completed",
      "processed": 3579,
      "total": 3579,
      "failed": 0,
      "source_run_ids": {
        "eod_run_id": 184
      }
    },
    "pykrx_enrichment": {
      "status": "partial",
      "gate_status": "blocked",
      "blocking_status": "blocking",
      "processed": 7,
      "total": 7,
      "failed": 2,
      "source_run_ids": {
        "eod_run_id": 184
      },
      "details": {
        "progress_source": "live_run_metadata",
        "downstream_allowed": false,
        "downstream_preflight_status": "blocked",
        "failed_categories": ["investor_flow_symbol", "short_selling"],
        "category_row_counts": {
          "sector_classification": 3579,
          "investor_flow_symbol": 0,
          "short_selling": 0
        },
        "categories": {
          "sector_classification": {
            "coverage_status": "complete",
            "present_rows": 3579,
            "expected_rows": 3579
          },
          "valuation_snapshot": {
            "coverage_status": "complete",
            "present_rows": 3579,
            "expected_rows": 3579
          },
          "investor_flow_symbol": {
            "coverage_status": "missing",
            "present_rows": 0,
            "expected_rows": 3579
          },
          "short_selling": {
            "coverage_status": "missing",
            "present_rows": 0,
            "expected_rows": 3579
          }
        }
      }
    },
    "signal_features": {
      "status": "completed",
      "source_status": "stored_signal_features_present",
      "processed": 2823,
      "total": 2823,
      "details": {
        "mode": "derived_from_daily_signal_features",
        "available": true,
        "reason": "persisted_signal_features_available",
        "rows_persisted": 2823
      }
    },
    "external_news_collect": {
      "status": "completed",
      "source_status": "stored_external_news_present",
      "details": {
        "mode": "derived_from_external_news_items",
        "reason": "persisted_external_news_items_available",
        "items_persisted": 1091,
        "symbols_with_news": 114
      }
    },
    "external_news_enrich": {
      "status": "completed",
      "source_status": "stored_external_news_classified",
      "details": {
        "mode": "derived_from_external_news_items",
        "reason": "persisted_external_news_classification_available",
        "items_persisted": 1091,
        "classified_items": 1091,
        "contract_classified_items": 1091,
        "legacy_classified_items": 0,
        "classification_coverage_ratio": 1.0
      }
    },
    "technical_snapshots": {
      "status": "running",
      "processed": 1284,
      "total": 3579,
      "failed": 3,
      "current_step": "computing_symbol_snapshot",
      "current_activity": "Computing daily technical snapshots for 005930",
      "current_symbol": "005930",
      "source_run_ids": {
        "eod_run_id": 184
      }
    },
    "fundamentals_daily_refresh": {
      "status": "running",
      "processed": 120,
      "total": 200,
      "failed": 2,
      "current_step": "capturing_fundamentals",
      "current_activity": "Capturing DART fundamentals for 75 events, retry cycle 2/3, batch 1/2",
      "source_run_ids": {
        "refresh_run_id": 55,
        "sync_run_ids": [880, 881],
        "capture_run_id": 700,
        "capture_run_ids": [699, 700]
      }
    },
    "market_risk_filter": {
      "status": "partial",
      "gate_status": "ready",
      "severity": "degraded",
      "blocking_status": "non_blocking",
      "processed": 2805,
      "total": 2806,
      "failed": 0,
      "current_activity": "Stored 2805/2806 rows for KIS market-risk filter compute",
      "details": {
        "rows_persisted": 2805,
        "expected_rows": 2806,
        "coverage_ratio": 0.999644,
        "missing_count": 1,
        "missing_symbols_sample": ["176750"],
        "gate_reason": "missing_rows_outside_active_feedback_scope",
        "feedback_scope_gap": {
          "missing_count": 0,
          "missing_symbols_sample": []
        }
      }
    },
    "agent_feedback_summaries": {
      "status": "running",
      "processed": 280,
      "total": 565,
      "failed": 0,
      "current_activity": "Running agent feedback for fundamental-summarizer",
      "details": {
        "run_id": "feedback-cycle-2026-05-27-c21e78a409",
        "run_status": "running",
        "current_role": "fundamental-summarizer",
        "failed_items": 0,
        "feedback_failure_status": "no_failures",
        "feedback_health": "running"
      }
    },
    "signal_decider": {
      "status": "completed",
      "source_status": "stored_signal_decider_outputs_present",
      "details": {
        "mode": "derived_from_signal_decider_outputs",
        "reason": "persisted_signal_decider_outputs_available",
        "feedback_rows": 114,
        "decision_snapshots": 228
      }
    },
    "signal_decider_evaluations": {
      "status": "running",
      "processed": 14,
      "total": 228,
      "failed": 0,
      "current_step": "signal_decider_evaluations_running",
      "current_activity": "Running signal-decider evaluation follow-up",
      "source_run_ids": {
        "eod_run_id": 311,
        "signal_decider_evaluation_run_id": "recent-coverage"
      },
      "details": {
        "mode": "eod_collection_run_stage_progress",
        "progress_source": "live_run_metadata",
        "eod_run_status": "running",
        "last_progress_at": "2026-06-05T07:06:00+00:00",
        "stale_running_threshold_minutes": 30
      }
    },
    "momentum_factors": {
      "status": "pending",
      "processed": 0,
      "total": 3579,
      "failed": 0,
      "current_activity": "Pending momentum factor compute",
      "details": {
        "rows_persisted": 0,
        "expected_rows": 3579,
        "default_selected": true
      }
    }
  }
}
```
