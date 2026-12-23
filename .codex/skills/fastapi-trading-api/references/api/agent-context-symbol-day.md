# GET /agent-context/symbol-day

During OPEN, live KIS breadth uses `risk_count_basis="observed_only"` for each market. `market_symbol_count` equals the observed advances + unchanged + declines, and `down_count` equals the provider's declines. `raw_buckets` preserves all five provider counts. The same-day master supplies `expected_symbol_count` for coverage, with any gap reported as `unobserved_symbol_count`. Missing, inconsistent or stale proof remains unavailable. Existing market-risk thresholds are unchanged.

## Summary
When a company has undated direct DART captures, `fundamentals.latest_snapshot` uses the most recent eligible reporting period. Existing selection rules still choose the filing within each period.

Returns compact symbol/day analysis context for downstream agents. The payload combines quote, price, factor, and PyKRX enrichment blocks with stored DART fundamentals and recent disclosure events. The DART section now includes `fundamentals.latest_snapshot.fundamental_context` for canonical BS/IS/CF facts plus profitability, leverage/liquidity, and cash-flow quality metrics, and `fundamentals.disclosure_context` for recent corrections and ownership or large-holder disclosure signals.

`knowledge_cutoff_at` is an optional timezone-aware, exclusive upper bound for stored news publication and collection timestamps. When omitted for a completed historical KRX session, the service uses 15:30 KST for that market date. Historical US-only requests use the XNYS calendar's actual session close, including early closes. Current/future requests use request time. A request that mixes KRX and US symbols must provide an explicit cutoff because one shared implicit timestamp cannot represent both markets safely. This prevents news learned after the decision from entering a reconstructed context.

The response also includes a compact `factor_summary` block per symbol/day. This is the prompt-trim-safe status-first summary for persisted factor families and stored signal features. It complements the richer `scores` and `persisted_factor_rows` blocks rather than replacing them.

The response now also includes a compact `liquidity_context` block per symbol/day. It keeps the daily turnover state explicit with `available`, `derived`, `stale`, `missing_price_or_volume`, and `storage_unavailable` statuses, plus low-risk liquidity ranking fields and intraday quote/orderbook freshness where those rows exist.

The response now also includes `pre_decider_enrichment_context` per symbol/day. This is the short-term-decider handoff view for quote/spread/orderbook/execution-strength, raw-or-estimated trading value provenance, investor flow, short-selling, market breadth, and sector peer context. `trading_value.source` is `raw`, `estimated`, or `missing`; raw PyKRX/KRX `valuation_snapshot.trading_value` wins over close×volume fallback.

The response now also includes `market_regime_context` per symbol/day. This core-owned deterministic posture payload combines PyKRX market breadth, sector/category peer context, and market-relative strength into `posture`, `reason_code`, `recommended_exec_action`, `recommended_sizing_multiplier`, source/freshness metadata, and explicit missing fields. It is included in `signal-decider` and `short-term-decider` inputs and is propagated into buy-oriented exec handoffs for kiseyno-AI/kai-trading-exec#140.

Expected decider-facing context blocks are status-first even when the requested-date source row is missing. `quote_context`, `intraday_execution_context`, and the provider-backed optional PyKRX blocks stay object-shaped with explicit `status`, `reason`, and `freshness_provenance` instead of collapsing to raw `null`.

The payload now also includes `market_session` metadata at the top level, under `summary.market_session`, and under each item. It keeps `requested_date`, `current_calendar_date`, `latest_valid_trading_date`, `status`, `is_trading_day`, `intraday_data_expected`, `quote_data_expected`, and `recommendation_basis` explicit so downstream agents can tell an actual trading-data gap from a weekend, holiday, or after-close read.

Each item also includes `market_data_phase_contract` and the same block is repeated under `pre_decider_enrichment_context.market_data_phase_contract`. When `recommendation_basis="latest_completed_eod"`, daily/EOD agents should use completed daily bars and EOD reference prices; live quote/orderbook rows are not required and `stale_eod` reference pricing is not a live-data quality penalty. When `recommendation_basis="live_intraday"`, missing or stale live quote/orderbook rows remain execution-quality issues.

When live quote or intraday data is not expected for the requested date, `quote_context`, `intraday_execution_context`, liquidity intraday rollups, and decider intraday quality blocks now use `status="not_applicable"` with `reason="closed_market"` and repeat the relevant market-session fields instead of presenting a misleading unavailable or missing status.

The response also includes a compact `decider_data_quality_context` block per symbol/day. This is the decider-facing availability and provenance summary over factor-score coverage, liquidity/turnover, intraday freshness, financial/cash-flow detail, disclosures/news, investor flow and short-selling, sector/relative-strength context, and technical evidence. It keeps `available`, `partial`, `stale`, `empty`, `unavailable`, and `provider_error` semantics explicit so downstream deciders can distinguish no recent items from provider/storage failures, and it now adds `decision_priority` plus per-block `decision_guidance` so deciders can separate core execution blockers from auxiliary confidence-only gaps.

The response now includes `decision_input_quality_context` per symbol/day. This is a reusable buy-quality / quality-provenance envelope layered over `decider_data_quality_context` and `pre_decider_enrichment_context`. It separates `data_quality`, `market_setup_edge`, `execution_feasibility`, and `final_judgment`, exposing hard blocks, quality penalties, positive confirmations, safe-notional sizing hints, liquidity tier, and neutral secondary context. Stale or fallback quote/orderbook evidence and missing raw source turnover are surfaced as hard blocks or major discounts with reasons. Empty news/disclosure context remains `neutral_secondary_context` with zero penalty unless a separate adverse event exists.

## Example request
```http
GET /agent-context/symbol-day?market_date=2026-04-15&symbols=005930&fs_div=CFS&disclosures_limit=5&knowledge_cutoff_at=2026-04-15T15:30:00%2B09:00
```

## Closed-market example
```json
{
  "market_session": {
    "requested_date": "2026-04-11",
    "current_calendar_date": "2026-04-11",
    "latest_valid_trading_date": "2026-04-10",
    "status": "weekend",
    "is_trading_day": false,
    "intraday_data_expected": false,
    "quote_data_expected": false,
    "recommendation_basis": "latest_completed_eod"
  },
  "items": [
    {
      "market_session": {
        "requested_date": "2026-04-11",
        "latest_valid_trading_date": "2026-04-10",
        "status": "weekend"
      },
      "market_data_phase_contract": {
        "recommendation_basis": "latest_completed_eod",
        "quote_data_expected": false,
        "intraday_data_expected": false,
        "realtime_quote_orderbook_required": false,
        "eod_reference_price_accepted": true
      },
      "quote_context": {
        "status": "not_applicable",
        "reason": "closed_market",
        "market_session_status": "weekend"
      },
      "intraday_execution_context": {
        "status": "not_applicable",
        "reason": "closed_market",
        "market_session_status": "weekend"
      },
      "pre_decider_enrichment_context": {
        "market_data_phase_contract": {
          "recommendation_basis": "latest_completed_eod",
          "realtime_quote_orderbook_required": false,
          "eod_reference_price_accepted": true
        },
        "quote_orderbook_snapshot": {
          "status": "stale_eod",
          "snapshot_type": "eod_stale",
          "quote_freshness_timestamp": "2026-04-10T15:30:00+09:00"
        }
      }
    }
  ]
}
```

## Example response
```json
{
  "market_session": {
    "requested_date": "2026-04-15",
    "current_calendar_date": "2026-04-15",
    "latest_valid_trading_date": "2026-04-15",
    "status": "open",
    "is_trading_day": true,
    "intraday_data_expected": true,
    "quote_data_expected": true,
    "recommendation_basis": "live_intraday"
  },
  "request": {
    "market_date": "2026-04-15",
    "symbols": ["005930"],
    "fs_div": "CFS",
    "disclosures_limit": 5,
    "knowledge_cutoff_at": "2026-04-15T06:30:00+00:00"
  },
  "summary": {
    "requested_symbol_count": 1,
    "matched_symbol_count": 1,
    "fundamentals_count": 1,
    "quote_context_count": 1,
    "market_session": {
      "requested_date": "2026-04-15",
      "latest_valid_trading_date": "2026-04-15",
      "status": "open"
    }
  },
  "items": [
    {
      "symbol": "005930",
      "market_session": {
        "requested_date": "2026-04-15",
        "latest_valid_trading_date": "2026-04-15",
        "status": "open"
      },
      "company": {
        "name_ko": "삼성전자",
        "dart": {
          "corp_code": "00126380"
        }
      },
      "quote_context": {
        "status": "available",
        "available": true,
        "source": "kis",
        "trade_date": "2026-04-15",
        "price": 71550,
        "spread": {
          "status": "available",
          "spread_points": 100
        },
        "freshness_provenance": {
          "freshness_status": "fresh",
          "provenance_status": "provider_sourced"
        }
      },
      "intraday_execution_context": {
        "status": "partial",
        "market_state": "OPEN",
        "coverage": {
          "status": "partial",
          "available_blocks": 4,
          "partial_blocks": 1,
          "total_blocks": 5
        },
        "quote": {
          "status": "available",
          "spread_points": 100
        },
        "orderbook": {
          "status": "available",
          "imbalance": 0.076923
        },
        "investor_program_activity": {
          "status": "partial"
        },
        "news_hints": {
          "status": "available",
          "item_count": 1
        },
        "freshness_provenance": {
          "freshness_status": "fresh",
          "provenance_status": "provider_sourced"
        }
      },
      "fundamentals": {
        "latest_snapshot": {
          "filing": {
            "rcept_no": "20250312000123",
            "report_name": "사업보고서 (2024.12)",
            "receipt_date": "2025-03-12",
            "is_correction": false
          },
          "period": {
            "business_year": 2024,
            "report_code": "11011",
            "period_end_date": "2024-12-31"
          },
          "fundamental_context": {
            "normalized_facts": {
              "balance_sheet": {
                "current_assets": {
                  "status": "available",
                  "current_value": 240
                },
                "current_liabilities": {
                  "status": "available",
                  "current_value": 120
                }
              },
              "cash_flow_statement": {
                "operating_cash_flow": {
                  "status": "available",
                  "current_value": 24
                }
              }
            },
            "analysis": {
              "leverage_liquidity": {
                "status": "available",
                "metrics": {
                  "current_ratio": "2.0000",
                  "cash_ratio": "0.7500"
                }
              },
              "cash_flow_quality": {
                "status": "partial",
                "metrics": {
                  "operating_cash_flow_to_net_income": "1.6000"
                }
              }
            },
            "source_provenance": {
              "provider": "dart",
              "dataset": "stored_dart_fundamentals",
              "rcept_no": "20250312000123",
              "fs_div": "CFS",
              "currency": "KRW",
              "freshness_provenance": {
                "freshness_status": "available_but_old"
              }
            }
          }
        },
        "disclosure_context": {
          "summary": {
            "correction_count": 1,
            "ownership_related_count": 1,
            "large_holder_related_count": 1
          },
          "recent_ownership_large_holder_changes": [
            {
              "rcept_no": "20260406000055",
              "report_nm": "주식등의 대량보유상황보고서",
              "is_large_holder_related": true
            }
          ]
        },
        "freshness_provenance": {
          "freshness_status": "available_but_old",
          "provenance_status": "provider_sourced"
        }
      },
      "recent_disclosures": {
        "count": 2,
        "items": [
          {
            "rcept_no": "20260407000001",
            "report_nm": "[기재정정] 사업보고서 (2025.12)",
            "is_correction": true,
            "disclosure_tags": ["financial_report", "annual_report", "correction"]
          },
          {
            "rcept_no": "20260406000055",
            "report_nm": "주식등의 대량보유상황보고서",
            "is_large_holder_related": true
          }
        ]
      },
      "context_provenance": {
        "fundamentals": {
          "freshness_status": "available_but_old",
          "provenance_status": "provider_sourced"
        },
        "recent_disclosures": {
          "freshness_status": "available_but_old",
          "provenance_status": "provider_sourced"
        }
      },
      "market_regime_context": {
        "schema_version": "market_regime_context_v1",
        "posture": "caution",
        "reason_code": "weak_market_breadth",
        "recommended_exec_action": "downsize",
        "recommended_sizing_multiplier": 0.5,
        "market_breadth": {
          "up_ratio": 0.42,
          "down_ratio": 0.52,
          "advance_decline_ratio": 0.8077
        },
        "sector_context": {
          "sector_name": "Semiconductors",
          "weak_sector": false
        },
        "relative_strength_context": {
          "return_percentile": 0.72,
          "volume_percentile": 0.68
        },
        "missing_fields": []
      },
      "decision_input_quality_context": {
        "schema_version": "decision_input_quality_v1",
        "data_quality": {
          "blocks": {
            "liquidity_turnover": {
              "category": "liquidity_turnover_slippage",
              "freshness_status": "fresh",
              "source_quality": "provider_sourced",
              "coverage_status": "available",
              "decision_effect": "confirmed",
              "confidence_penalty": 0
            },
            "disclosures_news": {
              "category": "disclosures_news_events",
              "coverage_status": "empty",
              "decision_effect": "neutral_secondary_context",
              "confidence_penalty": 0
            }
          }
        },
        "execution_feasibility": {
          "score": 92,
          "liquidity_tier": "medium",
          "max_safe_notional_krw": 49350000,
          "expected_slippage_bps": 15,
          "blocking_reasons": [],
          "sizing_hints": [
            {
              "code": "max_safe_notional",
              "max_safe_notional_krw": 49350000,
              "basis": "raw_trading_value_0_5pct"
            }
          ]
        },
        "final_judgment": {
          "buy_quality_score": 88,
          "decision_band": "high_conviction",
          "hard_blocks": [],
          "quality_penalties": [],
          "positive_confirmations": ["liquidity_turnover_available"]
        }
      },
      "factor_summary": {
        "requested_market_date": "2026-04-15",
        "factor_scores": {
          "value": {
            "status": "available",
            "source_status": "scored",
            "score": 0.92,
            "score_available": true,
            "rank": 8,
            "percentile": 0.96,
            "source": "value_factor_v1",
            "feature_version": "value_factor_v1",
            "as_of_market_date": "2026-04-15",
            "captured_at": "2026-04-15T15:00:00+09:00",
            "provenance": {
              "freshness_status": "fresh",
              "provenance_status": "derived_from_provider_data",
              "source_tables": ["daily_value_factor_results"]
            }
          },
          "quality": {
            "status": "available",
            "score": 0.74,
            "score_available": true,
            "older_annual_source": {
              "business_year": 2022,
              "fs_div": "CFS",
              "receipt_date": "2023-03-22",
              "rcept_no": "20230322000001",
              "issuer_symbol": "005930"
            }
          },
          "momentum": {
            "status": "not_eligible",
            "source_status": "trend_not_confirmed",
            "score": 0.67,
            "score_available": true,
            "rank": 55,
            "percentile": 0.67,
            "eligible": false,
            "source": "daily_price_bars",
            "feature_version": "price_momentum_v1",
            "as_of_market_date": "2026-04-15",
            "captured_at": "2026-04-15T15:00:00+09:00",
            "provenance": {
              "freshness_status": "fresh",
              "provenance_status": "derived_from_provider_data",
              "source_tables": ["daily_momentum_factor_results"]
            }
          },
          "low_risk": {
            "status": "insufficient_history",
            "source_status": "insufficient_history",
            "score_available": false,
            "source": "low_risk_v1",
            "feature_version": "low_risk_v1",
            "as_of_market_date": "2026-04-15",
            "captured_at": "2026-04-15T15:00:00+09:00",
            "provenance": {
              "freshness_status": "fresh",
              "provenance_status": "derived_from_provider_data",
              "source_tables": ["daily_low_risk_factor_results"]
            }
          }
        },
        "signal_features": {
          "status": "available",
          "signal_count": 1,
          "row_kind": "direct_plus_fallback",
          "direct_signal_source_count": 1,
          "fallback_groups_present": ["price_action", "factor_scores"],
          "source": "kis_ranking",
          "feature_version": "kis_ranking",
          "as_of_market_date": "2026-04-15",
          "captured_at": "2026-04-15T15:05:00+09:00",
          "provenance": {
            "freshness_status": "fresh",
            "provenance_status": "provider_plus_fallback",
            "source_tables": ["daily_signal_features"]
          }
        }
      },
      "liquidity_context": {
        "status": "derived",
        "reason": "derived_from_close_price_x_volume",
        "turnover": {
          "status": "derived",
          "trade_date": "2026-04-15",
          "turnover_krw": 8520000000,
          "turnover_source": "derived",
          "trading_value_source": "estimated",
          "trading_value_source_detail": "daily_price_context.close_x_volume_estimate",
          "provider_turnover_krw": null,
          "derived_turnover_krw": 8520000000,
          "volume": 120000,
          "close_price": 71000,
          "provenance": {
            "freshness_status": "fresh",
            "provenance_status": "provider_plus_fallback"
          }
        },
        "ranking": {
          "status": "available",
          "avg_trading_value_20d": 1200000000,
          "liquidity_percentile": 0.91,
          "passes_liquidity_floor": true
        },
        "intraday": {
          "status": "partial",
          "freshness_status": "fresh",
          "quote_spread_points": 100,
          "orderbook_imbalance": 0.076923,
          "volume_power_rank": 3,
          "quote_balance_rank": 5
        }
      },
      "pre_decider_enrichment_context": {
        "schema_version": "pre_decider_enrichment_v1",
        "status": "available",
        "quote_orderbook_snapshot": {
          "status": "available",
          "current_price": 71550,
          "bid_price": 71500,
          "ask_price": 71600,
          "spread_bps": 13.9762,
          "orderbook_depth": {
            "ask_total_size": 14000,
            "bid_total_size": 16300
          },
          "orderbook_imbalance": 0.076923,
          "quote_freshness_timestamp": "2026-04-15T09:57:00+09:00",
          "execution_strength": {
            "volume_power": 155.2,
            "volume_power_rank": 3,
            "quote_balance_rank": 5
          }
        },
        "trading_value": {
          "status": "available",
          "source": "raw",
          "source_detail": "pykrx_valuation_snapshot.trading_value",
          "trading_value_krw": 9870000000,
          "fallback_used": false,
          "freshness": {
            "freshness_status": "fresh",
            "source_tables": ["daily_pykrx_enrichment_rows"]
          }
        },
        "flow_short_sector_context": {
          "status": "available",
          "investor_flow": {
            "status": "available",
            "symbol_flow": {"investor_groups": {"외국인": {"net_value": 1200000}}}
          },
          "short_selling": {
            "status": "available",
            "short_volume": {"short_volume_ratio_pct": 0.35},
            "short_balance": {"short_balance_ratio_pct": 0.45}
          },
          "sector_peers": {
            "status": "available",
            "sector_name": "반도체",
            "peer_count": 1
          }
        }
      },
      "decider_data_quality_context": {
        "status": "partial",
        "decision_priority": {
          "core_execution": {
            "status": "available",
            "blocking_by_default": true,
            "degraded_block_names": []
          },
          "auxiliary_context": {
            "status": "partial",
            "blocking_by_default": false,
            "empty_is_neutral_by_default": true,
            "degraded_block_names": ["disclosures_news", "financials_cashflow"]
          }
        },
        "block_status_counts": {
          "available": 2,
          "partial": 3,
          "stale": 1,
          "empty": 0,
          "unavailable": 0,
          "provider_error": 1
        },
        "blocks": {
          "liquidity_turnover": {
            "status": "available",
            "turnover": {
              "status": "partial",
              "source_status": "derived",
              "turnover_source": "derived",
              "turnover_krw": 8520000000
            },
            "liquidity_ranking": {
              "status": "available",
              "avg_trading_value_20d": 1200000000
            },
            "intraday_liquidity": {
              "status": "partial",
              "quote_spread_points": 100,
              "quote_balance_rank": 5
            }
          },
          "disclosures_news": {
            "status": "provider_error",
            "decision_guidance": {
              "decision_tier": "auxiliary_context",
              "severity": "low",
              "default_missing_effect": "confidence_reducer",
              "empty_is_neutral_by_default": true
            },
            "providers": {
              "dart_recent_events": {
                "status": "empty",
                "item_count": 0
              },
              "external_news": {
                "status": "provider_error",
                "provider_reason": "naver_search_credentials_missing"
              }
            }
          },
          "technical_evidence": {
            "status": "available",
            "decision_guidance": {
              "decision_tier": "supporting_context",
              "severity": "medium"
            },
            "support_price": 68000,
            "resistance_price": 70800,
            "breakout_20d": true
          }
        }
      }
    }
  ]
}
```

## Missing-data example
```json
{
  "quote_context": {
    "status": "unavailable",
    "reason": "no_current_quote_cache_row",
    "freshness_provenance": {
      "freshness_status": "missing",
      "provenance_status": "provider_sourced"
    }
  },
  "intraday_execution_context": {
    "status": "unavailable",
    "reason": "no_current_kis_intraday_snapshot_cache_row",
    "quote": {"status": "unavailable"},
    "orderbook": {"status": "unavailable"},
    "liquidity": {"status": "unavailable"},
    "investor_program_activity": {"status": "unavailable"},
    "news_hints": {"status": "unavailable"}
  },
  "market_relative_context": {
    "status": "unavailable",
    "reason": "no_stored_market_relative_context_row_for_request_date"
  },
  "market_regime_context": {
    "schema_version": "market_regime_context_v1",
    "posture": "unavailable",
    "reason_code": "market_breadth_unavailable",
    "recommended_exec_action": "no_opinion",
    "recommended_sizing_multiplier": 0.0,
    "missing_fields": ["market_breadth"]
  }
}
```

## Notes
- `fundamentals.latest_snapshot.fundamental_context` is the canonical normalized DART block for downstream agents.
- Missing DART facts are explicit with `status="missing"` instead of being silently omitted.
- `fundamentals.disclosure_context` summarizes recent corrections and ownership or large-holder changes from the existing DART disclosure event stream; it does not require a separate ownership-only endpoint.
- `factor_summary.factor_scores` covers the persisted factor families `value`, `unified_value`, `quality`, `momentum`, `advanced_value`, `low_risk`, `beta`, and `composite`.
- `liquidity_context.turnover` is the prompt-trim-safe turnover summary. `status="derived"` means provider turnover was missing or zero but `close_price * volume` was safely derivable from the stored daily bar. `status="stale"` means Core only had a prior stored price-context row for that symbol.
- `liquidity_context.turnover.trading_value_source` and `pre_decider_enrichment_context.trading_value.source` preserve raw/estimated/missing provenance for turnover. Raw PyKRX/KRX trading value is preferred when the enrichment row exists.
- `pre_decider_enrichment_context.quote_orderbook_snapshot.status="stale_eod"` is the expected closed-market shape when the latest completed EOD price context is available and live quote/orderbook rows are not expected.
- `pre_decider_enrichment_context.flow_short_sector_context` is joined from PyKRX enrichment rows. If these rows exist but the block is unavailable, treat that as a pipeline join bug.
- `market_regime_context` is the core-owned buy-posture payload for exec issue kiseyno-AI/kai-trading-exec#140. Missing or stale breadth must remain explicit as `posture="unavailable"` or `posture="stale"` rather than being omitted.
- `decider_data_quality_context` is the compact prompt-safe quality overlay that both deciders can read without re-parsing the heavier raw context blocks. It surfaces source-specific `empty` vs `provider_error` semantics for DART and external news, keeps stale or derived liquidity/intraday inputs explicit, and now marks which gaps are `core_execution`, `supporting_context`, or `auxiliary_context`.
- `macro_context` is included at the response top level and on each symbol item. It carries slow-moving source statuses, freshness, and deterministic `macro_regime_summary` labels for context only; it is not a direct buy/sell signal and is not LLM-generated.
- `recent_external_news` is material-first and bounded for prompt use. Items carry `materiality` (`material`, `noise`, `unknown`), `materiality_reason`, `event_type`, `source_evidence`, and `access_status` (`full_text`, `headline_only`, `paywalled`, `fetch_failed`). Headline-only, paywalled, or fetch-failed items are not full-text summaries, and deciders must not forecast price reaction from news alone. Background/noise items live under a bounded `noise_filter` section.
- `decision_priority.auxiliary_context` is intentionally non-blocking by default. Empty recent news means no captured recent optional context, not automatic event risk.
- `blocks.financials_cashflow.decision_guidance` marks annual-only or missing detailed quarterly/cash-flow detail as confidence-reducing by default unless the trading thesis explicitly depends on those fields.
- Scored `quality`, `advanced_value` and `unified_value` entries in `factor_summary.factor_scores` can include `older_annual_source` when the linked DART business year precedes the previous calendar year. The compact field carries `business_year`, `fs_div`, `receipt_date`, `rcept_no` and `issuer_symbol` through prompt trimming. This describes the annual input independently of daily score freshness. Only newly computed rows with `dart_annual_snapshot_v1` evidence opt in. Legacy rows retain their original input fingerprint. Omission can also mean incomplete source evidence. The field has no automatic effect on scores or eligibility.
- `factor_summary` status values are canonical and machine-readable: `available`, `not_eligible`, `insufficient_history`, `missing_source_row`, `storage_unavailable`, and `not_computed_for_market_date`.
- `factor_summary.signal_features` gives the same compact status/provenance treatment to the persisted `daily_signal_features` row.
