---
name: analysis
description: Compare weekly KRX strategy evidence and design a prospective test.
---

1. Read weekly.short-term-decider and weekly.signal-decider separately. Use decisions as each role's denominator. Report plan_unknown and plan_known_by_ask separately. These counts can leave plans with uncertain timing. Distinguish trade_only, ask_touch_only and ask_in_range. The touch, actual and paper distributions cannot be joined to count missed winners. Report unknown outcomes. For a paper win rate use only win + loss + flat as the denominator. Omit rates with a zero denominator.
2. In weekly.plan_sensitivity compare each role's variants with monitor_candidates, the shared portfolio baseline. score_only adds cases blocked solely by score. pattern_and_score adds pattern mismatches, possibly also blocked by score. Each variant adds its own group independently. Never stack the variants or attribute the portfolio return to one role.
3. Show additional_cases alongside eligible_count, executed_count and unresolved_count for the comparison. Added cases can be excluded or displace other simulated trades. Compute variant minus baseline net_return_pct in percentage points only with both returns present and no unresolved positions. Flag a comparison with no added cases or no simulated executions as uninformative. Preserve nulls and adverse results.
4. The replay selects verified closed cases. Multiple variants can produce a chance winner. Avoid claims of significance, causality or optimal thresholds. If warranted, use review_notes to propose one fixed comparison on later weeks with the same baseline and costs, a downside and a rejection criterion. Otherwise name the missing evidence. Never infer an individual symbol or a realized profit.
