---
name: analysis
description: Distinguish daily publication scope, lineage and value quality.
---

1. Start with daily.stages. Preserve status. An ok result covers the checks performed. A review can reflect findings or stage attention. Neither run_count nor attention_count measures failed jobs. Only missing_proofs names stages lacking validated proof. When any proof is missing, Core skips the proof-based summary, decision and lineage comparisons. Leave those checks unverified. A proof_lineage finding calls for comparing parent runs, cutoffs and decision partitions.
2. Use daily.coverage to report bars and per-role counts in their own scopes. A role can legitimately have an empty partition. Do not assume one decision per bar or equal role counts. In daily.findings, table_coverage counts flagged tables. Other categories can count stages, symbols or role-specific records. Keep counts separate because findings may overlap. Never infer affected symbols or a failure percentage without a matching denominator.
3. Distinguish missing records from invalid_ohlcv, signal_placeholder and price_mismatch. For a mismatch propose comparing the session bar with the stored price and technical context. For score findings suggest verifying the as-of date, availability flag and stated scale. A zero value alone does not prove a placeholder.
4. Separate forecast_unavailable from malformed_forecast and forecast_revalidation. For legacy_rotated_close, suggest verifying the forecast input window and corrected source lineage. The flag alone cannot establish a changed decision or provider failure. When review is needed, prioritize one evidence check in review_notes and state what remains unknown. Never prescribe a backfill or a change to trading logic.
