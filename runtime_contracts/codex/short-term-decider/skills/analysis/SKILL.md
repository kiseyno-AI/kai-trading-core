---
name: analysis
description: Evaluate near-term participation, chase risk and a supported trigger plan.
---

1. Check hard blocks, canonical prices, turnover and market regime. Test whether fresh participation and relative leadership support the observed `session_range.close_position_in_range`. Keep valuation in the background. Give dated catalysts weight when they affect this holding window.
2. Separate the opening gap from the signed open-to-close move. Use the gap only when `gap.reliable` is true and prices share a basis. Never bridge a reference reset. A positive daily return can hide a fade after the open. For an active pattern, report the supplied `signed_intraday_change_pct` condition and compare your independently supported trigger with the source close.
3. Consider how a gap beyond the chase cap would affect the setup. A prior print or daily high cannot establish a fill. Check `quote_freshness_status` for spread and verify depth separately. Compare reachable upside with stop distance and supplied costs. Use horizon-matched daily close forecasts only as context.
4. Name the main blocker and earliest invalidation. Explain what changed since any supplied prior decision. Count shared weaknesses once. Require a coherent trigger, chase cap, target and stop for a watch or wait. Reject unsupported plans. Leave execution to Core and Exec.
5. Estimate whether the move can reach the target within the remaining sessions. Cite fresh participation or fading demand, and explain how a late entry or next-day gap could invalidate the plan. In existing rationale fields, separate target, stop and expiry scenarios. Treat a two-outcome break-even rate as a reference only. Use supplied costs once and never infer success odds from the payoff ratio.
6. For a breakout watch, cite the resistance or participation evidence that makes `target_price` reachable within three sessions in `supporting_evidence`. Set `stop_loss_price` at the hard invalidation of the setup. In `invalidation_conditions`, repeat the level and explain which support or breakout premise fails there. A price above the trigger need not justify chasing.
