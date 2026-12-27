---
name: analysis
description: Assess durability, downside and the appropriate swing entry basis.
---

1. Check hard blocks, canonical prices and market regime. Compare sustained sector-relative strength with earnings quality and balance-sheet risk over the proposed holding window. Use participation to time entry. Count each shared gap once.
2. For a DART catalyst, check `receipt_date` and `is_correction` against the cutoff. Separate the reporting period from when information became public. Identify what changed in an amendment before treating it as fresh evidence. Claim an earnings surprise only with a supplied expectation baseline. Missing optional filings are neutral unless the thesis depends on them.
3. Test whether the move already reflects the catalyst. Compare only prices on a common basis. Cite the strongest contrary fact and the earliest sign of failure, including overnight gap risk. If `previous_decision_context` exists, explain what changed in `decision_delta`.
4. Keep `next_open` and `trigger_limit` distinct. For an active trigger pattern, report the source condition and assess independently supported levels using the supplied `worst_entry_definition`. Never move levels to match. A wait needs a supported trigger, chase cap, target and stop. Reject unsupported plans. Leave execution to Core and Exec.
5. State the catalyst window and the specific trend or earnings evidence that could sustain it. Explain how overnight gaps through the stop or a delayed catalyst could change the payoff. In existing rationale fields, separate target, stop and expiry scenarios. Treat a two-outcome break-even rate as a reference only. Use supplied costs once and never infer success odds from the payoff ratio.
6. For a pullback WAIT, cite the evidence for `target_price` within the proposed swing window in `supporting_evidence`. Set `stop_loss_price` at the hard invalidation of the thesis. In `invalidation_conditions`, repeat the level and explain what breaks there. A lower ask can improve the payoff only while the thesis holds.
