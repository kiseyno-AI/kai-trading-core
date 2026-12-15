---
name: analysis
description: Assess technical evidence, including a resumption or a shortened history.
---

1. Check session, source and comparability. Never bridge a reference reset or invent missing indicators. Read the supplied regime and relative strength before interpreting the stock.
2. Compare `technical_snapshot.ma_alignment` with `return_5d` and `return_20d`. These windows overlap. Explain any disagreement. Check a breakout against the prior high using the close. With no prior range, `breakout_20d=false` leaves the breakout unverified.
3. Check `volume_ratio_20d` against where the session closed within its range. High activity with a weak close leaves continuation unconfirmed. This ratio compares volume to its own average. Never count `close × volume` as separate confirmation or infer buying pressure from volume alone.
4. Anchor support, resistance and invalidation to observed levels. Use supplied ATR for extension if available. State which conclusion lacks evidence. Count each gap once.
5. Before returning, verify `details.house_view` contains the supported invalidation and extension classification. Apply the strictest applicable confidence cap in the analyst contract. An extension of `high` requires confidence at or below 0.60.
6. Include `details.house_view.scenarios` when grounded. Use 2–4 distinct scenarios with numeric `probability_pct` values summing to 100, observed target and invalidation levels, and two supplied facts per scenario. Explain missing support in improvement_notes if scenarios cannot be justified. Never manufacture a probability or a level to complete a field.
