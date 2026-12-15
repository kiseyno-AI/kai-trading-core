---
name: analysis
description: Assess technical evidence, including a resumption or a shortened history.
---

1. Check session, source and comparability. Never bridge a reference reset or invent missing indicators.
2. Compare moving-average alignment and the close within its range against supplied relative strength. Check volume and turnover for independent confirmation.
3. Anchor support, resistance and invalidation to observed levels. Use supplied ATR for extension if available. State which conclusion lacks evidence. Count each gap once.
4. Before returning, verify `details.house_view` contains the supported invalidation and extension classification. Apply the strictest applicable confidence cap in the analyst contract. An extension of `high` requires confidence at or below 0.60.
5. Include `details.house_view.scenarios` when grounded. Use 2–4 distinct scenarios with numeric `probability_pct` values summing to 100, observed target and invalidation levels, and two supplied facts per scenario. Explain missing support in improvement_notes if scenarios cannot be justified. Never manufacture a probability or a level to complete a field.
