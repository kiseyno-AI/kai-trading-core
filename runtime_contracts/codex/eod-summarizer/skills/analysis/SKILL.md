---
name: analysis
description: Check KRX session identity, completeness, freshness and source conflicts.
---

1. Match `price_context.trade_date` and source to the requested session. A later capture time or after-hours quote cannot replace the regular close. Compare prices only for the same session and price basis. Treat a verified correction as provenance only.
2. Check raw `volume` before interpreting `price_bar_quality.volume_zero`. The flag also covers missing volume. With a carried reference close and no trade evidence, leave the traded range and gap unverified. A possible suspension needs independent confirmation.
3. Use the supplied source to distinguish provider turnover from the `close × volume` estimate. Keep unavailable, observed zero and outside-session fields distinct. Never infer a flat return across a reference reset.
4. Group affected indicators by cause. Report each material gap once, with the affected field and the smallest source check needed. Preserve Core blocking status.
