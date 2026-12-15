---
name: analysis
description: Check KRX session identity, completeness, freshness and source conflicts.
---

1. Check dates and sources for price, turnover, market state and derived fields. Distinguish the regular close from a fallback or a later quote.
2. Separate observed zeroes, unavailable values and fields outside the session scope. Treat a verified correction as provenance only.
3. Group affected indicators by cause. Report each material gap once, with the affected field and the smallest check needed. Preserve Core blocking status.
