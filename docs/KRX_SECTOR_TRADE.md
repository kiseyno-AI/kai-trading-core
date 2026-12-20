# Korean product trade in the offline research archive

The converter accepts local files in a fresh private directory. It makes
no requests and has no connection to the daily pipeline, agents or orders.
Keep the original bytes, download times and request parameters outside Git.
Use separate archives for each capture. Always query the supplement through
`app.krx_archive.supplements.as_of` with an aware cutoff.

## Sources

- [UN Comtrade](https://uncomtrade.org/docs/un-comtrade-api/) provides Korean
  world exports in [current US dollars](https://uncomtrade.org/docs/conversion-factors-and-current-constant-value/).
  Save one original preview JSON response per period as `YYYY.json` for annual
  or `YYYYMM.json` for monthly data. Use [small queries](https://uncomtrade.org/docs/what-is-data-preview/)
  and honor provider limits. Select goods, original HS classification, reporter
  410, both partners 0, flow X, transport 0 and customs C00. The converter
  requires the [FOB value](https://uncomtrade.org/docs/trade-valuation/) to match
  the primary value. HS headings can be aggregates of more detailed records.
  Weight or quantity estimates are ignored. Keep annual and monthly totals
  separate as they can differ following revisions.
- [Eurostat Comext](https://ec.europa.eu/eurostat/web/international-trade-in-goods/database)
  records imports into the fixed EU27 area from Korea. Save this
  [monthly SDMX CSV](https://ec.europa.eu/eurostat/api/comext/dissemination/sdmx/2.1/data/DS-045409/M.EU27_2020.KR.2710+3002+3004+3304+7208+8471+8507+8541+8542+8703+8708+8901.1.VALUE_IN_EUROS?startPeriod=2010-01&format=SDMX-CSV)
  as `eurostat.csv`. [Flow 1](https://ec.europa.eu/eurostat/api/comext/dissemination/sdmx/2.1/codelist/ESTAT/CXT_EU_FLUX/1.0)
  represents imports. The EU series uses euros. Never add it to Korean world
  exports or use it to fill a missing Korean total.

Both sources support the same selected four-digit product headings in this
converter. They cover petroleum products (2710), biological products (3002),
medicaments (3004), beauty products (3304), hot-rolled steel (7208), computers
(8471), electric accumulators (8507), semiconductor devices (8541), integrated
circuits (8542), passenger vehicles (8703), vehicle parts (8708) and transport
vessels (8901). Product headings do not directly measure individual company
sales or orders. Review classification changes before any multi-year analysis.

## Import

Use either or both sources. Supply an absolute `ROOT` and set `CAPTURED_AT`
to the timezone-aware ISO timestamp when the last verified download completed.
If unsure, use the present time. These snapshots can contain revisions.
The converter assigns the capture instant to the entire batch because the
original publication times of these values are unverified. Do not backdate
values to month-end for a historical trading test.

Run from `apps/api` with the prepared files under `$ROOT/raw`.

```sh
umask 077
mkdir "$ROOT/inputs" "$ROOT/archive"
python -m app.krx_archive.sector_trade --raw "$ROOT/raw" --input-dir "$ROOT/inputs" \
    --captured-at "$CAPTURED_AT" > "$ROOT/receipt.json"
python -m app.krx_archive.history supplements --input-dir "$ROOT/inputs" --archive "$ROOT/archive"
```

The receipt includes raw SHA-256 digests. An existing `industry.csv` is never
replaced. Compare the actual coverage of each requested product and period
with your manifest. Missing headings have no rows. The converter emits Korean
year-over-year growth in percent only when the previous period matches the
same frequency, heading and HS edition with a positive base. Missing growth
is blank. Eurostat provides levels only, as this extract does not identify
the HS edition for each observation.
