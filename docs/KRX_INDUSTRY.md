# Monthly Korean industry evidence

Use the [offline archive](KRX_RESEARCH_ARCHIVE.md) with the OECD's Korean monthly
[short-term statistics revisions](https://sdmx.oecd.org/public/rest/dataflow/OECD.SDD.STES/DSD_STES_REVISIONS@DF_STES_REVISIONS/4.0?references=all)
and [production indices](https://data-explorer.oecd.org/vis?df%5Bag%5D=OECD.SDD.STES&df%5Bid%5D=DSD_STES%40DF_INDSERV).
The converter reads local CSV files only. It does not register a job or contact a provider.

| Output series | Korean source measure | Earliest permitted use |
| --- | --- | --- |
| KOR_EX_YOY, KOR_IM_YOY | Total merchandise exports and imports in KRW | Monthly edition |
| KOR_PRVM_BTE_YOY | Production volume index excluding construction | Monthly edition |
| KOR_TOVM_G47_YOY | Retail volume index excluding motor vehicles and motorcycles | Monthly edition |
| KOR_PRVM_C_YOY, KOR_PRVM_F_YOY | Manufacturing and construction volume indices, calendar and seasonally adjusted | Verified capture |

The output unit is percent, computed as 100 times the ratio to the same month
a year earlier minus 100, rounded to six decimals. Both values come from the
same edition. A change of index base between editions must never be interpreted
as growth. The date identifies the end of the observation month. Estimated
inputs and zero denominators produce a blank value. A reported zero numerator
remains valid. Each edition covers comparisons from twelve months after its
first observation through its last. A missing month on either side of a pair
inside that interval produces an explicit blank, superseding any older growth
estimate. No gaps are inferred outside that interval.

The OECD edition identifies the publication month, without an intraday release
time. For historical editions the research convention allows use from 00:00
UTC on the second day of the following month, allowing one extra day for
international time zones. A verified local capture can prove earlier availability
of the specific values it contains. If two editions first become available
together, keep the later edition. The latest manufacturing and construction
indices have no revision history in this input. Never backdate them. Use
`app.krx_archive.supplements.as_of(db, 'industry', cutoff)` with an aware cutoff.
Each observation can have many revisions. Count unique months separately.
These national indicators cannot establish individual product exports,
company sales or sector-specific order backlogs.

## Reproduce from authorized public downloads

Use a new private absolute directory `ROOT` on the research volume. Follow the
[OECD API policy](https://www.oecd.org/en/data/insights/data-explainers/2024/09/api.html)
and [data terms](https://www.oecd.org/en/about/terms-conditions.html). Save either
or both of the following CSV exports under `$ROOT/raw`. Retain the request URLs,
receipt times and the raw files outside Git.

- [vintages.csv](https://sdmx.oecd.org/public/rest/data/OECD.SDD.STES,DSD_STES_REVISIONS@DF_STES_REVISIONS,4.0/KOR.M.PRVM+TOVM+EX+IM...?startPeriod=2010-01&format=csvfile)
- [production.csv](https://sdmx.oecd.org/public/rest/data/OECD.SDD.STES,DSD_STES@DF_INDSERV,4.3/KOR.M.PRVM.IX.....?startPeriod=2010-01&format=csvfilewithlabels)

Set `CAPTURED_AT` to the verified completion timestamp of the last download in
ISO 8601 with timezone. If uncertain use the current time. Run from `apps/api`.

```sh
umask 077
mkdir "$ROOT/inputs" "$ROOT/archive"
python -m app.krx_archive.industry --raw "$ROOT/raw" --input-dir "$ROOT/inputs" \
  --captured-at "$CAPTURED_AT" > "$ROOT/receipt.json"
python -m app.krx_archive.history supplements --input-dir "$ROOT/inputs" --archive "$ROOT/archive"
```

The receipt includes SHA-256 digests for the raw bytes. The converter checks
series dimensions and publishes a new `industry.csv` without replacing earlier
outputs. The archive ties each revision to the supplement file digest. If
source definitions change, verify them against OECD metadata before updating
the converter. New vintages require a separate archive. Credit OECD as the
source and identify the year-over-year transformation in derived work.
