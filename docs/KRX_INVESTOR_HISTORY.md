# Investor activity and pension disclosures

The research archive has two independent samples. Each is read from private,
immutable local files. There is no scheduled provider request or live plan update.
Run from `apps/api` and choose a new private output directory per input version.

## Daily investor and short-selling evidence

Use the [backup flow projection](KRX_RESEARCH_ARCHIVE.md) with a trusted
PostgreSQL backup containing `symbols` and `daily_pykrx_enrichment_rows`.
The dump reader never runs SQL from the backup.

```sh
umask 077
python -m app.krx_archive.history flow --dump "$DUMP" --archive "$NEW_ARCHIVE"
```

For a publication cutoff in Korea, first restrict each table to rows with
`available_date <= :day`. Preserve provider, market and exact scope. In
`flow_investors` a null symbol means a market total. The pension category
includes the provider labels `연기금 등`, `연기금등` and `연기금`. Check for
duplicate aliases within each observation before doing any aggregation. Keep
market totals separate from individual-stock group values. Use each provider's
reported units and compare volume only when the reference session matches.

An older projection omitted the label containing a space. Existing snapshots
are sealed by backup identity. To include these rows, rebuild the flow projection
from the retained backup in a **fresh** directory. Reusing the same directory
will return the existing snapshot.

`flow_foreign` measures ownership, `flow_shorts` records trading activity, and
`flow_balances` requires an explicit earlier balance reference date. The three
dates of a balance are the position date (`as_of_date`), observation session
(`market_date`) and first usable day (`available_date`). A missing reference
date is counted in `undated_balances`. An explicit zero is valid.

## Year-end pension holdings

Use official CSV editions of [National Pension Service domestic stock holdings](https://www.data.go.kr/data/3070507/fileData.do).
Save each original CP949 file as `nps_YYYY1231.csv` in a private input directory.
Only accept disclosures whose title or metadata identifies the year-end period.
Keep each edition's portal details for provenance. Supply a trusted UTF-8
`releases.csv` with header `period_end,published_on,rows,sha256` and one line per
year. Record ISO dates, the number of data rows, and the lowercase SHA-256 of
the original bytes. Use the later of the publication and correction dates for
that exact file. When publication is uncertain, use the acquisition date.

```sh
python -m app.krx_archive.investor_history --input-dir "$NPS" --archive "$NEW_ARCHIVE"
```

`pension_holdings.sqlite3` keeps the original reporting names, valuation in
hundreds of millions of KRW, percentage portfolio weights when explicitly
labeled, percentage ownership and file hashes. Some older editions omit
the weight unit. In that case `portfolio_pct` is null. Values rounded to
zero stay zero. Missing serial numbers carry no economic meaning.

`holdings_as_of(db, day)` selects one complete publication eligible at the start
of the supplied Korean date. Eligibility begins the day after publication.
The source has no stock codes. Joining by a current company name can introduce
look-ahead and identity errors. Require independent historical identifier
evidence before joining holdings to prices. An annual position change can
reflect corporate actions and must never be substituted for daily pension
purchase volume.
