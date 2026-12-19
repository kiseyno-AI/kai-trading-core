# Offline KRX price coverage

Run from `apps/api` with trusted local files. There is no download, trading,
broker, operational database or daily process dependency. Keep the files,
manifest, reports and SQLite outputs private and outside the checkout.

Supply a SHA-256 manifest from independently verified sources. Its lines have a
hex digest, whitespace and one relative label. Use `marcap-YYYY.csv.gz` from
2010 through the chosen stock year in `$STOCKS`, and
`year_ks11/YYYY.csv` and `year_kq11/YYYY.csv` from 2010 through the index cutoff
year in `$INDICES`. The stock cutoff defaults to 2014. The index cutoff is an
explicit date. Match compressed bytes before decompression. Do not regenerate
a trusted manifest from an unverified download.

```sh
umask 077
mkdir "$NEW_ARCHIVE"
python -m app.krx_archive.historical_prices --stocks "$STOCKS" --indices "$INDICES" \
  --manifest "$MANIFEST" --through 2026-12-18 --stock-through-year 2021 \
  --output "$NEW_ARCHIVE" --peers "$HISTORY" --kind "$KIND" > "$REPORT"
```

The [research archive](KRX_RESEARCH_ARCHIVE.md) must already contain
`bars.sqlite3` and `index_closes.sqlite3` under `$HISTORY`. The optional
`--kind` path points to a sealed KIND actions database. Use a fresh absolute
output directory for each new source set. The command publishes
`historical_prices.sqlite3` only after import and an integrity check. A matching
manifest and horizon reuse the stage after rechecking source bytes. Comparisons
read existing evidence separately.

* The stock rows cover KOSPI and KOSDAQ from the two validated market IDs.
  KONEX is excluded. The stock series retains the source prices, share count,
  market capitalization, volume and turnover. A changed code, duplicate key
  or malformed numeric record fails the import. Zero fields, inconsistent
  OHLC and off-calendar rows remain outside the usable sample.
* The extension through 2014-01-10 and full windows report observed and usable
  days, row counts and separate date lists for missing, unexpected and
  entirely unusable sessions. One valid observation establishes a market-day,
  never a complete instrument universe or proof of tradability.
* Compare index levels with the sealed KIS observations by market and date.
  The 2014 comparison uses common usable market, code and date triples. Equal
  closes do not identify a corporate action or guarantee comparable prices
  on other dates. Never concatenate these prices with an adjusted panel.
* KIND delistings are retrospective labels. Count prior usable prices within
  365 calendar days, excluding the event day, separately for exact name and
  code, code alone, and no observation. The prior window is truncated at
  the archive start. Event-row pairs need not be unique price observations.
  Identical names and codes do not establish ISIN continuity, delisting
  proceeds, publication time, or a return series. No inference of a total
  loss follows from missing prices.
