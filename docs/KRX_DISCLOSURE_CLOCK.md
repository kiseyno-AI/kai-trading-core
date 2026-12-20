# DART disclosure minute audit

The [OpenDART filing search](https://opendart.fss.or.kr/guide/detail.do?apiGrpCd=DS001&apiId=2019001)
returns a calendar receipt date. DART also displays a time on its public
recent disclosure lists. The [general list](https://dart.fss.or.kr/dsac001/mainAll.do)
and [ownership reports](https://dart.fss.or.kr/dsac001/mainO.do) cover distinct
filings. Inspect both to measure a day's coverage.

## Run offline

Keep trusted unmodified UTF-8 list pages in a private directory outside Git.
Use the initial page or a subsequent list page containing the day heading,
table and pagination footer. The input archive must contain a closed
[filings.sqlite3](KRX_EARNINGS.md). From the API service root run

```sh
umask 077
python -m app.krx_archive.disclosure_clock --archive "$ARCHIVE" "$PAGES"/*.html > "$PRIVATE/clock.json"
```

The command makes no network requests. For each page it reports a SHA-256
digest, calendar date, section, page number, row count and advertised section
total. The audit accepts partial samples. Check the full index range in each
section before claiming complete list coverage. Duplicate pages, duplicate
receipt numbers, changed section totals, malformed tables and inconsistent
page lengths abort the batch. The supported lists use 100 rows per full page.

## Evidence and limits

- A match requires the receipt identifier and corporation identifier in the
  list links, a dated archive event for that pair and an archived symbol.
  The list day, displayed receipt day and receipt prefix must agree. Ambiguous
  dates are counted separately from unmatched events.
- Each match contains the receipt number, corporation code, symbol and the
  DART list minute in Seoul time. For example, `2026-12-18T15:29+09:00`
  identifies a minute. No assumption is made about seconds, first public
  visibility, earliest preliminary results, or when the local collector
  received the notice.
- These timestamps are supplementary evidence. Existing financial metric
  availability, revision ordering and forecast cutoffs remain unchanged.
  A later historical lookup cannot prove that a decision had those values.
  No agent, daily pipeline, broker or order behavior depends on this report.
