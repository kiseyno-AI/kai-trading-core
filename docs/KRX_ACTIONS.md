# KRX listing events and issuer evidence

This read-only research path takes local, authorized KIND Excel downloads. Keep
the source, acquisition time and results on a private research volume. Use the
same date range, all markets and all listing types for the first two exports.
Keep dates at or before the last completed session. The third export can have
a shorter range. Supply these exact filenames.

| File | Public source | Treatment |
| --- | --- | --- |
| listings.xls | [New listings](https://kind.krx.co.kr/listinvstg/listingcompany.do?method=searchListingTypeMain) | New listings and relistings retain their listing day. |
| delisting.xls | [Delisted companies](https://kind.krx.co.kr/investwarn/delcompany.do?method=searchDelCompanyMain) | Delisting day with unknown settlement. |
| changes.xls | [Stock issuance history](https://kind.krx.co.kr/corpgeneral/stockissuelist.do?method=loadInitPage) | Select changed listings (변경상장). The exchange date may be proposed. |

From `apps/api`, use existing private absolute directories. No downloads,
KIS requests, SQL service access or trading permissions are involved.

```sh
umask 077
python -m app.krx_archive.actions --input-dir "$INPUTS" --archive "$RESEARCH"
```

The command reads the EUC-KR HTML tables in the exports. Malformed scopes,
the 3,000-row export boundary and inconsistent transfer pairs fail before
publication. Check the web totals against each file. An intact file alone
cannot prove completeness. Capture smaller intervals into separate roots
when required. The SHA-256 values in the immutable archive metadata identify
each input. Use a fresh root for any change in the source files.

Read `actions.sqlite3` with `history.read_archive` and
`supplements.as_of(db, 'actions', cutoff)`. The cutoff must include a UTC
offset. Unknown publication times defer availability to the first import.
This retrospective source can audit outcomes and universe coverage. A model
at an earlier cutoff cannot use the snapshot to select symbols. Join
`kind_details` by event ID only after the cutoff check. Issuer names and
remarks can reflect later names. Event IDs are local to this capture.

An exchange transfer requires matching evidence for the same code and day
on both sides. Such records are in `kind_transfers` only. Rows in
`kind_issues` retain a proposed day, change in share count, face-value label
and reason. Restrict each table by `known_at` before analysis. These records
supply no confirmed split ratio, proceeds or merger date.

A code can return to trading after delisting, including on the same day
following a SPAC merger. Verify listing episodes, identifiers, actual session
membership and continuity independently. Never assign a permanent exclusion
or a zero payout to a short code. Record independently verified merger, split,
suspension and resumption dates via the [supplemental CSV path](KRX_RESEARCH_ARCHIVE.md#supplemental-inputs).
Use the specific filing URL as the source and preserve its as-of time. If only
the filing date is certain, defer availability to the next Korean calendar day.
Keep revisions and cash settlements separate. Never apply a split twice to
an already adjusted series.
