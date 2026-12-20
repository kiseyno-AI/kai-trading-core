# Research-only annual analyst panel

Use reviewed, authorized, first-party broker reports in an isolated directory.
Record the house's own full-year forecast. Exclude vendor consensus fields,
issuer guidance, target prices, interim numbers and repeated analyst summaries.
Check the DART corporate identifier, share class, December year-end, statement
scope and displayed units against the issuer's filings before recording facts.
Keep the source reference, publication date and actual observation time.
Do not backdate a newly collected estimate to its report date.

Supply UTF-8 CSV with the following header.

```csv
broker,reference,published_on,seen_at,symbol,corp_code,period_end,scope,metric,amount_krw
```

- Use one stable lower-case broker ID per independent house. Check affiliations
  and aliases manually. Use an HTTPS reference without private query parameters.
  The CLI reads local files only. It cannot authenticate the publisher, dates,
  independence, scope, completeness, withdrawal status or usage rights.
- Use ISO dates, an offset-aware observation timestamp and an explicit snapshot
  cutoff. Include verified active estimates only. Use whole KRW, CFS and
  either revenue or operating_income. Omit missing or withdrawn items from
  the snapshot. Always create a fresh snapshot for each observation.
- For each issuer, period and metric, use the latest observed report per
  house issued up to 90 calendar days ago. Conflicting amounts on the same
  report day fail validation. Exclude observations after the cutoff and
  completed years. Require at least two houses. The output is the sample
  median, with the sorted panel membership encoded in the source.
- The output becomes available at the snapshot cutoff in Seoul. A historical
  run must select a snapshot valid at its own cutoff. Never carry estimates
  between snapshots or interpret missing membership as a zero. A one-time
  two-house estimate cannot support revision or market-wide inference.

From apps/api, use fresh private input and archive directories and a reviewed
snapshot outside Git. A failed conversion must stop the import.

```sh
umask 077
python -m app.krx_archive.analyst_evidence --reports "$REPORTS" --as-of "$CUTOFF" \
  > "$INPUTS/consensus.csv" &&
python -m app.krx_archive.history supplements --input-dir "$INPUTS" --archive "$ARCHIVE"
```

See [DART comparisons](KRX_EARNINGS.md) for the exact metric and source
contract. Only compare a panel verified at period end with the corresponding
first eligible original annual report. No runtime, model or order path consumes
this snapshot automatically.
