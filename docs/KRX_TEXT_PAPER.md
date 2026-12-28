# Isolated text evidence and paper trading

These commands run in an independent checkout under apps/api. No service imports the research commands. They have no path into live prompts, order generation, broker requests, daily stages, completion status or recovery. Do not send raw titles, credentials or market data to Git. Do not mix an experimental vintage with observations collected by the running archive.

## Capture and preview

Create an absolute owner-only private directory on the research volume. Place an as-of symbol dictionary in names.json with a day (YYYY-MM-DD, strictly before the target session) and a symbols mapping from code to official name. Refresh it after corporate name or listing changes. Unmatched titles are omitted. Supply Core database settings through the existing environment. A read-only account is preferred. The source uses one bounded read-only transaction. No migrations are needed.

    python -m app.krx_archive.text_shadow --root "$PRIVATE" --live "$LIVE"

Use an independent low-priority OS timer at 15-minute intervals during 03:00–06:30 KST. The last half hour only completes a pending local export. The program checks the time and terminal Core live snapshot before doing work. The first successful invocation captures new versions, the next publishes a paper packet after a conservative release interval. Only one successful capture is needed per date. Holidays have no packet. Removing that timer stops all work. An unavailable SSD, busy pipeline or missing snapshot cannot delay trading. The command writes capture/news.sqlite3, a dated capture receipt, and a dated paper.json. Only the standalone snapshot command can be used for initial manual bootstrap.

    python -m app.krx_archive.text_snapshot --output "$PRIVATE/capture"

The local archive stores the first version observed and later changes. A late link or later classification can never move local availability earlier. Select available_at strictly before the decision cutoff and only then select the last eligible version. Historical source times alone are insufficient proof. The initial import must fit the 60-second streaming budget and the 15-second statement timeout. Monitor the first run before enabling the timer. The incremental query revisits arrivals and audits a rotating page of IDs. Edits between observations cannot be recovered. Current Core ingestion frequency and its HTTP use are unchanged.

The optional --online-gpr flag permits one attempt per ISO week after Tuesday 18:00 KST to collect the [Caldara and Iacoviello daily geopolitical risk series](https://www.matteoiacoviello.com/gpr.htm), which updates weekly. The job preserves vintages in the private gpr directory. Use the latest snapshot observed before the cutoff. Omit stale data. No broker or exchange credentials are used. A provider error is recorded separately.

Short-term context spans one session and signal context spans five. A title must mention the mapped company. News counts, event categories and changes against complete 7- and 30-day histories are observations. Hypothetical industry exposure comes from the most correlated sector ETF and does not establish company revenue exposure. Missing coverage is distinct from zero events. The packet contains no model scores, prices or trading authority. Signals stay empty because forward evidence is insufficient. There is no production opt-in switch.

## Reproduce research

Use a private, reviewed bundle. research.npz must contain ordered exchange dates (days), board-qualified codes, raw time-by-security opened and closed arrays, price-index io/ic and ETF ko/kc, integer signal positions t, packed offsets into symbol and sector positions, sector ETF names, and the numeric design x. Its first eight columns contain an intercept and lagged market data. No pickle inputs are accepted. Each signal uses data available through its close, and the next morning's eligible text. Validate corporate actions, symbol histories, input digests, source times and release assumptions before packing.

Supply dated event CSVs with day,symbol,n,risk,direction,contract,financing,pledge using text_panel.daily_events and stock_features. The observed variant reads confirmed.csv, observed.csv and market.json. The vintage and revised variants read filing.csv, public.csv, extended.json and global/all_vintage.csv or global/all_series.csv (day,series,value,available_day). Generate the JSON date mappings with text_industry.industry_features. For estimated two-day release lags preserve calendar days in the industry window, including weekends. Use the next eligible session for stock placement. Keep provider revisions and locally timestamped data separate. For [DartLab](https://huggingface.co/datasets/eddmpython/dartlab-data), credit eddmpython, CC BY 4.0, and record filtering and transformations in the private source manifest.

    python -m app.krx_archive.text_replay "$BUNDLE" --variant vintage --horizon 20 --train-from 2020-01-01 --first 2023-01-03 --last 2026-12-17
    python -m app.krx_archive.text_replay "$BUNDLE" --variant observed --horizon 5 --train-from 2026-09-11 --first 2026-11-02 --last 2026-12-17

Repeat with --variant base for the matched quantitative control. Earnings after the signal cutoff cannot enter fitting. Two rolling regressions estimate excess return and a 10% downside event over the holding horizon. A broken exit is an adverse outcome and missing return. A missing entry contributes to neither target. The rolling normal equations are reconstructed from scratch per run. Compare against direct fits when extending the historical range to detect accumulated roundoff. Annualized claims and live trading decisions cannot follow from these overlapping windows.

Results compare initial ETF holding, changing ETF allocation, individual stocks with cash, ETF substitution for unused slots and a mixed portfolio with above-average downside estimates reducing stock allocation. Only ETF changes trade in the mixed account. Costs are stress assumptions shared with the replay archive. Uncertain exits have a loss and recovery scenario. Dividends, cash yield and order book depth are excluded. Verify source changes, fee sensitivity, entry cohorts, missingness and dependence on single events before any future experiment.

## Sector, contract and dilution trials

Use the unchanged vintage bundle above and two private CSV extracts. The contracts
file contains date, symbol, amount_krw and sales_pct. Use original disclosures,
excluding cancellations and amended amounts, and check percentages against the
reported sales denominator. The equity file contains date, symbol, kind and
dilution_pct. Supply a positive percentage of additional common shares relative
to the **prior** outstanding common share count. Supported kinds are paid_plan,
cb_potential, bw_potential, cb_claim and bw_claim. Preserve six-character symbols,
use KST publication dates, and exclude ambiguous issuer or share classes. When
receipt is later, use the later date. Reconstructed dates are research estimates.

From a loaded panel with its training start already applied, run the comparison
in an isolated process. Keep dates, allocation, cost and horizon identical.

```python
import csv
import numpy as np
from app.krx_archive.text_replay import mixed_features, simulate
from app.krx_archive.text_trials import company_inputs, trial_inputs, veto_mask

with contracts.open() as sales, equity.open() as shares:
    raw = company_inputs(data, csv.DictReader(sales), csv.DictReader(shares))
mixed = mixed_features(root, data, 'vintage')
sectors, numeric, risk = trial_inputs(data, mixed, raw)
common = dict(first='2023-01-03', last='2026-12-17', minimum=252)
control, _ = simulate(data, **common)
filtered, _ = simulate(data, blocked=veto_mask(raw, risk), **common)
for features in (sectors, numeric, np.column_stack((sectors, numeric))):
    inputs = dict(data, x=np.column_stack((data['x'], features)))
    result, _ = simulate(inputs, **common)
```

Each release takes effect the next session and decays by 25% per session for
five sessions. Maxima are independent per axis and never imply a single combined
contract. Potential ownership loss is new shares divided by the enlarged total.
Keep proposed issuance, convertible or warrant capacity and exercised rights
separate. These are exposures, not confirmed listing dates. A veto uses the
largest of the three decayed percentages at 10%, or headline risk of 0.50.
The broad sensitivity uses 5% or 0.25. Freeze cutoffs before comparing returns.
Contract values and sales ratios only enter the fitted model. The original weights of rejected stocks
stay in cash. Zero contribution cannot establish that no event occurred.

International changes interact with centered sector ETF membership by session.
These are rolling co-movement groups, not legal industry classifications. The
model fits distinct loadings on geopolitical acts, threats and trade uncertainty.
For exploratory timing, etf_paths takes a periods-by-strategies weight matrix,
one ETF open per period and periods-by-days closing marks. Freeze weights before
each open. Never treat staggered paths as independent trials or select the best
of many in-sample signals for trading. No scheduled command consumes the trials.

See [the independent daily KODEX 200 comparison](KRX_FORWARD_ETF.md) for the forward-only accounts.

## Optional original documents

The private daily archive retains eligible same-session material filing names
and downloads up to 20 main documents per session after existing jobs.
These share the 60-request document budget with distribution lookups.
When more than 20 receipts qualify, the first ten slots follow receipt hash
order across all eligible filings. The next ten prefer original filings
with only one eligible receipt for that issuer. Ties and unused slots follow
the same hash order. This second group is selective and must not be used to
estimate the prevalence of events. Amendments retain separate receipt numbers.
The text export checks the receipt and document digest,
then uses the later of the observation and the end of the displayed minute.
It exposes the 8-digit issuer code to prevent guessing a listed symbol.
A missing document does not mean the issuer made no disclosure.

Naver search provides a headline and snippet. Full article ingestion requires
separate rights. An authorized source may deliver a single owner-only
`incoming/YYYY-MM-DD.jsonl` inside the private text root before that
morning's capture. Supply at most 1,000 rows and 4 MiB in total.
Each row must include the following fields.

| Field | Meaning |
| --- | --- |
| article_id, url_hash | Numeric Core news ID and lowercase SHA-256 of its exact URL, both present in the local stock archive |
| source, licensed | Provider identifier and explicit boolean true for authorized storage |
| released_at, body | Timestamp with UTC offset and article text of 80 to 100,000 characters |

No URL is fetched. Conflicting deliveries for one ID in the same batch are
excluded. The first capture freezes that day's accepted batch. A changed body
in a later batch has a new observation time. The paper packet's `documents`
lists eligible references over 14 calendar days. Use the matching archive ID
and URL hash with the stock association available at the same cutoff before
attributing an article. The full text stays private and untrusted. The
industry series continues to deduplicate across topics and retain corrections.
Neither the presence nor the absence of an original creates a trading signal.

Use the physical private root path without symlinks. Check the daily
`YYYY-MM-DD/status.json` failures for `material-index` if the filing index
cannot be validated. A conflicting receipt prevents that material batch
from publishing. Existing collectors run first. Check the text capture's
`licensed` field and the paper packet's `documents.invalid` counter before
interpreting coverage. An invalid file or a missing provider is a data gap.
