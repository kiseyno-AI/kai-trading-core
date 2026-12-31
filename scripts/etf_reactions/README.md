# Prospective ETF reaction observations

This optional research command is independent of Core schedules, decisions, accounts and orders. Run it in a private user session with the deployed Core Python environment. It discovers the immutable Core release through the local API launch agent. Do not put the state directory or exported data in Git.

```sh
export KAI_REACTION_STATE="$HOME/.local/state/kai-etf-reactions"
python -I -B observe.py once
python -I -B observe.py poll
python -I -B observe.py export --since 2026-12-30T09:00:00+09:00 --as-of 2026-12-30T16:00:00+09:00
python -B -m unittest discover -s . -p 'test*.py'
```

Use a 60-second local scheduler for poll. It skips reads for about five minutes outside 08:30–15:45 KST on weekdays. State requires an owner-only directory (0700) and private SQLite files (0600). Stop the independent scheduler to suspend collection. Sleep or unavailable storage leaves gaps. There is no historical fill.

Reads are limited to the local PostgreSQL news and dashboard tables in a read-only snapshot. The first sample reads at most 1,024 recent articles. Further samples read up to 1,024 new IDs and revisit up to 64 recent IDs. Older changes outside the 8,192-ID tail and upstream duplicate suppression can hide edits. Preserve publication, first seen, creation, update and capture times separately. The anchor is the latest of first seen, creation and update. A batch timestamp does not prove the time of a public surprise. Changed titles or publication times form new versions. SQLite retains titles locally. Export omits them.

Only records available by the requested cutoff enter the export. The baseline is already recorded at the anchor, strictly earlier in source time and within 90 seconds. The 5/30/60 minute outcomes use the first sample at or after each target within 90 seconds on the same KST date. Unknown or conflicting clocks and series changes cannot become zero returns. These are correlated event observations. Never use the outcomes as contemporaneous features.

The optional KAI_KIS_MARKET_FEED=1 setting enables two quote-only GETs when the local KOSPI leg is verified and fresh. It reuses the valid Core token and shared REST limiter. There is no login, retry loop or token refresh. Each series has a 60-second minimum interval and a 930-second failure pause. Broker HTTP or application errors pause both. The daily futures master is requested at most once per session and rejects ambiguous expiries. The KOSPI 200 front contract and USD/KRW KMB records keep the raw broker clock and actual receipt in unverified_bars until individually checked against live ticks. They are excluded from return calculations. A valid empty response gives no price.

An independent trusted local tick producer may atomically write a private quotes.json under the state directory. Keys usdkrw and kospi200_future take source, instrument, positive value, source_time and received_at with offsets. Use USDKRW for FX and an actual contract with underlying KOSPI200 and ISO expiry for futures. Only use a feed with verified event timestamps and symbol identity. Never substitute a daily fixing, ETF, or foreign flow.
