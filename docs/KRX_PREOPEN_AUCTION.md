# KRX opening auction observations

The standalone research job records KRX market `J` observations for 069500
and 114260. It uses the [KIS asking price and expected execution endpoint](https://github.com/koreainvestment/open-trading-api/blob/main/examples_llm/domestic_stock/inquire_asking_price_exp_ccn/inquire_asking_price_exp_ccn.py)
at 9, 5 and 1 minutes before the scheduled open. The maximum is six GETs
per session. Each symbol gets one attempt per slot, including failures.
The collector reuses Core's cached token and shared REST budget. It has
no account, order, agent or daily pipeline work.

A user LaunchAgent wakes a lightweight shell at minutes 51, 55 and 59
of each hour. The shell checks Seoul time before starting Python, so
US daylight saving time shifts require no schedule changes. The CLI
checks the exchange calendar and the actual slot. This covers 09:00 and
10:00 KST openings. The job skips holidays and never backfills missed slots. The Mac must
be awake, the user logged in and the private volume mounted.

## Installation

Use a reviewed commit already on the remote. Verify the release against
that commit and extract its `apps/api/app` under
`~/.local/share/kai-krx-auction/$REVISION/` with Git archive paths intact.
Set `REVISION` to the full commit SHA. Run the matching installer at the
repository root. The data directory must already exist with mode 0700.
Extract with `umask 077`. The installer resolves the user's home once.
From that home through the release, all parent directories and the entire
release tree must belong to the user and disallow group or other writes.
Directories with mode 0755 are allowed. Symlinks and special files below
the home in that path or in the release tree cause the install to stop
before replacing the plist.

```sh
umask 077
root=/Volumes/TradingData/kai-krx-research/preopen-auction
python="$HOME/kai-trading-core/apps/api/.venv/bin/python"
plist=$("$python" -B scripts/install_krx_preopen_auction_launchd.py \
    --revision "$REVISION" --root "$root")
plutil -lint "$plist"
```

The installer writes only a private plist. At runtime the CLI reads the
KIS settings it needs from `~/kai-trading-core/apps/api/.env` (0600).
Use the same absolute token cache directory, app and request spacing as
Core. The plist contains no credential values. For an update, unload the
previous service before bootstrapping the replacement. To stop collection,
unload just this agent and retain the evidence files.

```sh
domain="gui/$(id -u)"
service="$domain/com.kiseyno.kai-krx-auction"
if launchctl print "$service" >/dev/null 2>&1; then
    launchctl bootout "$service"
fi
launchctl bootstrap "$domain" "$plist"
launchctl print "$service"
```

## Evidence

Inspect `$root/YYYY-MM-DD/HHMM-SYMBOL.json` in Seoul time. Only a
`captured` record may supply research features. The reception time
limits when the feature became available. The book acceptance time
describes the provider's quote. A book aged 60 seconds or more is stale.
Keep anticipated volume (`antc_vol`) separate from optional expected
matched quantity (`antc_cnqn`). A reserved file left by an interruption
prevents a duplicate request. Never reconstruct missing preopen values
from a subsequent opening print.

## CLI outcomes

| Result | Exit | Meaning |
| --- | --- | --- |
| `complete` | 0 | Both symbols captured in this invocation. |
| `outside_slot` | 0 | No scheduled observation at this time. |
| `busy` | 0 | Another process holds the capture lock. |
| `reused` | 0 | Both slot paths were already occupied. Check the records for quality. |
| `partial` | 1 | At least one new attempt, fewer than two new captures. |
| `error` | 1 | A collector or storage failure prevented normal completion. |

A symbol can record `missed_slot` when its minute ends before sending or
`late_response` when the reply arrives after the cutoff. Either produces
`partial`. A reported zero is retained in `partial_quote` as `incomplete`.
A missing optional `antc_cnqn` stays null and can coexist with `captured`.
Do not train on `stale`, `invalid`, `unavailable` or incomplete observations.
The LaunchAgent leaves all failed attempts in place without retrying.
