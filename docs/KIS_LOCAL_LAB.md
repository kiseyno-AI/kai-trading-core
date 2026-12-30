# Local KIS integration lab

Run from Core's `apps/api` with the existing development environment. Start a separate instance for each parallel test suite. The CLI binds only to IPv4 loopback. It does not import the trading application, read credentials, open a database, or forward traffic. Do not point running services or real keys at it. Authentication, token and hash responses are synthetic. There is no real-account access control on this test port.

```sh
python -m kis_mock --port 18765 --fast
# In another shell, from Core apps/api
python -m pytest -q tests/test_kis_mock*.py tests/test_kis_loopback.py
# Then, from the Exec root in its own test environment
KIS_LAB_PORT=18765 PYTHONPATH=apps/api python -m pytest -q tests/test_kis_local_server.py tests/test_kis_transport_faults.py
```

Use throwaway test databases for both full suites. Core's integration tests use a separate ephemeral port. The Exec suite resets the dedicated instance between tests. It never follows redirects and rejects non-loopback destinations. Normal app startup never launches this server. The encrypted domestic notice fixture uses the existing OpenSSL CLI.

## Scenarios

- `GET /__lab/symbols` lists 100 codes. AAPL and MSFT are aliases of the first two synthetic instruments for overseas format tests.
- `POST /__lab/clock` fixes the standalone broker clock. A timezone-aware request such as `{"as_of":"2027-01-04T10:15:32+09:00"}` returns `{"as_of":"2027-01-04T10:15:32+09:00"}` in KST. Advance it to January 11 with another POST to keep positions and order history across sessions. Open day orders expire on the next ledger request. A missing timezone yields 422. Rewinding an active ledger or a fixed clock yields 409. Wait for pending requests before advancing the clock because delayed requests crossing a clock change fail with 409 before ledger access.
- `POST /__lab/reset` restores the system clock and clears the ledger, counters and rules. Close old subscriptions first. Restart the client to clear its own caches.
- `POST /__lab/scenarios` replaces the queue. A request consumes the first matching path and optional TR and symbol. Use `times` for repeats. A multi-quote request matches its first symbol. A supplied REST payload replaces the entire body and bypasses the ledger. Use an actual order with `fill` to change positions.
- `GET /__lab/stats` reports KST hour and day REST counts, peak rolling second, injected outcomes, response statuses, route/TR counts and active rules. Scenarios and control requests are excluded. Outcomes count the selected injection, so a normal scenario can still yield a business rejection. Truncated responses start with status 200. WS counts subscription commands, separately from REST. This is a single-process test instrument.
- The default seeded delay is 25–180 ms. `--observed` approximates slow Core HTTP audit percentiles after shared admission, including remaining local overhead. Neither profile measures broker latency alone. `--fast` turns off random latency. Set `--seed`, `--ws-limit`, `--rest-limit` and `--daily-limit` for reproducible pressure tests. The WS default of 40 is per socket. The last two limits are off by default and include failed REST attempts.

```sh
curl --noproxy '*' -fsS -H 'Content-Type: application/json' \
  http://127.0.0.1:18765/__lab/scenarios -d '{
  "rules": [
    {"path":"/uapi/domestic-stock/v1/trading/inquire-balance","outcome":"ledger_throttle"},
    {"path":"/uapi/domestic-stock/v1/trading/order-cash","symbol":"005930","fill":"partial","delay_ms":90},
    {"path":"/uapi/domestic-stock/v1/trading/order-cash","outcome":"accepted_disconnect"},
    {"path":"WS","tr_id":"H0STCNT0","symbol":"005930","payload":{"STCK_PRPR":"14320"}},
    {"path":"WS","tr_id":"H0STCNI9","symbol":"lab-client","payload":{"STCK_SHRN_ISCD":"005930","CNTG_QTY":"2","CNTG_UNPR":"14310","ODER_NO":"0000000001"}}
  ]}'
```

REST outcomes include `success`, `business`, `throttle`, `ledger_throttle`, `http429`, `unauthorized`, `http500`, `empty`, `malformed`, `timeout`, `disconnect`, and `accepted_disconnect` for orders. A timeout delays HTTP by 16 s unless overridden. Set it longer than the client deadline. A disconnect uses an intentionally short HTTP body, which can produce an expected server protocol-error log. The accepted variant writes the order first. Verify broker truth before any further action. Use `tr_cont` with custom pages. Fill modes are `full`, `open`, `partial`, and `reject`.

Connect WS at `/`, `/tryitout` or `/tryitout/{tr_id}`. Use the approval key from the local endpoint. Quote payloads may override named fields, supply an ordered array, or supply a raw frame. A notice is only emitted on explicit injection. Default quotes tick periodically. The WS timeout suppresses the acknowledgement. The lab supports H0STCNT0, H0STASP0 and H0STCNI0/9. It does not implement KIS account entitlements, a real matching engine, exchange queues, settlement, fees or every holiday. Use payload overrides for historical dates, special sessions and exchange exceptions. No part of the synthetic ledger is a profitability backtest.

## Coverage and capacity

The route registry covers 4 auth/hash paths, 34 data paths and 12 trading paths. Check the mapping against both source trees using `python -m kis_mock.coverage /path/to/kai-trading-exec`. The matrix exercises success, delayed/custom responses and faults on all 67 path/TR pairs. Loopback tests cover real read timeouts and truncation. Add a route, independent contract assertions and a caller regression together when a consumer changes.

```sh
python -m kis_mock.budget
python -m kis_mock.budget --mode normal --confirm --daily-limit 100000
python -m kis_mock.budget --mode fast --extra-rps 12
python -m kis_mock.budget --demo
```

The discrete-event model simulates 09:00–15:30 KST. The supplied daily limit above is an example only. By default it reports null for daily exceedance. Include the rest of the day's actual usage separately. The model sends up to four 30-name batches per scan with an optional confirmation and a one-second pause after the scan. It includes two three-read index checks every 15 s, two Core ledger reads per minute, two Exec ledger reads per ten seconds, one Exec watch read per second, one sector request per five seconds and two startup requests. These are adjustable workload assumptions. The additional steady demand models other users of the same key. It does not predict signals, the number of entries or the speed of a live network.

The model uses the same local 110/1010 ms spacing and separate 1110 ms domestic ledger spacing, including the 10 ms grant window. Ledger waits precede shared admission. A ten-second pending admission is counted as a timeout. Peak demand is measured before shared pacing and separately after pacing. This is a capacity scenario, not a real account quota guarantee. Local request spacing cannot guarantee broker arrival spacing. KIS documents [per-second throttling](https://github.com/koreainvestment/open-trading-api/blob/main/backtester/examples/README.md). No account-specific daily allowance is assumed.

## Contract checks and service boundaries

- [ETF quotes](../.codex/skills/fastapi-trading-api/references/api/kis-lab-etf-price.md) use `FHPST02400000` with market `J`. The three lab ETFs use synthetic NAV equal to the current tape price and prior NAV equal to the previous close. Inject a custom payload to exercise a premium or discount.
- KIS [stock metadata](https://github.com/koreainvestment/open-trading-api/blob/main/examples_llm/domestic_stock/search_stock_info/search_stock_info.py#L69) uses CTPF1002R. [Product lookup](https://github.com/koreainvestment/open-trading-api/blob/main/examples_llm/domestic_stock/search_info/search_info.py) uses CTPF1604R.
- [Multi-price](https://github.com/koreainvestment/open-trading-api/blob/main/examples_llm/domestic_stock/intstock_multprice/intstock_multprice.py#L87) covers up to 30 names. Display sampling can omit complete fresh subscribed trades. WAIT evidence still needs ask size and confirmation. Keep the timestamped index observation and surrounding turnover checks. A quote without event time cannot replace them.
- [Trade and book fields](https://github.com/koreainvestment/open-trading-api/blob/b0a0d33b7e5f863a8f3c6790f50adb840829c806/examples_user/domestic_stock/domestic_stock_functions_ws.py) cover multiple rows per frame. Support both the previous and current trade layout.
- [Balances](https://github.com/koreainvestment/open-trading-api/blob/main/examples_llm/domestic_stock/inquire_balance/chk_inquire_balance.py#L45-L59) distinguish cash and equity. [Fill records](https://github.com/koreainvestment/open-trading-api/blob/main/examples_llm/domestic_stock/inquire_daily_ccld/chk_inquire_daily_ccld.py#L31-L40) distinguish cancellations, rejections and fills.
- Core owns evidence, sizing, plan handoff and research. Exec owns order state, reconciliation and protective sells. Keep restart and database lifetimes independent. Share lab scenarios and versioned contracts. Review sticky failures and duplicate reads before changing any trading threshold.
