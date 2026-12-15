# Daily candidate decision counts

`GET /agent-context/feedback/decision-counts?market_date=2026-12-15` returns up to 15 decision days through the supplied KRX date, oldest first, including days in the previous month. It counts the latest long-term snapshot per feedback identity using the replay deduplication rule. An empty history returns an empty items array.

```json
{"items":[{"market_date":"2026-12-15","decision_count":3,"decision_actions":{"buy":1,"wait":2,"reject":0}}]}
```
