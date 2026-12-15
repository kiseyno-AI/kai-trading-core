# Evidence behind the KRX Codex roles

The [role profiles](../runtime_contracts/codex/) interpret supplied evidence as of the assigned cutoff. These references guide prompt design. Agents use only the fields present in their input and keep the existing response contracts. Published results do not establish a trading threshold or a forecast for an individual symbol.

## Technical summarizer

[Eom and Park (2023)](https://kfma.org/homepage/boardMedia/113983#page=36) found no reliable short-term momentum in their high-turnover Korean stock portfolios. Their share turnover measure differs from both the value traded in KRW and Core’s relative volume. [KRX also distinguishes trading value from turnover velocity](https://global.krx.co.kr/contents/GLB/03/0301/0301020000/GLB0301020000.jsp). A burst of activity alone cannot establish continuation or reversal for the next session.

[Core’s snapshot calculation](../apps/api/app/eod/technical_snapshots.py) compares the latest volume with its own trailing average, including that session. A `close × volume` estimate reuses that same volume. Describe participation once alongside the close’s position in the range. The five-session return overlaps the twenty-session return. If they disagree, explain the difference in horizon. A missing prior high can produce `breakout_20d=false`, so check the available range before drawing a conclusion.

## End-of-day summarizer

[KRX base price rules](https://global.krx.co.kr/contents/GLB/06/0602/0602010201/GLB0602010201T6.jsp) distinguish regular-session trades, carried prices after a day without trades and adjustments for corporate actions. [KRX describes off-hours trading separately](https://global.krx.co.kr/contents/GLB/06/0602/0602010203/GLB0602010203T1.jsp). [Lo and MacKinlay (1990)](https://www.nber.org/papers/w2960) show how infrequent trading affects measured return variation and serial dependence. Their model cannot diagnose a particular halt.

In [Core’s price context](../apps/api/app/agent_context/derived_contexts.py), `price_bar_quality.volume_zero` covers missing and nonpositive volume. Check the raw value and session evidence before labeling the bar. A reference close may remain usable even when the traded range and opening gap cannot be verified. Report that cause once and preserve Core’s readiness decision.

## Fundamental summarizer

[OpenDART’s statement guide](https://opendart.fss.or.kr/guide/detail.do?apiGrpCd=DS003&apiId=2019020) distinguishes consolidated and separate accounts, and interim income statements can report both three-month and cumulative amounts. [Sloan (1996)](https://www.cuhk.edu.hk/acy2/workshop/June2009Wasley/1996TAR%29.pdf#page=1) found different persistence for cash and accrual components of earnings in a historical US sample. This motivates checking cash support. It cannot establish misconduct or predict a Korean stock’s return.

[Core’s filing snapshot](../apps/api/app/agent_context/read_service.py) separates receipt date from period end. [DART normalization](../apps/api/app/dart/service.py) prefers cumulative flow amounts when available and can fall back to period amounts for individual facts. Verify scope, currency and actual windows before interpreting a supplied ratio. When both net income and operating cash flow are negative, a positive quotient still represents a loss and cash outflow.

## Short-term decider

[KRX trading procedures](https://global.krx.co.kr/contents/GLB/01/0109/0109000000/guide_to_trading_in_the_korean_stock_market.pdf#page=2) describe the opening auction and continuous trading. [A 2016 study of KOSDAQ intraday reversals](https://www.kci.go.kr/kciportal/landing/article.kci?arti_id=ART002182863) links some reversals to attention in its sample. Separate the overnight gap from the signed open-to-close move when prices are comparable. A historical print cannot establish that an executable ask was available at a planned entry.

## Signal decider

[OpenDART disclosure search](https://opendart.fss.or.kr/guide/detail.do?apiGrpCd=DS001&apiId=2019001) provides receipt dates and filing corrections. [Research on post-earnings drift in Korea](https://www.kci.go.kr/kciportal/ci/sereArticleSearch/ciSereArtiView.kci?sereArticleSearchBean.artiId=ART001299316) studies unexpected quarterly earnings over subsequent sessions. Check when the information became available and require a supplied expectation before claiming a surprise. These sources do not set a holding period or score.

## Weekly analyst

[Bailey et al. on backtest overfitting](https://www.davidhbailey.com/dhbpapers/backtest-prob.pdf) describe selection risk across many trials. [Hyndman and Athanasopoulos on time series cross-validation](https://otexts.com/fpp3/tscv.html) explain why later observations must stay outside earlier training windows. Compare each simulated variant with the same portfolio baseline and disclose unresolved positions. Propose a fixed comparison on later weeks, with costs and rejection criteria stated in advance.

## Data integrity auditor

[The UK Government Data Quality Framework](https://www.gov.uk/government/publications/the-government-data-quality-framework/the-government-data-quality-framework) distinguishes completeness, consistency and validity. [W3C PROV-DM](https://www.w3.org/TR/prov-dm/#term-Derivation) describes how a derived record relates to its source. Separate missing evidence of a publication from an invalid value and from disagreement between two records. Check the parent, cutoff and role coverage before diagnosing the source.
