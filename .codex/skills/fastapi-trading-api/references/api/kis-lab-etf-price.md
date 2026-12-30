# GET /uapi/etfetn/v1/quotations/inquire-price

## Summary

The standalone loopback lab supports market `J` for 069500 and 122630
(KOSPI200, 2001) and 114260 (MKF 국고채지수(총수익), 9201). NAV and
previous NAV mirror the synthetic tape price and previous close.
The request follows the [KIS ETF example](https://github.com/koreainvestment/open-trading-api/blob/main/examples_llm/etfetn/inquire_price/inquire_price.py).
The response includes the [KIS fields](https://github.com/koreainvestment/open-trading-api/blob/main/examples_llm/etfetn/inquire_price/chk_inquire_price.py)
needed by the lab's ETF consumer.

## Example request

```http
GET /uapi/etfetn/v1/quotations/inquire-price?FID_COND_MRKT_DIV_CODE=J&FID_INPUT_ISCD=069500 HTTP/1.1
Host: 127.0.0.1:18765
tr_id: FHPST02400000
```

## Example response

```json
{
  "rt_cd": "0",
  "msg_cd": "MCA00000",
  "msg1": "정상처리 되었습니다.",
  "output": {
    "etf_trgt_nmix_bstp_code": "2001",
    "etf_rprs_bstp_kor_isnm": "KOSPI200",
    "bstp_kor_isnm": "ETF(실물복제/수익증권)",
    "stck_prpr": "10000",
    "stck_prdy_clpr": "9900",
    "nav": "10000.00",
    "prdy_last_nav": "9900.00",
    "prdy_ctrt": "1.01",
    "nav_prdy_ctrt": "1.01"
  }
}
```
