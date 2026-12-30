"""In-memory KIS cash ledger. Fill scenarios control execution, without external I/O."""

import re
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from threading import Lock
from zoneinfo import ZoneInfo

from .quotes import US_ALIASES, domestic_levels, domestic_tick, previous_close, price_for

KR = "/uapi/domestic-stock/v1/trading/"
US = "/uapi/overseas-stock/v1/trading/"
TRADING_ROUTES: dict[str, tuple[str, ...]] = {
    KR + "order-cash": ("TTTC0012U", "VTTC0012U", "TTTC0011U", "VTTC0011U"),
    KR + "order-rvsecncl": ("TTTC0013U", "VTTC0013U"),
    KR + "inquire-psbl-rvsecncl": ("TTTC0084R",),
    KR + "inquire-balance": ("TTTC8434R", "VTTC8434R"),
    KR + "inquire-account-balance": ("CTRP6548R",),
    KR + "inquire-psbl-order": ("TTTC8908R", "VTTC8908R"),
    KR + "inquire-daily-ccld": ("TTTC0081R", "VTTC0081R", "CTSC9215R", "VTSC9215R"),
    US + "order": ("TTTT1002U", "VTTT1002U", "TTTT1006U", "VTTT1001U", "VTTT1006U"),
    US + "inquire-balance": ("TTTS3012R", "VTTS3012R"),
    US + "inquire-nccs": ("TTTS3018R", "VTTS3018R"),
    US + "inquire-ccnl": ("TTTS3035R", "VTTS3035R"),
    US + "inquire-psamount": ("TTTS3007R", "VTTS3007R"),
}
BRANCH = "00001"
KRW_SEED = 100_000_000
USD_SEED = 100_000
DIVISIONS = {
    "00": "지정가", "01": "시장가", "03": "최유리지정가", "05": "장전시간외",
    "06": "장후시간외", "07": "시간외단일가", "11": "IOC지정가",
}


def _inventory(exchange: str) -> str:
    # A share acquired on NXT can be sold on KRX, and vice versa.
    return "KRX" if exchange in {"KRX", "NXT", "SOR", "KOSPI", "KOSDAQ"} else exchange


def _reject(reason: str) -> dict:
    return {"rt_cd": "1", "msg_cd": "MOCK001", "msg1": reason}


def _strings(**values) -> dict[str, str]:
    return {k: format(v, "f") if isinstance(v, Decimal) else str(v) for k, v in values.items()}


def _mark(symbol: str, us: bool) -> Decimal:
    return Decimal(price_for(symbol)) / (100 if us else 1)


@dataclass
class _Order:
    number: str
    date: str
    time: str
    symbol: str
    exchange: str
    side: str
    division: str
    qty: int
    limit: Decimal
    price: Decimal
    filled: int
    original: str = ""
    canceled: int = 0

    @property
    def remaining(self) -> int:
        return self.qty - self.filled - self.canceled


@dataclass
class _Account:
    cash: Decimal
    orders: dict[str, _Order] = field(default_factory=dict)
    holdings: dict[tuple[str, str], tuple[int, Decimal]] = field(default_factory=dict)

    date: str = ""
    previous_total: Decimal = Decimal(KRW_SEED)
    turnover: dict[tuple[str, str], int] = field(default_factory=dict)
    amounts: dict[str, Decimal] = field(default_factory=dict)
    previous_turnover: dict[tuple[str, str], int] = field(default_factory=dict)
    previous_amounts: dict[str, Decimal] = field(default_factory=dict)

    def advance(self, today: str, us: bool) -> None:
        if today <= self.date:
            return
        for order in self.orders.values():
            order.canceled += order.remaining
        self.previous_turnover, self.turnover = self.turnover, {}
        self.previous_amounts, self.amounts = self.amounts, {}
        self.previous_total = self.cash + sum(
            qty * _mark(symbol, us) for (symbol, _), (qty, _) in self.holdings.items()
        )
        self.date = today

    def available(self) -> Decimal:
        return self.cash - sum(o.remaining * o.price for o in self.orders.values() if o.side == "02")

    def sellable(self, symbol: str, exchange: str) -> int:
        qty, _ = self.holdings.get((symbol, _inventory(exchange)), (0, 0))
        return qty - sum(
            o.remaining for o in self.orders.values()
            if o.side == "01" and o.symbol == symbol and _inventory(o.exchange) == _inventory(exchange)
        )

    def record(self, order: _Order) -> None:
        self.orders[order.number] = order
        if not order.filled:
            return
        bucket = order.symbol, order.side
        self.turnover[bucket] = self.turnover.get(bucket, 0) + order.filled
        self.amounts[order.side] = self.amounts.get(order.side, Decimal(0)) + order.filled * order.price
        key = order.symbol, _inventory(order.exchange)
        qty, avg = self.holdings.get(key, (0, Decimal(0)))
        delta = order.filled if order.side == "02" else -order.filled
        self.cash -= delta * order.price
        if delta > 0:
            avg = (qty * avg + delta * order.price) / (qty + delta)
        if qty + delta:
            self.holdings[key] = qty + delta, avg
        else:
            del self.holdings[key]


class Ledger:
    def __init__(self, symbols: tuple[str, ...]):
        self.symbols = frozenset(symbols)
        self._accounts: dict[tuple[str, str, bool], _Account] = {}
        self._lock = Lock()
        self._sequence = 0

    def _known(self, symbol: str, us: bool) -> bool:
        return (US_ALIASES.get(symbol, symbol) if us else symbol) in self.symbols

    def request(self, path: str, tr_id: str, params: dict[str, str], now: datetime, *, fill: str = "full") -> dict:
        if tr_id not in TRADING_ROUTES.get(path, ()) or fill not in ("full", "partial", "open"):
            return _reject("Rejected transaction")
        if not params.get("CANO") or not params.get("ACNT_PRDT_CD"):
            return _reject("Missing account")
        us = path.startswith(US)
        key = params["CANO"], params["ACNT_PRDT_CD"], us
        with self._lock:
            when = now.astimezone(ZoneInfo("America/New_York" if us else "Asia/Seoul"))
            if key not in self._accounts:
                self._accounts[key] = _Account(Decimal(USD_SEED if us else KRW_SEED))
            account = self._accounts[key]
            account.advance(when.strftime("%Y%m%d"), us)
            paper = tr_id.startswith("V")
            if path.endswith(("/inquire-balance", "/inquire-account-balance")):
                return _balance(account, params, us, paper, path == KR + "inquire-account-balance")
            if path.endswith(("/inquire-psbl-order", "/inquire-psamount")):
                symbol = params.get("ITEM_CD" if us else "PDNO", "")
                if not self._known(symbol, us):
                    return _reject("Unknown symbol")
                value = _price(params, us)
                if value is None:
                    return _reject("Invalid price")
                return _capacity(account.available(), value or _mark(symbol, us), us)
            if path.endswith(("/inquire-ccnl", "/inquire-nccs", "/inquire-daily-ccld", "/inquire-psbl-rvsecncl")):
                return _orders(account, params, us, paper, path)
            return self._place(account, params, tr_id, us, fill, when, path == KR + "order-rvsecncl")

    def _place(
        self, account: _Account, p: dict[str, str], tr_id: str, us: bool,
        fill: str, when: datetime, change: bool,
    ) -> dict:
        old = None
        cancel = False
        symbol = p.get("PDNO", "")
        exchange = p.get("OVRS_EXCG_CD" if us else "EXCG_ID_DVSN_CD") or ("NASD" if us else "KRX")
        side = "02" if tr_id.endswith(("0012U", "1002U")) else "01"
        quantity = p.get("ORD_QTY", "")
        if change:
            old = account.orders.get(p.get("ORGN_ODNO", ""))
            if not old or not old.remaining or p.get("KRX_FWDG_ORD_ORGNO") != BRANCH:
                return _reject("No matching open order")
            if p.get("RVSE_CNCL_DVSN_CD") not in ("01", "02") or p.get("QTY_ALL_ORD_YN") not in ("Y", "N"):
                return _reject("Invalid revision")
            cancel = p["RVSE_CNCL_DVSN_CD"] == "02"
            symbol, side, exchange = old.symbol, old.side, old.exchange
            if p["QTY_ALL_ORD_YN"] == "Y":
                quantity = str(old.remaining)
        if not self._known(symbol, us) or not re.fullmatch("[0-9]{1,10}", quantity):
            return _reject("Invalid symbol or quantity")
        qty = int(quantity)
        if not qty or (old and qty > old.remaining):
            return _reject("Invalid quantity")
        division = p.get("ORD_DVSN", "")
        limit = _price(p, us)
        if limit is None or division not in DIVISIONS or (us and division != "00"):
            return _reject("Invalid price or division")
        if not cancel and bool(limit) != (division in {"00", "07", "11"}):
            return _reject("Price does not match order division")
        if not cancel and not us and limit % domestic_tick(symbol, int(limit)):
            return _reject("Invalid tick size")
        price = limit or _mark(symbol, us)
        if division == "03":
            asks, bids = domestic_levels(symbol, int(price))
            price = Decimal(asks[0] if side == "02" else bids[0])
        elif division == "05":
            price = Decimal(previous_close(symbol, int(price)))
        # Check the replacement before releasing any of the original reservation.
        if not cancel:
            released = old.price * qty if old else 0
            if side == "02" and account.available() + released < qty * price:
                return _reject("Insufficient cash")
            if side == "01" and not old and account.sellable(symbol, exchange) < qty:
                return _reject("Insufficient shares")
        self._sequence += 1
        number = f"{self._sequence:010}"
        time = when.strftime("%H%M%S")
        if old:
            old.canceled += qty
        if not cancel:
            filled = {"full": qty, "partial": qty // 2, "open": 0}[fill]
            order = _Order(
                number, when.strftime("%Y%m%d"), time, symbol, exchange, side, division,
                qty, limit, price, filled, old.number if old else "",
            )
            if division == "11":
                order.canceled = order.remaining  # IOC remainder cannot rest on the book.
            account.record(order)
        result = {"KRX_FWDG_ORD_ORGNO": BRANCH, "ODNO": number, "ORD_TMD": time}
        return {"output": {k.lower(): v for k, v in result.items()} if change else result}


def _price(params: dict[str, str], us: bool) -> Decimal | None:
    raw = params.get("OVRS_ORD_UNPR" if us else "ORD_UNPR", "")
    if not re.fullmatch(r"[0-9]{1,12}(?:\.[0-9]{1,8})?", raw):
        return None
    value = Decimal(raw)
    return value if us or value == int(value) else None


def _capacity(cash: Decimal, price: Decimal, us: bool) -> dict:
    qty = int(cash // price)
    if us:
        result = _strings(
            tr_crcy_cd="USD", ord_psbl_frcr_amt=cash, sll_ruse_psbl_amt=0, ovrs_ord_psbl_amt=cash,
            max_ord_psbl_qty=qty, echm_af_ord_psbl_amt=cash, echm_af_ord_psbl_qty=qty,
            ord_psbl_qty=qty, exrt=1300, frcr_ord_psbl_amt1=cash, ovrs_max_ord_psbl_qty=qty,
        )
    else:
        result = _strings(
            ord_psbl_cash=cash, ord_psbl_sbst=0, ruse_psbl_amt=0, fund_rpch_chgs=0,
            psbl_qty_calc_unpr=price, nrcvb_buy_amt=cash, nrcvb_buy_qty=qty,
            max_buy_amt=cash, max_buy_qty=qty, cma_evlu_amt=0, ovrs_re_use_amt_wcrc=0,
            ord_psbl_frcr_amt_wcrc=0,
        )
    return {"output": result}


def _page(rows: list, p: dict, us: bool, size: int, field: str) -> dict:
    suffix = "200" if us else "100"
    raw = p.get("CTX_AREA_NK" + suffix, "").strip()
    if raw and not re.fullmatch("[0-9]{1,10}", raw):
        return _reject("Invalid continuation")
    start = int(raw or 0)
    end = start + size
    more = len(rows) > end
    return {
        field: rows[start:end], "ctx_area_fk" + suffix: "",
        "ctx_area_nk" + suffix: str(end) if more else "",
        "tr_cont": "M" if more else "D",
    }


def _exchange(value: str) -> str:
    return {"NAS": "NASD", "NYS": "NYSE", "AMS": "AMEX"}.get(value, value)


def _balance(account: _Account, p: dict, us: bool, paper: bool, assets: bool) -> dict:
    rows = []
    cost = value = Decimal(0)
    for (symbol, exchange), (qty, avg) in account.holdings.items():
        if us and _exchange(p.get("OVRS_EXCG_CD", "")) not in ("", "%", "ALL", exchange):
            continue
        mark = _mark(symbol, us)
        paid = round(qty * avg, 2 if us else 0)
        amount = qty * mark
        rate = round((mark - avg) * 100 / avg, 2)
        cost += paid
        value += amount
        available = account.sellable(symbol, exchange)
        if us:
            row = _strings(
                cano=p["CANO"], acnt_prdt_cd=p["ACNT_PRDT_CD"], prdt_type_cd="512", ovrs_pdno=symbol,
                frcr_evlu_pfls_amt=amount-paid, evlu_pfls_rt=rate, pchs_avg_pric=round(avg, 4),
                ovrs_cblc_qty=qty, ord_psbl_qty=available, frcr_pchs_amt1=paid, ovrs_stck_evlu_amt=amount,
                now_pric2=mark, tr_crcy_cd="USD", ovrs_excg_cd=exchange, loan_type_cd="", loan_dt="", expd_dt="",
            )
        else:
            row = _strings(
                pdno=symbol, prdt_name=f"MOCK {symbol}", trad_dvsn_name="현금", hldg_qty=qty,
                bfdy_buy_qty=account.previous_turnover.get((symbol, "02"), 0),
                bfdy_sll_qty=account.previous_turnover.get((symbol, "01"), 0),
                thdt_buyqty=account.turnover.get((symbol, "02"), 0),
                thdt_sll_qty=account.turnover.get((symbol, "01"), 0),
                ord_psbl_qty=available, pchs_avg_pric=round(avg, 4), pchs_amt=paid, prpr=mark,
                evlu_amt=amount, evlu_pfls_amt=amount-paid, evlu_pfls_rt=rate, evlu_erng_rt=rate,
                loan_dt="", loan_amt=0, stln_slng_chgs=0, expd_dt="", fltt_rt=round(10000/(mark-100), 2),
                bfdy_cprs_icdc=100, item_mgna_rt_name="100%", grta_rt_name="", sbst_pric=0, stck_loan_unpr=0,
            )
        rows.append(row)
    total = value + account.cash
    if assets:
        return {
            "output1": [_strings(pchs_amt=cost, evlu_amt=value, evlu_pfls_amt=value-cost, crdt_lnd_amt=0,
                                 real_nass_amt=value, whol_weit_rt=round(value * 100 / total, 2) if total else 0)],
            "output2": _strings(pchs_amt_smtl=cost, nass_tot_amt=total, loan_amt_smtl=0,
                                evlu_pfls_amt_smtl=value-cost, evlu_amt_smtl=value, tot_asst_amt=total,
                                tot_dncl_amt=account.cash, dncl_amt=account.cash),
        }
    result = _page(rows, p, us, 20 if paper else 50, "output1")
    if us:
        result["output2"] = _strings(
            frcr_pchs_amt1=cost, tot_evlu_pfls_amt=value-cost, tot_pftrt=round((value-cost)*100/cost, 2) if cost else 0,
            frcr_buy_amt_smtl1=cost, frcr_buy_amt_smtl2=cost,
        )
    else:
        result["output2"] = [_strings(
            dnca_tot_amt=account.cash, nxdy_excc_amt=account.cash, prvs_rcdl_excc_amt=account.cash,
            bfdy_buy_amt=account.previous_amounts.get("02", 0), bfdy_sll_amt=account.previous_amounts.get("01", 0),
            thdt_buy_amt=account.amounts.get("02", 0), thdt_sll_amt=account.amounts.get("01", 0),
            nxdy_auto_rdpt_amt=0, d2_auto_rdpt_amt=0, bfdy_tlex_amt=0, thdt_tlex_amt=0,
            cma_evlu_amt=0, tot_loan_amt=0, scts_evlu_amt=value, tot_evlu_amt=total, nass_amt=total,
            fncg_gld_auto_rdpt_yn="N", pchs_amt_smtl_amt=cost, evlu_amt_smtl_amt=value,
            evlu_pfls_smtl_amt=value-cost, tot_stln_slng_chgs=0, bfdy_tot_asst_evlu_amt=account.previous_total,
            asst_icdc_amt=total-account.previous_total,
        )]
    return result


def _orders(account: _Account, p: dict, us: bool, paper: bool, path: str) -> dict:
    pending = path.endswith(("/inquire-nccs", "/inquire-psbl-rvsecncl"))
    start = p.get("ORD_STRT_DT" if us else "INQR_STRT_DT", "")
    end = p.get("ORD_END_DT" if us else "INQR_END_DT", "")
    side = p.get("SLL_BUY_DVSN" if us else "SLL_BUY_DVSN_CD", "")
    status = p.get("CCLD_NCCS_DVSN" if us else "CCLD_DVSN", "")
    venue = _exchange(p.get("OVRS_EXCG_CD" if us else "EXCG_ID_DVSN_CD", ""))
    if pending and not us:
        side = p.get("INQR_DVSN_2", "").zfill(2)
    orders = []
    for order in reversed(account.orders.values()):
        if p.get("ORD_GNO_BRNO", "") not in ("", BRANCH):
            continue
        if start > order.date or (end and order.date > end):
            continue
        if p.get("PDNO", "") not in ("", "%", order.symbol) or p.get("ODNO", "") not in ("", order.number):
            continue
        if venue not in ("", "%", "ALL", order.exchange) or side not in ("", "00", order.side):
            continue
        if (pending or status == "02") and not order.remaining:
            continue
        if status == "01" and not order.filled:
            continue
        orders.append(order)
    if p.get("SORT_SQN") == "AS" or p.get("INQR_DVSN") == "01":
        orders.reverse()
    rows = [_order_row(o, us, pending) for o in orders]
    if us or pending:
        return _page(rows, p, us, 100, "output")
    qty = sum(o.filled for o in orders)
    amount = sum(o.filled * o.price for o in orders)
    result = _page(rows, p, us, 15 if paper else 100, "output1")
    result["output2"] = _strings(
        tot_ord_qty=sum(o.qty for o in orders), tot_ccld_qty=qty, tot_ccld_amt=amount,
        prsm_tlex_smtl=0, pchs_avg_pric=round(amount / qty, 4) if qty else 0,
    )
    return result


def _order_row(o: _Order, us: bool, pending: bool) -> dict:
    row = _strings(
        ord_gno_brno=BRANCH, odno=o.number, orgn_odno=o.original, pdno=o.symbol,
        sll_buy_dvsn_cd=o.side, ord_tmd=o.time,
    )
    name = "매수" if o.side == "02" else "매도"
    if us:
        row.update(_strings(
            ord_dt=o.date, tr_crcy_cd="USD", ft_ord_qty=o.qty, ft_ccld_qty=o.filled, nccs_qty=o.remaining,
            ft_ord_unpr3=o.limit, ft_ccld_unpr3=o.price if o.filled else 0, ft_ccld_amt3=o.filled * o.price,
            ovrs_excg_cd=o.exchange, rjct_rson="", loan_type_cd="", loan_dt="", usa_amk_exts_rqst_yn="N",
        ))
        if pending:
            row.update(rvse_cncl_dvsn_cd="00", natn_cd="840")
        else:
            state = "미체결" if not o.filled else ("부분체결" if o.remaining else "체결")
            row.update(
                prcs_stat_name=state, sll_buy_dvsn_cd_name=name, rvse_cncl_dvsn="00", rvse_cncl_dvsn_name="",
                prdt_name=f"MOCK {o.symbol}", rjct_rson_name="", tr_mket_name=o.exchange, tr_natn="840",
                tr_natn_name="미국", mdia_dvsn_name="API", splt_buy_attr_name="",
            )
        return row
    row.update(_strings(
        ord_dvsn_name=DIVISIONS[o.division], prdt_name=f"MOCK {o.symbol}",
        ord_qty=o.qty, ord_unpr=o.limit, tot_ccld_qty=o.filled, tot_ccld_amt=o.filled * o.price,
        ord_dvsn_cd=o.division, excg_dvsn_cd="", excg_id_dvsn_cd=o.exchange, stpm_cndt_pric=0,
    ))
    if pending:
        row.update(
            rvse_cncl_dvsn_name="정정" if o.original else "", psbl_qty=str(o.remaining),
            mgco_aptm_odno="", excg_id_dvsn_name=o.exchange, stpm_efct_occr_yn="N",
        )
    else:
        row.update(_strings(
            ord_dt=o.date, sll_buy_dvsn_cd_name=name, avg_prvs=o.price if o.filled else 0,
            cncl_yn="Y" if o.canceled else "N", cnc_cfrm_qty=o.canceled, rmn_qty=o.remaining, rjct_qty=0,
            loan_dt="", ordr_empno="", ccld_cndt_name="", inqr_ip_addr="", cpbc_ordp_ord_rcit_dvsn_cd="",
            cpbc_ordp_infm_mthd_dvsn_cd="", infm_tmd="", ctac_tlno="", prdt_type_cd="300",
            cpbc_ordp_mtrl_dvsn_cd="", ord_orgno=BRANCH, rsvn_ord_end_dt="", stpm_efct_occr_dtmd="",
        ))
    return row
