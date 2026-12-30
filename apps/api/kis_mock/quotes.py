"""Synthetic fixtures for KIS quotation and ranking wire contracts.

Prices are deterministic across REST, socket and account fixtures. Bars use a
weekday-only calendar. Supply explicit overrides for holidays and market events.
Field names and TRs follow koreainvestment/open-trading-api examples_llm.
"""
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

_KR = '/uapi/domestic-stock/v1/quotations/'
_ETF_PRICE = '/uapi/etfetn/v1/quotations/inquire-price'
_RANK = '/uapi/domestic-stock/v1/ranking/'
_US = '/uapi/overseas-price/v1/quotations/'
_US_RANK = '/uapi/overseas-stock/v1/ranking/'

US_ALIASES = {'AAPL': '005930', 'MSFT': '000660'}

QUOTE_ROUTES: dict[str, tuple[str, ...]] = {
    _ETF_PRICE: ('FHPST02400000',),
    _KR + 'inquire-price': ('FHKST01010100',),
    _KR + 'inquire-price-2': ('FHPST01010000',),
    _KR + 'inquire-time-itemchartprice': ('FHKST03010200',),
    _KR + 'intstock-multprice': ('FHKST11300006',),
    _KR + 'inquire-asking-price-exp-ccn': ('FHKST01010200',),
    _KR + 'search-stock-info': ('CTPF1002R',),
    _KR + 'search-info': ('CTPF1604R',),
    _KR + 'inquire-daily-itemchartprice': ('FHKST03010100',),
    _KR + 'inquire-daily-indexchartprice': ('FHKUP03500100',),
    _KR + 'chk-holiday': ('CTCA0903R',),
    _KR + 'inquire-index-price': ('FHPUP02100000',),
    _KR + 'inquire-time-indexchartprice': ('FHKUP03500200',),
    _KR + 'inquire-investor-time-by-market': ('FHPTJ04030000',),
    _KR + 'program-trade-by-stock': ('FHPPG04650101',),
    _KR + 'investor-trend-estimate': ('HHPTJ04160200',),
    _KR + 'investor-trade-by-stock-daily': ('FHPTJ04160001',),
    _KR + 'daily-short-sale': ('FHPST04830000',),
    _KR + 'news-title': ('FHKST01011800',),
    _KR + 'volume-rank': ('FHPST01710000',),
    _RANK + 'volume-power': ('FHPST01680000',),
    _RANK + 'overtime-volume': ('FHPST02350000',),
    _RANK + 'overtime-fluctuation': ('FHPST02340000',),
    _RANK + 'quote-balance': ('FHPST01720000',),
    _RANK + 'fluctuation': ('FHPST01700000',),
    _RANK + 'hts-top-view': ('HHMCM000100C0',),
    _US + 'price': ('HHDFS00000300',),
    _US + 'price-detail': ('HHDFS76200200',),
    _US + 'dailyprice': ('HHDFS76240000',),
    _US + 'inquire-daily-chartprice': ('FHKST03030100',),
    _US + 'inquire-time-itemchartprice': ('HHDFS76950200',),
    _US + 'inquire-asking-price': ('HHDFS76200100',),
    _US_RANK + 'market-cap': ('HHDFS76350100',),
    _US_RANK + 'trade-pbmn': ('HHDFS76320010',),
}


_ETF_BENCHMARKS = {
    '069500': ('2001', 'KOSPI200'),
    '114260': ('9201', 'MKF 국고채지수(총수익)'),
    '122630': ('2001', 'KOSPI200'),
}
ETF_SYMBOLS = tuple(_ETF_BENCHMARKS)


def domestic_tick(symbol: str, price: int) -> int:
    # KRX 호가가격단위. The lab is standalone and cannot import the trading app.
    if price < 2_000:
        return 1
    if symbol in ETF_SYMBOLS or price < 5_000:
        return 5
    if price < 20_000:
        return 10
    if price < 50_000:
        return 50
    if price < 200_000:
        return 100
    if price < 500_000:
        return 500
    return 1_000


def domestic_levels(symbol: str, price: int, depth: int = 1) -> tuple[list[int], list[int]]:
    asks: list[int] = []
    bids: list[int] = []
    ask = bid = price
    for _ in range(depth):
        ask += domestic_tick(symbol, ask)
        bid -= domestic_tick(symbol, bid - 1)
        asks.append(ask)
        bids.append(bid)
    return asks, bids


def previous_close(symbol: str, price: int) -> int:
    previous = price - 100
    return previous - previous % domestic_tick(symbol, previous)


def price_for(symbol: str) -> int:
    symbol = US_ALIASES.get(symbol, symbol)
    key = int(symbol) if symbol.isdigit() else sum(map(ord, symbol.upper()))
    return 10_000 + (key % 500) * 10


def _summary(price: int) -> dict:
    return dict(stck_prpr=str(price), prdy_vrss='100', prdy_vrss_sign='2',
                prdy_ctrt=f'{10000 / (price - 100):.2f}', acml_vol='100000')


def _ohlc(price: int) -> dict:
    return dict(stck_oprc=str(price - 50), stck_hgpr=str(price + 200), stck_lwpr=str(price - 200))


def _price(symbol: str, risk: bool) -> dict:
    p = price_for(symbol)
    prior = previous_close(symbol, p)
    base = dict(**_summary(p), **_ohlc(p), acml_tr_pbmn=str(p * 100000),
                stck_sdpr=str(prior), stck_mxpr=str(prior * 13 // 100 * 10),
                stck_llam=str((prior * 7 + 99) // 100 * 10),
                rprs_mrkt_kor_name='KOSPI', bstp_kor_isnm='전기전자', marg_rate='40')
    if risk:
        return dict(**base, stck_prdy_clpr=str(prior), bstp_cls_code='0013', sltr_yn='N',
                    trht_yn='N', short_over_yn='N', low_current_yn='N', mang_issu_yn='N',
                    mrkt_warn_cls_code='00', invt_caful_yn='N', stange_runup_yn='N',
                    ssts_hot_yn='N', vi_cls_code='0', short_over_cls_code='00')
    return dict(**base, stck_shrn_iscd=symbol, temp_stop_yn='N', iscd_stat_cls_code='00',
                mrkt_warn_cls_code='00', invt_caful_yn='N', mang_issu_yn='N',
                lstn_stcn='10000000', hts_avls=str(p // 10), aspr_unit=str(domestic_tick(symbol, p)), eps='1000',
                per=f'{p / 1000:.2f}', bps='10000', pbr=f'{p / 10000:.2f}')


def _dates(params: dict, today: date) -> list[str]:
    end = params.get('FID_INPUT_DATE_2') or params.get('BYMD')
    day = min(datetime.strptime(end, '%Y%m%d').date(), today) if end else today
    start = params.get('FID_INPUT_DATE_1')
    first = datetime.strptime(start, '%Y%m%d').date() if start else day - timedelta(days=145)
    days: list[str] = []
    while day >= first and len(days) < 100:
        if day.weekday() < 5:
            days.append(day.strftime('%Y%m%d'))
        day -= timedelta(days=1)
    return days


def _history_offset(day: str, today: date) -> int:
    # A repeating weekday tape keeps overlapping ranges identical. The latest
    # two closes differ by the same amount as the live quote and risk response.
    def session_number(d: date) -> int:
        return ((d.toordinal() - 1) // 7) * 5 + min(d.weekday(), 4)

    age = session_number(today) - session_number(date.fromisoformat(day))
    return (0, 100, 50, 120, 30)[age % 5]


def _calendar(start: str) -> dict:
    base = datetime.strptime(start, '%Y%m%d').date()
    rows = []
    for offset in range(30):
        day = base + timedelta(days=offset)
        flag = 'Y' if day.weekday() < 5 else 'N'
        rows.append(dict(bass_dt=day.strftime('%Y%m%d'), wday_dvsn_cd=f'{day.isoweekday() % 7 + 1:02}',
                         bzdy_yn=flag, tr_day_yn=flag, opnd_yn=flag, sttl_day_yn=flag))
    return dict(output=rows, ctx_area_fk='', ctx_area_nk='')


def _index(action: str, code: str, params: dict, now: datetime) -> dict:
    p = 850 if code == '1001' else 2800
    index = dict(bstp_nmix_prpr=f'{p}.00', bstp_nmix_prdy_vrss='5.00', prdy_vrss_sign='2',
                 bstp_nmix_prdy_ctrt=f'{500 / (p - 5):.2f}', acml_vol='100000',
                 prdy_vol='95000', acml_tr_pbmn='1000000', bstp_nmix_oprc=f'{p - 3}.00',
                 bstp_nmix_hgpr=f'{p + 10}.00', bstp_nmix_lwpr=f'{p - 10}.00')
    if action == 'inquire-index-price':
        return dict(output=dict(**index, prdy_tr_pbmn='950000', ascn_issu_cnt='60',
                                uplm_issu_cnt='0', stnr_issu_cnt='5', down_issu_cnt='35',
                                lslm_issu_cnt='0'))
    summary = dict(**index, prdy_nmix=f'{p - 5}.00', bstp_cls_code=code,
                   hts_kor_isnm='코스닥' if code == '1001' else '코스피')
    bar = {k: index[k] for k in ('bstp_nmix_prpr', 'bstp_nmix_oprc', 'bstp_nmix_hgpr',
                                 'bstp_nmix_lwpr', 'acml_vol', 'acml_tr_pbmn')}
    if action == 'inquire-time-indexchartprice':
        return dict(output1=summary, output2=[dict(**bar, stck_bsop_date=now.strftime('%Y%m%d'),
                                                 stck_cntg_hour=now.strftime('%H%M00'), cntg_vol='100')])
    return dict(output1=summary, output2=[dict(**bar, stck_bsop_date=d, mod_yn='N')
                                         for d in _dates(params, now.date())])


def _book(price: int, now: datetime, symbol: str) -> dict:
    book = dict(aspr_acpt_hour=now.strftime('%H%M%S'), total_askp_rsqn='1000',
                total_bidp_rsqn='1000', ntby_aspr_rsqn='0', new_mkop_cls_code='20', antc_mkop_cls_code='00')
    for side, levels in zip(('askp', 'bidp'), domestic_levels(symbol, price, 10), strict=True):
        for level, value in enumerate(levels, 1):
            book[f'{side}{level}'] = str(value)
            book[f'{side}_rsqn{level}'] = '100'
            book[f'{side}_rsqn_icdc{level}'] = '0'
    return dict(output1=book, output2=dict(**_ohlc(price), stck_prpr=str(price), acml_vol='100000',
                                         antc_cnpr=str(price), antc_cntg_vrss='100', antc_vol='100',
                                         antc_cntg_prdy_ctrt=_summary(price)['prdy_ctrt']))


def _multi_row(symbol: str) -> dict:
    q = _price(symbol, False)
    p = price_for(symbol)
    asks, bids = domestic_levels(symbol, p)
    return dict(inter_shrn_iscd=symbol, inter_kor_isnm=f'모의{symbol}', inter2_prpr=str(p),
                inter2_prdy_vrss='100', prdy_vrss_sign='2', prdy_ctrt=q['prdy_ctrt'],
                acml_vol=q['acml_vol'], inter2_oprc=q['stck_oprc'], inter2_hgpr=q['stck_hgpr'],
                inter2_lwpr=q['stck_lwpr'], inter2_llam=q['stck_llam'], inter2_mxpr=q['stck_mxpr'],
                inter2_askp=str(asks[0]), inter2_bidp=str(bids[0]), seln_rsqn='100', shnu_rsqn='100',
                total_askp_rsqn='1000', total_bidp_rsqn='1000', acml_tr_pbmn=q['acml_tr_pbmn'],
                inter2_prdy_clpr=q['stck_sdpr'], inter2_sdpr=q['stck_sdpr'])


def _ranking(action: str, symbols: tuple[str, ...]) -> dict:
    if action == 'hts-top-view':
        return dict(output1=[dict(mrkt_div_cls_code='J', mksc_shrn_iscd=s) for s in symbols])
    rows = []
    for rank, symbol in enumerate(symbols, 1):
        p = price_for(symbol)
        key = 'stck_shrn_iscd' if action in ('fluctuation', 'volume-power', 'overtime-volume') else 'mksc_shrn_iscd'
        row = {key: symbol, 'hts_kor_isnm': f'모의{symbol}', 'data_rank': str(rank), **_summary(p)}
        if action == 'volume-power':
            row.update(tday_rltv='122.22', seln_cnqn_smtn='45000', shnu_cnqn_smtn='55000')
        elif action == 'quote-balance':
            row.update(total_askp_rsqn='1000', total_bidp_rsqn='1000', total_ntsl_bidp_rsqn='0',
                       shnu_rsqn_rate='50.00', seln_rsqn_rate='50.00')
        elif action == 'volume-rank':
            row.update(prdy_vol='95000', avrg_vol='90000', acml_tr_pbmn=str(p * 100000),
                       vol_inrt='111.11', vol_tnrt='1.00', lstn_stcn='10000000')
        elif action.startswith('overtime-'):
            row.update(ovtm_untp_prpr=str(p), ovtm_untp_vol='500', ovtm_untp_prdy_vrss='0',
                       ovtm_untp_prdy_vrss_sign='3', ovtm_untp_prdy_ctrt='0.00',
                       ovtm_untp_seln_rsqn='100', ovtm_untp_shnu_rsqn='100',
                       bidp=str(p - 10), askp=str(p + 10))
        else:
            row.update(stck_hgpr=str(p + 200), stck_lwpr=str(p - 200), prd_rsfl_rate=row['prdy_ctrt'])
        rows.append(row)
    if action.startswith('overtime-'):
        return dict(output1=dict(ovtm_untp_exch_vol=str(len(rows) * 500), ovtm_untp_kosdaq_vol='0'),
                    output2=rows)
    return dict(output=rows)


def _us_quote(action: str, params: dict, symbols: tuple[str, ...], now: datetime) -> dict:
    exchange = params.get('EXCD') or 'NAS'
    symbol = params.get('SYMB') or params.get('FID_INPUT_ISCD') or 'AAPL'
    if action != 'inquire-daily-chartprice' and US_ALIASES.get(symbol, symbol) not in symbols:
        raise ValueError('Unknown US symbol')
    eastern = now.astimezone(ZoneInfo('America/New_York'))
    p = price_for(symbol) / 100
    identity = dict(rsym=f'D{exchange}{symbol}', zdiv='2')
    prices = dict(last=f'{p:.2f}', open=f'{p - .5:.2f}', high=f'{p + 2:.2f}', low=f'{p - 2:.2f}')
    change = dict(sign='2', diff='1.00', rate=f'{100 / (p - 1):.2f}')
    volume = dict(tvol='100000', tamt=str(price_for(symbol) * 1000))
    if action in ('market-cap', 'trade-pbmn'):
        rows = []
        aliases = {code: name for name, code in US_ALIASES.items()}
        for rank, code in enumerate(sorted(symbols, key=price_for, reverse=True), 1):
            ticker = aliases.get(code, code)
            mark = price_for(ticker) / 100
            row = dict(rsym=f'D{exchange}{ticker}', excd=exchange, symb=ticker, rank=str(rank),
                       name=f'모의{ticker}', ename=f'Mock {ticker}', last=f'{mark:.2f}', e_ordyn='Y',
                       sign='2', diff='1.00', rate=f'{100 / (mark - 1):.2f}', tvol='100000',
                       tamt=str(price_for(ticker) * 1000))
            if action == 'market-cap':
                row.update(shar='10000000', tomv=str(price_for(ticker) * 100000), mcap=f'{mark * 10:.2f}')
            else:
                row.update(a_tamt=row['tamt'], pbid=f'{mark - .01:.2f}', pask=f'{mark + .01:.2f}')
            rows.append(row)
        count = str(len(rows))
        return dict(output1=dict(zdiv='2', stat='0', crec=count, trec=count, nrec=count),
                    output2=rows, keyb='')
    if action in ('price', 'price-detail'):
        quote = dict(**identity, **volume, base=f'{p - 1:.2f}', last=prices['last'], pvol='95000')
        if action == 'price-detail':
            quote.update(prices, curr='USD', shar='10000000', tomv=str(price_for(symbol) * 100000),
                         perx=f'{p / 10:.2f}', pbrx=f'{p / 100:.2f}', epsx='10.00', bpsx='100.00',
                         mcap=f'{p * 10:.2f}', e_ordyn='Y')
        else:
            quote.update(change, ordy='Y')
        return dict(output=quote)
    if action == 'inquire-asking-price':
        return dict(output1=dict(**identity, **prices, curr='USD', base=f'{p - 1:.2f}',
                                 dymd=eastern.strftime('%Y%m%d'), dhms=eastern.strftime('%H%M%S'),
                                 bvol='100', avol='100', code=symbol),
                    output2=dict(pbid1=f'{p - .01:.2f}', pask1=f'{p + .01:.2f}', vbid1='100',
                                 vask1='100', dbid1='0', dask1='0'),
                    output3=dict(vstm='', vetm='', csbp='', cshi='', cslo='', iep='', iev=''))
    if action == 'inquire-time-itemchartprice':
        row = dict(**prices, xymd=eastern.strftime('%Y%m%d'), xhms=eastern.strftime('%H%M00'),
                   kymd=now.strftime('%Y%m%d'), khms=now.strftime('%H%M00'),
                   evol='100', eamt=str(price_for(symbol)))
        return dict(output1=dict(**identity, tymd=row['xymd'], nrec='1', next='', more='0'),
                    output2=[row])
    dates = _dates(params, eastern.date())
    history = []
    for day in dates:
        close = p - _history_offset(day, eastern.date()) / 100
        if action == 'dailyprice':
            prev_date = date.fromisoformat(day) - timedelta(days=1)
            prior = p - _history_offset(prev_date.strftime('%Y%m%d'), eastern.date()) / 100
            history.append(dict(xymd=day, clos=f'{close:.2f}', open=f'{close - .5:.2f}',
                                high=f'{close + 2:.2f}', low=f'{close - 2:.2f}', tvol='100000',
                                tamt=str(round(close * 100000)), sign='2' if close > prior else '5',
                                diff=f'{close - prior:.2f}', rate=f'{(close / prior - 1) * 100:.2f}'))
        else:
            history.append(dict(stck_bsop_date=day, ovrs_nmix_prpr=f'{close:.2f}',
                                ovrs_nmix_oprc=f'{close - .5:.2f}', ovrs_nmix_hgpr=f'{close + 2:.2f}',
                                ovrs_nmix_lwpr=f'{close - 2:.2f}', mod_yn='N'))
    if action == 'dailyprice':
        return dict(output1=dict(**identity, nrec=str(len(history))), output2=history)
    summary = dict(ovrs_nmix_prdy_vrss='1.00', prdy_vrss_sign='2', prdy_ctrt=change['rate'],
                   ovrs_nmix_prdy_clpr=f'{p - 1:.2f}', acml_vol=volume['tvol'], hts_kor_isnm=symbol,
                   ovrs_nmix_prpr=prices['last'], stck_shrn_iscd=symbol, prdy_vol='95000',
                   ovrs_prod_oprc=prices['open'], ovrs_prod_hgpr=prices['high'], ovrs_prod_lwpr=prices['low'])
    return dict(output1=summary, output2=history)


def _stock_history(action: str, symbol: str, params: dict, now: datetime) -> dict:
    p = price_for(symbol)
    summary = dict(**_summary(p), prdy_vol='95000')
    bar = dict(**_ohlc(p), stck_clpr=str(p), acml_vol=summary['acml_vol'], acml_tr_pbmn=str(p * 100000))
    if action == 'investor-trade-by-stock-daily':
        day = params.get('FID_INPUT_DATE_1') or now.strftime('%Y%m%d')
        summary.update(rprs_mrkt_kor_name='KOSPI')
        bar.update(stck_bsop_date=day, frgn_ntby_qty='1000', orgn_ntby_qty='500', prsn_ntby_qty='-1500',
                   frgn_ntby_tr_pbmn=str(p // 1000), orgn_ntby_tr_pbmn=str(p // 2000),
                   prsn_ntby_tr_pbmn=str(-(p // 1000 + p // 2000)))
        return dict(output1=summary, output2=[bar])
    if action == 'daily-short-sale':
        bar.update(ssts_cntg_qty='100', ssts_vol_rlim='0.10', ssts_tr_pbmn=str(p * 100),
                   ssts_tr_pbmn_rlim='0.10', avrg_prc=str(p))
    else:
        summary.update(_ohlc(p), stck_prdy_clpr=str(previous_close(symbol, p)), stck_shrn_iscd=symbol,
                       acml_tr_pbmn=bar['acml_tr_pbmn'], hts_kor_isnm=f'모의{symbol}')
        bar.update(flng_cls_code='00', prtt_rate='0.00', mod_yn='N', revl_issu_reas='')
    rows = []
    for d in _dates(params, now.date()):
        close = p - _history_offset(d, now.date())
        row = dict(bar, **_ohlc(close), stck_bsop_date=d, stck_clpr=str(close), acml_tr_pbmn=str(close * 100000))
        if action == 'daily-short-sale':
            row.update(ssts_tr_pbmn=str(close * 100), avrg_prc=str(close))
        rows.append(row)
    return dict(output1=summary, output2=rows)


def quote_payload(path: str, params: dict[str, str], symbols: tuple[str, ...], now: datetime) -> dict:
    """Return the route-specific body. The HTTP layer supplies the KIS envelope."""
    if path not in QUOTE_ROUTES:
        raise KeyError(path)
    now = now.astimezone(ZoneInfo('Asia/Seoul'))
    action = path.rsplit('/', 1)[1]
    if path.startswith((_US, _US_RANK)):
        return _us_quote(action, params, symbols, now)
    if path.startswith(_RANK) or action == 'volume-rank':
        return _ranking(action, symbols)
    day, hour = now.strftime('%Y%m%d'), now.strftime('%H%M%S')
    if action == 'chk-holiday':
        return _calendar(params.get('BASS_DT') or day)
    if action == 'inquire-investor-time-by-market':
        return dict(output=[dict(frgn_ntby_tr_pbmn='100', orgn_ntby_tr_pbmn='50', prsn_ntby_tr_pbmn='-150',
                                 frgn_ntby_qty='10000', orgn_ntby_qty='5000', prsn_ntby_qty='-15000')])
    if action in ('inquire-index-price', 'inquire-daily-indexchartprice', 'inquire-time-indexchartprice'):
        return _index(action, params.get('FID_INPUT_ISCD') or '0001', params, now)
    if action == 'intstock-multprice':
        batch = [s for i in range(1, 31) if (s := params.get(f'FID_INPUT_ISCD_{i}'))]
        if any(s not in symbols for s in batch) or params.get('FID_INPUT_ISCD_31'):
            raise ValueError('Invalid batch')
        return dict(output=[_multi_row(s) for s in batch or symbols[:1]])
    symbol = (params.get('FID_INPUT_ISCD') or params.get('PDNO')
              or params.get('MKSC_SHRN_ISCD') or symbols[0])
    if symbol not in symbols:
        raise ValueError('Unknown domestic symbol')
    if path == _ETF_PRICE:
        if params.get('FID_COND_MRKT_DIV_CODE') != 'J' or params.get('FID_INPUT_ISCD') not in ETF_SYMBOLS:
            raise ValueError('Expected a KRX ETF')
        code, benchmark = _ETF_BENCHMARKS[symbol]
        quote = _price(symbol, risk=True)
        return {'output': {
            'etf_trgt_nmix_bstp_code': code, 'etf_rprs_bstp_kor_isnm': benchmark,
            'bstp_kor_isnm': 'ETF(실물복제/수익증권)',
            'stck_prpr': quote['stck_prpr'], 'stck_prdy_clpr': quote['stck_prdy_clpr'],
            'nav': quote['stck_prpr'] + '.00', 'prdy_last_nav': quote['stck_prdy_clpr'] + '.00',
            'prdy_ctrt': quote['prdy_ctrt'], 'nav_prdy_ctrt': quote['prdy_ctrt'],
        }}
    p = price_for(symbol)
    name = f'모의{symbol}'
    if action in ('inquire-price', 'inquire-price-2'):
        return dict(output=_price(symbol, action.endswith('-2')))
    if action == 'inquire-asking-price-exp-ccn':
        return _book(p, now, symbol)
    if action == 'inquire-time-itemchartprice':
        turnover = str(p * 100000)
        # Exec verifies a continuous ten-minute window against same-response
        # cumulative totals. Do not synthesize pre-open anchors at session start.
        minutes_since_open = (now.hour - 9) * 60 + now.minute
        bars = []
        for offset in range(min(30, max(1, minutes_since_open + 1))):
            minute = now - timedelta(minutes=offset)
            bars.append(dict(stck_bsop_date=day, stck_cntg_hour=minute.strftime('%H%M00'),
                             stck_prpr=str(p), stck_oprc=str(p), stck_lwpr=str(p - 10),
                             stck_hgpr=str(p + 10), cntg_vol='1000',
                             acml_tr_pbmn=str(p * (100000 - offset * 1000))))
        return dict(output1=dict(**_summary(p), hts_kor_isnm=name, stck_prdy_clpr=str(previous_close(symbol, p)),
                                 acml_tr_pbmn=turnover), output2=bars)
    if action in ('inquire-daily-itemchartprice', 'daily-short-sale', 'investor-trade-by-stock-daily'):
        return _stock_history(action, symbol, params, now)
    if action in ('search-stock-info', 'search-info'):
        product = dict(pdno=symbol, prdt_type_cd=params.get('PRDT_TYPE_CD') or '300', prdt_name=name,
                       prdt_abrv_name=name)
        if action == 'search-info':
            product.update(shtn_pdno=symbol, prdt_sale_stat_cd='01')
        else:
            product.update(mket_id_cd='STK', scty_grp_id_cd='ST', lstg_stqt='10000000',
                           idx_bztp_lcls_cd='0013', idx_bztp_lcls_cd_name='전기전자',
                           scts_mket_lstg_dt='20200102', kosdaq_mket_lstg_dt='')
        return dict(output=product)
    if action == 'program-trade-by-stock':
        return dict(output=[dict(**_summary(p), bsop_hour=hour, whol_smtn_seln_vol='500',
                                 whol_smtn_shnu_vol='1500', whol_smtn_ntby_qty='1000',
                                 whol_smtn_seln_tr_pbmn=str(p // 2000),
                                 whol_smtn_shnu_tr_pbmn=str(p // 2000 + p // 1000),
                                 whol_smtn_ntby_tr_pbmn=str(p // 1000))])
    if action == 'investor-trend-estimate':
        return dict(output2=[dict(bsop_hour_gb=hour[:4], frgn_fake_ntby_qty='1000',
                                  orgn_fake_ntby_qty='500', sum_fake_ntby_qty='1500')])
    if action == 'news-title':
        return dict(output=[dict(cntt_usiq_srno=day + symbol, news_ofer_entp_code='000',
                                 data_dt=params.get('FID_INPUT_DATE_1') or day, data_tm=hour,
                                 hts_pbnt_titl_cntt=f'{name} 모의 뉴스', news_lrdv_code='01',
                                 dorg='KIS mock', iscd1=symbol, iscd2='', iscd3='', iscd4='', iscd5='')])
    raise KeyError(path)
