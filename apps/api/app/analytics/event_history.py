"""Read independently verified KRX regular-session evidence for prospective stock candidates."""

from functools import lru_cache
from hashlib import sha256
from re import fullmatch

from app.agent_cli.runner import strict_json
from app.krx_archive.preopen_auction import _private
from app.krx_archive.sessions import xkrx
from app.krx_archive.text_documents import _read
from app.krx_archive.times import source_time

_PRICES = ('open_price', 'high_price', 'low_price', 'close_price')


@lru_cache(maxsize=1)
def _decode(raw: bytes):
    data = strict_json(raw)
    if (type(data['version']) is not int or data['version'] != 1
            or not fullmatch('[0-9a-f]{64}', data['sources']) or not isinstance(data['bars'], dict)):
        raise ValueError('invalid history archive')
    return data


def _archive(root):
    if root is None:
        raise ValueError('missing final bar evidence')
    try:
        _private(root)
        pin = _read(root / 'verified-history.sha256', 64).decode('ascii')
        raw = _read(root / 'verified-history.json', 8 << 20)
        if sha256(raw).hexdigest() != pin:
            raise ValueError('history archive changed')
        return _decode(raw), pin
    except (OSError, TypeError, KeyError) as exc:
        raise ValueError('unverified history archive') from exc


def _valid(prices):
    op, high, low, close = prices
    return 0 < low <= min(op, close) <= max(op, close) <= high


def _aligned(source, prices, reference):
    if prices == reference:
        return True
    if source != 'pykrx' or _valid(prices):
        return False
    op, high, low, close = prices
    # A known shifted export (H,L,C,O) or a price-only placeholder (0,C,C,C).
    return [close, op, high, low] == reference or (op == 0 and high == low == close == reference[3])


def _prefix(history, pin, symbol, first, start, cutoff):
    prefix = history.get('prefix', {}).get(symbol)
    if not prefix:
        return []
    verified = source_time(history['verified_at'])
    if (prefix['isin'] != first['standard_code'] or prefix['market'] != first['market']
            or verified > cutoff):
        raise ValueError('invalid historical identity')
    cal = xkrx()
    out = []
    for d in cal.sessions_in_range(start, cal.previous_session(str(first['trade_date']))):
        day = str(d.date())
        values = prefix['bars'].get(day)
        if (not values or len(values) != 5 or not all(type(x) is int and x > 0 for x in values)
                or not _valid(values[:4]) or cal.session_close(d).to_pydatetime() > verified):
            raise ValueError('unconfirmed prefix')
        out.append(dict(zip(_PRICES, values[:4], strict=True), volume=values[4], symbol=symbol,
                        market=first['market'], standard_code=first['standard_code'], trade_date=day,
                        captured_at=history['verified_at'], source='verified_pykrx_prefix', archive_sha256=pin))
    return out


def confirmed_bars(rows, symbol, cutoff, root, *, start=None):
    """Keep the exact dates. Never borrow a timestamp for an unconfirmed database row."""
    history, pin = None, None
    out = []
    calendar = xkrx()
    if rows and start and rows[0]['trade_date'] > start:
        history, pin = _archive(root)
        out = _prefix(history, pin, symbol, rows[0], start, cutoff)
    for row in rows:
        day = row['trade_date'].isoformat()
        close = calendar.session_close(day).to_pydatetime()
        observed = row['captured_at']
        if row['symbol'] != symbol or observed.utcoffset() is None or observed > cutoff:
            raise ValueError('invalid stock history identity or cutoff')
        bar = {**row, 'trade_date': day, 'captured_at': observed.isoformat()}
        source = row['source']
        prices = [row[k] for k in _PRICES]
        if type(row['volume']) is not int or row['volume'] <= 0 or any(type(v) is not int for v in prices):
            raise ValueError('unusable stock history')
        if (observed < close or 'carry_forward' in source or source in ('kis_quote_valuation', 'pykrx_fund')
                or not _valid(prices)):
            if history is None:
                history, pin = _archive(root)
            verified = source_time(history['verified_at'])
            values = history['bars'].get(symbol, {}).get(day)
            if (not close <= verified <= cutoff or not isinstance(values, list) or len(values) != 6
                    or values[0] != row['market'] or values[0] not in ('KOSPI', 'KOSDAQ')
                    or not all(type(v) is int and v > 0 for v in values[1:])
                    or not _valid(values[1:5]) or not _aligned(source, prices, values[1:5])):
                raise ValueError('missing or inconsistent final KRX bar')
            # The reference supplies the whole bar including regular-session volume.
            bar.update(zip(_PRICES, values[1:5], strict=True))
            bar.update(volume=values[5], source='verified_krx_archive', original_source=source,
                       original_volume=row['volume'], original_prices=prices,
                       original_captured_at=bar['captured_at'], captured_at=history['verified_at'],
                       archive_sha256=pin)
        out.append(bar)
    return out
