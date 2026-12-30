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


def confirmed_bars(rows, symbol, cutoff, root):
    """Keep the exact dates. Never borrow a timestamp for an unconfirmed database row."""
    history, pin = None, None
    out = []
    calendar = xkrx()
    for row in rows:
        day = row['trade_date'].isoformat()
        close = calendar.session_close(day).to_pydatetime()
        observed = row['captured_at']
        if row['symbol'] != symbol or observed.utcoffset() is None or observed > cutoff:
            raise ValueError('invalid stock history identity or cutoff')
        bar = {**row, 'trade_date': day, 'captured_at': observed.isoformat()}
        source = row['source']
        if (observed < close or 'carry_forward' in source or source in ('kis_quote_valuation', 'pykrx_fund')):
            if history is None:
                history, pin = _archive(root)
            verified = source_time(history['verified_at'])
            values = history['bars'].get(symbol, {}).get(day)
            if (not close <= verified <= cutoff or not isinstance(values, list) or len(values) != 6
                    or values[0] != row['market'] or values[0] not in ('KOSPI', 'KOSDAQ')
                    or not all(type(v) is int and v > 0 for v in values[1:])
                    or values[1:5] != [row[k] for k in _PRICES] or row['volume'] <= 0):
                raise ValueError('missing or inconsistent final KRX bar')
            # The reference supplies the whole bar including regular-session volume.
            # Do not mix its prices with a consolidated or provisional volume.
            bar.update(zip(_PRICES, values[1:5], strict=True))
            bar.update(volume=values[5], source='verified_krx_archive', original_source=source,
                       original_captured_at=bar['captured_at'], captured_at=history['verified_at'],
                       archive_sha256=pin)
        out.append(bar)
    return out
