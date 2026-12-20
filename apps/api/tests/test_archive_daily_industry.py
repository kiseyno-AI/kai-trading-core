from __future__ import annotations

import csv
import json
from datetime import UTC, date, datetime
from hashlib import sha256

import pytest

from app.krx_archive.daily_industry import collect_industry

_EU = (b'DATAFLOW,LAST UPDATE,freq,reporter,partner,product,flow,indicators,TIME_PERIOD,OBS_VALUE\n'
       b'ESTAT:DS-045409(1.0),16/03/25 11:00:00,M,EU27_2020,KR,8542,1,VALUE_IN_EUROS,2024-12,109\n')


def test_weekly_capture_retains_valid_mirror_when_other_sources_are_down(tmp_path):
    before = datetime.now(UTC)

    def get(url):
        if url.startswith('https://ec.europa.eu/'):
            return _EU
        raise TimeoutError('unavailable')

    result = collect_industry(tmp_path, date(2025, 3, 20), get)
    assert result['incomplete']
    assert result['rows'] == 1
    assert result['sources']['eurostat.csv']['sha256'] == sha256(_EU).hexdigest()
    assert (tmp_path / 'eurostat.csv').read_bytes() == _EU
    with (tmp_path / 'industry.csv').open(encoding='utf-8') as stream:
        row, = csv.DictReader(stream)
    assert (row['series'], row['value'], row['unit']) == ('EU27_IMPORT_KR_8542_M', '109', 'EUR')
    assert datetime.fromisoformat(row['known_at']) >= before


def _table(code, unit, headings, entries):
    def row(cells):
        return '<tr>' + ''.join(f'<td>{value}</td>' for value in cells) + '</tr>'

    text = f'<p>[단위 : {unit}]</p><table id="t_Table_{code}">'
    return (text + row(['', *headings]) + row([''] * len(headings))
            + ''.join(row(values) for values in entries) + '</table>').encode()


def test_ship_orders_and_annual_values_stay_separate_and_bad_periods_are_excluded(tmp_path):
    def get(url):
        if 'stts_cd=115102' in url:
            period = '2024' if 'freq=Y' in url else '2025<br/>01월 p)'
            return _table('115102', '만CGT', [period], [('수주량', '93'), ('건조량', '82'), ('수주잔량', '3,867')])
        if 'stts_cd=115101' in url and 'freq=M' in url:
            return _table('115101', '억불', ['202501월', '202502월'],
                          [('무역수지', '40.8', '27.7'), ('수출', '43.8', '22.9'), ('수입', '3.0', '5.2')])
        if 'stts_cd=115401' in url:
            return _table('115401', '(생산및내수:십억원, 수출입:십억불)', ['2024'],
                          [('원화기준(10억원)', '생산', '-'), ('내수', '-'),
                           ('달러기준(10억불)', '수출', '0'), ('수입', '32.6')])
        return b'changed schema'

    result = collect_industry(tmp_path, date(2025, 3, 20), get)  # ISO week 12
    assert result['incomplete']
    assert result['rows'] == 11
    assert result['rejected_periods'] == ['115101M:2025-02-28']
    assert result['unreported'] == 2
    with (tmp_path / 'industry.csv').open(encoding='utf-8') as stream:
        rows = {r['series']: (r['observation_date'], r['value'], r['unit']) for r in csv.DictReader(stream)}
    assert rows['ENARA_115102_수주잔량_M'] == ('2025-01-31', '3867', '10K_CGT')
    assert rows['ENARA_115102_수주잔량_Y'] == ('2024-12-31', '3867', '10K_CGT')
    assert rows['ENARA_115401_수출_Y'] == ('2024-12-31', '0', '1B_USD')
    assert 'ENARA_115401_생산_Y' not in rows


def test_only_recognized_official_report_paths_are_archived_without_inferring_values(tmp_path):
    seen = []
    pdf = b'%PDF-1.6\n%%EOF'

    def get(url):
        seen.append(url)
        if url == 'https://mods.go.kr/board.es?mid=a10301050100&bid=216':
            return ('<a href="https://other.test/report.pdf"></a>'
                    '<a href="/boardDownload.es?bid=216&list_no=448159&seq=1" class="bf_pdf">'
                    '<span class="hdn">2025년 3월 산업활동동향의 pdf파일</span></a>').encode()
        if url == 'https://mods.go.kr/boardDownload.es?bid=216&list_no=448159&seq=1':
            return pdf
        if url == 'https://hd-hhi.com/en/investors/ir-data/monthly':
            return b"""<li class="board-item"><div class="board-content subject">April, 2025 - IR News</div>
                       <a onclick="front_file_download('irDataMonth', '10_1_abc-abc.pdf', 'ir')"></a></li>"""
        if url == 'https://hd-hhi.com/upload/irDataMonth/10_1_abc-abc.pdf':
            return b'<html>no pdf</html>'
        raise TimeoutError

    result = collect_industry(tmp_path, date(2025, 4, 25), get)
    assert len(seen) == 7  # two standard feeds, one timeout for the index site and four report requests
    assert result['incomplete'] and result['rows'] == 0
    assert not (tmp_path / 'industry.csv').exists()
    assert result['raw_reports'] == ['mods.pdf']
    assert (tmp_path / 'mods.pdf').read_bytes() == pdf
    assert 'hd' in result['failed']


def test_all_rejected_observations_mark_incomplete_and_an_idle_stop_is_never_swallowed(tmp_path):
    def get(url):
        if 'stts_cd=115101' in url:
            return _table('115101', '억불', ['202501월'], [('무역수지', '40.8'), ('수출', '33'), ('수입', '3')])
        if 'stts_cd=115102' in url:
            return _table('115102', '만CGT', ['202503월'], [('수주량', '93'), ('건조량', '82'), ('수주잔량', '3')])
        return b'changed schema'

    result = collect_industry(tmp_path, date(2025, 3, 13), get)
    assert result['incomplete'] and not (tmp_path / 'industry.csv').exists()
    assert result['rejected_periods'] == ['115101M:2025-01-31']
    assert '115101M.html' in result['failed']
    assert '115102M.html' in result['failed']

    def busy(url):
        raise RuntimeError('stop')

    empty = tmp_path / 'busy'
    empty.mkdir()
    with pytest.raises(RuntimeError, match='stop'):
        collect_industry(empty, date(2025, 3, 13), busy)
    assert not list(empty.iterdir())


def test_partial_retry_only_requests_unverified_inputs_and_preserves_observation_times(tmp_path):
    first, retry, final = (tmp_path / name for name in ('first', 'retry', 'final'))
    for path in (first, retry, final):
        path.mkdir()
    urls = []
    day = date(2025, 3, 13)

    def get(url):
        urls.append(url)
        if 'ec.europa.eu' in url:
            return _EU
        if 'stts_cd=115102' in url:
            return _table('115102', '만CGT', ['202501월'], [('수주량', '93'), ('건조량', '82'), ('수주잔량', '3')])
        if 'stts_cd=106601' in url and stage > 1:
            raise TimeoutError
        if 'mods.go.kr/board.es' in url:
            return ('<a href="/boardDownload.es?bid=216&list_no=123&seq=1" class="bf_pdf">'
                    '<span class="hdn">2024년 12월 산업활동동향의 pdf파일</span></a>').encode()
        if 'mods.go.kr/boardDownload' in url and stage > 1:
            return b'%PDF-1.6\n%%EOF'
        return b'provider error'

    stage = 1
    before = collect_industry(first, day, get)
    (first / 'receipt.json').write_text(json.dumps(before))
    urls.clear()
    stage = 2
    after = collect_industry(retry, day, get, previous=first)
    (retry / 'receipt.json').write_text(json.dumps(after))
    assert len(urls) == 4  # OECD, first e-Nara timeout, MODS PDF, HD index
    assert after['rows'] == 4
    assert (first / 'industry.csv').read_bytes() == (retry / 'industry.csv').read_bytes()
    assert after['raw_reports'] == ['mods.pdf']
    assert not any('mods.go.kr/board.es' in url or 'ec.europa.eu' in url for url in urls)
    assert any('hd-hhi.com/' in url for url in urls)
    assert after['sources']['mods.html'] == before['sources']['mods.html']
    (retry / 'eurostat.csv').write_bytes(b'damaged')
    urls.clear()
    result = collect_industry(final, day, get, previous=retry)
    assert result['rows'] == 4
    assert any('ec.europa.eu' in url for url in urls)
    assert not any('mods.go.kr/' in url for url in urls)
