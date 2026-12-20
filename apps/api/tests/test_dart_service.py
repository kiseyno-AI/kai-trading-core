import unittest

from app.dart.service import DartService, build_fundamental_context_from_highlights, build_fundamentals_dataset


class FakeDartClient:
    async def lookup_corp_code(self, *, corp_code=None, stock_code=None, corp_name=None):
        self.lookup_args = {
            'corp_code': corp_code,
            'stock_code': stock_code,
            'corp_name': corp_name,
        }
        return {
            'corp_code': '00126380',
            'corp_name': '삼성전자',
            'stock_code': '005930',
            'modify_date': '20250101',
        }

    async def fetch_company_overview(self, corp_code):
        self.company_corp_code = corp_code
        return {
            'status': '000',
            'corp_name': '삼성전자',
            'stock_code': '005930',
            'ceo_nm': 'Test CEO',
        }

    async def fetch_filings(self, *, corp_code, bgn_de, end_de, page_count, last_reprt_at='Y'):
        self.filings_args = {
            'corp_code': corp_code,
            'bgn_de': bgn_de,
            'end_de': end_de,
            'page_count': page_count,
            'last_reprt_at': last_reprt_at,
        }
        return {
            'status': '000',
            'total_count': '1',
            'page_count': str(page_count),
            'page_no': '1',
            'list': [
                {
                    'rcept_no': '20250101000001',
                    'report_nm': '사업보고서',
                }
            ],
        }

    async def fetch_single_company_financial_statements(self, *, corp_code, bsns_year, reprt_code, fs_div):
        self.financials_args = {
            'corp_code': corp_code,
            'bsns_year': bsns_year,
            'reprt_code': reprt_code,
            'fs_div': fs_div,
        }
        return {
            'status': '000',
            'message': 'OK',
            'list': [
                {
                    'rcept_no': '20260311001234',
                    'reprt_code': reprt_code,
                    'bsns_year': bsns_year,
                    'sj_div': 'BS',
                    'sj_nm': '재무상태표',
                    'account_id': 'ifrs-full_Assets',
                    'account_nm': '자산총계',
                    'thstrm_nm': '제 57 기말',
                    'thstrm_amount': '500,000',
                    'frmtrm_nm': '제 56 기말',
                    'frmtrm_amount': '450,000',
                    'ord': '1',
                    'currency': 'KRW',
                },
                {
                    'rcept_no': '20260311001234',
                    'reprt_code': reprt_code,
                    'bsns_year': bsns_year,
                    'sj_div': 'BS',
                    'sj_nm': '재무상태표',
                    'account_id': 'ifrs-full_CurrentAssets',
                    'account_nm': '유동자산',
                    'thstrm_nm': '제 57 기말',
                    'thstrm_amount': '320,000',
                    'frmtrm_nm': '제 56 기말',
                    'frmtrm_amount': '300,000',
                    'ord': '2',
                    'currency': 'KRW',
                },
                {
                    'rcept_no': '20260311001234',
                    'reprt_code': reprt_code,
                    'bsns_year': bsns_year,
                    'sj_div': 'BS',
                    'sj_nm': '재무상태표',
                    'account_id': 'ifrs-full_CashAndCashEquivalents',
                    'account_nm': '현금및현금성자산',
                    'thstrm_nm': '제 57 기말',
                    'thstrm_amount': '90,000',
                    'frmtrm_nm': '제 56 기말',
                    'frmtrm_amount': '80,000',
                    'ord': '3',
                    'currency': 'KRW',
                },
                {
                    'rcept_no': '20260311001234',
                    'reprt_code': reprt_code,
                    'bsns_year': bsns_year,
                    'sj_div': 'IS',
                    'sj_nm': '손익계산서',
                    'account_id': 'ifrs-full_Revenue',
                    'account_nm': '매출액',
                    'thstrm_nm': '제 57 기',
                    'thstrm_amount': '100,000',
                    'thstrm_add_amount': '100,000',
                    'frmtrm_nm': '제 56 기',
                    'frmtrm_amount': '95,000',
                    'frmtrm_add_amount': '95,000',
                    'ord': '4',
                    'currency': 'KRW',
                },
                {
                    'rcept_no': '20260311001234',
                    'reprt_code': reprt_code,
                    'bsns_year': bsns_year,
                    'sj_div': 'IS',
                    'sj_nm': '손익계산서',
                    'account_id': 'dart_OperatingIncomeLoss',
                    'account_nm': '영업이익',
                    'thstrm_nm': '제 57 기',
                    'thstrm_amount': '20,000',
                    'frmtrm_nm': '제 56 기',
                    'frmtrm_amount': '18,000',
                    'ord': '5',
                    'currency': 'KRW',
                },
                {
                    'rcept_no': '20260311001234',
                    'reprt_code': reprt_code,
                    'bsns_year': bsns_year,
                    'sj_div': 'IS',
                    'sj_nm': '손익계산서',
                    'account_id': 'ifrs-full_ProfitLoss',
                    'account_nm': '당기순이익',
                    'thstrm_nm': '제 57 기',
                    'thstrm_amount': '15,000',
                    'frmtrm_nm': '제 56 기',
                    'frmtrm_amount': '14,000',
                    'ord': '6',
                    'currency': 'KRW',
                },
                {
                    'rcept_no': '20260311001234',
                    'reprt_code': reprt_code,
                    'bsns_year': bsns_year,
                    'sj_div': 'BS',
                    'sj_nm': '재무상태표',
                    'account_id': 'ifrs-full_Liabilities',
                    'account_nm': '부채총계',
                    'thstrm_nm': '제 57 기말',
                    'thstrm_amount': '300,000',
                    'frmtrm_nm': '제 56 기말',
                    'frmtrm_amount': '280,000',
                    'ord': '7',
                    'currency': 'KRW',
                },
                {
                    'rcept_no': '20260311001234',
                    'reprt_code': reprt_code,
                    'bsns_year': bsns_year,
                    'sj_div': 'BS',
                    'sj_nm': '재무상태표',
                    'account_id': 'ifrs-full_CurrentLiabilities',
                    'account_nm': '유동부채',
                    'thstrm_nm': '제 57 기말',
                    'thstrm_amount': '180,000',
                    'frmtrm_nm': '제 56 기말',
                    'frmtrm_amount': '165,000',
                    'ord': '8',
                    'currency': 'KRW',
                },
                {
                    'rcept_no': '20260311001234',
                    'reprt_code': reprt_code,
                    'bsns_year': bsns_year,
                    'sj_div': 'BS',
                    'sj_nm': '재무상태표',
                    'account_id': 'ifrs-full_Equity',
                    'account_nm': '자본총계',
                    'thstrm_nm': '제 57 기말',
                    'thstrm_amount': '200,000',
                    'frmtrm_nm': '제 56 기말',
                    'frmtrm_amount': '170,000',
                    'ord': '9',
                    'currency': 'KRW',
                },
                {
                    'rcept_no': '20260311001234',
                    'reprt_code': reprt_code,
                    'bsns_year': bsns_year,
                    'sj_div': 'CF',
                    'sj_nm': '현금흐름표',
                    'account_id': 'ifrs-full_CashFlowsFromUsedInOperatingActivities',
                    'account_nm': '영업활동순현금흐름',
                    'thstrm_nm': '제 57 기',
                    'thstrm_amount': '25,000',
                    'frmtrm_nm': '제 56 기',
                    'frmtrm_amount': '21,000',
                    'ord': '10',
                    'currency': 'KRW',
                },
            ],
        }

    async def download_document(self, *, rcept_no):
        self.document_args = {'rcept_no': rcept_no}
        return {
            'content': b'PK\x03\x04document',
            'content_type': 'application/zip',
            'filename': 'original.zip',
            'size_bytes': len(b'PK\x03\x04document'),
        }

    async def download_xbrl(self, *, rcept_no, reprt_code=None):
        self.xbrl_args = {'rcept_no': rcept_no, 'reprt_code': reprt_code}
        return {
            'content': b'PK\x03\x04xbrl',
            'content_type': 'application/octet-stream',
            'filename': 'xbrl.zip',
            'size_bytes': len(b'PK\x03\x04xbrl'),
        }


class DartServiceTests(unittest.IsolatedAsyncioTestCase):
    async def test_company_snapshot_combines_lookup_company_and_filings(self):
        client = FakeDartClient()
        service = DartService(client=client)

        result = await service.get_company_snapshot(stock_code='5930', filing_days=90, filings_limit=5)

        self.assertEqual(client.lookup_args['stock_code'], '005930')
        self.assertEqual(client.company_corp_code, '00126380')
        self.assertEqual(client.filings_args['corp_code'], '00126380')
        self.assertEqual(client.filings_args['page_count'], 5)
        self.assertEqual(result['lookup']['stock_code'], '005930')
        self.assertEqual(result['company']['corp_name'], '삼성전자')
        self.assertEqual(result['recent_filings']['items'][0]['rcept_no'], '20250101000001')

    async def test_company_snapshot_accepts_alpha_krx_short_code(self):
        client = FakeDartClient()
        service = DartService(client=client)

        await service.get_company_snapshot(stock_code='00088k')

        self.assertEqual(client.lookup_args['stock_code'], '00088K')

    async def test_company_snapshot_rejects_malformed_stock_code(self):
        client = FakeDartClient()
        service = DartService(client=client)

        with self.assertRaisesRegex(ValueError, 'valid KRX short code'):
            await service.get_company_snapshot(stock_code='ABC123')

        self.assertFalse(hasattr(client, 'lookup_args'))

    async def test_fundamentals_returns_normalized_financials_and_highlights(self):
        client = FakeDartClient()
        service = DartService(client=client)

        result = await service.get_fundamentals(stock_code='005930', business_year=2025)

        self.assertEqual(client.financials_args['corp_code'], '00126380')
        self.assertEqual(client.financials_args['bsns_year'], '2025')
        self.assertEqual(client.financials_args['reprt_code'], '11011')
        self.assertEqual(client.financials_args['fs_div'], 'CFS')
        self.assertEqual(result['request']['dataset'], 'fnlttSinglAcntAll')
        self.assertEqual(result['statements']['count'], 10)
        self.assertEqual(result['statements']['items'][0]['current_amount'], 500000)
        self.assertEqual(result['highlights']['total_assets']['current_amount'], 500000)
        self.assertEqual(result['highlights']['revenue']['current_cumulative_amount'], 100000)
        self.assertEqual(result['highlights']['ratios']['operating_margin'], '0.2000')
        self.assertEqual(
            result['fundamental_context']['normalized_facts']['balance_sheet']['current_assets']['current_value'],
            320000,
        )
        self.assertEqual(
            result['fundamental_context']['analysis']['leverage_liquidity']['metrics']['current_ratio'],
            '1.7778',
        )
        self.assertEqual(
            result['fundamental_context']['analysis']['cash_flow_quality']['metrics']['operating_cash_flow_to_net_income'],
            '1.6667',
        )
        self.assertEqual(
            result['fundamental_context']['normalized_facts']['cash_flow_statement']['investing_cash_flow']['status'],
            'missing',
        )

    async def test_fundamentals_keeps_period_and_statement_type_usability(self):
        client = FakeDartClient()
        service = DartService(client=client)

        result = await service.get_company_fundamentals(
            stock_code='005930',
            fiscal_year=2025,
            period='q1',
            statement_type='consolidated',
        )

        self.assertEqual(client.financials_args['reprt_code'], '11013')
        self.assertEqual(client.financials_args['fs_div'], 'CFS')
        self.assertEqual(result['request']['period'], 'q1')
        self.assertEqual(result['request']['period_scope'], 'year_to_date')
        self.assertEqual(result['request']['statement_type'], 'consolidated')

    async def test_company_fundamentals_rejects_mismatched_period_and_report_code(self):
        client = FakeDartClient()
        service = DartService(client=client)

        with self.assertRaisesRegex(ValueError, 'period and report_code refer to different filing windows'):
            await service.get_company_fundamentals(
                stock_code='005930',
                fiscal_year=2025,
                period='annual',
                report_code='11013',
            )

    async def test_get_filing_document_returns_download_metadata(self):
        client = FakeDartClient()
        service = DartService(client=client)

        result = await service.get_filing_document(rcept_no='20260407000001')

        self.assertEqual(client.document_args['rcept_no'], '20260407000001')
        self.assertEqual(result['artifact_type'], 'original_document')
        self.assertEqual(result['filename'], 'original.zip')
        self.assertEqual(result['size_bytes'], len(b'PK\x03\x04document'))

    async def test_get_filing_xbrl_normalizes_report_code(self):
        client = FakeDartClient()
        service = DartService(client=client)

        result = await service.get_filing_xbrl(
            rcept_no='20260407000001',
            report_code='11011',
        )

        self.assertEqual(client.xbrl_args['reprt_code'], '11011')
        self.assertEqual(result['artifact_type'], 'xbrl')
        self.assertEqual(result['report_code'], '11011')

    def test_build_fundamentals_dataset_matches_financial_industry_variants(self):
        dataset = build_fundamentals_dataset(
            {
                'list': [
                    {
                        'rcept_no': '20260407000001',
                        'reprt_code': '11011',
                        'bsns_year': '2024',
                        'sj_div': 'BS',
                        'sj_nm': '재무상태표',
                        'account_id': 'ifrs-full_Assets',
                        'account_nm': '자산총계',
                        'thstrm_amount': '1,325,242',
                        'ord': '10',
                        'currency': 'KRW',
                    },
                    {
                        'rcept_no': '20260407000001',
                        'reprt_code': '11011',
                        'bsns_year': '2024',
                        'sj_div': 'BS',
                        'sj_nm': '재무상태표',
                        'account_id': 'ifrs-full_Liabilities',
                        'account_nm': '부채총계',
                        'thstrm_amount': '1,017,688',
                        'ord': '35',
                        'currency': 'KRW',
                    },
                    {
                        'rcept_no': '20260407000001',
                        'reprt_code': '11011',
                        'bsns_year': '2024',
                        'sj_div': 'BS',
                        'sj_nm': '재무상태표',
                        'account_id': 'ifrs-full_Equity',
                        'account_nm': '자본총계',
                        'thstrm_amount': '307,554',
                        'ord': '24',
                        'currency': 'KRW',
                    },
                    {
                        'rcept_no': '20260407000001',
                        'reprt_code': '11011',
                        'bsns_year': '2024',
                        'sj_div': 'CIS',
                        'sj_nm': '포괄손익계산서',
                        'account_id': 'ifrs-full_FeeAndCommissionIncome',
                        'account_nm': '수수료수익',
                        'thstrm_amount': '1,192',
                        'ord': '19',
                        'currency': 'KRW',
                    },
                    {
                        'rcept_no': '20260407000001',
                        'reprt_code': '11011',
                        'bsns_year': '2024',
                        'sj_div': 'CIS',
                        'sj_nm': '포괄손익계산서',
                        'account_id': 'ifrs-full_RevenueFromInterest',
                        'account_nm': '이자수익',
                        'thstrm_amount': '83,149',
                        'ord': '23',
                        'currency': 'KRW',
                    },
                    {
                        'rcept_no': '20260407000001',
                        'reprt_code': '11011',
                        'bsns_year': '2024',
                        'sj_div': 'CIS',
                        'sj_nm': '포괄손익계산서',
                        'account_id': 'ifrs-full_ProfitLossFromOperatingActivities',
                        'account_nm': '영업이익(손실)',
                        'thstrm_amount': '6,847',
                        'ord': '32',
                        'currency': 'KRW',
                    },
                    {
                        'rcept_no': '20260407000001',
                        'reprt_code': '11011',
                        'bsns_year': '2024',
                        'sj_div': 'CIS',
                        'sj_nm': '포괄손익계산서',
                        'account_id': 'ifrs-full_ProfitLoss',
                        'account_nm': '당기순이익',
                        'thstrm_amount': '7,013',
                        'ord': '30',
                        'currency': 'KRW',
                    },
                    {
                        'rcept_no': '20260407000001',
                        'reprt_code': '11011',
                        'bsns_year': '2024',
                        'sj_div': 'CF',
                        'sj_nm': '현금흐름표',
                        'account_id': 'ifrs-full_CashFlowsFromUsedInOperatingActivities',
                        'account_nm': '영업활동순현금흐름',
                        'thstrm_amount': '-11,878',
                        'ord': '28',
                        'currency': 'KRW',
                    },
                    {
                        'rcept_no': '20260407000001',
                        'reprt_code': '11011',
                        'bsns_year': '2024',
                        'sj_div': 'SCE',
                        'sj_nm': '자본변동표',
                        'account_id': 'ifrs-full_ProfitLoss',
                        'account_nm': '당기순이익',
                        'account_detail': '자본 [구성요소]|이익잉여금 [구성요소]',
                        'thstrm_amount': '7,013',
                        'ord': '16',
                        'currency': 'KRW',
                    },
                ],
            }
        )

        self.assertEqual(dataset['highlights']['revenue']['account_id'], 'ifrs-full_RevenueFromInterest')
        self.assertEqual(dataset['highlights']['operating_income']['account_id'], 'ifrs-full_ProfitLossFromOperatingActivities')
        self.assertEqual(dataset['highlights']['net_income']['statement_type'], 'CIS')
        self.assertEqual(dataset['highlights']['operating_cash_flow']['account_name'], '영업활동순현금흐름')

    def test_build_fundamentals_dataset_prefers_primary_statement_rows_over_component_rows(self):
        dataset = build_fundamentals_dataset(
            {
                'list': [
                    {
                        'rcept_no': '20260407000002',
                        'reprt_code': '11011',
                        'bsns_year': '2024',
                        'sj_div': 'SCE',
                        'sj_nm': '자본변동표',
                        'account_id': 'ifrs-full_Equity',
                        'account_nm': '자본총계',
                        'account_detail': '자본 [구성요소]|이익잉여금 [구성요소]',
                        'thstrm_amount': '297,547',
                        'ord': '17',
                        'currency': 'KRW',
                    },
                    {
                        'rcept_no': '20260407000002',
                        'reprt_code': '11011',
                        'bsns_year': '2024',
                        'sj_div': 'BS',
                        'sj_nm': '재무상태표',
                        'account_id': 'ifrs-full_Equity',
                        'account_nm': '자본총계',
                        'account_detail': '-',
                        'thstrm_amount': '307,554',
                        'ord': '24',
                        'currency': 'KRW',
                    },
                ],
            }
        )

        self.assertEqual(dataset['highlights']['total_equity']['statement_type'], 'BS')
        self.assertEqual(dataset['highlights']['total_equity']['current_amount'], 307554)

    def test_build_fundamentals_dataset_handles_missing_accounts_gracefully_in_context(self):
        dataset = build_fundamentals_dataset(
            {
                'list': [
                    {
                        'rcept_no': '20260407000004',
                        'reprt_code': '11011',
                        'bsns_year': '2024',
                        'sj_div': 'IS',
                        'sj_nm': '손익계산서',
                        'account_id': 'ifrs-full_Revenue',
                        'account_nm': '매출액',
                        'thstrm_amount': '1000',
                        'ord': '1',
                        'currency': 'KRW',
                    },
                    {
                        'rcept_no': '20260407000004',
                        'reprt_code': '11011',
                        'bsns_year': '2024',
                        'sj_div': 'BS',
                        'sj_nm': '재무상태표',
                        'account_id': 'ifrs-full_Liabilities',
                        'account_nm': '부채총계',
                        'thstrm_amount': '500',
                        'ord': '2',
                        'currency': 'KRW',
                    },
                ],
            }
        )

        context = dataset['highlights']
        self.assertIsNone(context['ratios']['operating_margin'])
        fundamental_context = build_fundamental_context_from_highlights(context)

        self.assertEqual(
            fundamental_context['normalized_facts']['balance_sheet']['total_assets']['status'],
            'missing',
        )
        self.assertEqual(fundamental_context['analysis']['profitability']['status'], 'missing')
        self.assertIn(
            'balance_sheet.total_assets',
            fundamental_context['coverage']['missing_fact_keys'],
        )

    def test_build_fundamental_context_treats_hydrated_null_account_highlights_as_missing(self):
        fundamental_context = build_fundamental_context_from_highlights(
            {
                'revenue': {
                    'statement_type': 'IS',
                    'statement_name': '손익계산서',
                    'account_id': 'ifrs-full_Revenue',
                    'account_name': '매출액',
                    'current_amount': 1000,
                    'current_cumulative_amount': 1000,
                    'prior_amount': 900,
                    'prior_cumulative_amount': 900,
                    'pre_prior_amount': None,
                    'currency': 'KRW',
                },
                'inventories': {
                    'statement_type': None,
                    'statement_name': None,
                    'account_id': None,
                    'account_name': None,
                    'current_amount': None,
                    'current_cumulative_amount': None,
                    'prior_amount': None,
                    'prior_cumulative_amount': None,
                    'pre_prior_amount': None,
                    'currency': None,
                },
                'ratios': {},
            }
        )

        self.assertEqual(
            fundamental_context['normalized_facts']['balance_sheet']['inventories']['status'],
            'missing',
        )
        self.assertEqual(fundamental_context['coverage']['mapped_fact_count'], 1)
        self.assertIn(
            'balance_sheet.inventories',
            fundamental_context['coverage']['missing_fact_keys'],
        )


class StatementTotalTests(unittest.TestCase):
    def test_missing_statement_identity_is_not_proof_of_income(self):
        for sj in (None, '', '  ', 'UNKNOWN'):
            rows = [dict(sj_div=sj, account_id=key, thstrm_amount='45')
                    for key in ('ifrs-full_Revenue', 'ifrs-full_ProfitLoss')]
            facts = build_fundamentals_dataset({'list': rows})['highlights']
            assert facts['revenue'] is None and facts['net_income'] is None

    def test_customer_contracts_keep_their_identity_under_short_labels(self):
        for label in ('매출', '수익'):
            row = dict(sj_div=' is ', account_id='ifrs-full_RevenueFromContractsWithCustomers',
                       account_nm=label, thstrm_amount='130')
            assert build_fundamentals_dataset({'list': [row]})['highlights']['revenue']['current_amount'] == 130

    def test_comparative_only_total_keeps_prior_values_without_imputing_sales(self):
        prior = dict(sj_div='IS', account_id='ifrs-full_Revenue', account_nm='매출액',
                     frmtrm_amount='120', frmtrm_add_amount='210')
        current = dict(prior, thstrm_amount='90', account_nm='Sales')
        highlights = build_fundamentals_dataset({'list': [prior]})['highlights']
        facts = build_fundamental_context_from_highlights(highlights)['normalized_facts']
        sales = facts['income_statement']['revenue']
        assert sales['current_value'] is None and sales['prior_value'] == 210 and sales['prior_amount'] == 120
        for rows in ([prior, current], [current, prior]):
            assert build_fundamentals_dataset({'list': rows})['highlights']['revenue']['current_amount'] == 90

    def test_loss_sign_is_checked_against_same_period_expenses(self):
        for loss, sales in (('-20', '80'), ('20', '80'), ('20', '120')):
            rows = [dict(sj_div='IS', account_nm=name, currency='KRW', thstrm_amount=value)
                    for name, value in (('매출', sales), ('영업비용', '100'), ('영업손실', loss))]
            highlights = build_fundamentals_dataset({'list': rows})['highlights']
            assert highlights['revenue']['current_amount'] == int(sales)
            assert highlights['operating_income']['current_amount'] == int(sales) - 100
            assert highlights['ratios']['operating_margin'] == ('-0.2500' if sales == '80' else '0.1667')
        conflict = dict(rows[1], thstrm_amount='101')
        assert build_fundamentals_dataset({'list': [*rows, conflict]})['highlights']['revenue'] is None

    def test_loss_magnitude_can_differ_from_the_sign_of_the_cumulative_result(self):
        rows = [dict(sj_div='IS', account_nm=name, currency='KRW', thstrm_amount=current, thstrm_add_amount=ytd)
                for name, current, ytd in (('매출총이익', '80', '220'), ('판매비와관리비', '100', '200'),
                                           ('영업손실', '20', '20'))]
        dataset = build_fundamentals_dataset({'list': rows})
        result = dataset['highlights']['operating_income']
        assert result['current_amount'] == -20 and result['current_cumulative_amount'] == 20
        assert dataset['items'][2]['current_amount'] == 20
        for different in (dict(rows[0], currency='USD'), dict(rows[0], rcept_no='other'),
                          dict(rows[0], account_detail='member')):
            unverified = build_fundamentals_dataset({'list': [different, *rows[1:]]})['highlights']
            assert unverified['operating_income']['current_amount'] == 20

    def test_revenue_and_margins_use_statement_total_ahead_of_interest_in_either_order(self):
        for component_id, total_id, label in (
            ('ifrs-full_RevenueFromInterest', 'ifrs-full_Revenue', '매출액'),
            ('-표준계정코드 미사용-', '-표준계정코드 미사용-', '영업수익'),
            ('ifrs-full_RevenueFromInterest', 'ifrs-full_Revenue', 'I. 영업수익'),
        ):
            interest = dict(sj_div='CIS', account_id=component_id, account_nm='이자수익', thstrm_amount='5',
                            thstrm_add_amount='10', ord='1')
            total = dict(sj_div='CIS', account_id=total_id, account_nm=label, thstrm_amount='100',
                         thstrm_add_amount='200', frmtrm_add_amount='120', ord='2')
            profit = dict(sj_div='CIS', account_id='dart_OperatingIncomeLoss', account_nm='영업이익',
                          thstrm_add_amount='20')
            for items in ([interest, total, profit], [total, interest, profit]):
                highlights = build_fundamentals_dataset({'list': items})['highlights']
                assert highlights['revenue']['current_cumulative_amount'] == 200
                assert highlights['revenue']['prior_cumulative_amount'] == 120
                assert highlights['ratios']['operating_margin'] == '0.1000'


    def test_cash_flow_and_equity_movements_do_not_stand_in_for_an_income_statement(self):
        highlights = build_fundamentals_dataset({'list': [
            dict(sj_div='CF', account_id='ifrs-full_AdjustmentsForInterestIncome', account_nm='이자수익',
                 thstrm_amount='100'),
            dict(sj_div='SCE', account_id='ifrs-full_ProfitLoss', account_nm='당기순이익', thstrm_amount='50'),
        ]})['highlights']
        assert highlights['revenue'] is None
        assert highlights['net_income'] is None
        assert highlights['ratios']['net_margin'] is None


    def test_financial_fallback_is_preserved_when_no_primary_revenue_is_reported(self):
        interest = dict(sj_div='IS', account_id='ifrs-full_RevenueFromInterest', account_nm='이자수익',
                        thstrm_amount='100')
        segment = dict(sj_div='IS', account_id='ifrs-full_Revenue', account_nm='매출액', thstrm_amount='40',
                       account_detail='[구성요소] A')
        highlights = build_fundamentals_dataset({'list': [interest, segment]})['highlights']
        assert highlights['revenue']['current_amount'] == 100


    def test_parent_share_must_not_be_used_for_total_net_income(self):
        parent = dict(sj_div='IS', account_id='ifrs-full_ProfitLossAttributableToOwnersOfParent',
                      account_nm='당기순이익', thstrm_amount='50')
        total = dict(sj_div='IS', account_id='ifrs-full_ProfitLoss', account_nm='연결당기순이익',
                     thstrm_amount='60')
        assert build_fundamentals_dataset({'list': [parent]})['highlights']['net_income'] is None
        for rows in ([parent, total], [total, parent]):
            assert build_fundamentals_dataset({'list': rows})['highlights']['net_income']['current_amount'] == 60


    def test_zero_sales_are_retained_and_conflicting_account_labels_do_not_create_sales(self):
        interest = dict(sj_div='CIS', account_id='ifrs-full_RevenueFromInterest', account_nm='이자수익',
                        thstrm_amount='10')
        revenue = dict(sj_div='CIS', account_id='ifrs-full_Revenue', account_nm='매출액', thstrm_amount='0')
        assert build_fundamentals_dataset({'list': [interest, revenue]})['highlights']['revenue']['current_amount'] == 0
        for row in (dict(revenue, account_nm='영업이익'), dict(revenue, account_id='ifrs-full_GrossProfit', account_nm='영업수익')):
            assert build_fundamentals_dataset({'list': [row]})['highlights']['revenue'] is None


    def test_mislabeled_operating_revenue_requires_same_basis_statement_identity(self):
        sales = dict(account_id='ifrs-full_GrossProfit', account_nm='영업수익', sj_div='CIS',
                     thstrm_amount='120', currency='KRW')
        expense = dict(account_nm='영업비용', sj_div='CIS', thstrm_amount='108', currency='KRW')
        income = dict(account_nm='영업이익', sj_div='CIS', thstrm_amount='12', currency='KRW')
        for other in (dict(expense, sj_div='IS'), dict(expense, currency='USD'),
                      dict(expense, thstrm_amount='107'), dict(expense, account_detail='segment'),
                      dict(expense, thstrm_amount=None, thstrm_add_amount='108')):
            assert build_fundamentals_dataset({'list': [sales, other, income]})['highlights']['revenue'] is None
        highlights = build_fundamentals_dataset({'list': [sales, expense, income]})['highlights']
        assert highlights['revenue']['current_amount'] == 120
        assert highlights['gross_profit'] is None
        assert highlights['ratios']['operating_margin'] == '0.1000'


    def test_generic_income_label_requires_validation_against_cost_and_gross_profit(self):
        rows = [dict(sj_div='IS', account_nm=label, currency='KRW', thstrm_amount=value)
                for label, value in (('수익', '90'), ('매출총이익', '30'), ('매출원가', '60'))]
        assert build_fundamentals_dataset({'list': rows})['highlights']['revenue']['current_amount'] == 90
        assert build_fundamentals_dataset({'list': rows[:2]})['highlights']['revenue'] is None


    def test_component_sales_cannot_become_the_company_total_on_their_own(self):
        segment = dict(sj_div='IS', account_id='ifrs-full_Revenue', account_nm='매출액', thstrm_amount='40',
                       account_detail='[구성요소] A')
        assert build_fundamentals_dataset({'list': [segment]})['highlights']['revenue'] is None


if __name__ == '__main__':
    unittest.main()
