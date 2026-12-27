import unittest
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import trip_report
from trip_pickup import parse_work_hours, prepare_trip_submission, trip_summary
from pickup_delivery import apply_volume_tariff, append_pickup_row
from map_client import get_trip_removal_counterparties
from test_pickup_delivery import Sheet
from test_trip_pickup import trip_data
with patch('maxapi.Bot'):
    import max_bot


class HourlyWorkTest(unittest.TestCase):
    def test_hourly_counterparties_do_not_mix_with_trips(self):
        with patch('map_client.get_counterparties', return_value=[
            {'id': 1, 'shortName': 'Ходки', 'operation_type': 'trip_removal'},
            {'id': 2, 'shortName': 'Почасовая', 'operation_type': 'hourly_work'}]):
            self.assertEqual([x['id'] for x in get_trip_removal_counterparties()], [1])
            self.assertEqual([x['id'] for x in get_trip_removal_counterparties('hourly_work')], [2])

    def test_hours_validation(self):
        self.assertEqual(parse_work_hours('2,5'), Decimal('2.50'))
        for value in ('0', '-1', 'NaN', 'Infinity', '2 часа', '1.001', '1001', '1e2', ''):
            with self.subTest(value=value), self.assertRaises(ValueError):
                parse_work_hours(value)

    def test_submission_keeps_files_identity_and_hours_on_retry(self):
        data = dict(trip_data(), hodka_hourly=True, hodka_hours='2.5')
        submission = prepare_trip_submission(data, source='telegram', user_id=42, name='Водитель', chat_id=1)
        self.assertEqual(submission['request']['report_type'], 'hourly')
        self.assertEqual(submission['request']['trip_details']['workHours'], '2.50')
        self.assertEqual(submission['row']['Объект'], '2.50')
        self.assertEqual(submission['row']['Структура'], 'ЮЛ - Аренда техники')
        self.assertEqual(submission['row']['Единица тарифа'], 'ч')
        self.assertNotIn('Объём, м³', submission['row'])
        self.assertNotIn('Приход', submission['row'])
        self.assertEqual(len(submission['request']['waybills']), 1)
        self.assertEqual(len(submission['request']['site_photos']), 1)
        for token in submission['request']['waybill_tokens'] + submission['photo_tokens']:
            self.assertIn(token, submission['row']['Примечание'])
        self.assertIn('Часы: 2.5', trip_summary(data))
        self.assertIn('Аренда техники:', trip_summary(data))
        data['hodka_hours'] = '8'
        self.assertIs(prepare_trip_submission(data, source='telegram', user_id=42, name='Водитель', chat_id=1), submission)

    def test_tariff_from_sheet_and_snapshot_formula(self):
        book = Mock()
        book.worksheet.return_value.get_all_values.return_value = [
            ['Контрагент', 'Ед.', 'Тариф'], ['Клиент', 'ч', '1 500,00']]
        row = {'Дата': '11.12.2026', 'Контрагент': 'Клиент', 'Объект': '2.5', 'Единица тарифа': 'ч'}
        result = apply_volume_tariff(book, row)
        self.assertEqual(result['Тариф на дату вывоза'], '1500.00')
        self.assertEqual(result['Выручка'], '3750.00')
        columns = ['Дата', 'Месяц', 'Примечание', 'Объект', 'Выручка', 'Объём, м³', 'Единица тарифа', 'Тариф на дату вывоза', 'Контрагент']
        sheet = Sheet()
        sheet.rows = [columns, ['10.12.2026', '=MONTH(A2)', 'Старый', '1', '=D2*100', '', '', '', 'Старый клиент']]
        sheet.row_values = lambda _: columns
        sheet.worksheet = book.worksheet
        sheet.fail_append = True
        schema = {'google_sheet_url': 'https://docs.google.com/spreadsheets/d/s/edit#gid=7', 'google_sheet_columns': columns}
        with patch('pickup_delivery.get_sheets_client', return_value=sheet), patch('pickup_delivery._load_schema', return_value=schema):
            with self.assertRaises(TimeoutError):
                append_pickup_row(row, 'hourly-id')
            book.worksheet.return_value.get_all_values.side_effect = AssertionError('Do not reread tariff after delivery')
            append_pickup_row(row, 'hourly-id')
        self.assertEqual(sheet.appends, 1)
        self.assertEqual(sheet.rows[-1][3], 2.5)
        self.assertTrue(sheet.rows[-1][4].startswith('=IF(G3="ч";ROUND(D3*H3;2);IF(G3="м³";'))
        self.assertIn("VLOOKUP(I3;'Бункеры'!$A:$F;", sheet.rows[-1][4])
        self.assertEqual(sheet.rows[-1][7], 1500)
        with patch('pickup_delivery.get_sheets_client', return_value=sheet), patch('pickup_delivery._load_schema', return_value=schema):
            append_pickup_row({'Дата': '11.12.2026', 'Контрагент': 'Бункеры', 'Объект': '1'}, 'legacy-after-hourly')
        legacy_formula = sheet.rows[-1][4]
        self.assertIn('IF(G3="ч";', legacy_formula)
        self.assertIn('IF(G3="м³";', legacy_formula)
        self.assertIn("VLOOKUP(I3;'Бункеры'!$A:$F;", legacy_formula)
        self.assertEqual(sheet.rows[-1][7], '')

    def test_wrong_unit_and_missing_tariff_block_delivery(self):
        for unit, tariff in [('м³', '1500'), ('ч', ''), ('ч', 'NaN'), ('ч', '0')]:
            book = Mock()
            book.worksheet.return_value.get_all_values.return_value = [
                ['Контрагент', 'Ед.', 'Тариф'], ['Клиент', unit, tariff]]
            with self.subTest(unit=unit, tariff=tariff), self.assertRaises(ValueError):
                apply_volume_tariff(book, {'Контрагент': 'Клиент', 'Объект': '2.5', 'Единица тарифа': 'ч'})


class HourlyHandlersTest(unittest.IsolatedAsyncioTestCase):
    async def test_w_starts_hourly_mode_in_both_bots(self):
        counterparties = [{'id': 7, 'shortName': 'Клиент', 'operation_type': 'hourly_work'}]
        for module, handler in [(trip_report, trip_report.hodka_start), (max_bot, max_bot.handle_hodka_start)]:
            data = {}
            async def update_data(**values):
                data.update(values)
            context = SimpleNamespace(user_data=data, update_data=update_data, clear=AsyncMock(), set_state=AsyncMock())
            event = SimpleNamespace(message=SimpleNamespace(text='/w', body=SimpleNamespace(text='/w'), answer=AsyncMock(), reply_text=AsyncMock()))
            with self.subTest(bot=module.__name__), patch.object(module, 'get_trip_removal_counterparties', return_value=counterparties) as get:
                await handler(event, context)
                get.assert_called_once_with('hourly_work')
                self.assertTrue(data['hodka_hourly'])
                self.assertEqual(data['hodka_counterparties'], counterparties)

    async def test_both_bots_skip_volume_and_request_waybill_after_hours(self):
        data = {'hodka_hourly': True}
        async def update_data(**values):
            data.update(values)
        context = SimpleNamespace(user_data=data, get_data=AsyncMock(return_value=data), update_data=update_data, set_state=AsyncMock())
        event = SimpleNamespace(message=SimpleNamespace(text='2,5', body=SimpleNamespace(text='2,5'), answer=AsyncMock(), reply_text=AsyncMock()))
        with patch.object(trip_report, '_ask_waybill', AsyncMock(return_value=4)) as ask:
            self.assertEqual(await trip_report.hodka_save_count(event, context), 4)
            ask.assert_awaited_once()
        with patch.object(max_bot, '_ask_waybill_max', AsyncMock()) as ask:
            await max_bot.handle_hodka_count(event, context)
            ask.assert_awaited_once()
        self.assertEqual(data['hodka_hours'], '2.50')
        self.assertIn('hodka_date_str', data)
