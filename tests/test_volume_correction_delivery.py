import unittest
from decimal import Decimal
from unittest.mock import Mock, patch

from pickup_delivery import correct_pickup_volume

KEY = '12345678-1234-1234-1234-123456789abc'
COLUMNS = ['Дата', 'Месяц', 'Примечание', 'Объект', 'Выручка', 'Объём, м³', 'Единица тарифа', 'Тариф на дату вывоза', 'Контрагент']


class VolumeCorrectionDeliveryTest(unittest.TestCase):
    def setUp(self):
        self.book = Mock()
        self.sheet = self.book.get_worksheet_by_id.return_value
        self.cells = ['11.12.2026', '12', f'Площадка [ВЫВОЗ:{KEY}]', '1', '36000', '30', 'м³', '1200', 'Клиент']
        self.sheet.row_values.side_effect = lambda row: COLUMNS if row == 2 else self.cells.copy()
        self.sheet.col_values.return_value = ['Примечание', '', self.cells[2]]
        self.row = {'Контрагент': 'Клиент', 'Объём, м³': '36', 'Единица тарифа': 'м³'}
        self.client = Mock()
        self.client.open_by_key.return_value = self.book
        self.schema = {'google_sheet_url': 'https://docs.google.com/spreadsheets/d/s/edit#gid=7', 'google_sheet_columns': COLUMNS}

    def deliver(self):
        with patch('pickup_delivery.get_sheets_client', return_value=self.client), patch('pickup_delivery._load_schema', return_value=self.schema):
            return correct_pickup_volume(self.row, KEY, '30')

    def test_bunker_correction_changes_only_volume_without_reading_or_writing_price(self):
        self.cells[5] = ''
        self.cells[6] = ''
        self.cells[7] = ''
        self.cells[4] = '2000'
        self.row['Объект'] = '1'
        with patch('pickup_delivery.get_sheets_client', return_value=self.client), patch('pickup_delivery._load_schema', return_value=self.schema):
            result = correct_pickup_volume(self.row, KEY, '8', accounting_only=True, allow_empty_volume=True)
        self.assertEqual(result, {'volume': '36.00', 'volumeOnly': True})
        self.assertEqual(self.sheet.batch_update.call_args.args[0], [{'range':'F3','values':[[36.0]]}])
        self.assertEqual(self.sheet.batch_update.call_args.kwargs['value_input_option'],'RAW')
        self.assertEqual(self.cells[4], '2000')

    def test_bunker_count_change_or_cleared_volume_after_first_revision_blocks_delivery(self):
        self.cells[6] = ''
        self.row['Объект'] = '2'
        with patch('pickup_delivery.get_sheets_client', return_value=self.client), patch('pickup_delivery._load_schema', return_value=self.schema):
            with self.assertRaisesRegex(ValueError,'Количество бункеров'):
                correct_pickup_volume(self.row, KEY, '30', accounting_only=True)
            self.cells[5] = ''
            with self.assertRaises(ValueError):
                correct_pickup_volume(self.row, KEY, '30', accounting_only=True)
        self.sheet.batch_update.assert_not_called()

    def test_only_volume_and_revenue_change_using_snapshot_tariff(self):
        result = self.deliver()
        self.assertEqual(result, {'volume': '36.00', 'tariff': '1200.00', 'revenue': '43200.00'})
        updates = self.sheet.batch_update.call_args.args[0]
        self.assertEqual([u['range'] for u in updates], ['F3', 'E3'])
        formula = updates[1]['values'][0][0]
        self.assertIn('IF(G3="м³";ROUND(F3*H3;2);', formula)
        self.assertIn('VLOOKUP(', formula)  # Legacy rows can safely inherit this formula.
        self.book.worksheet.assert_not_called()  # Never read today's customer tariff.
        self.book.batch_update.assert_not_called()  # No inserted or appended rows.

    def test_lost_response_retries_same_row_without_new_tariff(self):
        def write(updates, **kwargs):
            self.cells[5] = str(updates[0]['values'][0][0])
            if self.sheet.batch_update.call_count == 1:
                raise TimeoutError('Lost response after commit')
        self.sheet.batch_update.side_effect = write
        with self.assertRaises(TimeoutError):
            self.deliver()
        self.assertEqual(self.deliver()['revenue'], '43200.00')
        self.assertEqual(self.sheet.batch_update.call_args_list[0], self.sheet.batch_update.call_args_list[1])

    def test_conflicting_manual_sheet_edit_is_not_overwritten(self):
        self.cells[5] = '35'
        with self.assertRaisesRegex(ValueError, 'изменён'):
            self.deliver()
        self.sheet.batch_update.assert_not_called()

    def test_missing_duplicate_row_or_wrong_customer_blocks_delivery(self):
        for notes in ([], [f'[ВЫВОЗ:{KEY}]', f'[ВЫВОЗ:{KEY}]']):
            self.sheet.col_values.return_value = notes
            with self.assertRaises(ValueError):
                self.deliver()
        self.sheet.col_values.return_value = [f'[ВЫВОЗ:{KEY}]']
        self.cells[8] = 'Другой клиент'
        with self.assertRaises(ValueError):
            self.deliver()
        self.sheet.batch_update.assert_not_called()
