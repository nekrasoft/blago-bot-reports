import unittest
from unittest.mock import Mock, patch

from work_counterparty_delivery import change_sheet_counterparty, row_hash


class CounterpartyDeliveryTest(unittest.TestCase):
    def setUp(self):
        self.columns = ['Дата', 'Контрагент', 'Примечание', 'Структура', 'Операция', 'Объект', 'Выручка', 'Тариф на дату вывоза']
        self.row = dict(zip(self.columns, ['14.12.2026', 'Старый', 'Место', 'ЮЛ - Контейнеры', 'Поступление по основной деятельности', '1', '11000', '']))
        self.job = {'fromName': 'Старый', 'toName': 'Новый', 'fromHash': row_hash(self.row), 'financialSnapshot': {'revenue': '11000', 'tariff': None}}
        self.sheet = Mock()
        self.sheet.get_all_values.side_effect = lambda: [[], self.columns, [self.row.get(c, '') for c in self.columns]]
        self.client = Mock()
        self.client.open_by_key.return_value.sheet1 = self.sheet

    def deliver(self):
        with patch('work_counterparty_delivery._load_schema', return_value={'google_sheet_url': 'https://docs.google.com/spreadsheets/d/test/edit', 'google_sheet_columns': self.columns}), patch('work_counterparty_delivery._parse_sheet_url', return_value=('test', None)), patch('work_counterparty_delivery.get_sheets_client', return_value=self.client):
            return change_sheet_counterparty(self.job)

    def test_existing_row_is_updated_and_original_sum_is_frozen(self):
        result = self.deliver()
        self.assertEqual(result, row_hash(self.row, 'Новый'))
        self.sheet.batch_update.assert_called_once_with([
            {'range': 'B3', 'values': [['Новый']]}, {'range': 'G3', 'values': [[11000.0]]}], value_input_option='RAW')

    def test_retry_after_lost_ack_accepts_target_name(self):
        self.row['Контрагент'] = 'Новый'
        self.assertEqual(self.deliver(), row_hash(self.row))

    def test_third_counterparty_and_changed_source_are_rejected(self):
        for field, value in [('Контрагент', 'Третий'), ('Объект', '2')]:
            old = self.row[field]; self.row[field] = value
            with self.assertRaises(ValueError): self.deliver()
            self.sheet.batch_update.assert_not_called()
            self.row[field] = old

    def test_duplicate_rows_are_rejected(self):
        values = [self.row.get(c, '') for c in self.columns]
        self.sheet.get_all_values.side_effect = lambda: [[], self.columns, values, values]
        with self.assertRaises(ValueError): self.deliver()
        self.sheet.batch_update.assert_not_called()
