from __future__ import annotations

import fcntl
import logging
import os
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from datetime import datetime
import threading

import httpx
from gspread.utils import ValueRenderOption

from persistent_context import state_directory
from map_client import _get_base_url, _get_write_api_headers
from sheets_client import _load_schema, _parse_sheet_url, _col_letter, get_sheets_client

logger = logging.getLogger(__name__)


def apply_volume_tariff(spreadsheet, row: dict) -> dict:
    """Resolve the tariff only for new volume-based rows; the sheet row is the snapshot."""
    unit = row.get('Единица тарифа')
    if unit not in ('м³', 'ч'):
        return row
    tariff_header = 'Тариф за час' if unit == 'ч' else 'Тариф за м³'
    def positive(value):
        try:
            number = Decimal(str(value).replace('\u00a0', '').replace('\u202f', '').replace(' ', '').replace('₽', '').replace(',', '.'))
        except InvalidOperation:
            raise ValueError('Не заполнено корректное количество или тариф.')
        if not number.is_finite() or number <= 0:
            raise ValueError('Количество и тариф должны быть больше нуля.')
        return number
    volume = positive(row.get('Объект' if unit == 'ч' else 'Объём, м³', ''))
    values = spreadsheet.worksheet('Бункеры').get_all_values()
    aliases = {'Ед.': 'Единица тарифа', 'Тариф': tariff_header}
    headers = [aliases.get(str(name).strip(), str(name).strip()) for name in values[0]] if values else []
    if not {'Контрагент', 'Единица тарифа', tariff_header}.issubset(headers):
        raise ValueError('На вкладке «Бункеры» нужны колонки «Контрагент», «Ед.» и «Тариф».')
    if any(headers.count(name) != 1 for name in ('Контрагент', 'Единица тарифа', tariff_header)):
        raise ValueError('На вкладке «Бункеры» повторяются колонки контрагента или тарифа.')
    prices = [dict(zip(headers, values_row)) for values_row in values[1:]]
    matches = [p for p in prices if str(p.get('Контрагент', '')).strip() == row['Контрагент']]
    if len(matches) != 1 or matches[0].get('Единица тарифа') != unit:
        raise ValueError(f"Заполните тариф за {unit} для {row['Контрагент']} на вкладке «Бункеры».")
    tariff = positive(matches[0].get(tariff_header, '')).quantize(Decimal('0.01'), rounding=ROUND_HALF_UP)
    if tariff <= 0:
        raise ValueError('Тариф после округления должен быть больше нуля.')
    return {**row, **({'Структура': 'ЮЛ - Аренда техники'} if unit == 'ч' else {}), 'Тариф на дату вывоза': str(tariff),
            'Выручка': str((volume * tariff).quantize(Decimal('0.01'), rounding=ROUND_HALF_UP)),
            '_skip_formula_columns': [*row.get('_skip_formula_columns', []), 'Выручка']}


def _snapshot_revenue_formula(columns, number, unit):
    def cell(name):
        return _col_letter(columns.index(name) + 1) + str(number)
    volume, tariff, count = cell('Объём, м³'), cell('Тариф на дату вывоза'), cell('Объект')
    unit_cell, customer = cell('Единица тарифа'), cell('Контрагент')
    lookup = f"VLOOKUP({customer};'Бункеры'!$A:$F;{{column}};FALSE)"
    legacy = f'IF({lookup.format(column=6)}>0;{lookup.format(column=6)};{lookup.format(column=5)})'
    formula = f'=IF({unit_cell}="м³";ROUND({volume}*{tariff};2);{count}*{legacy})'
    if unit == 'ч':
        formula = f'=IF({unit_cell}="ч";ROUND({count}*{tariff};2);{formula[1:]})'
    return formula


def append_pickup_row(row: dict, submission_key: str, *, marker_kind: str = 'ВЫВОЗ') -> None:
    """Write one atomic row; recover an ambiguous result by its marker."""
    client = get_sheets_client()
    client.set_timeout(60)
    schema = _load_schema()
    url = os.environ.get('GOOGLE_SHEET_URL') or schema.get('google_sheet_url')
    if not url:
        raise ValueError('Не задана расчётная таблица')
    sheet_id, gid = _parse_sheet_url(url)
    spreadsheet = client.open_by_key(sheet_id)
    worksheet = spreadsheet.get_worksheet_by_id(gid) if gid is not None else spreadsheet.sheet1
    columns = schema['google_sheet_columns']
    marker = f'[{marker_kind}:{submission_key}]'
    notes = worksheet.col_values(columns.index('Примечание') + 1)
    matches = [index + 1 for index, note in enumerate(notes) if marker in str(note)]
    if len(matches) > 1:
        raise ValueError('В таблице обнаружены повторные метки отчёта')
    if matches:
        return
    if row.get('Единица тарифа') in ('м³', 'ч'):
        headers = worksheet.row_values(2)
        if headers[:len(columns)] != columns:
            raise ValueError('Обновите заголовки кассы перед записью объёмного тарифа.')
        row = apply_volume_tariff(spreadsheet, row)
    destination = max(1, len(worksheet.col_values(columns.index('Дата') + 1)))
    values = dict(row)
    values['Примечание'] = f"{row.get('Примечание', '')} {marker}".strip()
    cells = []
    for name in columns:
        value = values.get(name, '')
        if name == 'Дата':
            value = (datetime.strptime(str(value), '%d.%m.%Y') - datetime(1899, 12, 30)).days
        elif name in ('Объект', 'Расход', 'Приход', 'Объём, м³', 'Тариф на дату вывоза', 'Выручка') and value != '':
            value = float(str(value).replace(',', '.'))
        if name == 'Выручка' and row.get('Единица тарифа') in ('м³', 'ч'):
            formula = _snapshot_revenue_formula(columns, destination + 1, row.get('Единица тарифа'))
            cells.append({'userEnteredValue': {'formulaValue': formula}})
            continue
        cells.append({'userEnteredValue': {'numberValue': value} if isinstance(value, (int, float)) else {'stringValue': str(value)}})
    area = dict(sheetId=worksheet.id, startRowIndex=destination, endRowIndex=destination + 1)
    requests = [
        {'insertDimension': {'range': dict(sheetId=worksheet.id, dimension='ROWS', startIndex=destination, endIndex=destination + 1),
                             'inheritFromBefore': True}},
        {'repeatCell': {'range': dict(area, startColumnIndex=columns.index('Дата'), endColumnIndex=columns.index('Дата') + 1),
                        'cell': {'userEnteredFormat': {'numberFormat': {'type': 'DATE', 'pattern': 'dd.mm.yyyy'}}},
                        'fields': 'userEnteredFormat.numberFormat'}},
    ]
    # Expenses must leave the sheet-managed balance untouched, including queued older payloads.
    balance = columns.index('Сальдо') if marker_kind == 'РАСХОД' and 'Сальдо' in columns else len(columns)
    for start, end in ((0, balance), (balance + 1, len(columns))):
        if start < end:
            requests.append({'updateCells': {'start': dict(sheetId=worksheet.id, rowIndex=destination, columnIndex=start),
                                             'rows': [{'values': cells[start:end]}], 'fields': 'userEnteredValue'}})
    for name in row.get('_formula_columns', schema.get('formula_columns', ['Месяц', 'Выручка'])):
        if name not in columns or name in row.get('_skip_formula_columns', []) or (marker_kind == 'РАСХОД' and name == 'Сальдо'):
            continue
        column = columns.index(name)
        letter = _col_letter(column + 1)
        formulas = worksheet.get(f'{letter}1:{letter}{destination}', value_render_option=ValueRenderOption.formula)
        for index in range(len(formulas) - 1, -1, -1):
            if formulas[index] and str(formulas[index][0]).startswith('='):
                source = dict(sheetId=worksheet.id, startRowIndex=index, endRowIndex=index + 1,
                              startColumnIndex=column, endColumnIndex=column + 1)
                requests.append({'copyPaste': {'source': source, 'destination': dict(area, startColumnIndex=column, endColumnIndex=column + 1),
                                               'pasteType': 'PASTE_FORMULA'}})
                break
    # Inserting the row, values, marker and formulas is one atomic Sheets operation.
    spreadsheet.batch_update({'requests': requests})


def correct_pickup_volume(row: dict, submission_key: str, expected_volume, *, accounting_only=False, allow_empty_volume=False) -> dict:
    """Change only volume/revenue in the existing row; preserve its original tariff."""
    schema = _load_schema()
    sheet_id, gid = _parse_sheet_url(os.environ.get('GOOGLE_SHEET_URL') or schema['google_sheet_url'])
    client = get_sheets_client()
    client.set_timeout(60)
    book = client.open_by_key(sheet_id)
    sheet = book.get_worksheet_by_id(gid) if gid is not None else book.sheet1
    columns = schema['google_sheet_columns']
    if sheet.row_values(2)[:len(columns)] != columns:
        raise ValueError('Заголовки кассы не соответствуют схеме.')
    marker = f'[ВЫВОЗ:{submission_key}]'
    notes = sheet.col_values(columns.index('Примечание') + 1)
    matches = [i + 1 for i, note in enumerate(notes) if marker in str(note)]
    if len(matches) != 1:
        raise ValueError('Не найдена единственная строка отчёта. Нужна проверка таблицы.')
    number = matches[0]
    cells = sheet.row_values(number)
    source = dict(zip(columns, cells))
    allowed_units = ('', 'бункер') if accounting_only else ('м³',)
    if source.get('Контрагент') != row.get('Контрагент') or source.get('Единица тарифа', '') not in allowed_units:
        raise ValueError('Контрагент или единица тарифа строки изменены. Нужна сверка.')
    def positive(value):
        try:
            parsed = Decimal(str(value).replace(' ', '').replace('\u00a0', '').replace(',', '.'))
        except InvalidOperation:
            raise ValueError('Не заполнен объём или сохранённый тариф строки.')
        if not parsed.is_finite() or parsed <= 0:
            raise ValueError('Объём и сохранённый тариф должны быть больше нуля.')
        parsed = parsed.quantize(Decimal('0.01'), rounding=ROUND_HALF_UP)
        if parsed <= 0:
            raise ValueError('Количество или тариф после округления равны нулю.')
        return parsed
    volume = positive(row['Объём, м³'])
    current_value = source.get('Объём, м³', '')
    if accounting_only and not str(current_value).strip() and allow_empty_volume:
        current_value = expected_volume
    current = positive(current_value)
    if current not in (positive(expected_volume), volume):
        raise ValueError('Объём в таблице изменён после создания корректировки. Проверьте расхождение.')
    if accounting_only:
        if positive(source.get('Объект', '')) != positive(row.get('Объект', '')):
            raise ValueError('Количество бункеров в таблице изменено. Нужна сверка.')
        if volume > 100000:
            raise ValueError('Объём превышает допустимый предел.')
        column = _col_letter(columns.index('Объём, м³') + 1)
        sheet.batch_update([{'range': f'{column}{number}', 'values': [[float(volume)]]}], value_input_option='RAW')
        return {'volume': str(volume), 'volumeOnly': True}
    tariff = positive(source.get('Тариф на дату вывоза', ''))
    revenue = (volume * tariff).quantize(Decimal('0.01'), rounding=ROUND_HALF_UP)
    if volume > 100000 or tariff > Decimal('9999999999.99') or revenue > Decimal('999999999999.99'):
        raise ValueError('Объём, тариф или выручка превышают допустимый предел.')
    volume_column = _col_letter(columns.index('Объём, м³') + 1)
    revenue_column = _col_letter(columns.index('Выручка') + 1)
    # Retrying after a lost response writes the same values into the same row.
    sheet.batch_update([
        {'range': f'{volume_column}{number}', 'values': [[float(volume)]]},
        {'range': f'{revenue_column}{number}', 'values': [[_snapshot_revenue_formula(columns, number, 'м³')]]},
    ], value_input_option='USER_ENTERED')
    return {'volume': str(volume), 'tariff': str(tariff), 'revenue': str(revenue)}


def deliver_one(client: httpx.Client) -> bool:
    base = _get_base_url()
    if not base:
        return False
    response = client.post(f'{base}/api.php', params={'route': 'pickup-delivery/claim'}, headers=_get_write_api_headers())
    response.raise_for_status()
    job = response.json().get('job')
    if job is None:
        return False
    sent = False
    error = None
    result = None
    try:
        if job.get('volumeRevision', 0) > 0:
            result = correct_pickup_volume(job['row'], job['submissionKey'], job['expectedVolume'],
                accounting_only=job.get('volumeOnly', False), allow_empty_volume=job.get('volumeRevision') == 1)
        else:
            append_pickup_row(job['row'], job['submissionKey'])
        sent = True
    except Exception as exc:
        if isinstance(exc, ValueError):
            error = str(exc)[:255]
        logger.exception('Google Sheets: доставка отчёта %s будет повторена', job['id'])
    response = client.post(f'{base}/api.php', params={'route': 'pickup-delivery/ack'}, headers=_get_write_api_headers(),
        json={'id': job['id'], 'token': job['token'], 'sent': sent, 'error': error, 'volumeResult': result})
    response.raise_for_status()
    return True


def start_delivery_worker() -> None:
    def run():
        from expense_outbox import deliver_expense_one
        from work_counterparty_delivery import deliver_counterparty_change
        with (state_directory() / 'pickup-delivery.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            with httpx.Client(timeout=60) as client:
                while True:
                    try:
                        worked = deliver_counterparty_change(client) or deliver_one(client)
                        delay = 2 if worked else 15
                    except Exception:
                        logger.exception('Не удалось обработать очередь расчётной таблицы')
                        delay = 60
                    try:
                        if deliver_expense_one():
                            delay = 2
                    except Exception:
                        logger.exception('Не удалось доставить расход в кассу; попытка будет повторена')
                    threading.Event().wait(delay)
    threading.Thread(target=run, name='pickup-sheet-delivery', daemon=True).start()
