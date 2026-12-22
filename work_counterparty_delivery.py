"""Deliver a counterparty change to exactly one existing accounting row."""
import hashlib
import re
from decimal import Decimal

from map_client import _get_base_url, _get_write_api_headers
from sheets_client import _load_schema, _parse_sheet_url, _col_letter, get_sheets_client
import os


def _clean(value):
    return re.sub('[\u200b\u200c\u200d\ufeff]', '', str(value or '').replace('\u00a0', ' ')).strip()


def row_hash(row, counterparty=None):
    values = [row.get(name, '') for name in ('Дата', 'Контрагент', 'Примечание', 'Структура', 'Операция', 'Объект')]
    if counterparty is not None:
        values[1] = counterparty
    values = [_clean(value) for value in values]
    values[5] = values[5] or '1'
    return hashlib.sha256('|'.join(values).encode()).hexdigest()


def change_sheet_counterparty(job):
    schema = _load_schema()
    sheet_id, gid = _parse_sheet_url(os.environ.get('GOOGLE_SHEET_URL') or schema['google_sheet_url'])
    client = get_sheets_client()
    client.set_timeout(60)
    book = client.open_by_key(sheet_id)
    sheet = book.get_worksheet_by_id(gid) if gid is not None else book.sheet1
    columns = schema['google_sheet_columns']
    values = sheet.get_all_values()
    if len(values) < 2 or values[1][:len(columns)] != columns:
        raise ValueError('Заголовки кассы не соответствуют схеме.')
    matches = []
    for number, cells in enumerate(values[2:], start=3):
        row = dict(zip(columns, cells))
        if job.get('submissionKey'):
            match = f"[ВЫВОЗ:{job['submissionKey']}]" in str(row.get('Примечание', ''))
        else:
            match = row_hash(row, job['fromName']) == job['fromHash']
        if match:
            matches.append((number, row))
    if len(matches) != 1:
        raise ValueError('Не найдена единственная исходная строка работы. Нужна проверка таблицы.')
    number, row = matches[0]
    if _clean(row.get('Контрагент')) not in (job['fromName'], job['toName']):
        raise ValueError('В таблице указан третий контрагент. Нужна проверка.')
    if row_hash(row, job['fromName']) != job['fromHash']:
        raise ValueError('Поля исходной строки изменились. Нужна проверка таблицы.')
    column = _col_letter(columns.index('Контрагент') + 1)
    # RAW prevents names starting with '=' from being interpreted as formulas.
    updates = [{'range': f'{column}{number}', 'values': [[job['toName']]]}]
    # Freeze the original financial values: legacy formulas may depend on the counterparty.
    for field, name in (('revenue', 'Выручка'), ('tariff', 'Тариф на дату вывоза')):
        value = job['financialSnapshot'].get(field)
        if value is not None:
            value = Decimal(str(value))
            if not value.is_finite():
                raise ValueError('Некорректная сохранённая сумма или тариф.')
            updates.append({'range': f'{_col_letter(columns.index(name) + 1)}{number}', 'values': [[float(value)]]})
    sheet.batch_update(updates, value_input_option='RAW')
    return row_hash(row, job['toName'])


def deliver_counterparty_change(client):
    base = _get_base_url()
    if not base:
        return False
    response = client.post(f'{base}/api.php', params={'route': 'counterparty-change/claim'}, headers=_get_write_api_headers())
    response.raise_for_status()
    job = response.json().get('job')
    if job is None:
        return False
    sent, error, result = False, None, None
    try:
        result = change_sheet_counterparty(job)
        sent = True
    except Exception as exc:
        # Do not expose URLs, credentials or arbitrary exception messages in the admin UI.
        error = str(exc)[:255] if isinstance(exc, ValueError) else 'Не удалось обновить Google-таблицу. Доставка будет повторена.'
    response = client.post(f'{base}/api.php', params={'route': 'counterparty-change/ack'}, headers=_get_write_api_headers(),
        json={'id': job['id'], 'token': job['token'], 'sent': sent, 'error': error, 'rowHash': result})
    response.raise_for_status()
    return True
