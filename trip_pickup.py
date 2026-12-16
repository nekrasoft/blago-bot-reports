"""Shared trip report data for Telegram and MAX; delivery uses the pickup outbox."""
import json
import re
from datetime import datetime
from uuid import uuid4
from pathlib import Path
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from hashlib import sha256

from bunker_pickup import MAX_SITE_PHOTOS, MAX_WAYBILLS
from map_client import get_all_bunkers
from pickup_submission import prepare_submission
from waybill_notes import format_note_with_waybill_token


OPERATIONS_PATH = Path(__file__).resolve().parent / "data" / "operations.json"


def _load_trip_operation() -> dict:
    default = {
        "структура": "ЮЛ - Вывоз мусора",
        "ксп": "1201",
        "операция": "Поступление по основной деятельности",
        "ксз": "1001",
    }
    try:
        with open(OPERATIONS_PATH, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data.get("trip_removal", default) or default
    except Exception:
        return default


def _build_trip_row(
    contractor: str,
    trips_count: int,
    date_str: str,
    note: str = "",
    cash_income: str | None = None,
) -> dict:
    """Строка для таблицы: ходка/рейс (trip_removal)."""
    try:
        dt = datetime.strptime(date_str, "%d.%m.%Y")
    except ValueError:
        dt = datetime.now()

    op = _load_trip_operation()
    structure = "ФЛ - Вывоз мусора" if _is_private_contractor(contractor) else op.get(
        "структура",
        "ЮЛ - Вывоз мусора",
    )
    row = {
        "Дата": date_str,
        "Месяц": str(dt.month),
        "Структура": structure,
        "КСП": op.get("ксп", "1201"),
        "Операция": op.get("операция", "Поступление по основной деятельности"),
        "КСЗ": op.get("ксз", "1001"),
        "Контрагент": contractor,
        "Примечание": note,
        "Объект": str(trips_count),
    }
    if cash_income:
        row["Приход"] = cash_income
        row["Выручка"] = ""
        row["_skip_formula_columns"] = ["Выручка"]
    return row


def _parse_volume(text: str) -> Decimal | None:
    match = re.search(r"\d+(?:[,.]\d+)?", text or "")
    if not match:
        return None
    try:
        value = Decimal(match.group(0).replace(",", "."))
    except InvalidOperation:
        return None
    return value if value > 0 else None


def _is_private_contractor(contractor: str) -> bool:
    return contractor.strip().casefold() == "частник"


def trip_sites(counterparty_id) -> list[dict]:
    sites = {}
    for bunker in get_all_bunkers(counterparty_id=counterparty_id):
        if str(bunker.get('counterpartyId')) != str(counterparty_id):
            continue
        address = str(bunker.get('address') or '').strip()
        district = str(bunker.get('district') or '').strip()
        if address:
            sites[(district, address)] = {'district': district, 'address': address}
    return list(sites.values())


def manual_site(text: str) -> dict:
    address = text.strip()
    if not address or len(address) > 500:
        raise ValueError('Введите адрес или район площадки одной строкой, до 500 символов.')
    return {'district': '', 'address': address}


def add_trip_photos(data: dict, files: list[dict]) -> int:
    photos = data.setdefault('hodka_photos', [])
    def identity(file):
        return file.get('source_file_id') or sha256(file.get('file_bytes') or b'').hexdigest()
    seen = {identity(photo) for photo in photos}
    incoming = []
    if not files:
        raise ValueError('Прикрепите изображение кузова или нажмите «Готово / Без фото».')
    for file in files:
        key = identity(file)
        if key not in seen:
            incoming.append(file)
            seen.add(key)
    if len(photos) + len(incoming) > MAX_SITE_PHOTOS:
        raise ValueError(f'Можно прикрепить не более {MAX_SITE_PHOTOS} фото. Уже загружено: {len(photos)}.')
    if any(not str(f.get('content_type', '')).startswith('image/') for f in incoming):
        raise ValueError('Для фото кузова принимаются только изображения.')
    photos.extend(incoming)
    return len(photos)


def trip_waybills(data: dict) -> list[dict]:
    # Keep reports started before this update compatible with the new file list.
    if 'hodka_waybills' in data:
        return data['hodka_waybills']
    return [data['hodka_waybill']] if data.get('hodka_waybill') else []


def add_trip_waybills(data: dict, files: list[dict]) -> int:
    waybills = list(trip_waybills(data))
    def identity(file):
        return file.get('source_file_id') or sha256(file['file_bytes']).hexdigest()
    seen = {identity(file) for file in waybills}
    incoming = []
    for file in files:
        key = identity(file)
        if key not in seen:
            incoming.append(file)
            seen.add(key)
    if len(waybills) + len(incoming) > MAX_WAYBILLS:
        raise ValueError(f'Можно прикрепить не более {MAX_WAYBILLS} файлов путевого листа. Уже загружено: {len(waybills)}.')
    data['hodka_waybills'] = waybills + incoming
    return len(data['hodka_waybills'])


def confirmation_payload(data: dict) -> str:
    key = data.setdefault('hodka_confirmation_key', uuid4().hex)
    return f'hconfirm:{key}'


def parse_work_hours(text: str) -> Decimal:
    if not re.fullmatch(r"\d+(?:[,.]\d{1,2})?", text.strip()):
        raise ValueError('Введите количество часов от 0,01 до 1000, например: 2,5.')
    value = Decimal(text.strip().replace(',', '.'))
    if not Decimal('0.01') <= value <= 1000:
        raise ValueError('Количество часов должно быть от 0,01 до 1000.')
    return value.quantize(Decimal('0.01'), rounding=ROUND_HALF_UP)


def trip_summary(data: dict) -> str:
    site = data['hodka_site']
    if data.get('hodka_hourly'):
        return (f"Почасовая работа: {data['hodka_selected_contractor']}\n"
                f"Площадка: {', '.join(filter(None, (site['district'], site['address'])))}\n"
                f"Часы: {data['hodka_hours']}\nФото: {len(data.get('hodka_photos') or [])}\n"
                f"Файлов путевого листа: {len(trip_waybills(data))}")
    text = (f"Ходки: {data['hodka_selected_contractor']}\n"
            f"Площадка: {', '.join(filter(None, (site['district'], site['address'])))}\n"
            f"Количество ходок: {data['hodka_trips_count']}\n{data['hodka_volume_note']}\n"
            f"Фото: {len(data.get('hodka_photos') or [])}\n"
            f"Файлов путевого листа: {len(trip_waybills(data))}")
    if data.get('hodka_cash_income'):
        text += f"\nНаличные: {data['hodka_cash_income']} ₽"
    return text


def prepare_trip_submission(data: dict, *, source, user_id, name, chat_id, message_id=None):
    if data.get('hodka_submission'):
        return data['hodka_submission']
    if data.get('hodka_hourly'):
        return prepare_hourly_submission(data, source=source, user_id=user_id, name=name, chat_id=chat_id, message_id=message_id)
    volume = _parse_volume(data['hodka_volume_note'])
    if volume is not None:
        volume = volume.quantize(Decimal('0.01'))
    if volume is None or volume <= 0 or volume > 100000 or not 1 <= int(data['hodka_trips_count']) <= 1000:
        raise ValueError('Проверьте количество ходок и общий объём.')
    if not data.get('hodka_counterparty_id'):
        raise ValueError('Не выбран контрагент. Запустите /h заново.')
    site = data['hodka_site']
    note = ', '.join(filter(None, (data['hodka_volume_note'], site['district'], site['address'])))
    row = _build_trip_row(data['hodka_selected_contractor'], data['hodka_trips_count'], data['hodka_date_str'], note,
                          cash_income=data.get('hodka_cash_income') or None)
    if not data.get('hodka_cash_income'):
        row.update({'Объём, м³': str(volume), 'Единица тарифа': 'м³'})
    draft = {'site_photos': data.get('hodka_photos') or [],
             'waybills': trip_waybills(data)}
    submission = prepare_submission(draft, source=source, user_id=user_id, name=name, chat_id=chat_id, message_id=message_id,
        trip_details={'counterpartyId': data['hodka_counterparty_id'], 'tripsCount': data['hodka_trips_count'],
                      'tripVolumeM3': str(volume), 'district': site['district'], 'address': site['address'],
                      'cashIncome': str(Decimal(data['hodka_cash_income'].replace(',', '.'))) if data.get('hodka_cash_income') else None},
        sheet_row=row)
    for token in submission['request']['waybill_tokens'] + submission['photo_tokens']:
        row['Примечание'] = format_note_with_waybill_token(row['Примечание'], token)
    # Freeze the exact same row and tokens for retries, including an ambiguous API response.
    submission['row'] = row
    data['hodka_submission'] = submission
    return submission


def prepare_hourly_submission(data: dict, *, source, user_id, name, chat_id, message_id=None):
    hours = parse_work_hours(str(data['hodka_hours']))
    if not data.get('hodka_counterparty_id'):
        raise ValueError('Не выбран контрагент. Запустите /w заново.')
    site = data['hodka_site']
    note = ', '.join(filter(None, (site['district'], site['address'])))
    row = _build_trip_row(data['hodka_selected_contractor'], str(hours), data['hodka_date_str'], note)
    row.update({'Структура': 'ЮЛ - Почасовая работа', 'Единица тарифа': 'ч'})
    draft = {'site_photos': data.get('hodka_photos') or [],
             'waybills': trip_waybills(data)}
    submission = prepare_submission(draft, source=source, user_id=user_id, name=name, chat_id=chat_id,
        message_id=message_id, trip_details={'counterpartyId': data['hodka_counterparty_id'],
        'workHours': str(hours), 'district': site['district'], 'address': site['address']}, sheet_row=row)
    submission['request']['report_type'] = 'hourly'
    for token in submission['request']['waybill_tokens'] + submission['photo_tokens']:
        row['Примечание'] = format_note_with_waybill_token(row['Примечание'], token)
    submission['row'] = row
    data['hodka_submission'] = submission
    return submission
