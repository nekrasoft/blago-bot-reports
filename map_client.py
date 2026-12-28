# Клиент API карты бункеров — обновление даты вывоза

from __future__ import annotations

import logging
import json
import os
import re
from datetime import datetime
from pathlib import Path

try:
    import httpx
except ImportError:
    httpx = None

PROJECT_ROOT = Path(__file__).resolve().parent

logger = logging.getLogger(__name__)

# Маппинг Примечание → district в карте
NOTE_TO_DISTRICT = {
    "зарядное": "Зарядное",
    "знак": "Знак",
    "инноград": "Инноград",
}
_BUNKER_NUMBER_RE = re.compile(r"\d+")


def _get_base_url() -> str | None:
    """Базовый URL API карты из .env."""
    url = os.environ.get("MAP_SERVICE_URL", "").rstrip("/")
    return url if url else None


def _build_api_key_headers(key: str) -> dict:
    key = (key or "").strip()
    if key:
        return {"X-API-Key": key}
    return {}


def _get_read_api_headers() -> dict:
    """Заголовки для чтения из API карты."""
    read_key = os.environ.get("MAP_BOT_READ_API_KEY", "").strip()
    write_key = os.environ.get("MAP_BOT_API_KEY", "").strip()
    return _build_api_key_headers(read_key or write_key)


def _get_write_api_headers() -> dict:
    """Заголовки для записи в API карты."""
    write_key = os.environ.get("MAP_BOT_API_KEY", "").strip()
    return _build_api_key_headers(write_key)


class MapServiceUnavailable(RuntimeError):
    def __init__(self):
        super().__init__('Карта временно недоступна. Не удалось загрузить заявки. Повторите команду позже или сообщите диспетчеру.')


def get_all_bunkers(*, counterparty_id=None, strict: bool = False) -> list[dict]:
    """Получение всех бункеров с карты."""
    base = _get_base_url()
    if not base or not httpx:
        if strict:
            raise MapServiceUnavailable()
        return []
    headers = _get_read_api_headers()
    try:
        options = {"params": {"counterpartyId": counterparty_id}} if counterparty_id is not None else {}
        resp = httpx.get(f"{base}/api/bunkers", headers=headers, timeout=10.0, **options)
        resp.raise_for_status()
        data = resp.json()
        if not isinstance(data, list) or any(not isinstance(item, dict) for item in data):
            raise ValueError('Неожиданный формат списка бункеров')
        logger.info("Карта: GET /api/bunkers — загружено %s бункеров", len(data))
        return data
    except httpx.HTTPStatusError as e:
        logger.warning("Карта: GET /api/bunkers — HTTP %s, %s", e.response.status_code, (e.response.text or "")[:150])
        if strict:
            raise MapServiceUnavailable() from e
        return []
    except Exception as e:
        logger.warning("Карта: GET /api/bunkers — ошибка: %s", e)
        if strict:
            raise MapServiceUnavailable() from e
        return []


def get_counterparties() -> list[dict]:
    """Получение справочника контрагентов с карты."""
    base = _get_base_url()
    if not base or not httpx:
        return []
    headers = _get_read_api_headers()
    try:
        resp = httpx.get(f"{base}/api/counterparties", headers=headers, timeout=10.0)
        resp.raise_for_status()
        data = resp.json()
        if not isinstance(data, list):
            logger.warning("Карта: GET /api/counterparties — неожиданный формат ответа")
            return []
        logger.info("Карта: GET /api/counterparties — загружено %s контрагентов", len(data))
        return data
    except httpx.HTTPStatusError as e:
        logger.warning(
            "Карта: GET /api/counterparties — HTTP %s, %s",
            e.response.status_code,
            (e.response.text or "")[:150],
        )
        return []
    except Exception as e:
        logger.warning("Карта: GET /api/counterparties — ошибка: %s", e)
        return []


class PickupReportRejected(RuntimeError):
    """The server rejected the report without creating a new pickup."""


def create_pickup_report(
    *,
    items: list[dict],
    report_type: str = "bunker",
    trip_details: dict | None = None,
    submission_key: str | None = None,
    sheet_row: dict | None = None,
    cleanup_status: str,
    cleanup_comment: str | None,
    driver_source: str,
    driver_user_id: str | int,
    driver_name: str | None,
    site_photos: list[dict] | None = None,
    waybills: list[dict] | None = None,
    waybill_tokens: list[str] | None = None,
    waybill_missing_reason: str | None = None,
) -> dict:
    """Атомарно завершает заявки и сохраняет подтверждения в API карты."""
    base = _get_base_url()
    if not base or not httpx:
        raise RuntimeError("API карты недоступно")

    payload = {
        "items": items,
        "submissionKey": submission_key,
        "sheetRow": sheet_row,
        "cleanupStatus": cleanup_status,
        "cleanupComment": cleanup_comment,
        "driverSource": driver_source,
        "driverUserId": str(driver_user_id),
        "driverName": driver_name,
        "waybillTokens": waybill_tokens or [],
        "waybillMissingReason": waybill_missing_reason,
    }
    if report_type != "bunker":
        payload["reportType"] = report_type
    if trip_details:
        payload.update(trip_details)
    files = []
    for index, photo in enumerate(site_photos or [], start=1):
        files.append(
            (
                "sitePhotos[]",
                (
                    photo.get("file_name") or f"site_{index}.jpg",
                    photo["file_bytes"],
                    photo.get("content_type") or "image/jpeg",
                ),
            )
        )
    for index, waybill in enumerate(waybills or [], start=1):
        files.append(
            (
                "waybills[]",
                (
                    waybill.get("file_name") or f"waybill_{index}.jpg",
                    waybill["file_bytes"],
                    waybill.get("content_type") or "image/jpeg",
                ),
            )
        )

    response = httpx.post(
        f"{base}/api/pickup-reports",
        data={"payload": json.dumps(payload, ensure_ascii=False)},
        files=files,
        headers=_get_write_api_headers(),
        timeout=60.0,
    )
    if response.is_error:
        try:
            message = response.json().get("error")
        except Exception:
            message = None
        error_type = PickupReportRejected if response.status_code in (400, 409) else RuntimeError
        raise error_type(message or f"API карты вернуло HTTP {response.status_code}")
    result = response.json()
    if sheet_row is not None and not result.get("sheetQueued"):
        raise RuntimeError("API карты не подтвердило постановку записи в очередь")
    return result


def get_trip_removal_counterparties(operation_type_filter: str = "trip_removal") -> list[dict]:
    """Контрагенты из справочника карты с operation_type=trip_removal."""
    result = []
    for item in get_counterparties():
        operation_type = str(item.get("operation_type") or "").strip().lower()
        if operation_type != operation_type_filter:
            continue
        result.append(
            {
                "id": item.get("id"),
                "shortName": str(item.get("shortName") or item.get("short_name") or "").strip(),
                "name": str(item.get("name") or "").strip(),
                "operation_type": item.get("operation_type"),
            }
        )
    return sorted(
        result,
        key=lambda c: (
            (c.get("shortName") or c.get("name") or "").lower(),
            str(c.get("id") or ""),
        ),
    )


def get_bunkers(contractor: str, district: str | None = None) -> list[dict]:
    """Получение списка бункеров по контрагенту и опционально району."""
    base = _get_base_url()
    if not base or not httpx:
        return []

    params = {"contractor": contractor}
    if district:
        params["district"] = district

    headers = _get_read_api_headers()
    try:
        resp = httpx.get(f"{base}/api/bunkers", params=params, headers=headers, timeout=10.0)
        resp.raise_for_status()
        return resp.json()
    except httpx.HTTPStatusError as e:
        logger.warning("Карта: GET /api/bunkers?contractor=... — HTTP %s", e.response.status_code)
        return []
    except Exception as e:
        logger.warning("Карта: GET /api/bunkers — ошибка: %s", e)
        return []


# fillLevel 0 = зелёный цвет (пусто после вывоза)
FILL_LEVEL_AFTER_PICKUP = 0
# fillLevel 100 = красный (заявка на опустошение)
FILL_LEVEL_REQUEST = 100


def set_bunker_fill_level(bunker_id: str, fill_level: int) -> bool:
    """Установка заполненности бункера (0–100). Для заявок — 100%."""
    base = _get_base_url()
    if not base:
        logger.warning("MAP_SERVICE_URL не задан — обновление карты недоступно")
        return False
    if not httpx:
        logger.warning("httpx не установлен — обновление карты недоступно")
        return False

    url = f"{base}/api/bunkers/{bunker_id}"
    headers = _get_write_api_headers()
    try:
        resp = httpx.put(
            url,
            json={"fillLevel": max(0, min(100, fill_level))},
            headers=headers,
            timeout=10.0,
        )
        resp.raise_for_status()
        logger.info("Карта: PUT /api/bunkers/%s — fillLevel=%s, успешно", bunker_id, fill_level)
        return True
    except httpx.HTTPStatusError as e:
        logger.warning(
            "Карта: PUT /api/bunkers/%s — HTTP %s, %s",
            bunker_id, e.response.status_code, (e.response.text or "")[:150],
        )
        return False
    except Exception as e:
        logger.warning("Карта: PUT /api/bunkers/%s — ошибка: %s", bunker_id, e)
        return False


def mark_bunker_filled(bunker_id: str) -> bool:
    """Создание заявки на опустошение через API карты с записью в историю."""
    base = _get_base_url()
    if not base:
        logger.warning("MAP_SERVICE_URL не задан — заявка на опустошение недоступна")
        return False
    if not httpx:
        logger.warning("httpx не установлен — заявка на опустошение недоступна")
        return False

    url = f"{base}/api/bunkers/{bunker_id}/mark-filled"
    headers = _get_write_api_headers()
    try:
        resp = httpx.post(url, headers=headers, timeout=10.0)
        resp.raise_for_status()
        logger.info("Карта: POST /api/bunkers/%s/mark-filled — успешно", bunker_id)
        return True
    except httpx.HTTPStatusError as e:
        logger.warning(
            "Карта: POST /api/bunkers/%s/mark-filled — HTTP %s, %s",
            bunker_id,
            e.response.status_code,
            (e.response.text or "")[:150],
        )
        return False
    except Exception as e:
        logger.warning("Карта: POST /api/bunkers/%s/mark-filled — ошибка: %s", bunker_id, e)
        return False


def update_bunker_pickup_date(bunker_id: str, date_str: str) -> bool:
    """Обновление даты вывоза и заполненности бункера (зелёный после вывоза)."""
    base = _get_base_url()
    if not base or not httpx:
        return False

    headers = _get_write_api_headers()
    try:
        resp = httpx.put(
            f"{base}/api/bunkers/{bunker_id}",
            json={
                "lastPickupDate": date_str,
                "fillLevel": FILL_LEVEL_AFTER_PICKUP,
            },
            headers=headers,
            timeout=10.0,
        )
        resp.raise_for_status()
        logger.info("Карта: PUT /api/bunkers/%s — lastPickupDate=%s, fillLevel=0, успешно", bunker_id, date_str)
        return True
    except httpx.HTTPStatusError as e:
        logger.warning("Карта: PUT /api/bunkers/%s — HTTP %s, %s", bunker_id, e.response.status_code, (e.response.text or "")[:150])
        return False
    except Exception as e:
        logger.warning("Карта: PUT /api/bunkers/%s — ошибка: %s", bunker_id, e)
        return False


def _date_to_iso(date_str: str) -> str:
    """Преобразование DD.MM.YYYY в YYYY-MM-DD."""
    try:
        dt = datetime.strptime(date_str, "%d.%m.%Y")
        return dt.strftime("%Y-%m-%d")
    except ValueError:
        return date_str


def _is_container_pickup(row: dict) -> bool:
    """Проверка: строка — вывоз контейнеров (не ходка, не выгрузка)."""
    return (
        row.get("Структура") == "ЮЛ - Контейнеры"
        and row.get("Операция") == "Поступление по основной деятельности"
    )


def _normalize_bunker_number(value: object) -> str | None:
    raw = str(value or "").strip()
    if not raw or raw == "?":
        return None
    match = _BUNKER_NUMBER_RE.search(raw)
    if match:
        return match.group(0)
    return raw


def split_note_and_bunker_numbers(note: str) -> tuple[str, list[str]]:
    """Разделение примечания вида 'Район/адрес # 2,4,5'."""
    raw = (note or "").strip()
    if not raw:
        return "", []
    if "#" not in raw:
        return raw, []

    note_part, bunker_part = raw.split("#", 1)
    note_text = note_part.strip()
    numbers: list[str] = []
    seen: set[str] = set()
    for number in _BUNKER_NUMBER_RE.findall(bunker_part):
        if number in seen:
            continue
        seen.add(number)
        numbers.append(number)
    return note_text, numbers


def format_note_with_bunker_numbers(
    note: str,
    bunker_numbers: list[object] | None = None,
) -> str:
    """Сборка примечания в формате 'Район/адрес # 2,4,5'."""
    note_text, parsed_numbers = split_note_and_bunker_numbers(note)
    ordered: list[str] = []
    seen: set[str] = set()

    for value in [*parsed_numbers, *(bunker_numbers or [])]:
        normalized = _normalize_bunker_number(value)
        if not normalized or normalized in seen:
            continue
        seen.add(normalized)
        ordered.append(normalized)

    if not ordered:
        return note_text
    if note_text:
        return f"{note_text} # {','.join(ordered)}"
    return f"# {','.join(ordered)}"


def _normalize_bunker_identity_value(value: object) -> str:
    return " ".join(str(value or "").strip().casefold().split())


def get_bunker_identity_key(item: dict) -> str:
    """
    Логический ключ физического бункера для защиты от дублей в API/кнопках.
    id намеренно не используется: одна физическая точка может прийти с разными id.
    """
    contractor = _normalize_bunker_identity_value(item.get("contractor"))
    number = _normalize_bunker_number(item.get("number"))
    number_key = _normalize_bunker_identity_value(number or item.get("id") or "?")
    district = _get_bunker_district(item)
    address = _address_to_note(item.get("address", ""))
    note, _ = split_note_and_bunker_numbers(item.get("note", ""))
    location = _normalize_bunker_identity_value(district or address or note)
    return "\x1f".join((contractor, number_key, location))


def dedupe_bunker_items(items: list[dict]) -> list[dict]:
    """Сохраняет первый бункер для каждого логического ключа."""
    result: list[dict] = []
    seen: set[str] = set()
    for item in items:
        key = get_bunker_identity_key(item)
        if key in seen:
            continue
        seen.add(key)
        result.append(item)
    return result


def _get_district_for_note(note: str) -> str | None:
    """Получение district по примечанию."""
    note_text, _ = split_note_and_bunker_numbers(note)
    n = note_text.strip().lower()
    return NOTE_TO_DISTRICT.get(n)


def _get_bunker_district(bunker: dict) -> str:
    """Район бункера из API (поддержка district/District)."""
    return (bunker.get("district") or bunker.get("District") or "").strip()


def _filter_bunkers_by_note(bunkers: list[dict], note: str) -> list[dict]:
    """Дополнительная фильтрация бункеров по примечанию (адрес/район)."""
    note_text, _ = split_note_and_bunker_numbers(note)
    if not note_text or not bunkers:
        return bunkers

    district = _get_district_for_note(note_text)
    if district:
        filtered = [b for b in bunkers if _get_bunker_district(b) == district]
        return filtered if filtered else bunkers

    # Ищем по вхождению в адрес (улица, число)
    note_lower = note_text.lower().strip()
    note_clean = note_lower.replace(" ", "").replace(".", "")
    result = []
    for b in bunkers:
        addr = (b.get("address") or "").lower()
        addr_clean = addr.replace(" ", "").replace(".", "").replace(",", "")
        if note_lower in addr or note_clean in addr_clean:
            result.append(b)
        else:
            # Частичное совпадение: "хлебозаводская" ~ "хлебозаводской"
            for word in note_lower.split():
                if len(word) >= 4 and word[:6] in addr_clean:
                    result.append(b)
                    break
    return result if result else bunkers


def update_map_pickup_dates(rows: list[dict]) -> int:
    """
    Обновление lastPickupDate в карте для строк-вывозов контейнеров.

    Сопоставление: Контрагент → contractor, Примечание → district/address.
    Обновляются бункера с наиболее старой датой вывоза (до object_count шт).

    :return: Количество обновлённых бункеров
    """
    if not _get_base_url():
        return 0
    if not httpx:
        logger.warning("httpx не установлен — обновление карты недоступно")
        return 0

    updated = 0
    for row in rows:
        if not _is_container_pickup(row):
            continue

        counterparty = row.get("Контрагент", "").strip()
        note = row.get("Примечание", "").strip()
        date_str = row.get("Дата", "")
        object_count_raw = row.get("Объект", "1")
        try:
            object_count = max(1, int(object_count_raw)) if object_count_raw else 1
        except (ValueError, TypeError):
            object_count = 1

        if not counterparty or not date_str:
            continue

        iso_date = _date_to_iso(date_str)
        bunkers = get_bunkers(counterparty)
        bunkers = _filter_bunkers_by_note(bunkers, note) if note else bunkers

        # Сортируем по lastPickupDate (старые первыми), обновляем до object_count шт
        bunkers.sort(key=lambda b: b.get("lastPickupDate", ""))

        for b in bunkers[:object_count]:
            if update_bunker_pickup_date(b["id"], iso_date):
                updated += 1

    if updated:
        logger.info("Карта: обновлено %s бункеров (дата вывоза)", updated)
    return updated


def record_pickup_by_bunker_id(
    bunker_id: str,
    date_str: str,
    object_count: int = 1,
    bunkers_cache: list[dict] | None = None,
) -> tuple[dict | None, bool]:
    """
    Запись вывоза по id бункера: данные для таблицы + обновление карты.

    :return: (row для append_rows, успех обновления карты)
    """
    bunkers = bunkers_cache if bunkers_cache is not None else get_all_bunkers()
    bunker = next((b for b in bunkers if b.get("id") == bunker_id), None)
    if not bunker:
        return None, False

    contractor = bunker.get("contractor", "")
    address = bunker.get("address", "")
    district = _get_bunker_district(bunker)
    note = district if district else _address_to_note(address)

    try:
        dt = datetime.strptime(date_str, "%d.%m.%Y")
    except ValueError:
        dt = datetime.now()

    row = {
        "Дата": date_str,
        "Месяц": str(dt.month),
        "Структура": "ЮЛ - Контейнеры",
        "КСП": "1202",
        "Операция": "Поступление по основной деятельности",
        "КСЗ": "1001",
        "Контрагент": contractor,
        "Примечание": note,
        "Объект": str(object_count),
    }

    iso_date = _date_to_iso(date_str)
    map_ok = update_bunker_pickup_date(bunker_id, iso_date)
    return row, map_ok


def build_container_pickup_row(
    contractor: str,
    note: str,
    object_count: int,
    date_str: str,
) -> dict:
    """Строка для таблицы: вывоз контейнеров (для групповой записи)."""
    try:
        dt = datetime.strptime(date_str, "%d.%m.%Y")
    except ValueError:
        dt = datetime.now()
    return {
        "Дата": date_str,
        "Месяц": str(dt.month),
        "Структура": "ЮЛ - Контейнеры",
        "КСП": "1202",
        "Операция": "Поступление по основной деятельности",
        "КСЗ": "1001",
        "Контрагент": contractor,
        "Примечание": note,
        "Объект": str(object_count),
    }


def _address_to_note(addr: str) -> str:
    """Краткое примечание из адреса (без «Киров, »)."""
    address = (addr or "").strip()
    city_prefix = "Киров,"
    if address.casefold().startswith(city_prefix.casefold()):
        return address[len(city_prefix) :].strip()
    return address


def get_bunker_log_entry(bunker_id: str) -> dict | None:
    """Контрагент, примечание, номер и адрес для лога. None если бункер не найден."""
    bunkers = get_all_bunkers()
    bunker = next((b for b in bunkers if b.get("id") == bunker_id), None)
    if not bunker:
        return None
    contractor = bunker.get("contractor", "")
    address = bunker.get("address", "")
    district = _get_bunker_district(bunker)
    note = district if district else _address_to_note(address)
    number = bunker.get("number", "?")
    return {
        "id": bunker_id,
        "contractor": contractor,
        "counterpartyId": bunker.get("counterpartyId"),
        "note": note,
        "number": number,
        "volume": bunker.get("volume", 8),
        "address": address,
        "district": district,
        "requiresContainerWaybill": bool(bunker.get("requiresContainerWaybill")),
    }
