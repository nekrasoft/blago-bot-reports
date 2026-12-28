# MAX-бот для приёма отчётов водителя (бункерные отчёты)
from __future__ import annotations

import asyncio
from functools import wraps
from weakref import WeakValueDictionary
import logging
import mimetypes
import os
import re
import sys
from datetime import datetime, time
from decimal import Decimal, InvalidOperation
from pathlib import Path
from urllib.parse import unquote, urlparse

import aiohttp
from dotenv import load_dotenv
from maxapi import Bot, Dispatcher
from maxapi.context import MemoryContext, State, StatesGroup
from maxapi.types import (
    BotAdded,
    BotRemoved,
    CallbackButton,
    Command,
    MessageCallback,
    MessageCreated,
    InputMediaBuffer,
)
from maxapi.utils.inline_keyboard import InlineKeyboardBuilder

from bunker_report import (
    _bunker_label,
    _filter_bunkers_by_mode,
    _format_bunker_report,
    _format_request_report,
    _get_available_bunkers,
    _get_sorted_bunkers,
)
from bunker_pickup import (
    MAX_SITE_PHOTOS,
    MAX_WAYBILLS,
    pickup_confirmation,
    format_billing_units,
    pickup_group_key,
)
from expense_max import register_expense_handlers
from driver_time_buttons import (
    DRIVER_START_TIME_OPTIONS,
    get_driver_end_time_options,
    get_driver_time_buttons,
    get_moscow_now,
)
from driver_work_time_db import (
    get_driver_work_time,
    get_driver_work_time_total_minutes,
    save_driver_work_time,
)
from driver_work_time_periods import format_month, get_month_range
from map_client import (
    MapServiceUnavailable,
    PickupReportRejected,
    get_bunker_log_entry,
    get_bunker_identity_key,
    get_trip_removal_counterparties,
    mark_bunker_filled,
)
from persistent_context import PersistentMaxContext
from pickup_submission import prepare_submission, send_submission, submission_identity
from trip_pickup import trip_waybills, add_trip_waybills, confirmation_payload, trip_sites, manual_site, add_trip_photos, trip_summary, prepare_trip_submission, parse_work_hours

load_dotenv(Path(__file__).resolve().parent / ".env")

logging.basicConfig(
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    level=logging.INFO,
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)

PAGE_SIZE = 8
NOT_ALLOWED_MSG = "Извините, бот не может работать в этой группе."


def _get_allowed_chat_ids() -> set[int]:
    """Разрешённые ID чатов из .env. Пустой список — без ограничений."""
    raw = os.environ.get("ALLOWED_CHAT_IDS", "").strip()
    if not raw:
        return set()
    return {int(x.strip()) for x in raw.split(",") if x.strip()}


class BunkerDialog(StatesGroup):
    selecting = State()
    selecting_units = State()
    selecting_cleanup = State()
    waiting_cleanup_comment = State()
    waiting_photos = State()
    waiting_waybill = State()
    selecting_waybill_reason = State()
    confirming = State()


class HodkaDialog(StatesGroup):
    selecting_site = State()
    waiting_photos = State()
    confirming = State()
    selecting = State()
    waiting_count = State()
    waiting_volume = State()
    waiting_cash = State()
    waiting_file = State()


class DriverTimeDialog(StatesGroup):
    confirming_replace = State()
    waiting_start = State()
    waiting_end = State()


def _build_bunker_keyboard_max(
    page: int = 0,
    exclude_ids: set | None = None,
    exclude_keys: set | None = None,
    mode: str = "report",
    group_key: tuple[str, str] | None = None,
) -> tuple[object, int, int]:
    """Клавиатура со списком бункеров для MAX.

    Возвращает (markup, page, total_pages).
    """
    available = _get_available_bunkers(mode, exclude_ids, exclude_keys, group_key)

    total = len(available)
    total_pages = max(1, (total + PAGE_SIZE - 1) // PAGE_SIZE)
    page = min(page, total_pages - 1) if total_pages > 0 else 0
    start = page * PAGE_SIZE
    chunk = available[start : start + PAGE_SIZE]

    builder = InlineKeyboardBuilder()

    for b in chunk:
        label = _bunker_label(b)
        bid = b.get("id", "")
        if bid:
            builder.row(CallbackButton(text=label, payload=f"bunker:{bid}"))

    nav: list[CallbackButton] = []
    if page > 0:
        nav.append(CallbackButton(text="◀ Пред", payload=f"page:{page - 1}"))
    if page < total_pages - 1:
        nav.append(CallbackButton(text="След ▶", payload=f"page:{page + 1}"))
    if nav:
        builder.row(*nav)

    builder.row(CallbackButton(text="✅ Готово", payload="done"))
    builder.row(CallbackButton(text="Отмена", payload="cancel"))

    return builder.as_markup(), page, total_pages


def _max_buttons(rows: list[list[tuple[str, str]]]):
    builder = InlineKeyboardBuilder()
    for row in rows:
        builder.row(*(CallbackButton(text=text, payload=payload) for text, payload in row))
    return builder.as_markup()


def _units_keyboard_max():
    return _max_buttons([
        [("1", "units:1"), ("1,5", "units:1.5"), ("2", "units:2")],
        [("Отмена", "cancel")],
    ])


def _cleanup_keyboard_max():
    return _max_buttons([
        [("Прибрана", "cleanup:cleaned")],
        [("Уборка не требовалась", "cleanup:not_required")],
        [("Не прибрана", "cleanup:not_cleaned")],
        [("Отмена", "cancel")],
    ])


def _photos_keyboard_max():
    return _max_buttons([
        [("Фото загружены — дальше", "photos_done")],
        [("Завершить без фото", "photos_skip")],
        [("Отмена", "cancel")],
    ])


def _pickup_waybill_keyboard_max():
    return _max_buttons([
        [("Талоны загружены — дальше", "waybill_done")],
        [("Завершить без талона", "waybill_skip")],
        [("Отмена", "cancel")],
    ])


def _waybill_reason_keyboard_max():
    return _max_buttons([
        [("Мастер отсутствовал", "waybill_reason:Мастер отсутствовал")],
        [("Отказались подписывать", "waybill_reason:Отказались подписывать")],
        [("Талон будет позже", "waybill_reason:Талон будет передан позже")],
        [("Документ утрачен", "waybill_reason:Документ утрачен")],
        [("Другое", "waybill_reason:Другое")],
    ])


def _pickup_confirm_keyboard_max(files=()):
    return _max_buttons([
        *[[(f"Посмотреть {label}", f"file:view:{kind}:{index}"),
           (f"Удалить {label}", f"file:remove:{kind}:{index}")]
          for kind, index, label in files],
        [("✅ Подтвердить вывоз", "confirm")],
        [("Изменить бункеры / количество", "edit:items")],
        [("Изменить уборку", "edit:cleanup")],
        [("Изменить фото", "edit:photos")],
        [("Изменить талоны", "edit:waybills")],
        [("Отмена", "cancel")],
    ])


def _counterparty_title(item: dict) -> str:
    return str(item.get("shortName") or item.get("name") or "").strip()


def _parse_trips_count(text: str) -> int | None:
    match = re.search(r"\d+", text or "")
    if not match:
        return None
    value = int(match.group(0))
    return value if value > 0 else None


def _parse_volume(text: str) -> Decimal | None:
    match = re.search(r"\d+(?:[,.]\d+)?", text or "")
    if not match:
        return None
    try:
        value = Decimal(match.group(0).replace(",", "."))
    except InvalidOperation:
        return None
    return value if value > 0 else None


def _format_volume(value: Decimal) -> str:
    normalized = value.normalize()
    if normalized == normalized.to_integral():
        return str(normalized.quantize(Decimal("1")))
    return format(normalized, "f").rstrip("0").rstrip(".").replace(".", ",")


def _volume_note(value: Decimal) -> str:
    return f"Объем: {_format_volume(value)} м3"


def _is_private_contractor(contractor: str) -> bool:
    return contractor.strip().casefold() == "частник"


def _build_hodka_keyboard_max(
    counterparties: list[dict], page: int = 0
) -> tuple[object, int, int]:
    """Клавиатура выбора контрагента для /h (operation_type=trip_removal)."""
    total = len(counterparties)
    total_pages = max(1, (total + PAGE_SIZE - 1) // PAGE_SIZE)
    page = min(page, total_pages - 1) if total_pages > 0 else 0
    start = page * PAGE_SIZE
    chunk = counterparties[start : start + PAGE_SIZE]

    builder = InlineKeyboardBuilder()

    for i, item in enumerate(chunk, start=start):
        title = _counterparty_title(item)
        if title:
            builder.row(CallbackButton(text=title, payload=f"hctr:{i}"))

    nav: list[CallbackButton] = []
    if page > 0:
        nav.append(CallbackButton(text="◀ Пред", payload=f"hpage:{page - 1}"))
    if page < total_pages - 1:
        nav.append(CallbackButton(text="След ▶", payload=f"hpage:{page + 1}"))
    if nav:
        builder.row(*nav)

    builder.row(CallbackButton(text="Отмена", payload="hcancel"))
    return builder.as_markup(), page, total_pages


WAYBILL_MAX_FILE_SIZE_BYTES_DEFAULT = 10 * 1024 * 1024
WAYBILL_IMAGE_EXTENSIONS = {".jpg", ".jpeg", ".png", ".webp", ".gif", ".bmp", ".tif", ".tiff"}


def _build_pickup_waybill_keyboard_max() -> object:
    builder = InlineKeyboardBuilder()
    builder.row(CallbackButton(text="Путевые листы загружены — дальше", payload="hfile_done"))
    builder.row(CallbackButton(text="Пропустить путевой лист", payload="hfile_skip"))
    builder.row(CallbackButton(text="Отмена", payload="hcancel"))
    return builder.as_markup()


def _build_volume_keyboard_max() -> object:
    builder = InlineKeyboardBuilder()
    builder.row(
        CallbackButton(text="30 м3", payload="hvol:30"),
        CallbackButton(text="36 м3", payload="hvol:36"),
    )
    builder.row(CallbackButton(text="Отмена", payload="hcancel"))
    return builder.as_markup()


def _build_driver_time_keyboard_max(options: list[str] | tuple[str, ...], prefix: str) -> object:
    builder = InlineKeyboardBuilder()
    builder.row(
        *(
            CallbackButton(text=text, payload=payload)
            for text, payload in get_driver_time_buttons(options, prefix)
        )
    )
    return builder.as_markup()


def _get_waybill_max_file_size_bytes() -> int:
    raw = os.environ.get("WAYBILL_MAX_FILE_SIZE_BYTES", "").strip()
    if not raw:
        return WAYBILL_MAX_FILE_SIZE_BYTES_DEFAULT
    try:
        value = int(raw)
    except ValueError:
        return WAYBILL_MAX_FILE_SIZE_BYTES_DEFAULT
    return value if value > 0 else WAYBILL_MAX_FILE_SIZE_BYTES_DEFAULT


def _is_supported_waybill_type(file_name: str | None, content_type: str | None) -> bool:
    content_type = (content_type or "").lower()
    suffix = Path(file_name or "").suffix.lower()
    return (
        content_type == "application/pdf"
        or content_type.startswith("image/")
        or suffix == ".pdf"
        or suffix in WAYBILL_IMAGE_EXTENSIONS
    )


def _detect_waybill_content_type(
    file_name: str | None,
    content_type: str | None,
    file_bytes: bytes,
) -> str | None:
    if file_bytes.startswith(b"%PDF"):
        return "application/pdf"
    if file_bytes.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if file_bytes.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if file_bytes.startswith(b"GIF87a") or file_bytes.startswith(b"GIF89a"):
        return "image/gif"
    if file_bytes.startswith(b"RIFF") and file_bytes[8:12] == b"WEBP":
        return "image/webp"
    guessed, _ = mimetypes.guess_type(file_name or "")
    return content_type or guessed


def _waybill_extension_for_content_type(content_type: str | None) -> str:
    content_type = (content_type or "").split(";", 1)[0].lower().strip()
    if content_type == "application/pdf":
        return ".pdf"
    if content_type == "image/jpeg":
        return ".jpg"
    if content_type == "image/png":
        return ".png"
    if content_type == "image/webp":
        return ".webp"
    if content_type == "image/gif":
        return ".gif"
    guessed = mimetypes.guess_extension(content_type or "")
    return guessed or ""


def _attachment_type_text(attachment: object) -> str:
    raw = getattr(attachment, "type", "") or ""
    value = getattr(raw, "value", raw)
    return str(value).strip().lower()


def _attachment_payload_url(attachment: object) -> str:
    payload = getattr(attachment, "payload", None)
    if isinstance(payload, dict):
        return str(payload.get("url") or "").strip()
    return str(getattr(payload, "url", "") or "").strip()


def _attachment_payload_token(attachment: object) -> str:
    payload = getattr(attachment, "payload", None)
    if isinstance(payload, dict):
        return str(payload.get("token") or "").strip()
    return str(getattr(payload, "token", "") or "").strip()


def _attachment_file_name(attachment: object, url: str) -> str:
    payload = getattr(attachment, "payload", None)
    payload_get = (
        payload.get if isinstance(payload, dict) else lambda key, default=None: default
    )
    file_name = str(
        getattr(attachment, "filename", "")
        or getattr(attachment, "file_name", "")
        or getattr(attachment, "name", "")
        or payload_get("filename")
        or payload_get("file_name")
        or payload_get("name")
        or ""
    ).strip()
    if file_name:
        return Path(file_name).name
    if _attachment_type_text(attachment) == "image":
        return ""
    parsed_path = Path(unquote(urlparse(url).path))
    url_file_name = parsed_path.name
    return url_file_name if Path(url_file_name).suffix else ""


def _normalize_waybill_file_name(
    file_name: str,
    content_type: str | None,
    file_bytes: bytes,
    file_name_seed: str,
) -> str:
    suffix = Path(file_name).suffix
    if suffix:
        return Path(file_name).name

    extension = _waybill_extension_for_content_type(content_type)
    token = re.sub(r"[^A-Za-z0-9_-]+", "", file_name_seed or "")[:24]
    if not token:
        import hashlib

        token = hashlib.sha256(file_bytes).hexdigest()[:12]
    return f"waybill_{token}{extension}"


def _is_max_waybill_attachment(attachment: object) -> bool:
    type_text = _attachment_type_text(attachment)
    url = _attachment_payload_url(attachment)
    if not url:
        return False
    file_name = _attachment_file_name(attachment, url)
    return type_text == "image" or (
        type_text == "file" and _is_supported_waybill_type(file_name, None)
    )


async def _download_max_attachment_bytes(
    url: str,
    token: str,
    max_size: int,
) -> tuple[bytes, str]:
    headers = {"Authorization": f"Bearer {token}"} if token else None
    chunks: list[bytes] = []
    total_size = 0

    async with aiohttp.ClientSession() as session:
        async with session.get(url, headers=headers) as response:
            if response.status != 200:
                raise ValueError("Не удалось скачать файл из MAX. Попробуйте отправить его ещё раз.")

            content_length = response.headers.get("Content-Length")
            if content_length:
                try:
                    declared_size = int(content_length)
                except ValueError:
                    declared_size = 0
                if declared_size > max_size:
                    raise ValueError(f"Файл слишком большой. Лимит: {max_size // (1024 * 1024)} МБ.")

            async for chunk in response.content.iter_chunked(64 * 1024):
                total_size += len(chunk)
                if total_size > max_size:
                    raise ValueError(f"Файл слишком большой. Лимит: {max_size // (1024 * 1024)} МБ.")
                chunks.append(chunk)

            return b"".join(chunks), response.headers.get("Content-Type", "")


async def _download_max_waybill_attachment(attachment: object) -> dict:
    max_size = _get_waybill_max_file_size_bytes()
    url = _attachment_payload_url(attachment)
    file_size = int(getattr(attachment, "size", 0) or 0)
    if file_size and file_size > max_size:
        raise ValueError(f"Файл слишком большой. Лимит: {max_size // (1024 * 1024)} МБ.")

    file_name = _attachment_file_name(attachment, url)
    token = _attachment_payload_token(attachment)
    file_bytes, response_content_type = await _download_max_attachment_bytes(url, token, max_size)

    content_type = (
        mimetypes.guess_type(file_name)[0] or response_content_type.split(";", 1)[0]
    )
    detected_content_type = _detect_waybill_content_type(file_name, content_type, file_bytes)
    if not _is_supported_waybill_type(file_name, detected_content_type):
        raise ValueError("Можно загрузить только картинку или PDF.")
    source_file_id = token or url
    file_name = _normalize_waybill_file_name(
        file_name,
        detected_content_type,
        file_bytes,
        token,
    )

    return {
        "file_bytes": file_bytes,
        "file_name": file_name,
        "content_type": detected_content_type,
        "source_file_id": source_file_id,
    }


async def _download_max_waybills(message, limit: int) -> list[dict]:
    body = getattr(message, "body", None)
    attachments = list(getattr(body, "attachments", None) or [])
    selected = [attachment for attachment in attachments if _is_max_waybill_attachment(attachment)][:limit]
    if not selected:
        raise ValueError("Загрузите картинки или PDF с талонами.")
    return [await _download_max_waybill_attachment(attachment) for attachment in selected]


def _max_chat_id(event: MessageCreated) -> int | None:
    value = getattr(event, "chat_id", None)
    if value is not None:
        return value
    recipient = getattr(event.message, "recipient", None)
    return getattr(recipient, "chat_id", None)


def _max_user(event: MessageCreated | MessageCallback):
    callback = getattr(event, "callback", None)
    return getattr(callback, "user", None) or getattr(event.message, "sender", None)


def _max_user_id(event: MessageCreated | MessageCallback) -> int | None:
    sender = _max_user(event)
    return getattr(sender, "user_id", None)


def _max_user_name(event: MessageCreated | MessageCallback) -> str | None:
    sender = _max_user(event)
    if sender is None:
        return None
    if isinstance(sender, dict):
        parts = [
            str(sender.get("first_name") or sender.get("firstName") or "").strip(),
            str(sender.get("last_name") or sender.get("lastName") or "").strip(),
        ]
        full_name = " ".join(part for part in parts if part)
        if full_name:
            return full_name
        for key in (
            "full_name",
            "fullName",
            "display_name",
            "displayName",
            "username",
            "login",
            "name",
        ):
            value = str(sender.get(key) or "").strip()
            if value:
                return value
        return full_name or None

    parts = [
        str(
            getattr(sender, "first_name", "")
            or getattr(sender, "firstName", "")
            or ""
        ).strip(),
        str(
            getattr(sender, "last_name", "")
            or getattr(sender, "lastName", "")
            or ""
        ).strip(),
    ]
    full_name = " ".join(part for part in parts if part)
    if full_name:
        return full_name
    for attr in (
        "full_name",
        "fullName",
        "display_name",
        "displayName",
        "username",
        "login",
        "name",
    ):
        value = str(getattr(sender, attr, "") or "").strip()
        if value:
            return value
    return full_name or None


def _max_message_id(event: MessageCreated) -> str | None:
    body = getattr(event.message, "body", None)
    return getattr(body, "mid", None)


def _message_text(event: MessageCreated) -> str:
    body = getattr(event.message, "body", None)
    return str(getattr(body, "text", "") or "").strip()


def _is_cancel_text(text: str) -> bool:
    return text.strip().casefold() in {"отмена", "cancel", "/cancel"}


def _is_driver_time_command(text: str) -> bool:
    return re.fullmatch(r"/v(?:@\w+)?", text.strip(), flags=re.IGNORECASE) is not None


def _parse_driver_time(text: str) -> time | None:
    match = re.fullmatch(r"\s*(\d{1,2})[:.](\d{2})\s*", text or "")
    if not match:
        return None
    hour = int(match.group(1))
    minute = int(match.group(2))
    if hour > 23 or minute > 59:
        return None
    return time(hour=hour, minute=minute)


def _time_to_minutes(value: time) -> int:
    return value.hour * 60 + value.minute


def _format_time(value: time) -> str:
    return value.strftime("%H:%M")


def _format_duration(minutes: int) -> str:
    hours, rest = divmod(minutes, 60)
    return f"{hours} ч {rest:02d} мин"


def _format_driver_existing(record: dict) -> str:
    start_value = record.get("start_time")
    end_value = record.get("end_time")
    duration = int(record.get("duration_minutes") or 0)
    if isinstance(start_value, time) and isinstance(end_value, time):
        return (
            f"{_format_time(start_value)}-{_format_time(end_value)}, "
            f"{_format_duration(duration)}"
        )
    return "запись за сегодня"


async def _start_driver_time_dialog(
    event: MessageCreated,
    context: MemoryContext,
    *,
    replace_existing: bool,
) -> None:
    user_id = _max_user_id(event)
    if user_id is None:
        await event.message.answer("Не удалось определить ID пользователя MAX.")
        return

    now = get_moscow_now()
    work_date = now.date()
    end_time_options = get_driver_end_time_options(now)
    await context.set_state(DriverTimeDialog.waiting_start)
    await context.update_data(
        driver_time_user_id=str(user_id),
        driver_time_user_name=_max_user_name(event) or "",
        driver_time_chat_id=_max_chat_id(event),
        driver_time_date=work_date.isoformat(),
        driver_time_replace_existing=replace_existing,
        driver_time_replace_pending=False,
        driver_time_start="",
        driver_time_raw_start="",
        driver_time_raw_end="",
        driver_time_end_options=end_time_options,
    )
    await event.message.answer(
        text="Введите время начала работы:",
        attachments=[_build_driver_time_keyboard_max(DRIVER_START_TIME_OPTIONS, "vstart")],
    )


_hodka_locks = WeakValueDictionary()


def _serialize_hodka(handler):
    @wraps(handler)
    async def serialized(event, context):
        key = _max_user_id(event)
        lock = _hodka_locks.setdefault(key, asyncio.Lock())
        async with lock:
            return await handler(event, context)
    return serialized


def _hodka_keyboard_max(action: str, label: str):
    builder = InlineKeyboardBuilder()
    builder.row(CallbackButton(text=label, payload=action))
    builder.row(CallbackButton(text="Отмена", payload="hcancel"))
    return builder.as_markup()


async def _ask_hodka_photos_max(event, context, *, waybill_token=None):
    data = await context.get_data()
    if not data.get('hodka_site') or not data.get('hodka_counterparty_id'):
        await context.clear()
        await event.message.answer('Диалог был начат до обновления. Запустите /h или /w заново и выберите площадку.')
        return
    await context.set_state(HodkaDialog.waiting_photos)
    await event.message.answer("Прикрепите до 10 фото работы или кузова до/после вывоза. Можно загрузить несколько фото одним сообщением; разделять их по типам не нужно.",
        attachments=[_hodka_keyboard_max("hphotos_done", "Готово / Без фото")])




bot = Bot(token=os.environ.get("MAX_BOT_TOKEN", ""))
dp = Dispatcher(storage=PersistentMaxContext)
register_expense_handlers(dp, user_id=_max_user_id, user_name=_max_user_name, chat_id=_max_chat_id)


@dp.message_callback(HodkaDialog.selecting_site)
@_serialize_hodka
async def handle_hodka_site_callback(event, context):
    payload = event.callback.payload or ''
    if payload == 'hcancel':
        await context.clear()
        await event.message.answer("Отменено.")
        return
    if payload == 'hsite:manual':
        await event.message.answer("Введите адрес или район площадки одной строкой. Например: Производственная, 21")
        return
    data = await context.get_data()
    try:
        site = data['hodka_sites'][int(payload.split(':')[1])]
    except (KeyError, IndexError, ValueError):
        await event.message.answer("Список устарел. Запустите /h или /w заново.")
        return
    await context.update_data(hodka_site=site)
    await context.set_state(HodkaDialog.waiting_count)
    data = await context.get_data()
    await event.message.answer("Введите количество часов, например: 2,5" if data.get("hodka_hourly") else "Введите количество ходок (целое число):")


@dp.message_created(HodkaDialog.selecting_site)
@_serialize_hodka
async def handle_hodka_manual_site(event, context):
    text = str(getattr(getattr(event.message, 'body', None), 'text', '') or '')
    if text.lower().strip() in {'отмена', '/cancel', 'cancel'}:
        await context.clear()
        await event.message.answer("Отменено.")
        return
    try:
        site = manual_site(text)
    except ValueError as e:
        await event.message.answer(str(e))
        return
    await context.update_data(hodka_site=site)
    await context.set_state(HodkaDialog.waiting_count)
    data = await context.get_data()
    await event.message.answer("Введите количество часов, например: 2,5" if data.get("hodka_hourly") else "Введите количество ходок (целое число):")


@dp.message_created(HodkaDialog.waiting_photos)
@_serialize_hodka
async def handle_hodka_photos(event, context):
    text = str(getattr(getattr(event.message, 'body', None), 'text', '') or '').lower().strip()
    if text in {'отмена', '/cancel', 'cancel'}:
        await context.clear()
        await event.message.answer("Отменено.")
        return
    try:
        data = await context.get_data()
        attachments = list(getattr(getattr(event.message, 'body', None), 'attachments', None) or [])
        if len(data.get('hodka_photos') or []) + sum(_attachment_type_text(a) == 'image' for a in attachments) > 10:
            raise ValueError('Можно прикрепить не более 10 фото кузова.')
        incoming = await _download_max_site_photos(event.message)
        count = add_trip_photos(data, incoming)
        await context.update_data(hodka_photos=data['hodka_photos'])
        await event.message.answer(f"Фото: {count}/10", attachments=[_hodka_keyboard_max("hphotos_done", "Готово")])
    except ValueError as e:
        await event.message.answer(str(e))
    except Exception:
        logger.exception("Не удалось загрузить фото ходки")
        await event.message.answer("Фото не загружено. Попробуйте ещё раз.")


@dp.message_callback(HodkaDialog.waiting_photos)
@_serialize_hodka
async def handle_hodka_photos_done(event, context):
    if event.callback.payload == 'hcancel':
        await context.clear()
        await event.message.answer("Отменено.")
        return
    if event.callback.payload != 'hphotos_done':
        return
    data = await context.get_data()
    payload = confirmation_payload(data)
    await context.update_data(hodka_confirmation_key=data['hodka_confirmation_key'])
    await context.set_state(HodkaDialog.confirming)
    await event.message.answer(trip_summary(data), attachments=[_hodka_keyboard_max(payload, 'Подтвердить отчёт')])


@dp.message_callback(HodkaDialog.confirming)
@_serialize_hodka
async def handle_hodka_confirm(event, context):
    if event.callback.payload == 'hcancel':
        await context.clear()
        await event.message.answer("Отменено.")
        return
    data = await context.get_data()
    if not data.get('hodka_site') or event.callback.payload != confirmation_payload(data):
        return
    try:
        submission = prepare_trip_submission(data, source='max', user_id=_max_user_id(event), name=_max_user_name(event),
            chat_id=_max_chat_id(event), message_id=_max_message_id(event))
        await context.update_data(hodka_submission=submission)
        await asyncio.to_thread(send_submission, submission)
    except PickupReportRejected:
        logger.exception("API отклонило отчёт по ходкам")
        await event.message.answer("Отчёт не принят. Проверьте данные у диспетчера и запустите /h или /w заново.")
        return
    except ValueError as e:
        await event.message.answer(str(e))
        return
    except Exception:
        logger.exception("Не удалось подтвердить сохранение ходки")
        await event.message.answer("Не удалось получить подтверждение. Данные сохранены; повторная отправка не создаст дубликат.",
            attachments=[_hodka_keyboard_max(confirmation_payload(data), 'Повторить подтверждение')])
        return
    await event.message.answer("Отчёт принят.\n\n" + trip_summary(data))
    await context.clear()


@dp.bot_added()
async def handle_bot_added(event: BotAdded) -> None:
    """Добавление бота в чат — проверка whitelist."""
    logger.info("Бот добавлен в чат %s", event.chat_id)
    allowed = _get_allowed_chat_ids()
    if allowed and event.chat_id not in allowed:
        try:
            await bot.send_message(chat_id=event.chat_id, text=NOT_ALLOWED_MSG)
        except Exception:
            pass
        try:
            await bot.delete_me_from_chat(chat_id=event.chat_id)
        except Exception as e:
            logger.warning("Не удалось выйти из чата %s: %s", event.chat_id, e)


@dp.bot_removed()
async def handle_bot_removed(event: BotRemoved) -> None:
    """Удаление бота из чата."""
    logger.info("Бот удалён из чата %s", event.chat_id)


@dp.message_created(Command("bunker"))
@dp.message_created(Command("b"))
async def handle_bunker_report(event: MessageCreated, context: MemoryContext) -> None:
    """Команда /bunker или /b — отчёт о вывозе."""
    await _start_bunker_dialog(event, context, mode="report")


@dp.message_created(Command("zayavka"))
@dp.message_created(Command("z"))
async def handle_bunker_request(event: MessageCreated, context: MemoryContext) -> None:
    """Команда /zayavka или /z — заявка на опустошение."""
    await _start_bunker_dialog(event, context, mode="request")


@dp.message_created(Command("w"))
@dp.message_created(Command("h"))
@_serialize_hodka
async def handle_hodka_start(event: MessageCreated, context: MemoryContext) -> None:
    """Команда /h — ходка/рейс: выбор trip_removal-контрагента и ввод количества."""
    text = str(getattr(getattr(event.message, "body", None), "text", "") or "")
    hourly = text.split()[0].split("@")[0] == "/w"
    counterparties = [
        c for c in get_trip_removal_counterparties("hourly_work" if hourly else "trip_removal") if _counterparty_title(c)
    ]
    if not counterparties:
        await event.message.answer(
            "Не найдено контрагентов для этого типа работ."
        )
        return

    await context.clear()
    await context.set_state(HodkaDialog.selecting)
    await context.update_data(
        hodka_hourly=hourly,
        hodka_counterparties=counterparties,
        hodka_selected_contractor="",
        hodka_page=0,
        hodka_trips_count=None,
        hodka_volume_note="",
        hodka_cash_income="",
        hodka_date_str="",
    )

    markup, _, _ = _build_hodka_keyboard_max(counterparties, 0)
    prompt = "Выберите контрагента для аренды техники:" if hourly else "Команда /h (ходка/рейс).\nВыберите контрагента, для которого были сделаны ходки:"
    await event.message.answer(text=prompt, attachments=[markup])


@dp.message_created(Command("vvv"))
async def handle_driver_current_month_total(event: MessageCreated) -> None:
    """Команда /vvv — суммарное время работы водителя за текущий месяц."""
    await _send_driver_month_total(event, month_offset=0, period_name="текущий месяц")


@dp.message_created(Command("vv"))
async def handle_driver_previous_month_total(event: MessageCreated) -> None:
    """Команда /vv — суммарное время работы водителя за прошлый месяц."""
    await _send_driver_month_total(event, month_offset=-1, period_name="прошлый месяц")


async def _send_driver_month_total(
    event: MessageCreated,
    *,
    month_offset: int,
    period_name: str,
) -> None:
    """Отправка суммарного времени текущего водителя за календарный месяц."""
    user_id = _max_user_id(event)
    if user_id is None:
        await event.message.answer("Не удалось определить ID пользователя MAX.")
        return

    date_from, date_to = get_month_range(get_moscow_now().date(), month_offset)
    try:
        total_minutes = get_driver_work_time_total_minutes(
            source="max",
            source_user_id=user_id,
            date_from=date_from,
            date_to=date_to,
        )
    except Exception as e:
        await event.message.answer(f"Ошибка чтения БД: {e}")
        return

    await event.message.answer(
        f"За {period_name} ({format_month(date_from)}): "
        f"{_format_duration(total_minutes)}. (user_id: {user_id})"
    )


@dp.message_created(Command("v"))
async def handle_driver_time_start(event: MessageCreated, context: MemoryContext) -> None:
    """Команда /v — учёт времени работы водителя."""
    user_id = _max_user_id(event)
    if user_id is None:
        await event.message.answer("Не удалось определить ID пользователя MAX.")
        return

    work_date = get_moscow_now().date()
    data = await context.get_data()
    replace_confirmed = (
        str(data.get("driver_time_user_id") or "") == str(user_id)
        and str(data.get("driver_time_date") or "") == work_date.isoformat()
        and bool(data.get("driver_time_replace_pending"))
    )

    try:
        existing = get_driver_work_time(
            source="max",
            source_user_id=user_id,
            work_date=work_date,
        )
    except Exception as e:
        await event.message.answer(f"Ошибка чтения БД: {e}")
        return

    if existing and not replace_confirmed:
        await context.set_state(DriverTimeDialog.confirming_replace)
        await context.update_data(
            driver_time_user_id=str(user_id),
            driver_time_user_name=_max_user_name(event) or "",
            driver_time_chat_id=_max_chat_id(event),
            driver_time_date=work_date.isoformat(),
            driver_time_replace_pending=True,
        )
        await event.message.answer(
            "Запись за сегодня уже есть: "
            f"{_format_driver_existing(existing)}.\n"
            "Отправьте /v заново для замены или /cancel для отмены."
        )
        return

    await _start_driver_time_dialog(
        event,
        context,
        replace_existing=bool(existing),
    )


@dp.message_created(DriverTimeDialog.confirming_replace)
async def handle_driver_time_replace_confirm(
    event: MessageCreated,
    context: MemoryContext,
) -> None:
    """Ожидание повторной /v или отмены после найденной записи за день."""
    text = _message_text(event)
    if _is_cancel_text(text):
        await context.clear()
        await event.message.answer("Отменено.")
        return
    if _is_driver_time_command(text):
        await _start_driver_time_dialog(event, context, replace_existing=True)
        return
    await event.message.answer(
        "Отправьте /v заново для замены или /cancel для отмены."
    )


@dp.message_created(DriverTimeDialog.waiting_start)
async def handle_driver_time_start_value(
    event: MessageCreated,
    context: MemoryContext,
) -> None:
    """Приём времени начала работы."""
    text = _message_text(event)
    if _is_cancel_text(text):
        await context.clear()
        await event.message.answer("Отменено.")
        return

    start_time = _parse_driver_time(text)
    if start_time is None:
        await event.message.answer("Введите время начала в формате 7:25")
        return

    await _save_driver_time_start(event, context, start_time, text)


@dp.message_callback(DriverTimeDialog.waiting_start)
async def handle_driver_time_start_callback(
    event: MessageCallback,
    context: MemoryContext,
) -> None:
    """Выбор времени начала работы кнопкой."""
    payload = event.callback.payload or ""
    if not payload.startswith("vstart:"):
        return

    text = payload.replace("vstart:", "", 1)
    start_time = _parse_driver_time(text)
    if start_time is None:
        return

    await event.message.delete()
    await _save_driver_time_start(event, context, start_time, text)


async def _save_driver_time_start(
    event: MessageCreated | MessageCallback,
    context: MemoryContext,
    start_time: time,
    raw_start_text: str,
) -> None:
    """Сохранение времени начала и переход к выбору времени окончания."""
    await context.set_state(DriverTimeDialog.waiting_end)
    await context.update_data(
        driver_time_start=_format_time(start_time),
        driver_time_raw_start=raw_start_text,
    )
    data = await context.get_data()
    end_time_options = data.get("driver_time_end_options", [])
    await event.message.answer(
        text="Введите время окончания работы:",
        attachments=[_build_driver_time_keyboard_max(end_time_options, "vend")],
    )


@dp.message_created(DriverTimeDialog.waiting_end)
async def handle_driver_time_end_value(
    event: MessageCreated,
    context: MemoryContext,
) -> None:
    """Приём времени окончания работы и запись в БД."""
    text = _message_text(event)
    if _is_cancel_text(text):
        await context.clear()
        await event.message.answer("Отменено.")
        return

    end_time = _parse_driver_time(text)
    if end_time is None:
        await event.message.answer("Введите время окончания в формате 20:30")
        return

    await _save_driver_time_end(event, context, end_time, text)


@dp.message_callback(DriverTimeDialog.waiting_end)
async def handle_driver_time_end_callback(
    event: MessageCallback,
    context: MemoryContext,
) -> None:
    """Выбор времени окончания работы кнопкой."""
    payload = event.callback.payload or ""
    if not payload.startswith("vend:"):
        return

    text = payload.replace("vend:", "", 1)
    end_time = _parse_driver_time(text)
    if end_time is None:
        return

    saved = await _save_driver_time_end(event, context, end_time, text)
    if saved:
        await event.message.delete()


async def _save_driver_time_end(
    event: MessageCreated | MessageCallback,
    context: MemoryContext,
    end_time: time,
    raw_end_text: str,
) -> bool:
    """Валидация и сохранение рабочего времени."""
    data = await context.get_data()
    start_time = _parse_driver_time(str(data.get("driver_time_start") or ""))
    if start_time is None:
        await context.clear()
        await event.message.answer("Время начала устарело. Запустите /v заново.")
        return False

    start_minutes = _time_to_minutes(start_time)
    end_minutes = _time_to_minutes(end_time)
    if end_minutes <= start_minutes:
        await event.message.answer(
            "Время окончания должно быть позже времени начала. "
            "Введите время окончания ещё раз."
        )
        return False

    user_id = str(data.get("driver_time_user_id") or "").strip()
    if not user_id:
        await context.clear()
        await event.message.answer("ID пользователя устарел. Запустите /v заново.")
        return False

    try:
        work_date = datetime.fromisoformat(
            str(data.get("driver_time_date") or "")
        ).date()
    except ValueError:
        work_date = get_moscow_now().date()

    duration_minutes = end_minutes - start_minutes
    try:
        save_driver_work_time(
            source="max",
            source_chat_id=data.get("driver_time_chat_id"),
            source_user_id=user_id,
            source_user_name=str(data.get("driver_time_user_name") or "") or None,
            work_date=work_date,
            start_time=start_time,
            end_time=end_time,
            duration_minutes=duration_minutes,
            raw_start_text=str(data.get("driver_time_raw_start") or ""),
            raw_end_text=raw_end_text,
        )
    except Exception as e:
        await event.message.answer(f"Ошибка записи в БД: {e}")
        return False

    await context.clear()
    await event.message.answer(
        "Учтено: "
        f"{_format_time(start_time)}-{_format_time(end_time)}, "
        f"{_format_duration(duration_minutes)}. (user_id: {user_id})"
    )
    return True


async def _start_bunker_dialog(
    event: MessageCreated, context: MemoryContext, mode: str
) -> None:
    data = await context.get_data()
    if data.get("submission"):
        await event.message.answer("Сначала подтвердите предыдущий отчёт.", attachments=[_pickup_confirm_keyboard_max()])
        return
    try:
        available = [b for b in _filter_bunkers_by_mode(_get_sorted_bunkers(strict=True), mode) if b.get("id")]
    except MapServiceUnavailable as error:
        await event.message.answer(str(error))
        return
    if not available:
        text = "Нет бункеров без активной заявки." if mode == "request" else "Нет активных заявок на вывоз."
        await event.message.answer(text)
        return
    await context.set_state(BunkerDialog.selecting)
    await context.update_data(
        mode=mode,
        page=0,
        bunker_log=[],
        selected_ids=[],
        selected_keys=[],
        site_photos=[],
    )
    markup, _, _ = _build_bunker_keyboard_max(mode=mode)
    prompt = "Выберите бункер для заявки:" if mode == "request" else "Выберите вывезенный бункер:"
    await event.message.answer(text=prompt, attachments=[markup])


def _max_group_key(data: dict) -> tuple[str, str] | None:
    value = data.get("group_key")
    return tuple(value) if isinstance(value, (list, tuple)) and len(value) == 2 else None


@dp.message_callback(BunkerDialog.selecting)
async def handle_bunker_callback(event: MessageCallback, context: MemoryContext) -> None:
    payload = event.callback.payload or ""
    if payload == "cancel":
        await _callback_cancel(event, context)
    elif payload == "done":
        await _callback_done(event, context)
    elif payload.startswith("page:"):
        await _callback_page(event, context, payload)
    elif payload.startswith("bunker:"):
        await _callback_bunker(event, context, payload)


async def _callback_cancel(event: MessageCallback, context: MemoryContext) -> None:
    await context.clear()
    await event.message.delete()
    await event.message.answer(text="Отменено.")


async def _callback_done(event: MessageCallback, context: MemoryContext) -> None:
    data = await context.get_data()
    log = data.get("bunker_log", [])
    if not log:
        await event.message.answer("Сначала выберите бункер.")
        return
    if data.get("mode") == "request":
        await context.clear()
        await event.message.delete()
        await event.message.answer(_format_request_report(log))
        return
    await context.set_state(BunkerDialog.selecting_cleanup)
    await event.message.delete()
    await event.message.answer(
        "Была ли прибрана территория после вывоза?",
        attachments=[_cleanup_keyboard_max()],
    )


async def _callback_page(event: MessageCallback, context: MemoryContext, payload: str) -> None:
    try:
        page = int(payload.split(":", 1)[1])
    except (IndexError, ValueError):
        page = 0
    data = await context.get_data()
    selected_ids = set(data.get("selected_ids", []))
    selected_keys = set(data.get("selected_keys", []))
    markup, page, total = _build_bunker_keyboard_max(
        page,
        selected_ids,
        selected_keys,
        data.get("mode", "report"),
        _max_group_key(data),
    )
    await context.update_data(page=page)
    await event.message.delete()
    await event.message.answer(f"Стр. {page + 1}/{total}. Выберите бункер:", attachments=[markup])


async def _callback_bunker(event: MessageCallback, context: MemoryContext, payload: str) -> None:
    bunker_id = payload.split(":", 1)[-1]
    data = await context.get_data()
    item = get_bunker_log_entry(bunker_id)
    if not item:
        await event.message.answer("Бункер не найден.")
        return
    selected_ids = set(data.get("selected_ids", []))
    if bunker_id in selected_ids:
        await event.message.answer("Этот бункер уже выбран.")
        return

    if data.get("mode") == "request":
        if not mark_bunker_filled(bunker_id):
            await event.message.answer("Не удалось создать заявку.")
            return
        selected_ids.add(bunker_id)
        log = data.get("bunker_log", []) + [item]
        await context.update_data(bunker_log=log, selected_ids=list(selected_ids))
        markup, _, _ = _build_bunker_keyboard_max(
            data.get("page", 0), selected_ids, set(), "request"
        )
        await event.message.delete()
        await event.message.answer("Заявка создана ✓\n\nВыберите ещё бункер или нажмите «Готово»:", attachments=[markup])
        return

    group = _max_group_key(data)
    if group is not None and pickup_group_key(item) != group:
        await event.message.answer("Выберите бункер того же контрагента и площадки.")
        return
    await context.update_data(pending_item=item)
    await context.set_state(BunkerDialog.selecting_units)
    await event.message.delete()
    await event.message.answer(
        f"Укажите количество к оплате для {_bunker_label(item)}:",
        attachments=[_units_keyboard_max()],
    )


@dp.message_callback(BunkerDialog.selecting_units)
async def handle_bunker_units(event: MessageCallback, context: MemoryContext) -> None:
    payload = event.callback.payload or ""
    if payload == "cancel":
        await _callback_cancel(event, context)
        return
    try:
        units = float(payload.split(":", 1)[1])
    except (IndexError, ValueError):
        return
    if units not in (1.0, 1.5, 2.0):
        return
    data = await context.get_data()
    item = data.get("pending_item")
    if not item:
        await context.clear()
        await event.message.answer("Данные устарели. Запустите /b заново.")
        return
    item["billing_units"] = units
    log = data.get("bunker_log", []) + [item]
    selected_ids = set(data.get("selected_ids", []))
    selected_keys = set(data.get("selected_keys", []))
    selected_ids.add(item["id"])
    selected_keys.add(get_bunker_identity_key(item))
    group = pickup_group_key(item)
    await context.update_data(
        pending_item=None,
        bunker_log=log,
        selected_ids=list(selected_ids),
        selected_keys=list(selected_keys),
        group_key=list(group),
    )
    await context.set_state(BunkerDialog.selecting)
    preview = "\n".join(
        f"• {_bunker_label(x)} × {format_billing_units(x['billing_units'])}" for x in log
    )
    markup, _, _ = _build_bunker_keyboard_max(
        data.get("page", 0), selected_ids, selected_keys, "report", group
    )
    await event.message.delete()
    await event.message.answer(
        "Добавлено:\n" + preview + "\n\nВыберите ещё бункер или нажмите «Готово»: ",
        attachments=[markup],
    )


@dp.message_callback(BunkerDialog.selecting_cleanup)
async def handle_bunker_cleanup(event: MessageCallback, context: MemoryContext) -> None:
    payload = event.callback.payload or ""
    if payload == "cancel":
        await _callback_cancel(event, context)
        return
    status = payload.split(":", 1)[-1]
    if status not in {"cleaned", "not_required", "not_cleaned"}:
        return
    await context.update_data(cleanup_status=status)
    await event.message.delete()
    if status == "not_cleaned":
        await context.set_state(BunkerDialog.waiting_cleanup_comment)
        await event.message.answer("Укажите причину, почему территория не прибрана:")
        return
    await context.set_state(BunkerDialog.waiting_photos)
    await event.message.answer(
        f"Приложите до {MAX_SITE_PHOTOS} фото площадки одним сообщением или несколькими.",
        attachments=[_photos_keyboard_max()],
    )


@dp.message_created(BunkerDialog.waiting_cleanup_comment)
async def handle_bunker_cleanup_comment(event: MessageCreated, context: MemoryContext) -> None:
    comment = _message_text(event).strip()
    if not comment:
        await event.message.answer("Комментарий обязателен.")
        return
    await context.update_data(cleanup_comment=comment[:500])
    await context.set_state(BunkerDialog.waiting_photos)
    await event.message.answer(
        f"Приложите до {MAX_SITE_PHOTOS} фото площадки одним сообщением или несколькими.",
        attachments=[_photos_keyboard_max()],
    )


async def _download_max_site_photos(message) -> list[dict]:
    body = getattr(message, "body", None)
    attachments = list(getattr(body, "attachments", None) or [])
    result = []
    max_size = _get_waybill_max_file_size_bytes()
    for attachment in attachments:
        if _attachment_type_text(attachment) != "image":
            continue
        url = _attachment_payload_url(attachment)
        if not url:
            continue
        file_bytes, response_type = await _download_max_attachment_bytes(
            url, _attachment_payload_token(attachment), max_size
        )
        file_name = _attachment_file_name(attachment, url) or "site_photo.jpg"
        content_type = _detect_waybill_content_type(file_name, response_type, file_bytes)
        if not content_type.startswith("image/"):
            continue
        result.append({
            "file_bytes": file_bytes,
            "file_name": _normalize_waybill_file_name(
                file_name, content_type, file_bytes, _attachment_payload_token(attachment)
            ),
            "content_type": content_type,
            "source_file_id": _attachment_payload_token(attachment) or url,
        })
    return result


@dp.message_created(BunkerDialog.waiting_photos)
async def handle_bunker_photos(event: MessageCreated, context: MemoryContext) -> None:
    data = await context.get_data()
    current = list(data.get("site_photos", []))
    try:
        incoming = await _download_max_site_photos(event.message)
    except Exception as error:
        await event.message.answer(str(error), attachments=[_photos_keyboard_max()])
        return
    if not incoming:
        await event.message.answer("Прикрепите изображение.", attachments=[_photos_keyboard_max()])
        return
    current.extend(incoming[: MAX_SITE_PHOTOS - len(current)])
    await context.update_data(site_photos=current)
    await event.message.answer(
        f"Принято фото: {len(current)}/{MAX_SITE_PHOTOS}", attachments=[_photos_keyboard_max()]
    )


@dp.message_callback(BunkerDialog.waiting_photos)
async def handle_bunker_photos_callback(event: MessageCallback, context: MemoryContext) -> None:
    payload = event.callback.payload or ""
    if payload == "cancel":
        await _callback_cancel(event, context)
        return
    data = await context.get_data()
    if payload == "photos_done" and not data.get("site_photos"):
        await event.message.answer("Сначала приложите фото или выберите «Без фото».")
        return
    required = bool(data.get("bunker_log", [{}])[0].get("requiresContainerWaybill"))
    await context.update_data(waybill_required=required)
    await context.set_state(BunkerDialog.waiting_waybill)
    await event.message.delete()
    prompt = f"Приложите до {MAX_WAYBILLS} подписанных талонов (фото или PDF)."
    if not required:
        prompt = f"При необходимости приложите до {MAX_WAYBILLS} подписанных талонов (фото или PDF)."
    await event.message.answer(prompt, attachments=[_pickup_waybill_keyboard_max()])


@dp.message_created(BunkerDialog.waiting_waybill)
async def handle_bunker_waybill(event: MessageCreated, context: MemoryContext) -> None:
    data = await context.get_data()
    waybills = list(data.get("waybills", []))
    if len(waybills) >= MAX_WAYBILLS:
        await event.message.answer(
            f"Уже загружено {MAX_WAYBILLS} талонов.", attachments=[_pickup_waybill_keyboard_max()]
        )
        return
    try:
        waybills.extend(await _download_max_waybills(event.message, MAX_WAYBILLS - len(waybills)))
    except Exception as error:
        await event.message.answer(str(error), attachments=[_pickup_waybill_keyboard_max()])
        return
    await context.update_data(waybills=waybills, waybill_missing_reason=None)
    await event.message.answer(
        f"Принято талонов: {len(waybills)}/{MAX_WAYBILLS}",
        attachments=[_pickup_waybill_keyboard_max()],
    )


@dp.message_callback(BunkerDialog.waiting_waybill)
async def handle_bunker_waybill_callback(event: MessageCallback, context: MemoryContext) -> None:
    payload = event.callback.payload or ""
    if payload == "cancel":
        await _callback_cancel(event, context)
        return
    data = await context.get_data()
    if payload == "waybill_done":
        if not data.get("waybills"):
            await event.message.answer("Сначала приложите талон или выберите «Без талона».")
            return
        await _show_max_pickup_confirmation(event, context)
        return
    if data.get("waybill_required"):
        await context.set_state(BunkerDialog.selecting_waybill_reason)
        await event.message.delete()
        await event.message.answer("Укажите причину отсутствия талона:", attachments=[_waybill_reason_keyboard_max()])
        return
    await _show_max_pickup_confirmation(event, context)


@dp.message_callback(BunkerDialog.selecting_waybill_reason)
async def handle_bunker_waybill_reason(event: MessageCallback, context: MemoryContext) -> None:
    reason = (event.callback.payload or "").split(":", 1)[-1][:500]
    await context.update_data(waybill_missing_reason=reason)
    await _show_max_pickup_confirmation(event, context)


async def _show_max_pickup_confirmation(
    event: MessageCreated | MessageCallback, context: MemoryContext
) -> None:
    data = await context.get_data()
    log = data.get("bunker_log", [])
    if not data.get("submission_key"):
        await context.update_data(submission_key=submission_identity(data))
    text = pickup_confirmation(
        log, data.get("cleanup_status", "not_required"), data.get("cleanup_comment"),
        data.get("site_photos", []), data.get("waybills", []), data.get("waybill_missing_reason"),
    )
    await context.set_state(BunkerDialog.confirming)
    await event.message.answer(text, attachments=[_pickup_confirm_keyboard_max([
        (kind, index, f"{label} {index + 1}")
        for kind, label, key in [("photos", "фото", "site_photos"), ("waybills", "талон", "waybills")]
        for index, file in enumerate(data.get(key, []))
    ])])


async def _manage_max_pickup_file(event: MessageCallback, context: MemoryContext, payload: str) -> None:
    _, action, kind, raw_index = payload.split(":")
    key = "site_photos" if kind == "photos" else "waybills"
    data = await context.get_data()
    files = list(data.get(key, []))
    index = int(raw_index)
    if 0 <= index < len(files):
        if action == "remove":
            files.pop(index)
            await context.update_data(**{key: files})
        else:
            file = files[index]
            await event.message.answer(
                f"{index + 1}: {file['file_name']}",
                attachments=[InputMediaBuffer(file["file_bytes"], filename=file["file_name"],
                             type="image" if file["content_type"].startswith("image/") else "file")],
            )
    await event.message.delete()
    await _show_max_pickup_confirmation(event, context)


async def _edit_max_pickup(event: MessageCallback, context: MemoryContext, section: str) -> None:
    await event.message.delete()
    if section == "items":
        await context.update_data(bunker_log=[], selected_ids=[], selected_keys=[])
        await context.set_state(BunkerDialog.selecting)
        data = await context.get_data()
        group = data.get("group_key")
        markup, _, _ = _build_bunker_keyboard_max(mode="report", group_key=tuple(group) if group else None)
        await event.message.answer("Выберите бункеры этой площадки заново:", attachments=[markup])
    elif section == "cleanup":
        await context.update_data(cleanup_comment=None)
        await context.set_state(BunkerDialog.selecting_cleanup)
        await event.message.answer("Была ли прибрана территория?", attachments=[_cleanup_keyboard_max()])
    elif section == "photos":
        await context.set_state(BunkerDialog.waiting_photos)
        await event.message.answer("Добавьте фото или продолжите с текущими:", attachments=[_photos_keyboard_max()])
    elif section == "waybills":
        await context.set_state(BunkerDialog.waiting_waybill)
        await event.message.answer("Добавьте талоны или продолжите с текущими:", attachments=[_pickup_waybill_keyboard_max()])


@dp.message_callback(BunkerDialog.confirming)
async def handle_bunker_confirm(event: MessageCallback, context: MemoryContext) -> None:
    payload = event.callback.payload or ""
    data = await context.get_data()
    if data.get("submission") and payload != "confirm":
        await event.message.answer("Отчёт уже отправляется. Повторите подтверждение.")
        return
    if payload == "cancel":
        await _callback_cancel(event, context)
        return
    if re.fullmatch(r"file:(view|remove):(photos|waybills):\d+", payload):
        await _manage_max_pickup_file(event, context, payload)
        return
    if payload.startswith("edit:"):
        await _edit_max_pickup(event, context, payload.split(":", 1)[1])
        return
    if payload != "confirm":
        return
    data = await context.get_data()
    log = data.get("bunker_log", [])
    if not log:
        return
    submission = prepare_submission(data, source="max", user_id=_max_user_id(event), name=_max_user_name(event),
        chat_id=_max_chat_id(event), message_id=_max_message_id(event))
    await context.update_data(submission=submission)
    try:
        await asyncio.to_thread(send_submission, submission)
    except PickupReportRejected:
        logger.exception("API отклонило отчёт о вывозе")
        await context.update_data(submission=None)
        await event.message.answer("Отчёт не принят. Проверьте выбранные заявки и данные отчёта; если заявки уже выполнены, уточните у диспетчера.")
        return
    except Exception:
        logger.exception("Не удалось подтвердить сохранение вывоза")
        await event.message.answer("Не удалось получить подтверждение. Данные сохранены — нажмите «Подтвердить» повторно: дубликат вывоза не создастся.")
        return
    report = _format_bunker_report(log)
    await context.clear()
    await event.message.delete()
    await event.message.answer(report)


@dp.message_callback(HodkaDialog.selecting)
@_serialize_hodka
async def handle_hodka_callback(event: MessageCallback, context: MemoryContext) -> None:
    """Обработка кнопок выбора контрагента для /h."""
    payload = event.callback.payload or ""
    data = await context.get_data()
    counterparties = data.get("hodka_counterparties", [])
    page = int(data.get("hodka_page", 0) or 0)

    if payload == "hcancel":
        await context.clear()
        await event.message.delete()
        await event.message.answer(text="Отменено.")
        return

    if not isinstance(counterparties, list) or not counterparties:
        await context.clear()
        await event.message.delete()
        await event.message.answer(text="Список контрагентов пуст. Запустите /h или /w заново.")
        return

    if payload.startswith("hpage:"):
        try:
            page = int(payload.replace("hpage:", "", 1))
        except ValueError:
            page = 0
        await context.update_data(hodka_page=page)
        markup, page, total_pages = _build_hodka_keyboard_max(counterparties, page)
        text = f"Стр. {page + 1}/{total_pages}. Выберите контрагента с operation_type=trip_removal:"
        await event.message.delete()
        await event.message.answer(text=text, attachments=[markup])
        return

    if not payload.startswith("hctr:"):
        return

    try:
        idx = int(payload.replace("hctr:", "", 1))
    except ValueError:
        await event.message.answer("Некорректный выбор. Попробуйте снова.")
        return

    if idx < 0 or idx >= len(counterparties):
        await context.clear()
        await event.message.delete()
        await event.message.answer("Список устарел. Запустите /h или /w заново.")
        return

    contractor = _counterparty_title(counterparties[idx])
    if not contractor:
        await event.message.answer("Контрагент не найден. Попробуйте снова.")
        return

    sites = await asyncio.to_thread(trip_sites, counterparties[idx]['id'])
    await context.set_state(HodkaDialog.selecting_site)
    await context.update_data(hodka_selected_contractor=contractor, hodka_counterparty_id=counterparties[idx]['id'], hodka_sites=sites)
    builder = InlineKeyboardBuilder()
    for i, site in enumerate(sites):
        builder.row(CallbackButton(text=f"{site['district']}, {site['address']}"[:100], payload=f"hsite:{i}"))
    builder.row(CallbackButton(text="Другая площадка / Ввести адрес", payload="hsite:manual"))
    builder.row(CallbackButton(text="Отмена", payload="hcancel"))
    await event.message.answer(f"Контрагент: {contractor}\nВыберите площадку:", attachments=[builder.as_markup()])


@dp.message_created(HodkaDialog.waiting_count)
@_serialize_hodka
async def handle_hodka_count(event: MessageCreated, context: MemoryContext) -> None:
    """Приём количества ходок и переход к выбору объёма."""
    body = getattr(event.message, "body", None)
    text = str(getattr(body, "text", "") or "").strip()
    if text.lower() in {"отмена", "cancel", "/cancel"}:
        await context.clear()
        await event.message.answer("Отменено.")
        return
    if not text:
        await event.message.answer("Введите число ходок, например: 2")
        return

    data = await context.get_data()
    if data.get('hodka_hourly'):
        try:
            hours = parse_work_hours(text)
        except ValueError as exc:
            await event.message.answer(str(exc))
            return
        await context.update_data(hodka_hours=str(hours), hodka_date_str=datetime.now().strftime('%d.%m.%Y'))
        await _ask_waybill_max(event, context)
        return
    trips_count = _parse_trips_count(text)
    if not trips_count:
        await event.message.answer("Введите положительное целое число, например: 2")
        return

    data = await context.get_data()
    contractor = str(data.get("hodka_selected_contractor") or "").strip()
    if not contractor:
        await context.clear()
        await event.message.answer("Контрагент не выбран. Запустите /h или /w заново.")
        return

    date_str = datetime.now().strftime("%d.%m.%Y")
    await context.set_state(HodkaDialog.waiting_volume)
    await context.update_data(
        hodka_trips_count=trips_count,
        hodka_date_str=date_str,
    )
    await event.message.answer(
        text="Выберите кузов или введите общий объём вывезенного мусора вручную:",
        attachments=[_build_volume_keyboard_max()],
    )


async def _ask_waybill_max(event: MessageCreated | MessageCallback, context: MemoryContext) -> None:
    await context.set_state(HodkaDialog.waiting_file)
    await event.message.answer(
        text=(
            f"Загрузите до {MAX_WAYBILLS} фото или PDF путевого листа одним или несколькими сообщениями. Затем нажмите «Путевые листы загружены — дальше».\n"
            "Если путевого листа нет, нажмите «Пропустить путевой лист»."
        ),
        attachments=[_build_pickup_waybill_keyboard_max()],
    )


async def _ask_cash_or_waybill_max(
    event: MessageCreated | MessageCallback,
    context: MemoryContext,
) -> None:
    data = await context.get_data()
    contractor = str(data.get("hodka_selected_contractor") or "").strip()
    if not _is_private_contractor(contractor):
        await _ask_waybill_max(event, context)
        return

    await context.set_state(HodkaDialog.waiting_cash)
    await event.message.answer(text="Введите сумму полученной налички:")


@dp.message_callback(HodkaDialog.waiting_volume)
@_serialize_hodka
async def handle_hodka_volume_callback(event: MessageCallback, context: MemoryContext) -> None:
    """Обработка кнопок выбора объёма для /h."""
    payload = event.callback.payload or ""
    if payload == "hcancel":
        await context.clear()
        await event.message.delete()
        await event.message.answer(text="Отменено.")
        return
    if not payload.startswith("hvol:"):
        return

    data = await context.get_data()
    trips_count = data.get("hodka_trips_count")
    if not trips_count:
        await context.clear()
        await event.message.delete()
        await event.message.answer("Данные отчёта устарели. Запустите /h или /w заново.")
        return

    body_volume = _parse_volume(payload.replace("hvol:", "", 1))
    if body_volume is None:
        await event.message.answer("Некорректный объём. Попробуйте снова.")
        return

    total_volume = body_volume * int(trips_count)
    await context.update_data(hodka_volume_note=_volume_note(total_volume))
    await event.message.delete()
    await event.message.answer(
        text=f"Объём: {_format_volume(total_volume)} м3 ({_format_volume(body_volume)} м3 × {trips_count} ход.)"
    )
    await _ask_cash_or_waybill_max(event, context)


@dp.message_created(HodkaDialog.waiting_volume)
@_serialize_hodka
async def handle_hodka_volume(event: MessageCreated, context: MemoryContext) -> None:
    """Приём ручного итогового объёма для /h."""
    body = getattr(event.message, "body", None)
    text = str(getattr(body, "text", "") or "").strip()
    if text.lower() in {"отмена", "cancel", "/cancel"}:
        await context.clear()
        await event.message.answer("Отменено.")
        return

    volume = _parse_volume(text)
    if volume is None:
        await event.message.answer(
            "Выберите кузов кнопкой или введите общий объём, например: 10",
            attachments=[_build_volume_keyboard_max()],
        )
        return

    await context.update_data(hodka_volume_note=_volume_note(volume))
    await event.message.answer(text=f"Объём: {_format_volume(volume)} м3")
    await _ask_cash_or_waybill_max(event, context)


@dp.message_created(HodkaDialog.waiting_cash)
@_serialize_hodka
async def handle_hodka_cash(event: MessageCreated, context: MemoryContext) -> None:
    """Приём суммы налички для частника."""
    body = getattr(event.message, "body", None)
    text = str(getattr(body, "text", "") or "").strip()
    if text.lower() in {"отмена", "cancel", "/cancel"}:
        await context.clear()
        await event.message.answer("Отменено.")
        return

    amount = _parse_volume(text)
    if amount is None:
        await event.message.answer("Введите сумму полученной налички, например: 10000")
        return

    await context.update_data(hodka_cash_income=_format_volume(amount))
    await event.message.answer(text=f"Наличка: {_format_volume(amount)}")
    await _ask_hodka_photos_max(event, context, waybill_token=None)


@dp.message_callback(HodkaDialog.waiting_file)
@_serialize_hodka
async def handle_hodka_file_callback(event: MessageCallback, context: MemoryContext) -> None:
    """Обработка кнопок на этапе загрузки путевого листа."""
    payload = event.callback.payload or ""
    if payload == "hcancel":
        await context.clear()
        await event.message.delete()
        await event.message.answer(text="Отменено.")
        return
    if payload == "hfile_done":
        data = await context.get_data()
        if not trip_waybills(data):
            await event.message.answer("Сначала прикрепите путевой лист или нажмите «Пропустить путевой лист».")
            return
        await _ask_hodka_photos_max(event, context)
        return
    if payload != "hfile_skip":
        return

    await event.message.delete()
    await context.update_data(hodka_waybills=[])
    await event.message.answer(text="Путевой лист пропущен.")
    await _ask_hodka_photos_max(event, context, waybill_token=None)


@dp.message_created(HodkaDialog.waiting_file)
@_serialize_hodka
async def handle_hodka_file(event: MessageCreated, context: MemoryContext) -> None:
    """Приём путевого листа или отказа от загрузки."""
    body = getattr(event.message, "body", None)
    text = str(getattr(body, "text", "") or "").strip().lower()
    if text in {"отмена", "cancel", "/cancel"}:
        await context.clear()
        await event.message.answer("Отменено.")
        return
    if text in {"нет", "не", "no", "skip", "пропустить", "без файла"}:
        await context.update_data(hodka_waybills=[])
        await _ask_hodka_photos_max(event, context, waybill_token=None)
        return

    attachments = list(getattr(body, "attachments", None) or [])
    if not attachments:
        await event.message.answer(
            text="Отправьте фото или PDF путевого листа либо нажмите «Пропустить путевой лист».",
            attachments=[_build_pickup_waybill_keyboard_max()],
        )
        return

    try:
        data = await context.get_data()
        remaining = MAX_WAYBILLS - len(trip_waybills(data))
        if remaining <= 0:
            raise ValueError(f'Уже загружено {MAX_WAYBILLS} файлов. Нажмите «Путевые листы загружены — дальше».')
        selected = [attachment for attachment in attachments if _is_max_waybill_attachment(attachment)]
        if len(selected) > remaining:
            raise ValueError(f'Можно добавить ещё {remaining} файлов. Отправьте их отдельным сообщением.')
        files = await _download_max_waybills(event.message, remaining)
        count = add_trip_waybills(data, files)
        await context.update_data(hodka_waybills=data['hodka_waybills'])
    except ValueError as e:
        await event.message.answer(str(e))
        return
    except Exception:
        logger.exception("Не удалось загрузить путевой лист ходки")
        await event.message.answer("Не удалось загрузить путевой лист. Попробуйте ещё раз.")
        return
    await event.message.answer(f"Принято файлов путевого листа: {count}/{MAX_WAYBILLS}. Можно добавить ещё или продолжить.", attachments=[_build_pickup_waybill_keyboard_max()])




def main() -> None:
    """Запуск MAX-бота."""
    token = os.environ.get("MAX_BOT_TOKEN")
    if not token:
        raise ValueError("Задайте MAX_BOT_TOKEN в .env")
    asyncio.run(dp.start_polling(bot))


if __name__ == "__main__":
    main()
