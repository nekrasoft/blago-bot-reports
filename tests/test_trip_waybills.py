import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pickup_submission
import trip_report
from trip_pickup import add_trip_waybills, prepare_trip_submission, trip_summary
from test_trip_pickup import trip_data
with patch('maxapi.Bot'):
    import max_bot


def file(index):
    return dict(source_file_id=str(index), file_bytes=str(index).encode(),
                file_name=f'{index}.jpg', content_type='image/jpeg')


class TripWaybillsTest(unittest.TestCase):
    def test_multiple_files_are_saved_and_linked_for_trips_and_hourly_work(self):
        for hourly in (False, True):
            data = dict(trip_data(), hodka_hourly=hourly, hodka_hours='2')
            data.pop('hodka_waybill')
            add_trip_waybills(data, [file(1), file(2)])
            submission = prepare_trip_submission(data, source='telegram', user_id=42, name='Driver', chat_id=1)
            self.assertEqual(len(submission['request']['waybills']), 2)
            self.assertIn('Файлов путевого листа: 2', trip_summary(data))
            for token in submission['request']['waybill_tokens']:
                self.assertIn(token, submission['row']['Примечание'])
            with patch.object(pickup_submission, 'save_waybill_file') as save, patch.object(pickup_submission, 'create_pickup_report') as api:
                pickup_submission.send_submission(submission)
            self.assertEqual(len(api.call_args.kwargs['waybills']), 2)
            self.assertEqual(save.call_count, 3)  # Two waybills and a work photo.

    def test_limit_duplicates_and_legacy_file(self):
        data = {'hodka_waybill': file(1)}
        self.assertEqual(add_trip_waybills(data, [file(1), file(2)]), 2)
        self.assertEqual(add_trip_waybills(data, [file(3), file(4), file(5)]), 5)
        with self.assertRaises(ValueError):
            add_trip_waybills(data, [file(6)])
        self.assertEqual(len(data['hodka_waybills']), 5)


class TripWaybillDialogTest(unittest.IsolatedAsyncioTestCase):
    async def test_telegram_album_stays_on_waybill_stage_until_done(self):
        data = trip_data()
        data.pop('hodka_waybill')
        context = SimpleNamespace(user_data=data)
        message = SimpleNamespace(reply_text=AsyncMock())
        event = SimpleNamespace(message=message, callback_query=None)
        with patch.object(trip_report, '_download_telegram_waybill', side_effect=[file(1), file(2)]), patch.object(trip_report, '_ask_hodka_photos', new=AsyncMock(return_value=trip_report.STATE_HODKA_PHOTOS)) as photos:
            for _ in range(2):
                self.assertEqual(await trip_report.hodka_save_file(event, context), trip_report.STATE_HODKA_FILE)
            photos.assert_not_awaited()
            event.callback_query = SimpleNamespace(data='hfile_done', answer=AsyncMock(), message=message)
            self.assertEqual(await trip_report.hodka_skip_file(event, context), trip_report.STATE_HODKA_PHOTOS)
            photos.assert_awaited_once()
        self.assertEqual(len(data['hodka_waybills']), 2)

    async def test_max_accepts_all_attachments_and_waits_for_done(self):
        data = trip_data()
        data.pop('hodka_waybill')
        async def update_data(**kwargs):
            data.update(kwargs)
        context = SimpleNamespace(get_data=AsyncMock(return_value=data), update_data=update_data)
        message = SimpleNamespace(body=SimpleNamespace(text='', attachments=[object(), object()]), answer=AsyncMock())
        event = SimpleNamespace(message=message, callback=SimpleNamespace(payload='hfile_done'))
        with patch.object(max_bot, '_max_user_id', return_value=42), patch.object(max_bot, '_is_max_waybill_attachment', return_value=True), patch.object(max_bot, '_download_max_waybills', new=AsyncMock(return_value=[file(1), file(2)])) as download, patch.object(max_bot, '_ask_hodka_photos_max', new=AsyncMock()) as photos:
            await max_bot.handle_hodka_file(event, context)
            download.assert_awaited_once_with(message, 5)
            photos.assert_not_awaited()
            self.assertEqual(len(data['hodka_waybills']), 2)
            await max_bot.handle_hodka_file_callback(event, context)
            photos.assert_awaited_once()

    async def test_max_rejects_oversized_album_without_silently_dropping_files(self):
        data = dict(trip_data(), hodka_waybills=[file(1), file(2), file(3), file(4)])
        context = SimpleNamespace(get_data=AsyncMock(return_value=data), update_data=AsyncMock())
        event = SimpleNamespace(message=SimpleNamespace(body=SimpleNamespace(text='', attachments=[object(), object()]), answer=AsyncMock()))
        with patch.object(max_bot, '_max_user_id', return_value=42), patch.object(max_bot, '_is_max_waybill_attachment', return_value=True), patch.object(max_bot, '_download_max_waybills', new=AsyncMock()) as download:
            await max_bot.handle_hodka_file(event, context)
            download.assert_not_awaited()
            context.update_data.assert_not_awaited()
            self.assertEqual(len(data['hodka_waybills']), 4)
