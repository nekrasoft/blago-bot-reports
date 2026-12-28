import os
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import httpx
import bunker_report
with patch('maxapi.Bot'):
    import max_bot


class BunkerApiFailureTest(unittest.IsolatedAsyncioTestCase):
    async def test_ssl_failure_is_not_reported_as_no_active_requests(self):
        for module in (bunker_report, max_bot):
            with self.subTest(bot=module.__name__), patch.dict(os.environ, {'MAP_SERVICE_URL': 'https://map.example'}), patch('map_client.httpx.get', side_effect=httpx.ConnectError('certificate has expired')):
                message = SimpleNamespace(answer=AsyncMock(), reply_text=AsyncMock())
                event = SimpleNamespace(message=message)
                context = SimpleNamespace(user_data={}, get_data=AsyncMock(return_value={}), set_state=AsyncMock(), update_data=AsyncMock())
                if module is max_bot:
                    await max_bot._start_bunker_dialog(event, context, 'report')
                    answer = message.answer.call_args.args[0]
                else:
                    await bunker_report._bunker_start_impl(event, context)
                    answer = message.reply_text.call_args.args[0]
                self.assertIn('недоступна', answer)
                self.assertNotIn('Нет активных заявок', answer)

    async def test_empty_successful_response_still_means_no_active_requests(self):
        response = httpx.Response(200, json=[], request=httpx.Request('GET', 'https://map.example/api/bunkers'))
        with patch.dict(os.environ, {'MAP_SERVICE_URL': 'https://map.example'}), patch('map_client.httpx.get', return_value=response):
            message = SimpleNamespace(answer=AsyncMock(), reply_text=AsyncMock())
            event = SimpleNamespace(message=message)
            context = SimpleNamespace(user_data={}, get_data=AsyncMock(return_value={}))
            await bunker_report._bunker_start_impl(event, context)
            await max_bot._start_bunker_dialog(event, context, 'report')
            self.assertIn('Нет активных заявок', message.reply_text.call_args.args[0])
            self.assertIn('Нет активных заявок', message.answer.call_args.args[0])

    async def test_active_request_is_shown_by_both_bots(self):
        response = httpx.Response(200, json=[{'id':'b1','number':1,'pendingRequestId':7,'fillLevel':100,'contractor':'Test','counterpartyId':1,'district':'Test','address':'Site'}], request=httpx.Request('GET', 'https://map.example/api/bunkers'))
        with patch.dict(os.environ, {'MAP_SERVICE_URL': 'https://map.example'}), patch('map_client.httpx.get', return_value=response):
            message = SimpleNamespace(answer=AsyncMock(), reply_text=AsyncMock())
            event = SimpleNamespace(message=message)
            context = SimpleNamespace(user_data={}, get_data=AsyncMock(return_value={}), set_state=AsyncMock(), update_data=AsyncMock())
            await bunker_report._bunker_start_impl(event, context)
            await max_bot._start_bunker_dialog(event, context, 'report')
            self.assertIn('Выберите вывезенный бункер', message.reply_text.call_args.args[0])
            self.assertIn('Выберите вывезенный бункер', message.answer.call_args.kwargs['text'])
