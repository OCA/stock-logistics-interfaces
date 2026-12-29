# Copyright 2026 Therp BV (https://therp.nl)
# License AGPL-3.0 or later (https://www.gnu.org/licenses/agpl).
"""Standalone tests: python -m unittest discover -s proxy -p test_proxy.py."""

import asyncio
import importlib.util
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

SPEC = importlib.util.spec_from_file_location(
    "kardex_proxy", Path(__file__).with_name("kardex-proxy.py")
)
proxy = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(proxy)


class TestKardexProxy(unittest.IsolatedAsyncioTestCase):
    async def test_startup_uses_running_loop(self):
        args = proxy.make_parser().parse_args(
            ["--host", "127.0.0.1", "--port", "0", "--kardex-port", "9600"]
        )
        client = Mock(keepalive=AsyncMock(), process_queue=AsyncMock())
        client.transport = None
        with patch.object(
            proxy, "KardexClientProtocol", return_value=client
        ) as factory:
            await proxy.main(args)
        queue, _args, loop = factory.call_args.args
        self.assertIsInstance(queue, asyncio.Queue)
        self.assertIs(loop, asyncio.get_running_loop())
        self.assertEqual(factory.call_args.kwargs["port"], 9600)
        client.connect.assert_called_once_with()
        client.keepalive.assert_awaited_once_with()
        client.process_queue.assert_awaited_once_with()
        client.stop_trying.assert_called_once_with()

    async def test_inbound_latin1_message(self):
        queue = asyncio.Queue()
        protocol = proxy.KardexProxyProtocol(queue, asyncio.get_running_loop(), None)
        protocol.connection_made(Mock())
        protocol.data_received(b"1|key|Kardex \xe9-1|\r\n")
        protocol.eof_received()
        message = await asyncio.wait_for(queue.get(), timeout=1)
        self.assertEqual(message, "1|key|Kardex é-1|\r\n")

    async def test_empty_and_unterminated_messages_are_not_queued(self):
        queue = asyncio.Queue()
        transport = Mock()
        protocol = proxy.KardexProxyProtocol(queue, asyncio.get_running_loop(), None)
        for data in (b"", b"incomplete"):
            with self.subTest(data=data):
                protocol.connection_made(transport)
                protocol.data_received(data)
                protocol.eof_received()
                await asyncio.sleep(0)
                self.assertTrue(queue.empty())
        self.assertEqual(transport.close.call_count, 2)
