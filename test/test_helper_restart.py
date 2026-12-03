import asyncio
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, patch

from gdo.sip.connector.daemon import SIP
from gdo.sip.daemon.worker import sip_qwen_socket


class HelperRestartTest(IsolatedAsyncioTestCase):
    async def test_sip_prefers_its_own_qwen_socket_without_changing_shared_path(self):
        with TemporaryDirectory() as directory:
            home = Path(directory)
            shared = home / 'shared.sock'
            dedicated = home / '.local/run/mira-qwen-sip/stt.sock'
            dedicated.parent.mkdir(parents=True)
            with patch.dict(os.environ, {'MIRA_QWEN_SOCKET': str(shared),
                                         'MIRA_SIP_QWEN_SOCKET': ''}), patch('pathlib.Path.home', return_value=home):
                self.assertEqual(sip_qwen_socket(), shared)
                async with await asyncio.start_unix_server(lambda r, w: w.close(), dedicated):
                    self.assertEqual(sip_qwen_socket(), dedicated)
                    self.assertEqual(os.environ['MIRA_QWEN_SOCKET'], str(shared))
                    with patch.dict(os.environ, {'MIRA_SIP_QWEN_SOCKET': str(home / 'override.sock')}):
                        self.assertEqual(sip_qwen_socket(), home / 'override.sock')

    async def test_stop_waits_for_socket_release(self):
        sip = SIP()
        with TemporaryDirectory() as directory:
            sip.socket = Path(directory) / 'sip.sock'
            commands = []

            async def handle(reader, writer):
                commands.append(await reader.readline())
                writer.write(b'OK\n')
                await writer.drain()
                writer.close()
                await writer.wait_closed()
                await asyncio.sleep(.05)
                sip.socket.unlink(missing_ok=True)

            async with await asyncio.start_unix_server(handle, sip.socket):
                await sip.restart_existing_helper()
                self.assertEqual(commands, [b'STOP\n'])
                self.assertFalse(sip.socket.exists())

    async def test_missing_helper_requires_no_cleanup(self):
        sip = SIP()
        with TemporaryDirectory() as directory:
            sip.socket = Path(directory) / 'sip.sock'
            await sip.restart_existing_helper()

    async def test_ordinary_reconnect_does_not_restart_the_helper(self):
        sip = SIP()
        sip.restart_helper_on_start = True
        sip.restart_existing_helper = AsyncMock()
        sip.request = AsyncMock(return_value='IDLE')
        sip.listen_incoming = AsyncMock()
        with TemporaryDirectory() as directory:
            sip.socket = Path(directory) / 'sip.sock'
            self.assertTrue(await sip.gdo_connect())
            await sip.incoming_task
            await sip.gdo_disconnect('')
            self.assertTrue(await sip.gdo_connect())
            await sip.incoming_task
            sip.restart_existing_helper.assert_awaited_once()
