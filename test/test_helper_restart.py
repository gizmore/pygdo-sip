import asyncio
import os
import socket
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, patch

from gdo.audio.stt_services import probe_services
from gdo.sip.connector.daemon import SIP


class HelperRestartTest(IsolatedAsyncioTestCase):
    async def test_sip_checks_both_audio_services_and_falls_back_from_stale_fast_socket(self):
        with TemporaryDirectory() as directory:
            slow = Path(directory) / 'slow.sock'
            fast = Path(directory) / 'fast.sock'

            async def recognize(reply, reader, writer):
                self.assertEqual(b'STAT?\n', await reader.readexactly(6))
                writer.write(reply)
                await writer.drain()
                writer.close()

            with patch.dict(os.environ, {'MIRA_STT_FAST_SOCKET': str(fast), 'MIRA_STT_SLOW_SOCKET': str(slow)}):
                with socket.socket(socket.AF_UNIX) as stale:
                    stale.bind(str(fast))
                self.assertEqual(({'fast': 'unavailable', 'slow': 'unavailable'}, None), await probe_services())
                async with await asyncio.start_unix_server(
                        lambda r, w: recognize(b'{"state":"ready"}\n', r, w), slow):
                    self.assertEqual(({'fast': 'unavailable', 'slow': 'ready'}, slow), await probe_services())
                    fast.unlink()
                    async with await asyncio.start_unix_server(
                            lambda r, w: recognize(b'\xff' * 4, r, w), fast):
                        self.assertEqual(({'fast': 'listening', 'slow': 'ready'}, fast), await probe_services())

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

    async def test_start_recovers_refused_socket_and_launches_helper(self):
        sip = SIP()
        sip.restart_helper_on_start = True
        sip.listen_incoming = AsyncMock()
        with TemporaryDirectory() as directory:
            sip.socket = Path(directory) / 'sip.sock'
            with socket.socket(socket.AF_UNIX) as stale:
                stale.bind(str(sip.socket))
                stale_inode = sip.socket.stat().st_ino

            async def handle(reader, writer):
                reply = b'IDLE\n' if await reader.readline() == b'STATUS\n' else b'BAD_REQUEST\n'
                writer.write(reply)
                await writer.drain()
                writer.close()

            async def start_helper(*args, **kwargs):
                self.assertFalse(sip.socket.exists())
                helper = await asyncio.start_unix_server(handle, sip.socket)
                self.addAsyncCleanup(self.close_server, helper)

            with (patch('gdo.sip.connector.daemon.asyncio.create_subprocess_exec',
                        side_effect=start_helper) as spawn,
                  patch('gdo.audio.module_audio.module_audio.instance') as audio,
                  patch('gdo.sip.connector.daemon.probe_services', new_callable=AsyncMock,
                        return_value=({'fast': 'unavailable', 'slow': 'unavailable'}, None)) as asr,
                  patch('gdo.sip.connector.daemon.Logger.warning') as warn):
                audio.return_value.get_config_val.return_value = None
                self.assertTrue(await sip.gdo_connect())
                spawn.assert_awaited_once()
                asr.assert_awaited_once()
                warn.assert_any_call(
                    'SIP transcription startup: fast=unavailable, slow=unavailable. No usable STT service; voice output only.')
            await sip.incoming_task
            sip.listen_incoming.assert_awaited_once()
            archived, = Path(directory).glob('sip.sock.stale-*')
            self.assertEqual(stale_inode, archived.stat().st_ino)
            self.assertNotEqual(stale_inode, sip.socket.stat().st_ino)

    @staticmethod
    async def close_server(server):
        server.close()
        await server.wait_closed()

    async def test_recheck_keeps_a_responding_socket(self):
        sip = SIP()
        with TemporaryDirectory() as directory:
            sip.socket = Path(directory) / 'sip.sock'
            async with await asyncio.start_unix_server(lambda r, w: w.close(), sip.socket):
                sip.request = AsyncMock(side_effect=[ConnectionRefusedError(), 'IDLE'])
                self.assertEqual('IDLE', await sip.probe_helper())
                self.assertTrue(sip.socket.is_socket())
                self.assertEqual([], list(Path(directory).glob('sip.sock.stale-*')))

    async def test_never_moves_regular_files_or_symlinks(self):
        sip = SIP()
        with TemporaryDirectory() as directory:
            root = Path(directory)
            target = root / 'target'
            target.write_text('leave intact')
            sip.socket = target
            with self.assertRaises(PermissionError):
                await sip.probe_helper()
            sip.socket = root / 'sip.sock'
            sip.socket.symlink_to(target)
            with self.assertRaises(PermissionError):
                await sip.probe_helper()
            self.assertTrue(sip.socket.is_symlink())
            self.assertEqual('leave intact', target.read_text())

    async def test_ordinary_reconnect_does_not_restart_the_helper(self):
        sip = SIP()
        sip.restart_helper_on_start = True
        sip.restart_existing_helper = AsyncMock()
        sip.request = AsyncMock(return_value='IDLE')
        sip.listen_incoming = AsyncMock()
        with (TemporaryDirectory() as directory,
              patch('gdo.sip.connector.daemon.probe_services', new_callable=AsyncMock,
                    return_value=({'fast': 'ready', 'slow': 'busy'}, Path('/tmp/stt.sock'))),
              patch('gdo.sip.connector.daemon.Logger.message')):
            sip.socket = Path(directory) / 'sip.sock'
            self.assertTrue(await sip.gdo_connect())
            await sip.incoming_task
            await sip.gdo_disconnect('')
            self.assertTrue(await sip.gdo_connect())
            await sip.incoming_task
            sip.restart_existing_helper.assert_awaited_once()
