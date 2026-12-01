import asyncio
from pathlib import Path
import struct
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock

from gdo.audio.qwen_socket import QwenSocketBackend
from gdo.sip.daemon.worker import OutboundWorker


class FakeCall:
    def __init__(self):
        self._rtp_session = SimpleNamespace(_output_queues={})
        self.answered = asyncio.Event()

    def on_call_state_changed(self, handler):
        self.state_changed = handler

    def on_call_hanged_up(self, handler):
        self.ended = handler

    async def start(self):
        await self.state_changed(SimpleNamespace(name='ANSWERED'))
        self.answered.set()
        await asyncio.Future()

    async def stop(self):
        await self.ended('test')

    async def feed_turn(self):
        for sample in [1500] * 8 + [0] * 12:
            self._rtp_session._output_queues['audio_record'].put_nowait(
                struct.pack('<h', sample) * 160)
            await asyncio.sleep(0)


class SipDaemonQwenTest(unittest.IsolatedAsyncioTestCase):
    async def test_terminal_state_without_hangup_callback(self):
        for final in ('ENDED', 'FAILED', 'BUSY'):
            with self.subTest(final=final):
                call = FakeCall()
                connector = SimpleNamespace(_account=Mock(make_call=Mock(return_value=call)),
                                            is_connected=lambda: True)
                worker = OutboundWorker(connector, Mock())
                await worker.dial('0000000')
                try:
                    await asyncio.wait_for(call.answered.wait(), 1)
                    await call.state_changed(SimpleNamespace(name=final))
                    await call.state_changed(SimpleNamespace(name='ANSWERED'))
                    self.assertEqual(worker.state, final)
                    self.assertIsNone(worker.monitor)
                    self.assertEqual(worker.next_transcript(worker.call_id), 'NO_CALL')
                finally:
                    await worker.hangup()

    async def test_decoded_phone_frames_reach_shared_socket(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / 'qwen.sock'
            received = asyncio.get_running_loop().create_future()

            async def recognize(reader, writer):
                try:
                    language, length = struct.unpack('<2sI', await reader.readexactly(6))
                    received.set_result((language, await reader.readexactly(length)))
                    result = 'Hallo Mira'.encode()
                    writer.write(struct.pack('<I', len(result)) + result)
                    await writer.drain()
                finally:
                    writer.close()

            async with await asyncio.start_unix_server(recognize, path):
                call = FakeCall()
                account = Mock()
                account.make_call.return_value = call
                connector = SimpleNamespace(_account=account, is_connected=lambda: True)
                worker = OutboundWorker(connector, QwenSocketBackend(path, 'de'))
                self.assertEqual(await worker.dial('0000000'), 'DIALING')
                try:
                    await asyncio.wait_for(call.answered.wait(), 1)
                    await call.feed_turn()
                    language, pcm = await asyncio.wait_for(received, 1)
                    self.assertEqual(language, b'de')
                    self.assertEqual(len(pcm), 20 * 160 * 4)
                    await asyncio.wait_for(asyncio.gather(*worker.turns.tasks), 1)
                    self.assertEqual(worker.speech.next(), 'TEXT ' + b'Hallo Mira'.hex())
                finally:
                    self.assertEqual(await worker.hangup(), 'ENDED')

    async def test_hangup_does_not_wait_for_stuck_recognition(self):
        active = asyncio.Event()

        async def stuck(_chunk):
            active.set()
            await asyncio.Future()

        call = FakeCall()
        connector = SimpleNamespace(_account=Mock(make_call=Mock(return_value=call)),
                                    is_connected=lambda: True)
        backend = SimpleNamespace(transcribe=AsyncMock(side_effect=stuck))
        worker = OutboundWorker(connector, backend)
        await worker.dial('0000000')
        try:
            await asyncio.wait_for(call.answered.wait(), 1)
            await call.feed_turn()
            await asyncio.wait_for(active.wait(), 1)
            await call.feed_turn()
            backend.transcribe.assert_awaited_once()
            pending, = worker.turns.tasks
        finally:
            self.assertEqual(await asyncio.wait_for(worker.hangup(), 1), 'ENDED')
        self.assertTrue(pending.cancelled())
