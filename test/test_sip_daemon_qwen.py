import asyncio
from pathlib import Path
import struct
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock

from gdo.audio.qwen_socket import QwenSocketBackend
from gdo.sip.daemon.worker import LatestFrames, OutboundWorker, TimedRtpSocket, release_after_playback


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
    async def test_dog_sets_up_private_call_channel_before_accepting(self):
        from gdo.sip.connector.daemon import SIP
        sip = SIP()
        token = 'a' * 32
        channel = Mock(on_user_joined=AsyncMock(), get_id=Mock(return_value='27'))
        sip._server = Mock(get_or_create_user=AsyncMock(), on_user_joined=AsyncMock(),
                           get_or_create_channel=Mock(return_value=channel))
        sip.watch_call = AsyncMock()

        async def accept(command, _timeout):
            self.assertEqual('ACCEPT ' + token, command)
            channel.on_user_joined.assert_awaited_once_with(sip._calls['27'].user, snapshot=True)
            self.assertEqual(token, sip._calls['27'].call_id)
            return 'OK'

        sip.request = accept
        await sip.attach_incoming(token, '004915112345678')
        await sip._calls['27'].task
        sip.watch_call.assert_awaited_once_with(sip._calls['27'])
        self.assertEqual('004915112345678', sip._calls['27'].caller_number)
        sip._server.get_or_create_user.assert_awaited_once_with(
            '4915112345678', 'SIP caller', 'ghost',
        )
        self.assertTrue(sip.gdo_needs_authentication())

    async def test_each_call_without_a_number_has_its_own_guest(self):
        from gdo.sip.connector.daemon import SIP
        sip = SIP()
        sip._server = Mock(get_or_create_user=AsyncMock(), on_user_joined=AsyncMock())
        sip._server.get_or_create_channel.side_effect = [
            Mock(on_user_joined=AsyncMock(), get_id=Mock(return_value=str(i))) for i in (27, 28)
        ]
        sip.request = AsyncMock(return_value='OK')
        sip.watch_call = AsyncMock()
        await sip.attach_incoming('a' * 32)
        await sip.attach_incoming('b' * 32, 'anonymous')
        await asyncio.gather(*(session.task for session in sip._calls.values()))
        self.assertEqual(['ghost-' + prefix * 32 for prefix in ('a', 'b')],
                         [call.args[0] for call in sip._server.get_or_create_user.await_args_list])
        self.assertTrue(all(session.caller_number is None for session in sip._calls.values()))

    async def test_incoming_call_waits_for_matching_accept_and_blocks_other_calls(self):
        worker = OutboundWorker(Mock())
        call = FakeCall()
        call.accept = AsyncMock()
        other = Mock(busy=AsyncMock())
        await worker.incoming(call)
        token = worker.call_id
        self.assertEqual(f'CALL {token}', worker.incoming_response())
        call.caller_id = '+49 151 12345678'
        self.assertEqual(f'CALL {token} 004915112345678', worker.incoming_response())
        call.caller_id = 'anonymous'
        self.assertEqual(f'CALL {token}', worker.incoming_response())
        self.assertEqual('RINGING', worker.state)
        self.assertEqual('NO_CALL', worker.next_transcript(token))
        self.assertEqual('NO_CALL', await worker.accept('0' * 32))
        call.accept.assert_not_awaited()
        self.assertEqual('BUSY', await worker.dial('0123456789'))
        await worker.incoming(other)
        other.busy.assert_awaited_once()
        self.assertEqual('OK', await worker.accept(token))
        call.accept.assert_awaited_once()
        await call.state_changed(SimpleNamespace(name='ANSWERED'))
        self.assertEqual('ANSWERED', worker.state)
        self.assertEqual('EMPTY', worker.next_transcript(token))
        await call.ended('test')
        self.assertEqual('NO_CALL', worker.next_transcript(token))
        next_call = FakeCall()
        next_call.accept = AsyncMock()
        await worker.incoming(next_call)
        self.assertEqual('NO_CALL', await worker.accept(token))
        next_call.accept.assert_not_awaited()

    async def test_pysip_sender_resumes_silence_only_after_current_stream_finishes(self):
        from queue import Queue
        from unittest.mock import patch
        from PySIP.rtp_handler import RTPClient, CodecInfo

        stream = SimpleNamespace(input_q=Queue(), stream_done_future=asyncio.get_running_loop().create_future())
        rtp = object.__new__(RTPClient)
        sock = Mock()
        sock.fileno.return_value = 1
        rtp._RTPClient__rtp_socket = sock
        rtp._RTPClient__encoder = Mock(encode=lambda pcm: b'x' * 160)
        rtp._RTPClient__timestamp = rtp._RTPClient__sequence_number = rtp.ssrc = 1
        rtp.dst_ip, rtp.dst_port, rtp.selected_codec = '127.0.0.1', 1234, CodecInfo.PCMA
        rtp.is_running = asyncio.Event()
        rtp._audio_stream = stream
        stream.stream_done = Mock()
        call = SimpleNamespace(_rtp_session=rtp)

        def one_tick():
            rtp.is_running.set()
            with patch('PySIP.rtp_handler.time.sleep', side_effect=lambda _: rtp.is_running.clear()):
                rtp.send(asyncio.get_running_loop())

        release_after_playback(call, stream)
        one_tick()
        sock.sendto.assert_not_called()
        stream.stream_done_future.set_result(None)
        await asyncio.sleep(0)
        one_tick()
        sock.sendto.assert_called_once()

        old = SimpleNamespace(stream_done_future=asyncio.get_running_loop().create_future())
        rtp._audio_stream = stream
        release_after_playback(call, old)
        old.stream_done_future.set_result(None)
        await asyncio.sleep(0)
        self.assertIs(rtp.get_audio_stream(), stream)

    async def test_full_queue_accepts_shutdown_after_reader_has_left(self):
        frames = LatestFrames(maxsize=1)
        frames.put_nowait(b'last frame')
        await asyncio.wait_for(frames.put(None), .5)
        self.assertIsNone(frames.get_nowait())
        frames.task_done()
        await asyncio.wait_for(frames.join(), .5)

    def test_packet_timing_records_success_not_attempts(self):
        sock = Mock()
        timed = TimedRtpSocket(sock)
        self.assertEqual(timed.summary(), 'rtp tx_age=unseen rx_age=unseen')
        sock.sendto.side_effect = OSError()
        with self.assertRaises(OSError):
            timed.sendto(b'private', ('localhost', 1234))
        self.assertIsNone(timed.tx)
        sock.sendto.side_effect = None
        sock.sendto.return_value = 7
        self.assertEqual(timed.sendto(b'private', ('localhost', 1234)), 7)
        self.assertIsNotNone(timed.tx)
        self.assertIsNone(timed.rx)
        sock.recv.return_value = b'private'
        self.assertEqual(timed.recv(4096), b'private')
        self.assertRegex(timed.summary(), r'^rtp tx_age=[\d.]+s rx_age=[\d.]+s$')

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
                    if worker.call_id in worker.draining:
                        await worker.draining[worker.call_id][1]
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
                    self.assertEqual(len(pcm), 8 * 160 * 4)
                    if worker.speech.task:
                        await asyncio.wait_for(worker.speech.task, 1)
                    self.assertEqual(worker.speech.next(), 'TEXT ' + b'Hallo Mira'.hex())
                finally:
                    self.assertEqual(await worker.hangup(), 'ENDED')

    async def test_hangup_returns_without_waiting_for_pending_recognition(self):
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
            pending = worker.speech.task
        finally:
            self.assertEqual(await asyncio.wait_for(worker.hangup(), 1), 'ENDED')
        self.assertFalse(pending.done())
        self.assertEqual('EMPTY', worker.next_transcript(worker.call_id))
        connector.gdo_disconnect = AsyncMock()
        await worker.stop()
        self.assertTrue(pending.cancelled())

    async def test_hangup_preserves_last_words_without_opening_a_turn(self):
        call = FakeCall()
        connector = SimpleNamespace(_account=Mock(make_call=Mock(return_value=call)),
                                    is_connected=lambda: True)
        backend = SimpleNamespace(transcribe=AsyncMock(return_value='Bis gleich'))
        worker = OutboundWorker(connector, backend)
        await worker.dial('0000000')
        await asyncio.wait_for(call.answered.wait(), 1)
        for _ in range(8):
            call._rtp_session._output_queues['audio_record'].put_nowait(struct.pack('<h', 1500) * 160)
        self.assertEqual('ENDED', await worker.hangup())
        await asyncio.wait_for(worker.draining[worker.call_id][1], 1)
        self.assertEqual('TAIL ' + 'Bis gleich'.encode().hex(), worker.next_transcript(worker.call_id))
        self.assertEqual('NO_CALL', worker.next_transcript(worker.call_id))
        self.assertEqual('NO_CALL', await worker.speak(worker.call_id, b'Hi'.hex()))

    async def test_queuing_speech_does_not_block_control_requests(self):
        worker = OutboundWorker(None)
        worker.state = 'ANSWERED'
        worker.call_id = 'e' * 32
        worker.call = Mock()
        started = asyncio.Event()
        async def synthesize(*_):
            started.set()
            await asyncio.Future()
        worker.synthesize = synthesize
        self.assertEqual('QUEUED', await asyncio.wait_for(worker.speak(worker.call_id, b'Hi'.hex()), 1))
        try:
            await asyncio.wait_for(started.wait(), 1)
            self.assertEqual('EMPTY', worker.next_transcript(worker.call_id))
        finally:
            playback = worker.playback
            worker.stop_monitor()
            await asyncio.gather(playback, return_exceptions=True)

    async def test_sentences_synthesize_in_order_without_waiting_for_full_reply(self):
        worker = OutboundWorker(None)
        worker.state = 'ANSWERED'
        worker.call_id = 'e' * 32
        worker.call = Mock()
        first_started = asyncio.Event()
        first_done = asyncio.Event()
        spoken = []

        async def synthesize(_call, text, _end):
            spoken.append(text)
            if text == 'First.':
                first_started.set()
                await first_done.wait()
            return 'QUEUED'

        worker.synthesize = synthesize
        try:
            self.assertEqual('QUEUED', await worker.speak(worker.call_id, b'First.'.hex()))
            await asyncio.wait_for(first_started.wait(), 1)
            self.assertEqual(['First.'], spoken)
            self.assertEqual('NO_CALL', await worker.speak('f' * 32, b'Wrong call.'.hex()))
            self.assertEqual('QUEUED', await worker.speak(worker.call_id, b'Second.'.hex()))
            self.assertEqual(['First.'], spoken)
            first_done.set()
            await asyncio.wait_for(worker.playback, 1)
            self.assertEqual(['First.', 'Second.'], spoken)
        finally:
            playback = worker.playback
            worker.stop_monitor()
            if playback:
                await asyncio.gather(playback, return_exceptions=True)

    async def test_pending_sentences_are_bounded_and_discarded_on_hangup(self):
        worker = OutboundWorker(None)
        worker.state = 'ANSWERED'
        worker.call_id = 'e' * 32
        worker.call = Mock()
        worker.synthesize = AsyncMock()
        for _ in range(worker.MAX_PENDING_SPEECH - 1):
            self.assertEqual('QUEUED', await worker.speak(worker.call_id, b'Later.'.hex()))
        self.assertEqual('BUSY', await worker.speak(worker.call_id, b'Overflow.'.hex()))
        playback = worker.playback
        worker.stop_monitor()
        await asyncio.gather(playback, return_exceptions=True)
        self.assertFalse(worker.pending_speech)
        worker.synthesize.assert_not_awaited()
