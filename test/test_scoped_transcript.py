from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock
import asyncio

from gdo.sip.connector.daemon import SIP
from gdo.sip.daemon.worker import OutboundWorker, CallSpeech


class ScopedTranscriptTest(IsolatedAsyncioTestCase):
    async def test_answer_starts_bridge_and_reply_targets_original_call(self):
        sip = SIP()
        token = 'c' * 32
        user = SimpleNamespace(get_id=lambda: 1)
        channel = SimpleNamespace(get_id=lambda: 17, on_user_joined=AsyncMock(),
                                  on_user_left=AsyncMock())
        sip._server = Mock(get_or_create_channel=Mock(return_value=channel),
                           on_user_joined=AsyncMock(), on_user_quit=AsyncMock())
        sip._connected = True
        history = []
        readings = iter(['TEXT 48616c6c6f', 'NO_CALL'])
        states = iter(['DIALING', 'ANSWERED'])
        identities = iter(['NO_CALL', 'CALL ' + token])

        async def ipc(command, timeout):
            history.append(command)
            if command == 'STATUS':
                return next(states)
            if command == 'CALLID':
                return next(identities)
            if command == 'DIALID 0000000':
                return 'CALL ' + token
            if command == 'TRANSCRIPT ' + token:
                return next(readings)
            if command == f'SPEAK {token} 4869':
                return 'QUEUED'
            self.fail(command)

        async def agent(session, event):
            if event.endswith('\nHallo'):
                await sip.gdo_send_to_channel(SimpleNamespace(_env_channel=channel, _result='Hi'))

        sip.request = ipc
        sip.emit = AsyncMock(side_effect=agent)
        session = await sip.gdo_call_number('0000000', user)
        await asyncio.wait_for(session.task, 2)
        self.assertEqual(sip.emit.await_count, 2)
        self.assertEqual(history[:5], ['DIALID 0000000', 'STATUS', 'CALLID', 'STATUS', 'CALLID'])
        self.assertIn(f'SPEAK {token} 4869', history)
        self.assertFalse(sip._calls)
        channel.on_user_left.assert_awaited_once_with(user)

    async def test_old_channel_cannot_consume_new_calls_turn(self):
        worker = OutboundWorker(None)
        worker.state = 'ANSWERED'
        worker.call_id = 'a' * 32
        worker.speech = CallSpeech(None)
        worker.speech.transcripts.append('TEXT ' + 'Hallo Mira'.encode().hex())
        connector = SIP()
        connector.emit = AsyncMock()
        connector.request = AsyncMock(side_effect=lambda cmd, _: worker.next_transcript(
            cmd.removeprefix('TRANSCRIPT ')))
        session = SimpleNamespace(call_id='b' * 32, channel=SimpleNamespace(get_id=lambda: 17),
                                  transcript_sequence=0)
        self.assertEqual(await connector.forward_transcript(session), 'NO_CALL')
        connector.emit.assert_not_awaited()
        session.call_id = worker.call_id
        self.assertEqual(await connector.forward_transcript(session), 'FORWARDED')
        connector.emit.assert_awaited_once_with(session,
            f'$chatstream 17 --lang=de --call={worker.call_id} --seq=0 --status=final\nHallo Mira')
        self.assertEqual(await connector.forward_transcript(session), 'EMPTY')
