import struct
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock

from gdo.sip.daemon.streaming import CallSpeech


def decode(event):
    kind, _, payload = event.partition(' ')
    return kind, bytes.fromhex(payload).decode()


class StreamingCallTest(IsolatedAsyncioTestCase):
    async def test_rolling_decodes_publish_stable_sentence_before_pause(self):
        backend = SimpleNamespace(transcribe=AsyncMock(side_effect=[
            'Erster Satz.', 'Erster Satz. Nächster', 'Erster Satz. Nächster Satz.',
        ]))
        speech = CallSpeech(backend)
        speech.PREVIEW = 4
        voiced = struct.pack('<h', 1500) * 160
        for _ in range(4):
            speech.feed(voiced)
        await speech.task
        self.assertEqual('EMPTY', speech.next())
        for _ in range(4):
            speech.feed(voiced)
        await speech.task
        self.assertEqual(('PART', 'Erster Satz.'), decode(speech.next()))
        speech.feed(voiced)
        for _ in range(speech.PAUSE):
            speech.feed(bytes(320))
        await speech.task
        self.assertEqual(('TEXT', 'Nächster Satz.'), decode(speech.next()))
        self.assertEqual([4 * 640, 8 * 640, 9 * 640],
                         [len(call.args[0].data) for call in backend.transcribe.await_args_list])

    def test_long_stable_text_flushes_after_32_words(self):
        speech = CallSpeech(None)
        words = ['wort' + str(i) for i in range(33)]
        speech.publish('preview', words)
        speech.publish('preview', words)
        self.assertEqual(('PART', ' '.join(words[:32])), decode(speech.next()))
        speech.publish('final', words)
        self.assertEqual(('TEXT', words[-1]), decode(speech.next()))

    def test_empty_final_is_a_turn_boundary_and_never_replayed_after_hangup(self):
        speech = CallSpeech(None)
        speech.publish('preview', ['Hallo.'])
        speech.publish('preview', ['Hallo.'])
        self.assertEqual(('PART', 'Hallo.'), decode(speech.next()))
        speech.publish('final', ['Hallo.'])
        self.assertEqual('TURN', speech.next())
        speech.transcripts.append('TURN')
        self.assertEqual('EMPTY', speech.next(ended=True))
