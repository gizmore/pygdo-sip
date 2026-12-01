import asyncio
from types import SimpleNamespace
import unittest

from gdo.sip.daemon.worker import queue_piper_pcm


class PiperStreamTest(unittest.IsolatedAsyncioTestCase):
    async def test_first_frame_precedes_eof_and_tail_is_padded(self):
        reader = asyncio.StreamReader()
        queue = asyncio.Queue()
        call = SimpleNamespace(call_handler=SimpleNamespace(audio_queue=queue))
        task = asyncio.create_task(queue_piper_pcm(reader, 8000, call, lambda: True))
        reader.feed_data(b'x' * 321)
        kind, stream = await asyncio.wait_for(queue.get(), 1)
        self.assertEqual(('audio', b'x' * 320), (kind, stream.input_q.get_nowait()))
        self.assertFalse(task.done())
        reader.feed_data(b'y')
        reader.feed_eof()
        self.assertEqual(await task, 'QUEUED')
        self.assertEqual(stream.input_q.get_nowait(), b'xy' + bytes(318))
        self.assertIsNone(stream.input_q.get_nowait())

    async def test_ended_call_gets_no_stream(self):
        reader = asyncio.StreamReader()
        reader.feed_data(bytes(640))
        self.assertEqual(await queue_piper_pcm(reader, 16000, None, lambda: False), 'NO_CALL')
