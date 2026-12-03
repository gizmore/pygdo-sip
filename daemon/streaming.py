"""Continuous call capture with rolling inference for the batch-only ASR socket."""
import asyncio
from collections import deque
import re
import struct
import time

from gdo.audio.pcm import PCMChunk
from gdo.audio.stt import WhisperPCMBackend


def merge_words(prefix, words):
    def key(word):
        return word.casefold().strip(".,!?;:…")

    for size in range(min(12, len(prefix), len(words)), 0, -1):
        if [key(w) for w in prefix[-size:]] == [key(w) for w in words[:size]]:
            return prefix + words[size:]
    return prefix + words


class CallSpeech:
    # 20 ms frames, 8 kHz mono s16le. Decode at most one snapshot at a time.
    FRAME = 320
    PAUSE = 12
    PREVIEW = 60
    WINDOW = 400
    OVERLAP = 25
    MAX_JOBS = 8
    MAX_MESSAGES = 64

    def __init__(self, backend, mark=lambda event: None, vad=None):
        self.backend = backend
        self.mark = mark
        self.vad = vad
        self.transcripts = deque(maxlen=self.MAX_MESSAGES)
        self.jobs = deque()
        self.task = None
        self.preroll = deque(maxlen=6)
        self.frames = bytearray()
        self.silence = self.voice_frames = self.sequence = 0
        self.noise_floor = 0
        self.last_preview = 0
        self.last_voice = None
        self.closed = False
        self.prefix = []
        self.previous = []
        self.committed = []
        self.preview = None
        self.sent_context = False

    def feed(self, frame):
        if self.closed or not isinstance(frame, bytes) or len(frame) != self.FRAME:
            return
        level = max(abs(value) for value, in struct.iter_unpack('<h', frame))
        loud = level >= max(120, self.noise_floor + 100)
        if self.vad is not None:
            try:
                loud = self.vad(frame)
            except Exception:
                # Optional detector failures must not break the call.
                self.mark('vad.failed_using_level')
                self.vad = None
        if not self.frames:
            if not loud:
                self.noise_floor = .95 * self.noise_floor + .05 * level
                self.preroll.append(frame)
                return
            self.frames.extend(b''.join(self.preroll))
            self.preroll.clear()
        self.frames.extend(frame)
        self.silence = 0 if loud else self.silence + 1
        if loud:
            self.voice_frames += 1
            self.last_voice = time.monotonic()
        recorded = len(self.frames) // self.FRAME
        if self.silence >= self.PAUSE:
            if self.voice_frames >= 3:
                self.mark(f'turn.pause audio_end_age={time.monotonic() - self.last_voice:.3f}s')
                self.submit('final')
            self.reset_capture()
        elif recorded >= self.WINDOW:
            self.submit('checkpoint')
            del self.frames[:-self.OVERLAP * self.FRAME]
            self.last_preview = 0
        elif recorded - self.last_preview >= self.PREVIEW and not self.jobs and not self.task:
            self.last_preview = recorded
            self.submit('preview')

    def reset_capture(self):
        self.frames.clear()
        self.preroll.clear()
        self.silence = self.voice_frames = self.last_preview = 0

    def submit(self, kind):
        # A saturated or broken recognizer must not hold unlimited private audio.
        if len(self.jobs) >= self.MAX_JOBS:
            self.jobs.clear()
            self.jobs.append(('reset', b''))
            self.mark('asr.backlog_overflow')
        # Keep a little trailing quiet but do not re-decode a preview merely
        # because more silence arrived before turn detection.
        end = len(self.frames) - self.silence * self.FRAME
        self.jobs.append((kind, bytes(self.frames[:end])))
        if self.task is None:
            self.task = asyncio.create_task(self.drain())

    def finish(self):
        if self.closed:
            return
        self.closed = True
        if self.voice_frames:
            self.submit('tail')
        self.reset_capture()

    def next(self, ended=False):
        while self.transcripts:
            reply = self.transcripts.popleft()
            if ended:
                if reply == 'TURN':
                    continue
                if reply.startswith(('TEXT ', 'PART ')):
                    return 'TAIL ' + reply[5:]
            return reply
        return 'EMPTY'

    async def recognize(self, audio):
        samples = [value for value, in struct.iter_unpack('<h', audio)]
        if not samples:
            return []
        pcm = bytearray(len(audio) * 2)
        for i, sample in enumerate(samples):
            following = samples[min(i + 1, len(samples) - 1)]
            struct.pack_into('<hh', pcm, i * 4, sample, (sample + following) // 2)
        sequence = self.sequence
        self.sequence += 1
        async with asyncio.timeout(8):
            result = await self.backend.transcribe(PCMChunk(WhisperPCMBackend.FORMAT, sequence, bytes(pcm)))
        return result.split()

    def reset_decode(self):
        self.prefix = []
        self.previous = []
        self.committed = []
        self.preview = None
        self.sent_context = False

    def emit(self, kind, words):
        # Bound each IPC line without cutting away transcript text.
        text = ' '.join(words)
        while text:
            part = text.encode()[:1900].decode('utf-8', errors='ignore')
            text = text[len(part):]
            self.transcripts.append((kind if not text or kind != 'TEXT' else 'PART')
                                    + ' ' + part.encode().hex())

    def publish(self, kind, words):
        merged = merge_words(self.prefix, words)
        matching = 0
        for prev, current in zip(self.previous, merged):
            if prev != current:
                break
            matching += 1
        self.previous = merged
        # Already-delivered words are immutable. If the decoder revises them,
        # wait for either a consistent hypothesis or the end of the turn.
        consistent = merged[:len(self.committed)] == self.committed
        if kind in ('final', 'tail'):
            fresh = merged[len(self.committed):] if consistent else merged
            if fresh:
                self.emit('TAIL' if self.closed or kind == 'tail' else 'TEXT', fresh)
            elif self.sent_context and not self.closed:
                self.transcripts.append('TURN')
            self.reset_decode()
            return
        if consistent:
            start = len(self.committed)
            stop = start
            for i, word in enumerate(merged[start:matching], start + 1):
                if i - stop >= 32 or re.search(r'[.!?…]["”’)]*$', word):
                    stop = i
            if stop > start:
                self.emit('TAIL' if self.closed else 'PART', merged[start:stop])
                self.committed = merged[:stop]
                self.sent_context = True
        if kind == 'checkpoint':
            self.prefix = merged
            # Keep enough words to reconcile the overlapping next window.
            trim = min(len(self.committed), max(0, len(merged) - 12))
            self.prefix = self.prefix[trim:]
            self.committed = self.committed[trim:]
            self.previous = self.prefix
            self.preview = None

    async def drain(self):
        try:
            while self.jobs:
                kind, audio = self.jobs.popleft()
                if kind == 'reset':
                    self.reset_decode()
                    self.transcripts.append('ASR_UNAVAILABLE')
                    continue
                try:
                    started = time.monotonic()
                    cached = self.preview is not None and self.preview[0] == audio
                    words = self.preview[1] if cached else await self.recognize(audio)
                except (OSError, EOFError, RuntimeError, ValueError):
                    self.transcripts.append('ASR_UNAVAILABLE')
                    if kind in ('final', 'tail'):
                        self.reset_decode()
                    continue
                if kind == 'preview':
                    self.preview = (audio, words)
                self.publish(kind, words)
                if kind in ('final', 'tail'):
                    self.mark(f'asr.ready kind={kind} decode_s={time.monotonic() - started:.3f}'
                              f' cached={int(cached)} mono={time.monotonic():.3f}')
        finally:
            self.task = None
