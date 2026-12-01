"""Isolated outbound PySIP transport; no events are sent to Dog or Codex."""

import argparse
import asyncio
from collections import deque
import os
from pathlib import Path
import struct
import sys
import tempfile
from uuid import uuid4


class CallSpeech:
    def __init__(self, backend):
        self.backend = backend
        self.transcripts = deque(maxlen=4)
        self.sequence = 0

    async def transcribe(self, frames):
        from gdo.audio.pcm import PCMChunk
        from gdo.audio.stt import WhisperPCMBackend
        # Telephone PCM is mono s16le at 8 kHz. Interpolate to the 16 kHz
        # socket format without launching a resampler process per turn.
        samples = [sample for sample, in struct.iter_unpack('<h', frames)]
        if not samples:
            return
        pcm = bytearray(len(frames) * 2)
        for i, sample in enumerate(samples):
            following = samples[min(i + 1, len(samples) - 1)]
            struct.pack_into('<hh', pcm, i * 4, sample, (sample + following) // 2)
        sequence = self.sequence
        self.sequence += 1
        try:
            text = await self.backend.transcribe(PCMChunk(WhisperPCMBackend.FORMAT, sequence, bytes(pcm)))
        except (OSError, EOFError, RuntimeError, ValueError):
            self.transcripts.append('ASR_UNAVAILABLE')
            return
        if text.strip():
            utf8 = text.strip().encode()[:2048].decode('utf-8', errors='ignore').encode()
            self.transcripts.append('TEXT ' + utf8.hex())

    def next(self):
        return self.transcripts.popleft() if self.transcripts else 'EMPTY'


class LatestFrames(asyncio.Queue):
    def put_nowait(self, frame):
        if self.full():
            self.get_nowait()
            self.task_done()
        super().put_nowait(frame)


async def monitor_rtp(call, turns):
    # PySIP's frame_monitor sleeps 100 ms after each 20 ms frame. Consume
    # its decoded PCM directly instead, keeping the queue bounded.
    for _ in range(25):
        rtp = getattr(call, '_rtp_session', None)
        if rtp is not None:
            break
        await asyncio.sleep(.02)
    else:
        return
    frames = LatestFrames(maxsize=25)
    rtp._output_queues['audio_record'] = frames
    while True:
        frame = await frames.get()
        frames.task_done()
        if frame is None:
            break
        turns.feed(frame)


class OutboundWorker:
    def __init__(self, connector, qwen=None):
        self.connector = connector
        self.qwen = qwen
        self.call = None
        self.call_id = None
        self.task = None
        self.monitor = None
        self.speech = None
        self.turns = None
        self.state = 'IDLE'

    async def dial(self, number):
        if self.task and not self.task.done():
            return 'BUSY'
        if not self.connector.is_connected():
            if not await self.connector.gdo_connect():
                # Registration may have left an internal PySIP task behind.
                # The protocol loop exits after replying, discarding it.
                return 'UNAVAILABLE'
        call = self.connector._account.make_call(number)
        self.call = call
        self.call_id = uuid4().hex
        self.state = 'DIALING'
        if self.qwen:
            from gdo.sip.connector.SIP import SpeechTurn
            self.speech = CallSpeech(self.qwen)
            self.turns = SpeechTurn(self.speech.transcribe, max_pending=1)

        async def state_changed(state):
            if self.call is not call or self.state in ('ENDED', 'FAILED', 'BUSY'):
                return
            name = getattr(state, 'name', None)
            if name in ('ENDED', 'FAILED', 'BUSY'):
                self.state = name
                self.stop_monitor()
            elif name == 'ANSWERED':
                self.state = 'ANSWERED'
                if self.turns is not None and self.monitor is None:
                    self.monitor = asyncio.create_task(monitor_rtp(call, self.turns))

        async def ended(_reason):
            if self.call is call and self.state not in ('FAILED', 'BUSY'):
                self.stop_monitor()
                self.state = 'ENDED'

        def finished(task):
            if task.cancelled():
                return
            error = task.exception()
            if self.call is call and self.state in ('DIALING', 'ANSWERED'):
                self.stop_monitor()
                self.state = 'FAILED' if error or self.state == 'DIALING' else 'ENDED'

        call.on_call_state_changed(state_changed)
        call.on_call_hanged_up(ended)
        self.task = asyncio.create_task(call.start())
        self.task.add_done_callback(finished)
        return 'DIALING'

    def stop_monitor(self):
        if self.monitor is not None:
            self.monitor.cancel()
            self.monitor = None
        if self.turns is not None:
            for pending in self.turns.tasks:
                pending.cancel()
            self.turns = None

    async def speak(self, token, encoded):
        call = self.call
        if self.state != 'ANSWERED' or token != self.call_id or call is None:
            return 'NO_CALL'
        if not encoded or len(encoded) > 2048:
            return 'FAILED'
        try:
            text = bytes.fromhex(encoded).decode('utf-8')
        except ValueError:
            return 'FAILED'
        if not text.strip() or not text.isprintable():
            return 'FAILED'
        with tempfile.TemporaryDirectory(prefix='sip-voice-') as directory:
            wav = Path(directory) / 'reply.wav'
            binary = os.environ.get('MIRA_SIP_PIPER') or str(Path.home() / 'data/piper-venv/bin/piper')
            model = os.environ.get('MIRA_SIP_PIPER_MODEL') or str(
                Path.home() / 'data/piper-voices/de_DE-kerstin-medium.onnx')
            proc = await asyncio.create_subprocess_exec(
                binary, '--model', model, '--output-file', wav,
                stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL)
            try:
                await asyncio.wait_for(proc.communicate(text.encode() + b'\n'), 8)
            finally:
                if proc.returncode is None:
                    proc.kill()
                    await proc.wait()
            if proc.returncode:
                return 'FAILED'
            if self.call is not call or self.state != 'ANSWERED':
                return 'NO_CALL'
            await call.call_handler.play(str(wav))
        return 'QUEUED'

    def next_transcript(self, token):
        if self.state != 'ANSWERED' or token != self.call_id:
            return 'NO_CALL'
        return self.speech.next() if self.speech else 'EMPTY'

    async def hangup(self):
        if not self.task or self.task.done():
            return self.state
        await self.call.stop()
        self.stop_monitor()
        self.task.cancel()
        await asyncio.gather(self.task, return_exceptions=True)
        self.state = 'ENDED'
        return self.state

    async def stop(self):
        await self.hangup()
        if self.connector.is_connected():
            await self.connector.gdo_disconnect('')
        return 'OK'


async def run(secrets, output, qwen_language=None):
    from gdo.sip.connector.SIP import SIP

    class OutboundConnector(SIP):
        def secrets_path(self):
            return secrets

        async def gdo_incoming_call(self, call):
            await call.reject()

    qwen = None
    if qwen_language:
        from gdo.audio.qwen_socket import shared_qwen_backend
        try:
            qwen = shared_qwen_backend(qwen_language)
        except (RuntimeError, ValueError):
            print('ASR_UNAVAILABLE', file=output, flush=True)
            return
    worker = OutboundWorker(OutboundConnector(), qwen=qwen)
    while request := await asyncio.to_thread(sys.stdin.readline, 2112):
        request = request.rstrip('\n')
        try:
            if request == 'STATUS':
                response = worker.state
            elif request == 'CALLID':
                response = ('CALL ' + worker.call_id) if worker.state == 'ANSWERED' else 'NO_CALL'
            elif request.startswith('SPEAK '):
                try:
                    _, token, encoded = request.split(' ')
                    response = await worker.speak(token, encoded)
                except (OSError, RuntimeError, ValueError):
                    response = 'FAILED'
            elif request == 'TRANSCRIPT':
                response = worker.speech.next() if worker.speech else 'EMPTY'
            elif request.startswith('TRANSCRIPT '):
                response = worker.next_transcript(request[11:])
            elif request == 'HANGUP':
                response = await worker.hangup()
            elif request == 'STOP':
                response = await worker.stop()
            elif request.startswith(('DIAL ', 'DIALID ')):
                number = request.partition(' ')[2]
                if not (7 <= len(number) <= 32 and number.isascii() and number.isdecimal()):
                    break
                response = await worker.dial(number)
                if response == 'DIALING' and request.startswith('DIALID '):
                    response = 'CALL ' + worker.call_id
            else:
                break
        except Exception:
            # Do not log exceptions that might contain credentials or call data.
            response = 'UNAVAILABLE'
        print(response, file=output, flush=True)
        if request == 'STOP' or response == 'UNAVAILABLE':
            return
    await worker.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--live', required=True, type=Path, metavar='SECRETS_TOML')
    parser.add_argument('--qwen-language', metavar='ISO639_1')
    parser.add_argument('--auto-qwen', action='store_true',
                        help='Use the shared Qwen socket if present at worker startup.')
    args = parser.parse_args()
    # Keep third-party prints separate from the protocol, including during
    # import. The helper is deliberately silent about its SIP account.
    with os.fdopen(os.dup(1), 'w', encoding='ascii') as output:
        sys.stdout.flush()
        with open(os.devnull, 'wb') as sink:
            os.dup2(sink.fileno(), 1)
        # The connector normally gets a logger from Dog's bootstrap. Give
        # this standalone process its own private, disposable log directory.
        from gdo.base.Logger import Logger

        with tempfile.TemporaryDirectory(prefix='mira-sip-worker-') as logs:
            Logger.init(logs + os.sep)
            language = args.qwen_language
            if args.auto_qwen and not language:
                from gdo.audio.qwen_socket import shared_qwen_socket
                if shared_qwen_socket().is_socket():
                    language = 'de'
            asyncio.run(run(args.live, output, language))


if __name__ == '__main__':
    main()
