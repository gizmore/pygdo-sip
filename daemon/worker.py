"""Isolated PySIP transport controlled through the local SIP daemon."""

import argparse
import asyncio
from collections import deque
import json
import os
from pathlib import Path
import queue
import struct
import sys
import tempfile
import time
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
    async def put(self, frame):
        # PySIP awaits put(None) during teardown, after the reader may
        # already have stopped. Keep the same drop-oldest contract here.
        self.put_nowait(frame)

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


class TimedRtpSocket:
    """Delegate socket I/O; retain only the times of successful datagrams."""
    def __init__(self, sock):
        self.sock = sock
        self.tx = self.rx = None

    def __getattr__(self, name):
        return getattr(self.sock, name)

    def sendto(self, *args):
        size = self.sock.sendto(*args)
        if size:
            self.tx = time.monotonic()
        return size

    def recv(self, *args):
        data = self.sock.recv(*args)
        if data:
            self.rx = time.monotonic()
        return data

    def summary(self):
        now = time.monotonic()
        def age(stamp):
            return 'unseen' if stamp is None else f'{max(0, now - stamp):.3f}s'
        return f'rtp tx_age={age(self.tx)} rx_age={age(self.rx)}'


async def trace_rtp(call, mark):
    # PySIP has no outgoing packet callback. Wrap only this call's socket
    # once it exists; never log on the RTP threads or alter socket options.
    for _ in range(100):
        rtp = getattr(call, '_rtp_session', None)
        sock = getattr(rtp, '_RTPClient__rtp_socket', None)
        if sock is not None:
            break
        await asyncio.sleep(.02)
    else:
        mark('rtp instrumentation unavailable')
        return
    timed = TimedRtpSocket(sock)
    rtp._RTPClient__rtp_socket = timed
    try:
        while True:
            await asyncio.sleep(10)
            mark(timed.summary())
    finally:
        mark(timed.summary())
        if getattr(rtp, '_RTPClient__rtp_socket', None) is timed:
            rtp._RTPClient__rtp_socket = sock


def release_after_playback(call, stream):
    def finished(_future):
        rtp = getattr(call, '_rtp_session', None)
        if rtp is not None and rtp.get_audio_stream() is stream:
            rtp.set_audio_stream(None)

    stream.stream_done_future.add_done_callback(finished)


class PiperStream:
    """Single-consumer PySIP stream; PCM frames are 20 ms at 8 kHz."""
    def __init__(self):
        self.stream_id = uuid4().hex
        self.input_q = queue.Queue()
        self.stream_done_future = asyncio.get_running_loop().create_future()

    def stream_done(self):
        if not self.stream_done_future.done():
            self.stream_done_future.set_result(None)

    async def wait_finished(self):
        await self.stream_done_future


async def queue_piper_pcm(reader, rate, call, current):
    import audioop
    stream = PiperStream()
    attached = False
    state = None
    tail = b''
    pending = bytearray()
    try:
        while chunk := await reader.read(4096):
            if not current():
                return 'NO_CALL'
            raw = tail + chunk
            even = len(raw) & ~1
            tail = raw[even:]
            pcm, state = audioop.ratecv(raw[:even], 2, 1, rate, 8000, state)
            pending.extend(pcm)
            while len(pending) >= 320:
                stream.input_q.put_nowait(bytes(pending[:320]))
                del pending[:320]
            if not attached and not stream.input_q.empty():
                release_after_playback(call, stream)
                await call.call_handler.audio_queue.put(('audio', stream))
                attached = True
        if not current():
            return 'NO_CALL'
        if tail or not attached:
            return 'FAILED'
        if pending:
            stream.input_q.put_nowait(bytes(pending).ljust(320, b'\0'))
        return 'QUEUED'
    finally:
        stream.input_q.put_nowait(None)


class OutboundWorker:
    def __init__(self, connector, qwen=None, trace=lambda event: None):
        self.connector = connector
        self.trace = trace
        self.qwen = qwen
        self.call = None
        self.call_id = None
        self.task = None
        self.monitor = None
        self.rtp_trace = None
        self.speech = None
        self.turns = None
        self.state = 'IDLE'

    def active(self):
        return self.state in ('DIALING', 'RINGING', 'ANSWERED') or bool(self.task and not self.task.done())

    async def listen(self):
        if self.connector.is_connected() or await self.connector.gdo_connect():
            return 'LISTENING'
        return 'UNAVAILABLE'

    async def incoming(self, call):
        if self.active():
            await call.busy()
            return
        self.bind_call(call, incoming=True)

    async def accept(self, token):
        if self.state != 'RINGING' or token != self.call_id:
            return 'NO_CALL'
        await self.call.accept()
        return 'OK'

    async def dial(self, number):
        if self.active():
            return 'BUSY'
        if await self.listen() != 'LISTENING':
            return 'UNAVAILABLE'
        if self.active():  # An INVITE may have arrived during registration.
            return 'BUSY'
        call = self.connector._account.make_call(number)
        self.bind_call(call, incoming=False)
        return 'DIALING'

    def bind_call(self, call, *, incoming):
        self.call = call
        self.call_id = uuid4().hex
        self.state = 'RINGING' if incoming else 'DIALING'
        self.task = None
        self.speech = None
        started = time.monotonic()

        def mark(event):
            self.trace(f'SIP trace +{time.monotonic() - started:.3f}s {event}')

        call._pygdo_trace = mark
        mark('incoming.ring' if incoming else 'dial.start')
        if self.qwen:
            from gdo.sip.connector.SIP import SpeechTurn
            self.speech = CallSpeech(self.qwen)
            self.turns = SpeechTurn(self.speech.transcribe, max_pending=1)

        async def state_changed(state):
            if self.call is not call or self.state in ('ENDED', 'FAILED', 'BUSY'):
                return
            name = getattr(state, 'name', None)
            if name in ('DIALING', 'RINGING', 'ANSWERED', 'ENDED', 'FAILED', 'BUSY'):
                mark('state.' + name)
            if name in ('ENDED', 'FAILED', 'BUSY'):
                self.state = name
                self.stop_monitor()
            elif name == 'ANSWERED':
                self.state = 'ANSWERED'
                if self.rtp_trace is None:
                    self.rtp_trace = asyncio.create_task(trace_rtp(call, mark))
                if self.turns is not None and self.monitor is None:
                    self.monitor = asyncio.create_task(monitor_rtp(call, self.turns))

        async def ended(_reason):
            mark('hangup.callback')
            if self.call is call and self.state not in ('FAILED', 'BUSY'):
                self.stop_monitor()
                self.state = 'ENDED'

        def finished(task):
            if task.cancelled():
                mark('call_task.cancelled')
                return
            error = task.exception()
            mark('call_task.error' if error else 'call_task.returned')
            if self.call is call and self.state in ('DIALING', 'ANSWERED'):
                self.stop_monitor()
                self.state = 'FAILED' if error or self.state == 'DIALING' else 'ENDED'

        call.on_call_state_changed(state_changed)
        call.on_call_hanged_up(ended)
        if not incoming:
            self.task = asyncio.create_task(call.start())
            self.task.add_done_callback(finished)

    def stop_monitor(self):
        if self.rtp_trace is not None:
            self.rtp_trace.cancel()
            self.rtp_trace = None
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
        binary = os.environ.get('MIRA_SIP_PIPER') or str(Path.home() / 'data/piper-venv/bin/piper')
        model = os.environ.get('MIRA_SIP_PIPER_MODEL') or str(
            Path.home() / 'data/piper-voices/de_DE-kerstin-medium.onnx')
        rate = json.loads(Path(model + '.json').read_text())['audio']['sample_rate']
        proc = await asyncio.create_subprocess_exec(
            binary, '--model', model, '--output-raw', stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
        try:
            async with asyncio.timeout(8):
                proc.stdin.write(text.encode() + b'\n')
                proc.stdin.close()
                result = await queue_piper_pcm(proc.stdout, rate, call,
                    lambda: self.call is call and self.state == 'ANSWERED')
                if result != 'QUEUED':
                    return result
                return result if await proc.wait() == 0 else 'FAILED'
        except TimeoutError:
            return 'FAILED'
        finally:
            if proc.returncode is None:
                proc.kill()
                await proc.stdout.read()
                await proc.wait()

    def next_transcript(self, token):
        if self.state != 'ANSWERED' or token != self.call_id:
            return 'NO_CALL'
        return self.speech.next() if self.speech else 'EMPTY'

    async def hangup(self):
        if not self.active():
            return self.state
        if self.state == 'RINGING':
            await self.call.reject()
        else:
            await self.call.stop()
        self.stop_monitor()
        if self.task and not self.task.done():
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
    from gdo.base.Logger import Logger
    from gdo.sip.connector.SIP import SIP

    class WorkerConnector(SIP):
        def secrets_path(self):
            return secrets

        async def gdo_incoming_call(self, call):
            await worker.incoming(call)

    qwen = None
    if qwen_language:
        from gdo.audio.qwen_socket import shared_qwen_backend
        try:
            qwen = shared_qwen_backend(qwen_language)
        except (RuntimeError, ValueError):
            print('ASR_UNAVAILABLE', file=output, flush=True)
            return
    worker = OutboundWorker(WorkerConnector(), qwen=qwen, trace=Logger.debug)
    while request := await asyncio.to_thread(sys.stdin.readline, 2112):
        request = request.rstrip('\n')
        try:
            if request == 'STATUS':
                response = worker.state
            elif request == 'LISTEN':
                response = await worker.listen()
            elif request == 'INCOMING':
                response = ('CALL ' + worker.call_id) if worker.state == 'RINGING' else 'NO_CALL'
            elif request.startswith('ACCEPT '):
                response = await worker.accept(request[7:])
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
                worker.trace('SIP trace control.HANGUP')
                response = await worker.hangup()
            elif request == 'STOP':
                worker.trace('SIP trace control.STOP')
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
    worker.trace('SIP trace control.eof')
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
