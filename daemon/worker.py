"""Isolated PySIP transport controlled through the local SIP daemon."""

import argparse
import asyncio
from collections import deque
import json
import os
from pathlib import Path
import queue
import sys
import tempfile
import time
from uuid import uuid4
from gdo.sip.daemon.streaming import CallSpeech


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
    try:
        while True:
            frame = await frames.get()
            frames.task_done()
            if frame is None:
                break
            turns.feed(frame)
    finally:
        while not frames.empty():
            frame = frames.get_nowait()
            frames.task_done()
            if frame is not None:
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


async def queue_piper_pcm(reader, rate, call, current, on_first_frame=lambda: None,
                          on_stream=lambda stream: None):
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
                on_stream(stream)
                on_first_frame()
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
    MAX_PENDING_SPEECH = 8

    def __init__(self, connector, qwen=None, trace=lambda event: None, vad_factory=None):
        self.connector = connector
        self.trace = trace
        self.qwen = qwen
        self.vad_factory = vad_factory
        self.call = None
        self.call_id = None
        self.task = None
        self.monitor = None
        self.rtp_trace = None
        self.speech = None
        self.draining = {}
        self.playback = None
        self.pending_speech = deque()
        self.audio_streams = set()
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
            self.speech = CallSpeech(self.qwen, mark, vad=self.vad_factory() if self.vad_factory else None)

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
                if self.speech is not None and self.monitor is None:
                    self.monitor = asyncio.create_task(monitor_rtp(call, self.speech))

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
        monitor, self.monitor = self.monitor, None
        if monitor is not None:
            monitor.cancel()
        if self.playback is not None:
            self.playback.cancel()
            self.playback = None
        self.pending_speech.clear()
        self.audio_streams.clear()
        speech, self.speech = self.speech, None
        if speech is not None and (monitor is not None or speech.task or speech.voice_frames or speech.transcripts):
            token = self.call_id
            async def finish():
                if monitor is not None:
                    await asyncio.gather(monitor, return_exceptions=True)
                speech.finish()
                if speech.task:
                    try:
                        await asyncio.wait_for(speech.task, 10)
                    except TimeoutError:
                        speech.mark('asr.hangup_drain_timeout')
            self.prune_draining()
            if len(self.draining) >= 4:
                self.discard_transcript(next(iter(self.draining)))
            expiry = asyncio.get_running_loop().call_later(15, self.discard_transcript, token)
            self.draining[token] = speech, asyncio.create_task(finish()), expiry

    def discard_transcript(self, token):
        if entry := self.draining.pop(token, None):
            speech, task, expiry = entry
            expiry.cancel()
            task.cancel()
            if speech.task:
                speech.task.cancel()

    def prune_draining(self):
        now = asyncio.get_running_loop().time()
        for token, (_, _, expiry) in list(self.draining.items()):
            if now >= expiry.when():
                self.discard_transcript(token)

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
        synthesizing = self.playback is not None and not self.playback.done()
        if len(self.pending_speech) + len(self.audio_streams) + synthesizing >= self.MAX_PENDING_SPEECH:
            return 'BUSY'
        speech = self.speech
        call._pygdo_trace(f'tts.queued mono={time.monotonic():.3f}')
        self.pending_speech.append((text, speech.last_voice if speech else None))
        if not synthesizing:
            self.playback = asyncio.create_task(self.play_pending(call, token))
        return 'QUEUED'

    async def play_pending(self, call, token):
        while (self.pending_speech and self.call is call and
               self.call_id == token and self.state == 'ANSWERED'):
            text, end_of_speech = self.pending_speech.popleft()
            await self.play_reply(call, text, end_of_speech)

    def track_audio(self, stream):
        self.audio_streams.add(stream)
        stream.stream_done_future.add_done_callback(lambda _: self.audio_streams.discard(stream))

    async def play_reply(self, call, text, end_of_speech):
        try:
            if await self.synthesize(call, text, end_of_speech) == 'FAILED':
                call._pygdo_trace('tts.failed')
        except (OSError, RuntimeError, ValueError):
            call._pygdo_trace('tts.failed')

    async def synthesize(self, call, text, end_of_speech):
        binary = os.environ.get('MIRA_SIP_PIPER') or str(Path.home() / 'data/piper-venv/bin/piper')
        model = os.environ.get('MIRA_SIP_PIPER_MODEL') or str(
            Path.home() / 'data/piper-voices/de_DE-kerstin-medium.onnx')
        rate = json.loads(Path(model + '.json').read_text())['audio']['sample_rate']
        started = time.monotonic()

        def first_pcm():
            now = time.monotonic()
            age = f' audio_end_age={now - end_of_speech:.3f}s' if end_of_speech is not None else ''
            call._pygdo_trace(f'tts.first_pcm{age} piper_s={now - started:.3f} mono={now:.3f}')

        proc = await asyncio.create_subprocess_exec(
            binary, '--model', model, '--output-raw', stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
        try:
            async with asyncio.timeout(8):
                proc.stdin.write(text.encode() + b'\n')
                proc.stdin.close()
                result = await queue_piper_pcm(proc.stdout, rate, call,
                    lambda: self.call is call and self.state == 'ANSWERED',
                    first_pcm, self.track_audio)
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
        self.prune_draining()
        if self.state == 'ANSWERED' and token == self.call_id:
            return self.speech.next() if self.speech else 'EMPTY'
        if token in self.draining:
            speech, task, _ = self.draining[token]
            reply = speech.next(ended=True)
            if reply != 'EMPTY' or not task.done():
                return reply
            self.discard_transcript(token)
        return 'NO_CALL'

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
        drains = [task for _, task, _ in self.draining.values()]
        drains += [speech.task for speech, _, _ in self.draining.values() if speech.task]
        for token in list(self.draining):
            self.discard_transcript(token)
        await asyncio.gather(*drains, return_exceptions=True)
        if self.connector.is_connected():
            await self.connector.gdo_disconnect('')
        return 'OK'


def sip_qwen_socket():
    from gdo.audio.qwen_socket import shared_qwen_socket

    if path := os.environ.get('MIRA_SIP_QWEN_SOCKET'):
        return Path(path).expanduser()
    dedicated = Path.home() / '.local/run/mira-qwen-sip/stt.sock'
    return dedicated if dedicated.is_socket() else shared_qwen_socket()


async def run(secrets, output, qwen_language=None, qwen_socket=None):
    from gdo.base.Logger import Logger
    from gdo.sip.connector.SIP import SIP

    class WorkerConnector(SIP):
        def secrets_path(self):
            return secrets

        async def gdo_incoming_call(self, call):
            await worker.incoming(call)

    qwen = None
    if qwen_language:
        from gdo.audio.qwen_socket import QwenSocketBackend
        try:
            path = qwen_socket if qwen_socket is not None else sip_qwen_socket()
            if not path.is_socket():
                raise RuntimeError('SIP Qwen daemon socket is missing.')
            qwen = QwenSocketBackend(path, qwen_language)
            Logger.debug('SIP ASR using ' + (
                'dedicated Qwen socket.' if path == Path.home() / '.local/run/mira-qwen-sip/stt.sock'
                else 'configured or shared Qwen socket.'))
        except (RuntimeError, ValueError):
            print('ASR_UNAVAILABLE', file=output, flush=True)
            return
    vad_factory = None
    if qwen and (vad_model := os.environ.get('MIRA_SIP_SILERO_MODEL')):
        try:
            from gdo.stt.vad import silero_factory
            vad_factory = silero_factory(vad_model)
        except Exception:
            Logger.warning('SIP Silero VAD could not load; using the existing level detector.')
    worker = OutboundWorker(WorkerConnector(), qwen=qwen, trace=Logger.debug,
                            vad_factory=vad_factory)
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
                        help='Use the dedicated or shared Qwen socket at worker startup.')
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
            stt_socket = sip_qwen_socket() if language or args.auto_qwen else None
            if args.auto_qwen and not language and stt_socket.is_socket():
                language = 'de'
            asyncio.run(run(args.live, output, language, stt_socket))


if __name__ == '__main__':
    main()
