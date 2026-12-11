"""Dog-side control client. Only the detached SIP worker registers with the PBX."""
import asyncio
import fcntl
import os
import re
from pathlib import Path
import stat
import sys
import time

from redis.exceptions import RedisError

from gdo.base.Logger import Logger
from gdo.core.GDO_User import GDO_User
from gdo.core.GDT_UserType import GDT_UserType
from gdo.audio.stt_services import probe_services
from gdo.sip.CallSme import CallSme
from gdo.sip.connector.SIP import SIP as Transport, SIPCall, chatstream_begin, phone_dialstring, phone_username


class SIP(Transport):
    def __init__(self):
        super().__init__()
        self.socket = Path(os.environ.get('MIRA_SIP_SOCKET') or
                           Path.home() / '.local/run/mira-sip/sip.sock')
        self.child = None
        self.incoming_task = None
        self.restart_helper_on_start = os.environ.get('MIRA_SIP_RESTART_ON_DOG_START') == '1'

    async def request(self, command, timeout):
        async with asyncio.timeout(timeout):
            reader, writer = await asyncio.open_unix_connection(self.socket)
            try:
                writer.write(command.encode('ascii') + b'\n')
                await writer.drain()
                return (await reader.readline()).decode('ascii').strip()
            finally:
                writer.close()

    async def forward_transcript(self, session):
        """Forward a private transcript update, pinned to this call token."""
        from gdo.audio.whisper import render_chatstream
        token = session.call_id
        if not re.fullmatch(r'[0-9a-f]{32}', token):
            raise ValueError('Invalid call token.')
        reply = await self.request('TRANSCRIPT ' + token, 3)
        if reply in {'EMPTY', 'NO_CALL', 'ASR_UNAVAILABLE'}:
            return reply
        kind, _, payload = reply.partition(' ')
        statuses = {'PART': 'partial', 'TEXT': 'final', 'TURN': 'final', 'TAIL': 'ended'}
        if kind not in statuses or (kind != 'TURN' and not payload):
            raise RuntimeError('Unexpected SIP transcript reply.')
        text = ' '.join(bytes.fromhex(payload).decode().split())
        if not text and kind != 'TURN':
            return 'EMPTY'
        event = render_chatstream(int(session.channel.get_id()), token,
                                  session.transcript_sequence, 'de', text)
        if kind in ('PART', 'TAIL'):
            header, _, body = event.partition('\n')
            header = header.removesuffix('--status=final')
            event = f'{header}--status={statuses[kind]} --reply=0\n{body}'
        elif kind in ('TURN', 'TEXT'):
            event = event.replace('\n', ' --reply-style=sentences\n', 1)
        session.transcript_sequence += 1
        if kind in ('TURN', 'TEXT'):
            Logger.debug(f'SIP latency transcript.forward channel={session.channel.get_id()}'
                         f' seq={session.transcript_sequence - 1} mono={time.monotonic():.3f}')
        await self.emit(session, event)
        return 'FORWARDED'

    async def restart_existing_helper(self):
        """Stop the previous helper once, without killing a process or unlinking its socket."""
        try:
            await self.request('STOP', 15)
        except (FileNotFoundError, ConnectionRefusedError):
            # A refused connection is handled by the regular startup probe.
            return
        async with asyncio.timeout(2):
            while self.socket.exists():
                await asyncio.sleep(.025)

    async def probe_helper(self):
        """Return the listener's status, or None when a new helper may bind."""
        try:
            return await self.request('STATUS', 2)
        except FileNotFoundError:
            return None
        except ConnectionRefusedError:
            pass

        # Serialize stale-socket recovery across connector processes. This is
        # inside the verified private runtime directory.
        lock_path = self.socket.with_name(self.socket.name + '.recovery.lock')
        fd = os.open(lock_path, os.O_CREAT | os.O_RDWR | os.O_CLOEXEC | os.O_NOFOLLOW, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            try:
                before = self.socket.lstat()
            except FileNotFoundError:
                return None
            if not stat.S_ISSOCK(before.st_mode) or before.st_uid != os.getuid():
                raise PermissionError('refusing to move an unexpected SIP socket path')
            try:
                return await self.request('STATUS', 2)
            except FileNotFoundError:
                return None
            except ConnectionRefusedError:
                pass
            try:
                after = self.socket.lstat()
            except FileNotFoundError:
                return None
            if (before.st_dev, before.st_ino) != (after.st_dev, after.st_ino):
                raise RuntimeError('SIP socket changed during startup')
            archive = self.socket.with_name(f'{self.socket.name}.stale-{time.time_ns()}')
            self.socket.rename(archive)
            Logger.warning('Archived a stale SIP socket after two refused connections.')
            return None
        finally:
            os.close(fd)

    async def gdo_connect(self):
        directory = self.socket.parent
        base = Path(__file__).resolve().parents[1]
        try:
            directory.mkdir(mode=0o700, parents=True, exist_ok=True)
            info = directory.lstat()
            if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid()
                    or stat.S_IMODE(info.st_mode) != 0o700):
                raise PermissionError('unsafe runtime directory')
            if self.restart_helper_on_start:
                await self.restart_existing_helper()
                self.restart_helper_on_start = False
            state = await self.probe_helper()
            if state is None:
                # The helper binds exclusively and never replaces an existing path.
                binary = base / 'daemon/target/release/mira-sipd'
                env = os.environ.copy()
                from gdo.audio.module_audio import module_audio
                audio = module_audio.instance()
                for setting, key in [('audio_piper_binary', 'MIRA_SIP_PIPER'),
                                     ('audio_piper_model_de', 'MIRA_SIP_PIPER_MODEL')]:
                    if value := audio.get_config_val(setting):
                        env.setdefault(key, value)
                env['PYTHONPATH'] = os.pathsep.join(filter(None, (
                    str(base.parents[1]), env.get('PYTHONPATH'))))
                self.child = await asyncio.create_subprocess_exec(
                    binary, 'serve', self.socket, sys.executable, base / 'daemon/worker.py',
                    '--live', self.secrets_path(), '--auto-qwen',
                    env=env, start_new_session=True, stdin=asyncio.subprocess.DEVNULL,
                    stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
                async with asyncio.timeout(2):
                    while True:
                        try:
                            state = await self.request('STATUS', 1)
                            break
                        except FileNotFoundError:
                            if self.child.returncode is not None:
                                raise RuntimeError('daemon exited before startup')
                            await asyncio.sleep(.025)
            self._connected = state in {'IDLE', 'DIALING', 'RINGING', 'ANSWERED', 'ENDED', 'FAILED', 'BUSY'}
            if self._connected and (self.incoming_task is None or self.incoming_task.done()):
                states, available = await probe_services()
                summary = ', '.join(f'{name}={state}' for name, state in states.items())
                if available:
                    Logger.message(f'SIP transcription startup: {summary}.')
                else:
                    Logger.warning(f'SIP transcription startup: {summary}. Voice output only until STT is ready.')
                self.incoming_task = asyncio.create_task(self.listen_incoming())
        except (OSError, RuntimeError, UnicodeError) as error:
            self._connected = False
            Logger.warning(f'SIP daemon unavailable: {type(error).__name__}.')
        return self._connected

    async def gdo_disconnect(self, quit_message):
        # Leave the independently running daemon and any active call alone.
        self._connected = False
        watchers = [s.task for s in self._calls.values() if s.task]
        if self.incoming_task:
            watchers.append(self.incoming_task)
            self.incoming_task = None
        for task in watchers:
            task.cancel()
        await asyncio.gather(*watchers, return_exceptions=True)

    async def listen_incoming(self):
        try:
            if await self.request('LISTEN', 15) != 'LISTENING':
                Logger.warning('SIP helper did not confirm inbound registration.')
                return
            while self._connected:
                reply = await self.request('INCOMING', 15)
                if match := re.fullmatch(r'CALL ([a-f0-9]{32})(?: ([0-9]{7,32}))?', reply):
                    if not any(s.call_id == match[1] for s in self._calls.values()):
                        await self.attach_incoming(match[1], match[2])
                elif reply != 'NO_CALL':
                    raise RuntimeError('Unexpected incoming call reply.')
                await asyncio.sleep(.5)
        except (OSError, ValueError, RuntimeError) as error:
            Logger.warning(f'SIP incoming listener stopped: {type(error).__name__}.')

    async def attach_incoming(self, token, caller_number=None):
        # A supplied number identifies the SIP contact, never a verified login.
        caller_number = phone_dialstring(caller_number)
        username = phone_username(caller_number) or 'ghost-' + token
        user = await self._server.get_or_create_user(username, 'SIP caller', GDT_UserType.GHOST)
        channel = self._server.get_or_create_channel('call-' + token, 'Incoming SIP call', user)
        await self._server.on_user_joined(user, channel)
        # Register channel membership without a live welcome for a private call.
        await channel.on_user_joined(user, snapshot=True)
        session = SIPCall(None, user, channel, call_id=token, caller_number=caller_number)
        self._calls[channel.get_id()] = session
        try:
            if await self.request('ACCEPT ' + token, 15) == 'OK':
                session.task = asyncio.create_task(self.watch_call(session))
        finally:
            if session.task is None:
                await self.gdo_call_hanged_up(session)

    async def gdo_call_number(self, number, user):
        if not self._connected:
            raise RuntimeError('SIP daemon is not connected.')
        try:
            reply = await self.request('DIALID ' + number, 15)
        except (OSError, UnicodeError) as error:
            self.connection_lost()
            raise RuntimeError('SIP daemon connection lost.') from error
        match = re.fullmatch(r'CALL ([a-f0-9]{32})', reply)
        if not match:
            raise RuntimeError('SIP daemon did not accept the call.')
        token = match[1]
        channel = self._server.get_or_create_channel('call-' + token, number, user)
        await self._server.on_user_joined(user, channel)
        await channel.on_user_joined(user)
        session = SIPCall(None, user, channel, call_id=token, outgoing=True)
        self._calls[channel.get_id()] = session
        session.task = asyncio.create_task(self.watch_call(session))
        return session

    async def watch_call(self, session):
        try:
            while self._connected:
                if not session.chat_started:
                    # Check STATUS first: an answer between these two reads
                    # cannot be mistaken for a hangup.
                    state = await self.request('STATUS', 3)
                    identity = await self.request('CALLID', 3)
                    if identity == 'CALL ' + session.call_id:
                        session.chat_started = True
                        if not session.outgoing:
                            await self.offer_sme(session)
                        await self.emit(session, chatstream_begin(session.channel.get_id()))
                    elif identity != 'NO_CALL' or state not in ('DIALING', 'RINGING'):
                        break
                if session.chat_started:
                    await self.poll_sme(session)
                    disposition = await self.forward_transcript(session)
                    if disposition == 'NO_CALL':
                        break
                    if disposition == 'FORWARDED':
                        continue
                await asyncio.sleep(.1 if session.chat_started else .25)
        except (OSError, ValueError, RuntimeError) as error:
            Logger.warning(f'SIP call bridge stopped: {type(error).__name__}.')
        finally:
            await self.close_sme(session)
            await self.gdo_call_hanged_up(session)

    async def offer_sme(self, session):
        """Speak the challenge on the token-bound media path, not through Mira."""
        channel_id = session.channel.get_id()
        try:
            code = await asyncio.to_thread(CallSme.issue, channel_id, session.call_id)
        except (RedisError, ValueError):
            Logger.warning('SIP call confirmation is unavailable.')
            return
        session.sme_deadline = time.monotonic() + CallSme.TTL + CallSme.RESULT_TTL
        channel = ' '.join(str(channel_id))
        digits = ' '.join(code)
        try:
            await self._speak(session,
                              f'Du kannst diesen Anruf im GDO-Webkonto unter Telefonanruf bestätigen zuordnen. '
                              f'Kanalnummer: {channel}. Einmalcode: {digits}.')
        except (RuntimeError, OSError, UnicodeError):
            await self.close_sme(session)
            Logger.warning('SIP call confirmation prompt was not queued.')

    async def poll_sme(self, session):
        now = time.monotonic()
        if now >= session.sme_deadline or now < session.sme_poll_at or session.is_authenticated():
            return
        session.sme_poll_at = now + .5
        try:
            account_id = await asyncio.to_thread(CallSme.take, session.channel.get_id(), session.call_id)
        except (RedisError, ValueError):
            return
        if not account_id or self._calls.get(session.channel.get_id()) is not session:
            return
        if await self.request('CALLID', 3) != 'CALL ' + session.call_id:
            return
        account = GDO_User.table().select().where(f'user_id={account_id}').first().nocache().exec().fetch_object()
        if not account or account.is_deleted() or not account.is_member():
            return
        session.sme_account = account
        try:
            await self._speak(session, 'Dieses Gespräch ist jetzt deinem GDO-Konto zugeordnet.')
        except (RuntimeError, OSError, UnicodeError):
            pass

    async def close_sme(self, session):
        session.sme_account = None
        if session.sme_deadline:
            session.sme_deadline = 0
            try:
                await asyncio.to_thread(CallSme.revoke, session.channel.get_id(), session.call_id)
            except RedisError:
                pass  # The bounded Redis TTL also closes an orphaned request.

    async def _speak(self, session, text):
        reply = ' '.join(text.split()).encode('utf-8')
        if not session.chat_started or not 0 < len(reply) <= 1024:
            raise RuntimeError('SIP reply unavailable or too long.')
        Logger.debug(f'SIP latency reply.handoff channel={session.channel.get_id()}'
                     f' mono={time.monotonic():.3f}')
        if await self.request(f'SPEAK {session.call_id} {reply.hex()}', 12) != 'QUEUED':
            raise RuntimeError('SIP reply was not queued.')

    async def gdo_send_to_channel(self, msg):
        session = self._calls.get(msg._env_channel.get_id()) if msg._env_channel else None
        if not session:
            raise RuntimeError('No active SIP call for this channel.')
        await self._speak(session, msg._result)

    async def gdo_send_to_user(self, msg, notice=False):
        # A user may already be on another call when a delayed reply arrives.
        raise RuntimeError('Address SIP replies to the exact call channel.')
