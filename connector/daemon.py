"""Dog-side control client. Only the detached SIP worker registers with the PBX."""
import asyncio
import os
from pathlib import Path
import stat
import sys

from gdo.base.Logger import Logger
from gdo.sip.connector.SIP import SIP as Transport, phone_dialstring


class SIP(Transport):
    def __init__(self):
        super().__init__()
        self.socket = Path(os.environ.get('MIRA_SIP_SOCKET') or
                           Path.home() / '.local/run/mira-sip/sip.sock')
        self.child = None

    async def request(self, command, timeout):
        async with asyncio.timeout(timeout):
            reader, writer = await asyncio.open_unix_connection(self.socket)
            try:
                writer.write(command.encode('ascii') + b'\n')
                await writer.drain()
                return (await reader.readline()).decode('ascii').strip()
            finally:
                writer.close()

    async def gdo_connect(self):
        directory = self.socket.parent
        base = Path(__file__).resolve().parents[1]
        try:
            directory.mkdir(mode=0o700, parents=True, exist_ok=True)
            info = directory.lstat()
            if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid()
                    or stat.S_IMODE(info.st_mode) != 0o700):
                raise PermissionError('unsafe runtime directory')
            try:
                state = await self.request('STATUS', 2)
            except FileNotFoundError:
                # Binding the socket is exclusive. Never unlink another
                # daemon's socket or retry a dial to discover its state.
                binary = base / 'daemon/target/release/mira-sipd'
                env = os.environ.copy()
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
            self._connected = state in {'IDLE', 'DIALING', 'ANSWERED', 'ENDED', 'FAILED'}
        except (OSError, RuntimeError, UnicodeError) as error:
            self._connected = False
            Logger.warning(f'SIP daemon unavailable: {type(error).__name__}.')
        return self._connected

    async def gdo_disconnect(self, quit_message):
        # Leave the independently running daemon and any active call alone.
        self._connected = False

    async def gdo_call_phone(self, phone):
        number = phone_dialstring(phone)
        if number is None:
            raise ValueError('Invalid phone number.')
        if not self._connected:
            raise RuntimeError('SIP daemon is not connected.')
        try:
            reply = await self.request('DIAL ' + number, 15)
        except (OSError, UnicodeError) as error:
            self.connection_lost()
            raise RuntimeError('SIP daemon connection lost.') from error
        if reply != 'DIALING':
            raise RuntimeError('SIP daemon did not accept the call.')

    async def gdo_call_user(self, user):
        await self.gdo_call_phone(user.get_setting_val('phone'))
