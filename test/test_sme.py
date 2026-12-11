import asyncio
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import AsyncMock, Mock, patch

from redis import Redis
from redis.exceptions import RedisError

from gdo.base.Application import Application
from gdo.base.Cache import Cache
from gdo.base.Render import Mode
from gdo.sip.CallSme import CallSme
from gdo.sip.connector.daemon import SIP, SIPCall
from gdo.sip.method.sme import sme


@unittest.skipUnless(shutil.which('redis-server'), 'needs isolated local Redis')
class CallSmeTest(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(TemporaryDirectory())
        path = str(Path(directory) / 'redis.sock')
        process = subprocess.Popen(
            ['redis-server', '--port', '0', '--unixsocket', path, '--unixsocketperm', '700',
             '--save', '', '--appendonly', 'no', '--dir', directory],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        self.addCleanup(process.wait, 5)
        self.addCleanup(process.terminate)
        client = Redis(unix_socket_path=path, socket_timeout=.2)
        for _ in range(50):
            try:
                if client.ping():
                    break
            except RedisError:
                time.sleep(.02)
        else:
            self.fail('isolated Redis did not start')
        self.addCleanup(client.close)
        self.client = client
        self.enterContext(patch.object(Cache, 'RCACHE', client))
        self.enterContext(patch.object(Application, 'config', side_effect={
            'core.env': 'test', 'core.secret': 'synthetic-test-secret',
        }.get))

    def test_only_one_account_can_confirm_and_only_the_current_call_can_consume(self):
        token = 'a' * 32
        with patch('gdo.sip.CallSme.secrets.randbelow', return_value=12345):
            code = CallSme.issue(17, token)
        self.assertEqual('012345', code)
        self.assertNotIn(code.encode(), self.client.hgetall(CallSme.key(17)).values())
        self.assertGreater(self.client.ttl(CallSme.key(17)), 0)
        with ThreadPoolExecutor(2) as threads:
            accepted = list(threads.map(lambda account: CallSme.redeem(17, code, account), [81, 92]))
        self.assertEqual(1, sum(accepted))
        self.assertIsNone(CallSme.take(17, 'b' * 32))
        self.assertEqual(81 if accepted[0] else 92, CallSme.take(17, token))
        self.assertIsNone(CallSme.take(17, token))
        self.assertFalse(CallSme.redeem(17, code, 81))

    def test_limit_expiry_and_hangup_block_approval(self):
        token = 'a' * 32
        code = CallSme.issue(17, token)
        wrong = '999999' if code != '999999' else '000000'
        for _ in range(CallSme.MAX_ATTEMPTS):
            self.assertFalse(CallSme.redeem(17, wrong, 81))
        self.assertFalse(CallSme.redeem(17, code, 81))
        code = CallSme.issue(18, token)
        self.client.expire(CallSme.key(18), 0)
        self.assertFalse(CallSme.redeem(18, code, 81))
        code = CallSme.issue(19, token)
        self.assertTrue(CallSme.redeem(19, code, 81))
        CallSme.revoke(19, token)
        self.assertIsNone(CallSme.take(19, token))


class SmeWebTest(unittest.TestCase):
    def test_only_authenticated_https_post_can_redeem(self):
        account = Mock(get_id=Mock(return_value='81'), is_deleted=Mock(return_value=False))
        with patch.object(Application, 'get_mode', return_value=Mode.render_html):
            method = sme()
        method._env_user = account
        method._env_reply_to = None
        method.allows_connector = Mock(return_value=True)
        method.param_value = Mock(return_value=17)
        method.param_val = Mock(return_value='012345')
        method.reply = Mock()
        method.err = Mock()
        with (patch.object(Application, 'IS_HTTP', True),
              patch.object(Application, 'is_tls', return_value=True) as tls,
              patch.object(Application, 'get_request_method', return_value='GET') as verb,
              patch.object(CallSme, 'redeem', return_value=True) as redeem):
            method.form_submitted()
            verb.return_value = 'POST'
            tls.return_value = False
            method.form_submitted()
            tls.return_value = True
            account.is_authenticated.return_value = False
            method.form_submitted()
            redeem.assert_not_called()
            account.is_authenticated.return_value = True
            method.form_submitted()
            redeem.assert_called_once_with(17, '012345', '81')


class SmeCallTest(unittest.IsolatedAsyncioTestCase):
    async def test_only_live_call_switches_to_the_web_account_and_hangup_clears_it(self):
        sip = SIP()
        token = 'a' * 32
        origin = object()
        session = SIPCall(None, origin, Mock(get_id=Mock(return_value=17)), call_id=token)
        sip._calls[17] = session
        sip.request = AsyncMock(side_effect=['NO_CALL', f'CALL {token}'])
        sip._speak = AsyncMock()
        account = Mock(is_member=Mock(return_value=True), is_deleted=Mock(return_value=False))
        with (patch.object(CallSme, 'issue', return_value='012345'),
              patch.object(CallSme, 'take', return_value=81),
              patch.object(CallSme, 'revoke') as revoke,
              patch('gdo.sip.connector.daemon.GDO_User.table') as table):
            table.return_value.select.return_value.where.return_value.first.return_value.nocache.return_value.exec.return_value.fetch_object.return_value = account
            await sip.offer_sme(session)
            self.assertIn('Einmalcode: 0 1 2 3 4 5.', sip._speak.await_args.args[1])
            await sip.poll_sme(session)
            self.assertIs(session.call_user, origin)
            session.sme_poll_at = 0
            await sip.poll_sme(session)
            self.assertTrue(session.is_authenticated())
            self.assertIs(session.call_user, account)
            self.assertIs(session.user, origin)
            await sip.close_sme(session)
            self.assertFalse(session.is_authenticated())
            self.assertIs(session.call_user, origin)
            revoke.assert_called_once_with(17, token)
