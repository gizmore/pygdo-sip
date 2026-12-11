from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from gdo.base.Application import Application
from gdo.base.Render import Mode
from gdo.core.GDO_Permission import GDO_Permission
from gdo.sip.connector.daemon import SIP
from gdo.sip.method.caller import caller


class CallerTest(unittest.TestCase):
    def setUp(self):
        with patch.object(Application, 'get_mode', return_value=Mode.render_txt):
            self.method = caller()
        self.method._env_user = Mock(is_authenticated=Mock(return_value=True), has_permission=Mock(return_value=True))
        self.method._env_channel = None
        self.method.allows_connector = Mock(return_value=True)
        self.method.param_value = Mock(return_value=281)
        self.method.reply = Mock()
        self.method.err = Mock()

    def test_only_authenticated_private_tcp_owner_can_inspect(self):
        m = self.method
        with patch('gdo.sip.method.caller.SIP.get_server') as server:
            for connector, channel, authenticated, owner in (
                (False, None, True, True), (True, object(), True, True),
                (True, None, False, True), (True, None, True, False),
            ):
                m.allows_connector.return_value = connector
                m._env_channel = channel
                m._env_user.is_authenticated.return_value = authenticated
                m._env_user.has_permission.return_value = owner
                m.gdo_execute()
                m.err.assert_called_with('err_sip_caller_private')
        server.assert_not_called()
        self.assertEqual('tcp', m.gdo_connectors())
        self.assertEqual(GDO_Permission.OWNER, m.gdo_user_permission())

    def test_active_call_uses_link_without_changing_the_call_identity(self):
        m = self.method
        sip = SIP()
        guest = object()
        session = SimpleNamespace(outgoing=False, caller_number='004915112345678', user=guest)
        sip._calls['281'] = session
        owner = Mock(get_id=Mock(return_value='20'), get_name_sid=Mock(return_value='owner{web}'),
                     get_displayname=Mock(return_value='The Owner\n'))
        match = Mock(get_id=Mock(return_value='15'), get_effective_user=Mock(return_value=owner))
        server = Mock(get_connector=Mock(return_value=sip), get_user_by_name=Mock(return_value=match))
        with patch('gdo.sip.method.caller.SIP.get_server', return_value=server):
            m.gdo_execute()
            result = ('004915112345678', 'owner{web}', 'The Owner')
            m.reply.assert_called_once_with('msg_sip_caller_details', result)
            server.get_user_by_name.assert_called_once_with('4915112345678')
            self.assertIs(session.user, guest)
            session.caller_number = None
            server.get_user_by_name.reset_mock()
            m.gdo_execute()
            m.reply.assert_called_with('msg_sip_caller_withheld')
            server.get_user_by_name.assert_not_called()
            sip._calls.clear()
            m.gdo_execute()
            m.err.assert_called_once_with('err_sip_caller_no_call')
