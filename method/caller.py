from unicodedata import category

from gdo.base.Method import Method
from gdo.core.GDO_Permission import GDO_Permission
from gdo.core.GDT_UInt import GDT_UInt
from gdo.sip.connector.SIP import SIP, phone_username


def safe_line(value):
    return ' '.join(''.join(char for char in value if category(char) != 'Cc').split())


class caller(Method):
    """Look up caller metadata in the owner's private TCP console."""

    def gdo_connectors(self):
        return 'tcp'

    def gdo_in_channels(self):
        return False

    def gdo_needs_authentication(self):
        return True

    def gdo_user_permission(self):
        return GDO_Permission.OWNER

    def gdo_parameters(self):
        return [GDT_UInt('channel_id').min(1).not_null().positional()]

    def gdo_execute(self):
        user = self._env_user
        if (not self.allows_connector() or self._env_channel is not None
                or not user.is_authenticated() or not user.has_permission(GDO_Permission.OWNER)):
            return self.err('err_sip_caller_private')

        server = SIP.get_server()
        connector = server.get_connector() if server else None
        sessions = connector._calls if isinstance(connector, SIP) else {}
        channel_id = self.param_value('channel_id')
        session = sessions.get(channel_id) or sessions.get(str(channel_id))
        if not session or session.outgoing:
            return self.err('err_sip_caller_no_call')

        number = session.caller_number
        if number is None:
            return self.reply('msg_sip_caller_withheld')
        username = phone_username(number)
        account = server.get_user_by_name(username) if username else None
        if not account:
            return self.reply('msg_sip_caller_details', (number, '—', '—'))
        linked = account.get_effective_user()
        has_link = linked.get_id() != account.get_id()
        name = safe_line(linked.get_name_sid()) if has_link else '—'
        display = safe_line(linked.get_displayname() or '') or '—'
        return self.reply('msg_sip_caller_details', (number, name, display))
