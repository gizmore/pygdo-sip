from redis.exceptions import RedisError

from gdo.base.Application import Application
from gdo.core.GDT_Secret import GDT_Secret
from gdo.core.GDT_UInt import GDT_UInt
from gdo.form.MethodForm import MethodForm
from gdo.sip.CallSme import CallSme


class CallCode(GDT_Secret):
    def html_value(self):
        return ''


class sme(MethodForm):
    """Approve an incoming phone call from a signed-in web session."""

    def gdo_connectors(self):
        return 'web'

    def gdo_create_form(self, form):
        form.href(self.href())
        form.text('info_sip_sme')
        form.add_fields(
            GDT_UInt('sme_channel').min(1).not_null(),
            CallCode('sme_code').ascii().minlen(6).maxlen(6).pattern(r'\A[0-9]{6}\Z')
            .not_null().attr('inputmode', 'numeric').attr('autocomplete', 'one-time-code'),
        )
        super().gdo_create_form(form)

    def is_signed_in_web(self):
        user = self._env_user
        origin = getattr(self, '_env_reply_to', None)
        return (Application.IS_HTTP and Application.is_tls() and self.allows_connector()
                and user.is_authenticated() and user.is_member() and user.is_persisted()
                and not user.is_deleted() and (origin is None or origin.get_id() == user.get_id()))

    def gdo_execute(self):
        if not self.is_signed_in_web():
            return self.err('err_sip_sme_access')
        Application.header('Cache-Control', 'private, no-store')
        Application.header('Referrer-Policy', 'no-referrer')
        if Application.get_request_method() != 'POST':
            return self.render_page()
        return super().gdo_execute()

    def form_submitted(self):
        if not self.is_signed_in_web() or Application.get_request_method() != 'POST':
            return self.err('err_sip_sme_access')
        try:
            if CallSme.redeem(self.param_value('sme_channel'), self.param_val('sme_code'),
                              self._env_user.get_id()):
                return self.reply('msg_sip_sme_submitted')
        except RedisError:
            return self.err('err_sip_sme_unavailable')
        except ValueError:
            pass
        return self.err('err_sip_sme_code')
