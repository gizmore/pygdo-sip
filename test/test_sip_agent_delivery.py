import unittest
from unittest.mock import patch

from gdo.sip.connector.SIP import SIP, SIPCall


class SIPAgentDeliveryTest(unittest.IsolatedAsyncioTestCase):
    async def test_call_events_do_not_interrupt_the_agent(self):
        connector = SIP()
        session = SIPCall(object(), object(), object())
        for event in ('$chatstreambegin 12 --lang=de',
                      '$chatstream 12 --lang=de --call=call-42 --seq=0 --status=final\nHallo'):
            with self.subTest(event=event), \
                 patch('gdo.sip.connector.SIP.send_to_mira') as send, \
                 patch('gdo.sip.connector.SIP.chat_show_context', return_value=event) as with_context:
                await connector.emit(session, event)
                with_context.assert_called_once_with(event)
                send.assert_called_once_with(event, interrupt=False)
