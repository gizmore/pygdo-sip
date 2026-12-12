import unittest
from unittest.mock import Mock, patch
from shlex import split

from gdo.mira.module_mira import module_mira
from gdo.mira.util import send_sip_chatstream_to_mira
from gdo.sip.connector.SIP import SIP, SIPCall


class SIPAgentDeliveryTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.channel = Mock(get_id=Mock(return_value=12), get_trigger=Mock(return_value='.'))
        self.user = Mock(get_id=Mock(return_value='15'))
        self.user.get_effective_user.return_value = self.user
        self.enterContext(patch.object(module_mira, 'microphone_language', return_value='de'))
        self.enterContext(patch.object(module_mira, 'instance',
                                       return_value=Mock(get_config_val=Mock(return_value='fr'))))

    async def test_call_events_do_not_interrupt_the_agent(self):
        connector = SIP()
        session = SIPCall(object(), self.user, self.channel)
        for event, expected in (
            ('$chatstreambegin 12 --lang=de', '$sipcall 12 --lang=de --event=begin'),
            ('$chatstream 12 --lang=de --call=call-42 --seq=0 --status=final\nHallo',
             '$sipcall 12 --lang=de --call=call-42 --seq=0 --status=final --event=transcript\nHallo'),
            ('$chatstream 12 --lang=de --call=call-42 --seq=1 --status=ended --reply=0\nBye',
             '$sipcall 12 --lang=de --call=call-42 --seq=1 --status=ended --reply=0 --event=transcript\nBye'),
        ):
            with self.subTest(event=event), \
                 patch('gdo.sip.connector.SIP.send_sip_chatstream_to_mira') as send:
                await connector.emit(session, event)
                send.assert_called_once()
                dispatched = send.call_args.args[0]
                self.assertFalse(send.call_args.kwargs)
                actual_header, _, actual_body = dispatched.partition('\n')
                expected_header, _, expected_body = expected.partition('\n')
                self.assertTrue(actual_header.startswith(expected_header))
                self.assertEqual(expected_body, actual_body)
                for field in ('--reply-in=12', '--chan-name=SIP call', '--trigger=.', '--mic-lang=de',
                              '--ticker-baselang=fr', '--live=off', '--show-host=unknown'):
                    self.assertIn(field, split(actual_header))
                self.assertNotIn('--reply-to=', actual_header)

    async def test_only_matching_incoming_number_gets_the_pilot_hint(self):
        connector = SIP()
        begin = '$chatstreambegin 12 --lang=de'
        with patch('gdo.sip.connector.SIP.load_secrets', return_value={'pilot_phone': '+49 151 12345678'}), \
                patch('gdo.sip.connector.SIP.send_sip_chatstream_to_mira') as send:
            for number, outgoing, matched in (
                ('004915112345678', False, True), ('004915112345678', True, False),
                ('004915112300000', False, False), (None, False, False),
            ):
                session = SIPCall(object(), self.user, self.channel, outgoing=outgoing, caller_number=number)
                await connector.emit(session, begin)
                event = send.call_args.args[0]
                self.assertEqual(matched, '--pilot-match=1' in event)
                self.assertNotIn('49151', event)

    async def test_linked_context_is_explicitly_unverified(self):
        self.user.get_effective_user.return_value = Mock(
            get_id=Mock(return_value='19'), get_name_sid=Mock(return_value='account{web}'),
            get_displayname=Mock(return_value='Display Name'),
        )
        session = SIPCall(object(), self.user, self.channel, caller_number='004915112345678')
        connector = SIP()
        with patch.object(connector, 'pilot_match', return_value=False), \
                patch('gdo.sip.connector.SIP.send_sip_chatstream_to_mira') as send:
            await connector.emit(session, '$chatstreambegin 12 --lang=de')
            await connector.emit(session, '$chatstream 12 --lang=de --status=final\nhello')
            for entry in send.call_args_list:
                event = entry.args[0]
                fields = split(event.partition('\n')[0])
                self.assertIn('--linked-account=account{web}', fields)
                self.assertIn('--user-name=Display Name', fields)
                self.assertIn('--identity=unverified', fields)
                self.assertNotIn(session.caller_number, event)
            self.user.get_effective_user.assert_called_once_with()
            with self.assertRaisesRegex(ValueError, 'match the call channel'):
                await connector.emit(session, '$chatstreambegin 13 --lang=de')
            self.assertEqual(2, send.call_count)

    def test_sip_override_bypasses_the_default_route_without_interrupting(self):
        event = '$sipcall 12 --event=transcript\nHallo'
        with (patch('gdo.mira.util.send_to_mira') as ordinary,
              patch('gdo.mira.util._deliver_to_mira') as direct):
            send_sip_chatstream_to_mira(event)
            direct.assert_called_once_with(event, interrupt=False)
            ordinary.assert_not_called()
            with self.assertRaises(ValueError):
                send_sip_chatstream_to_mira('$chat ordinary event')
            self.assertEqual(1, direct.call_count)
