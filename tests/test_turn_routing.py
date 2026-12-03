import asyncio
import base64
import unittest
from time import monotonic
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import httpx
from sarvam_conv_ai_sdk.messages.types import AudioEncoding, MsgStatus

from voice_agent import Exchange, Room, app, matches_request


def decision(choice, score, correction, *, direct_address=.96, **other_scores):
    response = Mock()
    response.json.return_value = {'answers': {
        'turn': {'choice': choice, 'probabilities': {choice: score, **other_scores}},
        'correction': {'noul': correction},
        'direct_address': {'noul': direct_address},
    }}
    return response


class TurnRoutingTest(unittest.IsolatedAsyncioTestCase):
    def idle_room(self, *responses):
        room = Room({}, Mock(post=AsyncMock(side_effect=responses)))
        room.early_idle_audio = True
        room.exchange = Exchange(warmed=True)
        return room, room.add('Alice')

    async def test_idle_partial_requires_a_direct_address(self):
        room, guest = self.idle_room()

        await room.consider(guest, 0, monotonic(), 'Bob, we should ask Circuit for the time', False)

        room.client.post.assert_not_called()
        self.assertIsNone(room.exchange.owner)

    async def test_address_cannot_start_early_when_another_request_is_pending(self):
        room, guest = self.idle_room()
        other = room.add('Bob')
        room.begin_exchange(other, [], 0, 'Circuit, tell us a story.')

        await room.consider(guest, 0, monotonic(), 'Circuit, can you help me', False)

        room.client.post.assert_not_called()
        self.assertIs(room.exchange.owner, other)

    async def test_early_reply_audio_waits_for_final_confirmation(self):
        room, guest = self.idle_room(decision('answer', .91, .02), decision('answer', .92, .01))
        request = 'Circuit, what is the capital of Japan?'
        await room.consider(guest, 0, monotonic(), 'Circuit, what is the capital', False)
        exchange = room.exchange
        exchange.native_request = request
        exchange.pending_reply = 'Tokyo.'
        exchange.pending_audio.append(Mock(status=MsgStatus.PENDING, format=AudioEncoding.LINEAR16,
                                           sample_rate=16000, audio_base64=base64.b64encode(bytes(640))))
        room.confirm_native_request(exchange)
        self.assertTrue(exchange.provisional)
        self.assertFalse(exchange.ready)
        self.assertFalse(room.timeline)

        room.transcript_event(guest, {'event': 'transcript.final', 'text': request})
        await asyncio.gather(*room.tasks)

        self.assertFalse(exchange.provisional)
        self.assertTrue(exchange.ready)
        self.assertIsNotNone(exchange.last_reply_packet)
        self.assertEqual(room.timeline[-1]['text'], 'Tokyo.')
        self.assertFalse(exchange.pending_audio)

    async def test_rejected_early_route_discards_its_sdk_session_and_output(self):
        room, guest = self.idle_room(decision('answer', .91, .02), decision('answer', .91, .01, direct_address=.72))
        await room.consider(guest, 0, monotonic(), 'Circuit, can you check', False)
        exchange = room.exchange
        exchange.input_started = True
        exchange.pending_reply = 'I can help.'
        room.warm_exchange = Mock()

        room.transcript_event(guest, {'event': 'transcript.final', 'text': 'Circuit, can you check is what she asked yesterday.'})
        await asyncio.gather(*room.tasks)

        self.assertIsNone(room.exchange)
        self.assertEqual([line['speaker'] for line in room.timeline], ['Alice'])
        self.assertEqual(exchange.pending_reply, '')
        room.warm_exchange.assert_called_once()

    def speaking_room(self, *responses):
        room = Room({}, Mock(post=AsyncMock(side_effect=responses)))
        room.exchange = Exchange(warmed=True)
        requester = room.add('Alice')
        guest = room.add('Bob')
        room.begin_exchange(requester, [], 0, 'Circuit, tell us a story.')
        room.exchange.last_reply_packet = monotonic()
        return room, guest

    async def test_separate_question_waits_even_with_high_partial_correction_score(self):
        room, guest = self.speaking_room(
            decision('answer', .410, .827),
            decision('queue', .91, .37),
        )
        generation = room.generation

        await room.consider(guest, 0, monotonic(), 'Circuit, separate question', False)
        self.assertEqual(room.generation, generation)
        self.assertEqual(len(room.queued), 0)

        await room.consider(guest, 0, monotonic(), 'Circuit, separate question. What is nine plus seven?', True)
        self.assertEqual(room.generation, generation)
        self.assertEqual(len(room.queued), 1)

        room.finish_turn(room.exchange)
        room.advance_queue()
        self.assertIs(room.exchange.owner, guest)
        self.assertEqual(room.generation, generation + 1)

    async def test_correction_can_interrupt_without_name(self):
        room, guest = self.speaking_room(decision('interrupt', .829, .923))
        generation = room.generation

        await room.consider(guest, 0, monotonic(), 'Actually, skip to the ending.', True)

        self.assertIs(room.exchange.owner, guest)
        self.assertEqual(room.generation, generation + 1)
        self.assertFalse(room.queued)

    async def test_final_new_question_queues_when_model_labels_it_answer(self):
        room, guest = self.speaking_room(decision('answer', .506, .305, queue=.28))
        generation = room.generation

        await room.consider(guest, 0, monotonic(), 'Circuit, separate question, nine plus seven?', True)

        self.assertEqual(room.generation, generation)
        self.assertEqual(len(room.queued), 1)

    async def test_late_partial_keeps_request_that_already_finalized(self):
        room, guest = self.speaking_room()
        guest.final_utterance = 3
        guest.final_text = 'Actually, skip to the ending.'

        room.begin_exchange(guest, [], 3, 'Actually, skip', final=False, interrupt=True)

        self.assertEqual(room.exchange.request_text, guest.final_text)
        self.assertFalse(room.exchange.accepting_live)

    async def test_native_name_or_previous_request_does_not_unlock_playback(self):
        room, guest = self.speaking_room()
        room.begin_exchange(guest, [], 0, 'Circuit, tell us a story about a mountain rescue.')
        for transcript in ('सर्किट।', 'Circuit, tell us a story about a lighthouse.'):
            room.exchange.native_request = transcript
            room.confirm_native_request(room.exchange)
            self.assertTrue(room.exchange.awaiting_user)
            self.assertFalse(room.exchange.ready)

        room.exchange.native_request = 'Tell us a story about a mountain rescue.'
        room.confirm_native_request(room.exchange)
        self.assertFalse(room.exchange.awaiting_user)

    def test_same_request_can_omit_the_name_and_keep_indic_marks(self):
        self.assertTrue(matches_request('सर्किट, कल की मीटिंग कितने बजे है?', 'कल की मीटिंग कितने बजे है।'))

    def test_queued_request_can_use_digits_in_the_sdk_transcript(self):
        self.assertTrue(matches_request('Circuit, separate question, nine plus seven.', 'Separate question. 9 + 7.'))
        self.assertFalse(matches_request('Circuit, separate question, nine plus seven.', 'Separate question. 9 + 5.'))

    def test_same_request_can_omit_conversational_framing(self):
        self.assertTrue(matches_request(
            'Hey Circuit, quick question, what is nine plus seven, please?', "What's 9 + 7?",
        ))
        self.assertTrue(matches_request(
            'Circuit, tell me a short joke, if you can.', 'Tell me a short joke.',
        ))

    def test_match_rejects_a_missing_number_changed_operator_or_negation(self):
        for request, recognized in (
            ('Is room nine next to the stairs?', 'Is room next to the stairs?'),
            ('What is nine plus seven in total?', 'What is nine minus seven in total?'),
            ('Can you tell me what not to pack for the trip?', 'Can you tell me what to pack for the trip?'),
        ):
            with self.subTest(request=request):
                self.assertFalse(matches_request(request, recognized))

    async def test_similar_retired_question_does_not_confirm_the_new_turn(self):
        room, caller = self.idle_room()
        old = 'Circuit, tell me about cats in a short sentence.'
        new = 'Circuit, tell me about bats in a short sentence.'
        room.begin_exchange(caller, [], 0, old)
        exchange = room.exchange
        exchange.native_request = old
        room.confirm_native_request(exchange)
        self.assertFalse(exchange.awaiting_user)
        room.begin_exchange(caller, [], 1, new)

        exchange.native_request = 'Tell me about cats in a short sentence, please.'
        room.confirm_native_request(exchange)
        self.assertTrue(exchange.awaiting_user)

        exchange.native_request = 'Tell me about bats in a short sentence, please.'
        room.confirm_native_request(exchange)
        self.assertFalse(exchange.awaiting_user)

    async def test_live_memory_can_recall_a_quiet_remark_in_the_same_session(self):
        room, alice = self.idle_room(decision('quiet', .95, .01))
        bob = room.add('Bob')
        session = room.exchange
        session.interaction_id = 'samvaad-call'
        room.transcript_event(alice, {'event': 'transcript.final', 'text': 'Bob, the pickup is at six.'})
        await asyncio.gather(*room.tasks)
        self.assertIsNone(room.live_memory('samvaad-call', 'pickup'))

        for _ in range(20):
            room.append_line('Bob', 'Another topic.')
        room.begin_exchange(bob, [], 0, 'Circuit, what time is the pickup?')

        self.assertIs(room.exchange, session)
        self.assertIn('Alice: Bob, the pickup is at six.', room.live_memory('20261129/samvaad-call', ''))

    async def test_memory_tool_requires_auth_and_a_matching_live_interaction(self):
        browser, alice = self.idle_room()
        browser.values['CIRCUIT_MEMORY_TOOL_KEY'] = 'test-key'
        browser.exchange.interaction_id = 'browser-call'
        browser.begin_exchange(alice, [], 0, 'Circuit, can you help?')
        browser.append_line('Alice', 'Browser conversation.')
        phone, bob = self.idle_room()
        bob.name = 'Bob'
        phone.exchange.interaction_id = 'phone-call'
        phone.begin_exchange(bob, [], 0, 'Circuit, can you help?')
        phone.append_line('Bob', 'Phone conversation.')

        state = SimpleNamespace(room=browser, phone_room=phone)
        with patch.object(app, 'state', state):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url='http://test') as client:
                path = '/tools/room-memory'
                body = {'interaction_id': 'phone-call'}
                auth = {'Authorization': 'Bearer test-key'}
                self.assertEqual((await client.post(path, json=body)).status_code, 401)
                result = await client.post(path, json=body, headers=auth)
                self.assertEqual(result.json(), {'found': True, 'transcript': 'Bob: Phone conversation.'})
                self.assertEqual(result.headers['cache-control'], 'no-store')

                await phone.remove(bob)
                result = await client.post(path, json=body, headers=auth)
                self.assertEqual(result.json(), {'found': False, 'transcript': ''})

    async def test_standalone_phone_worker_serves_memory_for_its_registered_room(self):
        from phone_bridge import memory_app

        phone, caller = self.idle_room()
        caller.name = 'Caller 1'
        phone.exchange.interaction_id = 'phone-call'
        phone.begin_exchange(caller, [], 0, 'Circuit, where does the notebook go?')
        phone.append_line('Caller 1', 'Locker forty-seven.')
        registered = asyncio.Event()

        async def connect(values, room_name, client, decision_log, *, register_room):
            self.assertEqual(room_name, 'private-phone-room')
            self.assertEqual(values['SARVAM_APP_VERSION'], '9')
            register_room(phone)
            registered.set()
            try:
                await asyncio.Future()
            finally:
                register_room(None)

        values = {
            'CIRCUIT_PHONE_ROOM': 'private-phone-room',
            'CIRCUIT_MEMORY_TOOL_KEY': 'test-key',
            'SARVAM_MODEL_API_KEY': 'test-model-key',
            'SARVAM_APP_VERSION': '9',
        }
        with patch('phone_bridge.phone_settings', return_value=values), patch('phone_bridge.connect', connect):
            async with memory_app.router.lifespan_context(memory_app):
                await asyncio.wait_for(registered.wait(), timeout=1)
                transport = httpx.ASGITransport(memory_app)
                async with httpx.AsyncClient(transport=transport, base_url='http://test') as client:
                    url = '/tools/room-memory'
                    body = {'interaction_id': 'phone-call'}
                    auth = {'Authorization': 'Bearer test-key'}
                    self.assertEqual((await client.get('/')).status_code, 404)
                    self.assertEqual((await client.post(url, json=body)).status_code, 401)
                    result = await client.post(url, json=body, headers=auth)
                    self.assertEqual(result.json(), {'found': True, 'transcript': 'Caller 1: Locker forty-seven.'})
                    self.assertEqual(result.headers['cache-control'], 'no-store')
        self.assertIsNone(memory_app.state.phone_room)
