"""Conference audio relay and Sarvam voice worker for the Circuit pilot."""

import asyncio
import base64
import hmac
import io
import json
import logging
import os
import re
import secrets
import struct
import wave
from collections import deque
from contextlib import asynccontextmanager, nullcontext
from dataclasses import dataclass, field
from datetime import datetime, timezone
from difflib import SequenceMatcher
from pathlib import Path
from time import monotonic
from unicodedata import category, normalize
from urllib.parse import urlencode

import httpx
from fastapi import FastAPI, HTTPException, Request, Response, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, HTMLResponse
from pydantic import BaseModel, Field, SecretStr
from sarvam_conv_ai_sdk import AsyncSamvaadAgent, InteractionConfig, InteractionType, ServerAudioChunkMsg
from sarvam_conv_ai_sdk.messages.types import AudioEncoding, MsgStatus, UserIdentifierType
from websockets.asyncio.client import connect

from tools.probe_sarvam_call import load_config


ROOT = Path(__file__).resolve().parent
LOG = logging.getLogger('uvicorn.error')
RATE = 16_000
FRAME_BYTES = 640
GREETING_DRAIN_SECONDS = .8
GREETING_DETECTION_SECONDS = .8
GREETING_FALLBACK_SECONDS = 5.5
REPLY_QUIET_SECONDS = 1.25
NO_REPLY_TIMEOUT_SECONDS = 14
MAX_PENDING_REPLY_PACKETS = 50
ASSISTANT_ID = 0
MAX_GUESTS = 3
AGENT_NAMES = {'circuit', 'सर्किट', 'सरकिट'}
ADDRESS_GREETING = {'hey', 'hi', 'hello', 'हे', 'अरे', 'सुनो'}
REQUEST_LEAD_INS = (('quick', 'question'), ('separate', 'question'), ('one', 'more', 'question'), ('by', 'the', 'way'))
REQUEST_TAILS = (('if', 'you', 'can'), ('please',), ('thanks',), ('thank', 'you'))
REQUEST_CRITICAL_WORDS = {'no', 'not', 'never', 'without', 'plus', 'minus', 'times', 'divided', 'multiplied',
                          'नहीं', 'मत', 'बिना'}
TRANSCRIPT_NUMBERS = {
    word: str(number)
    for number, word in enumerate('zero one two three four five six seven eight nine ten eleven twelve thirteen '
                                  'fourteen fifteen sixteen seventeen eighteen nineteen'.split())
}
STT_URL = 'wss://api.sarvam.ai/speech-to-text-realtime/ws?' + urlencode({
    'model': 'saaras:v4', 'language_code': 'auto', 'stream_type': 'fast',
    'sample_rate': RATE, 'encoding': 'linear16', 'silence_duration_ms': 420,
    'min_speech_duration_ms': 160,
})
QUESTIONS = {
    'turn': {
        'type': 'choice',
        'instructions': (
            'Decide what the meeting assistant Circuit should do about the current utterance. '
            'Infer the addressee from who spoke, the live reply and the recent dialogue. '
            'People can naturally interrupt or address Circuit without naming it. '
            'A separate question addressed to Circuit waits for the current reply, even if spoken over it. '
            'Classify only the words actually heard when the utterance is incomplete.'
        ),
        'criteria': {
            'quiet': 'This is human-to-human talk, an acknowledgment, a quote, or has an unclear addressee.',
            'answer': 'Circuit is quiet, and the speaker directly asks Circuit a question, asks it to act or remember something, or continues an exchange with Circuit.',
            'interrupt': 'The speaker clearly corrects, changes, or asks to pause the specific answer Circuit is giving.',
            'queue': 'Circuit is speaking, and the speaker asks Circuit a separate question or requests a new task.',
        },
    },
    'correction': {
        'type': 'noul',
        'instructions': (
            'While Circuit is talking, is this an intentional correction, redirection, or request to pause '
            'Circuit’s current answer? A new question, brief agreement, filler, or words addressed to another '
            'human count as no. An incomplete phrase must already express the correction.'
        ),
    },
}
CONFIRM_DIRECT_ADDRESS = {
    'type': 'noul',
    'instructions': (
        'Is the whole completed utterance a direct request to the meeting assistant Circuit in the current room? '
        'Read through the last words. A quote or an account of what another person asked counts as no, even if the quoted '
        'words begin with an apparent request to Circuit. References to the exact words someone said report earlier speech. '
        'Ignore transcript punctuation between the quoted words and the surrounding sentence. '
        'Requests to another person also count as no.'
    ),
}


@dataclass(eq=False)
class Guest:
    id: int
    name: str
    outbound: asyncio.Queue = field(default_factory=lambda: asyncio.Queue(maxsize=200))
    audio: asyncio.Queue = field(default_factory=lambda: asyncio.Queue(maxsize=100))
    history: deque = field(default_factory=lambda: deque(maxlen=600))
    muted: bool = False
    speech_start: float = 0
    utterance: int = 0
    final_utterance: int = -1
    final_text: str = ''
    handled: int = -1
    last_partial: str = ''
    last_probe: float = 0
    pending_partial: asyncio.Task | None = None


@dataclass(eq=False)
class Exchange:
    owner: Guest | None = None
    interaction_id: str = ''
    utterance: int = 0
    generation: int = 0
    input: asyncio.Queue = field(default_factory=lambda: asyncio.Queue(maxsize=750))
    task: asyncio.Task | None = None
    warmed: bool = False
    ready: bool = False
    awaiting_user: bool = False
    accepting_live: bool = False
    provisional: bool = False
    input_started: bool = False
    request_text: str = ''
    native_request: str = ''
    retired_requests: set[tuple[str, ...]] = field(default_factory=set)
    native_reply_received: bool = False
    pending_reply: str = ''
    pending_audio: list[ServerAudioChunkMsg] = field(default_factory=list)
    turn_started: float | None = None
    reply_ends: float = 0
    last_reply_packet: float | None = None
    reply_completed: bool = False
    latest_reply: str = ''
    interrupted_at: float | None = None


class MemoryRequest(BaseModel):
    interaction_id: str = Field(min_length=1, max_length=200)
    query: str = Field(default='', max_length=500)


def offer(queue, item):
    if queue.full():
        queue.get_nowait()
    queue.put_nowait(item)


def packet(speaker, generation, rate, pcm):
    return struct.pack('<BII', speaker, generation, rate) + pcm


def transcript_words(text):
    return ''.join(char if category(char)[0] in 'LMN' else ' '
                   for char in normalize('NFKC', text).casefold().replace('+', ' plus ')).split()


def starts_with_address(text):
    words = transcript_words(text)
    if words and words[0] in ADDRESS_GREETING:
        words = words[1:]
    return len(words) >= 3 and words[0] in AGENT_NAMES


def request_words(text):
    text = normalize('NFKC', text).casefold().replace('’', "'")
    text = re.sub(r"\b(what|where|when|who|how|it|that)'s\b", r'\1 is', text)
    text = re.sub(r"\bcan't\b", 'can not', text)
    text = re.sub(r"\bwon't\b", 'will not', text)
    text = re.sub(r"\b(\w+)n't\b", r'\1 not', text)
    words = tuple(TRANSCRIPT_NUMBERS.get(word, word) for word in transcript_words(text))
    while words and words[0] in ADDRESS_GREETING | AGENT_NAMES | {'please', 'um', 'uh'}:
        words = words[1:]
    for prefix in REQUEST_LEAD_INS:
        if words[:len(prefix)] == prefix:
            words = words[len(prefix):]
            break
    for suffix in REQUEST_TAILS:
        if len(words) > len(suffix) and words[-len(suffix):] == suffix:
            words = words[:-len(suffix)]
            break
    return words


def request_match_score(expected, heard):
    if not expected or not heard:
        return 0
    def critical(words):
        return [int(word) if word.isdecimal() else word for word in words
                if word.isdecimal() or word in REQUEST_CRITICAL_WORDS]

    if critical(expected) != critical(heard):
        return 0
    if expected == heard:
        return 1
    ending = min(2, len(expected))
    # Recognizers can differ on punctuation, word boundaries and nearby spellings.
    tail = SequenceMatcher(None, ''.join(expected[-ending:]), ''.join(heard[-ending:])).ratio()
    full = SequenceMatcher(None, ' '.join(expected), ' '.join(heard)).ratio()
    return full if tail >= .72 and full >= .70 else 0


def matches_request(request, recognized, retired_requests=()):
    expected, heard = request_words(request), request_words(recognized)
    score = request_match_score(expected, heard)
    if not score:
        return False
    # A late transcript can look similar to the current request. Reject it when
    # a different request from this SDK session is at least as good a match.
    return not any(prior != expected and request_match_score(prior, heard) >= score
                   for prior in retired_requests)


class Room:
    def __init__(self, values, client, *, decision_log=None):
        self.values = values
        self.client = client
        self.decision_log = decision_log
        self.early_idle_audio = os.environ.get('CIRCUIT_EARLY_IDLE_AUDIO') == '1'
        self.key = os.environ.get('CIRCUIT_ROOM_KEY') or secrets.token_urlsafe(24)
        self.guests = {}
        self.timeline = deque(maxlen=1000)
        self.events = deque(maxlen=40)
        self.exchange = None
        self.queued = deque(maxlen=8)
        self.generation = 0
        self.tasks = set()
        self.lock = asyncio.Lock()

    def run(self, coroutine):
        task = asyncio.create_task(coroutine)
        self.tasks.add(task)

        def done(finished):
            self.tasks.discard(finished)
            if not finished.cancelled() and finished.exception():
                logging.getLogger('circuit').warning('Room task failed (%s)', type(finished.exception()).__name__)

        task.add_done_callback(done)
        return task

    def broadcast(self, content, exclude=None):
        for guest in self.guests.values():
            if guest is not exclude:
                offer(guest.outbound, content)

    def people(self):
        return {'type': 'people', 'people': [{'id': g.id, 'name': g.name, 'muted': g.muted}
                                             for g in self.guests.values()]}

    def notice(self, text):
        event = {'type': 'event', 'text': text}
        self.events.append(event)
        self.broadcast(event)
        LOG.info('%s', text)

    def record_decision_event(self, event, **details):
        if self.decision_log is None:
            return
        entry = {'at': datetime.now(timezone.utc).isoformat(timespec='milliseconds'), 'event': event, **details}
        try:
            self.decision_log.write(json.dumps(entry) + '\n')
        except OSError:
            LOG.warning('Could not write Circuit decision log')

    def status(self, state):
        exchange = self.exchange
        with_name = exchange.owner.name if exchange and exchange.owner else ''
        self.broadcast({'type': 'circuit', 'state': state, 'with': with_name})

    def add(self, name, *, muted=False):
        available = next((n for n in range(1, MAX_GUESTS + 1) if n not in self.guests), None)
        if available is None:
            return None
        guest = Guest(available, name, muted=muted)
        self.guests[available] = guest
        self.record_decision_event('joined', seat=guest.id, people=len(self.guests))
        offer(guest.outbound, {'type': 'joined', 'id': available, 'transcript': list(self.timeline),
                               'events': list(self.events)})
        self.broadcast(self.people())
        if len(self.guests) == 1:
            self.warm_exchange()
        return guest

    async def remove(self, guest):
        self.guests.pop(guest.id, None)
        self.record_decision_event('left', seat=guest.id, people=len(self.guests))
        self.queued = deque((item for item in self.queued if item[0] is not guest), maxlen=8)
        self.broadcast({'type': 'clear', 'id': guest.id})
        self.broadcast(self.people())
        if not self.guests:
            self.end_exchange()
            self.timeline.clear()
            self.events.clear()
        elif self.exchange and self.exchange.owner is guest:
            self.finish_turn(self.exchange, clear=True)
            self.exchange.owner = None
            self.advance_queue()

    def receive_audio(self, guest, pcm):
        if guest.muted:
            return
        now = monotonic()
        guest.history.append((now, pcm))
        offer(guest.audio, pcm)
        self.broadcast(packet(guest.id, 0, RATE, pcm), exclude=guest)
        exchange = self.exchange
        if exchange and exchange.owner is guest and exchange.utterance == guest.utterance and exchange.accepting_live:
            offer(exchange.input, pcm)

    async def transcribe(self, guest):
        try:
            async with connect(STT_URL, additional_headers={
                'api-subscription-key': self.values['SARVAM_MODEL_API_KEY'],
            }, open_timeout=8) as socket:
                async with asyncio.TaskGroup() as group:
                    sender = group.create_task(self.send_stt(socket, guest))
                    try:
                        async for message in socket:
                            event = json.loads(message)
                            if event.get('event') == 'error' and event.get('is_fatal', True):
                                raise RuntimeError('Saaras rejected the stream')
                            self.transcript_event(guest, event)
                    finally:
                        sender.cancel()
        except Exception:
            self.notice(f'Transcription unavailable for {guest.name}. Rejoin to retry.')
            self.record_decision_event('transcription_failed', seat=guest.id)

    async def send_stt(self, socket, guest):
        while True:
            try:
                pcm = await asyncio.wait_for(guest.audio.get(), 10)
            except TimeoutError:
                await socket.send('{"event":"ping"}')
            else:
                await socket.send(json.dumps({'event': 'audio_input', 'audio': base64.b64encode(pcm).decode()}))

    def transcript_event(self, guest, event):
        kind = event.get('event')
        if kind == 'vad.speech_start':
            exchange = self.exchange
            if (exchange and exchange.provisional and exchange.owner is guest and
                    exchange.utterance == guest.utterance and guest.final_utterance != guest.utterance):
                self.reject_early_route(exchange)
            guest.utterance += 1
            guest.speech_start = monotonic() - .45
            guest.last_partial = ''
            guest.last_probe = 0
            if guest.pending_partial:
                guest.pending_partial.cancel()
                guest.pending_partial = None
            return
        if kind not in ('transcript.partial', 'transcript.final'):
            return
        text = event.get('transcript', event.get('text', '')).strip()
        if not text:
            return
        final = kind == 'transcript.final'
        if final:
            guest.final_utterance = guest.utterance
            guest.final_text = text
            self.append_line(guest.name, text, event.get('language', ''))
            exchange = self.exchange
            if (exchange and exchange.turn_started is not None and exchange.owner is guest
                    and exchange.utterance == guest.utterance):
                exchange.accepting_live = False
                exchange.turn_started = monotonic()
                if not exchange.provisional:
                    exchange.request_text = text
                    self.confirm_native_request(exchange)
        elif len(text) < (7 if self.is_speaking() else 16) or text == guest.last_partial:
            return
        now = monotonic()
        if not final and (now - guest.last_probe < .32 or
                          (guest.pending_partial and not guest.pending_partial.done())):
            return
        guest.last_probe = now
        guest.last_partial = text
        task = self.run(self.consider(guest, guest.utterance, guest.speech_start, text, final))
        if not final:
            guest.pending_partial = task

    def append_line(self, name, text, language=''):
        line = {'type': 'line', 'speaker': name, 'text': text, 'language': language}
        self.timeline.append(line)
        self.broadcast(line)

    def live_memory(self, interaction_id, query):
        exchange = self.exchange
        if (not self.guests or exchange is None or not exchange.interaction_id
                or interaction_id.rsplit('/', 1)[-1] != exchange.interaction_id.rsplit('/', 1)[-1]
                or exchange.turn_started is None or exchange.provisional):
            return None
        lines = list(self.timeline)
        recent = lines[-18:]
        terms = {word for word in transcript_words(query or exchange.request_text)
                 if len(word) >= 3 and word not in AGENT_NAMES}
        earlier = []
        if terms:
            for index, line in enumerate(lines[:-18]):
                score = len(terms.intersection(transcript_words(f"{line['speaker']} {line['text']}")))
                if score:
                    earlier.append((score, index))
        best = sorted(index for _, index in sorted(earlier, reverse=True)[:6])
        selected = [lines[index] for index in best] + recent
        self.record_decision_event('room_memory_read', voice_turn=exchange.generation, lines=len(selected))
        return '\n'.join(f"{line['speaker']}: {line['text'][:300]}" for line in selected)

    def is_speaking(self):
        return bool(self.exchange and self.exchange.last_reply_packet is not None)

    async def consider(self, guest, utterance, start, text, final):
        if guest.handled == utterance:
            return
        exchange = self.exchange
        # The already accepted utterance stays on the audio path into Samvaad.
        if exchange and exchange.owner is guest and exchange.accepting_live and not self.is_speaking():
            return
        speaking = self.is_speaking()
        generation = exchange.generation if exchange else None
        idle_partial = not final and not speaking
        if idle_partial and (not self.early_idle_audio or self.queued or
                             (exchange and exchange.turn_started is not None) or not starts_with_address(text)):
            return
        confirming = bool(final and exchange and exchange.provisional and exchange.owner is guest
                          and exchange.utterance == utterance)
        state = {
            'assistant': 'Circuit', 'assistant_is_speaking': speaking,
            'assistant_current_reply': exchange.latest_reply[-650:] if exchange else '',
            'conversation_partner': exchange.owner.name if exchange and exchange.owner and not confirming else '',
            'recent_turns': [f"{line['speaker']}: {line['text']}" for line in list(self.timeline)[-7:]],
            'current_speaker': guest.name, 'current_utterance': text, 'utterance_complete': final,
        }
        began = monotonic()
        try:
            questions = QUESTIONS | {'direct_address': CONFIRM_DIRECT_ADDRESS} if confirming else QUESTIONS
            response = await self.client.post('/v2/systemone', json={
                'model': 'sarvam-prism', 'state': state, 'questions': questions,
            })
            response.raise_for_status()
            answers = response.json()['answers']
            choice = answers['turn']['choice']
            scores = answers['turn']['probabilities']
            probability = scores[choice]
            new_request_score = scores.get('answer', 0) + scores.get('queue', 0)
            correction = answers['correction']['noul']
            direct_address = answers['direct_address']['noul'] if confirming else None
        except (httpx.HTTPError, KeyError, ValueError):
            self.notice('Circuit could not classify a turn.')
            if final:
                self.record_decision_event('classification_failed', seat=guest.id, utterance=utterance)
                if confirming and self.exchange is exchange and exchange.generation == generation and exchange.provisional:
                    self.reject_early_route(exchange)
            return
        elapsed = int((monotonic() - began) * 1000)
        async with self.lock:
            if (self.guests.get(guest.id) is not guest or guest.handled == utterance
                    or (guest.utterance != utterance and not confirming)):
                return
            action = 'stay_quiet'
            if confirming:
                if self.exchange is not exchange or exchange.generation != generation or not exchange.provisional:
                    return
                guest.handled = utterance
                if choice == 'answer' and probability >= .63 and direct_address >= .85:
                    exchange.provisional = False
                    exchange.request_text = text
                    self.confirm_native_request(exchange)
                    action = 'speak'
                else:
                    self.reject_early_route(exchange)
            elif idle_partial:
                if (self.exchange is exchange and not self.queued and guest.final_utterance != utterance
                        and (not exchange or exchange.turn_started is None) and choice == 'answer' and probability >= .70):
                    self.begin_exchange(guest, self.buffer(guest, start), utterance, text, final=False, provisional=True)
                    action = 'early_route'
            elif speaking and self.exchange is exchange and exchange.generation == generation and self.is_speaking():
                confident_correction = probability >= .58 if final else probability >= .78 and correction >= .75
                if choice == 'interrupt' and confident_correction:
                    guest.handled = utterance
                    self.notice(f'Circuit yielded to {guest.name} · {elapsed} ms turn decision.')
                    self.begin_exchange(guest, self.buffer(guest, start), utterance, text, final=final, interrupt=True)
                    action = 'interrupt'
                # Both labels describe the same new request while playback is active.
                elif final and choice in ('queue', 'answer') and new_request_score >= .63:
                    guest.handled = utterance
                    self.queued.append((guest, self.buffer(guest, start), utterance, text))
                    self.notice(f'Queued a request from {guest.name}.')
                    action = 'queue'
            elif final and self.exchange is exchange and choice in ('answer', 'queue', 'interrupt') and probability >= .63:
                if exchange and exchange.turn_started is not None:
                    if final and exchange.owner is not guest:
                        guest.handled = utterance
                        self.queued.append((guest, self.buffer(guest, start), utterance, text))
                        self.notice(f'Queued a request from {guest.name}.')
                        action = 'queue'
                else:
                    guest.handled = utterance
                    self.begin_exchange(guest, self.buffer(guest, start), utterance, text, final=final)
                    action = 'speak'
            if final or action != 'stay_quiet':
                self.record_decision_event(
                    'decision', seat=guest.id, utterance=utterance, action=action,
                    transcript_stage='final' if final else 'partial', circuit_was_speaking=speaking,
                    model_choice=choice, model_score=probability, correction_score=correction, decision_ms=elapsed,
                    new_request_score=new_request_score,
                    direct_address_score=direct_address,
                    voice_turn=self.generation if action in ('speak', 'interrupt', 'early_route') else None,
                )

    def buffer(self, guest, start):
        return [pcm for captured, pcm in guest.history if captured >= start]

    def finish_turn(self, exchange, *, clear=False):
        if clear and exchange.generation:
            self.broadcast({'type': 'clear', 'id': ASSISTANT_ID, 'generation': exchange.generation})
        if exchange.request_text and (exchange.input_started or not exchange.awaiting_user):
            exchange.retired_requests.add(request_words(exchange.request_text))
        exchange.ready = False
        exchange.awaiting_user = False
        exchange.accepting_live = False
        exchange.provisional = False
        exchange.input_started = False
        exchange.request_text = ''
        exchange.native_request = ''
        exchange.native_reply_received = False
        exchange.pending_reply = ''
        exchange.pending_audio.clear()
        exchange.turn_started = None
        exchange.reply_ends = 0
        exchange.last_reply_packet = None
        exchange.reply_completed = False
        exchange.interrupted_at = None
        while not exchange.input.empty():
            exchange.input.get_nowait()
        self.status('quiet')

    def advance_queue(self):
        if self.queued:
            guest, frames, utterance, text = self.queued.popleft()
            self.begin_exchange(guest, frames, utterance, text)
            self.record_decision_event('queued_turn_started', seat=guest.id, utterance=utterance,
                                       voice_turn=self.generation)

    def end_exchange(self):
        exchange = self.exchange
        if exchange:
            self.finish_turn(exchange, clear=True)
            if exchange.task:
                exchange.task.cancel()
        self.exchange = None

    def warm_exchange(self):
        if self.exchange is None:
            exchange = Exchange()
            self.exchange = exchange
            exchange.task = self.run(self.voice(exchange))
        return self.exchange

    def begin_exchange(self, guest, frames, utterance, text, *, final=True, interrupt=False, provisional=False):
        if not final and guest.final_utterance == utterance:
            text, final = guest.final_text, True
        exchange = self.warm_exchange()
        self.finish_turn(exchange, clear=interrupt)
        self.generation += 1
        exchange.owner = guest
        exchange.utterance = utterance
        exchange.generation = self.generation
        exchange.awaiting_user = True
        exchange.accepting_live = not final
        exchange.provisional = provisional
        exchange.request_text = text if final else ''
        exchange.turn_started = monotonic()
        if interrupt:
            exchange.interrupted_at = exchange.turn_started
        for pcm in frames:
            offer(exchange.input, pcm)
        LOG.info('Accepted an addressed turn (%s, %s buffered frames)', 'warm' if exchange.warmed else 'warming', len(frames))
        self.status('listening' if exchange.warmed else 'starting')

    def reject_early_route(self, exchange):
        self.record_decision_event('early_route_rejected', seat=exchange.owner.id, utterance=exchange.utterance,
                                   voice_turn=exchange.generation, audio_forwarded=exchange.input_started)
        if exchange.input_started:
            self.end_exchange()
        else:
            self.finish_turn(exchange)
        if self.queued:
            self.advance_queue()
        elif self.exchange is None and self.guests:
            self.warm_exchange()

    def confirm_native_request(self, exchange):
        if exchange.awaiting_user and matches_request(
            exchange.request_text, exchange.native_request, exchange.retired_requests,
        ):
            exchange.awaiting_user = False
            exchange.turn_started = monotonic()
            LOG.info('Samvaad transcribed the addressed speaker')
            if exchange.pending_reply:
                self.publish_native_reply(exchange, exchange.pending_reply)
                exchange.pending_reply = ''
                for message in exchange.pending_audio:
                    self.forward_native_audio(exchange, message)
                exchange.pending_audio.clear()

    def publish_native_reply(self, exchange, text):
        exchange.ready = True
        exchange.reply_completed = False
        exchange.latest_reply = text
        self.append_line('Circuit', text)

    def forward_native_audio(self, exchange, message):
        if not exchange.ready or exchange.reply_completed:
            return
        # Samvaad can keep streaming background audio after the spoken reply ends.
        if message.status == MsgStatus.COMPLETED and exchange.last_reply_packet is not None:
            exchange.reply_completed = True
        if not message.audio_base64 or message.format != AudioEncoding.LINEAR16:
            return
        pcm = base64.b64decode(message.audio_base64)
        rate = int(message.sample_rate or RATE)
        if pcm.startswith(b'RIFF'):
            with wave.open(io.BytesIO(pcm)) as wav:
                if wav.getnchannels() != 1 or wav.getsampwidth() != 2:
                    return
                rate = wav.getframerate()
                pcm = wav.readframes(wav.getnframes())
        if not pcm:
            return
        now = monotonic()
        first_packet = exchange.last_reply_packet is None
        exchange.reply_ends = max(now, exchange.reply_ends) + len(pcm) / (2 * rate)
        exchange.last_reply_packet = now
        if first_packet:
            self.record_decision_event('reply_audio_started', seat=exchange.owner.id, voice_turn=exchange.generation)
            self.status('speaking')
        self.broadcast(packet(ASSISTANT_ID, exchange.generation, rate, pcm))

    def check_turn(self, exchange, now):
        if exchange.turn_started is None:
            return
        if exchange.last_reply_packet is not None:
            if now < exchange.reply_ends or now - exchange.last_reply_packet < REPLY_QUIET_SECONDS:
                return
        elif now - exchange.turn_started >= NO_REPLY_TIMEOUT_SECONDS:
            if exchange.provisional:
                self.reject_early_route(exchange)
                return
            self.notice('Circuit heard the room, but the Sarvam voice session returned no reply.')
            self.record_decision_event(
                'reply_timed_out', seat=exchange.owner.id, voice_turn=exchange.generation,
                sdk_user_transcript_received=bool(exchange.native_request),
                sdk_request_confirmed=not exchange.awaiting_user,
                sdk_reply_transcript_received=exchange.native_reply_received,
            )
        else:
            return
        self.finish_turn(exchange)
        self.advance_queue()

    async def voice(self, exchange):
        values = self.values
        started = asyncio.Event()
        warming_up = True
        greeting_seen = False
        greeting_completed_at = None

        async def transcript(message):
            if (self.exchange is not exchange or warming_up or exchange.turn_started is None
                    or not message.content.strip()):
                return
            if message.role.value.lower() == 'user':
                if not exchange.awaiting_user and matches_request(
                    exchange.request_text, message.content, exchange.retired_requests,
                ):
                    return
                exchange.awaiting_user = True
                exchange.ready = False
                exchange.pending_reply = ''
                exchange.pending_audio.clear()
                exchange.native_request = message.content
                self.confirm_native_request(exchange)
                return
            exchange.native_reply_received = True
            if not exchange.awaiting_user:
                self.publish_native_reply(exchange, message.content)
            elif exchange.provisional and exchange.native_request:
                exchange.pending_reply = message.content

        async def audio(message):
            nonlocal greeting_seen, greeting_completed_at
            if self.exchange is not exchange:
                return
            if warming_up:
                if message.audio_base64:
                    greeting_seen = True
                if greeting_seen and greeting_completed_at is None and message.status == MsgStatus.COMPLETED:
                    greeting_completed_at = monotonic()
                return
            self.check_turn(exchange, monotonic())
            if exchange.provisional and exchange.pending_reply:
                if len(exchange.pending_audio) < MAX_PENDING_REPLY_PACKETS:
                    exchange.pending_audio.append(message)
                return
            self.forward_native_audio(exchange, message)

        async def event(message):
            if message.type.value.endswith('interaction_connected'):
                exchange.interaction_id = message.interaction_id
                started.set()
            elif self.exchange is exchange and 'user_interrupt' in message.type.value and exchange.interrupted_at:
                LOG.info('Samvaad acknowledged a natural interruption')
            elif message.type.value.endswith('interaction_end'):
                LOG.info('Samvaad ended the exchange')

        context = '\n'.join(f"{line['speaker']}: {line['text']}" for line in list(self.timeline)[-20:])[-4500:]
        options = {}
        if values.get('CIRCUIT_CONTEXT_VARIABLES') == '1':
            options['agent_variables'] = {'circuit_room_context': context}
        config = InteractionConfig(
            org_id=values['SARVAM_ORG_ID'], workspace_id=values['SARVAM_WORKSPACE_ID'],
            app_id=values['SARVAM_APP_ID'], user_identifier=f'circuit-{secrets.token_hex(6)}',
            user_identifier_type=UserIdentifierType.CUSTOM, interaction_type=InteractionType.CALL,
            version=int(values['SARVAM_APP_VERSION']) if values.get('SARVAM_APP_VERSION') else None,
            sample_rate=RATE, initial_bot_message='Hi.', **options,
        )
        agent = AsyncSamvaadAgent(
            api_key=SecretStr(values['SARVAM_API_KEY']), config=config, transcript_callback=transcript,
            audio_callback=audio, event_callback=event,
        )
        startup_phase = 'connecting'
        try:
            await asyncio.wait_for(agent.start(), 10)
            if not await agent.wait_for_connect(5):
                raise RuntimeError('Session did not connect')
            startup_phase = 'waiting for interaction readiness'
            deadline = monotonic() + 5
            while not started.is_set():
                if monotonic() >= deadline:
                    raise TimeoutError('Samvaad did not finish audio startup')
                await agent.send_audio(bytes(FRAME_BYTES))
                await asyncio.sleep(.02)
            # Samvaad can miss an entire short turn if its welcome is still playing.
            startup_phase = 'waiting for greeting playback'
            greeting_wait_started = monotonic()
            while True:
                now = monotonic()
                if greeting_completed_at is not None and now - greeting_completed_at >= GREETING_DRAIN_SECONDS:
                    break
                if not greeting_seen and now - greeting_wait_started >= GREETING_DETECTION_SECONDS:
                    break
                if now - greeting_wait_started >= GREETING_FALLBACK_SECONDS:
                    break
                await agent.send_audio(bytes(FRAME_BYTES))
                await asyncio.sleep(.02)
            warming_up = False
            startup_phase = 'streaming request'
            exchange.warmed = True
            if exchange.turn_started is not None:
                exchange.turn_started = monotonic()
                self.status('listening')
            LOG.info('Samvaad is ready with %s queued audio frames', exchange.input.qsize())
            next_frame = monotonic()
            while self.exchange is exchange and agent.is_connected():
                now = monotonic()
                self.check_turn(exchange, now)
                if self.exchange is not exchange:
                    break
                mic_frame = not exchange.input.empty()
                try:
                    pcm = exchange.input.get_nowait()
                except asyncio.QueueEmpty:
                    pcm = bytes(FRAME_BYTES)
                await agent.send_audio(pcm)
                if mic_frame and not exchange.input_started:
                    exchange.input_started = True
                    self.record_decision_event('sdk_input_started', seat=exchange.owner.id, utterance=exchange.utterance,
                                               voice_turn=exchange.generation, provisional=exchange.provisional)
                next_frame = max(now, next_frame) + .02
                await asyncio.sleep(max(0, next_frame - monotonic()))
            if self.exchange is exchange and not agent.is_connected():
                LOG.info('Samvaad closed the voice connection')
        except Exception as error:
            LOG.warning('Samvaad connection failed during %s (%s)', startup_phase, type(error).__name__)
            if self.exchange is exchange and exchange.turn_started is not None:
                self.notice('Circuit’s Sarvam voice session could not continue.')
        finally:
            await agent.stop()
            if self.exchange is exchange:
                self.finish_turn(exchange, clear=True)
                self.exchange = None
                if self.queued:
                    self.advance_queue()
                elif self.guests and exchange.generation:
                    # Warm one replacement after an addressed session closes. An unused replacement can expire.
                    self.warm_exchange()


@asynccontextmanager
async def lifespan(app):
    values = load_config('CIRCUIT_MEMORY_TOOL_KEY', 'CIRCUIT_PHONE_ROOM')
    if not values.get('SARVAM_MODEL_API_KEY'):
        raise RuntimeError('Add SARVAM_MODEL_API_KEY to .env')
    log_path = os.environ.get('CIRCUIT_DECISION_LOG')
    log_file = Path(log_path).open('a', encoding='utf-8', buffering=1) if log_path else nullcontext()
    with log_file as decision_log:
        async with httpx.AsyncClient(base_url='https://api.sarvam.ai', timeout=2,
                                     headers={'api-subscription-key': values['SARVAM_MODEL_API_KEY']}) as client:
            room = Room(values, client, decision_log=decision_log)
            app.state.room = room
            app.state.phone_room = None
            phone_task = None
            if phone_name := values.get('CIRCUIT_PHONE_ROOM'):
                from phone_bridge import LIVEKIT_SETTINGS, connect

                values.update(load_config(*LIVEKIT_SETTINGS))
                if any(not values.get(name) for name in LIVEKIT_SETTINGS):
                    raise RuntimeError('Add LiveKit credentials to run CIRCUIT_PHONE_ROOM')

                def register_phone_room(phone_room):
                    app.state.phone_room = phone_room

                phone_task = room.run(connect(values, phone_name, client, decision_log, register_room=register_phone_room))
            print(f'Circuit room path: /#room={room.key}', flush=True)
            try:
                yield
            finally:
                if phone_task is not None:
                    phone_task.cancel()
                    await asyncio.gather(phone_task, return_exceptions=True)
                room.end_exchange()
                for task in room.tasks.copy():
                    task.cancel()
                await asyncio.gather(*room.tasks.copy(), return_exceptions=True)


app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)


@app.post('/tools/room-memory')
async def room_memory(body: MemoryRequest, request: Request, response: Response):
    state = request.app.state
    room = state.room
    key = state.memory_tool_key if room is None else room.values.get('CIRCUIT_MEMORY_TOOL_KEY')
    if not key:
        raise HTTPException(status_code=404)
    actual = request.headers.get('Authorization', '').encode()
    if not hmac.compare_digest(actual, f'Bearer {key}'.encode()):
        raise HTTPException(status_code=401)
    response.headers['Cache-Control'] = 'no-store'
    for current in (room, state.phone_room):
        if current is not None:
            transcript = current.live_memory(body.interaction_id, body.query)
            if transcript is not None:
                return {'found': bool(transcript), 'transcript': transcript}
    return {'found': False, 'transcript': ''}


@app.get('/')
async def index():
    web = ROOT / 'web'
    page = (web / 'index.html').read_text(encoding='utf-8')
    script = (web / 'room.js').read_text(encoding='utf-8')
    return HTMLResponse(page.replace('<!-- Circuit join script -->', f'<script>\n{script}\n</script>', 1),
                        headers={'Cache-Control': 'no-store'})


@app.post('/join')
async def join_fallback():
    return HTMLResponse(
        '<!doctype html><html lang="en"><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width, initial-scale=1">'
        '<title>Open Circuit in your browser</title>'
        '<main><h1>Circuit could not start</h1>'
        '<p>The voice room needs JavaScript. Open your original invite in Chrome or Safari '
        'and allow JavaScript for the page.</p></main></html>',
        headers={'Cache-Control': 'no-store'},
    )


@app.get('/assets/{name}')
async def assets(name: str):
    if name == 'tokens.css':
        return FileResponse(ROOT / name)
    if name in {'room.js', 'audio-worklet.js', 'room.css'}:
        return FileResponse(ROOT / 'web' / name)
    return FileResponse(ROOT / 'web' / 'index.html', status_code=404)


@app.get('/health')
async def health():
    return {'room': 'circuit', 'people': len(app.state.room.guests)}


async def send_room(socket, guest):
    while True:
        payload = await guest.outbound.get()
        if isinstance(payload, bytes):
            await socket.send_bytes(payload)
        else:
            await socket.send_json(payload)


@app.websocket('/room')
async def room_socket(socket: WebSocket):
    await socket.accept()
    room = app.state.room
    guest = None
    tasks = []
    try:
        join = await asyncio.wait_for(socket.receive_json(), 8)
        key = join.get('key', '') if isinstance(join, dict) else ''
        name = join.get('name', '') if isinstance(join, dict) else ''
        if not isinstance(key, str) or not hmac.compare_digest(key.encode(), room.key.encode()):
            await socket.close(code=4403, reason='Use the current room invite')
            return
        if not isinstance(name, str) or not (name := ' '.join(name.split())[:32]):
            await socket.close(code=4400, reason='Enter a name')
            return
        guest = room.add(name, muted=join.get('muted') is True)
        if guest is None:
            await socket.close(code=4409, reason='This room has three seats')
            return
        tasks = [asyncio.create_task(send_room(socket, guest)), room.run(room.transcribe(guest))]
        while True:
            message = await socket.receive()
            if message['type'] == 'websocket.disconnect':
                break
            pcm = message.get('bytes')
            if pcm and len(pcm) == FRAME_BYTES:
                room.receive_audio(guest, pcm)
            elif message.get('text') in ('mute', 'unmute'):
                guest.muted = message['text'] == 'mute'
                room.broadcast(room.people())
    except (WebSocketDisconnect, TimeoutError, ValueError):
        pass
    finally:
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        if guest:
            await room.remove(guest)
