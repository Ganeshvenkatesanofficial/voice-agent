"""Run Circuit as a participant in one private LiveKit phone test room."""

import argparse
import asyncio
import logging
import os
import struct
from contextlib import asynccontextmanager, nullcontext
from itertools import count
from pathlib import Path

import httpx
from fastapi import FastAPI
from livekit import api, rtc

from voice_agent import ASSISTANT_ID, FRAME_BYTES, RATE, Room, room_memory
from tools.probe_sarvam_call import load_config


LOG = logging.getLogger(__name__)
LIVEKIT_SETTINGS = ('LIVEKIT_URL', 'LIVEKIT_API_KEY', 'LIVEKIT_API_SECRET')


class PhoneRoom(Room):
    def __init__(self, values, client, source, decision_log):
        super().__init__(values, client, decision_log=decision_log)
        self.source = source
        self.replies = asyncio.Queue()
        self.cleared_generation = 0

    def broadcast(self, content, exclude=None):
        # LiveKit already carries audio between the humans. Only publish Circuit's voice.
        if isinstance(content, bytes) and content[0] == ASSISTANT_ID:
            _, generation, rate = struct.unpack_from('<BII', content)
            if generation > self.cleared_generation:
                self.replies.put_nowait((generation, rate, content[9:]))
        elif isinstance(content, dict) and content.get('type') == 'clear' and content['id'] == ASSISTANT_ID:
            self.cleared_generation = max(self.cleared_generation, content['generation'])
            self.source.clear_queue()

    async def speak(self):
        while True:
            generation, rate, pcm = await self.replies.get()
            if generation <= self.cleared_generation:
                continue
            frame = rtc.AudioFrame(pcm, rate, 1, len(pcm) // 2)
            frames = [frame]
            if rate != RATE:
                resampler = rtc.AudioResampler(rate, RATE, num_channels=1)
                frames = resampler.push(frame) + resampler.flush()
            for frame in frames:
                data = frame.data.cast('B')
                for offset in range(0, len(data), FRAME_BYTES):
                    if generation <= self.cleared_generation:
                        break
                    chunk = data[offset:offset + FRAME_BYTES]
                    await self.source.capture_frame(rtc.AudioFrame(chunk, RATE, 1, len(chunk) // 2))

    async def listen(self, track, name):
        guest = self.add(name)
        if guest is None:
            LOG.warning('No Circuit seat available for %s', name)
            return
        stream = None
        transcriber = self.run(self.transcribe(guest))
        try:
            stream = rtc.AudioStream.from_track(
                track=track, sample_rate=RATE, num_channels=1, frame_size_ms=20, capacity=50,
            )
            self.record_decision_event('phone_track_subscribed', seat=guest.id)
            LOG.info('%s has a separate incoming audio track on seat %s', name, guest.id)
            first_frame = True
            async for event in stream:
                pcm = event.frame.data.tobytes()
                if len(pcm) == FRAME_BYTES:
                    if first_frame:
                        self.record_decision_event('phone_audio_received', seat=guest.id)
                        first_frame = False
                    self.receive_audio(guest, pcm)
        finally:
            transcriber.cancel()
            await asyncio.gather(transcriber, return_exceptions=True)
            await self.remove(guest)
            if stream is not None:
                await stream.aclose()


async def connect(values, room_name, client, decision_log, *, register_room=None):
    live_room = rtc.Room()
    source = rtc.AudioSource(RATE, 1, queue_size_ms=120)
    pilot = PhoneRoom(values, client, source, decision_log)
    if register_room is not None:
        register_room(pilot)
    active_tracks = {}
    caller_numbers = count(1)
    disconnected = asyncio.Event()

    @live_room.on('track_subscribed')
    def track_subscribed(track, publication, participant):
        if track.kind != rtc.TrackKind.KIND_AUDIO or participant.kind != rtc.ParticipantKind.PARTICIPANT_KIND_SIP:
            return
        identity = participant.identity
        if identity in active_tracks:
            return
        task = pilot.run(pilot.listen(track, f'Caller {next(caller_numbers)}'))
        active_tracks[identity] = (publication.sid, task)

        def forget(finished):
            if active_tracks.get(identity) == (publication.sid, finished):
                active_tracks.pop(identity)

        task.add_done_callback(forget)

    @live_room.on('track_unsubscribed')
    def track_unsubscribed(track, publication, participant):
        current = active_tracks.get(participant.identity)
        if current and current[0] == publication.sid:
            active_tracks.pop(participant.identity)
            current[1].cancel()

    @live_room.on('participant_disconnected')
    def participant_disconnected(participant):
        current = active_tracks.pop(participant.identity, None)
        if current:
            current[1].cancel()

    @live_room.on('disconnected')
    def room_disconnected(reason):
        LOG.info('Disconnected from LiveKit (%s)', reason)
        disconnected.set()

    token = (api.AccessToken(values['LIVEKIT_API_KEY'], values['LIVEKIT_API_SECRET'])
             .with_identity('circuit')
             .with_name('Circuit')
             .with_grants(api.VideoGrants(room_join=True, room=room_name))
             .to_jwt())
    try:
        await live_room.connect(values['LIVEKIT_URL'], token)
        track = rtc.LocalAudioTrack.create_audio_track('Circuit', source)
        await live_room.local_participant.publish_track(track)
        LOG.info('Circuit is ready in LiveKit room %s', room_name)
        async with asyncio.TaskGroup() as tasks:
            playback = tasks.create_task(pilot.speak())
            await disconnected.wait()
            playback.cancel()
    finally:
        if register_room is not None:
            register_room(None)
        for _, task in list(active_tracks.values()):
            task.cancel()
        await asyncio.gather(*(task for _, task in active_tracks.values()), return_exceptions=True)
        pilot.end_exchange()
        tasks = list(pilot.tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await live_room.disconnect()
        await source.aclose()


def phone_settings(*, memory=False):
    values = load_config(*LIVEKIT_SETTINGS, 'CIRCUIT_PHONE_ROOM', 'CIRCUIT_MEMORY_TOOL_KEY')
    required = (*LIVEKIT_SETTINGS, 'SARVAM_MODEL_API_KEY')
    if memory:
        required += ('CIRCUIT_MEMORY_TOOL_KEY',)
    missing = [name for name in required if not values.get(name)]
    if missing:
        raise SystemExit('Missing phone test configuration: ' + ', '.join(missing))
    return values


@asynccontextmanager
async def phone_resources(values):
    log_path = os.environ.get('CIRCUIT_DECISION_LOG')
    log_file = Path(log_path).open('a', encoding='utf-8', buffering=1) if log_path else nullcontext()
    with log_file as decision_log:
        async with httpx.AsyncClient(base_url='https://api.sarvam.ai', timeout=2,
                                     headers={'api-subscription-key': values['SARVAM_MODEL_API_KEY']}) as client:
            yield client, decision_log


async def main(room_name):
    values = phone_settings()
    async with phone_resources(values) as (client, decision_log):
        await connect(values, room_name, client, decision_log)


@asynccontextmanager
async def memory_lifespan(app):
    values = phone_settings(memory=True)
    room_name = values.get('CIRCUIT_PHONE_ROOM') or 'circuit-phone-test'
    app.state.room = None
    app.state.phone_room = None
    app.state.memory_tool_key = values['CIRCUIT_MEMORY_TOOL_KEY']

    def register_room(room):
        app.state.phone_room = room

    async with phone_resources(values) as (client, decision_log):
        async with asyncio.TaskGroup() as tasks:
            bridge = tasks.create_task(connect(values, room_name, client, decision_log, register_room=register_room))
            try:
                yield
            finally:
                bridge.cancel()


memory_app = FastAPI(lifespan=memory_lifespan, docs_url=None, redoc_url=None, openapi_url=None)
memory_app.post('/tools/room-memory')(room_memory)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--room', default='circuit-phone-test', help='Room named in the LiveKit dispatch rule')
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    asyncio.run(main(args.room))
