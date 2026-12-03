"""Replay a synthetic group call through Samvaad without publishing its audio."""

import argparse
import asyncio
import logging
import os
import re
import shlex
import subprocess
import wave
from array import array
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4


SAMPLE_RATE = 16_000
FRAME_BYTES = 640  # 20 ms of mono 16-bit PCM
REQUIRED = ("SARVAM_API_KEY", "SARVAM_ORG_ID", "SARVAM_WORKSPACE_ID", "SARVAM_APP_ID")


def silence(seconds):
    return bytes(round(seconds * SAMPLE_RATE) * 2)


def read_pcm(path):
    with wave.open(str(path), "rb") as wav:
        if (wav.getnchannels(), wav.getsampwidth(), wav.getframerate()) != (1, 2, SAMPLE_RATE):
            raise ValueError(f"Expected mono 16-bit 16 kHz WAV: {path}")
        pcm = wav.readframes(wav.getnframes())
    if not pcm or not any(pcm):
        raise ValueError(f"Speech audio is empty or silent: {path}")
    return pcm


def write_pcm(path, pcm):
    with wave.open(str(path), "wb") as wav:
        wav.setparams((1, 2, SAMPLE_RATE, 0, "NONE", "not compressed"))
        wav.writeframes(pcm)


def prepare_fixture(directory):
    directory.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix="sabu-speech-") as temporary:
        clip_path = Path(temporary) / "clip.wav"

        def speak(voice, text):
            subprocess.run(
                [
                    "say", "-v", voice, "--file-format=WAVE", "--data-format=LEI16@16000",
                    "-o", str(clip_path), text,
                ],
                check=True,
            )
            return read_pcm(clip_path)

        alice = speak("Samantha", "I'm Alice. I booked the Cedar room for the demo.")
        bob = speak("Daniel", "I'm Bob. I invited Tara to the demo.")
        overlap_alice = array("h", speak("Samantha", "Alice here. My part of the demo is on Friday."))
        overlap_bob = array("h", speak("Daniel", "Bob here. I will bring the projector."))
        overlap_alice.extend([0] * max(0, len(overlap_bob) - len(overlap_alice)))
        overlap_bob.extend([0] * (len(overlap_alice) - len(overlap_bob)))
        overlap = array("h", ((a + b) // 2 for a, b in zip(overlap_alice, overlap_bob))).tobytes()
        quote = speak("Moira", 'Someone told me to say "Hey Sabu" later if we get stuck.')
        filler = speak("Daniel", "I think we should leave a few minutes at the end for questions.")
        request = speak(
            "Moira",
            "Hey Sabu, who booked the room and who invited Tara? "
            "What did Alice and Bob say when they spoke at the same time?",
        )

    ambient = silence(3) + alice + silence(2) + bob + silence(2) + overlap
    ambient += silence(2) + quote + silence(2) + filler + silence(4)
    write_pcm(directory / "ambient.wav", ambient)
    write_pcm(directory / "request.wav", request)
    print("Expected recall: Alice booked Cedar and said Friday. Bob invited Tara and said projector.")
    print(f"Prepared {len(ambient) / (2 * SAMPLE_RATE):.1f}s of pre-wake audio in {directory}")


def load_config(*extra_names):
    names = (
        *REQUIRED,
        "SARVAM_VOICE_AGENTS_API_KEY",
        "SARVAM_MODEL_API_KEY",
        "SARVAM_APP_VERSION",
        "CIRCUIT_CONTEXT_VARIABLES",
        *extra_names,
    )
    values = {}
    env_path = Path(__file__).resolve().parents[1] / ".env"
    if env_path.exists():
        for line in env_path.read_text().splitlines():
            name, separator, value = line.strip().removeprefix("export ").partition("=")
            if separator and name.strip() in names:
                parts = shlex.split(value, comments=True)
                if len(parts) == 1:
                    values[name.strip()] = parts[0]
    values.update({name: os.environ[name] for name in names if name in os.environ})
    if values.get("SARVAM_VOICE_AGENTS_API_KEY"):
        values["SARVAM_API_KEY"] = values["SARVAM_VOICE_AGENTS_API_KEY"]
    missing = [name for name in REQUIRED if not values.get(name)]
    if missing:
        raise SystemExit("Missing Sarvam configuration: " + ", ".join(missing))
    return values


async def replay(directory, values):
    from pydantic import SecretStr
    from sarvam_conv_ai_sdk import AsyncSamvaadAgent, InteractionConfig, InteractionType
    from sarvam_conv_ai_sdk.messages.types import UserIdentifierType

    ambient = read_pcm(directory / "ambient.wav")
    request = read_pcm(directory / "request.wav")
    phase = "before_wake"
    audio_chunks = Counter()
    clock = asyncio.get_running_loop()
    started = clock.time()

    def log(kind, message):
        print(f"{clock.time() - started:6.2f}s {phase:>12} {kind}: {message}", flush=True)

    async def handle_audio(message):
        if message.audio_base64:
            audio_chunks[phase] += 1
            if audio_chunks[phase] == 1:
                log("audio", "first nonempty SDK audio chunk in this phase")

    async def handle_transcript(message):
        if message.content.strip():
            log(message.role.value, message.content)

    async def handle_event(message):
        log("event", message.type.value)

    config = InteractionConfig(
        org_id=values["SARVAM_ORG_ID"],
        workspace_id=values["SARVAM_WORKSPACE_ID"],
        app_id=values["SARVAM_APP_ID"],
        user_identifier=f"sabu-probe-{uuid4().hex[:8]}",
        user_identifier_type=UserIdentifierType.CUSTOM,
        interaction_type=InteractionType.CALL,
        sample_rate=SAMPLE_RATE,
    )
    agent = AsyncSamvaadAgent(
        api_key=SecretStr(values["SARVAM_API_KEY"]),
        config=config,
        transcript_callback=handle_transcript,
        audio_callback=handle_audio,
        event_callback=handle_event,
    )

    async def send_audio(pcm):
        deadline = clock.time()
        for offset in range(0, len(pcm), FRAME_BYTES):
            frame = pcm[offset : offset + FRAME_BYTES]
            await agent.send_audio(frame)
            deadline += len(frame) / (2 * SAMPLE_RATE)
            await asyncio.sleep(max(0, deadline - clock.time()))

    try:
        await asyncio.wait_for(agent.start(), timeout=20)
        if not await agent.wait_for_connect(timeout=10):
            raise RuntimeError("Samvaad did not connect")
        log("replay", "ambient audio started")
        await send_audio(ambient)
        phase = "wake_request"
        log("replay", "addressed request started")
        await send_audio(request)
        phase = "after_wake"
        log("replay", "addressed request ended")
        await send_audio(silence(8))
    finally:
        await agent.stop()
        print(f"SDK audio chunks by phase: {dict(audio_chunks)}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("prepare", "run"))
    parser.add_argument("fixture", type=Path)
    args = parser.parse_args()
    if args.action == "prepare":
        prepare_fixture(args.fixture)
    else:
        sdk_logger = logging.getLogger("sarvam_conv_ai_sdk")
        sdk_logger.addHandler(logging.NullHandler())
        sdk_logger.propagate = False
        try:
            asyncio.run(replay(args.fixture, load_config()))
        except Exception as error:
            # The SDK traceback can include the signed session URL.
            status = re.fullmatch(r"Failed to get signed URL: (\d{3})", str(error))
            if status:
                raise SystemExit(f"Sarvam could not open a CALL session (HTTP {status[1]}).") from None
            raise SystemExit(f"Replay failed ({type(error).__name__}).") from None


if __name__ == "__main__":
    main()
