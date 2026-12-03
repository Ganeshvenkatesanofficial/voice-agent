# Circuit

A voice sidekick for phone calls in India. Think Claude for meetings, but for phone calls.

## Why

- In India, long calls are common and a lot of business gets done over the phone. Decisions and details often stay in the conversation.
- People want to talk to each other. Circuit joins the call, listens throughout, and stays quiet until it has a reason to speak.
- Anyone on the call can ask Circuit a question and hear the answer. The goal is for Circuit to transcribe the call, remember what people said, and ask follow-up questions when needed.

The prototype runs in a browser room or a configured LiveKit dial-in room. It keeps a speaker-labeled transcript in memory while the room is occupied.

## Stack

- **Backend** · Python, FastAPI, Uvicorn
- **Phone** · LiveKit SIP and separate audio tracks for each caller
- **Browser** · JavaScript, Web Audio, WebSockets
- **Sarvam** · Saaras v4 for transcription, Prism for turn decisions, Samvaad for voice replies

## Run

Use Python 3.11 or newer. Run these commands from the repo root.

```sh
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

Add your Sarvam credentials to `.env`.

```dotenv
SARVAM_API_KEY=
SARVAM_ORG_ID=
SARVAM_WORKSPACE_ID=
SARVAM_APP_ID=
SARVAM_MODEL_API_KEY=
```

Set `SARVAM_APP_VERSION` if you want to pin a committed agent version.

### Browser room

```sh
python -m uvicorn circuit:app --host 127.0.0.1 --port 8765 --workers 1
```

Open the printed invite path on `http://127.0.0.1:8765`. Join, enable your mic, and ask Circuit a question.

### Phone room

Route a LiveKit SIP phone number to `circuit-phone-test` with a direct dispatch rule. Add `LIVEKIT_URL`, `LIVEKIT_API_KEY`, and `LIVEKIT_API_SECRET` to `.env`.

```sh
python phone_bridge.py --room circuit-phone-test
```

Wait for Circuit to join the room, then dial in and enter the PIN if configured. For live transcript recall, follow the [phone memory setup](docs/sarvam-memory-mcp-handoff.md#enable-live-memory-on-the-phone-worker).

## Phone call data flow

![Circuit phone call data flow](docs/phone-data-flow.svg)

[Edit the diagram in Excalidraw](docs/phone-data-flow.excalidraw)
