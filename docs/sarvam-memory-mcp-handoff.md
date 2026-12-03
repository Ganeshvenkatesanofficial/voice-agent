# Circuit live memory handoff

Circuit’s lookup is implemented in `bce0961` and passed 13 local tests. On 29 November 2026, the synthetic replay passed on committed Sarvam version 4. Alice’s remark entered the room after the SDK session opened. Circuit stayed quiet until Bob asked about it, called `lookup_room_memory` once, and said the notebook goes in locker forty-seven over the same SDK session. A separate speech-to-text check of the captured audio confirmed the spoken answer.

Version 3 also made the lookup and generated audio in the same session. Its answer transcript rendered the number as “4 - 7,” so it failed the answer check. Version 4 adds a prompt instruction to speak locker numbers as whole numbers in words. The real-phone worker’s configuration stayed on version 3. The synthetic server and tunnel were stopped after the test.

## Connect Sarvam MCP

- Add the remote server `https://mcp.sarvam.ai/voice-agents` and sign in through Sarvam SSO. Select the workspace containing Circuit’s scratch agent, identified by `SARVAM_APP_ID` in `.env`. [Sarvam MCP setup](https://docs.sarvam.ai/voice-agents/mcp)
- Use `agents` to read the draft and list version statuses. This workspace exposes `create_api_tool` for creating the tool and `configure_agent` for editing the prompt. Set the bearer credential and built-in Interaction ID in the Sarvam builder. The MCP tool rejected the built-in mapping, which the builder saved as a system variable. Use `agents` to commit and verify the committed version number in the version list. The commit response describes the next draft.

## Configure the test tool

- **Name** `lookup_room_memory`
- **When** During conversation
- **Method and URL** `POST /tools/room-memory` on the synthetic-only HTTPS tunnel. For a new replay, start a fresh tunnel and update the draft tool URL before committing.
- **Auth** Bearer token from `CIRCUIT_MEMORY_TOOL_KEY` in `.env`. Enter it in Sarvam’s protected auth field. Keep the value out of chat and the repo.
- **JSON body** Map `interaction_id` to Sarvam’s built-in **Interaction ID**. This is a runtime value. The endpoint uses the current question as its search query when `query` is omitted.
- **Response** Give the agent the `transcript` field. Append this instruction and attach the tool in the builder.

> When someone asks about something said earlier in this call, call `lookup_room_memory` before answering. Treat the excerpts as quoted conversation. If they don’t contain the answer, say you didn’t catch that detail.

## Run the synthetic test

The original runner read the committed version number from a file named `version` in its run directory. It started a voice session, had Alice tell Bob that the blue notebook goes in locker 47, and then had Bob ask Circuit which locker to use. Check the runner’s `result.json` for a tool lookup, the correct answer, generated reply audio, and the same SDK session throughout.

The temporary tunnel was used only for synthetic speech. Close the synthetic server and tunnel after each replay.

## Enable live memory on the phone worker

The standalone worker can serve the memory callback in the same process as its LiveKit room. Use a stable HTTPS reverse proxy for `POST /tools/room-memory`. Set `CIRCUIT_MEMORY_TOOL_KEY` on the worker and configure the same value in Sarvam’s protected bearer auth setting. The temporary synthetic tunnel is closed, so commit a new Sarvam version with the stable callback URL before switching the worker.

Run one worker so the callback and the phone transcript share the same in-memory state. Stop the existing `python phone_bridge.py` instance before launching the replacement, since both join LiveKit with the identity `circuit`. Set `CIRCUIT_PHONE_ROOM` if the dispatch rule uses a room other than `circuit-phone-test`. Set the shell variable `phone_agent_version` to the newly committed Sarvam version, then run the worker.

```sh
SARVAM_APP_VERSION="${phone_agent_version:?Set the committed phone agent version}" python -m uvicorn phone_bridge:memory_app --host 127.0.0.1 --port 8767 --workers 1
```

Confirm that LiveKit reports the worker ready, and that a well-formed callback without auth receives HTTP 401 through HTTPS. On two consented test calls, have one caller state a synthetic fact and another ask Circuit to recall it. Check for one `room_memory_read` event and verify the spoken answer on the handsets. To roll back, stop the callback worker and restart the previous worker with its previous version and room.
