const element = (id) => document.getElementById(id);
const form = element('join-form');
const input = element('name');
const submit = form.querySelector('button');
const roomKey = new URLSearchParams(location.hash.slice(1)).get('room');
let connection;

function message(text, error = false) {
  element('notice').textContent = text;
  element('notice').toggleAttribute('data-error', error);
}

function connectionLabel(text, online = false) {
  element('connection-text').textContent = text;
  element('connection').toggleAttribute('data-online', online);
}

function renderPeople(people, id) {
  const count = element('count');
  count.hidden = id == null;
  count.textContent = id == null ? '' : `${people.length} of 3 seats`;
  const seats = people.map((person) => {
    const seat = document.createElement('li');
    const label = document.createElement('strong');
    const status = document.createElement('small');
    label.textContent = person.name + (person.id === id ? ' (you)' : '');
    status.textContent = person.muted ? 'Muted' : 'Mic on';
    seat.append(label, status);
    return seat;
  });
  element('people').replaceChildren(...seats);
}

function line(entry) {
  element('empty').hidden = true;
  const display = element('transcript');
  const follow = display.scrollHeight - display.scrollTop - display.clientHeight < 65;
  const turn = document.createElement('article');
  const name = document.createElement('strong');
  const text = document.createElement('p');
  turn.className = 'turn';
  turn.toggleAttribute('data-agent', entry.speaker === 'Circuit');
  name.textContent = entry.speaker;
  text.textContent = entry.text;
  turn.append(name, text);
  display.append(turn);
  if (follow) display.scrollTop = display.scrollHeight;
}

function end(state, error = '') {
  if (connection !== state) return;
  connection = undefined;
  clearTimeout(state.joinTimer);
  clearTimeout(state.micTimer);
  state.socket?.close();
  state.stream?.getTracks().forEach((track) => track.stop());
  state.context?.close().catch(() => {});
  form.hidden = false;
  submit.disabled = false;
  element('controls').hidden = true;
  element('transcript').querySelectorAll('.turn').forEach((item) => item.remove());
  element('empty').hidden = false;
  element('activity').textContent = '';
  element('circuit-card').dataset.state = 'quiet';
  element('agent-state').textContent = 'Joins when you enter';
  connectionLabel(error ? 'Disconnected' : 'Ready to join');
  renderPeople([], null);
  message(error, Boolean(error));
}

function receive(state, payload) {
  if (typeof payload !== 'string') {
    if (!state.audio || payload.byteLength < 11) return;
    const header = new DataView(payload, 0, 9);
    const pcm = payload.slice(9);
    state.audio.port.postMessage({
      type: 'audio', id: header.getUint8(0), generation: header.getUint32(1, true),
      rate: header.getUint32(5, true), pcm,
    }, [pcm]);
    return;
  }
  const event = JSON.parse(payload);
  if (event.type === 'joined') {
    clearTimeout(state.joinTimer);
    state.id = event.id;
    event.transcript.forEach(line);
    const latest = event.events.at(-1);
    if (latest) element('activity').textContent = latest.text;
    form.hidden = true;
    element('controls').hidden = false;
    renderMic(state);
    element('agent-state').textContent = 'Listening to the room';
    connectionLabel('Connected', true);
  } else if (event.type === 'people') {
    renderPeople(event.people, state.id);
  } else if (event.type === 'line') {
    line(event);
  } else if (event.type === 'event') {
    element('activity').textContent = event.text;
  } else if (event.type === 'clear') {
    state.audio?.port.postMessage(event);
  } else if (event.type === 'circuit') {
    element('circuit-card').dataset.state = event.state;
    element('agent-state').textContent = {
      quiet: 'Listening to the room',
      starting: `Getting ready to answer ${event.with}`,
      listening: `Listening to ${event.with}`,
      speaking: `Speaking with ${event.with}`,
    }[event.state];
  }
}

async function prepareAudio(state) {
  const Audio = window.AudioContext ?? window.webkitAudioContext;
  if (!Audio) throw Error('Audio is unavailable in this browser. Open the invite in Chrome or Safari.');
  try {
    state.context = new Audio({ sampleRate: 16000, latencyHint: 'interactive' });
  } catch (error) {
    if (error.name !== 'NotSupportedError') throw error;
    state.context = new Audio();
  }
  state.context.resume().catch(() => {});
  if (!state.context.audioWorklet) throw Error('Audio is unavailable here. Open the HTTPS invite in Chrome or Safari.');
  await state.context.audioWorklet.addModule('/assets/audio-worklet.js?v=2');
  if (connection !== state) return null;
  const audio = new AudioWorkletNode(state.context, 'room-audio', { outputChannelCount: [1] });
  state.audio = audio;
  audio.connect(state.context.destination);
  audio.port.onmessage = ({ data }) => {
    if (connection === state && !state.muted && state.id &&
        state.socket?.readyState === WebSocket.OPEN && state.socket.bufferedAmount < 16000) {
      state.socket.send(data);
    }
  };
  return audio;
}

form.addEventListener('submit', (event) => {
  event.preventDefault();
  if (!roomKey) return message('Open the private room invite to join.', true);
  const name = input.value.trim();
  if (!name) return message('Enter your name to join.', true);
  if (connection) return;
  submit.disabled = true;
  connectionLabel('Connecting');
  message('');
  const state = { muted: true };
  connection = state;
  try {
    state.socket = new WebSocket(`${location.protocol === 'https:' ? 'wss' : 'ws'}://${location.host}/room`);
    state.socket.binaryType = 'arraybuffer';
    state.socket.onopen = () => state.socket.send(JSON.stringify({ key: roomKey, name, muted: true }));
    state.socket.onmessage = ({ data }) => { if (connection === state) receive(state, data); };
    state.socket.onclose = ({ reason }) => end(state, reason || 'The room disconnected. You can rejoin.');
    state.joinTimer = setTimeout(() => end(state, 'The room did not answer. Try joining again.'), 9000);
    state.audioReady = prepareAudio(state).catch((error) => {
      if (connection === state) message(error.message || 'Audio could not start in this browser.', true);
      return null;
    });
  } catch (error) {
    end(state, error.message || 'The room could not connect.');
  }
});

function renderMic(state) {
  const button = element('mute');
  button.disabled = Boolean(state.micAttempt);
  button.textContent = state.micAttempt ? 'Requesting mic…' :
    !state.stream ? 'Enable mic' : state.muted ? 'Unmute mic' : 'Mute mic';
  if (state.stream) button.setAttribute('aria-pressed', String(state.muted));
  else button.removeAttribute('aria-pressed');
}

function setMuted(state, muted) {
  state.muted = muted;
  state.stream.getAudioTracks().forEach((track) => { track.enabled = !muted; });
  state.audio.port.postMessage({ type: 'mute', value: muted });
  if (state.socket.readyState === WebSocket.OPEN) state.socket.send(muted ? 'mute' : 'unmute');
  renderMic(state);
}

async function enableMic(state) {
  if (!navigator.mediaDevices?.getUserMedia) {
    return message('Microphone access is unavailable here. Open the HTTPS invite in Chrome or Safari.', true);
  }
  const attempt = Symbol();
  const isCurrent = () => connection === state && state.micAttempt === attempt;
  state.micAttempt = attempt;
  renderMic(state);
  message('Waiting for microphone permission…');
  state.context?.resume().catch(() => {});
  state.micTimer = setTimeout(() => {
    if (!isCurrent()) return;
    state.micAttempt = null;
    renderMic(state);
    message('Check your browser’s microphone permission, then choose Enable mic again.', true);
  }, 12000);
  let stream;
  try {
    stream = await navigator.mediaDevices.getUserMedia({
      audio: { channelCount: 1, echoCancellation: true, noiseSuppression: true, autoGainControl: true },
    });
    const audio = await state.audioReady;
    if (!isCurrent()) return;
    if (!audio) return message('Microphone audio could not start. Open the invite in Chrome or Safari.', true);
    state.context.createMediaStreamSource(stream).connect(audio);
    state.stream = stream;
    setMuted(state, false);
    message('');
  } catch (error) {
    if (isCurrent()) {
      message(error.name === 'NotAllowedError' ?
        'Microphone access was denied. You can enable it in browser settings.' :
        'Microphone setup failed. Check that a microphone is available and try again.', true);
    }
  } finally {
    if (stream !== state.stream) stream?.getTracks().forEach((track) => track.stop());
    if (isCurrent()) {
      clearTimeout(state.micTimer);
      state.micAttempt = null;
      renderMic(state);
    }
  }
}

element('mute').addEventListener('click', () => {
  const state = connection;
  if (!state?.id || state.micAttempt) return;
  if (state.stream) setMuted(state, !state.muted);
  else void enableMic(state);
});
element('invite').addEventListener('click', async () => {
  try {
    await navigator.clipboard.writeText(location.href);
    message('Invite copied.');
  } catch {
    message('Copy this room’s link from the address bar.');
  }
});
element('leave').addEventListener('click', () => { if (connection) end(connection); });
if (!roomKey) message('Open the private room invite to join.');

const previousUrl = new URL(location.href);
if (previousUrl.searchParams.has('name')) {
  input.value = previousUrl.searchParams.get('name').slice(0, input.maxLength);
  previousUrl.searchParams.delete('name');
  history.replaceState(history.state, '', previousUrl);
}
