class RoomAudio extends AudioWorkletProcessor {
  constructor() {
    super();
    this.frame = new Int16Array(320);
    this.offset = 0;
    this.capturePhase = 0;
    this.captureSum = 0;
    this.captureCount = 0;
    this.muted = true;
    this.tracks = new Map();
    this.discardedReply = -1;
    this.port.onmessage = ({ data }) => {
      if (data.type === 'mute') {
        this.muted = data.value;
        this.offset = 0;
        this.capturePhase = 0;
        this.captureSum = 0;
        this.captureCount = 0;
      } else if (data.type === 'clear') {
        this.tracks.delete(data.id);
        if (data.id === 0 && data.generation != null) {
          this.discardedReply = Math.max(this.discardedReply, data.generation);
        }
      } else if (data.type === 'audio') {
        this.enqueue(data);
      }
    };
  }

  enqueue({ id, generation, rate, pcm }) {
    if (id === 0 && generation <= this.discardedReply) return;
    const source = new Int16Array(pcm);
    let samples = source;
    if (rate !== sampleRate) {
      samples = new Int16Array(Math.floor(source.length * sampleRate / rate));
      for (let index = 0; index < samples.length; index++) {
        const position = index * rate / sampleRate;
        const previous = Math.floor(position);
        const fraction = position - previous;
        samples[index] = source[previous] * (1 - fraction) + (source[previous + 1] ?? source[previous]) * fraction;
      }
    }
    if (!samples.length) return;
    let track = this.tracks.get(id);
    if (!track || track.generation !== generation) {
      track = { generation, queue: [], offset: 0, delay: Math.round(sampleRate * .05) };
      this.tracks.set(id, track);
    }
    if (track.queue.length < 345) track.queue.push(samples);
  }

  process(inputs, outputs) {
    const mic = inputs[0]?.[0];
    if (mic && !this.muted) {
      for (const input of mic) {
        this.captureSum += input;
        this.captureCount++;
        this.capturePhase += 16000;
        if (this.capturePhase >= sampleRate) {
          const mean = this.captureSum / this.captureCount;
          const pcm = Math.round(Math.max(-1, Math.min(1, mean)) * 32767);
          while (this.capturePhase >= sampleRate) {
            this.capturePhase -= sampleRate;
            this.frame[this.offset++] = pcm;
            if (this.offset === this.frame.length) {
              this.port.postMessage(this.frame.buffer, [this.frame.buffer]);
              this.offset = 0;
              this.frame = new Int16Array(320);
            }
          }
          this.captureSum = 0;
          this.captureCount = 0;
        }
      }
    }
    const output = outputs[0]?.[0];
    if (output) {
      for (const track of this.tracks.values()) {
        const start = Math.min(track.delay, output.length);
        track.delay -= start;
        for (let index = start; index < output.length && track.queue.length; index++) {
          const next = track.queue[0];
          output[index] += next[track.offset++] / 32768;
          if (track.offset === next.length) {
            track.queue.shift();
            track.offset = 0;
          }
        }
      }
      for (let index = 0; index < output.length; index++) {
        output[index] = Math.max(-1, Math.min(1, output[index]));
      }
    }
    return true;
  }
}

registerProcessor('room-audio', RoomAudio);
