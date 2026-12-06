class LampMicrophone extends AudioWorkletProcessor {
  constructor() {
    super();
    this.buffer = new Float32Array(Math.max(128, Math.round(sampleRate / 50)));
    this.used = 0;
  }
  process(inputs) {
    const channel = inputs[0]?.[0];
    if (!channel) return true;
    let offset = 0;
    while (offset < channel.length) {
      const take = Math.min(channel.length - offset, this.buffer.length - this.used);
      this.buffer.set(channel.subarray(offset, offset + take), this.used);
      this.used += take;
      offset += take;
      if (this.used === this.buffer.length) {
        this.port.postMessage(this.buffer, [this.buffer.buffer]);
        this.buffer = new Float32Array(this.used);
        this.used = 0;
      }
    }
    return true;
  }
}
registerProcessor("lamp-microphone", LampMicrophone);
