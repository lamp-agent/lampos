// Compare 20 ms microphone frames with the recent local noise floor. Learn
// quickly before playback and slowly during playback so a brief onset stays
// above the floor long enough to interrupt.
export class SpeechOnset {
  private floor = .01;
  private consecutive = 0;

  observe(pcm: ArrayBuffer, rms: number, playing: boolean) {
    const minimum = Math.max(.028, this.floor * 3.2, this.floor + .015);
    const speed = !playing || rms < this.floor ? .15 : .015;
    this.floor += speed * (Math.min(rms, .15) - this.floor);
    if (!playing || rms < minimum) { this.reset(); return false; }

    const samples = new DataView(pcm);
    let crossings = 0, previous = 0;
    for (let i = 0; i < samples.byteLength; i += 2) {
      const sample = samples.getInt16(i, true);
      if (Math.abs(sample) < 160) continue;
      if (previous && (sample < 0) !== (previous < 0)) crossings++;
      previous = sample;
    }
    const zcr = crossings / (samples.byteLength / 2);
    if (zcr >= .012 && zcr <= .30) this.consecutive++;
    else this.reset();
    return this.consecutive >= 4;
  }

  reset() { this.consecutive = 0; }
}
