#!/usr/bin/env python3
"""Generate app/assets/meow.wav — the d2cat notification / ringtone meow.

The WAV is a binary, so it is not committed to this repo; this script is.
It reproduces the shipped sound: a deterministic, script-synthesized cat
meow (no audio samples involved).

Recipe (as shipped in v0.3.13):
  - 22050 Hz, mono, 16-bit PCM, 0.8 s
  - f0 glide through control points 620 -> 820 -> 960 -> 900 -> 640 -> 420 Hz,
    smoothstep-interpolated
  - 11 Hz vibrato, +/-14 Hz
  - harmonics 1.0 / 0.45 / 0.16 with a 23 Hz tremor
  - a touch of seeded noise for breathiness

Usage: python3 make_meow.py [output.wav]   (default: ../assets/meow.wav)
"""
import math
import os
import random
import struct
import sys
import wave

SR = 22050
DUR = 0.8
N = int(SR * DUR)

# (time_seconds, freq_hz) control points for the f0 glide
POINTS = [(0.00, 620), (0.18, 820), (0.34, 960), (0.48, 900), (0.64, 640), (0.80, 420)]


def smoothstep(a, b, x):
    t = max(0.0, min(1.0, (x - a) / (b - a))) if b > a else 0.0
    return t * t * (3 - 2 * t)


def f0_at(t):
    for (t0, f0), (t1, f1) in zip(POINTS, POINTS[1:]):
        if t0 <= t <= t1:
            return f0 + (f1 - f0) * smoothstep(t0, t1, t)
    return POINTS[-1][1]


def main():
    out = sys.argv[1] if len(sys.argv) > 1 else os.path.join(
        os.path.dirname(os.path.abspath(__file__)), "..", "assets", "meow.wav")
    rng = random.Random(20261209)
    phase = 0.0
    frames = bytearray()
    for i in range(N):
        t = i / SR
        # amplitude envelope: quick attack, swell, decay
        env = smoothstep(0.0, 0.08, t) * (1.0 - smoothstep(0.55, DUR, t) * 0.85)
        f = f0_at(t) + 14.0 * math.sin(2 * math.pi * 11 * t)  # vibrato
        phase += 2 * math.pi * f / SR
        tremor = 0.85 + 0.15 * math.sin(2 * math.pi * 23 * t)
        s = (math.sin(phase)
             + 0.45 * math.sin(2 * phase)
             + 0.16 * math.sin(3 * phase)) / 1.61
        s = s * tremor + 0.03 * (rng.random() * 2 - 1)
        v = max(-1.0, min(1.0, s * env))
        frames += struct.pack("<h", int(v * 32767 * 0.9))
    with wave.open(out, "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(2)
        w.setframerate(SR)
        w.writeframes(bytes(frames))
    print(f"wrote {out} ({len(frames)} bytes of PCM)")


if __name__ == "__main__":
    main()
