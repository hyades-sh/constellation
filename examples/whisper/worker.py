"""One serial Whisper worker per GPU. Redis Streams, explicit ACK, retained inputs."""
import io
import json
import os
import signal
import socket
import time
import wave
from pathlib import Path

import numpy as np
import redis

STREAM = os.getenv("STREAM", "speech")
GROUP = os.getenv("GROUP", "whisper")
NAME = socket.gethostname() + "-" + str(os.getpid())
READY = Path("/tmp/whisper-ready")
running = True

# Redis checks ownership before publishing a result from a reclaimed delivery.
FINISH = """
local p=redis.call('XPENDING',KEYS[1],ARGV[1],ARGV[2],ARGV[2],1)
if #p==0 or p[1][2]~=ARGV[3] then return 0 end
redis.call('HSET',KEYS[2],ARGV[2],ARGV[4])
return redis.call('XACK',KEYS[1],ARGV[1],ARGV[2])
"""


def decode(data):
    with wave.open(io.BytesIO(data), 'rb') as f:
        frames = f.getnframes()
        if (f.getframerate(), f.getnchannels(), f.getsampwidth()) != (16000, 1, 2):
            raise ValueError('expected mono 16 kHz PCM16 WAV')
        if not 0 < frames <= 30 * 16000:
            raise ValueError('expected 0–30 seconds of nonempty audio')
        raw = f.readframes(frames)
        if len(raw) != frames * 2:
            raise ValueError('truncated WAV')
    return np.frombuffer(raw, dtype='<i2').astype(np.float32) / 32768


def stop(*_):
    global running
    running = False


def main():
    import torch
    import whisper
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    if READY.exists():
        READY.unlink()
    r = redis.Redis.from_url(os.getenv("REDIS_URL", "redis://redis:6379"),
                             socket_connect_timeout=5, socket_timeout=10)
    try:
        r.xgroup_create(STREAM, GROUP, id="0", mkstream=True)
    except redis.ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise
    finish = r.register_script(FINISH)
    device = os.getenv("DEVICE", "cuda")
    if device == "cuda" and not torch.cuda.is_available():
        raise RuntimeError("CUDA unavailable, refusing silent CPU fallback")
    model = whisper.load_model(os.getenv("MODEL", "/models/whisper/small.pt"), device=device)
    print("ready", NAME, torch.cuda.get_device_name(0) if device == "cuda" else device, flush=True)
    # Initialize the CUDA inference path before accepting real messages.
    def transcribe(audio):
        return model.transcribe(audio, language=os.getenv("LANGUAGE", "tr"),
                                fp16=False, temperature=0.0, verbose=None)["text"].strip()
    transcribe(np.zeros(16000, dtype=np.float32))
    READY.touch()
    reclaim_at = 0
    cursor = "0-0"
    while running:
        pending = []
        if time.monotonic() >= reclaim_at:
            cursor, pending = r.xautoclaim(STREAM, GROUP, NAME, 300000, cursor, count=1)[:2]
            reclaim_at = time.monotonic() + 10
        if not pending:
            rows = r.xreadgroup(GROUP, NAME, {STREAM: ">"}, count=1, block=1000)
            if not rows:
                continue
            pending = rows[0][1]
        mid, fields = pending[0]
        started = time.monotonic()
        result = {"worker": NAME}
        try:
            audio = decode(fields[b"wav"])
        except (ValueError, KeyError, wave.Error, EOFError) as exc:
            result["error"] = str(exc)
        else:
            text = transcribe(audio)
            if text and not any(c.isalnum() for c in text):
                text = transcribe(audio)
            if text and not any(c.isalnum() for c in text):
                result["error"] = "punctuation-only transcription"
            else:
                result.update(text=text, audio_seconds=len(audio)/16000)
        result["elapsed_ms"] = round(1000*(time.monotonic()-started), 2)
        finish(keys=[STREAM, STREAM+":"+GROUP+":results"],
               args=[GROUP, mid, NAME, json.dumps(result, ensure_ascii=False)])


if __name__ == "__main__":
    main()
