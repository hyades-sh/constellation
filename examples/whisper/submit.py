"""Submit one WAV and wait for its result. Requires redis-py."""
import json
import os
import sys
import time
from pathlib import Path

import redis

r = redis.Redis.from_url(os.getenv("REDIS_URL", "redis://localhost:6379"))
stream = os.getenv("STREAM", "speech-tr")
group = os.getenv("GROUP", "whisper")
data = Path(sys.argv[1]).read_bytes()
if not 44 < len(data) <= 1024*1024:
    sys.exit("Provide a nonempty PCM16 WAV file up to 1 MiB")
mid = r.xadd(stream, {"wav": data})
print("Submitted", mid.decode())
for _ in range(600):
    raw = r.hget(stream+":"+group+":results", mid)
    if raw:
        result = json.loads(raw)
        if "error" in result:
            sys.exit(result["error"])
        print(result["text"])
        break
    time.sleep(.5)
else:
    sys.exit("Timed out. The request remains in Redis.")
