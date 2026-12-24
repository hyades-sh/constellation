"""Run inside a worker on a disposable stream with one completed warm-up WAV."""
import collections
import json
import os
import time
import redis

r = redis.Redis.from_url(os.environ['REDIS_URL'])
stream = os.getenv('STREAM', 'speech')
group = os.getenv('GROUP', 'whisper')
results = stream + ':' + group + ':results'
mid, fields = r.xrange(stream, count=1)[0]
assert r.hget(results, mid) and r.hlen(results) == r.xlen(stream)
def valid(item):
    return any(c.isalpha() for c in item.get('text',''))

assert valid(json.loads(r.hget(results, mid))), 'check warm-up transcript before starting'
audio = fields[b'wav']
workers = int(os.getenv('REPLICAS', '1'))
# Prime all replicas with real speech before the timed backlog.
warm = [r.xadd(stream, {'wav': audio}) for _ in range(3 * workers)]
deadline = time.monotonic() + 90
while not all(r.hmget(results, warm)):
    if time.monotonic() > deadline:
        raise TimeoutError('warm-up did not complete')
    time.sleep(.1)
assert len({json.loads(v)['worker'] for v in r.hmget(results, warm)}) == workers

p = r.pipeline(transaction=False)
for _ in range(20 * workers):
    p.xadd(stream, {'wav': audio})
start = time.monotonic()
ids = p.execute()
while True:
    rows = r.hmget(results, ids)
    if all(rows):
        break
    if time.monotonic()-start > 240:
        raise TimeoutError('backlog did not drain within 240s')
    time.sleep(.02)
seconds = time.monotonic()-start
rows = [json.loads(v) for v in rows]
assert all(valid(v) for v in rows), 'invalid transcription'
assert len({v['worker'] for v in rows}) == workers
print(json.dumps(dict(service_ms=[v['elapsed_ms'] for v in rows],
                      audio_seconds=rows[0]['audio_seconds'], jobs=len(rows), seconds=seconds, jobs_s=len(rows)/seconds,
                      audio_s_per_s=sum(v['audio_seconds'] for v in rows)/seconds,
                      workers=dict(collections.Counter(v['worker'] for v in rows)),
                      sample=rows[0]['text']), ensure_ascii=False))
