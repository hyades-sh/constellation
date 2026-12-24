"""Run one Redis Stream consumer per Kubernetes Pod.

Test app for Constellation. Copied from meridiana tools/streaming/consumer.py on 21 Dec 2026;
only change: if STREAM is set, the consumer reads that stream directly and ignores the producer
hash. Isolated experiments use this setting to select a dedicated stream. Messages that moved between
clusters count their age from t0, and numbered messages (field n) are recorded in <stream>:seen.

Contract with redis_stream_env.py:
  Producer hash: <STREAM_PREFIX>:producer -> run_id, stream, status.
  Batch control: <stream>:control -> batch_size (1, 5, 10, or 20).
  Shared counters: <stream>:metrics -> acked, completed_work_units, errors,
      latency_count, latency_sum_ms, latency_max_ms.
  Latency buckets: <stream>:latency_hist -> cumulative buckets "0" .. "15".

The Lua script atomically ACKs a message, deletes it, and updates counters.
XACK returning zero prevents double counting after Redis pending-message recovery.
CPU work itself is at-least-once (a reclaimed delivery can be computed twice).
"""

import hashlib
import logging
import os
import signal
import time

import redis

LOG = logging.getLogger("consumer")
COUNT_LEVELS = (1, 5, 10, 20)
LATENCY_BUCKETS_MS = (
    1, 2, 3, 5, 7, 10, 15, 25, 50, 100, 250, 500, 1000, 2000, 5000, 10000,
    30000, 60000, 120000, 300000, 600000,
)
METRIC_FIELDS = (
    "acked", "completed_work_units", "errors", "latency_count",
    "latency_sum_ms", "latency_max_ms",
)

# All three keys are used in a single Lua script. Redis Cluster deployments
# require keys in the same hash slot; this example targets a non-clustered
# Redis/Dragonfly endpoint, matching the existing environment.
_COMPLETE_LUA = """
local acked = redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
if acked == 0 then
    return 0
end
redis.call('XDEL', KEYS[1], ARGV[2])
redis.call('HINCRBY', KEYS[2], 'acked', 1)
redis.call('HINCRBY', KEYS[2], 'completed_work_units', ARGV[3])
local now = redis.call('TIME')
local enqueue_ms = tonumber(ARGV[4]) or tonumber(string.match(ARGV[2], '^(%d+)%-'))
if ARGV[5] ~= '' then
    redis.call('SETBIT', KEYS[1] .. ':seen', ARGV[5], 1)
end
local age_ms = math.max(0, math.floor(tonumber(now[1]) * 1000 +
                                        tonumber(now[2]) / 1000 - enqueue_ms))
redis.call('HINCRBY', KEYS[2], 'latency_count', 1)
redis.call('HINCRBYFLOAT', KEYS[2], 'latency_sum_ms', age_ms)
local max_ms = tonumber(redis.call('HGET', KEYS[2], 'latency_max_ms') or '0')
if age_ms > max_ms then
    redis.call('HSET', KEYS[2], 'latency_max_ms', age_ms)
end
local buckets = {1, 2, 3, 5, 7, 10, 15, 25, 50, 100, 250, 500, 1000, 2000, 5000, 10000,
                 30000, 60000, 120000, 300000, 600000}
local bucket = #buckets
for i = 1, #buckets do
    if age_ms <= buckets[i] then
        bucket = i - 1
        break
    end
end
redis.call('HINCRBY', KEYS[3], tostring(bucket), 1)
return 1
"""


def process_tokens(work_units):
    """Same CPU workload as the original redis_stream_env.py."""
    if work_units < 0:
        raise ValueError("total_tokens must be nonnegative")
    data = b"llm-workload"
    for _ in range(work_units):
        data = hashlib.sha256(data).digest()
    return data


class Consumer:
    def __init__(self, client, stream_prefix, consumer_name, group="workers",
                 reclaim_idle_ms=600_000, reclaim_every_seconds=5.0, stream=None):
        if reclaim_idle_ms <= 0 or reclaim_every_seconds <= 0:
            raise ValueError("Reclaim timing must be positive")
        self.r = client
        self.stream_prefix = stream_prefix
        self.status_key = f"{stream_prefix}:producer"
        self.fixed_stream = stream
        self.name = consumer_name
        self.group = group
        self.reclaim_idle_ms = reclaim_idle_ms
        self.reclaim_every_seconds = reclaim_every_seconds
        self.running = True

    def stop(self, *_args):
        # Let the currently acquired batch finish; read no new batches.
        self.running = False

    def _setup_stream(self, stream):
        try:
            self.r.xgroup_create(stream, self.group, id="0", mkstream=True)
        except redis.exceptions.ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise
        metrics = f"{stream}:metrics"
        # Never reset counters: other Pods may already have processed messages.
        for field in METRIC_FIELDS:
            self.r.hsetnx(metrics, field, 0)

    def _record_error(self, stream):
        try:
            self.r.hincrby(f"{stream}:metrics", "errors", 1)
        except redis.exceptions.RedisError:
            LOG.exception("Could not record consumer error in Redis")

    def _process_messages(self, stream, messages):
        for message_id, fields in messages:
            try:
                work_units = int(fields["total_tokens"])
                process_tokens(work_units)
                credited = self.r.eval(
                    _COMPLETE_LUA, 3,
                    stream, f"{stream}:metrics", f"{stream}:latency_hist",
                    self.group, message_id, str(work_units),
                    # When the message first entered a queue, if it moved between clusters.
                    fields.get("t0") or fields.get("constellation-returned") or "",
                    fields.get("n", ""),
                )
                if credited not in (0, 1):
                    raise RuntimeError(f"Unexpected ACK script result: {credited!r}")
            except (ValueError, TypeError, KeyError):
                # Malformed messages remain pending for operator intervention.
                LOG.exception("Invalid message %s on %s; left pending", message_id, stream)
                self._record_error(stream)
            except redis.exceptions.RedisError:
                # A lost reply can mean the Lua script succeeded; reclaiming a
                # pending delivery is safe because only a winning ACK is counted.
                LOG.exception("Redis failed while processing %s", message_id)
                self._record_error(stream)
                time.sleep(0.5)

    def _reclaim(self, stream):
        # Claim only messages idle longer than the max expected processing time.
        # XAUTOCLAIM may also reclaim messages being worked on for longer than
        # this threshold; tune RECLAIM_IDLE_MS for the real CPU workload.
        cursor = "0-0"
        while self.running:
            next_cursor, messages, *_ = self.r.xautoclaim(
                name=stream,
                groupname=self.group,
                consumername=self.name,
                min_idle_time=self.reclaim_idle_ms,
                start_id=cursor,
                count=20,
            )
            if messages:
                self._process_messages(stream, messages)
            if next_cursor == "0-0" or next_cursor == cursor:
                return
            cursor = next_cursor

    def _read_batch_size(self, stream):
        value = self.r.hget(f"{stream}:control", "batch_size")
        if value is None:
            # Environment has not yet initialised the current run.
            return None
        size = int(value)
        if size not in COUNT_LEVELS:
            raise ValueError(f"Unsupported batch_size for {stream}: {size}")
        return size

    def _process_stream(self, stream, run_id):
        self._setup_stream(stream)
        last_reclaim = 0.0
        LOG.info("Following stream=%s run_id=%s consumer=%s", stream, run_id, self.name)
        while self.running:
            if self.fixed_stream is None:
                status = self.r.hgetall(self.status_key)
                if status.get("run_id") != run_id or status.get("stream") != stream:
                    return  # Another producer run is now active.
            batch_size = self._read_batch_size(stream)
            if batch_size is None:
                time.sleep(0.2)
                continue
            if time.monotonic() - last_reclaim >= self.reclaim_every_seconds:
                self._reclaim(stream)
                last_reclaim = time.monotonic()
                if not self.running:
                    return
            response = self.r.xreadgroup(
                groupname=self.group,
                consumername=self.name,
                streams={stream: ">"},
                count=batch_size,
                block=500,
            )
            if response:
                self._process_messages(stream, response[0][1])
            # Do not exit merely because producer status stopped; pending and
            # undelivered messages may still need processing during drain.

    def run(self):
        active_run = None
        while self.running:
            try:
                if self.fixed_stream:
                    self._process_stream(self.fixed_stream, None)
                    continue
                status = self.r.hgetall(self.status_key)
                run_id, stream = status.get("run_id"), status.get("stream")
                if not run_id or not stream or (
                        status.get("status") != "running" and run_id != active_run
                ):
                    time.sleep(0.5)
                    continue
                active_run = run_id
                self._process_stream(stream, run_id)
            except redis.exceptions.RedisError:
                LOG.exception("Redis connection failed; retrying")
                time.sleep(1.0)
            except (ValueError, RuntimeError):
                # Invalid control values or other configuration errors must not
                # be silently turned into a valid-looking PPO observation.
                LOG.exception("Consumer configuration or processing error")
                time.sleep(1.0)


def main():
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
    consumer_name = os.getenv("CONSUMER_NAME") or os.getenv("HOSTNAME")
    if not consumer_name:
        raise SystemExit("Set CONSUMER_NAME to the Kubernetes Pod name")
    client = redis.Redis(
        host=os.getenv("REDIS_HOST", "redis-service"),
        port=int(os.getenv("REDIS_PORT", "6379")),
        decode_responses=True,
        socket_connect_timeout=5,
        socket_timeout=10,
    )
    consumer = Consumer(
        client=client,
        stream_prefix=os.getenv("STREAM_PREFIX", "burstgpt_stream"),
        consumer_name=consumer_name,
        group=os.getenv("GROUP_NAME", "workers"),
        reclaim_idle_ms=int(os.getenv("RECLAIM_IDLE_MS", "600000")),
        stream=os.getenv("STREAM") or None,
    )
    signal.signal(signal.SIGTERM, consumer.stop)
    signal.signal(signal.SIGINT, consumer.stop)
    try:
        consumer.run()
    finally:
        client.close()


if __name__ == "__main__":
    main()
