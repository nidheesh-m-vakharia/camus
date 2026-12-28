"""librdkafka's preview share consumer (KIP-932) against Camus (ADR 0026).

share_roundtrip.py <bootstrap> <topic> <group> <want> <seconds>

Joins share group <group> and prints the value of every record it is given,
one per line, with implicit acknowledgement, until <want> records arrive or
<seconds> pass with none. Then it commits and closes, leaving the group.
"""
import sys
import time

from confluent_kafka import ShareConsumer

bootstrap, topic, group, want, idle = sys.argv[1:6]
want, idle = int(want), float(idle)
consumer = ShareConsumer({"bootstrap.servers": bootstrap, "group.id": group})
consumer.subscribe([topic])
got = 0
last = time.monotonic()
while got < want and time.monotonic() - last < idle:
    for message in consumer.poll(0.5):
        if message.error():
            print(f"record: {message.error()}", file=sys.stderr)
            continue
        print(message.value().decode(), flush=True)
        got += 1
        last = time.monotonic()
consumer.commit_sync()
consumer.close()
