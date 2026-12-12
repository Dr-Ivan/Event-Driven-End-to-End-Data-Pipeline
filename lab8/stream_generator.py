import argparse
import csv
import json
import sys
import time
from collections import Counter
from hashlib import sha256
from itertools import islice
from pathlib import Path

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition


CSV_FIELDS = ["well_id", "well_type", "timestamp", "parameter", "value", "unit", "n_obs", "flag"]
PARTITION_COUNT = 3
DEFAULT_BATCH_SIZE = 5000
DELIVERY_TIMEOUT_SECONDS = 120
FLUSH_TIMEOUT_SECONDS = DELIVERY_TIMEOUT_SECONDS + 5
KAFKA_READ_TIMEOUT_SECONDS = 30
DIGEST_SIZE = sha256().digest_size


class TemporaryKafkaError(RuntimeError):
    pass


def positive_int(text):
    number = int(text)
    if number < 1:
        raise argparse.ArgumentTypeError("expected a positive integer")
    return number


def parse_args():
    parser = argparse.ArgumentParser(description="Publish NK well telemetry to Kafka")
    parser.add_argument("--csv", type=Path, required=True, help="path to the source CSV")
    parser.add_argument("--bootstrap-servers", default="kafka:9092")
    parser.add_argument("--topic", default="nk_well_stream")
    parser.add_argument("--start-row", type=positive_int, default=1, help="first data row, counting from 1")
    parser.add_argument("--limit", type=positive_int, help="maximum number of rows to send")
    parser.add_argument("--rate", type=int, default=0, help="messages per second, 0 removes the delay")
    parser.add_argument("--resume", action="store_true", help="verify the topic and send missing CSV rows")
    parser.add_argument(
        "--batch-size",
        type=positive_int,
        default=DEFAULT_BATCH_SIZE,
        help="number of rows per delivery confirmation batch",
    )
    args = parser.parse_args()
    if args.rate < 0:
        parser.error("--rate must be zero or a positive integer")
    if args.resume and (args.start_row != 1 or args.limit is not None):
        parser.error("--resume verifies the whole CSV and cannot be combined with a row range")
    return args


def read_rows(path, start_row, limit):
    with path.open(encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source)
        if reader.fieldnames != CSV_FIELDS:
            raise ValueError(f"unexpected CSV header: {reader.fieldnames}")

        stop = None if limit is None else start_row - 1 + limit
        selected = islice(enumerate(reader, start=1), start_row - 1, stop)
        for row_number, row in selected:
            if None in row or None in row.values():
                raise ValueError(f"CSV row {row_number} has an unexpected number of fields")
            yield row_number, row


def build_payload(row_number, row):
    if row_number % 25 == 0:
        well_id = json.dumps(row["well_id"], ensure_ascii=False)
        return f'{{"well_id":{well_id},"value":'.encode("utf-8"), "broken_json"

    kind = "original_json"
    if row_number % 10 == 0:
        row = dict(row, well_id="NK-999")
        kind = "business_error"

    payload = json.dumps(row, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return payload, kind


def source_digests(path):
    digests = bytearray()
    for row_number, row in read_rows(path, 1, None):
        payload, _ = build_payload(row_number, row)
        digests.extend(sha256(payload).digest())
    if not digests:
        raise ValueError("CSV contains no data rows")
    return digests


def read_watermarks(consumer, partitions):
    watermarks = []
    for partition in partitions:
        offsets = consumer.get_watermark_offsets(partition, timeout=KAFKA_READ_TIMEOUT_SECONDS)
        if offsets is None:
            raise TemporaryKafkaError(f"timed out reading offsets for partition {partition.partition}")
        watermarks.append(offsets)
    return watermarks


def read_published_rows(args, digests):
    expected_rows = len(digests) // DIGEST_SIZE
    published = bytearray(expected_rows + 1)
    consumer = Consumer(
        {
            "bootstrap.servers": args.bootstrap_servers,
            "group.id": "nk_well_generator_resume",
            "enable.auto.commit": False,
            "allow.auto.create.topics": False,
            "auto.offset.reset": "error",
        }
    )
    try:
        metadata = consumer.list_topics(topic=args.topic, timeout=KAFKA_READ_TIMEOUT_SECONDS)
        topic = metadata.topics.get(args.topic)
        if topic is None or topic.error is not None or set(topic.partitions) != set(range(PARTITION_COUNT)):
            raise RuntimeError(f"expected topic {args.topic} with partitions 0, 1, 2")

        partitions = [TopicPartition(args.topic, index, 0) for index in range(PARTITION_COUNT)]
        watermarks = read_watermarks(consumer, partitions)
        for partition, (first, end) in zip(partitions, watermarks):
            index = partition.partition
            capacity = (expected_rows + PARTITION_COUNT - 1 - index) // PARTITION_COUNT
            if first != 0 or not 0 <= end <= capacity:
                raise RuntimeError(f"partition {index}: unexpected offsets {first}..{end}")
            if end == 0:
                continue

            consumer.assign([partition])
            for offset in range(end):
                message = consumer.poll(KAFKA_READ_TIMEOUT_SECONDS)
                if message is None:
                    raise TemporaryKafkaError(f"timed out reading partition {index} at offset {offset}")
                if message.error() is not None:
                    raise KafkaException(message.error())
                if (message.partition(), message.offset()) != (index, offset):
                    raise RuntimeError(f"partition {index}: missing offset {offset}")

                key = message.key()
                try:
                    row_number = int(key)
                except (TypeError, ValueError) as error:
                    raise RuntimeError(f"partition {index}, offset {offset}: invalid CSV row key") from error
                if not 1 <= row_number <= expected_rows or key != str(row_number).encode("ascii"):
                    raise RuntimeError(f"partition {index}, offset {offset}: unexpected row key {key!r}")
                if (row_number - 1) % PARTITION_COUNT != index or published[row_number]:
                    raise RuntimeError(f"CSV row {row_number}: duplicate or unexpected partition")
                payload = message.value()
                start = (row_number - 1) * DIGEST_SIZE
                if payload is None or sha256(payload).digest() != digests[start : start + DIGEST_SIZE]:
                    raise RuntimeError(f"CSV row {row_number}: Kafka payload differs from the source")
                published[row_number] = 1

        if read_watermarks(consumer, partitions) != watermarks:
            raise RuntimeError("Kafka topic changed during verification. Stop other producers before resuming.")
    finally:
        consumer.close()
    return published


def send_batch(producer, topic, batch, interval):
    kinds = Counter()
    partitions = Counter()
    acknowledged_keys = []
    failures = []

    def on_delivery(error, message):
        key = (message.key() or b"?").decode("ascii")
        if error is not None:
            failures.append((error.code(), f"CSV row {key}: {error}"))
            return
        acknowledged_keys.append(key)
        partitions[message.partition()] += 1

    try:
        for row_number, row in batch:
            partition = (row_number - 1) % PARTITION_COUNT
            payload, kind = build_payload(row_number, row)
            producer.produce(
                topic,
                key=str(row_number).encode("ascii"),
                value=payload,
                partition=partition,
                on_delivery=on_delivery,
            )
            kinds[kind] += 1
            producer.poll(0)
            if failures:
                break
            if interval:
                time.sleep(interval)
    except (KafkaException, BufferError, KeyboardInterrupt) as error:
        failures.append((None, f"CSV row {row_number}: {type(error).__name__} {error}"))

    pending = producer.flush(FLUSH_TIMEOUT_SECONDS)
    confirmed = len(acknowledged_keys)
    if failures or pending or confirmed != len(batch):
        details = "; ".join(detail for _, detail in failures[:5])
        keys = ",".join(acknowledged_keys)
        report = (
            f"rows={batch[0][0]}..{batch[-1][0]} confirmed={confirmed} "
            f"pending={pending} failed={len(failures)} details={details} "
            f"acknowledged_keys={keys}"
        )
        if (pending or failures) and all(code == KafkaError._MSG_TIMED_OUT for code, _ in failures):
            raise TemporaryKafkaError(report)
        raise RuntimeError(report)

    print(f"confirmed_rows={batch[0][0]}..{batch[-1][0]}", flush=True)
    return kinds, partitions


def main():
    args = parse_args()
    rows = read_rows(args.csv, args.start_row, args.limit)
    if args.resume:
        published = read_published_rows(args, source_digests(args.csv))
        existing_rows = sum(published)
        print(f"existing_rows={existing_rows}", flush=True)
        rows = ((number, row) for number, row in rows if not published[number])

    producer = Producer(
        {
            "bootstrap.servers": args.bootstrap_servers,
            "client.id": "nk_well_generator",
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 25,
            "message.timeout.ms": DELIVERY_TIMEOUT_SECONDS * 1000,
        }
    )
    interval = 1.0 / args.rate if args.rate else 0.0
    total_kinds = Counter()
    total_partitions = Counter()

    while batch := list(islice(rows, args.batch_size)):
        kinds, partitions = send_batch(producer, args.topic, batch, interval)
        total_kinds.update(kinds)
        total_partitions.update(partitions)

    total = sum(total_partitions.values())
    if total == 0 and not args.resume:
        raise ValueError(f"no CSV rows from position {args.start_row}")

    print(
        f"sent={total} original_json={total_kinds['original_json']} "
        f"business_error={total_kinds['business_error']} broken_json={total_kinds['broken_json']}"
    )
    print("partitions=" + " ".join(f"{part}:{total_partitions[part]}" for part in range(PARTITION_COUNT)))
    if args.resume:
        total_delivered = existing_rows + total
        if total_delivered != len(published) - 1:
            raise RuntimeError(f"expected {len(published) - 1} CSV rows, verified {total_delivered}")
        print(f"total_delivered={total_delivered}")


if __name__ == "__main__":
    try:
        main()
    except TemporaryKafkaError as error:
        print(f"ERROR: {error}", file=sys.stderr)
        sys.exit(75)
    except (OSError, ValueError, RuntimeError, KafkaException) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        sys.exit(1)


