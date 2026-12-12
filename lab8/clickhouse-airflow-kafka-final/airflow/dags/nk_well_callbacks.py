import logging
from collections import defaultdict


LOGGER = logging.getLogger("airflow.task")


def signal_on_message(message):
    signal = {
        "topic": message.topic(),
        "partition": message.partition(),
        "offset": message.offset(),
    }
    LOGGER.info("Kafka signal: %s", signal)
    return signal


def log_microbatch(messages):
    offsets_by_partition = defaultdict(list)
    for message in messages:
        error = message.error()
        if error is not None:
            raise RuntimeError(f"Kafka read error: {error}")
        offsets_by_partition[message.partition()].append(message.offset())

    details = {
        partition: {"count": len(offsets), "first": min(offsets), "last": max(offsets)}
        for partition, offsets in sorted(offsets_by_partition.items())
    }
    LOGGER.info("Kafka microbatch: messages=%d offsets=%s", len(messages), details)
