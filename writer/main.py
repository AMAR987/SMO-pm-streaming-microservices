import asyncio
import logging
from collections import deque
from logging import config

from confluent_kafka import TopicPartition

from config import WRITER_CONFIG
from util import (
    MemoryBuffer,
    transform_kafka_message,
    initialize_kafka,
    handle_kafka_error,
    initialize_influx_client,
    initialize_write_api,
    write_to_influx,
    commit_kafka_offsets,
    close_kafka_consumer,
    close_influx_resources,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)

logger = logging.getLogger(__name__)

class CommitState:

    def __init__(self):
        self.pending_acks = deque()
        self.last_committed_next = {}


async def collect_pending_acks(ack_queue, commit_state):
    while True:
        try:
            ack = ack_queue.get_nowait()
        except asyncio.QueueEmpty:
            break

        commit_state.pending_acks.append(ack)
        ack_queue.task_done()


async def get_message_batch(memory_buffer, batch_size, wait_ms=50):
    batch = [await memory_buffer.get()]

    deadline = asyncio.get_running_loop().time() + (
        wait_ms / 1000
    )

    while len(batch) < batch_size:
        remaining = deadline - asyncio.get_running_loop().time()

        if remaining <= 0:
            break

        try:
            message_data = await asyncio.wait_for(
                memory_buffer.get(),
                timeout=remaining,
            )
        except asyncio.TimeoutError:
            break

        batch.append(message_data)

    return batch

async def write_batch_with_retry(write_api, batch, config):
    messages = [item["message"] for item in batch]

    while True:
        success = await write_to_influx(
            write_api,
            messages,
            config,
        )

        if success:
            return

        print(
            f"[INFLUX] Batch write failed for "
            f"{len(batch)} messages. Retrying...",
            flush=True,
        )

        await asyncio.sleep(config.get("retry_delay", 5))


async def kafka_consumer(memory_buffer, ack_queue, commit_state, config):
    consumer = None

    try:
        print("[KAFKA] Initializing consumer...", flush=True)
        consumer = initialize_kafka(config)
        await consumer.subscribe([config["kafka_topic"]])

        print(
            f"[KAFKA] Subscribed to {config['kafka_topic']}",
            flush=True,
        )

        while True:

            await collect_pending_acks(ack_queue, commit_state)

            pending_snapshot = list(commit_state.pending_acks)
            offsets_by_partition = {}

            for ack in pending_snapshot:
                key = (ack["topic"], ack["partition"])
                next_offset = ack["offset"] + 1

                last_committed = (
                    commit_state.last_committed_next.get(key, -1)
                )

                if next_offset <= last_committed:
                   
                    continue

                current = offsets_by_partition.get(key, -1)

                if next_offset > current:

                    offsets_by_partition[key] = next_offset

            offsets_to_commit = [
                TopicPartition(topic, partition, next_offset)
                for (topic, partition), next_offset
                in offsets_by_partition.items()
            ]

            try:
                if offsets_to_commit:
                    await commit_kafka_offsets(consumer, offsets_to_commit)

                    for key, next_offset in offsets_by_partition.items():
                        commit_state.last_committed_next[key] = next_offset

                    logger.info(
                        "[N-WRITER] Grouped Kafka commit succeeded: %s partitions, %s acknowledgements",
                        len(offsets_to_commit),
                        len(pending_snapshot),
                    )

                for _ in pending_snapshot:
                    commit_state.pending_acks.popleft()

            except asyncio.CancelledError:
                raise
            except Exception as error:
                print(
                    f"[KAFKA] Grouped commit failed: {error}. "
                    "Keeping acknowledgements for retry.",
                    flush=True,
                )
                await asyncio.sleep(config.get("retry_delay", 5))

                continue


            
            try:
                records = await consumer.consume(
                    num_messages=config.get("kafka_batch_size", 50),
                    timeout=config.get("poll_timeout", 1.0),
                )

                if not records:
                    continue

                chunk_size = config.get("kafka_chunk_size", 50)

                total_messages = len(records)
                total_chunks = (
                    total_messages + chunk_size - 1
                ) // chunk_size

                logger.info(
                    "[KAFKA] Dispatching batch | total_messages=%s | "
                    "total_chunks=%s | chunk_size=%s",
                    total_messages,
                    total_chunks,
                    chunk_size,
                )

                for record in records:

                    if record.error():
                        handle_kafka_error(record.error())
                        continue

                    raw_value = record.value()

                    if raw_value is None:
                        print(
                            f"[KAFKA] Received null message; skipping "
                            f"topic={record.topic()} "
                            f"partition={record.partition()} "
                            f"offset={record.offset()}",
                            flush=True,
                        )
                        continue

                    raw_message = raw_value.decode(
                        "utf-8",
                        errors="replace"
                    )

                    logger.debug(
                        "[KAFKA] Raw message received: %r",
                        raw_message
                    )

                    try:
                        transformed_message = transform_kafka_message(
                            raw_message
                        )
                    except (ValueError, KeyError, TypeError) as error:
                        print(
                            f"[TRANSFORM] Invalid Kafka message: {error}",
                            flush=True
                        )
                        continue

                    logger.debug(
                        "[TRANSFORMED] %s",
                        transformed_message
                    )

                    message_data = {
                        "message": transformed_message,
                        "topic": record.topic(),
                        "partition": record.partition(),
                        "offset": record.offset(),
                    }

                    logger.info(
                        "[KAFKA] Received "
                        "topic=%s partition=%s offset=%s",
                        record.topic(),
                        record.partition(),
                        record.offset(),
                    )

                    await memory_buffer.put(message_data)

            except asyncio.CancelledError:
                raise

            except Exception as error:
                handle_kafka_error(error)
                raise

    finally:
        await close_kafka_consumer(consumer)


async def influx_writer(memory_buffer, ack_queue, config):
    client = None
    write_api = None

    try:
        print("[INFLUX] Initializing client...", flush=True)

        client = initialize_influx_client(config)
        write_api = initialize_write_api(client, config)

        print("[INFLUX] Writer initialized.", flush=True)

        batch_size = config.get("batch_size", 100)

        while True:
            batch = await get_message_batch(
                memory_buffer,
                batch_size,
                config.get("batch_wait_ms", 50),
            )


            try:
                await write_batch_with_retry(
                    write_api,
                    batch,
                    config,
                )

                logger.info(
                    "[INFLUX] Batch write succeeded: %s messages",
                    len(batch),
                )

                for item in batch:
                    await ack_queue.put({
                        "topic": item["topic"],
                        "partition": item["partition"],
                        "offset": item["offset"],
                    })


            except asyncio.CancelledError:
                raise

            finally:
                for _ in batch:
                    memory_buffer.task_done()

    finally:
        await close_influx_resources(client, write_api)

async def supervisor(memory_buffer, ack_queue, commit_state, config):
    restart_delay = config.get("restart_delay", 5)
    health_interval = config.get("health_check_interval", 10)

    kafka_task = asyncio.create_task(
        kafka_consumer(
            memory_buffer, ack_queue, commit_state, config
        ),
        name="kafka_consumer",
    )

    writer_task = asyncio.create_task(
        influx_writer(memory_buffer, ack_queue, config),
        name="influx_writer",
    )

    while True:
        done, _ = await asyncio.wait(
            [kafka_task, writer_task],
            timeout=health_interval,
            return_when=asyncio.FIRST_COMPLETED,
        )

        if not done:
            print(
                f"[SUPERVISOR] Heartbeat: "
                f"kafka_consumer={'running' if not kafka_task.done() else 'stopped'}, "
                f"influx_writer={'running' if not writer_task.done() else 'stopped'}",
                flush=True,
            )
            continue

        if kafka_task in done:
            try:
                kafka_task.result()
                print(
                    "[SUPERVISOR] Kafka consumer exited unexpectedly.",
                    flush=True,
                )
            except asyncio.CancelledError:
                raise
            except Exception as error:
                print(
                    f"[SUPERVISOR] Kafka consumer stopped: {error}",
                    flush=True,
                )

            await asyncio.sleep(restart_delay)

            kafka_task = asyncio.create_task(
                kafka_consumer(
                    memory_buffer, ack_queue, commit_state, config
                ),
                name="kafka_consumer",
            )
            print(
                "[SUPERVISOR] Kafka consumer restarted.",
                flush=True,
            )

        if writer_task in done:
            try:
                writer_task.result()
                print(
                    "[SUPERVISOR] InfluxDB writer exited unexpectedly.",
                    flush=True,
                )
            except asyncio.CancelledError:
                raise
            except Exception as error:
                print(
                    f"[SUPERVISOR] InfluxDB writer stopped: {error}",
                    flush=True,
                )

            await asyncio.sleep(restart_delay)

            writer_task = asyncio.create_task(
                influx_writer(memory_buffer, ack_queue, config),
                name="influx_writer",
            )
            print(
                "[SUPERVISOR] InfluxDB writer restarted.",
                flush=True,
            )


async def main(config):

    memory_buffer = MemoryBuffer(
        maxsize=config.get("buffer_size", 10000)
    )
    ack_queue = asyncio.Queue()
    commit_state = CommitState()

    await supervisor(
        memory_buffer, ack_queue, commit_state, config
    )


if __name__ == "__main__":
    print("Starting N-Writer...", flush=True)
    print("Kafka topic:", WRITER_CONFIG["kafka_topic"], flush=True)
    print("InfluxDB URL:", WRITER_CONFIG["url"], flush=True)
    asyncio.run(main(WRITER_CONFIG))
