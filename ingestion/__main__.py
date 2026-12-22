import argparse
import asyncio
import logging
import os
import signal
from contextlib import closing
from pathlib import Path
from xml.etree.ElementTree import ParseError

import httpx
from confluent_kafka import KafkaException
from pydantic import TypeAdapter

from .events import Watch
from .outbox import Outbox, Publisher
from .sources import SourceClient

LOGGER = logging.getLogger("ingestion")
SOURCES = ("huggingface", "github", "arxiv")
COLLECT_ERRORS = (httpx.HTTPError, ParseError, ValueError)


def interval(source):
    defaults = {"huggingface": 1800, "github": 3600, "arxiv": 21600}
    seconds = int(os.getenv(f"{source.upper()}_POLL_SECONDS", defaults[source]))
    if seconds < (3 if source == "arxiv" else 1):
        raise ValueError(f"{source} poll interval is too short")
    return seconds


async def collect(name, source, watches, outbox):
    def save(event, raw):
        if outbox.save(event, raw):
            LOGGER.info("saved %s", event.event_id)

    if name == "arxiv":
        try:
            count = 0
            async for event, raw in source.arxiv(watches):
                save(event, raw)
                count += 1
            return count == len(watches)
        except COLLECT_ERRORS as error:
            LOGGER.error("arxiv failed: %s", error)
            return False

    ok = True
    token = os.getenv("HF_TOKEN", "").strip()
    for watch in watches:
        try:
            if name == "huggingface":
                event, raw = await source.huggingface(watch, token)
            else:
                event, raw = await source.github(watch)
            save(event, raw)
        except COLLECT_ERRORS as error:
            LOGGER.error("%s failed for %s: %s", name, watch.model_id, error)
            ok = False
    return ok


async def deliver(outbox, publisher, stop):
    for event in outbox.pending():
        if stop.is_set():
            return False
        try:
            partition, offset = await asyncio.to_thread(publisher.send, event)
        except (RuntimeError, KafkaException, BufferError, TimeoutError) as error:
            LOGGER.warning("delivery pending for %s: %s", event.event_id, error)
            return False
        outbox.mark_delivered(event.event_id)
        LOGGER.info("sent %s to data.raw partition=%d offset=%d", event.event_id, partition, offset)
    return True


async def pause(stop, seconds):
    try:
        await asyncio.wait_for(stop.wait(), timeout=seconds)
    except TimeoutError:
        pass


async def run(args, outbox, publisher):
    stop = asyncio.Event()
    watches = TypeAdapter(list[Watch]).validate_json(Path(args.watchlist).read_bytes())
    if not watches or len({watch.model_id for watch in watches}) != len(watches):
        raise ValueError("the watchlist must contain unique model IDs")
    periods = {name: interval(name) for name in SOURCES}
    if 2 * len(watches) * 3600 / periods["github"] > 60:
        raise ValueError("increase GITHUB_POLL_SECONDS to stay within the public GitHub quota")

    async with httpx.AsyncClient(timeout=15, headers={"User-Agent": "BenchAI-ingestion/1.0"}) as client:
        source = SourceClient(client)
        if args.once:
            results = await asyncio.gather(*(collect(name, source, watches, outbox) for name in SOURCES))
            delivered = await deliver(outbox, publisher, stop)
            return 0 if all(results) and delivered else 1

        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, stop.set)

        async def poll_source(name):
            while not stop.is_set():
                await collect(name, source, watches, outbox)
                await pause(stop, periods[name])

        async def publish_pending():
            while not stop.is_set():
                await deliver(outbox, publisher, stop)
                await pause(stop, 3)

        async with asyncio.TaskGroup() as tasks:
            collectors = [tasks.create_task(poll_source(name)) for name in SOURCES]
            tasks.create_task(publish_pending())
            await stop.wait()
            for collector in collectors:
                collector.cancel()
        return 0


def main():
    parser = argparse.ArgumentParser(description="Collect BenchAI observations.")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--once", action="store_true")
    mode.add_argument("--replay", metavar="EVENT_ID")
    parser.add_argument("--watchlist", default=os.getenv("WATCHLIST_PATH", "ingestion/watchlist.json"))
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    path = Path(os.getenv("INGESTION_DB", "data/ingestion/observations.sqlite"))
    path.parent.mkdir(parents=True, exist_ok=True)
    broker = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
    outbox = Outbox(path)
    with closing(outbox.connection):
        publisher = Publisher(broker)
        if args.replay:
            try:
                event = outbox.get(args.replay)
            except ValueError as error:
                parser.error(str(error))
            partition, offset = publisher.send(event)
            outbox.mark_delivered(event.event_id)
            LOGGER.info("replayed %s to data.raw partition=%d offset=%d", event.event_id, partition, offset)
            return 0
        return asyncio.run(run(args, outbox, publisher))


if __name__ == "__main__":
    raise SystemExit(main())
