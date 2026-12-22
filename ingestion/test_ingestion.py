import asyncio
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

import httpx
from pydantic import ValidationError

from .__main__ import deliver
from .events import HuggingFaceCounts, Watch
from .outbox import Outbox
from .sources import SourceClient, retry_seconds

WATCH = Watch(model_id="org/model", github_repo="org/repo", arxiv_id="2501.00656")
ATOM = """<feed xmlns="http://www.w3.org/2005/Atom"><entry>
  <id>http://arxiv.org/abs/2501.00656v2</id>
  <title>A test paper</title><summary>Some evidence</summary>
  <author><name>A. Author</name></author>
  <published>2025-01-01T00:00:00Z</published>
  <updated>2025-01-02T00:00:00Z</updated>
</entry></feed>"""


class IngestionTest(unittest.IsolatedAsyncioTestCase):
    async def test_three_sources_share_model_id(self):
        def respond(request):
            if request.url.host == "huggingface.co":
                self.assertEqual(request.headers["authorization"], "Bearer test-only")
                return httpx.Response(200, json={"downloadsAllTime": 12500, "likes": 42})
            self.assertNotIn("authorization", request.headers)
            if request.url.host == "export.arxiv.org":
                return httpx.Response(200, text=ATOM)
            if request.url.path.endswith("/latest"):
                return httpx.Response(404)
            return httpx.Response(200, json={
                "full_name": "org/repo", "html_url": "https://github.com/org/repo",
                "stargazers_count": 2, "forks_count": 3, "open_issues_count": 0,
                "pushed_at": None,
            })

        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            source = SourceClient(client)
            hf, _ = await source.huggingface(WATCH, "test-only")
            gh, _ = await source.github(WATCH)
            [(paper, _)] = [item async for item in source.arxiv([WATCH])]
        self.assertEqual({hf.entity_id, gh.entity_id, paper.entity_id}, {"org/model"})
        self.assertEqual(hf.payload["downloadsAllTime"], 12500)
        self.assertIsNone(gh.payload["latest_release"])
        self.assertEqual(paper.payload["versioned_id"], "2501.00656v2")

    async def test_429_then_success(self):
        replies = iter([
            httpx.Response(429, headers={"Retry-After": "0"}),
            httpx.Response(200, json={"downloadsAllTime": 10, "likes": 0}),
        ])
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda _: next(replies))) as client:
            event, _ = await SourceClient(client).huggingface(WATCH, "")
        self.assertEqual(event.payload["downloadsAllTime"], 10)
        self.assertEqual(retry_seconds(httpx.Response(429, headers={"Retry-After": "4"}), 0), 4)

    async def test_kafka_retry_reuses_saved_id(self):
        async with httpx.AsyncClient(transport=httpx.MockTransport(
            lambda _: httpx.Response(200, json={"downloadsAllTime": 10, "likes": 0}),
        )) as client:
            event, raw = await SourceClient(client).huggingface(WATCH, "")
        tries = []

        class FakePublisher:
            def send(self, pending):
                tries.append(pending.event_id)
                if len(tries) == 1:
                    raise TimeoutError("test failure")
                return 0, 1

        with tempfile.TemporaryDirectory() as folder:
            outbox = Outbox(Path(folder) / "test.sqlite")
            with closing(outbox.connection):
                self.assertTrue(outbox.save(event, raw))
                self.assertFalse(outbox.save(event, raw))
                self.assertFalse(await deliver(outbox, FakePublisher(), asyncio.Event()))
                self.assertTrue(await deliver(outbox, FakePublisher(), asyncio.Event()))
                self.assertEqual(tries, [event.event_id, event.event_id])
                self.assertEqual(outbox.pending(), [])
                self.assertEqual(outbox.get(event.event_id), event)

    def test_missing_total_is_invalid(self):
        with self.assertRaises(ValidationError):
            HuggingFaceCounts.model_validate({"likes": 0})
