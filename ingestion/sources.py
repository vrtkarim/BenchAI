import asyncio
import json
import logging
import re
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from urllib.parse import urlsplit
from xml.etree import ElementTree

import httpx

from .events import Event, GitHubStats, HuggingFaceCounts, Paper, Source, Watch, utc_text

ATOM = {"atom": "http://www.w3.org/2005/Atom"}
GITHUB = "https://api.github.com"
HUGGINGFACE = "https://huggingface.co/api/models"
ARXIV = "https://export.arxiv.org/api/query"
LOGGER = logging.getLogger(__name__)


def retry_seconds(response: httpx.Response | None, attempt: int) -> float:
    now = datetime.now(timezone.utc)
    if response is not None:
        value = response.headers.get("Retry-After", "")
        if value.isdecimal():
            return int(value)
        if value:
            try:
                when = parsedate_to_datetime(value)
                return max(0, (when - now).total_seconds())
            except (TypeError, ValueError, OverflowError):
                pass
        if response.headers.get("X-RateLimit-Remaining") == "0":
            reset = response.headers.get("X-RateLimit-Reset", "")
            if reset.isdecimal():
                return max(0, int(reset) - now.timestamp() + 1)
    return 2 ** attempt


class SourceClient:
    def __init__(self, client: httpx.AsyncClient):
        self.client = client

    async def get(self, url, *, spacing=0.0, optional=False, **kwargs):
        for attempt in range(3):
            response = None
            try:
                response = await self.client.get(url, **kwargs)
                if optional and response.status_code == 404:
                    return None
                limited = response.status_code == 403 and (
                    response.headers.get("X-RateLimit-Remaining") == "0"
                    or "Retry-After" in response.headers
                )
                retryable = limited or response.status_code in {429, 500, 502, 503, 504}
                if not retryable or attempt == 2:
                    response.raise_for_status()
                    return response
            except httpx.TransportError:
                if attempt == 2:
                    raise

            wait = max(spacing, retry_seconds(response, attempt))
            LOGGER.warning("retrying %s in %.1fs", urlsplit(url).netloc, wait)
            await asyncio.sleep(wait)

    async def huggingface(self, watch: Watch, token: str):
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        response = await self.get(
            f"{HUGGINGFACE}/{watch.model_id}",
            params={"expand": ["downloadsAllTime", "likes", "createdAt", "lastModified", "pipeline_tag"]},
            headers=headers,
        )
        now = datetime.now(timezone.utc)
        payload = HuggingFaceCounts.model_validate(response.json()).model_dump(mode="json")
        return snapshot("huggingface", watch.model_id, now, payload), response.text

    async def github(self, watch: Watch):
        url = f"{GITHUB}/repos/{watch.github_repo}"
        response = await self.get(url, headers={"Accept": "application/vnd.github+json"})
        now = datetime.now(timezone.utc)
        repository = response.json()
        payload = GitHubStats.model_validate(repository).model_dump(mode="json")
        latest = await self.get(
            f"{url}/releases/latest", headers={"Accept": "application/vnd.github+json"},
            optional=True,
        )
        release = latest.json() if latest else None
        payload["latest_release"] = (
            {field: release.get(field) for field in ("tag_name", "published_at", "html_url")}
            if release else None
        )
        raw = json.dumps({"repository": repository, "latest_release": release})
        return snapshot("github", watch.model_id, now, payload), raw

    async def arxiv(self, watches: list[Watch]):
        ids = list(dict.fromkeys(watch.arxiv_id for watch in watches))
        response = await self.get(
            ARXIV, params={"id_list": ",".join(ids), "max_results": len(ids)}, spacing=3,
        )
        now = datetime.now(timezone.utc)
        papers = extract_papers(response.content, set(ids))
        for watch in watches:
            result = papers.get(watch.arxiv_id)
            if result is None:
                LOGGER.warning("arxiv returned no entry for %s", watch.arxiv_id)
                continue
            paper, raw = result
            yield Event(
                event_id=f"arxiv:{watch.model_id}:{paper.versioned_id}:{utc_text(paper.updated_at)}",
                source="arxiv", entity_id=watch.model_id, event_time=paper.published_at,
                ingested_at=now, payload=paper.model_dump(mode="json"),
            ), raw


def snapshot(source: Source, model_id: str, now: datetime, payload: dict):
    return Event(
        event_id=f"{source}:{model_id}:{utc_text(now)}", source=source,
        entity_id=model_id, event_time=now, ingested_at=now, payload=payload,
    )


def extract_papers(content: bytes, ids: set[str]):
    results = {}
    for entry in ElementTree.fromstring(content).findall("atom:entry", ATOM):
        link = entry.findtext("atom:id", "", ATOM).strip()
        versioned_id = urlsplit(link).path.removeprefix("/abs/")
        arxiv_id = re.sub(r"v\d+$", "", versioned_id)
        if arxiv_id not in ids:
            continue
        paper = Paper(
            arxiv_id=arxiv_id, versioned_id=versioned_id,
            title=" ".join(entry.findtext("atom:title", "", ATOM).split()),
            abstract=" ".join(entry.findtext("atom:summary", "", ATOM).split()),
            authors=[author.text.strip() for author in entry.findall("atom:author/atom:name", ATOM) if author.text],
            url=f"https://arxiv.org/abs/{versioned_id}",
            published_at=entry.findtext("atom:published", "", ATOM),
            updated_at=entry.findtext("atom:updated", "", ATOM),
        )
        results[arxiv_id] = (paper, ElementTree.tostring(entry, encoding="unicode"))
    return results
