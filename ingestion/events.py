from datetime import datetime
from typing import Literal

from pydantic import AwareDatetime, BaseModel, Field, NonNegativeInt

Source = Literal["huggingface", "github", "arxiv"]


class Watch(BaseModel):
    model_id: str = Field(pattern=r"^[\w.-]+/[\w.-]+$")
    github_repo: str = Field(pattern=r"^[\w.-]+/[\w.-]+$")
    arxiv_id: str = Field(pattern=r"^(?:[a-z.\-]+/\d{7}|\d{4}\.\d{4,5})$")


class HuggingFaceCounts(BaseModel):
    downloadsAllTime: NonNegativeInt = Field(strict=True)
    likes: NonNegativeInt = Field(strict=True)
    createdAt: AwareDatetime | None = None
    lastModified: AwareDatetime | None = None
    pipeline_tag: str | None = None


class GitHubStats(BaseModel):
    full_name: str
    html_url: str
    stargazers_count: NonNegativeInt = Field(strict=True)
    forks_count: NonNegativeInt = Field(strict=True)
    open_issues_count: NonNegativeInt = Field(strict=True)
    pushed_at: AwareDatetime | None


class Paper(BaseModel):
    arxiv_id: str
    versioned_id: str
    title: str = Field(min_length=1)
    abstract: str = Field(min_length=1)
    authors: list[str] = Field(min_length=1)
    url: str
    published_at: AwareDatetime
    updated_at: AwareDatetime


class Event(BaseModel):
    schema_version: Literal[1] = 1
    event_id: str = Field(min_length=1)
    source: Source
    entity_id: str = Field(min_length=1)
    event_time: AwareDatetime
    ingested_at: AwareDatetime
    payload: dict


def utc_text(value: datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")
