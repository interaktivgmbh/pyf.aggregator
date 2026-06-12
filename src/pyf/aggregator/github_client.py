"""Shared GitHub client — batched GraphQL stats + REST contributors.

One place for everything GitHub, used by both the ``pyfa github`` enricher
(:mod:`pyf.aggregator.enrichers.github`) and the Celery ``update_github`` task
(:mod:`pyf.aggregator.queue`). Repository stats (stars, watchers, open issues, last
update) are fetched in batches of up to :data:`GITHUB_BATCH_SIZE` repos through a single
GraphQL query — far fewer requests than one REST call per repo. The top contributors are
not exposed by GraphQL, so they are fetched per repo through the REST contributors
endpoint (the same one call as before).

GraphQL requires authentication: without a token the client is unavailable and callers
skip enrichment. ``wait_on_rate_limit`` controls behaviour on HTTP 403/429: the bulk
enricher waits for the reset and retries (long-running, fine to block); the Celery task
disables it and re-queues itself instead of blocking a worker.

Documentation lives in the project README; field-mapping rationale is noted inline.
"""

import os
import re
import time
from datetime import datetime

import requests

from pyf.aggregator.logger import logger

GITHUB_TOKEN = os.getenv("GITHUB_TOKEN")
# GitHub API rate limits: 5000 req/hour authenticated. Default 0.75s delay between the
# per-repo REST contributor calls keeps us comfortably under the limit.
GITHUB_REQUEST_DELAY = float(os.getenv("GITHUB_REQUEST_DELAY", 0.75))

GITHUB_API_URL = "https://api.github.com"
GITHUB_GRAPHQL_URL = f"{GITHUB_API_URL}/graphql"
GITHUB_BATCH_SIZE = 50
GITHUB_CONTRIBUTORS_LIMIT = 5

HTTP_RETRIES = 3
HTTP_BACKOFF_SECONDS = 2.0
RETRYABLE_STATUS = (500, 502, 503, 504)
RATE_LIMIT_STATUS = (403, 429)
USER_AGENT = "pyf.aggregator (+https://github.com/collective/pyf.aggregator)"

# Repository stats requested per repo in the batched GraphQL query.
# open_issues is rebuilt as issues + pull requests to match the REST `open_issues` count
# (which includes PRs) that this project has always stored; updatedAt maps to the former
# repo.updated_at so the github_updated timestamp keeps its meaning.
_REPO_FIELDS = (
    "url stargazerCount watchers { totalCount } "
    "issues(states: OPEN) { totalCount } pullRequests(states: OPEN) { totalCount } "
    "updatedAt isArchived"
)

# Repo-URL patterns (single source, previously duplicated in the enricher and the queue).
_GITHUB_URL_PATTERNS = (
    re.compile(r"^(http[s]{0,1}:\/\/|www\.)github\.com/(.+/.+)"),
    re.compile(r"^git:\/\/github\.com/([^/]+/[^/]+?)(?:\.git)?$"),
    re.compile(r"^git\+https:\/\/github\.com/([^/]+/[^/]+?)(?:\.git)?$"),
    re.compile(r"^git\+ssh:\/\/git@github\.com[:/]([^/]+/[^/]+?)(?:\.git)?$"),
    re.compile(r"^git@github\.com[:/]([^/]+/[^/]+?)(?:\.git)?$"),
)


class GitHubError(Exception):
    """Base error for GitHub client failures."""


class GitHubRateLimitError(GitHubError):
    """Raised when a request hits a rate limit and ``wait_on_rate_limit`` is disabled."""


def parse_repo_identifier(url):
    """Extract an ``owner/repo`` identifier from a GitHub URL, or ``None``."""
    if not url:
        return None

    for pattern in _GITHUB_URL_PATTERNS:
        match = pattern.match(url)
        if match:
            tail = match.groups()[-1]
            parts = tail.split("/")
            return "/".join(parts[0:2])

    return None


def repo_identifier_from_data(data):
    """Find the first GitHub ``owner/repo`` identifier in a package document.

    Checks home_page, project_url, url, the npm-style repository_url, and every
    project_urls value, in that order.
    """
    urls = [
        data.get("home_page"),
        data.get("project_url"),
        data.get("url"),
        data.get("repository_url"),  # npm packages often carry this
    ] + list((data.get("project_urls") or {}).values())

    for url in urls:
        identifier = parse_repo_identifier(url)
        if identifier:
            return identifier

    logger.info(f"no github url repository found for {data.get('name')}")
    return None


def _split_identifier(identifier):
    owner, _, name = identifier.partition("/")
    return owner, name


def _escape(value):
    return value.replace("\\", "\\\\").replace('"', '\\"')


class GitHubClient:
    """Batched GraphQL repo stats + per-repo REST contributors."""

    def __init__(self, token=None, wait_on_rate_limit=True, request_delay=None):
        self.token = token if token is not None else GITHUB_TOKEN
        self.wait_on_rate_limit = wait_on_rate_limit
        self.request_delay = (
            request_delay if request_delay is not None else GITHUB_REQUEST_DELAY
        )
        self._last_request = 0.0

    def available(self):
        """GraphQL requires a token; callers should skip enrichment when this is False."""
        return bool(self.token)

    def fetch_repos(self, identifiers, with_contributors=False):
        """Return ``{identifier: {"github": {...}}}`` for the given ``owner/repo`` names.

        Identifiers that GitHub cannot resolve are omitted from the result (the caller
        treats a missing entry as "no GitHub data"). Repos are queried in batches of
        :data:`GITHUB_BATCH_SIZE`; contributors (when requested) are fetched per repo.
        """
        unique = list(dict.fromkeys(i for i in identifiers if i))
        result = {}

        for start in range(0, len(unique), GITHUB_BATCH_SIZE):
            batch = unique[start : start + GITHUB_BATCH_SIZE]
            nodes = self._graphql_batch(batch)

            for identifier in batch:
                node = nodes.get(identifier)
                if not node:
                    continue

                github = self._node_to_stats(node)
                if with_contributors:
                    github["contributors"] = self.fetch_contributors(identifier)

                result[identifier] = {"github": github}

        return result

    def fetch_repo(self, identifier, with_contributors=True):
        """Convenience single-repo fetch; returns ``{"github": {...}}`` or ``{}``."""
        return self.fetch_repos([identifier], with_contributors=with_contributors).get(
            identifier, {}
        )

    @staticmethod
    def _node_to_stats(node):
        issues = (node.get("issues") or {}).get("totalCount") or 0
        pulls = (node.get("pullRequests") or {}).get("totalCount") or 0

        return {
            "stars": node.get("stargazerCount") or 0,
            "watchers": (node.get("watchers") or {}).get("totalCount") or 0,
            "open_issues": issues + pulls,
            "updated": _parse_iso(node.get("updatedAt")),
            "gh_url": node.get("url"),
            "is_archived": bool(node.get("isArchived")),
        }

    def _build_query(self, batch):
        fields = "\n".join(
            'r%d: repository(owner: "%s", name: "%s") { %s }'
            % (index, _escape(owner), _escape(name), _REPO_FIELDS)
            for index, (owner, name) in enumerate(_split_identifier(i) for i in batch)
        )
        return "query {\n%s\n}" % fields

    def _graphql_batch(self, batch):
        """Run one GraphQL query for ``batch``; return ``{identifier: node}`` (null nodes dropped)."""
        payload = {"query": self._build_query(batch)}
        data = self._request("POST", GITHUB_GRAPHQL_URL, json=payload)

        if not data:
            return {}

        for error in data.get("errors") or []:
            # Per-repo errors (missing repo, SAML, forbidden token) — log once, keep going.
            message = error.get("message")
            if message:
                logger.warning(f"GitHub GraphQL: {message}")

        payload_data = data.get("data") or {}
        resolved = {}
        for index, identifier in enumerate(batch):
            node = payload_data.get("r%d" % index)
            if node:
                resolved[identifier] = node

        return resolved

    def fetch_contributors(self, identifier, limit=GITHUB_CONTRIBUTORS_LIMIT):
        """Top ``limit`` contributors as ``{username, avatar_url, contributions}`` dicts."""
        owner, name = _split_identifier(identifier)
        url = f"{GITHUB_API_URL}/repos/{owner}/{name}/contributors"
        data = self._request("GET", url, params={"per_page": limit, "anon": "false"})

        if not isinstance(data, list):
            return []

        return [
            {
                "username": entry.get("login"),
                "avatar_url": entry.get("avatar_url"),
                "contributions": entry.get("contributions"),
            }
            for entry in data[:limit]
            if entry.get("login")
        ]

    def _headers(self):
        headers = {"User-Agent": USER_AGENT, "Accept": "application/vnd.github+json"}
        if self.token:
            headers["Authorization"] = f"bearer {self.token}"
        return headers

    def _throttle(self):
        elapsed = time.time() - self._last_request
        if elapsed < self.request_delay:
            time.sleep(self.request_delay - elapsed)
        self._last_request = time.time()

    def _request(self, method, url, json=None, params=None):
        """Retrying request; returns parsed JSON, or ``None`` on persistent non-rate failure.

        On 403/429 either waits for the reset and retries (``wait_on_rate_limit``) or raises
        :class:`GitHubRateLimitError` so a caller (the Celery task) can re-queue instead.
        """
        for attempt in range(1, HTTP_RETRIES + 1):
            self._throttle()
            try:
                response = requests.request(
                    method,
                    url,
                    json=json,
                    params=params,
                    headers=self._headers(),
                    timeout=30,
                )
            except requests.RequestException as error:
                if attempt == HTTP_RETRIES:
                    logger.warning(f"{method} {url} failed: {error}")
                    return None
                time.sleep(HTTP_BACKOFF_SECONDS * attempt)
                continue

            status = response.status_code

            if status == 404:
                return None

            if 200 <= status < 300:
                try:
                    return response.json()
                except ValueError as error:
                    logger.warning(f"{method} {url} returned invalid JSON: {error}")
                    return None

            if status in RATE_LIMIT_STATUS and _is_rate_limited(response):
                self._handle_rate_limit(response, method, url)
                continue

            if status in RETRYABLE_STATUS and attempt < HTTP_RETRIES:
                time.sleep(HTTP_BACKOFF_SECONDS * attempt)
                continue

            logger.warning(f"{method} {url} failed: HTTP {status}")
            return None

        return None

    def _handle_rate_limit(self, response, method, url):
        wait = _rate_limit_wait_seconds(response)
        if not self.wait_on_rate_limit:
            raise GitHubRateLimitError(
                f"{method} {url}: rate limited (HTTP {response.status_code})"
            )
        logger.info(
            f"GitHub rate limit hit; waiting {int(wait)}s before retrying {method} {url}"
        )
        time.sleep(wait)


def _is_rate_limited(response):
    """True if a 403/429 is a rate limit (vs an ordinary forbidden response)."""
    if response.status_code == 429:
        return True
    if response.headers.get("Retry-After"):
        return True
    return response.headers.get("X-RateLimit-Remaining") == "0"


def _rate_limit_wait_seconds(response, default=60.0, cap=3600.0):
    """Seconds to wait from Retry-After or X-RateLimit-Reset; bounded to [1, cap]."""
    retry_after = response.headers.get("Retry-After")
    if retry_after:
        try:
            return max(1.0, min(cap, float(retry_after)))
        except ValueError:
            pass

    reset = response.headers.get("X-RateLimit-Reset")
    if reset:
        try:
            return max(1.0, min(cap, float(reset) - time.time()))
        except ValueError:
            pass

    return default


def _parse_iso(value):
    """Parse a GraphQL ISO-8601 ``DateTime`` into a tz-aware datetime, or ``None``."""
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (ValueError, TypeError):
        return None
