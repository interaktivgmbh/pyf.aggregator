"""Tests for the shared GitHub client (github_client.py).

Network is mocked with the ``responses`` library: the batched GraphQL endpoint and the
per-repo REST contributors endpoint. Covers repo-URL parsing, stat mapping (incl. the
issues+PRs open-issue count and ISO date parsing), missing repos, contributors, and
rate-limit handling.
"""

import time

import pytest
import responses

from pyf.aggregator import github_client as gc
from pyf.aggregator.github_client import (
    GitHubClient,
    GitHubRateLimitError,
    parse_repo_identifier,
    repo_identifier_from_data,
)


def make_client():
    # explicit token (GraphQL needs auth) and no throttle delay for fast tests
    return GitHubClient(token="test-token", request_delay=0)


def repo_node(**overrides):
    node = {
        "url": "https://github.com/plone/plone.api",
        "stargazerCount": 500,
        "watchers": {"totalCount": 50},
        "issues": {"totalCount": 8},
        "pullRequests": {"totalCount": 2},
        "updatedAt": "2023-06-15T12:30:00Z",
        "isArchived": False,
    }
    node.update(overrides)
    return node


class TestParseRepoIdentifier:
    @pytest.mark.parametrize(
        "url,expected",
        [
            ("https://github.com/plone/plone.api", "plone/plone.api"),
            ("http://github.com/plone/plone.api", "plone/plone.api"),
            ("www.github.com/plone/plone.api", "plone/plone.api"),
            ("https://github.com/plone/plone.api/tree/main/docs", "plone/plone.api"),
            ("git://github.com/plone/plone.api.git", "plone/plone.api"),
            ("git+https://github.com/plone/plone.api.git", "plone/plone.api"),
            ("git+ssh://git@github.com/plone/plone.api.git", "plone/plone.api"),
            ("git@github.com:plone/plone.api.git", "plone/plone.api"),
        ],
    )
    def test_formats(self, url, expected):
        assert parse_repo_identifier(url) == expected

    def test_non_github_returns_none(self):
        assert parse_repo_identifier("https://readthedocs.io/plone.api") is None

    def test_empty_returns_none(self):
        assert parse_repo_identifier(None) is None
        assert parse_repo_identifier("") is None


class TestRepoIdentifierFromData:
    def test_home_page(self):
        assert (
            repo_identifier_from_data(
                {"home_page": "https://github.com/plone/plone.api"}
            )
            == "plone/plone.api"
        )

    def test_repository_url_npm(self):
        data = {"repository_url": "git+https://github.com/plone/volto.git"}
        assert repo_identifier_from_data(data) == "plone/volto"

    def test_project_urls(self):
        data = {"project_urls": {"Source": "https://github.com/plone/plone.restapi"}}
        assert repo_identifier_from_data(data) == "plone/plone.restapi"

    def test_priority_home_page_first(self):
        data = {
            "home_page": "https://github.com/a/first",
            "project_urls": {"Source": "https://github.com/b/second"},
        }
        assert repo_identifier_from_data(data) == "a/first"

    def test_none_when_absent(self):
        assert repo_identifier_from_data({"name": "x"}) is None


class TestAvailable:
    def test_with_token(self):
        assert GitHubClient(token="x").available() is True

    def test_without_token(self):
        assert GitHubClient(token="").available() is False


class TestFetchRepos:
    @responses.activate
    def test_maps_stats_and_open_issues_includes_prs(self):
        responses.add(
            responses.POST,
            gc.GITHUB_GRAPHQL_URL,
            json={"data": {"r0": repo_node()}},
            status=200,
        )
        result = make_client().fetch_repos(["plone/plone.api"])

        github = result["plone/plone.api"]["github"]
        assert github["stars"] == 500
        assert github["watchers"] == 50
        # open_issues = issues(8) + pullRequests(2), matching the old REST open_issues count
        assert github["open_issues"] == 10
        assert github["gh_url"] == "https://github.com/plone/plone.api"
        assert github["is_archived"] is False
        assert github["updated"].year == 2023
        assert github["updated"].month == 6

    @responses.activate
    def test_missing_repo_is_omitted(self):
        # GraphQL returns a null node + an error for an unresolvable repo
        responses.add(
            responses.POST,
            gc.GITHUB_GRAPHQL_URL,
            json={
                "data": {"r0": None},
                "errors": [{"message": "Could not resolve to a Repository"}],
            },
            status=200,
        )
        result = make_client().fetch_repos(["ghost/missing"])
        assert result == {}

    @responses.activate
    def test_batches_in_two_graphql_calls(self, monkeypatch):
        monkeypatch.setattr(gc, "GITHUB_BATCH_SIZE", 2)
        responses.add(
            responses.POST,
            gc.GITHUB_GRAPHQL_URL,
            json={"data": {"r0": repo_node(), "r1": repo_node()}},
            status=200,
        )
        responses.add(
            responses.POST,
            gc.GITHUB_GRAPHQL_URL,
            json={"data": {"r0": repo_node()}},
            status=200,
        )
        result = make_client().fetch_repos(["a/one", "b/two", "c/three"])

        assert set(result) == {"a/one", "b/two", "c/three"}
        # two POSTs to the GraphQL endpoint (batch size 2 -> 2 + 1)
        graphql_calls = [
            c for c in responses.calls if c.request.url == gc.GITHUB_GRAPHQL_URL
        ]
        assert len(graphql_calls) == 2

    @responses.activate
    def test_with_contributors_fetches_rest(self):
        responses.add(
            responses.POST,
            gc.GITHUB_GRAPHQL_URL,
            json={"data": {"r0": repo_node()}},
            status=200,
        )
        responses.add(
            responses.GET,
            "https://api.github.com/repos/plone/plone.api/contributors",
            json=[
                {"login": "timo", "avatar_url": "https://a/1", "contributions": 150},
                {
                    "login": "davisagli",
                    "avatar_url": "https://a/2",
                    "contributions": 120,
                },
            ],
            status=200,
        )
        result = make_client().fetch_repos(["plone/plone.api"], with_contributors=True)

        contributors = result["plone/plone.api"]["github"]["contributors"]
        assert len(contributors) == 2
        assert contributors[0] == {
            "username": "timo",
            "avatar_url": "https://a/1",
            "contributions": 150,
        }


class TestFetchContributors:
    @responses.activate
    def test_limits_to_five(self):
        payload = [
            {"login": f"u{i}", "avatar_url": f"https://a/{i}", "contributions": 100 - i}
            for i in range(10)
        ]
        responses.add(
            responses.GET,
            "https://api.github.com/repos/plone/plone.api/contributors",
            json=payload,
            status=200,
        )
        result = make_client().fetch_contributors("plone/plone.api")
        assert len(result) == 5
        assert result[0]["username"] == "u0"

    @responses.activate
    def test_empty_on_404(self):
        responses.add(
            responses.GET,
            "https://api.github.com/repos/ghost/missing/contributors",
            status=404,
        )
        assert make_client().fetch_contributors("ghost/missing") == []


class TestRateLimit:
    @responses.activate
    def test_raises_when_wait_disabled(self):
        responses.add(
            responses.POST,
            gc.GITHUB_GRAPHQL_URL,
            status=403,
            headers={
                "X-RateLimit-Remaining": "0",
                "X-RateLimit-Reset": str(int(time.time()) + 1),
            },
        )
        client = GitHubClient(token="x", wait_on_rate_limit=False, request_delay=0)
        with pytest.raises(GitHubRateLimitError):
            client.fetch_repos(["plone/plone.api"])

    @responses.activate
    def test_waits_then_succeeds_when_enabled(self):
        responses.add(
            responses.POST,
            gc.GITHUB_GRAPHQL_URL,
            status=429,
            headers={"Retry-After": "1"},
        )
        responses.add(
            responses.POST,
            gc.GITHUB_GRAPHQL_URL,
            json={"data": {"r0": repo_node()}},
            status=200,
        )
        client = GitHubClient(token="x", wait_on_rate_limit=True, request_delay=0)
        result = client.fetch_repos(["plone/plone.api"])
        assert "plone/plone.api" in result

    @responses.activate
    def test_plain_403_not_treated_as_rate_limit(self):
        # 403 without rate-limit headers -> ordinary failure, repo omitted, no raise
        responses.add(responses.POST, gc.GITHUB_GRAPHQL_URL, status=403)
        client = GitHubClient(token="x", wait_on_rate_limit=False, request_delay=0)
        assert client.fetch_repos(["plone/plone.api"]) == {}
