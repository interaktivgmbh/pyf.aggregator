"""Tests for the BigQuery enumeration client (bigquery.py).

The BigQuery REST API is mocked with ``responses``. Covers environment configuration
(project/token/gcloud fallback), result parsing, job polling, pagination, and graceful
failure (empty list so the caller falls back to the Simple index).
"""

import responses

from pyf.aggregator import bigquery as bq
from pyf.aggregator.bigquery import BigQueryClient

QUERY_URL = bq.BIGQUERY_QUERY_URL.format(project="proj")
RESULTS_URL = bq.BIGQUERY_RESULTS_URL.format(project="proj", job_id="job1")


def row(name):
    return {"f": [{"v": name}]}


class TestFromEnv:
    def test_none_without_project(self, monkeypatch):
        for name in bq.BIGQUERY_PROJECT_ENV:
            monkeypatch.delenv(name, raising=False)
        assert BigQueryClient.from_env() is None

    def test_builds_client_with_token_env(self, monkeypatch):
        monkeypatch.setenv("BIGQUERY_PROJECT", "proj")
        monkeypatch.setenv("BIGQUERY_TOKEN", "tok")
        client = BigQueryClient.from_env()
        assert client is not None
        assert client.project == "proj"
        assert client.auth_token == "tok"

    def test_none_when_project_but_no_token(self, monkeypatch):
        monkeypatch.setenv("BIGQUERY_PROJECT", "proj")
        for name in bq.BIGQUERY_TOKEN_ENV:
            monkeypatch.delenv(name, raising=False)
        monkeypatch.setattr(
            BigQueryClient, "token_from_gcloud", staticmethod(lambda: None)
        )
        assert BigQueryClient.from_env() is None

    def test_gcloud_token_fallback(self, monkeypatch):
        monkeypatch.setenv("BIGQUERY_PROJECT", "proj")
        for name in bq.BIGQUERY_TOKEN_ENV:
            monkeypatch.delenv(name, raising=False)
        monkeypatch.setattr(
            BigQueryClient, "token_from_gcloud", staticmethod(lambda: "gcloud-tok")
        )
        client = BigQueryClient.from_env()
        assert client.auth_token == "gcloud-tok"


class TestListNames:
    @responses.activate
    def test_complete_job_returns_sorted_distinct(self):
        responses.add(
            responses.POST,
            QUERY_URL,
            json={
                "jobComplete": True,
                "jobReference": {"jobId": "job1"},
                "rows": [row("plone.api"), row("Plone"), row("plone.api")],
            },
            status=200,
        )
        names = BigQueryClient("proj", "tok").list_names_for_classifier(
            "Framework :: Plone"
        )
        # case-insensitive de-dup (first spelling wins), sorted case-insensitively
        assert names == ["Plone", "plone.api"]

    @responses.activate
    def test_polls_incomplete_job(self):
        responses.add(
            responses.POST,
            QUERY_URL,
            json={"jobComplete": False, "jobReference": {"jobId": "job1"}},
            status=200,
        )
        responses.add(
            responses.GET,
            RESULTS_URL,
            json={
                "jobComplete": True,
                "jobReference": {"jobId": "job1"},
                "rows": [row("plone.app.foo")],
            },
            status=200,
        )
        names = BigQueryClient("proj", "tok").list_names_for_classifier(
            "Framework :: Plone"
        )
        assert names == ["plone.app.foo"]

    @responses.activate
    def test_paginates(self):
        responses.add(
            responses.POST,
            QUERY_URL,
            json={
                "jobComplete": True,
                "jobReference": {"jobId": "job1"},
                "rows": [row("aaa")],
                "pageToken": "page2",
            },
            status=200,
        )
        responses.add(
            responses.GET,
            RESULTS_URL,
            json={
                "jobComplete": True,
                "jobReference": {"jobId": "job1"},
                "rows": [row("bbb")],
            },
            status=200,
        )
        names = BigQueryClient("proj", "tok").list_names_for_classifier(
            "Framework :: Plone"
        )
        assert names == ["aaa", "bbb"]

    @responses.activate
    def test_http_error_returns_empty(self):
        responses.add(responses.POST, QUERY_URL, status=500)
        assert BigQueryClient("proj", "tok").list_names_for_classifier("X") == []

    @responses.activate
    def test_empty_rows_returns_empty(self):
        responses.add(
            responses.POST,
            QUERY_URL,
            json={"jobComplete": True, "jobReference": {"jobId": "job1"}, "rows": []},
            status=200,
        )
        assert BigQueryClient("proj", "tok").list_names_for_classifier("X") == []
