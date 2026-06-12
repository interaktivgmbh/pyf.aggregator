"""BigQuery enumeration — list PyPI package names carrying a trove classifier.

PyPI offers no supported search-by-classifier API (XML-RPC ``browse`` is deprecated and the
Simple index is unfiltered), so the documented bulk path is the public BigQuery dataset
``bigquery-public-data.pypi.distribution_metadata``. :class:`BigQueryClient` runs one
parameterised query per classifier against it through the BigQuery REST API using
``requests`` — no Google SDK dependency.

Configuration comes from the environment (see :meth:`BigQueryClient.from_env`): a billing
project in ``BIGQUERY_PROJECT``/``GOOGLE_CLOUD_PROJECT`` plus an OAuth2 access token in
``BIGQUERY_TOKEN``/``GOOGLE_OAUTH_ACCESS_TOKEN``; without a token it shells out to
``gcloud auth print-access-token`` so a logged-in workstation or CI service account works
without extra setup. The whole path is optional: when nothing is configured the client is
absent and the caller falls back to scanning the Simple index.

Documentation lives in the project README.
"""

import os
import subprocess

import requests

from pyf.aggregator.logger import logger

BIGQUERY_QUERY_URL = (
    "https://bigquery.googleapis.com/bigquery/v2/projects/{project}/queries"
)
BIGQUERY_RESULTS_URL = (
    "https://bigquery.googleapis.com/bigquery/v2/projects/{project}/queries/{job_id}"
)
BIGQUERY_CLASSIFIER_QUERY = (
    "SELECT DISTINCT name FROM `bigquery-public-data.pypi.distribution_metadata` "
    "WHERE @classifier IN UNNEST(classifiers)"
)
BIGQUERY_PROJECT_ENV = ("BIGQUERY_PROJECT", "GOOGLE_CLOUD_PROJECT")
BIGQUERY_TOKEN_ENV = ("BIGQUERY_TOKEN", "GOOGLE_OAUTH_ACCESS_TOKEN")
BIGQUERY_GCLOUD_TOKEN_COMMAND = ("gcloud", "auth", "print-access-token")
BIGQUERY_PAGE_SIZE = 10000
BIGQUERY_MAX_PAGES = 100
BIGQUERY_TIMEOUT = int(os.getenv("BIGQUERY_TIMEOUT", 120))


class BigQueryClient:
    """Query the public PyPI metadata dataset for package names carrying a classifier."""

    def __init__(self, project, auth_token, timeout=BIGQUERY_TIMEOUT):
        self.project = project
        self.auth_token = auth_token
        self.timeout = timeout

    @staticmethod
    def _from_env(names):
        for name in names:
            value = os.environ.get(name)
            if value:
                return value
        return None

    @classmethod
    def project_from_env(cls):
        return cls._from_env(BIGQUERY_PROJECT_ENV)

    @classmethod
    def token_from_env(cls):
        return cls._from_env(BIGQUERY_TOKEN_ENV)

    @staticmethod
    def token_from_gcloud():
        try:
            result = subprocess.run(
                BIGQUERY_GCLOUD_TOKEN_COMMAND,
                capture_output=True,
                text=True,
                timeout=30,
            )
        except (OSError, subprocess.SubprocessError):
            return None

        token = result.stdout.strip()
        return token if result.returncode == 0 and token else None

    @classmethod
    def from_env(cls, timeout=BIGQUERY_TIMEOUT):
        """Build a client from the environment, or ``None`` when BigQuery is not configured.

        A configured project without an obtainable token is reported loudly, because the
        caller will then fall back to the much slower Simple-index scan.
        """
        project = cls.project_from_env()
        if not project:
            return None

        auth_token = cls.token_from_env() or cls.token_from_gcloud()
        if not auth_token:
            logger.warning(
                "BigQuery project %r configured but no access token found "
                "(set %s or log in with gcloud)",
                project,
                "/".join(BIGQUERY_TOKEN_ENV),
            )
            return None

        return cls(project, auth_token, timeout)

    def list_names_for_classifier(self, classifier):
        """Distinct package names carrying ``classifier``, collapsed case-insensitively.

        Follows incomplete-job polling and result pagination; returns an empty list on any
        failure so the caller can fall back to another enumeration path.
        """
        url = BIGQUERY_QUERY_URL.format(project=self.project)
        data = self._post(url, self._query_payload(classifier))

        seen = {}
        for _page in range(BIGQUERY_MAX_PAGES):
            if data is None:
                return []

            if not data.get("jobComplete"):
                data = self._fetch_results(data)
                continue

            for row in data.get("rows") or []:
                fields = row.get("f") or []
                value = fields[0].get("v") if fields else None
                if value:
                    seen.setdefault(value.lower(), value)

            page_token = data.get("pageToken")
            if not page_token:
                return sorted(seen.values(), key=str.lower)

            data = self._fetch_results(data, page_token=page_token)

        logger.warning(
            "BigQuery: query did not finish within %d pages/polls", BIGQUERY_MAX_PAGES
        )
        return []

    def _auth_headers(self):
        return {"Authorization": "Bearer %s" % self.auth_token}

    def _query_payload(self, classifier):
        return {
            "query": BIGQUERY_CLASSIFIER_QUERY,
            "useLegacySql": False,
            "parameterMode": "NAMED",
            "queryParameters": [
                {
                    "name": "classifier",
                    "parameterType": {"type": "STRING"},
                    "parameterValue": {"value": classifier},
                }
            ],
            "timeoutMs": self.timeout * 1000,
            "maxResults": BIGQUERY_PAGE_SIZE,
        }

    def _fetch_results(self, data, page_token=None):
        """Next ``getQueryResults`` page for the job in ``data`` (polls when no token)."""
        job = data.get("jobReference") or {}
        job_id = job.get("jobId")
        if not job_id:
            return None

        params = {"timeoutMs": self.timeout * 1000, "maxResults": BIGQUERY_PAGE_SIZE}
        if job.get("location"):
            params["location"] = job["location"]
        if page_token:
            params["pageToken"] = page_token

        url = BIGQUERY_RESULTS_URL.format(project=self.project, job_id=job_id)
        return self._get(url, params=params)

    def _post(self, url, payload):
        try:
            response = requests.post(
                url, json=payload, headers=self._auth_headers(), timeout=self.timeout
            )
        except requests.RequestException as error:
            logger.warning("BigQuery POST %s failed: %s", url, error)
            return None
        return self._parse(response, url)

    def _get(self, url, params=None):
        try:
            response = requests.get(
                url, params=params, headers=self._auth_headers(), timeout=self.timeout
            )
        except requests.RequestException as error:
            logger.warning("BigQuery GET %s failed: %s", url, error)
            return None
        return self._parse(response, url)

    @staticmethod
    def _parse(response, url):
        if response.status_code != 200:
            logger.warning("BigQuery %s failed: HTTP %s", url, response.status_code)
            return None
        try:
            return response.json()
        except ValueError as error:
            logger.warning("BigQuery %s returned invalid JSON: %s", url, error)
            return None
