"""Unit tests for pyf.aggregator.enrichers.github (the ``pyfa github`` enricher).

The enricher orchestrates Typesense search -> repo resolution -> batched GitHub fetch ->
document update. GitHub HTTP is covered in tests/test_github_client.py; here the shared
GitHubClient is stubbed so these tests focus on the enricher's orchestration: search
parameters, batching per page, doc updates, and skip behaviour.
"""

from datetime import datetime
from unittest.mock import MagicMock, patch

import pytest

from pyf.aggregator.enrichers.github import Enricher


@pytest.fixture
def enricher():
    """Enricher with the Typesense and GitHub clients stubbed; GitHub token present."""
    with patch(
        "pyf.aggregator.enrichers.github.TypesenceConnection.__init__",
        return_value=None,
    ):
        with patch(
            "pyf.aggregator.enrichers.github.TypesensePackagesCollection.__init__",
            return_value=None,
        ):
            e = Enricher()
    e.client = MagicMock()  # Typesense client
    e.github = MagicMock()  # shared GitHub client
    e.github.available.return_value = True
    return e


def gh_data(stars=500, gh_url="https://github.com/plone/plone.api", contributors=None):
    return {
        "github": {
            "stars": stars,
            "watchers": 50,
            "open_issues": 10,
            "updated": datetime(2023, 6, 15, 12, 30, 0),
            "gh_url": gh_url,
            "is_archived": False,
            "contributors": contributors or [],
        }
    }


@pytest.fixture
def two_package_results():
    return {
        "found": 2,
        "request_params": {"per_page": 50},
        "grouped_hits": [
            {
                "hits": [
                    {
                        "document": {
                            "id": "plone.api-2.0.0",
                            "name": "plone.api",
                            "home_page": "https://github.com/plone/plone.api",
                        }
                    }
                ]
            },
            {
                "hits": [
                    {
                        "document": {
                            "id": "plone.restapi-8.0.0",
                            "name": "plone.restapi",
                            "project_urls": {
                                "Homepage": "https://github.com/plone/plone.restapi"
                            },
                        }
                    }
                ]
            },
        ],
    }


class TestRunSkips:
    def test_skips_entirely_without_token(self, enricher):
        enricher.github.available.return_value = False
        enricher.ts_search = MagicMock()
        enricher.run("test_collection")
        enricher.ts_search.assert_not_called()


class TestUpdateDoc:
    def test_updates_document_with_github_data(self, enricher):
        mock_doc = MagicMock()
        enricher.client.collections = {
            "test_collection": MagicMock(documents={"plone.api-2.0.0": mock_doc})
        }

        enricher.update_doc(
            "test_collection", "plone.api-2.0.0", gh_data(), page=1, enrich_counter=1
        )

        call_args = mock_doc.update.call_args[0][0]
        assert call_args["github_stars"] == 500
        assert call_args["github_watchers"] == 50
        assert call_args["github_open_issues"] == 10
        assert call_args["github_url"] == "https://github.com/plone/plone.api"
        assert (
            call_args["github_updated"] == datetime(2023, 6, 15, 12, 30, 0).timestamp()
        )

    def test_updates_document_with_contributors(self, enricher):
        mock_doc = MagicMock()
        enricher.client.collections = {
            "test_collection": MagicMock(documents={"plone.api-2.0.0": mock_doc})
        }
        contributors = [
            {"username": "timo", "avatar_url": "https://a/1", "contributions": 150},
            {
                "username": "davisagli",
                "avatar_url": "https://a/2",
                "contributions": 120,
            },
        ]

        enricher.update_doc(
            "test_collection",
            "plone.api-2.0.0",
            gh_data(contributors=contributors),
            page=1,
            enrich_counter=1,
        )

        call_args = mock_doc.update.call_args[0][0]
        assert call_args["contributors"][0]["username"] == "timo"
        assert len(call_args["contributors"]) == 2

    def test_omits_github_updated_when_missing(self, enricher):
        mock_doc = MagicMock()
        enricher.client.collections = {
            "test_collection": MagicMock(documents={"x-1.0": mock_doc})
        }
        data = gh_data()
        data["github"]["updated"] = None

        enricher.update_doc("test_collection", "x-1.0", data, page=1, enrich_counter=1)

        call_args = mock_doc.update.call_args[0][0]
        assert "github_updated" not in call_args
        assert call_args["github_stars"] == 500


class TestSearchParameters:
    def test_search_uses_sort_by_upload_timestamp_desc(self, enricher):
        """group_by + sort_by:upload_timestamp:desc ensures the newest version is read."""
        search_calls = []

        def mock_ts_search(target, search_parameters, page=1):
            search_calls.append(search_parameters.copy())
            return {
                "found": 1,
                "request_params": {"per_page": 50},
                "grouped_hits": [
                    {
                        "hits": [
                            {
                                "document": {
                                    "id": "test-package-2.0.0",
                                    "name": "test-package",
                                    "project_urls": {
                                        "Source": "https://github.com/org/test-package"
                                    },
                                }
                            }
                        ]
                    }
                ],
            }

        enricher.ts_search = mock_ts_search
        enricher.github.fetch_repos.return_value = {
            "org/test-package": gh_data(gh_url="https://github.com/org/test-package")
        }
        enricher.update_doc = MagicMock()

        enricher.run("test_collection")

        assert search_calls[0]["sort_by"] == "upload_timestamp:desc"
        assert search_calls[0]["group_by"] == "name_sortable"

    def test_finds_github_url_from_newest_version_project_urls(self, enricher):
        search_results = {
            "found": 1,
            "request_params": {"per_page": 50},
            "grouped_hits": [
                {
                    "hits": [
                        {
                            "document": {
                                "id": "wcs.samlauth-1.3.0",
                                "name": "wcs.samlauth",
                                "home_page": None,
                                "project_urls": {
                                    "Homepage": "https://github.com/webcloud7/wcs.samlauth",
                                },
                            }
                        }
                    ]
                }
            ],
        }
        enricher.ts_search = MagicMock(return_value=search_results)
        enricher.github.fetch_repos.return_value = {
            "webcloud7/wcs.samlauth": gh_data(
                gh_url="https://github.com/webcloud7/wcs.samlauth"
            )
        }
        enricher.update_doc = MagicMock()

        enricher.run("test_collection")

        assert enricher.update_doc.call_count == 1
        # the resolved identifier was passed to the batched fetch
        identifiers = enricher.github.fetch_repos.call_args[0][0]
        assert "webcloud7/wcs.samlauth" in identifiers


class TestRun:
    def test_enriches_packages_in_one_batch(self, enricher, two_package_results):
        enricher.ts_search = MagicMock(return_value=two_package_results)
        enricher.github.fetch_repos.return_value = {
            "plone/plone.api": gh_data(gh_url="https://github.com/plone/plone.api"),
            "plone/plone.restapi": gh_data(
                gh_url="https://github.com/plone/plone.restapi"
            ),
        }
        enricher.update_doc = MagicMock()

        enricher.run("test_collection")

        assert enricher.update_doc.call_count == 2
        # both repos resolved in a single batched fetch per page
        assert enricher.github.fetch_repos.call_count == 1
        identifiers = enricher.github.fetch_repos.call_args[0][0]
        assert set(identifiers) == {"plone/plone.api", "plone/plone.restapi"}

    def test_skips_packages_without_github_url(self, enricher):
        search_results = {
            "found": 1,
            "request_params": {"per_page": 50},
            "grouped_hits": [
                {
                    "hits": [
                        {
                            "document": {
                                "id": "some-package-1.0.0",
                                "name": "some-package",
                                "home_page": "https://readthedocs.io/some-package",
                            }
                        }
                    ]
                }
            ],
        }
        enricher.ts_search = MagicMock(return_value=search_results)
        enricher.github.fetch_repos.return_value = {}
        enricher.update_doc = MagicMock()

        enricher.run("test_collection")

        assert enricher.update_doc.call_count == 0
        # no resolvable repo -> batched fetch called with an empty identifier list
        assert enricher.github.fetch_repos.call_args[0][0] == []

    def test_skips_when_repo_unresolved_by_github(self, enricher):
        search_results = {
            "found": 1,
            "request_params": {"per_page": 50},
            "grouped_hits": [
                {
                    "hits": [
                        {
                            "document": {
                                "id": "ghost-1.0.0",
                                "name": "ghost",
                                "home_page": "https://github.com/ghost/missing",
                            }
                        }
                    ]
                }
            ],
        }
        enricher.ts_search = MagicMock(return_value=search_results)
        enricher.github.fetch_repos.return_value = {}  # GitHub could not resolve it
        enricher.update_doc = MagicMock()

        enricher.run("test_collection")

        assert enricher.update_doc.call_count == 0

    def test_verbose_mode_outputs_data(self, enricher, capsys):
        search_results = {
            "found": 1,
            "request_params": {"per_page": 50},
            "grouped_hits": [
                {
                    "hits": [
                        {
                            "document": {
                                "id": "plone.api-2.0.0",
                                "name": "plone.api",
                                "home_page": "https://github.com/plone/plone.api",
                            }
                        }
                    ]
                }
            ],
        }
        enricher.ts_search = MagicMock(return_value=search_results)
        enricher.github.fetch_repos.return_value = {"plone/plone.api": gh_data()}
        enricher.update_doc = MagicMock()

        enricher.run("test_collection", verbose=True)

        assert "plone.api" in capsys.readouterr().out
