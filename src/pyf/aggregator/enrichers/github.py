from argparse import ArgumentParser
from datetime import datetime
from pprint import pprint

import typesense.exceptions

from pyf.aggregator.db import TypesenceConnection, TypesensePackagesCollection
from pyf.aggregator.github_client import GitHubClient, repo_identifier_from_data
from pyf.aggregator.logger import logger


def add_subcommand_args(parser):
    """Add github-specific arguments to a subparser."""
    from pyf.aggregator.cli_utils import add_common_args

    add_common_args(parser)
    parser.add_argument(
        "-n",
        "--name",
        help="Single package name to enrich (enriches only this package)",
        type=str,
    )
    parser.add_argument(
        "-v",
        "--verbose",
        help="Show raw data from Typesense (PyPI) and GitHub API",
        action="store_true",
    )


class Enricher(TypesenceConnection, TypesensePackagesCollection):
    """Enrich pyf data with data from GitHub (batched GraphQL stats + REST contributors)."""

    def __init__(self):
        super().__init__()
        # self.client is the Typesense client (from TypesenceConnection); GitHub is separate.
        self.github = GitHubClient(wait_on_rate_limit=True)

    def run(self, target=None, package_name=None, verbose=False):
        if not self.github.available():
            logger.warning(
                "GITHUB_TOKEN not set — GitHub GraphQL requires authentication; "
                "skipping enrichment"
            )
            return

        search_parameters = {
            "q": "*",
            "query_by": "name",
            "group_by": "name_sortable",
            "group_limit": 1,
            "per_page": 50,
            "sort_by": "upload_timestamp:desc",
        }
        if package_name:
            search_parameters["filter_by"] = f"name:={package_name}"
            logger.info(f"Filtering for single package: {package_name}")

        results = self.ts_search(target, search_parameters)

        per_page = results["request_params"]["per_page"]
        found = results["found"]

        if package_name and found == 0:
            logger.error(f"Package '{package_name}' not found in collection '{target}'")
            return

        logger.info(
            f"[{datetime.now()}][found {found}] Start enriching data from github..."
        )
        enrich_counter = 0
        page = 0
        for p in range(0, found, per_page):
            page += 1
            results = self.ts_search(target, search_parameters, page)
            enrich_counter = self._enrich_page(
                target, results, page, enrich_counter, verbose
            )
        logger.info(f"[{datetime.now()}] done")

    def _enrich_page(self, target, results, page, enrich_counter, verbose):
        """Resolve every repo on this page in one batched GraphQL call, then update docs."""
        page_items = []  # (data, repo_identifier)
        for group in results["grouped_hits"]:
            for item in group["hits"]:
                data = item["document"]

                if verbose:
                    print(f"\n{'=' * 60}")
                    print(f"=== Processing package: {data.get('name')} ===")
                    print(f"{'=' * 60}")
                    print("\n--- Typesense Document (PyPI data) ---")
                    pprint(data)

                repo_identifier = repo_identifier_from_data(data)
                if not repo_identifier:
                    if verbose:
                        print("\n--- No GitHub repository found ---")
                    continue

                if verbose:
                    print(f"\n--- GitHub Repository: {repo_identifier} ---")
                page_items.append((data, repo_identifier))

        identifiers = [identifier for _, identifier in page_items]
        repo_map = self.github.fetch_repos(identifiers, with_contributors=True)

        for data, repo_identifier in page_items:
            gh_data = repo_map.get(repo_identifier)
            if not gh_data:
                logger.warning(
                    f"GitHub repository not found for package '{data.get('name')}': "
                    f"{repo_identifier}"
                )
                if verbose:
                    print("--- No GitHub data available ---")
                continue

            if verbose:
                print("\n--- Enrichment Result ---")
                pprint(
                    {
                        "github_stars": gh_data["github"]["stars"],
                        "github_watchers": gh_data["github"]["watchers"],
                        "github_updated": gh_data["github"]["updated"],
                        "github_open_issues": gh_data["github"]["open_issues"],
                        "github_url": gh_data["github"]["gh_url"],
                    }
                )

            enrich_counter += 1
            self.update_doc(target, data["id"], gh_data, page, enrich_counter)

        return enrich_counter

    def update_doc(self, target, id, data, page, enrich_counter):
        github = data["github"]
        document = {
            "github_stars": github["stars"],
            "github_watchers": github["watchers"],
            "github_open_issues": github["open_issues"],
            "github_url": github["gh_url"],
        }

        if github.get("updated") is not None:
            document["github_updated"] = github["updated"].timestamp()

        # Include contributors if available
        if github.get("contributors"):
            document["contributors"] = github["contributors"]

        try:
            self.client.collections[target].documents[id].update(document)
            logger.info(f"[{page}/{enrich_counter}] Updated document {id}")
        except typesense.exceptions.ObjectNotFound:
            logger.warning(
                f"[{page}/{enrich_counter}] Document {id} not found, skipping update"
            )

    def ts_search(self, target, search_parameters, page=1):
        search_parameters["page"] = page
        return self.client.collections[target].documents.search(search_parameters)

    def get_package_repo_identifier(self, data):
        # Thin delegate; repo-URL extraction lives in github_client (single source).
        return repo_identifier_from_data(data)


def run_command(args):
    """Run the GitHub enrichment with pre-parsed args."""
    from pyf.aggregator.cli_utils import resolve_profile_and_target

    resolve_profile_and_target(args)

    enricher = Enricher()
    enricher.run(target=args.target, package_name=args.name, verbose=args.verbose)


def main():
    from pyf.aggregator.cli_utils import add_common_args

    parser = ArgumentParser(
        description="Enrich indexed packages with GitHub data (stars, watchers, issues, contributors)"
    )
    add_common_args(parser)
    parser.add_argument(
        "-n",
        "--name",
        help="Single package name to enrich (enriches only this package)",
        type=str,
    )
    parser.add_argument(
        "-v",
        "--verbose",
        help="Show raw data from Typesense (PyPI) and GitHub API",
        action="store_true",
    )
    args = parser.parse_args()
    run_command(args)
