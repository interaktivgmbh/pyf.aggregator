from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from dotenv import load_dotenv
from importlib.metadata import PackageNotFoundError
from importlib.metadata import version as _pkg_version
from itertools import islice
from pathlib import Path
from pyf.aggregator.bigquery import BigQueryClient
from pyf.aggregator.logger import logger

import feedparser
import os
import re
import requests
import threading
import time

load_dotenv()

# Plugin storage
PLUGINS = []

# Classifier constant for Plone framework filtering
PLONE_CLASSIFIER = "Framework :: Plone"

# Identify ourselves to PyPI. The JSON/Simple APIs have no edge rate limit, but
# docs.pypi.org asks high-volume consumers to send a descriptive User-Agent with
# contact info so PyPI can reach out instead of blocking. See docs.pypi.org/api/.
try:
    _VERSION = _pkg_version("pyf.aggregator")
except PackageNotFoundError:
    _VERSION = "0.0.0"
USER_AGENT = (
    f"pyf.aggregator/{_VERSION} (+https://github.com/collective/pyf.aggregator)"
)

# Rate limiting configuration from environment
# PyPI JSON API has no formal rate limits due to CDN caching (per docs.pypi.org/api/)
# Default 0.001s delay = ~1000 req/s max, the code handles 429 responses gracefully
PYPI_RATE_LIMIT_DELAY = float(os.getenv("PYPI_RATE_LIMIT_DELAY", 0.001))
PYPI_MAX_RETRIES = int(os.getenv("PYPI_MAX_RETRIES", 3))
PYPI_RETRY_BACKOFF = float(os.getenv("PYPI_RETRY_BACKOFF", 2.0))
# Number of parallel threads for fetching package metadata (default 20)
PYPI_MAX_WORKERS = int(os.getenv("PYPI_MAX_WORKERS", 20))
# Batch size for memory-efficient parallel fetching (default 500)
PYPI_BATCH_SIZE = int(os.getenv("PYPI_BATCH_SIZE", 500))


class Aggregator:
    def __init__(
        self,
        mode,
        sincefile=".pyfa",
        pypi_base_url="https://pypi.org/",
        filter_name=None,
        filter_troove=None,
        skip_github=False,
        limit=None,
    ):
        self.mode = mode
        self.sincefile = sincefile
        self.pypi_base_url = pypi_base_url
        self.filter_name = filter_name
        self.filter_troove = filter_troove
        self.skip_github = skip_github
        self.limit = limit
        self._last_request_time = 0
        self._rate_limit_lock = threading.Lock()
        self._fetch_counter = 0
        self._fetch_counter_lock = threading.Lock()
        self._total_packages = 0

    def __iter__(self):
        """create all json for every package release"""
        start = int(time.time())
        filepath = Path(self.sincefile)
        if self.mode == "first":
            iterator = self._all_packages
        elif self.mode == "incremental":
            if not filepath.exists():
                raise ValueError(f"given since file does not exist {self.sincefile}")
            with open(filepath) as fd:
                since = int(fd.read())
            iterator = self._package_updates(since)
        with open(self.sincefile, "w") as fd:
            fd.write(str(start))
        count = 0
        for package_id, release_id, ts in iterator:
            if self.limit and count > self.limit:
                return
            count += 1
            identifier = f"{package_id}-{release_id}"
            data = self._get_pypi(package_id, release_id)
            if not data:
                continue
            # Incremental mode discovers packages via PyPI's global RSS feeds,
            # which are not classifier-filtered. Full mode already filters in
            # _fetch_package_metadata, so only re-check here for incremental.
            if (
                self.mode == "incremental"
                and self.filter_troove
                and not self.has_classifiers({"info": data}, self.filter_troove)
            ):
                logger.debug(f"Skipping {package_id} - no matching classifier")
                continue
            # Convert ISO timestamp to Unix timestamp (int64)
            if ts:
                try:
                    dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
                    data["upload_timestamp"] = int(dt.timestamp())
                except (ValueError, TypeError):
                    data["upload_timestamp"] = 0
            else:
                data["upload_timestamp"] = 0

            for plugin in PLUGINS:
                plugin(identifier, data)
            yield identifier, data

    def _fetch_package_metadata(self, package_id):
        """Fetch metadata for a single package (thread-safe).

        Args:
            package_id: The package name/identifier

        Returns:
            List of (package_id, release_id, timestamp) tuples, or None if filtered out
        """
        package_json = self._get_pypi_json(package_id)
        if not package_json:
            return None

        # Apply classifier filter if set
        if self.filter_troove and not self.has_classifiers(
            package_json, self.filter_troove
        ):
            logger.debug(f"Skipping {package_id} - no matching classifier")
            return None

        if self.filter_troove:
            logger.info(f"Found matching package: {package_id}")

        # Collect all releases
        results = []
        if "releases" in package_json:
            releases = package_json["releases"]
            for release_id, release in self._all_package_versions(releases):
                if len(release) > 0 and "upload_time" in release[0]:
                    ts = release[0]["upload_time"]
                else:
                    ts = None
                results.append((package_id, release_id, ts))
        return results if results else None

    def _batched(self, iterable, batch_size):
        """Yield batches from an iterable without loading all into memory."""
        iterator = iter(iterable)
        while True:
            batch = list(islice(iterator, batch_size))
            if not batch:
                break
            yield batch

    @property
    def _all_packages(self):
        """Get all package releases using memory-efficient parallel fetching.

        Uses ThreadPoolExecutor to fetch package metadata in parallel,
        processing in batches to limit memory usage.
        When filter_troove is set, only packages with the matching classifier
        (e.g., 'Framework :: Plone') are yielded.

        Yields:
            Tuple of (package_id, release_id, timestamp) for each release
        """
        logger.info(
            f"Starting parallel fetch with {PYPI_MAX_WORKERS} threads, batch size {PYPI_BATCH_SIZE}..."
        )

        completed = 0
        matched = 0
        batch_num = 0
        start_time = time.time()

        with ThreadPoolExecutor(max_workers=PYPI_MAX_WORKERS) as executor:
            # Process package IDs in batches to limit memory usage
            for batch in self._batched(self._all_package_ids, PYPI_BATCH_SIZE):
                batch_num += 1

                # Submit batch of fetch tasks
                futures = {
                    executor.submit(self._fetch_package_metadata, pkg_id): pkg_id
                    for pkg_id in batch
                }

                # Process results as they complete within this batch
                for future in as_completed(futures):
                    completed += 1
                    if completed % 100 == 0:
                        elapsed = time.time() - start_time
                        rate = completed / elapsed if elapsed > 0 else 0
                        total = self._total_packages
                        pct = (completed / total * 100) if total > 0 else 0
                        logger.info(
                            f"Progress: {completed}/{total} ({pct:.1f}%) packages fetched ({rate:.1f}/sec)"
                        )

                    try:
                        results = future.result()
                        if results:
                            matched += 1
                            for item in results:
                                yield item
                    except Exception as e:
                        pkg_id = futures[future]
                        logger.error(f"Error fetching {pkg_id}: {e}")

        elapsed = time.time() - start_time
        rate = completed / elapsed if elapsed > 0 else 0
        match_pct = (matched / completed * 100) if completed > 0 else 0
        logger.info(
            f"Completed: {completed} packages in {elapsed:.1f}s ({rate:.1f}/sec), {matched} matched ({match_pct:.1f}%)"
        )

    def _all_package_versions(self, releases):
        sorted_releases = sorted(releases.items())
        return sorted_releases

    @property
    def _all_package_ids(self):
        """Candidate package ids, narrowed by classifier via BigQuery when configured.

        Discovery prefers the public BigQuery PyPI dataset, which filters by trove
        classifier server-side (only when ``filter_troove`` is set and BigQuery is
        configured in the environment). Otherwise it falls back to scanning the full PyPI
        Simple index. Either way ``filter_name``/``limit`` are applied here, and
        ``has_classifiers()`` still re-checks each fetched package downstream as a guard.
        """
        names = self._bigquery_package_ids()
        if names is not None:
            logger.info(
                f"Found {len(names)} packages via BigQuery for {self.filter_troove}"
            )
        else:
            names = self._simple_index_names()

        # Apply name filter and limit, then count what is actually processed.
        filtered_packages = [
            package_id
            for package_id in names
            if not self.filter_name or self.filter_name in package_id
        ]

        if self.limit:
            self._total_packages = min(len(filtered_packages), self.limit)
        else:
            self._total_packages = len(filtered_packages)

        logger.info(f"{self._total_packages} packages to process.")

        count = 0
        for package_id in filtered_packages:
            if self.limit and count >= self.limit:
                return
            count += 1
            yield package_id

    def _bigquery_package_ids(self):
        """Distinct names for the profile's classifiers via BigQuery, or ``None``.

        Returns ``None`` (so the caller falls back to the Simple index) when no classifier
        filter is set, BigQuery is not configured, or the query yields nothing.
        """
        if not self.filter_troove:
            return None

        client = BigQueryClient.from_env()
        if client is None:
            logger.info(
                "BigQuery not configured (set BIGQUERY_PROJECT and credentials) — "
                "falling back to the PyPI Simple index"
            )
            return None

        classifiers = (
            self.filter_troove
            if isinstance(self.filter_troove, (list, tuple))
            else [self.filter_troove]
        )

        seen = {}
        for classifier in classifiers:
            for name in client.list_names_for_classifier(classifier):
                seen.setdefault(name.lower(), name)

        if not seen:
            logger.warning(
                "BigQuery returned no packages for %s — falling back to the Simple index",
                self.filter_troove,
            )
            return None

        return sorted(seen.values(), key=str.lower)

    def _simple_index_names(self):
        """Every project name from the PyPI Simple index (unfiltered by classifier)."""
        logger.info(
            "Fetching package list from PyPI Simple API "
            "(no server-side classifier filter; filtered downstream)..."
        )

        pypi_index_url = self.pypi_base_url + "/simple"
        # Use PyPI Simple API JSON format
        headers = {
            "Accept": "application/vnd.pypi.simple.v1+json",
            "User-Agent": USER_AGENT,
        }

        # Fetch with retry/backoff so a transient failure doesn't abort the run.
        request_obj = None
        retries = 0
        while retries <= PYPI_MAX_RETRIES:
            self._apply_rate_limit()
            try:
                request_obj = requests.get(pypi_index_url, headers=headers, timeout=30)
            except requests.exceptions.RequestException as e:
                logger.warning(f'Request error fetching "{pypi_index_url}": {e}')
                request_obj = None
            else:
                if request_obj.status_code == 200:
                    break
                logger.warning(f"Status {request_obj.status_code} for {pypi_index_url}")
                request_obj = None

            retries += 1
            if retries <= PYPI_MAX_RETRIES:
                backoff = PYPI_RETRY_BACKOFF**retries
                logger.info(
                    f"Retrying in {backoff:.1f}s (attempt {retries}/{PYPI_MAX_RETRIES})"
                )
                time.sleep(backoff)

        if request_obj is None:
            raise ValueError(f"Failed to fetch {pypi_index_url} after retries")

        try:
            result = request_obj.json()
        except Exception:
            logger.exception(f"Error parsing JSON from {pypi_index_url}")
            raise ValueError(f"Invalid JSON response from {pypi_index_url}")

        projects = result.get("projects", [])
        if not projects:
            raise ValueError(f"Empty projects list from {pypi_index_url}")

        names = [p.get("name") for p in projects if p.get("name")]
        logger.info(f"Got {len(names)} projects from the Simple index.")
        return names

    def _package_updates(self, since):
        """Get package updates since given timestamp using RSS feeds.

        Uses PyPI RSS feeds (updates.xml and packages.xml) instead of
        deprecated XML-RPC changelog() API. RSS feeds return the latest ~40
        entries, so this method filters by timestamp.

        Args:
            since: Unix timestamp to filter updates from

        Yields:
            Tuple of (package_id, release_id, timestamp) for each update
        """
        logger.info(f"Fetching package updates since {since} via RSS feeds...")

        # Collect entries from both RSS feeds
        # updates.xml = recently updated packages
        # packages.xml = newly created packages
        rss_feeds = [
            self.pypi_base_url.rstrip("/") + "/rss/updates.xml",
            self.pypi_base_url.rstrip("/") + "/rss/packages.xml",
        ]

        seen = set()
        all_entries = []

        for feed_url in rss_feeds:
            entries = self._parse_rss_feed(feed_url)
            all_entries.extend(entries)

        # Sort by timestamp descending (newest first) and deduplicate
        all_entries.sort(key=lambda e: e.get("timestamp") or 0, reverse=True)

        # Track entries dropped by the "since" cutoff. If none were dropped, the
        # RSS window (only ~40 entries per feed) was entirely newer than the last
        # run, meaning updates between the oldest RSS entry and "since" were likely
        # missed. Reconcile with a full (-f) or --refresh-from-pypi run if frequent.
        dropped_by_since = 0

        for entry in all_entries:
            package_id = entry.get("package_id")
            release_id = entry.get("release_id")
            timestamp = entry.get("timestamp")

            if not package_id:
                continue

            # Skip if we've already seen this package
            if package_id in seen:
                continue

            # Skip if timestamp is before our "since" cutoff
            # Note: RSS feeds only contain ~40 latest entries, so if timestamp
            # is None we include it to be safe
            if timestamp is not None and timestamp < since:
                dropped_by_since += 1
                logger.debug(
                    f"Skipping {package_id} - timestamp {timestamp} is before {since}"
                )
                continue

            # Apply name filter
            if self.filter_name and self.filter_name not in package_id:
                continue

            seen.add(package_id)
            logger.debug(f"Found update: {package_id} {release_id}")
            yield package_id, release_id, timestamp

        logger.info(f"Found {len(seen)} package updates from RSS feeds")

        if all_entries and dropped_by_since == 0:
            logger.warning(
                "All RSS entries are newer than the last run (since=%s); the RSS "
                "window may have overflowed and some updates were likely missed. "
                "Run a full (-f) or --refresh-from-pypi pass to reconcile, or run "
                "incremental updates more frequently.",
                since,
            )

    def _apply_rate_limit(self):
        """Apply rate limiting delay between PyPI API requests (thread-safe)."""
        with self._rate_limit_lock:
            elapsed = time.time() - self._last_request_time
            if elapsed < PYPI_RATE_LIMIT_DELAY:
                sleep_time = PYPI_RATE_LIMIT_DELAY - elapsed
                time.sleep(sleep_time)
            self._last_request_time = time.time()

    def _get_pypi_json(self, package_id, release_id=""):
        """Get JSON for a package release with rate limiting and error handling.

        Args:
            package_id: The package name/identifier
            release_id: Optional specific release version

        Returns:
            Package JSON dict or None if package not found or on error
        """
        with self._fetch_counter_lock:
            self._fetch_counter += 1
            counter = self._fetch_counter
        logger.info(f"[{counter}] fetch data from pypi for: {package_id}")
        package_url = self.pypi_base_url + "/pypi/" + package_id
        if release_id:
            package_url += "/" + release_id
        package_url += "/json"

        retries = 0
        while retries <= PYPI_MAX_RETRIES:
            # Apply rate limiting
            self._apply_rate_limit()

            try:
                request_obj = requests.get(
                    package_url, headers={"User-Agent": USER_AGENT}, timeout=30
                )
            except requests.exceptions.Timeout:
                logger.warning(f'Timeout fetching URL "{package_url}"')
                retries += 1
                if retries <= PYPI_MAX_RETRIES:
                    backoff = PYPI_RETRY_BACKOFF**retries
                    logger.info(
                        f"Retrying in {backoff:.1f}s (attempt {retries}/{PYPI_MAX_RETRIES})"
                    )
                    time.sleep(backoff)
                continue
            except requests.exceptions.RequestException as e:
                logger.warning(f'Request error fetching URL "{package_url}": {e}')
                retries += 1
                if retries <= PYPI_MAX_RETRIES:
                    backoff = PYPI_RETRY_BACKOFF**retries
                    logger.info(
                        f"Retrying in {backoff:.1f}s (attempt {retries}/{PYPI_MAX_RETRIES})"
                    )
                    time.sleep(backoff)
                continue

            # Handle HTTP status codes
            if request_obj.status_code == 404:
                logger.warning(f'Package not found: "{package_id}"')
                return None
            elif request_obj.status_code == 429:
                # Rate limited - wait and retry
                retry_after = int(request_obj.headers.get("Retry-After", 60))
                logger.info(
                    f"Rate limited by PyPI. Waiting {retry_after}s before retry."
                )
                time.sleep(retry_after)
                retries += 1
                continue
            elif request_obj.status_code >= 500:
                # Server error - retry with backoff
                logger.warning(
                    f'Server error {request_obj.status_code} for "{package_url}"'
                )
                retries += 1
                if retries <= PYPI_MAX_RETRIES:
                    backoff = PYPI_RETRY_BACKOFF**retries
                    logger.info(
                        f"Retrying in {backoff:.1f}s (attempt {retries}/{PYPI_MAX_RETRIES})"
                    )
                    time.sleep(backoff)
                continue
            elif request_obj.status_code != 200:
                logger.warning(
                    f'Unexpected status {request_obj.status_code} for "{package_url}"'
                )
                return None

            # Parse JSON response
            try:
                package_json = request_obj.json()
                return package_json
            except Exception:
                logger.exception(f'Error reading JSON from "{package_url}"')
                return None

        logger.error(f'Max retries exceeded for "{package_url}"')
        return None

    def _get_pypi(self, package_id, release_id):
        package_json = self._get_pypi_json(package_id, release_id)
        if not package_json:
            return None
        # restructure
        data = package_json.get("info")
        if not data:
            return
        data["urls"] = package_json.get("urls", [])
        if "downloads" in data:
            del data["downloads"]
        for url in data.get("urls"):
            url.pop("downloads", None)
            url.pop("md5_digest", None)
        data["name_sortable"] = data.get("name")
        return data

    def has_classifiers(self, package_json, filter_classifiers):
        """Check if a package has any of the specified classifiers.

        Args:
            package_json: Dict containing package metadata with 'info.classifiers'
            filter_classifiers: String or list of classifier prefixes to match

        Returns:
            True if any package classifier starts with any filter classifier, False otherwise
        """
        # Support both string and list input
        if isinstance(filter_classifiers, str):
            filter_classifiers = [filter_classifiers]

        package_classifiers = package_json.get("info", {}).get("classifiers", [])

        # Check if any package classifier starts with any filter classifier
        for filter_classifier in filter_classifiers:
            if any(c.startswith(filter_classifier) for c in package_classifiers):
                return True
        return False

    def has_plone_classifier(self, package_json):
        """Check if a package has the Framework :: Plone classifier.

        DEPRECATED: Use has_classifiers() for profile support.
        This method is kept for backward compatibility.

        Args:
            package_json: Dict containing package metadata with 'info.classifiers'

        Returns:
            True if any classifier starts with 'Framework :: Plone', False otherwise
        """
        return self.has_classifiers(package_json, PLONE_CLASSIFIER)

    def _parse_rss_feed(self, feed_url):
        """Parse a PyPI RSS feed and extract package update information.

        Args:
            feed_url: URL of the RSS feed (e.g., https://pypi.org/rss/updates.xml)

        Returns:
            List of dicts with package_id, release_id (if available), and timestamp
        """
        logger.info(f"Fetching RSS feed: {feed_url}")

        # Apply rate limiting
        self._apply_rate_limit()

        retries = 0
        while retries <= PYPI_MAX_RETRIES:
            try:
                feed = feedparser.parse(feed_url)
            except Exception as e:
                logger.warning(f"Error parsing RSS feed {feed_url}: {e}")
                retries += 1
                if retries <= PYPI_MAX_RETRIES:
                    backoff = PYPI_RETRY_BACKOFF**retries
                    logger.info(
                        f"Retrying in {backoff:.1f}s (attempt {retries}/{PYPI_MAX_RETRIES})"
                    )
                    time.sleep(backoff)
                continue

            # Check for feed parsing errors
            if feed.bozo and feed.bozo_exception:
                logger.warning(f"RSS feed parsing issue: {feed.bozo_exception}")
                # feedparser still returns partial data even on errors, so continue

            # Check if we have entries
            if not feed.entries:
                logger.warning(f"No entries found in RSS feed: {feed_url}")
                return []

            entries = []
            for entry in feed.entries:
                parsed_entry = self._parse_rss_entry(entry)
                if parsed_entry:
                    entries.append(parsed_entry)

            logger.info(f"Parsed {len(entries)} entries from RSS feed")
            return entries

        logger.error(f"Max retries exceeded for RSS feed: {feed_url}")
        return []

    def _parse_rss_entry(self, entry):
        """Parse a single RSS feed entry to extract package information.

        PyPI RSS feeds have two formats:
        - packages.xml (new packages): title="package-name added to PyPI", link="/project/package-name/"
        - updates.xml (releases): title="package-name version", link="/project/package-name/version/"

        Args:
            entry: A feedparser entry object

        Returns:
            Dict with package_id, release_id, timestamp, and link, or None if parsing fails
        """
        title = entry.get("title", "")
        link = entry.get("link", "")

        package_id = None
        release_id = None

        # Primary: extract from link (most reliable)
        # Link format: https://pypi.org/project/package-name/ or https://pypi.org/project/package-name/1.0.0/
        if link:
            match = re.search(r"/project/([^/]+)/?(?:([^/]+)/?)?$", link)
            if match:
                package_id = match.group(1)
                release_id = match.group(2) if match.group(2) else None

        # Fallback: try to extract from title
        if not package_id and title:
            # Check for "added to PyPI" pattern (new packages feed)
            if " added to PyPI" in title:
                package_id = title.split(" added to PyPI")[0].strip()
                release_id = None
            elif " added to" in title:
                # Handle case where "PyPI" might be missing
                package_id = title.split(" added to")[0].strip()
                release_id = None
            else:
                # Title format is typically "package-name version" (updates feed)
                parts = title.rsplit(" ", 1)
                if len(parts) == 2:
                    package_id = parts[0].strip()
                    release_id = parts[1].strip()
                else:
                    package_id = title.strip()

        if not package_id:
            logger.debug(f"Could not parse package_id from RSS entry: {title}")
            return None

        # Extract timestamp
        timestamp = None
        if "published_parsed" in entry and entry.published_parsed:
            timestamp = time.mktime(entry.published_parsed)
        elif "updated_parsed" in entry and entry.updated_parsed:
            timestamp = time.mktime(entry.updated_parsed)

        # Apply name filter if set
        if self.filter_name and self.filter_name not in package_id:
            return None

        return {
            "package_id": package_id,
            "release_id": release_id,
            "timestamp": timestamp,
            "link": link,
            "description": entry.get("summary", ""),
        }
