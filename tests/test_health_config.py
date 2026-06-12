"""Tests for the data-driven health-score rubric in plugins/health_config.py.

These guard the rubric's internal consistency (derived maxima, monotonic buckets) and the
table-lookup helpers. The exact scoring outcomes are pinned by tests/test_health_score.py.
"""

import math

from pyf.aggregator.plugins import health_config as hc


class TestDerivedMaxima:
    def test_recency_max_is_top_bucket(self):
        assert hc.MAX_RECENCY_POINTS == 40

    def test_docs_max_is_description_points(self):
        # Base only; doc URL / project URL / screenshot are extra-credit bonuses.
        assert hc.MAX_DOCS_POINTS == hc.DESCRIPTION_POINTS == 18

    def test_metadata_max_is_sum_of_sub_points(self):
        assert hc.MAX_METADATA_POINTS == 30
        assert hc.MAX_METADATA_POINTS == (
            hc.MAINTAINER_POINTS + hc.LICENSE_POINTS + hc.CLASSIFIER_POINTS
        )

    def test_github_bonus_max_is_sum_of_top_buckets(self):
        assert hc.MAX_GITHUB_BONUS == 30
        assert hc.MAX_GITHUB_BONUS == (
            hc.STARS_BUCKETS[0][1]
            + hc.ACTIVITY_BUCKETS[0][1]
            + hc.ISSUE_RATIO_BUCKETS[0][1]
        )


class TestBucketShape:
    def test_recency_buckets_ascending_with_final_infinity(self):
        bounds = [b[0] for b in hc.RECENCY_BUCKETS]
        assert bounds == sorted(bounds)
        assert bounds[-1] == math.inf

    def test_score_below_buckets_ascending(self):
        for buckets in (hc.ACTIVITY_BUCKETS, hc.ISSUE_RATIO_BUCKETS):
            bounds = [b[0] for b in buckets]
            assert bounds == sorted(bounds)

    def test_stars_buckets_descending(self):
        bounds = [b[0] for b in hc.STARS_BUCKETS]
        assert bounds == sorted(bounds, reverse=True)


class TestScoreBelow:
    def test_picks_first_tier_under_bound(self):
        assert hc.score_below(0, hc.ACTIVITY_BUCKETS) == 10
        assert hc.score_below(29, hc.ACTIVITY_BUCKETS) == 10
        assert hc.score_below(30, hc.ACTIVITY_BUCKETS) == 7  # boundary: not < 30
        assert hc.score_below(89, hc.ACTIVITY_BUCKETS) == 7
        assert hc.score_below(364, hc.ACTIVITY_BUCKETS) == 3

    def test_zero_when_exceeds_all(self):
        assert hc.score_below(365, hc.ACTIVITY_BUCKETS) == 0
        assert hc.score_below(99999, hc.ACTIVITY_BUCKETS) == 0

    def test_issue_ratio_boundaries(self):
        assert hc.score_below(0.0, hc.ISSUE_RATIO_BUCKETS) == 10
        assert hc.score_below(0.1, hc.ISSUE_RATIO_BUCKETS) == 7  # not < 0.1
        assert hc.score_below(0.99, hc.ISSUE_RATIO_BUCKETS) == 3
        assert hc.score_below(1.0, hc.ISSUE_RATIO_BUCKETS) == 0


class TestScoreAtLeast:
    def test_picks_first_tier_meeting_bound(self):
        assert hc.score_at_least(1000, hc.STARS_BUCKETS) == 10
        assert hc.score_at_least(999, hc.STARS_BUCKETS) == 7
        assert hc.score_at_least(500, hc.STARS_BUCKETS) == 7
        assert hc.score_at_least(100, hc.STARS_BUCKETS) == 5
        assert hc.score_at_least(50, hc.STARS_BUCKETS) == 3
        assert hc.score_at_least(10, hc.STARS_BUCKETS) == 1

    def test_zero_below_all(self):
        assert hc.score_at_least(9, hc.STARS_BUCKETS) == 0
        assert hc.score_at_least(0, hc.STARS_BUCKETS) == 0


class TestRecencyLookup:
    def test_fresh_release_has_no_problem(self):
        points, problem = hc.recency_lookup(0)
        assert points == 40
        assert problem is None

    def test_each_tier(self):
        assert hc.recency_lookup(179) == (40, None)
        assert hc.recency_lookup(180) == (30, "last release over 6 months ago")
        assert hc.recency_lookup(364) == (30, "last release over 6 months ago")
        assert hc.recency_lookup(365) == (20, "last release over 1 year ago")
        assert hc.recency_lookup(729) == (20, "last release over 1 year ago")
        assert hc.recency_lookup(730) == (10, "last release over 2 years ago")
        assert hc.recency_lookup(1094) == (10, "last release over 2 years ago")
        assert hc.recency_lookup(1095) == (5, "last release over 3 years ago")
        assert hc.recency_lookup(1824) == (5, "last release over 3 years ago")
        assert hc.recency_lookup(1825) == (0, "last release over 5 years ago")
        assert hc.recency_lookup(99999) == (0, "last release over 5 years ago")
