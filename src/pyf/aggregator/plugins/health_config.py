"""Data-driven health-score rubric — every threshold and point value lives here.

The scoring logic in :mod:`pyf.aggregator.plugins.health_score` (base score) and
:mod:`pyf.aggregator.enrichers.health_calculator` (GitHub bonuses) only reads addon
fields and walks the tables below via the helpers in this module. Keeping the rubric in
one place means the point values cannot drift apart, and the category maxima are *derived*
from the rubric so they can never fall out of sync with it.

Documentation lives in the project README; the comments here only label the rubric.
"""

import math

# --- base score: release recency (0-40) -------------------------------------------------
# Walked with score_below(): the first tier whose upper age bound (in days) the release
# falls under wins. Each tier carries the breakdown problem string emitted for it (the
# freshest tier has none). The final +inf tier always matches (">5 years").
RECENCY_BUCKETS = (
    (180, 40, None),
    (365, 30, "last release over 6 months ago"),
    (730, 20, "last release over 1 year ago"),
    (1095, 10, "last release over 2 years ago"),
    (1825, 5, "last release over 3 years ago"),
    (math.inf, 0, "last release over 5 years ago"),
)

# --- base score: documentation (18 base + up to 12 bonus) -------------------------------
DESCRIPTION_POINTS = 18
DOCS_URL_POINTS = 4
DOC_PROJECT_URL_POINTS = 3
SCREENSHOT_POINTS = 5

DOCS_URL_REASON = "has dedicated docs URL"
DOC_PROJECT_URL_REASON = "has documentation project URL"
SCREENSHOT_REASON = "has meaningful screenshots"

MIN_DESCRIPTION_CHARS = 150  # description must be strictly longer than this
README_WORD_THRESHOLD = 500  # READMEs at/above this need no external docs link
DESCRIPTION_TOO_SHORT_PROBLEM = "description too short (<150 chars)"
NOT_ENOUGH_DOCS_PROBLEM = (
    "not enough documentation (extend README to 500+ words or add documentation link)"
)
DOC_URL_KEYWORDS = ("documentation", "docs", "homepage", "home")

# --- base score: metadata (0-30) --------------------------------------------------------
MAINTAINER_POINTS = 10
LICENSE_POINTS = 10
CLASSIFIER_POINTS = 10  # also awarded for >= MIN_KEYWORDS npm keywords
MIN_CLASSIFIERS = 3
MIN_KEYWORDS = 3

NO_MAINTAINER_PROBLEM = "no maintainer info"
NO_AUTHOR_PROBLEM = "no author info"
NO_LICENSE_PROBLEM = "no license"
FEW_CLASSIFIERS_PROBLEM = "fewer than 3 classifiers"
FEW_KEYWORDS_PROBLEM = "fewer than 3 keywords"

# --- GitHub bonuses (added on top of the base score, total capped at MAX_SCORE) ---------
# Stars: walked with score_at_least() — first tier whose lower bound the count meets.
STARS_BUCKETS = (
    (1000, 10),
    (500, 7),
    (100, 5),
    (50, 3),
    (10, 1),
)
# Activity: walked with score_below() on age-in-days since the last GitHub push.
ACTIVITY_BUCKETS = (
    (30, 10),
    (90, 7),
    (180, 5),
    (365, 3),
)
# Issue management: walked with score_below() on the open-issues / stars ratio.
ISSUE_RATIO_BUCKETS = (
    (0.1, 10),
    (0.3, 7),
    (0.5, 5),
    (1.0, 3),
)

ACTIVITY_NONE_PROBLEM = "no GitHub activity in 1+ year"  # activity bonus == 0
ACTIVITY_LIMITED_PROBLEM = "limited GitHub activity (6+ months)"  # activity bonus <= 3
ISSUE_GOOD_BONUS = "good issue management"  # issue bonus >= 5
ISSUE_GOOD_BONUS_THRESHOLD = 5

# --- category maxima, derived from the rubric so they can never drift out of sync -------
MAX_RECENCY_POINTS = RECENCY_BUCKETS[0][1]
MAX_DOCS_POINTS = DESCRIPTION_POINTS  # base only; the doc bonuses are extra credit
MAX_METADATA_POINTS = MAINTAINER_POINTS + LICENSE_POINTS + CLASSIFIER_POINTS
MAX_GITHUB_BONUS = (
    STARS_BUCKETS[0][1] + ACTIVITY_BUCKETS[0][1] + ISSUE_RATIO_BUCKETS[0][1]
)
MAX_SCORE = 100


def score_below(value, buckets):
    """Points for the first ``(upper_bound, points)`` tier ``value`` falls under; 0 if none."""
    for upper_bound, points in buckets:
        if value < upper_bound:
            return points
    return 0


def score_at_least(value, buckets):
    """Points for the first ``(lower_bound, points)`` tier ``value`` meets; 0 if none."""
    for lower_bound, points in buckets:
        if value >= lower_bound:
            return points
    return 0


def recency_lookup(age_days):
    """Return ``(points, problem)`` for a release age in days from :data:`RECENCY_BUCKETS`.

    ``problem`` is ``None`` for the freshest tier; the final ``+inf`` tier always matches.
    """
    for upper_bound, points, problem in RECENCY_BUCKETS:
        if age_days < upper_bound:
            return points, problem
    return 0, RECENCY_BUCKETS[-1][2]
