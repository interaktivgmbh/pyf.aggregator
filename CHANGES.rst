Changelog
=========

1.0.0 (unreleased)
------------------

- Health score: move the scoring rubric (recency/documentation/metadata thresholds and
  GitHub stars/activity/issue bonuses) into a single data-driven table in
  ``plugins/health_config.py``; category maxima are derived from the rubric. Pure refactor,
  scores and ``health_score_breakdown`` are unchanged.
- Fix version sorting: zero-pad version_sortable components to 4 digits
  for correct lexicographic ordering (e.g., version 12.x now sorts above 9.x).


