Changelog
=========

1.0.0 (unreleased)
------------------

- GitHub enrichment: fetch repo stats (stars, watchers, open issues, last update) in
  batches of up to 50 repos via a single GraphQL query instead of one REST call per repo;
  top-5 contributors are fetched from the REST contributors endpoint. The PyGithub
  dependency is dropped (shared ``github_client`` module, std-lib + requests). GraphQL
  requires a ``GITHUB_TOKEN``/``GH_TOKEN``; without one, enrichment is skipped with a warning.
- Health score: move the scoring rubric (recency/documentation/metadata thresholds and
  GitHub stars/activity/issue bonuses) into a single data-driven table in
  ``plugins/health_config.py``; category maxima are derived from the rubric. Pure refactor,
  scores and ``health_score_breakdown`` are unchanged.
- Fix version sorting: zero-pad version_sortable components to 4 digits
  for correct lexicographic ordering (e.g., version 12.x now sorts above 9.x).


