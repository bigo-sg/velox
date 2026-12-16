=========================================
Gluten-Flink TIMESTAMP types (issue #125)
=========================================

PR **#128** (Parquet INT96 + session ``QueryConfig`` regressions) does **not** close issue **#125**. This page records what remains and where to track it.

What PR #128 covers
-------------------

* Parquet **physical** timestamp encoding for filesystem / Hive table writes
  (:doc:`gluten_flink_parquet_int96`).
* Gluten streaming session keys ``session_timezone`` and
  ``adjust_timestamp_to_session_timezone`` for selected flinksql builtins
  (:doc:`gluten_flink_session_timezone`).

What is still open (#125 / PR #127 / planner)
---------------------------------------------

* ``TIMESTAMP(p)`` vs ``TIMESTAMP_LTZ(p)`` casts and precision truncation
* ``cast(varchar AS TIMESTAMP_LTZ)``, ``to_timestamp_ltz``, ``localtimestamp``
* ``CURRENT_TIMESTAMP`` / ``NOW`` SQL goldens vs Flink
* Planner lowering to dedicated Velox functions (not generic ``cast``) per **#127**
* End-to-end Gluten-Flink SQL dual-run matrices (see golden-matrix workflow below)

Golden-matrix workflow (documentation only)
-------------------------------------------

Flink SQL probes (env ``FLINK_GOLDEN_PROBE=1``) produce TSV rows that map to
Velox flinksql tests. Maintain probe output outside this tree or regenerate in
CI; Velox UT should cite fixed literals (as in ``DateTimeFunctionsTest`` and
``SessionTimezoneCompatibilityTest``).

Recommended probe dimensions:

* Session zones: ``UTC``, ``Asia/Shanghai``, ``America/Los_Angeles``
* Functions: ``unix_timestamp``, ``from_unixtime``, ``to_timestamp``,
  ``to_timestamp_ltz``, cast matrix, temporal keywords

Related Velox tests today: ``DateTimeFunctionsTest``, ``SessionTimezoneCompatibilityTest``,
``TemporalFunctionsTest`` (partial).