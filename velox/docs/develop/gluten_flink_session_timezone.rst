=========================================
Gluten-Flink session time zone on Velox
=========================================

Flink Table uses ``table.local-time-zone`` for session-scoped timestamp semantics.
Gluten-Flink maps this to Velox ``QueryConfig``:

* ``session_timezone`` ← ``table.local-time-zone`` (IANA id, e.g. ``Asia/Shanghai``)
* ``adjust_timestamp_to_session_timezone`` ← streaming default ``true`` for GFV

These keys affect flinksql builtins such as ``from_unixtime``, ``unix_timestamp``,
``cast(varchar AS timestamp)`` (via Presto cast hooks), and ``current_date``.

Regression tests: ``SessionTimezoneCompatibilityTest`` (Gluten config bundle) and
``DateTimeFunctionsTest`` (function-level Flink goldens).

Scope
-----

PR **#128** pins the **pair** of session keys with ``from_unixtime``,
``unix_timestamp``, ``cast(varchar AS timestamp)``, and ``current_date`` only.
``TIMESTAMP_LTZ``, ``NOW`` / ``CURRENT_TIMESTAMP``, and CAST precision matrices
are **#125** / **#127** (see :doc:`gluten_flink_timestamp_types`).

Parquet Hive timestamp **encoding** is documented in :doc:`gluten_flink_parquet_int96`.
How to run the PR tests: :doc:`gluten_flink_pr128_testing`.