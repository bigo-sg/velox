======================================
Gluten-Flink timestamp golden matrix
======================================

This document describes **how** to extend Flink–Velox timestamp goldens; PR **#128** does not check in probe TSV artifacts.

Purpose
-------

Align Velox ``flinksql`` builtins with Flink 1.19.x under multiple
``table.local-time-zone`` values. Rows from a Flink SQL probe are translated into
C++ ``EXPECT_EQ`` literals in unit tests.

Probe (Gluten-Flink)
----------------------

Run the Flink-side probe UT with ``FLINK_GOLDEN_PROBE=1`` and capture stdout TSV
(see ``FlinkTimestampGoldenProbe`` in ``gluten-flink``). Each row should record:

* zone id
* SQL expression or function name
* Flink result string
* optional precision ``p``

Velox mapping (#127 function names)
-----------------------------------

When adding coverage beyond PR **#128**, prefer named functions from **#127**
(``string_to_timestamp``, ``timestamp_to_ltz``, ``truncate_timestamp``, …) once
planner routes casts to them.

Matrix gaps (relative to current Velox UT)
------------------------------------------

* ``TIMESTAMP`` ↔ ``TIMESTAMP_LTZ`` casts
* ``p`` = 1, 2, 3 precision grid
* ``CURRENT_TIMESTAMP`` / ``NOW`` / ``LOCALTIMESTAMP``
* ``America/Los_Angeles`` adjust paths for additional builtins

PR **#128** session bundle tests are listed in :doc:`gluten_flink_session_timezone`.
Parquet encoding tests are listed in :doc:`gluten_flink_parquet_int96`.