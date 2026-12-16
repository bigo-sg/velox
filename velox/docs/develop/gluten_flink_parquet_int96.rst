============================================
Gluten-Flink Parquet TIMESTAMP (INT96) writes
============================================

Background
----------

Hive ``ParquetHiveSerDe`` expects legacy **INT96** physical timestamps. Parquet
**TIMESTAMP** columns stored as logical **INT64** are often read as
``LongWritable`` and fail with ``ClassCastException``. Gluten-Flink streaming
file sinks that offload to Velox use the **filesystem** connector with
``format=parquet``.

Configuration
-------------

Table write parameter: ``parquet.write.int96.timestamp`` (``FileSystemWriteConfig::kWriteInt96Timestamp``).

When unset, Velox defaults to **INT96** if **all** of the following hold:

* ``format=parquet``
* ``connector`` is ``hive`` **or** ``filesystem`` (Gluten sets ``filesystem`` on the Velox filesystem sink; Hive catalog sinks use ``hive``)

Set ``parquet.write.int96.timestamp=false`` to force logical **INT64** timestamps
(for read paths that expect Parquet ``TIMESTAMP_MILLIS`` / ``TIMESTAMP_MICROS``).

Gluten-Flink planner also uses ``putIfAbsent("parquet.write.int96.timestamp", "true")`` when the write format is Parquet on ``FileSystemSinkFactory`` (companion change in ``gluten-flink``, not this Velox repo).

Scope and trade-offs
--------------------

* **In scope:** Hive-compatible Parquet files written through ``FileSystemDataSink``.
* **Default INT96** is intentional for GFV / Hive paths, not for every Parquet consumer.
* INT96 is a legacy encoding; sub-microsecond precision may be lost compared with INT64 logical timestamps.

Out of scope (see :doc:`gluten_flink_timestamp_types`)
-------------------------------------------------------

SQL CAST between ``TIMESTAMP`` and ``TIMESTAMP_LTZ``, precision changes, and
full Flink golden-matrix coverage are tracked under issue **#125** and Velox PR **#127**, not PR **#128**.

Tests
-----

* ``FileSystemConnectorTest.testWriteConfigInt96Timestamp`` — config defaults and overrides.
* ``FileSystemConnectorTest.testParquetTimestampInt96WriteReadRoundTrip`` — sink write, INT96 metadata, read-back.
* ``FileSystemConnectorTest.testParquetTimestampInt64WhenInt96Disabled`` — explicit INT64 path.

See :doc:`gluten_flink_pr128_testing` for example ``ctest`` / binary invocations.