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

When unset, Velox defaults to **INT96** for Hive catalog Parquet tables
(``format=parquet`` and ``connector=hive``). Ordinary ``connector=filesystem``
tables continue to write logical **INT64**. A filesystem table whose files will
be read by Hive can opt in with ``parquet.write.int96.timestamp=true``.

Set ``parquet.write.int96.timestamp=false`` to write logical **INT64**, even
for a Hive table. Table-level values override connector defaults for this
setting.

Hive INT96 wall times
---------------------

Hive's legacy Parquet reader can convert INT96 values from UTC to its reader
time zone. When the sink is a Hive table and writes INT96, Velox interprets
its timestamp values as wall times in the Flink session time zone before
encoding them in UTC. Set ``parquet.write.int96.timestamp.time-zone`` to the
Hive reader's time zone if it differs from the Flink session time zone. Set
it to ``UTC`` when input values already represent UTC instants or the
consumer reads the encoded wall time as-is.

Ordinary filesystem tables that opt in to INT96 preserve their input values
unless they also set ``parquet.write.int96.timestamp.time-zone``. For example,
set it to ``Asia/Shanghai`` for wall-time values consumed by a Hive reader
using that time zone. These settings apply to files written through
``FileSystemDataSink``.

Out of scope (see :doc:`gluten_flink_timestamp_types`)
-------------------------------------------------------

SQL CAST between ``TIMESTAMP`` and ``TIMESTAMP_LTZ``, precision changes, and
full Flink golden-matrix coverage are tracked under issue **#125** and Velox PR **#127**, not PR **#128**.

Tests
-----

* ``FileSystemConnectorTest.testWriteConfigInt96Timestamp`` — config defaults and overrides.
* ``FileSystemConnectorTest.testParquetTimestampInt96WriteReadRoundTrip`` — sink write, INT96 metadata, read-back.
* ``FileSystemConnectorTest.testParquetTimestampInt64WhenInt96Disabled`` — explicit INT64 path for Hive and the ordinary filesystem default.
* ``FileSystemConnectorTest.testParquetTimestampInt96HiveTimezone`` — Hive session zone conversion and explicit filesystem opt-in for scalar and nested timestamps.

See :doc:`gluten_flink_pr128_testing` for example ``ctest`` / binary invocations.
