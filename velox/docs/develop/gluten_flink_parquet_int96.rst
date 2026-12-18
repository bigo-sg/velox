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

Gluten-Flink passes the Hive catalog version and the TaskManager's default
JVM time zone to Velox. By default, a Hive 2 catalog Parquet sink interprets
input timestamps as wall times in that JVM time zone and writes the
corresponding UTC instants. Hive 2 readers using the same local time zone
recover the original wall times.

Hive 3 catalog sinks keep the input timestamp values, matching the Flink
Hive 3 vectorized reader's wall-time convention. This is also the default
for filesystem tables and when the planner supplies no Hive version.
``table.local-time-zone`` controls Flink SQL session semantics independently
of these write defaults.

Set ``parquet.write.int96.timestamp.time-zone`` explicitly to override the
default. For example, set ``Asia/Shanghai`` when writing for a Hive 2 reader
in that time zone from a filesystem table or an older planner. An explicit
value applies to both Hive tables and filesystem tables that opt in to INT96.

INT96 carries no time zone metadata. Use the same reader convention across
files in a table. Changing either setting affects new files only. Existing
INT64 files still need to be rewritten if the chosen Hive reader cannot read
them.

Out of scope (see :doc:`gluten_flink_timestamp_types`)
-------------------------------------------------------

SQL CAST between ``TIMESTAMP`` and ``TIMESTAMP_LTZ``, precision changes, and
full Flink golden-matrix coverage are tracked under issue **#125** and Velox PR **#127**, not PR **#128**.

Tests
-----

* ``FileSystemConnectorTest.testWriteConfigInt96Timestamp`` — config defaults and overrides.
* ``FileSystemConnectorTest.testParquetTimestampInt96WriteReadRoundTrip`` — sink write, INT96 metadata, read-back.
* ``FileSystemConnectorTest.testParquetTimestampInt64WhenInt96Disabled`` — explicit INT64 path for Hive and the ordinary filesystem default.
* ``FileSystemConnectorTest.testParquetTimestampInt96HiveTimezone`` — Hive 2 JVM-time-zone conversion, Hive 3 wall-time preservation, and explicit time-zone override for scalar and nested timestamps.
* ``ColumnWriterTest.Int96NanosOfDayBeforeEpoch`` — Julian day and non-negative nanoseconds of day for negative epoch values.
* ``TimeZoneMapTest.getTimeZoneID`` — named offsets with a minute component.

See :doc:`gluten_flink_pr128_testing` for example ``ctest`` / binary invocations.
