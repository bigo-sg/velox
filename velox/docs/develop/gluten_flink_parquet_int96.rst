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

When no timestamp encoding option is set, Velox defaults to **INT96** for Hive catalog Parquet tables
(``format=parquet`` and ``connector=hive``). Ordinary ``connector=filesystem``
tables continue to write logical **INT64**. A filesystem table whose files will
be read by Hive can opt in with ``parquet.write.int96.timestamp=true``.

Set Flink's ``parquet.write.int64.timestamp=true`` or use
``parquet.write.int96.timestamp=false`` to write logical **INT64**. A table-level
encoding option overrides the connector default, including when they use
different keys. When both keys are set at the same level, they must select the
same encoding.

Hive timestamp conventions
--------------------------

Gluten-Flink passes the Hive catalog version as ``hive-version`` and the
TaskManager's default JVM time zone as ``jvm_timezone``. A Hive 2 catalog sink
interprets input timestamps as local times in the JVM time zone and writes the
corresponding UTC instants in either physical encoding. Hive 2 INT64 timestamps
are marked as UTC-adjusted in the Parquet schema. A Flink Hive 2 vectorized reader
using the same JVM time zone recovers the original local times from either
encoding. Prefer INT96 for readers that require ``ParquetHiveSerDe``.

Hive 3 catalog sinks keep the input timestamp values, matching the Flink Hive 3
vectorized writer and reader. Filesystem tables that opt into INT96 also keep the
input values by default. Hive timestamp writes require a Hive 2.x or 3.x
version. INT96 writes can use an explicit write time zone when the Hive version
is unavailable or unsupported.
``table.local-time-zone`` controls Flink SQL session semantics independently
of these write defaults.

Set ``parquet.write.int96.timestamp.time-zone`` explicitly to override the
default. Set ``Asia/Shanghai`` for a Hive 2 reader that uses that zone, or
``UTC`` to preserve the input values. This override applies to Hive and
filesystem tables when writing INT96.

INT96 carries no time zone metadata. Cross-engine readers can display the same
file differently. For example, a reader that treats the stored value as a UTC
instant displays a Hive 3 local time differently in a non-UTC session. Use the
same reader convention across files in a table. Changing a write setting
affects new files only. Rewrite existing INT64 files if the chosen Hive reader
cannot read them.

Tests
-----

* ``FileSystemConnectorTest.testWriteConfigInt96Timestamp`` — config defaults and overrides.
* ``FileSystemConnectorTest.testWriteConfigInt96HiveVersion`` — version validation and the explicit time-zone override.
* ``FileSystemConnectorTest.testParquetTimestampInt96WriteReadRoundTrip`` — sink write, INT96 metadata, read-back.
* ``FileSystemConnectorTest.testParquetTimestampInt64WhenInt96Disabled`` — explicit INT64 path for Hive and the ordinary filesystem default.
* ``FileSystemConnectorTest.testWriteConfigInt64Timestamp`` — aliases, overrides, and conflicting values.
* ``FileSystemConnectorTest.testParquetTimestampInt64Hive2Timezone`` — Flink INT64 option, physical type, and UTC-encoded value.
* ``FileSystemConnectorTest.testParquetTimestampInt96HiveTimezone`` — Hive 2 JVM-time-zone conversion, Hive 3 wall-time preservation, and explicit time-zone override for scalar and nested timestamps.
* ``FileSystemConnectorTest.testParquetTimestampInt96HiveTimezoneBoundaries`` — Hive 2 DST gap and overlap handling and fractional nanoseconds before the epoch.
* ``ColumnWriterTest.Int96NanosOfDayBeforeEpoch`` — Julian day and non-negative nanoseconds of day for negative epoch values.
* ``TimeZoneMapTest.getTimeZoneID`` — named offsets with a minute component.

From the Velox build directory, run the connector regressions with:

.. code-block:: console

   cmake --build . --target velox_filesystem_connector_test
   ./velox/connectors/filesystem/tests/velox_filesystem_connector_test \
     --gtest_filter='FileSystemConnectorTest.testWriteConfig*:FileSystemConnectorTest.testParquetTimestamp*'

For read-back validation, use a non-UTC TaskManager JVM time zone and a different
Flink SQL session time zone. Compare the rows read by the Hive 2 SerDe and the
Flink Hive 3 vectorized reader from files produced for their respective
conventions. Include an explicit ``GMT+05:30`` override and a fractional
timestamp before 1970.
