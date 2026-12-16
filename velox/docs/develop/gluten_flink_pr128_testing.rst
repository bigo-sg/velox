=============================
Testing Gluten-Flink PR #128
=============================

Targets introduced or extended by PR **#128**.

Filesystem connector
--------------------

.. code-block:: console

   cd <velox-build-dir>
   cmake --build . --target velox_filesystem_connector_test
   ./velox/connectors/filesystem/tests/velox_filesystem_connector_test \
     --gtest_filter='FileSystemConnectorTest.testWriteConfigInt96Timestamp:\
   FileSystemConnectorTest.testParquetTimestamp*'

Flink SQL session timezone
--------------------------

.. code-block:: console

   cmake --build . --target velox_functions_flinksql_test
   ./velox/functions/flinksql/tests/velox_functions_flinksql_test \
     --gtest_filter='SessionTimezoneCompatibilityTest.*'

Or via CTest (when ``VELOX_BUILD_TESTING`` is on):

.. code-block:: console

   ctest -R 'velox_filesystem_connector_test|velox_functions_flinksql_test' \
     --output-on-failure

Recorded run (maintainer)
-------------------------

* **Date:** 2026-12-16
* **Branch:** ``fix_data_type_mismatch_flink`` @ squash commit (PR **#128**)
* **Targets:** ``velox_filesystem_connector_test`` (Parquet INT96 filters above),
  ``velox_functions_flinksql_test`` (``SessionTimezoneCompatibilityTest``)
* **Note:** Full ``velox_filesystem_connector_test`` may require HDFS mini-cluster
  for some cases; Parquet INT96 tests use local ``file://`` only.

Manual optional
---------------

Write a small Parquet file through a GFV pipeline with ``connector=filesystem``,
``format=parquet``, and read from Hive ``ParquetHiveSerDe`` to confirm no
``ClassCastException`` on timestamp columns.