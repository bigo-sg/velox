=========================================
Gluten-Flink session time zone on Velox
=========================================

Flink Table uses ``table.local-time-zone`` for session-scoped timestamp semantics.
Gluten-Flink maps this to Velox ``QueryConfig``:

* ``session_timezone`` ← ``table.local-time-zone`` (IANA id, e.g. ``Asia/Shanghai``)
* ``adjust_timestamp_to_session_timezone`` ← streaming default ``true`` for GFV

The Flink SQL functions ``from_unixtime``, ``unix_timestamp``, and
``current_date`` use the session time zone independently of the adjustment flag.
The generic Velox ``cast(varchar AS timestamp)`` uses both settings.

``SessionTimezoneCompatibilityTest`` covers the native cast using these query
settings directly. Function-level coverage lives in ``DateTimeFunctionsTest``
and ``TemporalFunctionsTest``.

From the Velox build directory:

.. code-block:: console

   cmake --build . --target velox_functions_flinksql_test
   ./velox/functions/flinksql/tests/velox_functions_flinksql_test \
     --gtest_filter='SessionTimezoneCompatibilityTest.*'

See :doc:`gluten_flink_parquet_int96` for the separate Hive write-time setting.
