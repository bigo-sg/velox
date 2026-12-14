# Stream JSON baseline deserializer

`StreamJSONRecordDeserializerBaseline.{h,cpp}` is a frozen copy of
`StreamJSONRecordDeserializer` from commit `455f6ce` (last branch commit before
local working-tree changes), with symbols renamed for side-by-side perf tests.

Regenerate after rebasing:

```bash
git show HEAD:velox/connectors/format/StreamJSONRecordDeserializer.h | \
  sed 's/StreamJSONRecordDeserializer/StreamJSONRecordDeserializerBaseline/g; ...' \
  > StreamJSONRecordDeserializerBaseline.h
```

Run micro-benchmark (baseline vs current, folly output with `%` relative rows):

```bash
cmake --build build --target velox_connector_format_json_deser_perf
VELOX_JSON_DESER_PERF_BENCHMARK=1 \
  ./build/velox/connectors/format/tests/velox_connector_format_json_deser_perf
```

Sanity gtest (nexmark payload produces identical vectors):

```bash
./build/velox/connectors/format/tests/velox_connector_format_json_deser_perf \
  --gtest_filter=StreamJSONRecordDeserializerPerfTest.*
```