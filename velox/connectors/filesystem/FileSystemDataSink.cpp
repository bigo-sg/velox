/*
 * Copyright (c) Facebook, Inc. and its affiliates.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "velox/connectors/filesystem/FileSystemDataSink.h"
#include <common/compression/Compression.h>
#include <folly/json.h>
#include <algorithm>
#include "boost/uuid/uuid.hpp"
#include "boost/uuid/uuid_generators.hpp"
#include "boost/uuid/uuid_io.hpp"
#include "velox/common/base/Fs.h"
#include "velox/dwio/catalog/fbhive/FileUtils.h"
#include "velox/dwio/common/FileSink.h"
#include "velox/dwio/common/Options.h"
#include "velox/dwio/parquet/writer/Writer.h"
#include "velox/exec/OperatorUtils.h"
#include "velox/functions/flinksql/SessionTimeZone.h"
#include "velox/type/tz/TimeZoneMap.h"

namespace facebook::velox::connector::filesystem {
#define WRITER_NON_RECLAIMABLE_SECTION_GUARD(index)       \
  memory::NonReclaimableSectionGuard nonReclaimableGuard( \
      writerInfo_[(index)]->nonReclaimableSectionHolder.get())

namespace {

bool containsTimestamp(const Type& type) {
  if (type.isTimestamp()) {
    return true;
  }
  for (auto i = 0; i < type.size(); ++i) {
    if (containsTimestamp(*type.childAt(i))) {
      return true;
    }
  }
  return false;
}

} // namespace

// Returns the type of non-partition data columns.
RowTypePtr getNonPartitionTypes(
    const std::vector<column_index_t>& dataCols,
    const RowTypePtr& inputType) {
  std::vector<std::string> childNames;
  std::vector<TypePtr> childTypes;
  const auto& dataSize = dataCols.size();
  childNames.reserve(dataSize);
  childTypes.reserve(dataSize);
  for (const auto& dataCol : dataCols) {
    childNames.push_back(inputType->nameOf(dataCol));
    childTypes.push_back(inputType->childAt(dataCol));
  }
  return ROW(std::move(childNames), std::move(childTypes));
}

// Returns the column indices of non-partition data columns.
std::vector<column_index_t> getNonPartitionChannels(
    const std::vector<column_index_t>& partitionChannels,
    const column_index_t childrenSize) {
  std::vector<column_index_t> dataChannels;
  dataChannels.reserve(childrenSize - partitionChannels.size());

  for (column_index_t i = 0; i < childrenSize; i++) {
    if (std::find(partitionChannels.cbegin(), partitionChannels.cend(), i) ==
        partitionChannels.cend()) {
      dataChannels.push_back(i);
    }
  }
  return dataChannels;
}

FileSystemDataSink::FileSystemDataSink(
    const RowTypePtr& inputType,
    const std::shared_ptr<FileSystemInsertTableHandle>& insertTableHandle,
    const ConnectorQueryCtx* connectorQueryCtx,
    const FileSystemWriteConfigPtr& writeConfig,
    const std::vector<uint32_t>& partitionIndexes,
    const std::vector<std::string>& partitionKeys)
    : inputType_(std::move(inputType)),
      insertTableHandle_(std::move(insertTableHandle)),
      queryCtx_(connectorQueryCtx),
      writeConfig_(writeConfig),
      maxOpenWriters_(writeConfig_->maxPartitionsPerWriter()),
      partitionChannels_(partitionIndexes),
      partitionKeys_(partitionKeys),
      partitionIdGenerator_(
          !partitionChannels_.empty()
              ? std::make_unique<FsPartitionIdGenerator>(
                    inputType_,
                    partitionChannels_,
                    partitionKeys_,
                    maxOpenWriters_,
                    queryCtx_->memoryPool(),
                    writeConfig_->isPartitionPathAsLowerCase())
              : nullptr),
      dataChannels_(
          getNonPartitionChannels(partitionChannels_, inputType_->size())),
      writerFactory_(dwio::common::getWriterFactory(writeConfig_->getFormat())),
      fileNameGenerator_(std::make_shared<FsFileNameGenerator>(
          queryCtx_->sessionProperties()->get<std::string>("query_uuid", ""),
          "",
          queryCtx_->sessionProperties()->get<std::string>(
              "task_index",
              "0"))) {}

const std::unique_ptr<dwio::common::Writer> FileSystemDataSink::createWriter(
    const std::string& writePath,
    const FsWriterInfoPtr& writerInfo,
    const std::shared_ptr<io::IoStatistics>& ioStats) {
  std::shared_ptr<dwio::common::WriterOptions> options =
      writerFactory_->createWriterOptions();
  const auto* connectorSessionProperties = queryCtx_->sessionProperties();
  // Only overwrite options in case they were not already provided.
  if (options->schema == nullptr) {
    options->schema = getNonPartitionTypes(dataChannels_, inputType_);
  }
  if (options->memoryPool == nullptr) {
    options->memoryPool = writerInfo->writerPool.get();
  }

  if (!options->compressionKind) {
    options->compressionKind = writeConfig_->getFileCompressionType();
  }

  if (auto* parquetOptions =
          dynamic_cast<parquet::WriterOptions*>(options.get())) {
    // Hive ParquetHiveSerDe expects INT96 timestamps; INT64 logical timestamps
    // surface as LongWritable and fail Hive reads with ClassCastException.
    parquetOptions->writeInt96AsTimestamp =
        writeConfig_->writeInt96AsTimestamp();
    // Timestamp-specific validation is only relevant when the schema contains
    // a timestamp. A timestamp-free Hive Parquet table should not require
    // Hive version or JVM time-zone settings just to create its writer.
    if (containsTimestamp(*options->schema)) {
      const auto timezone = writeConfig_->parquetTimestampInputTimezone(
          *connectorSessionProperties, parquetOptions->writeInt96AsTimestamp);
      if (!timezone.empty()) {
        const auto* zone = tz::locateZone(timezone);
        if (zone->id() != 0) {
          parquetOptions->timestampInputTimezone = zone;
        }
        if (!parquetOptions->writeInt96AsTimestamp) {
          // The Arrow timezone marks the Parquet INT64 values as UTC instants.
          parquetOptions->parquetWriteTimestampTimeZone = "UTC";
        }
      }
    }
    if (options->compressionKind == common::CompressionKind_ZSTD &&
        !parquetOptions->codecOptions) {
      parquetOptions->codecOptions = std::make_shared<parquet::CodecOptions>(
          writeConfig_->getZstdCompressionLevel());
    }
  }

  if (options->nonReclaimableSection == nullptr) {
    options->nonReclaimableSection =
        writerInfo->nonReclaimableSectionHolder.get();
  }

  if (options->memoryReclaimerFactory == nullptr ||
      options->memoryReclaimerFactory() == nullptr) {
    options->memoryReclaimerFactory = []() {
      return exec::MemoryReclaimer::create();
    };
  }
  // options->sessionTimezoneName = queryCtx_->sessionTimezone();
  options->adjustTimestampToTimezone = queryCtx_->adjustTimestampToTimezone();
  options->processConfigs(*writeConfig_->config(), *connectorSessionProperties);
  // Prevents the memory allocation during the writer creation.
  return writerFactory_->createWriter(
      dwio::common::FileSink::create(
          writePath,
          {
              .bufferWrite = false,
              // .fileCreateConfig = writeConfig_->config(),
              .pool = writerInfo->sinkPool.get(),
              .metricLogger = dwio::common::MetricsLog::voidLog(),
              .stats = ioStats.get(),
          }),
      options);
}

const std::pair<std::string, std::string>
FileSystemDataSink::getWriterFileNames(const std::string& bucketId) {
  return fileNameGenerator_->gen(bucketId);
}

namespace {
bool isRemoteUri(const std::string& path) {
  // TODO: add other remote filesystems support.
  return path.find("hdfs://") == 0;
}

std::string joinUriPath(const std::string& directory, const std::string& name) {
  if (directory.empty()) {
    return name;
  }
  if (directory.back() == '/') {
    return directory + name;
  }
  return directory + "/" + name;
}

std::string makePartitionDirectory(
    const std::string& tableDirectory,
    const std::optional<std::string>& partitionSubdirectory) {
  if (!partitionSubdirectory.has_value()) {
    return tableDirectory;
  }
  if (isRemoteUri(tableDirectory)) {
    return joinUriPath(tableDirectory, partitionSubdirectory.value());
  }
  return (fs::path(tableDirectory) / partitionSubdirectory.value()).string();
}

void validatePendingFileState(const folly::dynamic& pendingFile) {
  VELOX_USER_CHECK(
      pendingFile.isObject(),
      "Invalid filesystem checkpoint state: pending file must be an object");
  const auto requireInt = [&](const char* key) {
    VELOX_USER_CHECK(
        pendingFile.count(key) && pendingFile[key].isInt(),
        "Invalid filesystem checkpoint state: pending file missing int field "
        "'{}'",
        key);
  };
  const auto requireBool = [&](const char* key) {
    VELOX_USER_CHECK(
        pendingFile.count(key) && pendingFile[key].isBool(),
        "Invalid filesystem checkpoint state: pending file missing bool field "
        "'{}'",
        key);
  };
  const auto requireString = [&](const char* key) {
    VELOX_USER_CHECK(
        pendingFile.count(key) && pendingFile[key].isString(),
        "Invalid filesystem checkpoint state: pending file missing string "
        "field '{}'",
        key);
  };
  requireInt("checkpointId");
  requireBool("hasPartition");
  requireString("partitionName");
  requireString("targetFileName");
  requireString("targetDirectory");
  requireString("writeFileName");
  requireString("writeDirectory");
  requireInt("createTime");
  requireBool("committed");
  requireBool("fileRolled");
}

} // namespace

std::string FileSystemDataSink::bucketIdForPartition(
    const std::optional<std::string>& partition) const {
  return partition.value_or("");
}

FsWriterParameters FileSystemDataSink::getWriterParameters(
    const std::optional<std::string>& partition) {
  auto [targetFileName, writeFileName] =
      getWriterFileNames(bucketIdForPartition(partition));
  return FsWriterParameters{
      partition,
      targetFileName,
      makePartitionDirectory(writeConfig_->getPath(), partition),
      writeFileName,
      makePartitionDirectory(writeConfig_->getPath(), partition)};
}

std::shared_ptr<memory::MemoryPool> FileSystemDataSink::createWriterPool(
    const FsWriterId& writerId) {
  auto* connectorPool = queryCtx_->connectorMemoryPool();
  return connectorPool->addAggregateChild(
      fmt::format("{}.{}", connectorPool->name(), writerId.toString()));
}

std::shared_ptr<memory::MemoryPool> createSinkPool(
    const std::shared_ptr<memory::MemoryPool>& writerPool) {
  return writerPool->addLeafChild(fmt::format("{}.sink", writerPool->name()));
}

void FileSystemDataSink::addPendingWriter(const FsWriterInfoPtr& writerInfo) {
  if (writerInfo->isCommitted()) {
    return;
  }
  if (std::find(
          pendingWriterInfo_.begin(), pendingWriterInfo_.end(), writerInfo) !=
      pendingWriterInfo_.end()) {
    return;
  }
  for (const auto& [_, checkpointWriterInfo] : checkpointWriterInfo_) {
    if (std::find(
            checkpointWriterInfo.begin(),
            checkpointWriterInfo.end(),
            writerInfo) != checkpointWriterInfo.end()) {
      return;
    }
  }
  pendingWriterInfo_.emplace_back(writerInfo);
}

uint32_t FileSystemDataSink::appendWriter(const FsWriterId& id) {
  // Check max open writers.
  VELOX_USER_CHECK_LE(
      writers_.size(), maxOpenWriters_, "Exceeded open writer limit");
  VELOX_CHECK_EQ(writers_.size(), writerInfo_.size());
  VELOX_CHECK_EQ(writerIndexMap_.size(), writerInfo_.size());

  std::optional<std::string> partitionName;
  if (isPartitioned()) {
    partitionName =
        partitionIdGenerator_->fsPartitionName(id.partitionId.value());
    partitionCreateTimeMs_.try_emplace(
        partitionName.value(), static_cast<int64_t>(std::time(nullptr)) * 1000);
  }

  // Without explicitly setting flush policy, the default memory based flush
  // policy is used.
  auto writerParameters = getWriterParameters(partitionName);
  if (!fs_) {
    fs_ = filesystems::getFileSystem(
        writerParameters.writeDirectory(), writeConfig_->config());
  }
  // hdfsCreateDirectory uses mkdirs and creates missing parent directories.
  fs_->mkdir(writerParameters.writeDirectory());
  const auto writeFilePath = joinUriPath(
      writerParameters.writeDirectory(), writerParameters.writeFileName());
  auto writerPool = createWriterPool(id);
  auto sinkPool = createSinkPool(writerPool);
  writerInfo_.emplace_back(
      std::make_shared<FsWriterInfo>(
          std::move(writerParameters),
          std::move(writerPool),
          std::move(sinkPool),
          std::time(nullptr)));
  ioStats_.emplace_back(std::make_shared<io::IoStatistics>());
  // setMemoryReclaimers(writerInfo_.back().get(), ioStats_.back().get());
  auto writer =
      createWriter(writeFilePath, writerInfo_.back(), ioStats_.back());
  writers_.emplace_back(std::move(writer));
  // Extends the buffer used for partition rows calculations.
  partitionSizes_.emplace_back(0);
  partitionRows_.emplace_back(nullptr);
  rawPartitionRows_.emplace_back(nullptr);

  writerIndexMap_.emplace(id, writers_.size() - 1);
  return writerIndexMap_[id];
}

uint32_t FileSystemDataSink::updateWriter(const FsWriterId& id) {
  VELOX_USER_CHECK_LE(
      writers_.size(), maxOpenWriters_, "Exceeded open writer limit");
  VELOX_CHECK_EQ(writers_.size(), writerInfo_.size());
  VELOX_CHECK_EQ(writerIndexMap_.size(), writerInfo_.size());
  auto it = writerIndexMap_.find(id);
  VELOX_CHECK(it != writerIndexMap_.end());
  uint32_t index = it->second;
  const auto writerInfo = writerInfo_[index];
  const std::optional<std::string> partitionName =
      writerInfo->writerParameters.partitionName();
  auto writerParameters = getWriterParameters(partitionName);
  addPendingWriter(writerInfo_[index]);
  writerInfo_[index] = std::make_shared<FsWriterInfo>(
      std::move(writerParameters),
      writerInfo_[index]->writerPool,
      writerInfo_[index]->sinkPool,
      std::time(nullptr));
  const auto writePath = joinUriPath(
      writerParameters.writeDirectory(), writerParameters.writeFileName());
  auto writer = createWriter(writePath, writerInfo_[index], ioStats_[index]);
  writers_[index] = std::move(writer);
  return index;
}

uint32_t FileSystemDataSink::ensureWriter(const FsWriterId& id) {
  auto it = writerIndexMap_.find(id);
  if (it != writerIndexMap_.end()) {
    uint32_t index = it->second;
    if (writerInfo_[index]->shouldUpdateWriter(writeConfig_)) {
      if (!writerInfo_[index]->isCommitted() && writers_[index] != nullptr) {
        writers_[index]->flush();
        writers_[index]->close();
      }
      return updateWriter(id);
    }
    if (writers_[index] == nullptr) {
      // Recover if the writer was closed (e.g. after commit) but rolling was
      // not triggered.
      return updateWriter(id);
    }
    return index;
  }
  return appendWriter(id);
}

RowVectorPtr makeDataInput(
    const std::vector<column_index_t>& dataCols,
    const RowVectorPtr& input) {
  std::vector<VectorPtr> childVectors;
  childVectors.reserve(dataCols.size());
  for (int dataCol : dataCols) {
    childVectors.push_back(input->childAt(dataCol));
  }

  return std::make_shared<RowVector>(
      input->pool(),
      getNonPartitionTypes(dataCols, asRowType(input->type())),
      input->nulls(),
      input->size(),
      std::move(childVectors),
      input->getNullCount());
}

void FileSystemDataSink::write(size_t index, RowVectorPtr input) {
  WRITER_NON_RECLAIMABLE_SECTION_GUARD(index);
  auto dataInput = makeDataInput(dataChannels_, input);
  VELOX_CHECK_NOT_NULL(
      writers_[index], "Writer is null at index {} after ensureWriter", index);
  writers_[index]->write(dataInput);
  if (writeConfig_->flushOnWrite()) {
    writers_[index]->flush();
  }
  if (writeConfig_->getFileCompressionType() == common::CompressionKind_NONE) {
    writerInfo_[index]->inputSizeInBytes += dataInput->inMemoryBytes();
  } else {
    writerInfo_[index]->inputSizeInBytes += dataInput->estimateFlatSize();
  }
  writerInfo_[index]->numWrittenRows += dataInput->size();
}

void FileSystemDataSink::computePartitionIds(const RowVectorPtr& input) {
  VELOX_CHECK(isPartitioned());
  if (isPartitioned()) {
    if (!writeConfig_->allowNullPartitionKeys()) {
      // Check that there are no nulls in the partition keys.
      for (auto& partitionIdx : partitionChannels_) {
        auto col = input->childAt(partitionIdx);
        if (col->mayHaveNulls()) {
          for (auto i = 0; i < col->size(); ++i) {
            VELOX_USER_CHECK(
                !col->isNullAt(i),
                "Partition key must not be null: {}",
                input->type()->asRow().nameOf(partitionIdx));
          }
        }
      }
    }
    // partitionIds_ is a vector of uint64_t, each element is the partition id
    // of the input row.
    partitionIdGenerator_->run(input, partitionIds_);
  }
}

FsWriterId FileSystemDataSink::getWriterId(size_t row) const {
  std::optional<int32_t> partitionId;
  if (isPartitioned()) {
    VELOX_CHECK_LT(partitionIds_[row], std::numeric_limits<uint32_t>::max());
    partitionId = static_cast<uint32_t>(partitionIds_[row]);
  }
  return FsWriterId{partitionId};
}

void FileSystemDataSink::splitInputRowsAndEnsureWriters() {
  VELOX_CHECK(isPartitioned());

  std::fill(partitionSizes_.begin(), partitionSizes_.end(), 0);

  const auto partitionIdsSize = isPartitioned() ? partitionIds_.size() : 0;
  std::vector<uint32_t> partitionToWriterIndex(
      partitionIdGenerator_->numPartitions(),
      std::numeric_limits<uint32_t>::max());
  for (auto row = 0; row < partitionIdsSize; ++row) {
    const auto partitionId = partitionIds_[row];
    VELOX_CHECK_LT(partitionId, partitionToWriterIndex.size());

    auto& index = partitionToWriterIndex[partitionId];
    if (index == std::numeric_limits<uint32_t>::max()) {
      VELOX_CHECK_LT(partitionId, std::numeric_limits<uint32_t>::max());
      index = ensureWriter(FsWriterId{static_cast<uint32_t>(partitionId)});
    }

    VELOX_DCHECK_LT(index, partitionSizes_.size());
    VELOX_DCHECK_EQ(partitionSizes_.size(), partitionRows_.size());
    VELOX_DCHECK_EQ(partitionRows_.size(), rawPartitionRows_.size());
    if (FOLLY_UNLIKELY(partitionRows_[index] == nullptr) ||
        (partitionRows_[index]->capacity() <
         partitionIdsSize * sizeof(vector_size_t))) {
      partitionRows_[index] =
          allocateIndices(partitionIdsSize, queryCtx_->memoryPool());
      rawPartitionRows_[index] =
          partitionRows_[index]->asMutable<vector_size_t>();
    }
    rawPartitionRows_[index][partitionSizes_[index]] = row;
    // partitionSizes_[index] is the number of rows in the partition.
    ++partitionSizes_[index];
  }

  for (uint32_t i = 0; i < partitionSizes_.size(); ++i) {
    if (partitionSizes_[i] != 0) {
      VELOX_CHECK_NOT_NULL(partitionRows_[i]);
      partitionRows_[i]->setSize(partitionSizes_[i] * sizeof(vector_size_t));
    }
  }
}

std::optional<uint32_t> FileSystemDataSink::singlePartitionIdInCurrentBatch()
    const {
  if (partitionIds_.empty()) {
    return std::nullopt;
  }

  const auto firstPartitionId = partitionIds_[0];
  for (vector_size_t row = 1; row < partitionIds_.size(); ++row) {
    if (partitionIds_[row] != firstPartitionId) {
      return std::nullopt;
    }
  }

  VELOX_CHECK_LT(firstPartitionId, std::numeric_limits<uint32_t>::max());
  return static_cast<uint32_t>(firstPartitionId);
}

void FileSystemDataSink::writePartitionedInput(RowVectorPtr input) {
  if (const auto partitionId = singlePartitionIdInCurrentBatch()) {
    const auto index = ensureWriter(FsWriterId{*partitionId});
    write(index, input);
    return;
  }

  // All inputs belong to a single non-bucketed partition. The partition id
  // must be zero.
  if (partitionIdGenerator_->numPartitions() == 1) {
    const auto index = ensureWriter(FsWriterId{0});
    write(index, input);
    return;
  }

  splitInputRowsAndEnsureWriters();
  for (auto index = 0; index < writers_.size(); ++index) {
    const vector_size_t partitionSize = partitionSizes_[index];
    if (partitionSize == 0) {
      continue;
    }

    RowVectorPtr writerInput = partitionSize == input->size()
        ? input
        : exec::wrap(partitionSize, partitionRows_[index], input);
    write(index, writerInput);
  }
}

void FileSystemDataSink::appendData(RowVectorPtr input) {
  checkRunning();
  // Write to unpartitioned table.
  if (!isPartitioned()) {
    const FsWriterId writerId{0};
    const auto index = ensureWriter(writerId);
    write(index, input);
    return;
  }

  // Compute partition numbers.
  computePartitionIds(input);

  // Lazy load all the input columns.
  for (column_index_t i = 0; i < input->childrenSize(); ++i) {
    input->childAt(i)->loadedVector();
  }

  writePartitionedInput(input);
}

void FileSystemDataSink::setState(State newState) {
  checkStateTransition(state_, newState);
  state_ = newState;
}

/// Validates the state transition from 'oldState' to 'newState'.
void FileSystemDataSink::checkStateTransition(State oldState, State newState) {
  switch (oldState) {
    case State::kRunning:
      if (newState == State::kAborted || newState == State::kFinishing) {
        return;
      }
      break;
    case State::kFinishing:
      if (newState == State::kAborted || newState == State::kClosed ||
          // The finishing state is reentry state if we yield in the middle of
          // finish processing if a single run takes too long.
          newState == State::kFinishing) {
        return;
      }
      [[fallthrough]];
    case State::kAborted:
    case State::kClosed:
    default:
      break;
  }
  VELOX_FAIL(
      "Unexpected state transition from {} to {}",
      stateString(oldState),
      stateString(newState));
}

bool FileSystemDataSink::finish() {
  // Flush is reentry state.
  setState(State::kFinishing);
  for (int i = 0; i < writers_.size(); ++i) {
    WRITER_NON_RECLAIMABLE_SECTION_GUARD(i);
    if (writers_[i] != nullptr && !writers_[i]->finish()) {
      return false;
    }
  }
  return true;
}

void FileSystemDataSink::abort() {
  setState(State::kAborted);
  closeInternal();
}

void FileSystemDataSink::closeInternal() {
  VELOX_CHECK_NE(stateString(state_), "RUNNING");
  VELOX_CHECK_NE(stateString(state_), "FLUSHING");

  if (state_ == State::kClosed) {
    for (int i = 0; i < writers_.size(); ++i) {
      WRITER_NON_RECLAIMABLE_SECTION_GUARD(i);
      if (writers_[i] != nullptr) {
        writers_[i]->close();
        writers_[i] = nullptr;
      }
    }
  } else {
    for (int i = 0; i < writers_.size(); ++i) {
      WRITER_NON_RECLAIMABLE_SECTION_GUARD(i);
      if (writers_[i] != nullptr) {
        writers_[i]->abort();
        writers_[i] = nullptr;
      }
    }
  }
}

void FileSystemDataSink::setWatermark(int64_t watermark) {
  if (watermark > watermark_) {
    watermark_ = watermark;
  }
}

std::vector<std::string> FileSystemDataSink::snapshot(int64_t checkpointId) {
  for (uint32_t index = 0; index < writers_.size(); ++index) {
    VELOX_CHECK_LT(index, writerInfo_.size());
    if (writers_[index] == nullptr || writerInfo_[index]->isCommitted()) {
      continue;
    }
    if (!writeConfig_->flushOnWrite()) {
      writers_[index]->flush();
    }
    writers_[index]->close();
    writers_[index] = nullptr;
    addPendingWriter(writerInfo_[index]);
  }

  if (!pendingWriterInfo_.empty()) {
    auto& checkpointWriterInfo = checkpointWriterInfo_[checkpointId];
    checkpointWriterInfo.insert(
        checkpointWriterInfo.end(),
        pendingWriterInfo_.begin(),
        pendingWriterInfo_.end());
    pendingWriterInfo_.clear();
  }
  return snapshotBucketState(checkpointId);
}

std::vector<std::string> FileSystemDataSink::snapshotBucketState(
    int64_t checkpointId) const {
  folly::dynamic state = folly::dynamic::object;
  state["connector"] = "filesystem";
  state["checkpointId"] = checkpointId;
  // StreamingFileSink stores maxPartCounter in a separate partCounterState.
  state["partCounter"] = fileNameGenerator_->maxPartCounter();
  state["pendingFiles"] = folly::dynamic::array;

  for (const auto& [pendingCheckpointId, writerInfos] : checkpointWriterInfo_) {
    for (const auto& writerInfo : writerInfos) {
      const auto& writerParams = writerInfo->writerParameters;
      folly::dynamic pendingFile = folly::dynamic::object;
      pendingFile["checkpointId"] = pendingCheckpointId;
      pendingFile["bucketId"] =
          bucketIdForPartition(writerParams.partitionName());
      pendingFile["partitionName"] = writerParams.partitionName().value_or("");
      pendingFile["hasPartition"] = writerParams.partitionName().has_value();
      pendingFile["targetFileName"] = writerParams.targetFileName();
      pendingFile["targetDirectory"] = writerParams.targetDirectory();
      pendingFile["writeFileName"] = writerParams.writeFileName();
      pendingFile["writeDirectory"] = writerParams.writeDirectory();
      pendingFile["createTime"] =
          static_cast<int64_t>(writerInfo->createTime());
      pendingFile["committed"] = writerInfo->isCommitted();
      pendingFile["fileRolled"] = writerInfo->isFileRolled();
      state["pendingFiles"].push_back(std::move(pendingFile));
    }
  }

  return {folly::toJson(state)};
}

void FileSystemDataSink::restoreState(
    const std::vector<std::string>& checkpointRecords) {
  for (const auto& checkpointRecord : checkpointRecords) {
    folly::dynamic state;
    try {
      state = folly::parseJson(checkpointRecord);
    } catch (const std::exception&) {
      continue;
    }
    if (!state.isObject() || !state.count("connector") ||
        !state["connector"].isString() ||
        state["connector"].asString() != "filesystem") {
      continue;
    }

    // Prefer StreamingFileSink-style global max partCounter. Fall back to the
    // legacy per-bucket buckets[].partCounter format by taking the max.
    if (state.count("partCounter")) {
      VELOX_USER_CHECK(
          state["partCounter"].isInt(),
          "Invalid filesystem checkpoint state: partCounter must be an int");
      const auto partCounter = state["partCounter"].asInt();
      VELOX_USER_CHECK_GE(partCounter, 0, "Invalid restored part counter");
      fileNameGenerator_->restoreMaxPartCounter(
          static_cast<uint64_t>(partCounter));
    } else if (state.count("buckets")) {
      VELOX_USER_CHECK(
          state["buckets"].isArray(),
          "Invalid filesystem checkpoint state: buckets must be an array");
      for (const auto& bucket : state["buckets"]) {
        VELOX_USER_CHECK(
            bucket.isObject() && bucket.count("partCounter") &&
                bucket["partCounter"].isInt(),
            "Invalid filesystem checkpoint state: each bucket must be an "
            "object with an int partCounter");
        const auto partCounter = bucket["partCounter"].asInt();
        VELOX_USER_CHECK_GE(partCounter, 0, "Invalid restored part counter");
        fileNameGenerator_->restoreMaxPartCounter(
            static_cast<uint64_t>(partCounter));
      }
    }

    if (!state.count("pendingFiles")) {
      continue;
    }
    VELOX_USER_CHECK(
        state["pendingFiles"].isArray(),
        "Invalid filesystem checkpoint state: pendingFiles must be an array");
    int32_t restoredFileIndex = 0;
    for (const auto& pendingFile : state["pendingFiles"]) {
      validatePendingFileState(pendingFile);
      const auto pendingCheckpointId = pendingFile["checkpointId"].asInt();
      const bool hasPartition = pendingFile["hasPartition"].asBool();
      std::optional<std::string> partitionName = std::nullopt;
      if (hasPartition) {
        partitionName = pendingFile["partitionName"].asString();
        partitionCreateTimeMs_.try_emplace(
            partitionName.value(), pendingFile["createTime"].asInt() * 1000);
      }

      auto* connectorPool = queryCtx_->connectorMemoryPool();
      auto writerPool = connectorPool->addAggregateChild(fmt::format(
          "{}.restored-file-system-sink.{}.{}",
          connectorPool->name(),
          pendingCheckpointId,
          restoredFileIndex++));
      auto sinkPool = createSinkPool(writerPool);
      auto writerInfo = std::make_shared<FsWriterInfo>(
          FsWriterParameters{
              partitionName,
              pendingFile["targetFileName"].asString(),
              pendingFile["targetDirectory"].asString(),
              pendingFile["writeFileName"].asString(),
              pendingFile["writeDirectory"].asString()},
          std::move(writerPool),
          std::move(sinkPool),
          static_cast<time_t>(pendingFile["createTime"].asInt()));
      writerInfo->setCommitted(pendingFile["committed"].asBool());
      writerInfo->setFileRolled(pendingFile["fileRolled"].asBool());
      checkpointWriterInfo_[pendingCheckpointId].emplace_back(
          std::move(writerInfo));
    }
  }
}

// Renames in-progress files and returns paths ready for Flink-side partition
// commit. Policy (metastore / success-file) is not applied here.
std::vector<std::string> FileSystemDataSink::commit(int64_t checkpointId) {
  std::vector<std::string> committed;
  std::map<int64_t, std::vector<FsWriterInfoPtr>> remainingPending;

  auto checkpointIt = checkpointWriterInfo_.begin();
  while (checkpointIt != checkpointWriterInfo_.end() &&
         checkpointIt->first <= checkpointId) {
    const auto currentCheckpointId = checkpointIt->first;
    auto& checkpointPendingWriterInfo = checkpointIt->second;

    for (const auto& writerInfo : checkpointPendingWriterInfo) {
      if (writerInfo->isCommitted()) {
        continue;
      }
      const auto writerParams = writerInfo->writerParameters;
      std::optional<std::string> partitionName = writerParams.partitionName();
      bool readyToCommitPartition = true;
      if (partitionName.has_value()) {
        const auto& trigger = writeConfig_->getPartitionCommitTrigger();
        const int64_t commitDelayMillis =
            writeConfig_->getPartitionCommitDelayMillis();
        if (trigger == "partition-time") {
          const int64_t partitionTimestamp =
              extractTimestampFromPartitionName(partitionName.value());
          // Flink: watermark > partitionTime + delay (strict), in millis.
          readyToCommitPartition =
              watermark_ > partitionTimestamp + commitDelayMillis;
        } else if (trigger == "process-time") {
          const auto it = partitionCreateTimeMs_.find(partitionName.value());
          VELOX_CHECK(
              it != partitionCreateTimeMs_.end(),
              "Missing partition creation time for '{}'",
              partitionName.value());
          const int64_t currentTimeMs =
              static_cast<int64_t>(std::time(nullptr)) * 1000;
          readyToCommitPartition =
              currentTimeMs >= it->second + commitDelayMillis;
        }
      }

      const bool shouldRollFile = !writerInfo->isFileRolled();
      if (!shouldRollFile && !readyToCommitPartition) {
        remainingPending[currentCheckpointId].emplace_back(writerInfo);
        continue;
      }

      if (shouldRollFile) {
        const auto writeFileName = joinUriPath(
            writerParams.writeDirectory(), writerParams.writeFileName());
        const auto targetFileName = joinUriPath(
            writerParams.targetDirectory(), writerParams.targetFileName());
        if (!fs_) {
          fs_ =
              filesystems::getFileSystem(writeFileName, writeConfig_->config());
        }
        try {
          fs_->rename(writeFileName, targetFileName);
          writerInfo->setFileRolled(true);
        } catch (const std::exception& e) {
          const auto targetExists = fs_->exists(targetFileName);
          const auto writeExists = fs_->exists(writeFileName);
          if (targetExists && !writeExists) {
            LOG(INFO) << "Treat rename as already completed for file "
                      << writeFileName << " to target " << targetFileName
                      << ", targetExists=" << targetExists
                      << ", exception: " << e.what();
            writerInfo->setFileRolled(true);
          } else {
            VELOX_FAIL(
                "Failed to rename file {} to target {}, exception: {}",
                writeFileName,
                targetFileName,
                e.what());
          }
        }
      }

      if (readyToCommitPartition) {
        writerInfo->setCommitted(true);
        if (partitionName.has_value()) {
          if (std::find(
                  committed.begin(), committed.end(), partitionName.value()) ==
              committed.end()) {
            committed.emplace_back(partitionName.value());
          }
        } else {
          const std::string commitPath = joinUriPath(
              writerParams.targetDirectory(), writerParams.targetFileName());
          if (std::find(committed.begin(), committed.end(), commitPath) ==
              committed.end()) {
            committed.emplace_back(commitPath);
          }
        }
      } else {
        remainingPending[currentCheckpointId].emplace_back(writerInfo);
      }
    }
    checkpointIt = checkpointWriterInfo_.erase(checkpointIt);
  }

  while (checkpointIt != checkpointWriterInfo_.end()) {
    remainingPending.emplace(
        checkpointIt->first, std::move(checkpointIt->second));
    checkpointIt = checkpointWriterInfo_.erase(checkpointIt);
  }
  checkpointWriterInfo_ = std::move(remainingPending);
  return committed;
}

connector::DataSink::Stats FileSystemDataSink::stats() const {
  Stats stats;
  if (state_ == State::kAborted) {
    return stats;
  }

  int64_t numWrittenBytes{0};
  int64_t writeIOTimeUs{0};
  for (const auto& ioStats : ioStats_) {
    numWrittenBytes += ioStats->rawBytesWritten();
    writeIOTimeUs += ioStats->writeIOTimeUs();
  }
  stats.numWrittenBytes = numWrittenBytes;
  stats.writeIOTimeUs = writeIOTimeUs;

  if (state_ != State::kClosed) {
    return stats;
  }

  stats.numWrittenFiles = writers_.size();
  for (int i = 0; i < writerInfo_.size(); ++i) {
    const auto& info = writerInfo_.at(i);
    VELOX_CHECK_NOT_NULL(info);
    const auto spillStats = info->spillStats->rlock();
    if (!spillStats->empty()) {
      stats.spillStats += *spillStats;
    }
  }
  return stats;
}

std::vector<std::string> FileSystemDataSink::close() {
  setState(State::kClosed);
  closeInternal();
  return {};
}

const int64_t FileSystemDataSink::extractTimestampFromPartitionName(
    const std::string& partitionName) {
  std::string extractPattern = writeConfig_->getPartitionTimeExtractPattern();
  if (extractPattern.empty()) {
    VELOX_USER_FAIL(
        "partition.time-extractor.timestamp-pattern is not configured but "
        "sink.partition-commit.trigger is set to 'partition-time'");
  }

  const auto partitionKVs =
      dwio::catalog::fbhive::FileUtils::parsePartKeyValues(partitionName);
  VELOX_USER_CHECK_EQ(
      partitionKVs.size(),
      partitionKeys_.size(),
      "Partition name '{}' has {} levels, expected {}",
      partitionName,
      partitionKVs.size(),
      partitionKeys_.size());
  for (size_t i = 0; i < partitionKVs.size(); ++i) {
    VELOX_USER_CHECK_EQ(
        partitionKVs[i].first,
        partitionKeys_[i],
        "Partition key mismatch at level {} in '{}': expected {}, got {}",
        i,
        partitionName,
        partitionKeys_[i],
        partitionKVs[i].first);
  }

  auto sortedKvs = partitionKVs;
  // Replace longer keys first to avoid prefix ambiguity (e.g. 'h' vs 'hm').
  std::sort(
      sortedKvs.begin(), sortedKvs.end(), [](const auto& a, const auto& b) {
        return a.first.size() > b.first.size();
      });
  for (const auto& [key, value] : sortedKvs) {
    boost::algorithm::replace_all(extractPattern, "$" + key, value);
  }

  auto timestamp =
      util::fromTimestampString(
          extractPattern.data(),
          extractPattern.size(),
          util::TimestampParseMode::kLegacyCast)
          .thenOrThrow(folly::identity, [&](const Status& status) {
            VELOX_USER_FAIL(
                "Failed to parse partition timestamp '{}' from partition '{}': {}",
                extractPattern,
                partitionName,
                status.message());
          });

  // The extracted pattern is a wall clock; resolve it against the partition
  // commit zone before comparing it with the watermark. Flink defaults
  // sink.partition-commit.watermark-time-zone to UTC; the session timezone and
  // the adjust flag are never consulted.
  const auto commitZoneName =
      writeConfig_->getPartitionCommitWatermarkTimeZone();
  const std::string zoneName = commitZoneName.empty() ? "UTC" : commitZoneName;
  functions::flinksql::detail::checkFixedOffsetHasNoMinutes(zoneName);
  const auto* commitTimeZone = tz::locateZone(zoneName);
  // atZone() semantics: a DST-gap wall clock lands after the transition, an
  // ambiguous one takes the earlier offset.
  const int64_t utcSeconds = functions::flinksql::detail::wallClockToInstant(
      timestamp, *commitTimeZone);
  timestamp = Timestamp(utcSeconds, timestamp.getNanos());

  return timestamp.toMillis();
}

const std::pair<std::string, std::string> FsFileNameGenerator::gen(
    const std::string& bucketId) {
  // Initialize this bucket's counter from the global max, matching
  // StreamingFileSink Buckets#getOrCreateBucketForBucketId.
  auto [it, inserted] = partCounters_.try_emplace(bucketId, maxPartCounter_);
  (void)inserted;
  auto& partCounter = it->second;

  std::pair<std::string, std::string> fileNames;
  std::stringstream targetFileName;
  std::stringstream writeFileName;
  targetFileName << "part-" << prefix_ << "-" << taskId_ << "-" << partCounter
                 << suffix_;
  boost::uuids::random_generator generator;
  boost::uuids::uuid uuid = generator();
  writeFileName << "." << targetFileName.str() << ".inprogress."
                << to_string(uuid);
  fileNames.first = targetFileName.str();
  fileNames.second = writeFileName.str();
  partCounter++;
  // Keep the global max in sync so inactive buckets reopened later do not
  // restart from 0 and overwrite committed parts.
  maxPartCounter_ = std::max(maxPartCounter_, partCounter);
  return fileNames;
}

void FsFileNameGenerator::restoreMaxPartCounter(uint64_t partCounter) {
  maxPartCounter_ = std::max(maxPartCounter_, partCounter);
  // Buckets created after restore start from the restored max, as in
  // StreamingFileSink Buckets#initializePartCounter / restoreBucket.
  for (auto& [_, counter] : partCounters_) {
    counter = std::max(counter, maxPartCounter_);
  }
}

} // namespace facebook::velox::connector::filesystem
