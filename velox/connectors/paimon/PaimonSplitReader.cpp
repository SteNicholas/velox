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
#include "velox/connectors/paimon/PaimonSplitReader.h"

#include <fmt/ranges.h>
#include <folly/container/F14Set.h>
#include <algorithm>
#include <array>
#include <cstring>
#include <limits>

#include "velox/common/base/BitUtil.h"
#include "velox/connectors/common/FileConfig.h"
#include "velox/connectors/common/FileDataSource.h"
#include "velox/connectors/paimon/PaimonColumnsCaster.h"
#include "velox/connectors/paimon/PaimonSchemaEvolution.h"
#include "velox/core/Expressions.h"
#include "velox/dwio/common/BufferUtil.h"
#include "velox/dwio/common/MetadataFilter.h"
#include "velox/dwio/common/Mutation.h"
#include "velox/dwio/common/ScanSpec.h"
#include "velox/dwio/common/Statistics.h"
#include "velox/expression/ExprConstants.h"
#include "velox/expression/ExprToSubfieldFilter.h"
#include "velox/expression/ExprUtils.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/DecodedVector.h"

namespace facebook::velox::connector::paimon {
namespace {

// Table handle of the merge reads, which read the merge columns of a file.
// Columns missing from the file read as nulls. The reads take their filters
// from their ScanSpecs and metadata filters, which openMergeStreams() builds
// from PrimaryKeyFilters.
class MergeTableHandle final : public connector::FileTableHandle {
 public:
  MergeTableHandle(
      const connector::FileTableHandle& tableHandle,
      RowTypePtr mergeType)
      : connector::FileTableHandle(
            tableHandle.connectorId(),
            tableHandle.name(),
            tableHandle.dbName(),
            /*subfieldFilters=*/{},
            /*remainingFilter=*/nullptr,
            std::move(mergeType),
            tableHandle.tableParameters(),
            /*sampleRate=*/1.0,
            /*requiredSubfieldsComplete=*/false) {}

  std::vector<connector::FileColumnHandlePtr> filterColumnHandles()
      const override {
    return {};
  }
};

// Sets the options that bind the columns of a Paimon data file to the columns
// of 'fileSchema' by their field IDs 'fieldIds', one per column. Paimon Java
// stamps a field ID on every node of a data file, so a file without them
// fails.
void setFieldIdOptions(
    const RowType& fileSchema,
    const std::vector<PaimonFieldId>& fieldIds,
    dwio::common::ReaderOptions& options) {
  options.setFieldIds(PaimonSpecialFields::fieldIdTree(fileSchema, fieldIds));
  options.setFieldIdAttributeKey(
      std::string(PaimonSpecialFields::kFieldIdAttribute));
  options.setRequireFieldIds(true);
  // Field IDs bind the columns, so names need no lowercasing. Turn off what
  // the file config may ask for: the Parquet reader would lowercase the table
  // names that field IDs give the columns, and a column whose name has
  // capitals, such as _SEQUENCE_NUMBER, would read as null.
  options.setFileColumnNamesReadAsLowerCase(false);
}

// Returns the columns that the reader of the data files of 'tableHandle' reads
// for a scan of 'scanSpec': the columns of the table, and then the rowkind and
// _SEQUENCE_NUMBER columns that the scan reads, rowkind as the TINYINT
// _VALUE_KIND column of primary-key files.
RowTypePtr fileColumns(
    const PaimonTableHandle& tableHandle,
    const common::ScanSpec& scanSpec) {
  // The table handle has only the columns of the table. rowkind and
  // _SEQUENCE_NUMBER are columns of Paimon Java's audit_log table, not of the
  // table, so only the scan has them.
  const auto& rowType = tableHandle.rowType();
  auto names = rowType->names();
  auto types = rowType->children();
  if (scanSpec.childByName(std::string(PaimonSpecialFields::kRowKindColumn)) !=
      nullptr) {
    names.emplace_back(PaimonSpecialFields::kRowKindColumn);
    // A primary-key file stores the kind of each row as a TINYINT code in its
    // _VALUE_KIND column. The reader reads that column as rowkind and casts the
    // codes to the VARCHAR kinds. An append-only file stores no kind. There
    // rowkind reads as the VARCHAR constant +I, which needs no cast.
    types.emplace_back(
        tableHandle.tableType() == PaimonTableType::kPrimaryKey
            ? TypePtr{TINYINT()}
            : TypePtr{VARCHAR()});
  }
  if (scanSpec.childByName(
          std::string(PaimonSpecialFields::kSequenceNumberColumn)) != nullptr) {
    names.emplace_back(PaimonSpecialFields::kSequenceNumberColumn);
    types.emplace_back(BIGINT());
  }
  return ROW(std::move(names), std::move(types));
}

// Returns the field IDs of 'fileColumns', which fileColumns() returned for
// 'tableHandle', one tree per column. A primary-key file stores the kind of
// each row in its _VALUE_KIND column, so rowkind takes the field ID of that
// column. Append-only files store no kind. There rowkind takes the field ID of
// the rowkind column of the audit_log table, which no file has, and reads as
// the constant +I.
std::vector<PaimonFieldId> fileFieldIds(
    const PaimonTableHandle& tableHandle,
    const RowType& fileColumns) {
  // fileColumns() starts with the columns of the table, whose field IDs the
  // table handle has, and appends at most rowkind and _SEQUENCE_NUMBER.
  auto fieldIds = tableHandle.fieldIds();
  VELOX_CHECK_LE(fileColumns.size(), fieldIds.size() + 2);
  for (auto i = static_cast<column_index_t>(fieldIds.size());
       i < fileColumns.size();
       ++i) {
    const auto& name = fileColumns.nameOf(i);
    if (name == PaimonSpecialFields::kRowKindColumn) {
      fieldIds.push_back(
          {.id = tableHandle.tableType() == PaimonTableType::kPrimaryKey
               ? PaimonSpecialFields::kValueKindFieldId
               : PaimonSpecialFields::kRowKindFieldId,
           .children = {}});
      continue;
    }
    VELOX_CHECK_EQ(
        name,
        PaimonSpecialFields::kSequenceNumberColumn,
        "Paimon file columns after the table columns must be rowkind or "
        "_SEQUENCE_NUMBER");
    fieldIds.push_back(
        {.id = PaimonSpecialFields::kSequenceNumberFieldId, .children = {}});
  }
  return fieldIds;
}

// Returns whether a row of type 'tableType' that a file stores as 'fileType'
// reads as null when a scan reads all of its fields: whether the file lacks
// them all, or has only fields that are rows that read as null.
bool rowReadsAsNull(const RowType& fileType, const RowType& tableType) {
  for (column_index_t i = 0; i < tableType.size(); ++i) {
    const auto fileIndex = fileType.getChildIdxIfExists(tableType.nameOf(i));
    if (!fileIndex.has_value()) {
      continue;
    }
    const auto& fileChild = fileType.childAt(*fileIndex);
    const auto& tableChild = tableType.childAt(i);
    if (!fileChild->isRow() || !tableChild->isRow() ||
        !rowReadsAsNull(fileChild->asRow(), tableChild->asRow())) {
      return false;
    }
  }
  return true;
}

// Sets the fields of a row that Paimon Java reads as null to read as null, and
// adds their specs to 'nullSpecs'. Paimon Java leaves out of the read of a file
// the fields of a row that the file lacks, and reads a row with no field left
// as null. A scan that reads no field of a row reads whether it is null, for
// which Paimon Java reads all of its fields. 'spec' reads a row of type
// 'tableType' from a file that stores it as 'fileType'. Returns whether the
// row itself reads as null.
bool setNullRowFields(
    common::ScanSpec& spec,
    const RowType& fileType,
    const RowType& tableType,
    memory::MemoryPool* pool,
    std::vector<common::ScanSpec*>& nullSpecs) {
  if (spec.children().empty()) {
    return false;
  }
  bool readsAnyField{false};
  bool readsField{false};
  for (const auto& child : spec.children()) {
    if (child->isConstant() ||
        child->columnType() != common::ScanSpec::ColumnType::kRegular) {
      continue;
    }
    readsAnyField = true;
    const auto& name = child->fieldName();
    const auto fileIndex = fileType.getChildIdxIfExists(name);
    if (!fileIndex.has_value()) {
      continue;
    }
    const auto& fileChild = fileType.childAt(*fileIndex);
    const auto tableChild = tableType.findChild(name);
    if (fileChild->isRow() && tableChild->isRow() &&
        setNullRowFields(
            *child, fileChild->asRow(), tableChild->asRow(), pool, nullSpecs)) {
      child->setConstantValue(
          BaseVector::createNullConstant(tableChild, 1, pool));
      nullSpecs.push_back(child.get());
      continue;
    }
    readsField = true;
  }
  if (!readsAnyField) {
    return rowReadsAsNull(fileType, tableType);
  }
  return !readsField;
}

// Returns the field IDs of the columns of 'layout' of a merge read of
// 'tableHandle': a key, sequence field or value column takes those of its table
// column, and _SEQUENCE_NUMBER and _VALUE_KIND take their own. Primary-key
// files also copy the keys into _KEY_ columns, which have other field IDs and
// which files written in thin mode lack, so merges read the keys from the table
// columns.
std::vector<PaimonFieldId> mergeColumnFieldIds(
    const PaimonTableHandle& tableHandle,
    const PaimonMergeLayout& layout) {
  const auto& rowType = *tableHandle.rowType();
  const auto& type = *layout.type;
  std::vector<PaimonFieldId> fieldIds;
  fieldIds.reserve(type.size());
  for (column_index_t i = 0; i < type.size(); ++i) {
    if (i == layout.sequenceNumberChannel()) {
      fieldIds.push_back(
          {.id = PaimonSpecialFields::kSequenceNumberFieldId, .children = {}});
    } else if (i == layout.valueKindChannel()) {
      fieldIds.push_back(
          {.id = PaimonSpecialFields::kValueKindFieldId, .children = {}});
    } else {
      fieldIds.push_back(
          tableHandle.fieldIds()[rowType.getChildIdx(type.nameOf(i))]);
    }
  }
  return fieldIds;
}

// Fails if 'reader' and the metadata of 'dataFile' count different numbers of
// rows. Checks nothing if the reader does not count rows. The merge sizes the
// row selection of a file by the count in its metadata, and a read that skips
// rows cannot count the rows of the file itself.
void checkNumRows(
    const dwio::common::Reader& reader,
    const PaimonDataFile& dataFile) {
  if (const auto numRows = reader.numberOfRows()) {
    VELOX_USER_CHECK_EQ(
        *numRows,
        dataFile.rowCount,
        "Paimon data file row count must match its metadata: {}",
        dataFile.path);
  }
}

// Reads the merge columns of 'dataFile', a primary-key file, in the rows that
// pass the filters of 'scanSpec'. If 'readsRowNumbers', returns the file
// position of each row in a column after those of 'layout'.
class KeyValueFileReader final : public PaimonFileReader {
 public:
  KeyValueFileReader(
      const PaimonDataFile& dataFile,
      const std::shared_ptr<const connector::FileConnectorSplit>& fileSplit,
      const connector::FileTableHandlePtr& tableHandle,
      std::vector<PaimonFieldId> fieldIds,
      const std::unordered_map<std::string, connector::FileColumnHandlePtr>*
          partitionKeys,
      const ConnectorQueryCtx* connectorQueryCtx,
      const std::shared_ptr<const connector::FileConfig>& fileConfig,
      const RowTypePtr& readerOutputType,
      const std::shared_ptr<io::IoStatistics>& dataIoStats,
      const std::shared_ptr<io::IoStatistics>& metadataIoStats,
      const std::shared_ptr<IoStats>& ioStats,
      FileHandleFactory* fileHandleFactory,
      folly::Executor* ioExecutor,
      const std::shared_ptr<common::ScanSpec>& scanSpec,
      std::shared_ptr<const PaimonMergeLayout> layout,
      bool readsRowNumbers)
      : PaimonFileReader(
            fileSplit,
            tableHandle,
            /*fileColumns=*/layout->type,
            std::move(fieldIds),
            partitionKeys,
            connectorQueryCtx,
            fileConfig,
            readerOutputType,
            dataIoStats,
            metadataIoStats,
            ioStats,
            fileHandleFactory,
            ioExecutor,
            scanSpec),
        dataFile_(dataFile),
        layout_(std::move(layout)),
        readsRowNumbers_(readsRowNumbers) {}

  void prepareSplit(
      std::shared_ptr<common::MetadataFilter> metadataFilter,
      dwio::common::RuntimeStats& runtimeStats,
      const folly::F14FastMap<std::string, std::string>& fileReadOps) override {
    prepareFile(std::move(metadataFilter), runtimeStats, fileReadOps, [this] {
      checkNumRows(*baseReader_, dataFile_);
      // A file without rows has no key to misread.
      if (dataFile_.rowCount > 0) {
        checkRequiredColumns();
      }
    });
  }

 protected:
  void configureBaseRowReaderOptions(
      std::shared_ptr<common::MetadataFilter> metadataFilter,
      RowTypePtr rowType) override {
    PaimonFileReader::configureBaseRowReaderOptions(
        std::move(metadataFilter), std::move(rowType));
    if (!readsRowNumbers_) {
      return;
    }
    // The column has a position but no name, so it cannot clash with a column
    // of the table. It follows every column the row reader returns, which are
    // those of the caster if the file needs casts.
    const auto& rowReaderType = columnsCaster_ != nullptr
        ? columnsCaster_->inputType()
        : readerOutputType_;
    dwio::common::RowNumberColumnInfo rowNumberColumnInfo;
    rowNumberColumnInfo.insertPosition = rowReaderType->size();
    rowNumberColumnInfo.name = "";
    baseRowReaderOpts_.setRowNumberColumnInfo(std::move(rowNumberColumnInfo));
  }

 private:
  // Fails if the file lacks a primary key or system column. Runs before file
  // statistics can skip the file: a missing key reads as nulls, which a key
  // filter rejects, so the scan would return older rows of its keys. Sequence
  // fields may be missing, as a schema change can add them.
  void checkRequiredColumns() const {
    const auto& fileType = baseReader_->rowType();
    const auto checkColumn = [&](column_index_t channel) {
      const auto& name = layout_->type->nameOf(channel);
      VELOX_USER_CHECK(
          fileType->containsChild(name),
          "Paimon primary-key file must have a non-null {} column: {}",
          name,
          fileSplit_->filePath);
    };
    for (column_index_t i = 0; i < layout_->numKeys; ++i) {
      checkColumn(i);
    }
    checkColumn(layout_->sequenceNumberChannel());
    checkColumn(layout_->valueKindChannel());
  }

  // File the reader reads. Must outlive the reader.
  const PaimonDataFile& dataFile_;
  // Columns the merge reads, among them those that the file must have.
  const std::shared_ptr<const PaimonMergeLayout> layout_;
  // Whether the reads return the file position of each row.
  const bool readsRowNumbers_;
};

// Filters of a scan that read only primary keys that are not partition
// columns, which Paimon Java and Paimon C++ also apply to the files they merge.
// Such a filter keeps every row of a key or none, so it is safe below the
// merge. A filter on another column is not, since dropping the latest row of a
// key would expose an older one.
//
// TODO: Merge the files by section, a group of files whose key ranges overlap,
// as partitionIntervals() makes them for compactions. Then apply every filter
// to a section with one sorted run, where each key has one row, as Paimon Java
// and Paimon C++ do.
struct PrimaryKeyFilters {
  // Filters the reads apply to file statistics, row group or stripe
  // statistics, and rows.
  common::SubfieldFilters subfieldFilters;
  // Conjuncts of the remaining filter that do not convert to
  // 'subfieldFilters', which the reads apply through a MetadataFilter to row
  // group or stripe statistics only. Null if none.
  core::TypedExprPtr metadataFilterExpr;
};

// Adds the names of the input columns 'expr' reads to 'columns'. Lambda
// parameters count as columns, which can only keep a conjunct from the merge
// reads.
void collectInputColumns(
    const core::ITypedExpr& expr,
    folly::F14FastSet<std::string>& columns) {
  if (expr.isFieldAccessKind()) {
    const auto* field = expr.asUnchecked<core::FieldAccessTypedExpr>();
    if (field->isInputColumn()) {
      columns.insert(field->name());
      return;
    }
  }
  if (expr.isLambdaKind()) {
    collectInputColumns(
        *expr.asUnchecked<core::LambdaTypedExpr>()->body(), columns);
  }
  for (const auto& input : expr.inputs()) {
    collectInputColumns(*input, columns);
  }
}

// Returns true if statistics can test a part of 'expr', so that a
// MetadataFilter of it may skip row groups or stripes. For example, returns
// true for id = 1 OR sub = 1 and false for id % 2 = 0.
bool canPruneByStatistics(
    const core::ITypedExpr& expr,
    core::ExpressionEvaluator* evaluator) {
  // MetadataFilter adds the filters it converts 'expr' to into a ScanSpec, so
  // give it one that no reader uses.
  common::ScanSpec scratchSpec{""};
  return !common::MetadataFilter(scratchSpec, expr, evaluator).empty();
}

// Returns the filters of 'tableHandle' that read only its primary keys that
// are not partition columns. Leaves out filters on rowkind and
// _SEQUENCE_NUMBER, whose values differ between the rows of a key, and
// conjuncts that read no column, such as rand() < 0.1.
PrimaryKeyFilters extractPrimaryKeyFilters(
    const PaimonTableHandle& tableHandle,
    core::ExpressionEvaluator* evaluator) {
  const auto& keys = tableHandle.nonPartitionPrimaryKeys();
  const auto isKey = [&keys](const std::string& name) {
    return std::find(keys.begin(), keys.end(), name) != keys.end();
  };

  PrimaryKeyFilters keyFilters;
  for (const auto& [subfield, filter] : tableHandle.subfieldFilters()) {
    if (isKey(subfield.baseName())) {
      keyFilters.subfieldFilters.emplace(subfield.clone(), filter);
    }
  }
  if (tableHandle.remainingFilter() == nullptr) {
    return keyFilters;
  }
  std::vector<core::TypedExprPtr> conjuncts;
  expression::utils::flattenInput(
      tableHandle.remainingFilter(), expression::kAnd, conjuncts);
  std::vector<core::TypedExprPtr> keyConjuncts;
  for (const auto& conjunct : conjuncts) {
    folly::F14FastSet<std::string> columns;
    collectInputColumns(*conjunct, columns);
    if (!columns.empty() &&
        std::all_of(columns.begin(), columns.end(), isKey)) {
      keyConjuncts.push_back(conjunct);
    }
  }
  if (keyConjuncts.empty()) {
    return keyFilters;
  }
  const auto keyFilter = keyConjuncts.size() == 1
      ? keyConjuncts.front()
      : std::make_shared<core::CallTypedExpr>(
            BOOLEAN(), std::move(keyConjuncts), expression::kAnd);
  // Unused: the scan samples the merged rows.
  double sampleRate{1.0};
  keyFilters.metadataFilterExpr =
      exec::ExprToSubfieldFilterParser::extractFilters(
          keyFilter, evaluator, keyFilters.subfieldFilters, sampleRate);
  // An expression that prunes nothing would still make the merge reads read
  // file positions. The scan applies it to the merged rows anyway.
  if (keyFilters.metadataFilterExpr != nullptr &&
      !canPruneByStatistics(*keyFilters.metadataFilterExpr, evaluator)) {
    keyFilters.metadataFilterExpr = nullptr;
  }
  return keyFilters;
}

// Logs the key columns that the filters of a merge read, without the values
// they compare with, and how many files the merge does not read. The filters
// are candidates, since the reader of a file may apply only some of them.
void logMergeReads(
    const PrimaryKeyFilters& keyFilters,
    PaimonMergeEngine mergeEngine,
    size_t numFiles,
    size_t numSkippedFiles) {
  if (!VLOG_IS_ON(1)) {
    return;
  }
  std::vector<std::string> filteredColumns;
  for (const auto& entry : keyFilters.subfieldFilters) {
    filteredColumns.push_back(entry.first.toString());
  }
  folly::F14FastSet<std::string> metadataFilterColumns;
  if (keyFilters.metadataFilterExpr != nullptr) {
    collectInputColumns(*keyFilters.metadataFilterExpr, metadataFilterColumns);
  }
  VLOG(1) << fmt::format(
      "Paimon {} merge of {} files, candidate key filters [{}], "
      "candidate metadata filters [{}], {} empty or skipped files",
      mergeEngine,
      numFiles,
      fmt::join(filteredColumns, ", "),
      fmt::join(metadataFilterColumns, ", "),
      numSkippedFiles);
}

} // namespace

PaimonFileReader::PaimonFileReader(
    const std::shared_ptr<const connector::FileConnectorSplit>& fileSplit,
    const connector::FileTableHandlePtr& tableHandle,
    RowTypePtr fileColumns,
    std::vector<PaimonFieldId> fieldIds,
    const std::unordered_map<std::string, connector::FileColumnHandlePtr>*
        partitionKeys,
    const ConnectorQueryCtx* connectorQueryCtx,
    const std::shared_ptr<const connector::FileConfig>& fileConfig,
    const RowTypePtr& readerOutputType,
    const std::shared_ptr<io::IoStatistics>& dataIoStats,
    const std::shared_ptr<io::IoStatistics>& metadataIoStats,
    const std::shared_ptr<IoStats>& ioStats,
    FileHandleFactory* fileHandleFactory,
    folly::Executor* executor,
    const std::shared_ptr<common::ScanSpec>& scanSpec)
    : connector::FileSplitReader(
          fileSplit,
          tableHandle,
          partitionKeys,
          connectorQueryCtx,
          fileConfig,
          readerOutputType,
          dataIoStats,
          metadataIoStats,
          ioStats,
          fileHandleFactory,
          executor,
          scanSpec),
      fileColumns_(std::move(fileColumns)),
      fieldIds_(std::move(fieldIds)) {}

PaimonFileReader::~PaimonFileReader() {
  baseRowReader_.reset();
  clearNullRowFields();
}

void PaimonFileReader::prepareFileColumns(
    const PaimonTableHandle& table,
    const PaimonDataFile& dataFile) {
  castInput_.reset();
  columnsCaster_.reset();
  // A nested null constant from the previous file can hide a type change.
  clearNullRowFields();
  const PaimonSchemaEvolution evolution(table, dataFile);
  evolution.checkColumns(*scanSpec_);
  // Readers of some formats check the types of a file against the file
  // schema, so the files of other schemas take the types they read in.
  baseReaderOpts_.setFileSchema(fileColumns_);
  std::vector<PaimonSchemaEvolution::CastColumn> castColumns;
  if (evolution.columnsChanged()) {
    baseReaderOpts_.setFileSchema(evolution.readerSchema(*fileColumns_));
    castColumns = evolution.castColumns(*scanSpec_);
  }
  // A primary-key file has no rowkind column. The reader reads its TINYINT
  // _VALUE_KIND column as rowkind instead. An append-only file stores no kind,
  // so its rowkind needs no cast: PaimonSplitReader::prepareCurrentFile() sets
  // it to the VARCHAR constant +I in the ScanSpec before the row reader opens.
  if (table.tableType() == PaimonTableType::kPrimaryKey &&
      scanSpec_->childByName(
          std::string(PaimonSpecialFields::kRowKindColumn)) != nullptr) {
    castColumns.push_back(
        {.name = std::string(PaimonSpecialFields::kRowKindColumn),
         .tableType = VARCHAR(),
         .readType = TINYINT()});
  }
  if (castColumns.empty()) {
    return;
  }
  columnsCaster_ = std::make_unique<PaimonColumnsCaster>(
      std::move(castColumns), *scanSpec_, readerOutputType_);
  castInput_ = BaseVector::create(
      columnsCaster_->inputType(), 0, connectorQueryCtx_->memoryPool());
}

void PaimonFileReader::prepareSplit(
    std::shared_ptr<common::MetadataFilter> metadataFilter,
    dwio::common::RuntimeStats& runtimeStats,
    const folly::F14FastMap<std::string, std::string>& fileReadOps) {
  prepareFile(
      std::move(metadataFilter),
      runtimeStats,
      fileReadOps,
      /*afterOpen=*/nullptr);
}

bool PaimonFileReader::prepareFile(
    std::shared_ptr<common::MetadataFilter> metadataFilter,
    dwio::common::RuntimeStats& runtimeStats,
    const folly::F14FastMap<std::string, std::string>& fileReadOps,
    const std::function<void()>& afterOpen) {
  clearNullRowFields();
  createReader(fileReadOps);
  if (emptySplit_) {
    return false;
  }
  auto rowType = getAdaptedRowType();
  // 'afterOpen' runs after getAdaptedRowType(), which reads the columns that
  // the file lacks as null constants that it may replace. It runs before
  // readType(), which requires the file to have every cast column, so that it
  // can report a missing one first.
  if (afterOpen != nullptr) {
    afterOpen();
  }
  if (columnsCaster_ != nullptr) {
    rowType = columnsCaster_->readType(rowType);
  }
  // Stats tests skip constant columns, so the rows that read as null must be
  // set before them.
  setNullRowFields(
      *scanSpec_,
      *baseReader_->rowType(),
      *fileColumns_,
      connectorQueryCtx_->memoryPool(),
      nullRowFieldSpecs_);
  scanSpec_->resetCachedValues(false);
  if (checkIfSplitIsEmpty(runtimeStats)) {
    return false;
  }
  createRowReader(std::move(metadataFilter), std::move(rowType), std::nullopt);
  return true;
}

uint64_t PaimonFileReader::next(uint64_t size, VectorPtr& output) {
  dwio::common::Mutation mutation;
  mutation.randomSkip = baseReaderOpts_.randomSkip().get();
  return readBatch(
      size, output, mutation.randomSkip != nullptr ? &mutation : nullptr);
}

uint64_t PaimonFileReader::readBatch(
    uint64_t size,
    VectorPtr& output,
    const dwio::common::Mutation* mutation) {
  if (columnsCaster_ == nullptr) {
    return baseRowReader_->next(size, output, mutation);
  }
  // The row reader reads the cast columns in the types of the file, in which
  // their filters cannot test values. PaimonColumnsCaster disables those
  // filters in the ScanSpec, so the reader neither drops rows nor skips row
  // groups by them, and cast() tests them on the cast values.
  const auto rowsRead = baseRowReader_->next(size, castInput_, mutation);
  if (rowsRead > 0) {
    output = columnsCaster_->cast(
        *castInput_->asChecked<RowVector>(), connectorQueryCtx_->memoryPool());
  }
  return rowsRead;
}

void PaimonFileReader::configureBaseReaderOptions() {
  connector::FileSplitReader::configureBaseReaderOptions();
  setFieldIdOptions(*fileColumns_, fieldIds_, baseReaderOpts_);
}

// static
VectorPtr PaimonFileReader::rowKindStrings(
    const BaseVector& valueKinds,
    vector_size_t numRows,
    memory::MemoryPool* pool) {
  // Strings of the row kinds, indexed by their _VALUE_KIND values.
  static const std::array<std::string, 4> kKindStrings{
      paimonRowKindString(PaimonRowKind::kInsert),
      paimonRowKindString(PaimonRowKind::kUpdateBefore),
      paimonRowKindString(PaimonRowKind::kUpdateAfter),
      paimonRowKindString(PaimonRowKind::kDelete),
  };
  const DecodedVector decoded(valueKinds);
  auto strings =
      BaseVector::create<FlatVector<StringView>>(VARCHAR(), numRows, pool);
  auto* rawStrings = strings->mutableRawValues();
  for (vector_size_t row = 0; row < numRows; ++row) {
    VELOX_USER_CHECK(
        !decoded.isNullAt(row),
        "Paimon primary-key file must have a non-null _VALUE_KIND column");
    const auto kind = paimonRowKindFromValue(decoded.valueAt<int8_t>(row));
    rawStrings[row] = StringView(kKindStrings[static_cast<int8_t>(kind)]);
  }
  return strings;
}

void PaimonFileReader::clearNullRowFields() {
  if (nullRowFieldSpecs_.empty()) {
    return;
  }
  for (auto* spec : nullRowFieldSpecs_) {
    spec->setConstantValue(nullptr);
  }
  nullRowFieldSpecs_.clear();
  scanSpec_->resetCachedValues(false);
}

PaimonSplitReader::PaimonSplitReader(
    std::shared_ptr<const PaimonConnectorSplit> paimonSplit,
    const std::shared_ptr<const PaimonTableHandle>& tableHandle,
    const std::unordered_map<std::string, connector::FileColumnHandlePtr>*
        partitionKeys,
    const ConnectorQueryCtx* connectorQueryCtx,
    const std::shared_ptr<const connector::FileConfig>& fileConfig,
    const RowTypePtr& readerOutputType,
    const std::shared_ptr<io::IoStatistics>& dataIoStats,
    const std::shared_ptr<io::IoStatistics>& metadataIoStats,
    const std::shared_ptr<IoStats>& ioStats,
    FileHandleFactory* fileHandleFactory,
    folly::Executor* executor,
    const std::shared_ptr<common::ScanSpec>& scanSpec)
    : PaimonFileReader(
          /*fileSplit=*/nullptr,
          tableHandle,
          fileColumns(*tableHandle, *scanSpec),
          fileFieldIds(*tableHandle, *fileColumns(*tableHandle, *scanSpec)),
          partitionKeys,
          connectorQueryCtx,
          fileConfig,
          readerOutputType,
          dataIoStats,
          metadataIoStats,
          ioStats,
          fileHandleFactory,
          executor,
          scanSpec),
      paimonTableHandle_(tableHandle),
      isPrimaryKey_(tableHandle->tableType() == PaimonTableType::kPrimaryKey),
      paimonSplit_(std::move(paimonSplit)) {
  VELOX_CHECK_NOT_NULL(paimonSplit_);

  // Build FileConnectorSplits for all files so we can switch between them
  // during multi-file iteration.
  const auto& dataFiles = paimonSplit_->dataFiles();
  fileSplits_.reserve(dataFiles.size());
  for (const auto& dataFile : dataFiles) {
    fileSplits_.emplace_back(makeFileConnectorSplit(*paimonSplit_, dataFile));
  }
  // The base reader starts with the first file. Its constructor only stores
  // the split, so the split is set here instead.
  fileSplit_ = fileSplits_.front();
}

void PaimonSplitReader::prepareSplit(
    std::shared_ptr<common::MetadataFilter> metadataFilter,
    dwio::common::RuntimeStats& runtimeStats,
    const folly::F14FastMap<std::string, std::string>& /*fileReadOps*/) {
  // Save for re-use when advancing to subsequent files.
  metadataFilter_ = std::move(metadataFilter);
  runtimeStats_ = &runtimeStats;
}

uint64_t PaimonSplitReader::next(uint64_t size, VectorPtr& output) {
  while (ensureFileSplitReader()) {
    // TODO: Decode internal columns and row kinds for primary-key/changelog
    // files.
    const auto rowsToRead = baseRowReader_->nextReadSize(size);
    if (rowsToRead == dwio::common::RowReader::kAtEnd) {
      finishFileSplitReader();
      continue;
    }

    dwio::common::Mutation mutation;
    mutation.randomSkip = baseReaderOpts_.randomSkip().get();
    mutation.deletedRows = deletedRows(rowsToRead);
    const auto rowsRead = readBatch(rowsToRead, output, &mutation);
    if (rowsRead > 0) {
      return rowsRead;
    }
    // Current file exhausted, try the next one.
    finishFileSplitReader();
  }
  return 0;
}

const uint64_t* PaimonSplitReader::deletedRows(uint64_t numRows) {
  const auto* selection = rowSelection();
  if (selection == nullptr &&
      (deletionVectorReader_ == nullptr ||
       deletionVectorReader_->noMoreData())) {
    return nullptr;
  }

  // The bitmap is reused across batches and files, so set every word this
  // batch reads.
  const auto numBytes = bits::nwords(numRows) * sizeof(uint64_t);
  dwio::common::ensureCapacity<int8_t>(
      deleteBitmap_, numBytes, connectorQueryCtx_->memoryPool());
  auto* deleted = deleteBitmap_->asMutable<uint64_t>();
  const auto rowNumber = baseRowReader_->nextRowNumber();
  if (selection != nullptr) {
    // The selection covers the whole file and marks the rows to return, while
    // 'deleted' covers the batch and marks the rows to skip. The selection
    // already leaves out the rows the deletion vector deletes, so the file has
    // no deletion vector reader. The merge checked the row count of the file
    // against its metadata if its reader counts rows. Otherwise a file with
    // more rows fails here before the copy reads past the selection.
    VELOX_CHECK_NULL(deletionVectorReader_);
    VELOX_USER_CHECK_LE(
        rowNumber + numRows,
        paimonSplit_->dataFiles()[currentFileIndex_].rowCount,
        "Paimon data file row count must match its metadata: {}",
        fileSplit_->filePath);
    bits::copyBits(selection, rowNumber, deleted, 0, numRows);
    bits::negate(deleted, static_cast<int32_t>(numRows));
    return deleted;
  }
  std::memset(deleted, 0, numBytes);
  deletionVectorReader_->readDeletePositions(rowNumber, numRows, deleteBitmap_);
  return deleted;
}

bool PaimonSplitReader::ensureFileSplitReader() {
  if (baseReader_ != nullptr) {
    VELOX_CHECK_NOT_NULL(baseRowReader_);
    return true;
  }
  VELOX_CHECK_NULL(baseRowReader_);

  while (currentFileIndex_ < fileSplits_.size()) {
    if (skipsCurrentFile()) {
      const auto& dataFile = paimonSplit_->dataFiles()[currentFileIndex_];
      VLOG(2) << "Skipping " << dataFile.path
              << " since the scan returns no row of it";
      ++runtimeStats_->skippedSplits;
      runtimeStats_->skippedSplitBytes += dataFile.size;
      ++currentFileIndex_;
      continue;
    }
    // Point to the current file.
    fileSplit_ = fileSplits_[currentFileIndex_];
    // The data source configured the reader options for the first file, and
    // some of them depend on the file format, which can change between files.
    // The shared configuration takes a new format only when none is set.
    if (fileSplit_->fileFormat != baseReaderOpts_.fileFormat()) {
      baseReaderOpts_.setFileFormat(dwio::common::FileFormat::UNKNOWN);
      configureBaseReaderOptions();
    }

    if (prepareCurrentFile()) {
      maybeCreateDeletionVectorReader();
      return true;
    }
    // Empty preparation may leave a file reader but no row reader. Reset
    // the per-file state before advancing so the next file is prepared.
    baseReader_.reset();
    castInput_.reset();
    columnsCaster_.reset();
    emptySplit_ = false;
    ++currentFileIndex_;
  }
  return false; // All files exhausted.
}

bool PaimonSplitReader::prepareCurrentFile() {
  const auto& dataFile = paimonSplit_->dataFiles()[currentFileIndex_];
  prepareFileColumns(*paimonTableHandle_, dataFile);
  // Sets up the row kinds of the file once it is open, before the filters test
  // it.
  const auto afterOpen = [&]() {
    if (isPrimaryKey_) {
      // The reader reads rowkind from the _VALUE_KIND column of the file, so a
      // file without it lacks _VALUE_KIND, which the error names.
      for (const auto column :
           {PaimonSpecialFields::kRowKindColumn,
            PaimonSpecialFields::kSequenceNumberColumn}) {
        if (fileColumns_->containsChild(column)) {
          VELOX_USER_CHECK(
              baseReader_->rowType()->containsChild(column),
              "Paimon primary-key file must have the {} column: {}",
              column == PaimonSpecialFields::kRowKindColumn
                  ? PaimonSpecialFields::kValueKindColumn
                  : column,
              dataFile.path);
        }
      }
      return;
    }
    // An append-only file stores no kind, so rowkind reads as the constant +I.
    // It replaces the null constant that getAdaptedRowType() set for the
    // column, which the file lacks.
    auto* rowKinds = scanSpec_->childByName(
        std::string(PaimonSpecialFields::kRowKindColumn));
    if (rowKinds != nullptr) {
      rowKinds->setConstantValue(
          BaseVector::createConstant(
              VARCHAR(),
              Variant(paimonRowKindString(PaimonRowKind::kInsert)),
              1,
              connectorQueryCtx_->memoryPool()));
    }
  };
  return prepareFile(
      metadataFilter_, *runtimeStats_, /*fileReadOps=*/{}, afterOpen);
}

void PaimonSplitReader::maybeCreateDeletionVectorReader() {
  // finishFileSplitReader() drops the reader of the previous file.
  VELOX_CHECK_NULL(deletionVectorReader_);
  const auto& deletionFile =
      paimonSplit_->dataFiles()[currentFileIndex_].deletionFile;
  if (!deletionFile.has_value() || rowSelection() != nullptr) {
    return;
  }
  deletionVectorReader_ = std::make_unique<PaimonDeletionVectorReader>(
      *deletionFile,
      connectorQueryCtx_->memoryPool(),
      fileConfig_->config(),
      connectorQueryCtx_->fsTokenProvider());
}

std::vector<std::unique_ptr<PaimonMergeStream>>
PaimonSplitReader::openMergeStreams(
    const PaimonTableHandle& tableHandle,
    const RowTypePtr& valueColumns,
    uint64_t batchSize,
    bool mergeNeedsFilePositions) {
  VELOX_CHECK_GT(batchSize, 0);
  VELOX_CHECK_NOT_NULL(runtimeStats_);
  const auto& dataFiles = paimonSplit_->dataFiles();
  // Field IDs let files of different formats share one merge layout.
  const auto layout = std::make_shared<const PaimonMergeLayout>(
      PaimonMergeLayout::create(tableHandle, valueColumns));
  const auto mergeTableHandle =
      std::make_shared<MergeTableHandle>(tableHandle, layout->type);
  const auto fieldIds = mergeColumnFieldIds(tableHandle, *layout);
  auto* evaluator = connectorQueryCtx_->expressionEvaluator();
  const auto keyFilters = extractPrimaryKeyFilters(tableHandle, evaluator);
  const common::SubfieldFilters noFilters;

  std::vector<std::unique_ptr<PaimonMergeStream>> streams;
  streams.reserve(dataFiles.size());
  size_t numSkippedFiles{0};
  for (size_t fileIndex = 0; fileIndex < dataFiles.size(); ++fileIndex) {
    const auto& dataFile = dataFiles[fileIndex];
    // The batch Nimble reader does not return the file positions of rows, so it
    // reads every row, with no filter, when the merge needs the positions.
    const bool needsFilePositions =
        mergeNeedsFilePositions || dataFile.deletionFile.has_value();
    const bool canFilterRows = !needsFilePositions ||
        dataFile.fileFormat != dwio::common::FileFormat::NIMBLE ||
        baseReaderOpts_.selectiveNimbleReaderEnabled();
    const auto& subfieldFilters =
        canFilterRows ? keyFilters.subfieldFilters : noFilters;
    // Each reader adapts its ScanSpec to its file, so the files read at once
    // cannot share one. 'outputSubfields' stays empty, since the merge
    // compares whole keys and sequence fields.
    const auto scanSpec = connector::FileDataSource::makeScanSpec(
        layout->type,
        /*outputSubfields=*/{},
        subfieldFilters,
        layout->type,
        /*partitionKeys=*/{},
        /*infoColumns=*/{},
        /*specialColumns=*/{},
        fileConfig_->readStatsBasedFilterReorderDisabled(
            connectorQueryCtx_->sessionProperties()),
        pool_);
    // A metadata filter adds its filters to the ScanSpec it is built on, so
    // each read needs its own. It only saves reads: the scan applies every
    // filter to the merged rows, so a reader that ignores it returns more rows
    // to the merge and the same result.
    const auto metadataFilter =
        canFilterRows && keyFilters.metadataFilterExpr != nullptr
        ? std::make_shared<common::MetadataFilter>(
              *scanSpec, *keyFilters.metadataFilterExpr, evaluator)
        : nullptr;
    const bool maySkipRows =
        !subfieldFilters.empty() || metadataFilter != nullptr;
    const bool readsRowNumbers = maySkipRows && needsFilePositions;
    std::unique_ptr<PaimonFileReader> reader =
        std::make_unique<KeyValueFileReader>(
            dataFile,
            makeFileConnectorSplit(*paimonSplit_, dataFile),
            mergeTableHandle,
            fieldIds,
            partitionKeys_,
            connectorQueryCtx_,
            fileConfig_,
            /*readerOutputType=*/layout->type,
            dataIoStats_,
            metadataIoStats_,
            ioStats_,
            fileHandleFactory_,
            ioExecutor_,
            scanSpec,
            layout,
            readsRowNumbers);
    reader->initialize(
        /*randomSkip=*/nullptr, /*remainingFilterColumns=*/{});
    reader->prepareFileColumns(tableHandle, dataFile);
    reader->prepareSplit(metadataFilter, *runtimeStats_);
    VLOG(2) << fmt::format(
        "Paimon merge read of {} file {}, can filter rows {}, key filters {}, "
        "metadata filter {}, reads row numbers {}, empty or skipped {}",
        dataFile.fileFormat,
        dataFile.path,
        canFilterRows,
        subfieldFilters.size(),
        metadataFilter != nullptr,
        readsRowNumbers,
        reader->emptySplit());
    // A file without rows to read has no part in the merge. Closing it here
    // keeps the merge small when the filters skip most files.
    if (reader->emptySplit()) {
      ++numSkippedFiles;
      continue;
    }
    auto deletionVectorReader = dataFile.deletionFile.has_value()
        ? std::make_unique<PaimonDeletionVectorReader>(
              *dataFile.deletionFile,
              pool_,
              fileConfig_->config(),
              connectorQueryCtx_->fsTokenProvider())
        : nullptr;
    streams.emplace_back(
        std::make_unique<PaimonMergeStream>(
            fileIndex,
            dataFile,
            std::move(reader),
            maySkipRows,
            readsRowNumbers,
            std::move(deletionVectorReader),
            layout,
            batchSize,
            *runtimeStats_,
            pool_));
  }
  logMergeReads(
      keyFilters,
      tableHandle.mergeOptions().mergeEngine,
      dataFiles.size(),
      numSkippedFiles);
  return streams;
}

void PaimonSplitReader::finishFileSplitReader() {
  VELOX_CHECK_LT(currentFileIndex_, fileSplits_.size());
  VELOX_CHECK_NOT_NULL(baseReader_);
  VELOX_CHECK_NOT_NULL(baseRowReader_);
  VELOX_CHECK_NOT_NULL(runtimeStats_);
  // The data source collects row reader stats only when the split ends, by
  // which time the reader of every file is gone.
  baseRowReader_->updateRuntimeStats(*runtimeStats_);
  ++currentFileIndex_;
  baseReader_ = nullptr;
  baseRowReader_ = nullptr;
  deletionVectorReader_ = nullptr;
  castInput_.reset();
  columnsCaster_.reset();
  emptySplit_ = false;
}

// static
std::shared_ptr<connector::FileConnectorSplit>
PaimonSplitReader::makeFileConnectorSplit(
    const PaimonConnectorSplit& paimonSplit,
    const PaimonDataFile& dataFile) {
  // Paimon binds the columns of a data file to the table columns by field ID,
  // so that reads survive renamed, moved and dropped columns. The formats keep
  // the IDs in different places, which the readers read in different modes:
  // Parquet has a field_id in its schema, which only the Parquet reader reads,
  // in kParquetFieldId mode. DWRF, ORC and Nimble have none, so their writers
  // stamp the IDs as paimon.id attributes, which the DWRF and Nimble readers
  // read in kFieldId mode. Both modes take the same field ID tree.
  dwio::common::ColumnMappingMode columnMappingMode;
  switch (dataFile.fileFormat) {
    case dwio::common::FileFormat::PARQUET:
      columnMappingMode = dwio::common::ColumnMappingMode::kParquetFieldId;
      break;
    case dwio::common::FileFormat::DWRF:
    case dwio::common::FileFormat::ORC:
    case dwio::common::FileFormat::NIMBLE:
      columnMappingMode = dwio::common::ColumnMappingMode::kFieldId;
      break;
    default:
      VELOX_USER_FAIL(
          "Paimon reader does not support the data file format: {}, file {}",
          dataFile.fileFormat,
          dataFile.path);
  }
  // Read to the end of the file, so that a size in the metadata below that of
  // the file cannot drop stripes or row groups.
  return std::make_shared<connector::FileConnectorSplit>(
      paimonSplit.connectorId,
      dataFile.path,
      dataFile.fileFormat,
      /*_start=*/0,
      /*_length=*/std::numeric_limits<uint64_t>::max(),
      /*splitWeight=*/0,
      /*cacheable=*/true,
      /*_properties=*/std::nullopt,
      paimonSplit.partitionKeys(),
      columnMappingMode);
}

} // namespace facebook::velox::connector::paimon
