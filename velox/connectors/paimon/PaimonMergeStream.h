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
#pragma once

#include <utility>

#include "velox/common/base/TreeOfLosers.h"
#include "velox/connectors/common/FileSplitReader.h"
#include "velox/connectors/paimon/PaimonDeletionVectorReader.h"
#include "velox/connectors/paimon/PaimonRowKind.h"
#include "velox/connectors/paimon/PaimonTableHandle.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/SimpleVector.h"

namespace facebook::velox::connector::paimon {

/// Layout of the rows the merge reads from primary-key files: the merge
/// columns of the table, which are the primary keys that are not partition
/// columns, the sequence fields, _SEQUENCE_NUMBER and _VALUE_KIND, and then
/// value columns. The merge columns before _VALUE_KIND order the rows of a
/// split by their values, since Paimon Java orders the rows of a key by
/// sequence fields and then by sequence number. _VALUE_KIND orders rows that
/// tie on all of them.
struct PaimonMergeLayout {
  /// Builds the layout of the merge columns of 'tableHandle' followed by
  /// 'valueColumns', which must not repeat a merge column.
  static PaimonMergeLayout create(
      const PaimonTableHandle& tableHandle,
      const RowTypePtr& valueColumns);

  /// Index of the _SEQUENCE_NUMBER column, the last column that orders rows.
  column_index_t sequenceNumberChannel() const {
    return static_cast<column_index_t>(compareFlags.size() - 1);
  }

  /// Index of the _VALUE_KIND column, which follows the columns that order
  /// rows.
  column_index_t valueKindChannel() const {
    return static_cast<column_index_t>(compareFlags.size());
  }

  /// Names and types of the columns, in the order above.
  RowTypePtr type;

  /// Number of leading key columns, which group the rows of a key.
  column_index_t numKeys{0};

  /// Compare flags of the leading columns that order rows.
  std::vector<CompareFlags> compareFlags;
};

/// Rows of one data file of a primary-key split in merge order, since Paimon
/// sorts a file by key and the rows of a key by sequence. Skips the rows
/// deleted by the deletion vector of the file.
class PaimonMergeStream final : public MergeStream {
 public:
  /// 'reader' returns the columns of layout->type. 'maySkipRows' is true if it
  /// has filters, so that it may not return every row. fileRow() and deletion
  /// vectors then need 'readsRowNumbers', with which 'reader' appends the
  /// BIGINT column of dwio::common::RowNumberColumnInfo, the zero-based file
  /// position of each row. Otherwise the stream counts the positions itself.
  ///
  /// 'deletionVectorReader' is null for files without a deletion vector.
  /// 'dataFile' must outlive the stream. 'runtimeStats' receives reader stats
  /// at the end of the file and must remain valid until rebind() or
  /// destruction.
  ///
  /// Checks the rows of the file against the number of rows its metadata
  /// counts. Without 'maySkipRows', fails if the file has more or fewer rows.
  /// With 'readsRowNumbers', fails only on a returned row past that number.
  /// With 'maySkipRows' alone, checks nothing, since the positions of the rows
  /// are unknown.
  PaimonMergeStream(
      size_t fileIndex,
      const PaimonDataFile& dataFile,
      std::unique_ptr<connector::FileSplitReader> reader,
      bool maySkipRows,
      bool readsRowNumbers,
      std::unique_ptr<PaimonDeletionVectorReader> deletionVectorReader,
      std::shared_ptr<const PaimonMergeLayout> layout,
      uint64_t batchSize,
      dwio::common::RuntimeStats& runtimeStats,
      memory::MemoryPool* pool);

  bool hasData() const override {
    return !atEnd_;
  }

  /// Updates the references borrowed from the data source on takeover.
  void rebind(
      const ConnectorQueryCtx* connectorQueryCtx,
      dwio::common::RuntimeStats& runtimeStats);

  /// Orders rows by the merge columns, with -0.0 before 0.0. Rows that tie
  /// put a DELETE or UPDATE_BEFORE row first, and then follow the file index.
  int32_t compare(const MergeStream& other) const override;

  /// Moves to the next row that is not deleted.
  void pop() {
    ++row_;
    skipDeletedRows();
  }

  /// Index of the file among the data files of the split.
  size_t fileIndex() const {
    return fileIndex_;
  }

  /// LSM level of the file.
  int32_t level() const {
    return dataFile_.level;
  }

  /// Zero-based position of the current row in the file, counting the rows
  /// the reader skips. Needs 'readsRowNumbers' if 'maySkipRows'.
  uint64_t fileRow() const {
    if (rowNumbers_ != nullptr) {
      VELOX_DCHECK(maySkipRows_);
      return rowNumbers_->valueAt(row_);
    }
    VELOX_DCHECK(!maySkipRows_);
    return batchStartRow_ + row_;
  }

  /// Batch of the current row. A read never reuses a batch that is still
  /// held, so rows of earlier batches stay readable while their batches are
  /// held.
  const RowVectorPtr& batch() const {
    return batch_;
  }

  /// Index of the current row in batch().
  vector_size_t row() const {
    return row_;
  }

  /// Returns true if the current row has the same primary key as row 'row' of
  /// 'batch', a batch of a stream of the same split. Compares the leading
  /// PaimonMergeLayout::numKeys columns. -0.0 and 0.0 are different keys.
  bool hasSameKey(const RowVector& batch, vector_size_t row) const;

  /// Kind of the current row.
  PaimonRowKind rowKind() const {
    return paimonRowKindFromValue(
        rawRowKinds_ != nullptr ? rawRowKinds_[row_]
                                : rowKinds_->valueAt(row_));
  }

  /// Returns true if the current row is a DELETE or UPDATE_BEFORE.
  bool isRetract() const;

  /// Returns the number of rows that the reads of the file scanned and the
  /// stream skipped since the last call: those the filters of the reads drop
  /// and those the deletion vector deletes. With the rows the stream returns,
  /// they make up the rows the reads scanned.
  uint64_t takeNumSkippedRows() {
    return std::exchange(numSkippedRows_, 0);
  }

 private:
  // Compares the values at rows 'leftRow' of 'left' and 'rightRow' of
  // 'right', the values of flat vectors of one type, in ascending order.
  using CompareValues = int32_t (*)(
      const void* left,
      vector_size_t leftRow,
      const void* right,
      vector_size_t rightRow);

  // A column of batch_ that orders rows. 'values' holds the values of a flat
  // column without nulls whose type has a CompareValues, which compare()
  // reads without the virtual calls of BaseVector::compare(), and is null
  // otherwise. 'bigints' holds them too if they are BIGINT values, which
  // compare() compares inline, as keys and sequence numbers mostly are.
  struct OrderColumn {
    const BaseVector* vector{nullptr};
    const void* values{nullptr};
    const int64_t* bigints{nullptr};
  };

  // Moves from row_ past deleted rows, reading batches as needed. Sets atEnd_
  // past the last row.
  void skipDeletedRows();

  // Reads the next batch that has a row, past those whose rows the filters of
  // the read all drop. Returns false at the end of the file.
  bool loadBatch();

  // Returns the vector for the next read: that of the last read, or a new one
  // if a caller still holds batch().
  VectorPtr ensureOutputBatch();

  // Sets batch_ to the rows of 'output', a read that returned rows, and
  // rowNumbers_ to their file positions if readsRowNumbers_. Fails on a row
  // past the number of rows the metadata of the file counts.
  void prepareOutputBatch(VectorPtr output);

  // Sets deletedRows_ for the rows of batch_ the deletion vector deletes.
  void readDeletedRows();

  // Position of the file in the split, which orders rows that tie.
  const size_t fileIndex_;
  // File the stream reads, named in error messages.
  const PaimonDataFile& dataFile_;
  // Reads the columns of 'layout_' from the file, and the file position of each
  // row if readsRowNumbers_.
  const std::unique_ptr<connector::FileSplitReader> reader_;
  // True if 'reader_' may skip rows, so a read may return fewer rows than it
  // scans, or none.
  const bool maySkipRows_;
  // True if 'reader_' returns the file position of each row in a last column.
  const bool readsRowNumbers_;
  // Layout of the rows of batch_, shared by the streams of a split.
  const std::shared_ptr<const PaimonMergeLayout> layout_;
  // Maximum number of rows a read returns.
  const uint64_t batchSize_;
  // Receives the row reader stats of 'reader_' at the end of the file.
  dwio::common::RuntimeStats* runtimeStats_;
  // Pool of the batches the reads return.
  memory::MemoryPool* const pool_;
  // CompareValues of each column that orders rows, or null for a type that
  // compares otherwise, such as with a custom comparison.
  const std::vector<CompareValues> compareValues_;
  // Reads the deletion vector of the file, or null if the file has none.
  const std::unique_ptr<PaimonDeletionVectorReader> deletionVectorReader_;
  // Bitmap of the deleted rows among the file rows that batch_ spans, starting
  // at batchStartRow_. Rows that the reader skipped have a bit too. Valid if
  // hasDeletedRows_.
  BufferPtr deletedRows_;

  // True if the deletion vector may delete rows of batch_.
  bool hasDeletedRows_{false};

  // Rows of the last read in the columns of 'layout_', or null past the end of
  // the file. This is the batch that batch() returns and that callers may hold.
  RowVectorPtr batch_;
  // Vector 'reader_' returned for the last read if readsRowNumbers_, else null:
  // the columns of batch_, which the two share, and then the row number column.
  // batch_ leaves that column out, since callers copy its rows into vectors of
  // layout_->type. Kept to own rowNumbers_ and for the next read to reuse.
  VectorPtr readBatch_;
  // File position of each row of batch_. Null unless readsRowNumbers_.
  const SimpleVector<int64_t>* rowNumbers_{nullptr};
  // File position of the first row of batch_. Unused if maySkipRows_ without
  // readsRowNumbers_.
  uint64_t batchStartRow_{0};
  // Number of rows in batch_.
  vector_size_t numBatchRows_{0};
  // Index of the current row in batch_.
  vector_size_t row_{0};
  // Columns of batch_ that order rows, and its row kinds, also as an array if
  // the column of row kinds is flat.
  std::vector<OrderColumn> orderColumns_;
  const SimpleVector<int8_t>* rowKinds_{nullptr};
  const int8_t* rawRowKinds_{nullptr};
  // True once the file has no row left that is not deleted.
  bool atEnd_{false};
  // Rows that takeNumSkippedRows() returns next.
  uint64_t numSkippedRows_{0};
};

} // namespace facebook::velox::connector::paimon
