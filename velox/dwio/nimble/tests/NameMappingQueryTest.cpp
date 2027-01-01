/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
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

#include "velox/connectors/common/FileConfig.h"
#include "velox/dwio/nimble/common/tests/NimbleFileWriter.h"
#include "velox/dwio/nimble/reader/NimbleReaderFactory.h"
#include "velox/exec/tests/utils/AssertQueryBuilder.h"
#include "velox/exec/tests/utils/HiveConnectorTestBase.h"
#include "velox/exec/tests/utils/PlanBuilder.h"

namespace facebook::velox::nimble {
namespace {

// Scans Nimble files with the Hive connector, which maps columns by name when
// the session sets 'use_column_names'.
class NameMappingQueryTest : public exec::test::HiveConnectorTestBase {
 protected:
  void SetUp() override {
    HiveConnectorTestBase::SetUp();
    registerNimbleReaderFactory();
  }

  void TearDown() override {
    unregisterNimbleReaderFactory();
    HiveConnectorTestBase::TearDown();
  }

  // Writes each of 'inputs' to a Nimble file and checks that a scan of the
  // files reads 'expected' with both the selective and the batch reader.
  // 'tableType' lists the columns of the table, or is null for a scan that
  // knows only the columns it reads. 'filters' are pushed down.
  void assertScan(
      const std::vector<RowVectorPtr>& inputs,
      const RowTypePtr& tableType,
      const std::vector<std::string>& filters,
      const RowVectorPtr& expected) {
    std::vector<std::shared_ptr<exec::test::TempFilePath>> files;
    for (const auto& input : inputs) {
      files.push_back(exec::test::TempFilePath::create());
      files.back()->append(
          facebook::nimble::test::createNimbleFile(*rootPool_, input));
    }
    const auto plan = exec::test::PlanBuilder(pool())
                          .tableScan(
                              asRowType(expected->type()),
                              filters,
                              /*remainingFilter=*/"",
                              tableType)
                          .planNode();
    for (const bool selective : {true, false}) {
      SCOPED_TRACE(fmt::format("selective {}", selective));
      std::vector<std::shared_ptr<connector::ConnectorSplit>> splits;
      for (const auto& file : files) {
        splits.push_back(
            exec::test::HiveConnectorSplitBuilder(file->getPath())
                .fileFormat(dwio::common::FileFormat::NIMBLE)
                .build());
      }
      exec::test::AssertQueryBuilder(plan)
          .connectorSessionProperty(
              exec::test::kHiveConnectorId,
              connector::FileConfig::kUseColumnNamesSession,
              "true")
          .connectorSessionProperty(
              exec::test::kHiveConnectorId,
              connector::FileConfig::kSelectiveNimbleReaderEnabledSession,
              selective ? "true" : "false")
          .splits(splits)
          .assertResults({expected});
    }
  }
};

// The file has the layout of a Paimon primary-key file, whose system columns
// come before the table columns. By position, 'id' would read '_KEY_id'.
TEST_F(NameMappingQueryTest, extraColumns) {
  const auto ids = makeFlatVector<int64_t>({1, 2});
  const auto values = makeFlatVector<int64_t>({10, 20});
  const auto sequenceNumbers = makeFlatVector<int64_t>({101, 102});
  const auto valueKinds = makeFlatVector<int8_t>({0, 3});
  const auto input = makeRowVector(
      {"_KEY_id", "_SEQUENCE_NUMBER", "_VALUE_KIND", "id", "value"},
      {makeFlatVector<int64_t>({11, 12}),
       sequenceNumbers,
       valueKinds,
       ids,
       values});
  {
    const auto expected = makeRowVector({"id", "value"}, {ids, values});
    assertScan({input}, asRowType(expected->type()), {}, expected);
  }
  {
    // The columns that a merge read needs, in another order than in the file.
    const auto expected = makeRowVector(
        {"id", "_SEQUENCE_NUMBER", "_VALUE_KIND", "value"},
        {ids, sequenceNumbers, valueKinds, values});
    assertScan({input}, asRowType(expected->type()), {}, expected);
  }
}

// The files of one scan store the columns and struct fields of the table in
// different orders, and the first file lacks the struct.
TEST_F(NameMappingQueryTest, evolvedFiles) {
  const std::vector<RowVectorPtr> inputs{
      makeRowVector(
          {"id", "value"},
          {makeFlatVector<int64_t>({1, 2}), makeFlatVector<int64_t>({10, 20})}),
      makeRowVector(
          {"value", "s", "id"},
          {makeFlatVector<int64_t>({30, 40}),
           makeRowVector(
               {"x", "y"},
               {makeFlatVector<int64_t>({5, 6}),
                makeFlatVector<int64_t>({7, 8})}),
           makeFlatVector<int64_t>({3, 4})}),
  };
  const auto tableType = ROW({
      {"id", BIGINT()},
      {"value", BIGINT()},
      {"s", ROW({"y", "x"}, BIGINT())},
  });
  {
    const auto structs = makeRowVector(
        {"y", "x"},
        {makeFlatVector<int64_t>({0, 0, 7, 8}),
         makeFlatVector<int64_t>({0, 0, 5, 6})},
        [](auto row) { return row < 2; });
    assertScan(
        inputs,
        tableType,
        {},
        makeRowVector(
            tableType->names(),
            {makeFlatVector<int64_t>({1, 2, 3, 4}),
             makeFlatVector<int64_t>({10, 20, 30, 40}),
             structs}));
  }
  {
    // Without the table type, columns and struct fields that a file lacks take
    // their types from the scan.
    const auto structs = makeRowVector(
        {"y", "added", "x"},
        {makeFlatVector<int64_t>({0, 0, 7, 8}),
         makeNullableFlatVector<int64_t>(
             {std::nullopt, std::nullopt, std::nullopt, std::nullopt}),
         makeFlatVector<int64_t>({0, 0, 5, 6})},
        [](auto row) { return row < 2; });
    assertScan(
        inputs,
        /*tableType=*/nullptr,
        {},
        makeRowVector(
            {"id", "s"}, {makeFlatVector<int64_t>({1, 2, 3, 4}), structs}));
  }
  {
    // The filter also drops the rows of the file without the struct, whether or
    // not the scan returns the struct.
    const std::vector<std::string> filters{"s.y = 8"};
    const auto ids = makeFlatVector<int64_t>(std::vector<int64_t>{4});
    const auto values = makeFlatVector<int64_t>(std::vector<int64_t>{40});
    assertScan(
        inputs,
        tableType,
        filters,
        makeRowVector({"value", "id"}, {values, ids}));
    assertScan(
        inputs,
        tableType,
        filters,
        makeRowVector(
            tableType->names(),
            {ids,
             values,
             makeRowVector(
                 {"y", "x"},
                 {makeFlatVector<int64_t>(std::vector<int64_t>{8}),
                  makeFlatVector<int64_t>(std::vector<int64_t>{6})})}));
  }
}

} // namespace
} // namespace facebook::velox::nimble
