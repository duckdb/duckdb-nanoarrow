#pragma once

#include <mutex>
#include <unordered_set>

#include "compat.hpp"
#include "ipc/stream_reader/base_stream_reader.hpp"

namespace ext_nanoarrow {

//! Same naming as the engine's arrow scan: empty names become v<index>, duplicates get a
//! _<n> suffix
inline std::vector<std::string> ResolveNames(const Schema& resolved) {
  std::vector<std::string> names;
  std::unordered_set<std::string> seen;
  for (idx_t i = 0; i < resolved.GetFieldCount(); i++) {
    std::string name(resolved.GetFieldName(i));
    if (name.empty()) {
      name = "v" + std::to_string(i);
    }
    if (seen.count(name)) {
      auto base = name;
      idx_t repetition = 1;
      while (seen.count(name)) {
        name = base + "_" + std::to_string(repetition++);
      }
    }
    seen.insert(name);
    names.push_back(std::move(name));
  }
  return names;
}

//! Declares the columns of the schema the reader found, returns their types
inline std::vector<LogicalType> DeclareColumns(TableFunction::BindInput& input,
                                               IPCStreamReader& reader) {
  nanoarrow::UniqueSchema schema;
  NANOARROW_THROW_NOT_OK(ArrowSchemaDeepCopy(reader.GetOutputSchema(), schema.get()));
  ArrowImporter importer(input.GetContext(), *schema.get());
  auto resolved = importer.GetSchema();
  if (resolved.GetFieldCount() == 0) {
    throw InvalidInputException("Provided table/dataframe must have at least one column");
  }
  auto names = ResolveNames(resolved);
  std::vector<LogicalType> types;
  for (idx_t i = 0; i < resolved.GetFieldCount(); i++) {
    input.AddResultColumn(names[i], resolved.GetFieldType(i));
    types.push_back(resolved.GetFieldType(i));
  }
  return types;
}

//! The stream is read in order, so the threads take turns decoding the next batch
struct IpcScanGlobalState {
  IpcScanGlobalState(std::unique_ptr<IPCStreamReader> reader_p,
                     const std::vector<idx_t>& projection, bool row_count_only = false)
      : reader(std::move(reader_p)), row_count_only(row_count_only) {
    if (row_count_only) {
      reader->SetRowCountOnly();
    } else if (!projection.empty()) {
      reader->SetColumnProjection(projection);
    }
    defers_batches = !row_count_only && reader->CanDeferBatches();
  }

  //! Decodes the next batch of the stream, false at its end
  bool ReadBatch(ArrowArray* out) {
    std::lock_guard<std::mutex> guard(lock);
    try {
      return reader->GetNextBatch(out);
    } catch (...) {
      reader->Abort();
      throw;
    }
  }

  //! The rows of the next batch of a row count only scan, false at the end of the stream
  bool ReadBatchLength(int64_t& length) {
    std::lock_guard<std::mutex> guard(lock);
    try {
      if (reader->CountsWithoutBodies()) {
        return reader->NextBatchLength(length);
      }
      nanoarrow::UniqueArray array;
      if (!reader->GetNextBatch(array.get())) {
        return false;
      }
      length = array->length;
      return true;
    } catch (...) {
      reader->Abort();
      throw;
    }
  }

  //! Describes the next batch, whose body a thread reads later, false at the end
  bool ReadDeferredBatch(DeferredBatch& out) {
    std::lock_guard<std::mutex> guard(lock);
    try {
      return reader->NextDeferredBatch(out);
    } catch (...) {
      reader->Abort();
      throw;
    }
  }

  std::mutex lock;
  std::unique_ptr<IPCStreamReader> reader;
  //! Whether the query reads no column, so batches are only counted
  bool row_count_only;
  //! Whether a claim only describes its batches, which the threads then read in parallel
  bool defers_batches = false;
};

struct IpcScanLocalState {
  nanoarrow::UniqueSchema schema;
  std::unique_ptr<ArrowImporter> importer;
  //! Whether the importer holds an array that is not drained yet
  bool pending = false;
  //! The chunk the output chunk references, kept alive until the next call
  std::unique_ptr<DataChunk> current;
  //! The rows of the last batch that a row count only scan has yet to report
  idx_t remaining_rows = 0;
  //! The batches a scan that claims batches took, until the exec callback converts them
  std::vector<nanoarrow::UniqueArray> claimed;
  //! The batches a claim described, when the scan reads them after the claim
  std::vector<DeferredBatch> deferred;
  idx_t next_claimed = 0;
  std::unique_ptr<BatchDecoder> batch_decoder;
};

//! Whether the query reads no column, which the scan is told by the empty virtual column
inline bool IsRowCountOnly(TableFunction::InitGlobalInput& input) {
  return input.GetColumnCount() == 1 &&
         TableFunction::IsVirtualColumn(input.GetColumnIndex(0)) &&
         TableFunction::GetVirtualColumn(input.GetColumnIndex(0)) ==
             TableFunction::VirtualColumn::EMPTY;
}

inline std::vector<idx_t> ProjectionOf(TableFunction::InitGlobalInput& input) {
  std::vector<idx_t> projection;
  if (IsRowCountOnly(input)) {
    return projection;
  }
  for (idx_t i = 0; i < input.GetColumnCount(); i++) {
    projection.push_back(input.GetColumnIndex(i));
  }
  return projection;
}

//! The next batch to convert: the claimed one when the scan claims batches, as the
//! threads then convert their batches in parallel and the engine restores their order
inline bool TakeBatch(IpcScanGlobalState& global, IpcScanLocalState& local,
                      bool claims_batches, ArrowArray* out) {
  if (!claims_batches) {
    return global.ReadBatch(out);
  }
  if (global.defers_batches) {
    if (local.next_claimed >= local.deferred.size()) {
      return false;
    }
    if (!local.batch_decoder) {
      local.batch_decoder = std::make_unique<BatchDecoder>();
      std::lock_guard<std::mutex> guard(global.lock);
      global.reader->InitBatchDecoder(*local.batch_decoder);
    }
    global.reader->DecodeDeferredBatch(*local.batch_decoder,
                                       local.deferred[local.next_claimed++], out);
    return true;
  }
  if (local.next_claimed >= local.claimed.size()) {
    return false;
  }
  ArrowArrayMove(local.claimed[local.next_claimed++].get(), out);
  return true;
}

//! Small batches are claimed together, which spreads the cost of a claim over more rows
constexpr int64_t kClaimRows = 65536;
//! A count reads the headers in turn anyway, so its claims are large to cost few claims
constexpr int64_t kCountClaimRows = 4 * 1024 * 1024;
//! The body bytes a claim that only describes its batches gathers
constexpr idx_t kClaimBodyBytes = 4 * 1024 * 1024;

inline void IpcScanClaimBatch(TableFunction::ClaimBatchInput& input) {
  auto& global = input.GetGlobalState<IpcScanGlobalState>();
  auto& local = input.GetLocalState<IpcScanLocalState>();
  local.claimed.clear();
  local.deferred.clear();
  local.next_claimed = 0;
  if (global.defers_batches) {
    idx_t bytes = 0;
    while (bytes < kClaimBodyBytes) {
      DeferredBatch batch;
      if (!global.ReadDeferredBatch(batch)) {
        break;
      }
      bytes += batch.header.size() + batch.body_size;
      local.deferred.push_back(std::move(batch));
    }
    input.SetClaimed(!local.deferred.empty());
    return;
  }
  int64_t rows = 0;
  if (global.row_count_only) {
    int64_t length = 0;
    while (rows < kCountClaimRows && global.ReadBatchLength(length)) {
      rows += length;
    }
    local.remaining_rows = static_cast<idx_t>(rows);
    input.SetClaimed(rows > 0);
    return;
  }
  while (rows < kClaimRows) {
    nanoarrow::UniqueArray array;
    if (!global.ReadBatch(array.get())) {
      break;
    }
    rows += array->length;
    local.claimed.push_back(std::move(array));
  }
  input.SetClaimed(!local.claimed.empty());
}

inline void IpcScan(TableFunction::ExecInput& input, bool claims_batches) {
  auto& global = input.GetGlobalState<IpcScanGlobalState>();
  auto& local = input.GetLocalState<IpcScanLocalState>();
  auto output = input.GetOutputChunk();

  if (global.row_count_only) {
    // A claimed batch of rows is reported, then the scan asks for the next claim
    while (local.remaining_rows == 0) {
      int64_t length = 0;
      if (claims_batches || !global.ReadBatchLength(length)) {
        return;
      }
      local.remaining_rows = static_cast<idx_t>(length);
    }
    const auto rows = std::min(local.remaining_rows, output.GetCapacity());
    output.GetVector(0).SetSize(rows);
    local.remaining_rows -= rows;
    return;
  }

  if (!local.importer) {
    {
      std::lock_guard<std::mutex> guard(global.lock);
      NANOARROW_THROW_NOT_OK(
          ArrowSchemaDeepCopy(global.reader->GetOutputSchema(), local.schema.get()));
    }
    local.importer = std::make_unique<ArrowImporter>(
        input.GetContext(), *local.schema.get(), output.GetCapacity());
  }
  while (true) {
    if (local.pending) {
      auto chunk = local.importer->NextChunk();
      if (chunk) {
        const auto rows = chunk.GetRowCount();
        for (idx_t col = 0; col < chunk.GetVectorCount(); col++) {
          output.GetVector(col).Reference(chunk.GetVector(col));
        }
        output.GetVector(0).SetSize(rows);
        local.current = std::make_unique<DataChunk>(std::move(chunk));
        return;
      }
      local.pending = false;
    }

    nanoarrow::UniqueArray array;
    if (!TakeBatch(global, local, claims_batches, array.get())) {
      return;
    }
    // Every batch is converted on its own: flush releases rows that do not fill a chunk
    local.importer->Append(*array.get(), true, true);
    array->release = nullptr;
    local.pending = true;
  }
}

inline void IpcScanExec(TableFunction::ExecInput& input) { IpcScan(input, false); }

inline void IpcScanClaimedExec(TableFunction::ExecInput& input) { IpcScan(input, true); }

}  // namespace ext_nanoarrow
