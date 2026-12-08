#pragma once

#include <mutex>

#include "arrow_batch_stats.h"
#include "compat.hpp"
#include "ipc/codecs.hpp"
#include "nanoarrow/nanoarrow_ipc.hpp"
#include "writer/ipc_serializer.hpp"

namespace ext_nanoarrow {

struct ArrowFieldMetadata {
  idx_t column_index;
  std::vector<std::pair<std::string, std::string>> metadata;
};

//! The serialized form of one record batch
struct IpcMessage {
  nanoarrow::UniqueBuffer header;
  nanoarrow::UniqueBuffer body;
  ArrowBatchMeasure measure{};
};

//! Writes an Arrow IPC stream, or file when asked, to one output
class ArrowStreamWriter {
 public:
  ArrowStreamWriter(FileHandle handle, nanoarrow::UniqueSchema schema,
                    ArrowIpcCompressionOptions compression, bool file_format,
                    bool size_metadata);

  void WriteSchema();
  //! Appends one serialized record batch, batches arrive in the order of the output
  void Flush(const IpcMessage& message);
  void Finalize();

  idx_t RowGroupCount() const { return row_group_count; }
  idx_t FileSize() const { return total_written; }
  bool HasFooter() const { return file_format; }
  idx_t FooterSize() const { return footer_size; }
  idx_t SchemaMessageSize() const { return schema_message_size; }
  const ArrowBatchStats& BatchStats() const { return batch_stats; }
  //! A body buffer of an earlier batch, or an empty one. Reusing the allocations of
  //! written bodies keeps their pages, which a fresh large allocation faults in again
  nanoarrow::UniqueBuffer TakeBodyBuffer();
  void ReturnBodyBuffer(nanoarrow::UniqueBuffer buffer);
  CompressionContextPool& CompressionContexts() { return compression_contexts; }

  static bool IsSizeMetadataKey(const std::string& key);

  static void SetSchemaMetadata(
      ArrowSchema* schema,
      const std::vector<std::pair<std::string, std::string>>& metadata);
  //! Describes the type of every field, nested children included, under the
  //! <type_metadata_namespace>:type keys
  static void SetTypeMetadata(ArrowSchema& schema, const std::vector<LogicalType>& types,
                              const std::string& type_metadata_namespace);
  static bool IsTypeMetadataKey(const std::string& key,
                                const std::string& type_metadata_namespace);

 private:
  void WriteBytes(const void* data, idx_t size);
  ArrowIpcFileBlock WriteMessage(const nanoarrow::UniqueBuffer& header,
                                 const nanoarrow::UniqueBuffer& body);

  FileHandle handle;
  nanoarrow::UniqueSchema schema;
  ArrowIpcCompressionOptions compression;
  bool file_format;
  bool size_metadata;
  idx_t schema_message_size = 0;
  ArrowBatchStats batch_stats{};
  std::mutex lock;
  std::vector<ArrowIpcFileBlock> blocks;
  std::mutex buffer_lock;
  std::vector<nanoarrow::UniqueBuffer> body_buffers;
  CompressionContextPool compression_contexts;
  idx_t row_group_count = 0;
  idx_t total_written = 0;
  idx_t footer_size = 0;
};

}  // namespace ext_nanoarrow
