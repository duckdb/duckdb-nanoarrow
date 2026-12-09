//===----------------------------------------------------------------------===//
//                         DuckDB - nanoarrow
//
// writer/ipc_serializer.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "arrow_batch_stats.h"
#include "compat.hpp"
#include "ipc/codecs.hpp"
#include "nanoarrow/nanoarrow_ipc.hpp"
#include "nanoarrow_errors.hpp"

namespace ext_nanoarrow {

//! Encodes Arrow arrays as IPC messages, a header buffer and a body buffer each
class IpcSerializer {
 public:
  //! A pool makes zstd reuse its compression contexts across serializers
  explicit IpcSerializer(ArrowIpcCompressionOptions compression = {},
                         CompressionContextPool* pool = nullptr);

  //! Prepares to serialize arrays of this schema
  void Init(const ArrowSchema* schema);

  void SerializeSchema(const ArrowSchema* schema, int64_t reserved_size = 0);

  //! Encodes the footer of an IPC file, which lists the record batch blocks
  void SerializeFooter(nanoarrow::UniqueSchema schema,
                       const std::vector<ArrowIpcFileBlock>& blocks);

  //! Takes ownership of the array
  void Serialize(ArrowArray* array);

  //! The size of the last serialized batch before compression
  const ArrowBatchMeasure& BatchMeasure() const { return batch_measure; }

  nanoarrow::UniqueBuffer GetHeader();
  nanoarrow::UniqueBuffer GetBody();
  //! Encodes the next body into this buffer, reusing its allocation
  void SetBody(nanoarrow::UniqueBuffer buffer);

 private:
  ArrowIpcCompressionOptions compression;
  CompressionContextPool* pool;
  nanoarrow::ipc::UniqueEncoder encoder;
  nanoarrow::UniqueArrayView chunk_view;
  nanoarrow::UniqueBuffer header;
  nanoarrow::UniqueBuffer body;
  ArrowBatchMeasure batch_measure{};
  ArrowError error{};
};

//! The IPC writer does not emit dictionary messages or support view layouts
void CheckEncodableSchema(const ArrowSchema& schema);

}  // namespace ext_nanoarrow
