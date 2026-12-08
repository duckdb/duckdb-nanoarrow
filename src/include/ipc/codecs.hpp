//===----------------------------------------------------------------------===//
//                         DuckDB - nanoarrow
//
// ipc/codecs.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "compat.hpp"
#include "nanoarrow/nanoarrow_ipc.hpp"

namespace ext_nanoarrow {

//! How the bodies of RecordBatch messages are compressed when writing Arrow IPC
struct ArrowIpcCompressionOptions {
  ArrowIpcCompressionType type = NANOARROW_IPC_COMPRESSION_TYPE_NONE;
  //! Codec specific level passed to nanoarrow unchanged
  int64_t level = NANOARROW_IPC_COMPRESSION_LEVEL_DEFAULT;
  bool level_set = false;

  //! Applies a COMPRESSION (VARCHAR) or COMPRESSION_LEVEL (BIGINT) option, false for any
  //! other name
  bool TrySetOption(const std::string& name, const Value& value);
  //! Throws a BinderException if the level does not fit the codec, call once all are set
  void Validate() const;
};

//! Creates an IPC decoder, nanoarrow decompresses zstd and lz4 bodies itself
nanoarrow::ipc::UniqueDecoder NewDuckDBArrowDecoder();

//! The zstd compression contexts of one output, which its encoders take turns using. A
//! context per buffer, as ZSTD_compress makes, allocates its large workspace every time
class CompressionContextPool {
 public:
  CompressionContextPool() = default;
  CompressionContextPool(const CompressionContextPool&) = delete;
  CompressionContextPool& operator=(const CompressionContextPool&) = delete;
  ~CompressionContextPool();

  //! A free context, or a new one
  void* Take();
  void Return(void* context);

 private:
  std::mutex lock;
  std::vector<void*> contexts;
};

//! Makes an IPC encoder compress bodies, throws if this nanoarrow build lacks the codec.
//! With a pool, zstd compresses with the contexts of the pool
void SetArrowIpcEncoderCompression(ArrowIpcEncoder& encoder,
                                   const ArrowIpcCompressionOptions& options,
                                   CompressionContextPool* pool = nullptr);

}  // namespace ext_nanoarrow
