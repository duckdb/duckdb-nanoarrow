#include "ipc/codecs.hpp"

#include "nanoarrow_errors.hpp"

#if defined(DUCKDB_NANOARROW_WITH_ZSTD)
#include <zstd.h>
#endif

namespace ext_nanoarrow {

static ArrowIpcCompressionType ParseArrowIpcCompressionType(const std::string& name) {
  // Accept the spellings DuckDB users know from other COPY formats on top of nanoarrow's
  auto lname = Lower(name);
  if (lname == "uncompressed") {
    lname = "none";
  } else if (lname == "lz4_frame") {
    lname = "lz4";
  }

  ArrowIpcCompressionType type;
  ArrowError error{};
  if (ArrowIpcCompressionTypeFromString(lname.c_str(), &type, &error) != NANOARROW_OK) {
    throw BinderException(
        "Unsupported compression type \"%s\" for Arrow IPC, expected one of "
        "'uncompressed', 'zstd' or 'lz4'",
        name.c_str());
  }
  return type;
}

bool ArrowIpcCompressionOptions::TrySetOption(const std::string& name,
                                              const Value& value) {
  if (CIEquals(name, "compression")) {
    type = ParseArrowIpcCompressionType(std::string(value.Get<varchar_t>().view()));
  } else if (CIEquals(name, "compression_level")) {
    level = value.Get<int64_t>();
    level_set = true;
  } else {
    return false;
  }
  return true;
}

void ArrowIpcCompressionOptions::Validate() const {
  if (!level_set) {
    return;
  }
  if (type == NANOARROW_IPC_COMPRESSION_TYPE_NONE) {
    throw BinderException(
        "COMPRESSION_LEVEL requires COMPRESSION to be set to 'zstd' or 'lz4'");
  }

  // nanoarrow checks the level too but only once the encoder exists, binding is earlier
  int min_level;
  int max_level;
  NANOARROW_THROW_NOT_OK(ArrowIpcGetCompressionLevelRange(type, &min_level, &max_level));
  if (level < min_level || level > max_level) {
    throw BinderException("Compression level for %s must be between %d and %d",
                          ArrowIpcCompressionTypeToString(type), min_level, max_level);
  }
}

nanoarrow::ipc::UniqueDecoder NewDuckDBArrowDecoder() {
  // nanoarrow adds its serial decompressor on first use, a threaded one could be set here
  nanoarrow::ipc::UniqueDecoder decoder;
  NANOARROW_THROW_NOT_OK(ArrowIpcDecoderInit(decoder.get()));
  return decoder;
}

#if defined(DUCKDB_NANOARROW_WITH_ZSTD)
namespace {

struct PooledZstdCompressor {
  CompressionContextPool& pool;
  ZSTD_CCtx* context;
  int level;
};

ArrowErrorCode PooledZstdCompress(ArrowIpcCompressor* compressor, ArrowBufferView src,
                                  ArrowBuffer* dst, ArrowError* error) {
  auto& state = *static_cast<PooledZstdCompressor*>(compressor->private_data);
  const size_t bound = ZSTD_compressBound(static_cast<size_t>(src.size_bytes));
  if (ZSTD_isError(bound)) {
    ArrowErrorSet(error, "ZSTD_compressBound failed with error '%s'",
                  ZSTD_getErrorName(bound));
    return EINVAL;
  }
  if (ArrowBufferReserve(dst, static_cast<int64_t>(bound)) != NANOARROW_OK) {
    ArrowErrorSet(error, "Failed to reserve %zu bytes for a zstd compressed buffer",
                  bound);
    return ENOMEM;
  }
  const size_t size =
      ZSTD_compressCCtx(state.context, dst->data + dst->size_bytes, bound, src.data.data,
                        static_cast<size_t>(src.size_bytes), state.level);
  if (ZSTD_isError(size)) {
    ArrowErrorSet(error, "ZSTD_compressCCtx failed with error '%s'",
                  ZSTD_getErrorName(size));
    return EIO;
  }
  dst->size_bytes += static_cast<int64_t>(size);
  return NANOARROW_OK;
}

//! Buffers are compressed as they are added, so there is nothing to wait for
ArrowErrorCode PooledZstdWait(ArrowIpcCompressor*, int64_t, ArrowError*) {
  return NANOARROW_OK;
}

void PooledZstdRelease(ArrowIpcCompressor* compressor) {
  auto* state = static_cast<PooledZstdCompressor*>(compressor->private_data);
  state->pool.Return(state->context);
  delete state;
  compressor->release = nullptr;
}

}  // namespace

CompressionContextPool::~CompressionContextPool() {
  for (auto* context : contexts) {
    ZSTD_freeCCtx(static_cast<ZSTD_CCtx*>(context));
  }
}

void* CompressionContextPool::Take() {
  {
    std::lock_guard<std::mutex> guard(lock);
    if (!contexts.empty()) {
      auto* context = contexts.back();
      contexts.pop_back();
      return context;
    }
  }
  auto* context = ZSTD_createCCtx();
  if (!context) {
    throw IOException("Failed to create a zstd compression context");
  }
  return context;
}

void CompressionContextPool::Return(void* context) {
  std::lock_guard<std::mutex> guard(lock);
  contexts.push_back(context);
}
#else
CompressionContextPool::~CompressionContextPool() {}
void* CompressionContextPool::Take() {
  throw NotImplementedException("This build of nanoarrow has no zstd");
}
void CompressionContextPool::Return(void*) {}
#endif

void SetArrowIpcEncoderCompression(ArrowIpcEncoder& encoder,
                                   const ArrowIpcCompressionOptions& options,
                                   CompressionContextPool* pool) {
  // Installs nanoarrow's serial compressor, ArrowIpcEncoderSetCompressor takes others
  ArrowError error{};
  THROW_NOT_OK(InternalException, &error,
               ArrowIpcEncoderSetCompression(&encoder, options.type,
                                             static_cast<int>(options.level), &error));
#if defined(DUCKDB_NANOARROW_WITH_ZSTD)
  if (pool && options.type == NANOARROW_IPC_COMPRESSION_TYPE_ZSTD) {
    // The serial compressor checked the level, this one compresses alike
    auto* state = new PooledZstdCompressor{*pool, static_cast<ZSTD_CCtx*>(pool->Take()),
                                           static_cast<int>(options.level)};
    ArrowIpcCompressor compressor{};
    compressor.compression_type = NANOARROW_IPC_COMPRESSION_TYPE_ZSTD;
    compressor.compress_add = PooledZstdCompress;
    compressor.compress_wait = PooledZstdWait;
    compressor.release = PooledZstdRelease;
    compressor.private_data = state;
    if (ArrowIpcEncoderSetCompressor(&encoder, &compressor) != NANOARROW_OK) {
      if (compressor.release) {
        compressor.release(&compressor);
      }
      throw InternalException("Failed to set the zstd compressor of an IPC encoder");
    }
  }
#endif
}

}  // namespace ext_nanoarrow
