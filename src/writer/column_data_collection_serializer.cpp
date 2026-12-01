#include "writer/column_data_collection_serializer.hpp"

#include <cstring>
#include <utility>

#include "duckdb/common/arrow/arrow_appender.hpp"
#include "duckdb/common/bswap.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/vector/array_vector.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"

namespace duckdb {

namespace ext_nanoarrow {

// The allocator must outlive the buffers it owns.
inline void InitArrowDuckBuffer(ArrowBuffer* buffer, Allocator& duck_allocator) {
  ArrowBufferInit(buffer);

  buffer->allocator.reallocate = [](ArrowBufferAllocator* allocator, uint8_t* ptr,
                                    int64_t old_size, int64_t new_size) -> uint8_t* {
    NANOARROW_DCHECK(allocator->private_data != nullptr);
    auto duck_allocator = static_cast<Allocator*>(allocator->private_data);
    if (ptr == nullptr && new_size > 0) {
      return duck_allocator->AllocateData(new_size);
    } else if (new_size == 0) {
      duck_allocator->FreeData(ptr, old_size);
      return nullptr;
    } else {
      return duck_allocator->ReallocateData(ptr, old_size, new_size);
    }
  };

  buffer->allocator.free = [](ArrowBufferAllocator* allocator, uint8_t* ptr,
                              int64_t old_size) {
    NANOARROW_DCHECK(allocator->private_data != nullptr);
    auto duck_allocator = static_cast<Allocator*>(allocator->private_data);
    duck_allocator->FreeData(ptr, old_size);
  };

  buffer->allocator.private_data = &duck_allocator;
}

static void CheckEncodableField(const ArrowSchema& field, const char* column) {
  if (field.dictionary) {
    throw NotImplementedException(
        "Arrow IPC output does not support ENUM values in column \"%s\", cast it to "
        "VARCHAR",
        column);
  }
  ArrowSchemaView view;
  ArrowError error{};
  THROW_NOT_OK(InternalException, &error, ArrowSchemaViewInit(&view, &field, &error));
  switch (view.type) {
    case NANOARROW_TYPE_STRING_VIEW:
    case NANOARROW_TYPE_BINARY_VIEW:
    case NANOARROW_TYPE_LIST_VIEW:
    case NANOARROW_TYPE_LARGE_LIST_VIEW:
      throw NotImplementedException(
          "Arrow IPC output does not support the Arrow view type \"%s\" in column "
          "\"%s\", reset arrow_output_version or the arrow view settings",
          field.format, column);
    default:
      break;
  }
  for (int64_t i = 0; i < field.n_children; i++) {
    CheckEncodableField(*field.children[i], column);
  }
}

nanoarrow::UniqueSchema CreateArrowIpcSchema(const vector<LogicalType>& types,
                                             const vector<Identifier>& names,
                                             ClientProperties& options) {
  nanoarrow::UniqueSchema schema;
  ArrowConverter::ToArrowSchema(schema.get(), types, IdentifiersToStrings(names),
                                options);
  for (int64_t i = 0; i < schema->n_children; i++) {
    CheckEncodableField(*schema->children[i], schema->children[i]->name);
  }
  return schema;
}

ColumnDataCollectionSerializer::ColumnDataCollectionSerializer(
    ClientProperties options, Allocator& allocator,
    ArrowIpcCompressionOptions compression, bool track_body_size)
    : options(std::move(options)),
      allocator(allocator),
      compression(compression),
      track_body_size(track_body_size) {}

void ColumnDataCollectionSerializer::Init(const ArrowSchema* schema,
                                          const vector<LogicalType>& logical_types) {
  header.reset();
  body.reset();
  encoder.reset();
  chunk_view.reset();

  InitArrowDuckBuffer(header.get(), allocator);
  InitArrowDuckBuffer(body.get(), allocator);
  NANOARROW_THROW_NOT_OK(ArrowIpcEncoderInit(encoder.get()));
  SetArrowIpcEncoderCompression(*encoder.get(), compression);
  THROW_NOT_OK(InternalException, &error,
               ArrowArrayViewInitFromSchema(chunk_view.get(), schema, &error));

  extension_types =
      ArrowTypeExtensionData::GetExtensionTypes(*options.client_context, logical_types);
}

void ColumnDataCollectionSerializer::SerializeSchema(const ArrowSchema* schema,
                                                     idx_t reserved_size) {
  header->size_bytes = 0;
  body->size_bytes = 0;
  THROW_NOT_OK(NotImplementedException, &error,
               ArrowIpcEncoderEncodeSchema(encoder.get(), schema, &error));
  NANOARROW_THROW_NOT_OK(
      ArrowIpcEncoderFinalizeBuffer(encoder.get(), true, header.get()));
  if (reserved_size) {
    if (reserved_size < static_cast<idx_t>(header->size_bytes)) {
      throw InternalException("Arrow IPC schema does not fit in its reserved message");
    }
    // Include padding in the message length to keep record batch offsets unchanged
    auto length = BSwapIfBE(NumericCast<int32_t>(reserved_size - 2 * sizeof(int32_t)));
    NANOARROW_THROW_NOT_OK(ArrowBufferAppendFill(
        header.get(), 0, NumericCast<int64_t>(reserved_size) - header->size_bytes));
    std::memcpy(header->data + sizeof(int32_t), &length, sizeof(length));
  }
}

void ColumnDataCollectionSerializer::SerializeFooter(
    nanoarrow::UniqueSchema schema, const vector<ArrowIpcFileBlock>& blocks) {
  header->size_bytes = 0;
  body->size_bytes = 0;
  nanoarrow::ipc::UniqueFooter footer;
  ArrowSchemaMove(schema.get(), &footer->schema);
  NANOARROW_THROW_NOT_OK(
      ArrowBufferAppend(&footer->record_batch_blocks, blocks.data(),
                        NumericCast<int64_t>(blocks.size() * sizeof(ArrowIpcFileBlock))));
  THROW_NOT_OK(InternalException, &error,
               ArrowIpcEncoderEncodeFooter(encoder.get(), footer.get(), &error));
  NANOARROW_THROW_NOT_OK(
      ArrowIpcEncoderFinalizeBuffer(encoder.get(), false, header.get()));
}

// Uncompressed body size, the buffers ArrowIpcEncoderCollectArray collects padded to 8
static int64_t PaddedBodySize(const ArrowArrayView& view) {
  int64_t size = 0;
  for (int64_t c = 0; c < view.n_children; c++) {
    const auto& child = *view.children[c];
    for (int64_t b = 0; b < child.array->n_buffers; b++) {
      size += AlignValue<int64_t>(child.buffer_views[b].size_bytes);
    }
    size += PaddedBodySize(child);
  }
  return size;
}

// A zero null count lets readers take every value as valid without a bitmap
static void DropUnusedValidity(ArrowArrayView& view) {
  for (int64_t c = 0; c < view.n_children; c++) {
    auto& child = *view.children[c];
    if (child.null_count == 0 &&
        child.layout.buffer_type[0] == NANOARROW_BUFFER_TYPE_VALIDITY) {
      child.buffer_views[0].size_bytes = 0;
    }
    DropUnusedValidity(child);
  }
}

idx_t ColumnDataCollectionSerializer::Serialize(ArrowAppender& appender) {
  ArrowArray finalized = appender.Finalize();
  nanoarrow::UniqueArray array(&finalized);
  header->size_bytes = 0;
  body->size_bytes = 0;

  THROW_NOT_OK(duckdb::InternalException, &error,
               ArrowArrayViewSetArray(chunk_view.get(), array.get(), &error));
  DropUnusedValidity(*chunk_view.get());
  if (track_body_size) {
    // Measured as written: uncompressed buffer sizes, the dropped bitmaps at size 0
    ArrowBatchStatsMeasure(chunk_view.get(), &batch_measure);
  }
  if (compression.type == NANOARROW_IPC_COMPRESSION_TYPE_NONE) {
    // One exact allocation, where growing buffer by buffer doubles and keeps the peaks
    NANOARROW_THROW_NOT_OK(
        ArrowBufferReserve(body.get(), PaddedBodySize(*chunk_view.get())));
  }
  THROW_NOT_OK(InternalException, &error,
               ArrowIpcEncoderEncodeSimpleRecordBatch(encoder.get(), chunk_view.get(),
                                                      body.get(), &error));
  NANOARROW_THROW_NOT_OK(
      ArrowIpcEncoderFinalizeBuffer(encoder.get(), true, header.get()));

  return 1;
}

void ColumnDataCollectionSerializer::Append(DataChunk& chunk, idx_t from, idx_t to,
                                            idx_t capacity) {
  if (!appender) {
    appender =
        make_uniq<ArrowAppender>(chunk.GetTypes(), capacity, options, extension_types);
  }
  appender->Append(chunk, from, to, chunk.size());
}

idx_t ColumnDataCollectionSerializer::Serialize() {
  if (!appender || appender->RowCount() == 0) {
    return 0;
  }
  auto batches = Serialize(*appender);
  appender.reset();
  return batches;
}

static bool HasOffsets(const LogicalType& type) {
  switch (type.InternalType()) {
    case PhysicalType::VARCHAR:
    case PhysicalType::LIST:
      return true;
    case PhysicalType::ARRAY:
      return HasOffsets(ArrayType::GetChildType(type));
    case PhysicalType::STRUCT:
      for (auto& child : StructType::GetChildTypes(type)) {
        if (HasOffsets(child.second)) {
          return true;
        }
      }
      return false;
    default:
      return false;
  }
}

// Walks rows [from, to) as ArrowAppender appends them, adding row i to usage[i - from]
static void AddOffsetUsage(const Vector& input, idx_t from, idx_t to, idx_t* usage) {
  const auto& type = input.GetType();
  if (!HasOffsets(type)) {
    return;
  }
  switch (type.InternalType()) {
    case PhysicalType::VARCHAR: {
      UnifiedVectorFormat format;
      input.ToUnifiedFormat(format);
      auto data = UnifiedVectorFormat::GetData<string_t>(format);
      for (idx_t i = from; i < to; i++) {
        auto source = format.sel->get_index(i);
        if (format.validity.RowIsValid(source)) {
          usage[i - from] += data[source].GetSize();
        }
      }
      break;
    }
    case PhysicalType::LIST: {
      UnifiedVectorFormat format;
      input.ToUnifiedFormat(format);
      auto entries = UnifiedVectorFormat::GetData<list_entry_t>(format);
      auto& child = ListVector::GetChild(input);
      const bool child_offsets = HasOffsets(child.GetType());
      vector<sel_t> child_indices;
      for (idx_t i = from; i < to; i++) {
        auto source = format.sel->get_index(i);
        if (!format.validity.RowIsValid(source)) {
          continue;
        }
        usage[i - from] += entries[source].length;
        for (idx_t k = 0; child_offsets && k < entries[source].length; k++) {
          child_indices.push_back(UnsafeNumericCast<sel_t>(entries[source].offset + k));
        }
      }
      if (child_indices.empty()) {
        break;
      }
      SelectionVector child_sel(child_indices.data(), child_indices.size());
      Vector child_copy(child.GetType());
      child_copy.Slice(child, child_sel, child_indices.size());
      vector<idx_t> child_usage(child_indices.size(), 0);
      AddOffsetUsage(child_copy, 0, child_indices.size(), child_usage.data());
      idx_t k = 0;
      for (idx_t i = from; i < to; i++) {
        auto source = format.sel->get_index(i);
        if (!format.validity.RowIsValid(source)) {
          continue;
        }
        for (const auto end = k + entries[source].length; k < end; k++) {
          usage[i - from] += child_usage[k];
        }
      }
      break;
    }
    case PhysicalType::ARRAY: {
      input.Flatten();
      const auto array_size = ArrayType::GetSize(type);
      vector<idx_t> child_usage((to - from) * array_size, 0);
      AddOffsetUsage(ArrayVector::GetChild(input), from * array_size, to * array_size,
                     child_usage.data());
      for (idx_t k = 0; k < child_usage.size(); k++) {
        usage[k / array_size] += child_usage[k];
      }
      break;
    }
    case PhysicalType::STRUCT:
      for (auto& child : StructVector::GetEntries(input)) {
        AddOffsetUsage(child, from, to, usage);
      }
      break;
    default:
      break;
  }
}

void GetOffsetUsage(DataChunk& chunk, vector<idx_t>& usage) {
  usage.assign(chunk.size(), 0);
  for (auto& column : chunk.data) {
    AddOffsetUsage(column, 0, chunk.size(), usage.data());
  }
}

namespace {
//! Keeps an encoded buffer alive while the async writer writes a slice of it
class ArrowWriteBuffer final : public AsyncWriteBuffer {
 public:
  ArrowWriteBuffer(shared_ptr<nanoarrow::UniqueBuffer> buffer_p, idx_t offset, idx_t size)
      : buffer(std::move(buffer_p)), offset(offset), size(size) {}

  data_ptr_t Ptr() override { return (*buffer)->data + offset; }
  idx_t Size() const override { return size; }

 private:
  shared_ptr<nanoarrow::UniqueBuffer> buffer;
  idx_t offset;
  idx_t size;
};

//! Slices sized like parquet pages keep the async writer draining several at once
constexpr idx_t kAsyncWriteSliceBytes = 4 * 1024 * 1024;

void WriteSlices(AsyncFileWriter& writer, nanoarrow::UniqueBuffer buffer) {
  const auto size = NumericCast<idx_t>(buffer->size_bytes);
  auto shared = make_shared_ptr<nanoarrow::UniqueBuffer>(std::move(buffer));
  for (idx_t offset = 0; offset < size; offset += kAsyncWriteSliceBytes) {
    writer.WriteData(make_uniq<ArrowWriteBuffer>(
        shared, offset, MinValue<idx_t>(kAsyncWriteSliceBytes, size - offset)));
  }
}
}  // namespace

ArrowIpcFileBlock ColumnDataCollectionSerializer::Flush(AsyncFileWriter& writer) {
  ArrowIpcFileBlock block{NumericCast<int64_t>(writer.GetTotalWritten()),
                          NumericCast<int32_t>(header->size_bytes), body->size_bytes};
  // The message registers as one batch, so backpressure applies once, as parquet does
  auto batch = writer.StartBatch();
  WriteSlices(writer, GetHeader());
  if (body->size_bytes > 0) {
    auto result_body = std::move(body);
    InitArrowDuckBuffer(body.get(), allocator);
    WriteSlices(writer, std::move(result_body));
  }
  batch.Finish();
  return block;
}

ArrowIpcFileBlock ColumnDataCollectionSerializer::Flush(BufferedFileWriter& writer) {
  ArrowIpcFileBlock block{NumericCast<int64_t>(writer.GetTotalWritten()),
                          NumericCast<int32_t>(header->size_bytes), body->size_bytes};
  writer.WriteData(header->data, header->size_bytes);
  writer.WriteData(body->data, body->size_bytes);
  return block;
}
nanoarrow::UniqueBuffer ColumnDataCollectionSerializer::GetHeader() {
  auto result_header = std::move(header);
  InitArrowDuckBuffer(header.get(), allocator);
  return result_header;
}
nanoarrow::UniqueBuffer ColumnDataCollectionSerializer::GetBody() {
  auto result_body = std::move(body);
  InitArrowDuckBuffer(body.get(), allocator);
  return result_body;
}
}  // namespace ext_nanoarrow
}  // namespace duckdb
