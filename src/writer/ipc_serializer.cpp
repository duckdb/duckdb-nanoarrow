#include "writer/ipc_serializer.hpp"

namespace ext_nanoarrow {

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

void CheckEncodableSchema(const ArrowSchema& schema) {
  for (int64_t i = 0; i < schema.n_children; i++) {
    CheckEncodableField(*schema.children[i], schema.children[i]->name);
  }
}

IpcSerializer::IpcSerializer(ArrowIpcCompressionOptions compression,
                             CompressionContextPool* pool)
    : compression(compression), pool(pool) {}

void IpcSerializer::Init(const ArrowSchema* schema) {
  header.reset();
  body.reset();
  encoder.reset();
  chunk_view.reset();

  NANOARROW_THROW_NOT_OK(ArrowIpcEncoderInit(encoder.get()));
  SetArrowIpcEncoderCompression(*encoder.get(), compression, pool);
  THROW_NOT_OK(InternalException, &error,
               ArrowArrayViewInitFromSchema(chunk_view.get(), schema, &error));
}

void IpcSerializer::SerializeSchema(const ArrowSchema* schema, int64_t reserved_size) {
  header->size_bytes = 0;
  body->size_bytes = 0;
  THROW_NOT_OK(NotImplementedException, &error,
               ArrowIpcEncoderEncodeSchema(encoder.get(), schema, &error));
  NANOARROW_THROW_NOT_OK(
      ArrowIpcEncoderFinalizeBuffer(encoder.get(), true, header.get()));
  if (reserved_size) {
    if (reserved_size < header->size_bytes) {
      throw InternalException("Arrow IPC schema does not fit in its reserved message");
    }
    // Include padding in the message length to keep record batch offsets unchanged
    int32_t length = static_cast<int32_t>(reserved_size - 2 * sizeof(int32_t));
    NANOARROW_THROW_NOT_OK(
        ArrowBufferAppendFill(header.get(), 0, reserved_size - header->size_bytes));
    std::memcpy(header->data + sizeof(int32_t), &length, sizeof(length));
  }
}

void IpcSerializer::SerializeFooter(nanoarrow::UniqueSchema schema,
                                    const std::vector<ArrowIpcFileBlock>& blocks) {
  header->size_bytes = 0;
  body->size_bytes = 0;
  nanoarrow::ipc::UniqueFooter footer;
  ArrowSchemaMove(schema.get(), &footer->schema);
  NANOARROW_THROW_NOT_OK(
      ArrowBufferAppend(&footer->record_batch_blocks, blocks.data(),
                        static_cast<int64_t>(blocks.size() * sizeof(ArrowIpcFileBlock))));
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
      size += AlignTo8(child.buffer_views[b].size_bytes);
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

void IpcSerializer::Serialize(ArrowArray* finalized) {
  nanoarrow::UniqueArray array(finalized);
  header->size_bytes = 0;
  body->size_bytes = 0;

  THROW_NOT_OK(InternalException, &error,
               ArrowArrayViewSetArray(chunk_view.get(), array.get(), &error));
  DropUnusedValidity(*chunk_view.get());
  // Measured as written: uncompressed buffer sizes, the dropped bitmaps at size 0
  ArrowBatchStatsMeasure(chunk_view.get(), &batch_measure);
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
}

nanoarrow::UniqueBuffer IpcSerializer::GetHeader() {
  auto result_header = std::move(header);
  return result_header;
}

nanoarrow::UniqueBuffer IpcSerializer::GetBody() {
  auto result_body = std::move(body);
  return result_body;
}

void IpcSerializer::SetBody(nanoarrow::UniqueBuffer buffer) { body = std::move(buffer); }

}  // namespace ext_nanoarrow
