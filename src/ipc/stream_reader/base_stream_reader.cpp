#include "ipc/stream_reader/base_stream_reader.hpp"
#include <cinttypes>
#include <iostream>
#include <limits>
#include <sstream>

namespace ext_nanoarrow {

namespace {

//! Whether nanoarrow can size the buffers of a view without its int64 arithmetic wrapping
bool LengthFits(const ArrowArrayView& view) {
  // Validation multiplies the length by each buffer width and by the fixed list size
  constexpr int64_t kMax = std::numeric_limits<int64_t>::max() - 8;
  for (int i = 0; i < NANOARROW_MAX_FIXED_BUFFERS; i++) {
    const auto bits = view.layout.element_size_bits[i];
    if (bits > 0 && view.length > kMax / bits) {
      return false;
    }
  }
  const auto children = view.layout.child_size_elements;
  if (children > 0 && view.length > kMax / children) {
    return false;
  }
  for (int64_t i = 0; i < view.n_children; i++) {
    if (!LengthFits(*view.children[i])) {
      return false;
    }
  }
  return true;
}

}  // namespace

const ArrowSchema* IPCStreamReader::GetBaseSchema() {
  if (base_schema->release) {
    return base_schema.get();
  }

  ReadNextMessage({NANOARROW_IPC_MESSAGE_TYPE_SCHEMA}, /*end_of_stream_ok*/ false);
  DecodeSchema();
  return base_schema.get();
}

void IPCStreamReader::DecodeSchema() {
  // Decode the schema and retain its dictionary encoding information.
  nanoarrow::ipc::UniqueDictionaryEncodings dictionary_encodings;
  THROW_NOT_OK(IOException, &error,
               ArrowIpcDecoderDecodeSchemaWithDictionaries(
                   decoder.get(), base_schema.get(), dictionary_encodings.get(), &error));
  SetSchema(*dictionary_encodings.get());
}

void IPCStreamReader::SchemaFromFooter() {
  // Encodings find their fields by address, so the schema moves rather than copies
  ArrowSchemaMove(&decoder->footer->schema, base_schema.get());
  SetSchema(decoder->footer->dictionaries);
}

void IPCStreamReader::SetSchema(const ArrowIpcDictionaryEncodings& dictionary_encodings) {
  OnBaseSchema(*base_schema.get());
  if (decoder->feature_flags & NANOARROW_IPC_FEATURE_DICTIONARY_REPLACEMENT) {
    throw IOException("This stream uses unsupported feature DICTIONARY_REPLACEMENT");
  }

  THROW_NOT_OK(
      IOException, &error,
      ArrowIpcDictionariesInit(dictionaries->get(), &dictionary_encodings, &error));

  // Only the schema message carries this, later messages read back as uninitialized
  stream_endianness = decoder->endianness;

  // Set up the decoder to decode batches
  THROW_NOT_OK(IOException, &error,
               ArrowIpcDecoderSetEndianness(decoder.get(), decoder->endianness));
  THROW_NOT_OK(IOException, &error,
               ArrowIpcDecoderSetSchemaWithDictionaries(decoder.get(), base_schema.get(),
                                                        &dictionary_encodings, &error));
}

bool IPCStreamReader::HasProjection() const { return !projected_fields.empty(); }

bool IPCStreamReader::NeedsEndianSwap() const {
  // Mirrors nanoarrow, which swaps only for an explicit endianness that is not ours
  if (stream_endianness != NANOARROW_IPC_ENDIANNESS_LITTLE &&
      stream_endianness != NANOARROW_IPC_ENDIANNESS_BIG) {
    return false;
  }
  return stream_endianness != ArrowIpcSystemEndianness();
}

const ArrowSchema* IPCStreamReader::GetOutputSchema() {
  if (HasProjection()) {
    return projected_schema.get();
  } else {
    return GetBaseSchema();
  }
}

bool IPCStreamReader::GetNextBatch(ArrowArray* out) {
  const bool thread_safe_shared = ArrowSharedBufferIsThreadSafe();
  while (true) {
    ArrowIpcMessageType message_type =
        ReadNextMessage({NANOARROW_IPC_MESSAGE_TYPE_RECORD_BATCH,
                         NANOARROW_IPC_MESSAGE_TYPE_DICTIONARY_BATCH});
    if (message_type == NANOARROW_IPC_MESSAGE_TYPE_UNINITIALIZED) {
      out->release = nullptr;
      return false;
    }

    if (message_type == NANOARROW_IPC_MESSAGE_TYPE_RECORD_BATCH) {
      break;
    }

    struct ArrowBufferView body_view = AllocatedDataView(cur_ptr, cur_size);
    nanoarrow::UniqueBuffer body_shared = GetUniqueBuffer();
    if (thread_safe_shared) {
      nanoarrow::UniqueBuffer shared;
      NANOARROW_THROW_NOT_OK(ArrowSharedBufferInit(shared.get(), body_shared.get()));
      THROW_NOT_OK(IOException, &error,
                   ArrowIpcDecoderDecodeDictionaryFromShared(
                       decoder.get(), shared.get(), NANOARROW_VALIDATION_LEVEL_FULL,
                       dictionaries->get(), &error));
    } else {
      THROW_NOT_OK(IOException, &error,
                   ArrowIpcDecoderDecodeDictionary(decoder.get(), body_view,
                                                   NANOARROW_VALIDATION_LEVEL_FULL,
                                                   dictionaries->get(), &error));
    }
  }

  DecodeRecordBatch(*decoder.get(), error, cur_ptr, cur_size, GetUniqueBuffer(), out);
  return true;
}

void IPCStreamReader::DecodeRecordBatch(ArrowIpcDecoder& decoder, ArrowError& error,
                                        const_data_ptr_t body, int64_t body_size,
                                        nanoarrow::UniqueBuffer body_owner,
                                        ArrowArray* out) {
  const bool thread_safe_shared = ArrowSharedBufferIsThreadSafe();
  struct ArrowBufferView body_view = AllocatedDataView(body, body_size);
  {
    // A header can claim lengths that wrap the validation arithmetic, which would then
    // accept buffers that are too small
    // Only the projected fields are decoded, the others may not have their buffers
    // The lengths come from the header, so a compressed body is not decompressed for them
    CodecOverride uncompressed(decoder);
    const std::vector<int64_t> all_fields{-1};
    for (const auto field : HasProjection() ? projected_fields : all_fields) {
      ArrowArrayView* view = nullptr;
      THROW_NOT_OK(IOException, &error,
                   ArrowIpcDecoderDecodeArrayViewWithDictionaries(
                       &decoder, body_view, field, dictionaries->get(), &view, &error));
      if (!LengthFits(*view)) {
        throw IOException("Arrow IPC record batch length is too large");
      }
    }
  }
  nanoarrow::UniqueBuffer shared;
  NANOARROW_THROW_NOT_OK(ArrowSharedBufferInit(shared.get(), body_owner.get()));
  nanoarrow::UniqueArray array;
  if (HasProjection()) {
    NANOARROW_THROW_NOT_OK(ArrowArrayInitFromType(array.get(), NANOARROW_TYPE_STRUCT));
    NANOARROW_THROW_NOT_OK(
        ArrowArrayAllocateChildren(array.get(), GetOutputSchema()->n_children));

    if (thread_safe_shared) {
      for (int64_t i = 0; i < array->n_children; i++) {
        THROW_NOT_OK(IOException, &error,
                     ArrowIpcDecoderDecodeArrayFromSharedWithDictionaries(
                         &decoder, shared.get(), projected_fields[i], dictionaries->get(),
                         array->children[i], NANOARROW_VALIDATION_LEVEL_FULL, &error));
      }
    } else {
      for (int64_t i = 0; i < array->n_children; i++) {
        THROW_NOT_OK(IOException, &error,
                     ArrowIpcDecoderDecodeArrayWithDictionaries(
                         &decoder, body_view, projected_fields[i], dictionaries->get(),
                         array->children[i], NANOARROW_VALIDATION_LEVEL_FULL, &error));
      }
    }

    array->length = array->children[0]->length;
    array->null_count = 0;
  } else if (thread_safe_shared) {
    THROW_NOT_OK(IOException, &error,
                 ArrowIpcDecoderDecodeArrayFromSharedWithDictionaries(
                     &decoder, shared.get(), -1, dictionaries->get(), array.get(),
                     NANOARROW_VALIDATION_LEVEL_FULL, &error));
  } else {
    THROW_NOT_OK(IOException, &error,
                 ArrowIpcDecoderDecodeArrayWithDictionaries(
                     &decoder, body_view, -1, dictionaries->get(), array.get(),
                     NANOARROW_VALIDATION_LEVEL_FULL, &error));
  }

  ArrowArrayMove(array.get(), out);
}

bool IPCStreamReader::NextBatchLength(int64_t& length) {
  if (!CountsWithoutBodies()) {
    throw InternalException("NextBatchLength needs a row count only projection");
  }
  ArrowIpcMessageType message_type;
  do {
    // The counted column has no dictionaries, so dictionary batches are passed over
    message_type = ReadNextMessage({NANOARROW_IPC_MESSAGE_TYPE_RECORD_BATCH,
                                    NANOARROW_IPC_MESSAGE_TYPE_DICTIONARY_BATCH});
    if (message_type == NANOARROW_IPC_MESSAGE_TYPE_UNINITIALIZED) {
      return false;
    }
  } while (message_type != NANOARROW_IPC_MESSAGE_TYPE_RECORD_BATCH);

  // Only the view is decoded: its lengths and buffer sizes are what a count needs
  ArrowArrayView* view = nullptr;
  THROW_NOT_OK(IOException, &error,
               ArrowIpcDecoderDecodeArrayViewWithDictionaries(
                   decoder.get(), AllocatedDataView(cur_ptr, cur_size),
                   projected_fields[0], dictionaries->get(), &view, &error));
  if (!LengthFits(*view)) {
    throw IOException("Arrow IPC record batch length is too large");
  }
  // The buffer sizes bound the rows, so a header cannot claim more than the body holds
  THROW_NOT_OK(IOException, &error,
               ArrowArrayViewValidate(view, NANOARROW_VALIDATION_LEVEL_MINIMAL, &error));
  length = view->length;
  return true;
}

namespace {

//! Whether the field or one of its descendants is of a kind whose values are read through
//! another buffer than its own, so that an unread body does not give valid values
bool HasIndirection(const ArrowSchema& schema) {
  if (schema.dictionary) {
    return true;
  }
  ArrowSchemaView view;
  ArrowError view_error{};
  if (ArrowSchemaViewInit(&view, &schema, &view_error) != NANOARROW_OK ||
      view.type == NANOARROW_TYPE_DENSE_UNION ||
      view.type == NANOARROW_TYPE_SPARSE_UNION ||
      view.type == NANOARROW_TYPE_RUN_END_ENCODED) {
    return true;
  }
  for (int64_t i = 0; i < schema.n_children; i++) {
    if (HasIndirection(*schema.children[i])) {
      return true;
    }
  }
  return false;
}

bool HasDictionary(const ArrowSchema& schema) {
  if (schema.dictionary) {
    return true;
  }
  for (int64_t i = 0; i < schema.n_children; i++) {
    if (HasDictionary(*schema.children[i])) {
      return true;
    }
  }
  return false;
}

}  // namespace

void IPCStreamReader::SetRowCountOnly() {
  GetBaseSchema();
  // Any column gives the row count, so take one whose zeroed buffers decode as valid
  for (int64_t i = 0; i < base_schema->n_children; i++) {
    if (!HasIndirection(*base_schema->children[i])) {
      SetColumnProjection({static_cast<idx_t>(i)});
      count_without_bodies = true;
      return;
    }
  }
  SetColumnProjection({0});
}

bool IPCStreamReader::CanDeferBatches() {
  return SupportsDeferredBodies() && !CountsWithoutBodies() &&
         !HasDictionary(*GetBaseSchema());
}

bool IPCStreamReader::NextDeferredBatch(DeferredBatch& out) {
  deferred_target = &out;
  try {
    const auto message_type = ReadNextMessage({NANOARROW_IPC_MESSAGE_TYPE_RECORD_BATCH});
    deferred_target = nullptr;
    return message_type == NANOARROW_IPC_MESSAGE_TYPE_RECORD_BATCH;
  } catch (...) {
    deferred_target = nullptr;
    throw;
  }
}

void IPCStreamReader::InitBatchDecoder(BatchDecoder& out) {
  out.decoder = NewDuckDBArrowDecoder();
  THROW_NOT_OK(IOException, &out.error,
               ArrowIpcDecoderSetEndianness(out.decoder.get(), stream_endianness));
  THROW_NOT_OK(IOException, &out.error,
               ArrowIpcDecoderSetSchema(out.decoder.get(), GetBaseSchema(), &out.error));
}

void IPCStreamReader::DecodeDeferredBatch(BatchDecoder& local, const DeferredBatch& batch,
                                          ArrowArray* out) {
  auto& batch_decoder = *local.decoder.get();
  const auto header =
      AllocatedDataView(batch.header.data(), static_cast<int64_t>(batch.header.size()));
  if (DecodeHeaderBuffer(batch_decoder, local.aligned_header, local.error, header) ||
      batch_decoder.message_type != NANOARROW_IPC_MESSAGE_TYPE_RECORD_BATCH) {
    throw InternalException("A deferred Arrow IPC batch is not a record batch");
  }
  const_data_ptr_t body = nullptr;
  auto owner = ReadDeferredBody(batch_decoder, local.error, batch, body);
  DecodeRecordBatch(batch_decoder, local.error, body,
                    static_cast<int64_t>(batch.body_size), std::move(owner), out);
}

void IPCStreamReader::SetColumnProjection(const std::vector<idx_t>& column_indexes) {
  if (column_indexes.empty()) {
    throw InternalException("Can't request zero fields projected from IpcStreamReader");
  }

  // Ensure we have a file schema to work with
  GetBaseSchema();
  bool needs_dictionaries = false;

  nanoarrow::UniqueSchema schema;
  ArrowSchemaInit(schema.get());
  NANOARROW_THROW_NOT_OK(ArrowSchemaSetTypeStruct(
      schema.get(), static_cast<int64_t>(column_indexes.size())));

  // The decoder addresses a field by its index in a depth first walk of the schema
  std::vector<int64_t> flat_field_indexes;
  int64_t field_count = 0;
  for (int64_t i = 0; i < base_schema->n_children; i++) {
    flat_field_indexes.push_back(field_count);
    field_count += CountFields(base_schema->children[i]);
  }

  for (idx_t i = 0; i < column_indexes.size(); i++) {
    const auto col_idx = column_indexes[i];
    projected_fields.push_back(flat_field_indexes[col_idx]);
    projected_column_indexes.push_back(col_idx);
    if (HasDictionary(*base_schema->children[col_idx])) {
      needs_dictionaries = true;
    }
    NANOARROW_THROW_NOT_OK(
        ArrowSchemaDeepCopy(base_schema->children[col_idx], schema->children[i]));
  }
  projected_schema = std::move(schema);
  dictionaries_needed = needs_dictionaries;
}

idx_t IPCStreamReader::DecodeMetadata() {
  int32_t prefix_size;
  auto status = ArrowIpcDecoderPeekHeader(
      decoder.get(),
      AllocatedDataView(reinterpret_cast<const_data_ptr_t>(&message_prefix),
                        sizeof(message_prefix)),
      &prefix_size, &error);
  if (status != ENODATA) {
    THROW_NOT_OK(IOException, &error, status);
  }
  if (prefix_size != sizeof(message_prefix) ||
      decoder->header_size_bytes < static_cast<int64_t>(sizeof(message_prefix))) {
    throw IOException("Invalid Arrow IPC message prefix");
  }
  return decoder->header_size_bytes;
}

bool IPCStreamReader::DecodeHeaderBuffer(ArrowBufferView header) {
  if (DecodeHeaderBuffer(*decoder.get(), aligned_header, error, header)) {
    finished = true;
    return true;
  }
  return false;
}

bool IPCStreamReader::DecodeHeaderBuffer(ArrowIpcDecoder& decoder,
                                         std::vector<uint8_t>& aligned_header,
                                         ArrowError& error, ArrowBufferView header) {
  // FlatBuffer verification requires alignment, which sliced input buffers may lack.
  if (reinterpret_cast<uintptr_t>(header.data.data) % alignof(uint64_t) != 0) {
    if (aligned_header.size() < static_cast<size_t>(header.size_bytes)) {
      aligned_header.resize(static_cast<size_t>(header.size_bytes));
    }
    std::memcpy(aligned_header.data(), header.data.data, header.size_bytes);
    header.data.data = aligned_header.data();
  }
  auto status = ArrowIpcDecoderVerifyHeader(&decoder, header, &error);
  if (status == ENODATA) {
    return true;
  }
  THROW_NOT_OK(IOException, &error, status);
  if (decoder.body_size_bytes < 0) {
    throw IOException("Arrow IPC message body size must not be negative");
  }
  THROW_NOT_OK(IOException, &error,
               ArrowIpcDecoderDecodeHeader(&decoder, header, &error));
  return false;
}

ArrowIpcMessageType IPCStreamReader::DecodeMessage() {
  auto message_header_size = DecodeMetadata();
  if (DecodeHeader(message_header_size)) {
    return NANOARROW_IPC_MESSAGE_TYPE_UNINITIALIZED;
  }
  DecodeBody();
  return decoder->message_type;
}

ArrowIpcMessageType IPCStreamReader::ReadNextMessage(
    std::vector<ArrowIpcMessageType> expected_types, bool end_of_stream_ok) {
  ArrowIpcMessageType actual_type = ReadNextMessage();
  if (end_of_stream_ok && actual_type == NANOARROW_IPC_MESSAGE_TYPE_UNINITIALIZED) {
    return actual_type;
  }

  for (const auto expected_type : expected_types) {
    if (expected_type == actual_type) {
      return actual_type;
    }
  }

  std::stringstream expected_types_label;
  for (size_t i = 0; i < expected_types.size(); i++) {
    if (i > 0) {
      expected_types_label << " or ";
    }

    expected_types_label << MessageTypeString(expected_types[i]);
  }

  std::string actual_type_label;
  if (actual_type == NANOARROW_IPC_MESSAGE_TYPE_UNINITIALIZED) {
    actual_type_label = "end of stream";
  } else {
    actual_type_label = MessageTypeString(actual_type);
  }

  throw IOException(std::string("Expected ") + expected_types_label.str() +
                    " Arrow IPC message but got " + actual_type_label);
}

int64_t IPCStreamReader::CountFields(const ArrowSchema* schema) {
  int64_t n_fields = 1;
  for (int64_t i = 0; i < schema->n_children; i++) {
    n_fields += CountFields(schema->children[i]);
  }
  return n_fields;
}

ArrowBufferView IPCStreamReader::AllocatedDataView(const_data_ptr_t data, int64_t size) {
  ArrowBufferView view{};
  view.data.data = data;
  view.size_bytes = size;
  return view;
}

const char* IPCStreamReader::MessageTypeString(ArrowIpcMessageType message_type) {
  switch (message_type) {
    case NANOARROW_IPC_MESSAGE_TYPE_SCHEMA:
      return "Schema";
    case NANOARROW_IPC_MESSAGE_TYPE_RECORD_BATCH:
      return "RecordBatch";
    case NANOARROW_IPC_MESSAGE_TYPE_DICTIONARY_BATCH:
      return "DictionaryBatch";
    case NANOARROW_IPC_MESSAGE_TYPE_TENSOR:
      return "Tensor";
    case NANOARROW_IPC_MESSAGE_TYPE_SPARSE_TENSOR:
      return "SparseTensor";
    case NANOARROW_IPC_MESSAGE_TYPE_UNINITIALIZED:
      return "Uninitialized";
    default:
      return "";
  }
}

}  // namespace ext_nanoarrow
