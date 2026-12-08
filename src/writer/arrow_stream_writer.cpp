#include "writer/arrow_stream_writer.hpp"

#include <limits>

#include "ipc/file_format.hpp"

namespace ext_nanoarrow {

namespace {

constexpr char kTotalCompressedSize[] = "total_compressed_size";
constexpr char kTotalUncompressedSize[] = "total_uncompressed_size";
constexpr char kTypeKey[] = ":type";
constexpr char kTypeDetailsKey[] = ":type_details";
constexpr char kTypePrecisionKey[] = ":type_precision";
constexpr char kTypeScaleKey[] = ":type_scale";

//! The child types in the order Arrow lays out the children of the field
std::vector<LogicalType> GetTypeChildren(const LogicalType& type) {
  std::vector<LogicalType> children;
  switch (type.GetTypeId()) {
    case LogicalTypeId::LIST:
      children.push_back(type.GetListChildType());
      break;
    case LogicalTypeId::ARRAY:
      children.push_back(type.GetArrayChildType());
      break;
    case LogicalTypeId::STRUCT:
    case LogicalTypeId::TUPLE:
      for (idx_t i = 0; i < type.GetStructChildCount(); i++) {
        children.push_back(type.GetStructChildType(i));
      }
      break;
    case LogicalTypeId::MAP:
      children.push_back(type.GetMapKeyType());
      children.push_back(type.GetMapValueType());
      break;
    case LogicalTypeId::UNION:
      for (idx_t i = 0; i < type.GetUnionMemberCount(); i++) {
        children.push_back(type.GetUnionMemberType(i));
      }
      break;
    default:
      break;
  }
  return children;
}

//! Adds <namespace>:type and <namespace>:type_details to the field, and recurses so
//! every nested list, array, struct, map and union child is described as well
void AddTypeMetadata(ArrowSchema* schema, const LogicalType& type,
                     const std::string& type_metadata_namespace) {
  std::vector<std::pair<std::string, std::string>> metadata;
  metadata.emplace_back(type_metadata_namespace + kTypeKey, std::string(type.GetName()));
  metadata.emplace_back(type_metadata_namespace + kTypeDetailsKey, type.ToText());
  if (type.GetTypeId() == LogicalTypeId::DECIMAL) {
    metadata.emplace_back(type_metadata_namespace + kTypePrecisionKey,
                          std::to_string(type.GetDecimalWidth()));
    metadata.emplace_back(type_metadata_namespace + kTypeScaleKey,
                          std::to_string(type.GetDecimalScale()));
  }
  ArrowStreamWriter::SetSchemaMetadata(schema, metadata);
  // Arrow keeps map keys and values under an entries struct, which has no DuckDB type
  ArrowSchema* parent = schema;
  if (type.GetTypeId() == LogicalTypeId::MAP) {
    if (schema->n_children != 1) {
      throw InternalException("Arrow map for %s has no entries struct",
                              type.ToText().c_str());
    }
    parent = schema->children[0];
  }
  const auto children = GetTypeChildren(type);
  if (static_cast<idx_t>(parent->n_children) != children.size()) {
    throw InternalException("Arrow children do not match the children of %s",
                            type.ToText().c_str());
  }
  for (idx_t child_index = 0; child_index < children.size(); child_index++) {
    AddTypeMetadata(parent->children[child_index], children[child_index],
                    type_metadata_namespace);
  }
}

}  // namespace

void ArrowStreamWriter::SetSchemaMetadata(
    ArrowSchema* schema,
    const std::vector<std::pair<std::string, std::string>>& metadata) {
  nanoarrow::UniqueBuffer packed;
  NANOARROW_THROW_NOT_OK(ArrowMetadataBuilderInit(packed.get(), schema->metadata));
  for (const auto& item : metadata) {
    ArrowStringView key{item.first.data(), static_cast<int64_t>(item.first.size())};
    ArrowStringView value{item.second.data(), static_cast<int64_t>(item.second.size())};
    NANOARROW_THROW_NOT_OK(ArrowMetadataBuilderSet(packed.get(), key, value));
  }
  NANOARROW_THROW_NOT_OK(
      ArrowSchemaSetMetadata(schema, reinterpret_cast<char*>(packed->data)));
}

ArrowStreamWriter::ArrowStreamWriter(FileHandle handle_p,
                                     nanoarrow::UniqueSchema schema_p,
                                     ArrowIpcCompressionOptions compression_p,
                                     bool file_format_p, bool size_metadata_p)
    : handle(std::move(handle_p)),
      schema(std::move(schema_p)),
      compression(compression_p),
      file_format(file_format_p),
      size_metadata(size_metadata_p) {
  if (size_metadata) {
    // Reserve space for the longest totals before writing any record batches
    const auto max_size = std::to_string(std::numeric_limits<int64_t>::max());
    SetSchemaMetadata(schema.get(), {{kTotalCompressedSize, max_size},
                                     {kTotalUncompressedSize, max_size}});
  }
  ArrowError error{};
  THROW_NOT_OK(InternalException, &error,
               ArrowBatchStatsInit(&batch_stats, schema.get(), file_format, &error));
  if (file_format) {
    WriteBytes(kArrowIPCFileMagic, kArrowIPCFileHeaderSize);
  }
}

void ArrowStreamWriter::WriteBytes(const void* data, idx_t size) {
  const auto* bytes = static_cast<const uint8_t*>(data);
  idx_t done = 0;
  while (done < size) {
    const auto written = handle.Write(bytes + done, size - done);
    if (written == 0) {
      throw IOException("Failed to write the Arrow IPC output");
    }
    done += written;
  }
  total_written += size;
}

ArrowIpcFileBlock ArrowStreamWriter::WriteMessage(const nanoarrow::UniqueBuffer& header,
                                                  const nanoarrow::UniqueBuffer& body) {
  ArrowIpcFileBlock block{static_cast<int64_t>(total_written),
                          static_cast<int32_t>(header->size_bytes), body->size_bytes};
  WriteBytes(header->data, static_cast<idx_t>(header->size_bytes));
  if (body->size_bytes > 0) {
    WriteBytes(body->data, static_cast<idx_t>(body->size_bytes));
  }
  return block;
}

void ArrowStreamWriter::WriteSchema() {
  IpcSerializer serializer(compression);
  serializer.Init(schema.get());
  serializer.SerializeSchema(schema.get());
  schema_message_size = static_cast<idx_t>(
      WriteMessage(serializer.GetHeader(), serializer.GetBody()).metadata_length);
}

void ArrowStreamWriter::Flush(const IpcMessage& message) {
  std::lock_guard<std::mutex> guard(lock);
  auto block = WriteMessage(message.header, message.body);
  if (file_format) {
    blocks.push_back(block);
  }
  ArrowBatchStatsAdd(&batch_stats, &message.measure, block.metadata_length,
                     block.body_length,
                     compression.type != NANOARROW_IPC_COMPRESSION_TYPE_NONE);
  ++row_group_count;
}

nanoarrow::UniqueBuffer ArrowStreamWriter::TakeBodyBuffer() {
  std::lock_guard<std::mutex> guard(buffer_lock);
  if (body_buffers.empty()) {
    return nanoarrow::UniqueBuffer();
  }
  auto buffer = std::move(body_buffers.back());
  body_buffers.pop_back();
  return buffer;
}

void ArrowStreamWriter::ReturnBodyBuffer(nanoarrow::UniqueBuffer buffer) {
  // The batches in flight bound how many bodies are alive at once
  constexpr idx_t kMaxPooledBodies = 16;
  std::lock_guard<std::mutex> guard(buffer_lock);
  if (body_buffers.size() < kMaxPooledBodies) {
    buffer->size_bytes = 0;
    body_buffers.push_back(std::move(buffer));
  }
}

void ArrowStreamWriter::Finalize() {
  uint8_t end_of_stream[] = {0xFF, 0xFF, 0xFF, 0xFF, 0x00, 0x00, 0x00, 0x00};
  std::lock_guard<std::mutex> guard(lock);
  WriteBytes(end_of_stream, sizeof(end_of_stream));
  if (file_format) {
    IpcSerializer serializer(compression);
    serializer.Init(schema.get());
    nanoarrow::UniqueSchema footer_schema;
    NANOARROW_THROW_NOT_OK(ArrowSchemaDeepCopy(schema.get(), footer_schema.get()));
    if (size_metadata) {
      SetSchemaMetadata(
          footer_schema.get(),
          {{kTotalCompressedSize, std::to_string(batch_stats.total_compressed_size)},
           {kTotalUncompressedSize,
            std::to_string(batch_stats.total_uncompressed_size)}});
      // Update the opening schema to match the footer without changing its reserved size
      serializer.SerializeSchema(footer_schema.get(),
                                 static_cast<int64_t>(schema_message_size));
      auto opening_schema = serializer.GetHeader();
      // Pipes and character devices take the bytes but cannot be patched
      idx_t on_disk_size = 0;
      try {
        on_disk_size = handle.Size();
      } catch (std::exception&) {
        on_disk_size = std::numeric_limits<idx_t>::max();
      }
      if (on_disk_size != total_written) {
        throw IOException(
            "SIZE_METADATA requires a seekable local output to update the schema");
      }
      handle.WriteAt(opening_schema->data, static_cast<idx_t>(opening_schema->size_bytes),
                     kArrowIPCFileHeaderSize);
    }
    serializer.SerializeFooter(std::move(footer_schema), blocks);
    auto footer = serializer.GetHeader();
    footer_size = static_cast<idx_t>(footer->size_bytes);
    const auto footer_length = static_cast<int32_t>(footer->size_bytes);
    WriteBytes(footer->data, footer_size);
    WriteBytes(&footer_length, sizeof(footer_length));
    WriteBytes(kArrowIPCFileMagic, kArrowIPCFileMagicSize);
  }
  handle.Close();
}

void ArrowStreamWriter::SetTypeMetadata(ArrowSchema& schema,
                                        const std::vector<LogicalType>& types,
                                        const std::string& type_metadata_namespace) {
  if (static_cast<idx_t>(schema.n_children) != types.size()) {
    throw InternalException("Arrow schema does not match the written columns");
  }
  for (idx_t column_index = 0; column_index < types.size(); column_index++) {
    AddTypeMetadata(schema.children[column_index], types[column_index],
                    type_metadata_namespace);
  }
}

bool ArrowStreamWriter::IsSizeMetadataKey(const std::string& key) {
  return key == kTotalCompressedSize || key == kTotalUncompressedSize;
}

bool ArrowStreamWriter::IsTypeMetadataKey(const std::string& key,
                                          const std::string& type_metadata_namespace) {
  for (const auto suffix :
       {kTypeKey, kTypeDetailsKey, kTypePrecisionKey, kTypeScaleKey}) {
    if (key == type_metadata_namespace + suffix) {
      return true;
    }
  }
  return false;
}

}  // namespace ext_nanoarrow
