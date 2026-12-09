#include "write_arrow_stream.hpp"

#include <algorithm>

#include "ipc/stream_reader/ipc_file_stream_reader.hpp"
#include "table_function/ipc_scan_common.hpp"
#include "writer/arrow_stream_writer.hpp"

namespace ext_nanoarrow {

namespace {

constexpr idx_t kDefaultRowGroupSize = 122880;

struct CopyToBindData {
  std::vector<std::string> names;
  std::vector<LogicalType> types;
  nanoarrow::UniqueSchema schema;
  ArrowIpcCompressionOptions compression;
  bool file_format = true;
  bool size_metadata = false;
  idx_t row_group_size = kDefaultRowGroupSize;
};

struct CopyToInitData {
  std::unique_ptr<ArrowStreamWriter> writer;
};

struct CopyToBatchData {
  std::vector<IpcMessage> messages;
};

//! Reads the entries of a STRUCT option value as key/value pairs
std::vector<std::pair<std::string, std::string>> ReadMetadataPairs(
    const Value& kv_struct, const std::string& what) {
  if (kv_struct.IsNull() ||
      kv_struct.GetLogicalType().GetTypeId() != LogicalTypeId::STRUCT) {
    throw BinderException("Expected %s to be a STRUCT", what.c_str());
  }
  auto type = kv_struct.GetLogicalType();
  std::vector<std::pair<std::string, std::string>> result;
  for (idx_t i = 0; i < kv_struct.GetChildCount(); i++) {
    auto value = kv_struct.GetChild(i);
    const auto key = type.GetStructChildName(i);
    if (value.IsNull()) {
      throw BinderException("Metadata value for key \"%s\" must not be NULL",
                            key.c_str());
    }
    std::string bytes;
    if (value.GetLogicalType().GetTypeId() == LogicalTypeId::BLOB) {
      bytes = std::string(value.Get<blob_t>().view());
    } else {
      bytes = value.ToText();
    }
    if (!IsValidUtf8(bytes)) {
      throw BinderException("Metadata value for key \"%s\" is not valid UTF-8",
                            key.c_str());
    }
    if (bytes.find('\0') != std::string::npos) {
      throw BinderException("Metadata value for key \"%s\" must not contain NUL bytes",
                            key.c_str());
    }
    result.emplace_back(key, std::move(bytes));
  }
  return result;
}

//! Reads a STRUCT of column name to STRUCT of key/value pairs
std::vector<ArrowFieldMetadata> ReadFieldMetadata(const Value& columns,
                                                  const std::vector<std::string>& names) {
  if (columns.IsNull() || columns.GetLogicalType().GetTypeId() != LogicalTypeId::STRUCT) {
    throw BinderException("Expected field_metadata argument to be a STRUCT");
  }
  auto type = columns.GetLogicalType();
  std::vector<ArrowFieldMetadata> result;
  for (idx_t i = 0; i < columns.GetChildCount(); i++) {
    const auto column = type.GetStructChildName(i);
    idx_t column_index = 0;
    while (column_index < names.size() &&
           !CIEquals(names[column_index], column.c_str())) {
      column_index++;
    }
    if (column_index == names.size()) {
      throw BinderException(
          "Column \"%s\" in field_metadata is not among the written columns",
          column.c_str());
    }
    auto what = Format("field_metadata entry for column \"%s\"", column.c_str());
    result.push_back({column_index, ReadMetadataPairs(columns.GetChild(i), what)});
  }
  return result;
}

void CopyToBind(CopyFunction::CopyToBindInput& input) {
  auto bind = std::make_unique<CopyToBindData>();
  bind->file_format = input.GetUserData<bool>();
  std::vector<std::pair<std::string, std::string>> kv_metadata;
  std::vector<ArrowFieldMetadata> field_metadata;
  std::string type_metadata_namespace;
  for (idx_t i = 0; i < input.GetColumnCount(); i++) {
    bind->names.push_back(input.GetColumnName(i));
    bind->types.push_back(input.GetColumnType(i));
  }

  for (idx_t i = 0; i < input.GetOptionCount(); i++) {
    const auto name = Lower(input.GetOptionName(i));
    auto value = input.GetOptionValue(i);
    // A parenthesized list is a tuple, and every option takes one value
    if (value.GetLogicalType().GetTypeId() == LogicalTypeId::TUPLE) {
      const auto count = value.GetChildCount();
      if (name == "size_metadata" && count > 1) {
        throw BinderException("SIZE_METADATA accepts at most one argument");
      }
      if (count != 1 && name != "size_metadata") {
        throw BinderException("%s requires exactly one argument", Upper(name).c_str());
      }
      if (count == 1) {
        value = value.GetChild(0);
      }
    }
    if (bind->compression.TrySetOption(name, value)) {
      continue;
    }
    if (name == "size_metadata") {
      bind->size_metadata = value.GetLogicalType().GetTypeId() == LogicalTypeId::BOOLEAN
                                ? value.Get<bool>()
                                : value
                                      .Cast(input.GetContext().GetFactory(),
                                            input.GetContext().GetFactory().CreateType(
                                                LogicalTypeId::BOOLEAN))
                                      .Get<bool>();
    } else if (name == "chunk_size") {
      bind->row_group_size = value.Get<uint64_t>();
    } else if (name == "kv_metadata") {
      kv_metadata = ReadMetadataPairs(value, "kv_metadata argument");
    } else if (name == "field_metadata") {
      field_metadata = ReadFieldMetadata(value, bind->names);
    } else if (name == "type_metadata_namespace") {
      if (value.IsNull()) {
        throw BinderException("TYPE_METADATA_NAMESPACE must not be NULL");
      }
      type_metadata_namespace = value.ToText();
      if (type_metadata_namespace.empty()) {
        throw BinderException("TYPE_METADATA_NAMESPACE must not be empty");
      }
      // The Arrow format reserves the ARROW namespace of custom_metadata keys
      if (type_metadata_namespace == "ARROW" ||
          type_metadata_namespace.compare(0, 6, "ARROW:") == 0) {
        throw BinderException(
            "TYPE_METADATA_NAMESPACE \"%s\" is in the ARROW namespace, which the Arrow "
            "format reserves",
            type_metadata_namespace.c_str());
      }
    } else {
      throw BinderException("Unknown option \"%s\" for the Arrow IPC copy function",
                            name.c_str());
    }
  }
  bind->compression.Validate();
  if (bind->size_metadata) {
    if (!bind->file_format) {
      throw BinderException(
          "SIZE_METADATA requires the Arrow IPC file format, use FORMAT ARROW or the "
          ".arrow extension");
    }
    if (input.GetContext().GetFileSystem().IsRemote(input.GetFilePath())) {
      throw BinderException(
          "SIZE_METADATA requires a seekable local output to update the schema");
    }
    for (const auto& item : kv_metadata) {
      if (ArrowStreamWriter::IsSizeMetadataKey(item.first)) {
        throw BinderException("KV_METADATA key \"%s\" is written by SIZE_METADATA",
                              item.first.c_str());
      }
    }
  }
  if (!type_metadata_namespace.empty()) {
    for (const auto& field : field_metadata) {
      for (const auto& item : field.metadata) {
        if (ArrowStreamWriter::IsTypeMetadataKey(item.first, type_metadata_namespace)) {
          throw BinderException(
              "FIELD_METADATA key \"%s\" is reserved by TYPE_METADATA_NAMESPACE",
              item.first.c_str());
        }
      }
    }
  }

  // The exporter owns the metadata of the schema it exports, so copy into a nanoarrow
  // owned schema before adding to it
  nanoarrow::UniqueSchema exported;
  ArrowExporter exporter(input.GetContext(), bind->types, bind->names);
  exporter.GetSchema(*exported.get());
  CheckEncodableSchema(*exported.get());
  NANOARROW_THROW_NOT_OK(ArrowSchemaDeepCopy(exported.get(), bind->schema.get()));
  if (!kv_metadata.empty()) {
    ArrowStreamWriter::SetSchemaMetadata(bind->schema.get(), kv_metadata);
  }
  for (const auto& field : field_metadata) {
    ArrowStreamWriter::SetSchemaMetadata(bind->schema->children[field.column_index],
                                         field.metadata);
  }
  if (!type_metadata_namespace.empty()) {
    ArrowStreamWriter::SetTypeMetadata(*bind->schema.get(), bind->types,
                                       type_metadata_namespace);
  }
  input.SetBindData<CopyToBindData>(std::move(*bind));
}

void CopyToBatchSize(CopyFunction::CopyToBatchSizeInput& input) {
  input.SetTarget(input.GetBindData<CopyToBindData>().row_group_size);
}

void CopyToInit(CopyFunction::CopyToInitInput& input) {
  auto& bind = input.GetBindData<CopyToBindData>();
  auto fs = input.GetContext().GetFileSystem();
  auto handle =
      fs.OpenFile(input.GetFilePath(), {FileFlags::WRITE, FileFlags::FILE_CREATE_NEW});
  nanoarrow::UniqueSchema schema;
  NANOARROW_THROW_NOT_OK(ArrowSchemaDeepCopy(bind.schema.get(), schema.get()));
  CopyToInitData init;
  init.writer = std::make_unique<ArrowStreamWriter>(std::move(handle), std::move(schema),
                                                    bind.compression, bind.file_format,
                                                    bind.size_metadata);
  init.writer->WriteSchema();
  input.SetInitData<CopyToInitData>(std::move(init));
}

//! Batches are prepared on several threads, and only read the shared schema
void CopyToBatch(CopyFunction::CopyToBatchInput& input) {
  auto& bind = input.GetBindData<CopyToBindData>();
  auto collection = input.TakeBatch();
  CopyToBatchData batch;
  if (collection.GetRowCount() == 0) {
    input.SetBatchData<CopyToBatchData>(std::move(batch));
    return;
  }

  // A batch is one record batch, however many chunks it holds
  ArrowExporter exporter(input.GetContext(), bind.types, bind.names,
                         collection.GetRowCount());
  auto shared = collection.CreateSharedScanState();
  auto worker = collection.CreateWorkerScanState();
  auto& factory = input.GetContext().GetFactory();
  DataChunk chunk(factory, bind.types);
  while (collection.Scan(shared, worker, chunk)) {
    exporter.Append(chunk);
  }
  exporter.Flush();

  auto& writer = *input.GetInitData<CopyToInitData>().writer;
  IpcSerializer serializer(bind.compression, &writer.CompressionContexts());
  serializer.Init(bind.schema.get());
  while (true) {
    nanoarrow::UniqueArray array;
    if (!exporter.NextArray(*array.get())) {
      break;
    }
    serializer.SetBody(writer.TakeBodyBuffer());
    serializer.Serialize(array.get());
    array->release = nullptr;
    batch.messages.push_back(IpcMessage{serializer.GetHeader(), serializer.GetBody(),
                                        serializer.BatchMeasure()});
  }
  input.SetBatchData<CopyToBatchData>(std::move(batch));
}

void CopyToFlush(CopyFunction::CopyToFlushInput& input) {
  auto& init = input.GetInitData<CopyToInitData>();
  auto& batch = input.GetBatchData<CopyToBatchData>();
  for (auto& message : batch.messages) {
    init.writer->Flush(message);
    init.writer->ReturnBodyBuffer(std::move(message.body));
  }
}

void CopyToFinalize(CopyFunction::CopyToFinalizeInput& input) {
  input.GetInitData<CopyToInitData>().writer->Finalize();
}

void CopyToStatistics(CopyFunction::CopyToStatisticsInput& input) {
  const auto& writer = *input.GetInitData<CopyToInitData>().writer;
  const auto& stats = writer.BatchStats();
  input.SetRowCount(static_cast<idx_t>(stats.row_count));
  input.SetFileSize(writer.FileSize());
  if (writer.HasFooter()) {
    input.SetFooterSize(writer.FooterSize());
  }
  input.SetExtraInfo("record_batch_count", static_cast<idx_t>(stats.record_batch_count));
  input.SetExtraInfo("total_compressed_size",
                     static_cast<idx_t>(stats.total_compressed_size));
  input.SetExtraInfo("total_uncompressed_size",
                     static_cast<idx_t>(stats.total_uncompressed_size));
  input.SetExtraInfo("peak_read_memory_bytes",
                     static_cast<idx_t>(ArrowBatchStatsPeakReadMemoryBytes(&stats)));
  input.SetExtraInfo("schema_size_bytes", writer.SchemaMessageSize());
}

void CopyToFileSize(CopyFunction::CopyToFileSizeInput& input) {
  const auto& writer = *input.GetInitData<CopyToInitData>().writer;
  input.SetFileSize(writer.RowGroupCount() == 0 ? 0 : writer.FileSize());
}

// ---------------------------------------------------------------------------
// COPY FROM
// ---------------------------------------------------------------------------

struct CopyFromBindData {
  std::vector<std::string> paths;
  std::vector<LogicalType> expected;
};

//! The files are read one after the other, and the threads take turns decoding batches
struct CopyFromGlobalState {
  explicit CopyFromGlobalState(const std::vector<std::string>& paths_p)
      : paths(paths_p) {}

  //! Reads the next batch of the current file, moving on to the next file at its end
  bool NextBatch(Context& context, ArrowArray* out, const ArrowSchema** schema) {
    std::lock_guard<std::mutex> guard(lock);
    while (true) {
      if (!reader) {
        if (next_path >= paths.size()) {
          return false;
        }
        auto fs = context.GetFileSystem();
        const auto& path = paths[next_path++];
        reader = std::make_unique<IPCFileStreamReader>(
            fs.OpenFile(path, {FileFlags::READ}), path);
      }
      if (schema) {
        *schema = reader->GetOutputSchema();
      }
      try {
        if (reader->GetNextBatch(out)) {
          return true;
        }
      } catch (...) {
        reader->Abort();
        throw;
      }
      reader.reset();
    }
  }

  std::mutex lock;
  std::vector<std::string> paths;
  idx_t next_path = 0;
  std::unique_ptr<IPCFileStreamReader> reader;
};

struct CopyFromLocalState {
  nanoarrow::UniqueSchema schema;
  std::unique_ptr<ArrowImporter> importer;
  bool pending = false;
  std::unique_ptr<DataChunk> current;
};

std::unique_ptr<IPCFileStreamReader> OpenForCopy(Context& context,
                                                 const std::string& path) {
  auto fs = context.GetFileSystem();
  return std::make_unique<IPCFileStreamReader>(fs.OpenFile(path, {FileFlags::READ}),
                                               path);
}

bool IsGlob(const std::string& path) {
  return path.find_first_of("*?[") != std::string::npos;
}

void CopyFromBind(CopyFunction::CopyFromBindInput& input) {
  CopyFromBindData bind;
  for (idx_t i = 0; i < input.GetOptionCount(); i++) {
    throw BinderException("Unsupported option for COPY FROM: %s",
                          input.GetOptionName(i).c_str());
  }
  for (idx_t i = 0; i < input.GetColumnCount(); i++) {
    bind.expected.push_back(input.GetColumnType(i));
  }
  const auto path = input.GetFilePath();
  if (IsGlob(path)) {
    bind.paths = input.GetContext().GetFileSystem().Glob(path);
    std::sort(bind.paths.begin(), bind.paths.end());
    if (bind.paths.empty()) {
      throw IOException("No files found that match the pattern \"%s\"", path.c_str());
    }
  } else {
    bind.paths.push_back(path);
  }
  // The first file decides the columns, the others are checked as they are read
  auto reader = OpenForCopy(input.GetContext(), bind.paths[0]);
  nanoarrow::UniqueSchema schema;
  NANOARROW_THROW_NOT_OK(ArrowSchemaDeepCopy(reader->GetOutputSchema(), schema.get()));
  ArrowImporter importer(input.GetContext(), *schema.get());
  if (importer.GetSchema().GetFieldCount() != bind.expected.size()) {
    throw BinderException(
        "Arrow IPC file \"%s\" has %llu columns, but the table expects %llu",
        bind.paths[0].c_str(),
        static_cast<unsigned long long>(importer.GetSchema().GetFieldCount()),
        static_cast<unsigned long long>(bind.expected.size()));
  }
  input.SetBindData<CopyFromBindData>(std::move(bind));
}

void CopyFromInitGlobal(CopyFunction::CopyFromInitGlobalInput& input) {
  auto& bind = input.GetBindData<CopyFromBindData>();
  input.SetGlobalState<CopyFromGlobalState>(bind.paths);
}

void CopyFromInitLocal(CopyFunction::CopyFromInitLocalInput& input) {
  input.SetLocalState<CopyFromLocalState>();
}

void CopyFromExec(CopyFunction::CopyFromExecInput& input) {
  auto& bind = input.GetBindData<CopyFromBindData>();
  auto& global = input.GetGlobalState<CopyFromGlobalState>();
  auto& local = input.GetLocalState<CopyFromLocalState>();
  auto output = input.GetOutputChunk();
  auto& factory = input.GetContext().GetFactory();

  while (true) {
    if (local.pending) {
      auto chunk = local.importer->NextChunk();
      if (chunk) {
        const auto rows = chunk.GetRowCount();
        for (idx_t col = 0; col < chunk.GetVectorCount(); col++) {
          auto source = chunk.GetVector(col);
          auto target = output.GetVector(col);
          if (bind.expected[col] == source.GetLogicalType()) {
            target.Reference(source);
          } else {
            source.Cast(factory, target);
          }
        }
        output.GetVector(0).SetSize(rows);
        local.current = std::make_unique<DataChunk>(std::move(chunk));
        return;
      }
      local.pending = false;
    }

    nanoarrow::UniqueArray array;
    const ArrowSchema* schema = nullptr;
    if (!global.NextBatch(input.GetContext(), array.get(), &schema)) {
      return;
    }
    if (!local.importer) {
      NANOARROW_THROW_NOT_OK(ArrowSchemaDeepCopy(schema, local.schema.get()));
      local.importer = std::make_unique<ArrowImporter>(
          input.GetContext(), *local.schema.get(), output.GetCapacity());
    }
    local.importer->Append(*array.get(), true, true);
    array->release = nullptr;
    local.pending = true;
  }
}

void RegisterCopy(Extension& extension, Factory& factory, const char* name,
                  bool file_format) {
  auto function = CopyFunction::Create(factory);
  function.SetName(name);
  function.SetFileExtension(name);
  function.SetUserData<bool>(file_format);
  function.SetCopyToBindCallback(CopyToBind)
      .SetCopyToBatchSizeCallback(CopyToBatchSize)
      .SetCopyToInitCallback(CopyToInit)
      .SetCopyToBatchCallback(CopyToBatch)
      .SetCopyToFlushCallback(CopyToFlush)
      .SetCopyToFinalizeCallback(CopyToFinalize)
      .SetCopyToStatisticsCallback(CopyToStatistics)
      .SetCopyToFileSizeCallback(CopyToFileSize)
      .SetCopyFromBindCallback(CopyFromBind)
      .SetCopyFromInitGlobalCallback(CopyFromInitGlobal)
      .SetCopyFromInitLocalCallback(CopyFromInitLocal)
      .SetCopyFromExecCallback(CopyFromExec);
  extension.Register(function);
}

}  // namespace

void ArrowStreamCopy::Register(Extension& extension, Factory& factory) {
  // Arrow recommends .arrow for the file format and .arrows for the stream
  RegisterCopy(extension, factory, "arrows", false);
  RegisterCopy(extension, factory, "arrow", true);
}

}  // namespace ext_nanoarrow
