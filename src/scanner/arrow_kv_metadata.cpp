#include "table_function/arrow_kv_metadata.hpp"

#include <mutex>

#include "ipc/stream_reader/ipc_file_stream_reader.hpp"
#include "table_function/ipc_scan_common.hpp"

namespace ext_nanoarrow {

namespace {

constexpr const char* kSingleFileFunction = "arrow_kv_metadata_single_file";

struct KvRow {
  std::vector<std::string> field_path;
  std::string key;
  std::string value;
};

struct KvBindData {
  Value file;
  std::string path;
};

struct KvGlobalState {
  KvGlobalState(std::vector<KvRow> rows_p, std::vector<idx_t> projection_p)
      : rows(std::move(rows_p)), projection(std::move(projection_p)) {}

  std::mutex lock;
  std::vector<KvRow> rows;
  //! The result column each output vector holds
  std::vector<idx_t> projection;
  idx_t next_row = 0;
};

//! Collects the metadata of a schema node and of its children, addressed by field path
void CollectMetadata(const ArrowSchema* schema, std::vector<std::string>& path,
                     std::vector<KvRow>& rows) {
  ArrowMetadataReader reader;
  NANOARROW_THROW_NOT_OK(ArrowMetadataReaderInit(&reader, schema->metadata));
  while (reader.remaining_keys > 0) {
    ArrowStringView key;
    ArrowStringView value;
    NANOARROW_THROW_NOT_OK(ArrowMetadataReaderRead(&reader, &key, &value));
    rows.push_back({path, std::string(key.data, static_cast<size_t>(key.size_bytes)),
                    std::string(value.data, static_cast<size_t>(value.size_bytes))});
  }
  // Dictionary values keep the path of the field so their children read as nested fields
  if (schema->dictionary) {
    CollectMetadata(schema->dictionary, path, rows);
  }
  for (int64_t i = 0; i < schema->n_children; i++) {
    auto child = schema->children[i];
    path.emplace_back(child->name ? child->name : "");
    CollectMetadata(child, path, rows);
    path.pop_back();
  }
}

void Bind(TableFunction::BindInput& input) {
  auto& factory = input.GetContext().GetFactory();
  auto file = input.GetConstantArgument(0);
  if (file.IsNull()) {
    throw InvalidInputException("arrow_kv_metadata: the file cannot be NULL");
  }
  input.AddResultColumn("file_name", factory.ParseType("VARCHAR"));
  input.AddResultColumn("field_path", factory.ParseType("VARCHAR[]"));
  input.AddResultColumn("key", factory.ParseType("BLOB"));
  input.AddResultColumn("value", factory.ParseType("BLOB"));
  auto path = GetFilePath(file);
  input.SetBindData<KvBindData>(KvBindData{std::move(file), std::move(path)});
}

void InitGlobal(TableFunction::InitGlobalInput& input) {
  auto& bind = input.GetBindData<KvBindData>();
  std::vector<KvRow> rows;
  auto fs = input.GetContext().GetFileSystem();
  auto options = fs.CreateOpenOptions();
  options.SetFlag(FileFlags::READ);
  options.SetValues(bind.file);
  IPCFileStreamReader reader(fs.OpenFile(bind.path, options), bind.path, false);
  std::vector<std::string> path;
  CollectMetadata(reader.GetBaseSchema(), path, rows);
  auto projection = ProjectionOf(input);
  if (projection.empty()) {
    // The engine still hands over a vector to carry the row count
    projection.push_back(0);
  }
  input.SetGlobalState<KvGlobalState>(std::move(rows), std::move(projection));
}

void Exec(TableFunction::ExecInput& input) {
  auto& bind = input.GetBindData<KvBindData>();
  auto& state = input.GetGlobalState<KvGlobalState>();
  auto& factory = input.GetContext().GetFactory();
  auto output = input.GetOutputChunk();
  auto varchar_list = factory.ParseType("VARCHAR[]");

  std::lock_guard<std::mutex> guard(state.lock);
  const auto count =
      std::min<idx_t>(output.GetCapacity(), state.rows.size() - state.next_row);
  for (idx_t out = 0; out < state.projection.size(); out++) {
    output.GetVector(out).SetSize(count);
  }
  for (idx_t i = 0; i < count; i++) {
    const auto& row = state.rows[state.next_row + i];
    for (idx_t out = 0; out < state.projection.size(); out++) {
      auto vector = output.GetVector(out);
      switch (state.projection[out]) {
        case 0:
          vector.AssignString(i, bind.path);
          break;
        case 1:
          if (row.field_path.empty()) {
            vector.SetValue(i, Value::CreateNull(factory, varchar_list));
          } else {
            std::vector<Value> elements;
            for (const auto& element : row.field_path) {
              elements.push_back(Value::Create(factory, varchar_t(element)));
            }
            vector.SetValue(i, Value::CreateList(factory, std::move(elements)));
          }
          break;
        case 2:
          vector.AssignString(i, row.key);
          break;
        default:
          vector.AssignString(i, row.value);
          break;
      }
    }
  }
  state.next_row += count;
}

}  // namespace

void ArrowKvMetadata::Register(Extension& extension, Factory& factory) {
  auto single = TableFunction::Create(factory);
  single.SetName(kSingleFileFunction);
  single.GetSignature().AddParameter("file", factory.CreateType(LogicalTypeId::ANY));
  single.SetBindCallback(Bind)
      .SetInitGlobalCallback(InitGlobal)
      .SetExecCallback(Exec)
      .SetProjectionPushdown(true);
  extension.Register(single);

  auto multi = MultiFileFunction::Create(factory);
  multi.SetName("arrow_kv_metadata")
      .SetSingleFileFunction(kSingleFileFunction)
      .SetReaderType("Arrow");
  extension.Register(multi);
}

}  // namespace ext_nanoarrow
