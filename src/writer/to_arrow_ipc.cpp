#include "writer/to_arrow_ipc.hpp"

#include "ipc/codecs.hpp"
#include "writer/ipc_serializer.hpp"

namespace ext_nanoarrow {

namespace {

struct ToIpcBindData {
  std::vector<LogicalType> types;
  std::vector<std::string> names;
  ArrowIpcCompressionOptions compression;
  nanoarrow::UniqueSchema schema;
};

struct ToIpcGlobalState {
  std::atomic<bool> sent_schema{false};
};

struct ToIpcLocalState {
  std::unique_ptr<ArrowExporter> exporter;
  std::unique_ptr<IpcSerializer> serializer;
  bool checked_schema = false;
};

//! One IPC message is its header followed by its body
void WriteMessage(DataChunk& output, idx_t row, const nanoarrow::UniqueBuffer& header,
                  const nanoarrow::UniqueBuffer& body, bool is_header) {
  std::string message;
  message.reserve(static_cast<size_t>(header->size_bytes + body->size_bytes));
  message.append(reinterpret_cast<const char*>(header->data),
                 static_cast<size_t>(header->size_bytes));
  message.append(reinterpret_cast<const char*>(body->data),
                 static_cast<size_t>(body->size_bytes));
  output.GetVector(0).AssignString(row, message);
  output.GetVector(1).GetDataMutable<bool>()[row] = is_header;
}

void ToIpcBind(TableFunction::BindInput& input) {
  auto bind = std::make_unique<ToIpcBindData>();
  auto& factory = input.GetContext().GetFactory();

  // Everything after the table is a named option
  for (idx_t i = input.GetArgumentCounts().NamedOffset(); i < input.GetArgCount(); i++) {
    const auto name = input.GetArgName(i);
    auto value = input.GetConstantArgument(i);
    if (value.IsNull()) {
      throw BinderException("Cannot use NULL as function argument");
    }
    if (CIEquals(name, "compression")) {
      value = value.Cast(factory, factory.ParseType("VARCHAR"));
    } else if (CIEquals(name, "compression_level")) {
      value = value.Cast(factory, factory.ParseType("BIGINT"));
    }
    if (!bind->compression.TrySetOption(name, value)) {
      throw BinderException("Unknown named parameter \"%s\" for to_arrow_ipc",
                            name.c_str());
    }
  }
  bind->compression.Validate();

  input.AddResultColumn("ipc", factory.ParseType("BLOB"));
  input.AddResultColumn("header", factory.ParseType("BOOLEAN"));

  for (idx_t i = 0; i < input.GetInputColumnCount(); i++) {
    bind->names.push_back(input.GetInputColumnName(i));
    bind->types.push_back(input.GetInputColumnType(i));
  }
  ArrowExporter exporter(input.GetContext(), bind->types, bind->names);
  exporter.GetSchema(*bind->schema.get());
  CheckEncodableSchema(*bind->schema.get());
  input.SetBindData<ToIpcBindData>(std::move(*bind));
}

void ToIpcInitGlobal(Operator::InitGlobalInput& input) {
  input.SetGlobalState<ToIpcGlobalState>();
}

void ToIpcInitLocal(Operator::InitLocalInput& input) {
  input.SetLocalState<ToIpcLocalState>();
}

//! Serializes every array the exporter completed, one row each
idx_t WriteArrays(ToIpcLocalState& local, DataChunk& output, idx_t row) {
  while (true) {
    nanoarrow::UniqueArray array;
    if (!local.exporter->NextArray(*array.get())) {
      break;
    }
    local.serializer->Serialize(array.get());
    // Serialize consumed the array
    array->release = nullptr;
    WriteMessage(output, row++, local.serializer->GetHeader(),
                 local.serializer->GetBody(), false);
  }
  return row;
}

void ToIpcExec(Operator::ExecInput& input) {
  auto& bind = input.GetBindData<ToIpcBindData>();
  auto& global = input.GetGlobalState<ToIpcGlobalState>();
  auto& local = input.GetLocalState<ToIpcLocalState>();
  auto output = input.GetOutputChunk();

  if (!local.serializer) {
    local.serializer = std::make_unique<IpcSerializer>(bind.compression);
    local.serializer->Init(bind.schema.get());
  }

  // The first thread to get here sends the schema, the others only send record batches
  if (!local.checked_schema) {
    local.checked_schema = true;
    if (!global.sent_schema.exchange(true)) {
      local.serializer->SerializeSchema(bind.schema.get());
      WriteMessage(output, 0, local.serializer->GetHeader(), local.serializer->GetBody(),
                   true);
      output.GetVector(0).SetSize(1);
      // The input chunk is not processed yet
      input.SetResult(Operator::Result::HAVE_MORE_OUTPUT);
      return;
    }
  }

  if (!local.exporter) {
    local.exporter = std::make_unique<ArrowExporter>(
        input.GetContext(), bind.types, bind.names,
        ToArrowIPCFunction::DEFAULT_CHUNK_SIZE * output.GetCapacity());
  }
  local.exporter->Append(input.GetInputChunk());
  output.GetVector(0).SetSize(WriteArrays(local, output, 0));
}

void ToIpcFinalize(Operator::FinalizeInput& input) {
  auto& local = input.GetLocalState<ToIpcLocalState>();
  auto output = input.GetOutputChunk();
  if (!local.exporter) {
    return;
  }
  local.exporter->Flush();
  output.GetVector(0).SetSize(WriteArrays(local, output, 0));
}

}  // namespace

void ToArrowIPCFunction::Register(Extension& extension, Factory& factory) {
  auto op = Operator::Create(factory);
  op.SetInitGlobalCallback(ToIpcInitGlobal)
      .SetInitLocalCallback(ToIpcInitLocal)
      .SetExecCallback(ToIpcExec)
      .SetFinalizeCallback(ToIpcFinalize);

  auto function = TableFunction::Create(factory);
  function.SetName("to_arrow_ipc");
  function.GetSignature().AddKwargs("options", factory.CreateType(LogicalTypeId::ANY));
  function.SetBindCallback(ToIpcBind);
  function.SetOperator(op, TableFunction::OperatorInput::TABLE);
  extension.Register(function);
}

}  // namespace ext_nanoarrow
