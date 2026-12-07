#include "table_function/scan_arrow_ipc.hpp"

#include "ipc/stream_reader/ipc_buffer_stream_reader.hpp"
#include "table_function/ipc_scan_common.hpp"

namespace ext_nanoarrow {

namespace {

struct ScanBindData {
  std::vector<ArrowIPCBuffer> buffers;
  std::vector<LogicalType> types;
};

void ScanBind(TableFunction::BindInput& input) {
  auto bind = std::make_unique<ScanBindData>();
  auto buffers = input.GetConstantArgument(0);
  if (buffers.IsNull()) {
    throw InvalidInputException("scan_arrow_ipc: the list of buffers cannot be NULL");
  }
  for (idx_t i = 0; i < buffers.GetChildCount(); i++) {
    auto buffer = buffers.GetChild(i);
    if (buffer.IsNull()) {
      throw InvalidInputException("scan_arrow_ipc: a buffer cannot be NULL");
    }
    bind->buffers.emplace_back(buffer.GetChild(0).Get<uint64_t>(),
                               buffer.GetChild(1).Get<uint64_t>());
  }

  IPCBufferStreamReader reader(bind->buffers);
  bind->types = DeclareColumns(input, reader);
  input.SetBindData<ScanBindData>(std::move(*bind));
}

void ScanInitGlobal(TableFunction::InitGlobalInput& input) {
  auto& bind = input.GetBindData<ScanBindData>();
  input.SetGlobalState<IpcScanGlobalState>(
      std::make_unique<IPCBufferStreamReader>(bind.buffers), ProjectionOf(input),
      IsRowCountOnly(input));
}

void ScanInitLocal(TableFunction::InitLocalInput& input) {
  input.SetLocalState<IpcScanLocalState>();
}

}  // namespace

void ScanArrowIPC::Register(Extension& extension, Factory& factory) {
  auto function = TableFunction::Create(factory);
  function.SetName("scan_arrow_ipc");
  function.GetSignature().AddParameter(
      "buffers", factory.ParseType("STRUCT(ptr UBIGINT, size UBIGINT)[]"));
  function.SetBindCallback(ScanBind)
      .SetInitGlobalCallback(ScanInitGlobal)
      .SetInitLocalCallback(ScanInitLocal)
      .SetExecCallback(IpcScanExec)
      .SetProjectionPushdown(true)
      .AddVirtualColumn(TableFunction::VirtualColumn::EMPTY);
  extension.Register(function);
}

}  // namespace ext_nanoarrow
