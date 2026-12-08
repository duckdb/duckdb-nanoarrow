#include "table_function/read_arrow.hpp"

#include "ipc/stream_reader/ipc_file_stream_reader.hpp"
#include "table_function/ipc_scan_common.hpp"

namespace ext_nanoarrow {

namespace {

// read_arrow() is a multi file function over a function that reads one file. The
// multi file function globs and lists files, and maps their columns onto each other.
constexpr const char* kSingleFileFunction = "read_arrow_single_file";
//! A stream does not tell its batch count up front, so the engine's thread count caps it
constexpr idx_t kStreamMaxThreads = 1000000;

struct SingleFileBindData {
  //! The path, or the struct of the path and the options to open the file with
  Value file;
  std::string path;
};

std::unique_ptr<IPCFileStreamReader> OpenReader(Context& context, const Value& file,
                                                const std::string& path) {
  auto fs = context.GetFileSystem();
  auto options = fs.CreateOpenOptions();
  options.SetFlag(FileFlags::READ);
  // Claimed batches are read by their offsets from several threads
  options.SetFlag(FileFlags::PARALLEL_ACCESS);
  options.SetValues(file);
  return std::make_unique<IPCFileStreamReader>(fs.OpenFile(path, options), path);
}

void SingleFileBind(TableFunction::BindInput& input) {
  auto file = input.GetConstantArgument(0);
  if (file.IsNull()) {
    throw InvalidInputException("read_arrow: the file cannot be NULL");
  }
  auto path = GetFilePath(file);
  auto reader = OpenReader(input.GetContext(), file, path);
  DeclareColumns(input, *reader);
  input.SetBindData<SingleFileBindData>(SingleFileBindData{std::move(file), path});
}

void SingleFileInitGlobal(TableFunction::InitGlobalInput& input) {
  auto& bind = input.GetBindData<SingleFileBindData>();
  auto reader = OpenReader(input.GetContext(), bind.file, bind.path);
  // The threads convert the batches in parallel, at most one thread per batch a footer
  // lists
  const auto footer_batches = reader->RecordBatchBlockCount();
  input.SetMaxThreads(footer_batches == 0 ? kStreamMaxThreads : footer_batches);
  input.SetGlobalState<IpcScanGlobalState>(std::move(reader), ProjectionOf(input),
                                           IsRowCountOnly(input));
}

void SingleFileInitLocal(TableFunction::InitLocalInput& input) {
  input.SetLocalState<IpcScanLocalState>();
}

bool IsGlob(const std::string& path) {
  return path.find_first_of("*?[") != std::string::npos;
}

bool HasSuffix(const std::string& value, const char* suffix) {
  const std::string tail(suffix);
  return value.size() >= tail.size() &&
         value.compare(value.size() - tail.size(), tail.size(), tail) == 0;
}

void ScanReplacement(ReplacementScan::Input& input) {
  auto name = input.GetName();
  if (name.GetPartCount() != 1) {
    return;
  }
  const std::string path(name.GetName());
  const auto lower = Lower(path);
  if (!HasSuffix(lower, ".arrows") && !HasSuffix(lower, ".arrow")) {
    return;
  }
  auto& factory = input.GetContext().GetFactory();
  input.SetFunctionName("read_arrow");
  input.AddArgument(Value::Create(factory, varchar_t(path)));
  if (!IsGlob(path)) {
    const auto slash = path.find_last_of('/');
    input.SetAlias(slash == std::string::npos ? path : path.substr(slash + 1));
  }
}

}  // namespace

void ReadArrow::Register(Extension& extension, Factory& factory) {
  auto single = TableFunction::Create(factory);
  single.SetName(kSingleFileFunction);
  single.GetSignature().AddParameter("file", factory.CreateType(LogicalTypeId::ANY));
  single.SetBindCallback(SingleFileBind)
      .SetInitGlobalCallback(SingleFileInitGlobal)
      .SetInitLocalCallback(SingleFileInitLocal)
      .SetExecCallback(IpcScanClaimedExec)
      .SetClaimBatchCallback(IpcScanClaimBatch)
      .SetProjectionPushdown(true)
      .AddVirtualColumn(TableFunction::VirtualColumn::EMPTY);
  extension.Register(single);

  auto multi = MultiFileFunction::Create(factory);
  multi.SetName("read_arrow")
      .SetSingleFileFunction(kSingleFileFunction)
      .SetReaderType("Arrow");
  extension.Register(multi);

  auto replacement = ReplacementScan::Create(factory);
  replacement.SetCallback(ScanReplacement);
  extension.Register(replacement);
}

}  // namespace ext_nanoarrow
