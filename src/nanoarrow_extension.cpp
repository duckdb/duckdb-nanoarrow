#include "duckdb_cpp_extension.hpp"

#include "compat.hpp"
#include "table_function/arrow_kv_metadata.hpp"
#include "table_function/read_arrow.hpp"
#include "table_function/scan_arrow_ipc.hpp"
#include "write_arrow_stream.hpp"
#include "writer/to_arrow_ipc.hpp"

#include "nanoarrow/nanoarrow.h"

namespace {

void NanoarrowVersion(duckdb::cxx::ScalarFunction::ExecInput& input) {
  auto result = input.GetResult();
  const auto count = input.GetRowCount();
  for (idx_t i = 0; i < count; i++) {
    result.AssignString(i, std::string(ArrowNanoarrowVersion()));
  }
  result.SetSize(count);
}

}  // namespace

DUCKDB_CPP_EXTENSION_ENTRYPOINT(duckdb::cxx::Extension& extension,
                                duckdb::cxx::Context& context) {
  using namespace duckdb::cxx;
  auto& factory = context.GetFactory();

  auto version = ScalarFunction::Create(factory);
  version.SetName("nanoarrow_version");
  version.GetSignature().SetReturnType(factory.ParseType("VARCHAR"));
  version.SetExecCallback(NanoarrowVersion);
  extension.Register(version);

  ext_nanoarrow::ToArrowIPCFunction::Register(extension, factory);
  ext_nanoarrow::ScanArrowIPC::Register(extension, factory);
  ext_nanoarrow::ReadArrow::Register(extension, factory);
  ext_nanoarrow::ArrowKvMetadata::Register(extension, factory);
  ext_nanoarrow::ArrowStreamCopy::Register(extension, factory);
}
