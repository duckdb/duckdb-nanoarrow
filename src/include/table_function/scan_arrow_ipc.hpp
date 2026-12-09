//===----------------------------------------------------------------------===//
//                         DuckDB - nanoarrow
//
// table_function/scan_arrow_ipc.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "compat.hpp"

namespace ext_nanoarrow {

struct ScanArrowIPC {
  static void Register(Extension& extension, Factory& factory);
};

}  // namespace ext_nanoarrow
