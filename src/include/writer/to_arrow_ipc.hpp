//===----------------------------------------------------------------------===//
//                         DuckDB - nanoarrow
//
// writer/to_arrow_ipc.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "compat.hpp"

namespace ext_nanoarrow {

struct ToArrowIPCFunction {
  //! note: this is the number of vectors per record batch
  static constexpr idx_t DEFAULT_CHUNK_SIZE = 120;

  static void Register(Extension& extension, Factory& factory);
};

}  // namespace ext_nanoarrow
