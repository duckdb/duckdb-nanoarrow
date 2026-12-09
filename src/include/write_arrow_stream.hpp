#pragma once

#include "compat.hpp"

namespace ext_nanoarrow {

struct ArrowStreamCopy {
  //! Registers the arrows and arrow copy functions
  static void Register(Extension& extension, Factory& factory);
};

}  // namespace ext_nanoarrow
