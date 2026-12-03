#pragma once

#include "compat.hpp"

namespace ext_nanoarrow {

struct ArrowKvMetadata {
  static void Register(Extension& extension, Factory& factory);
};

}  // namespace ext_nanoarrow
