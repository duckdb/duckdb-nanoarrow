#pragma once

#include "compat.hpp"

namespace ext_nanoarrow {

struct ReadArrow {
  //! Registers read_arrow and the replacement scan for .arrow and .arrows files
  static void Register(Extension& extension, Factory& factory);
};

}  // namespace ext_nanoarrow
