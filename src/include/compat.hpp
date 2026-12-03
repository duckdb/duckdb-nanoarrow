//===----------------------------------------------------------------------===//
//                         DuckDB - nanoarrow
//
// compat.hpp
//
// The extension builds against the stable C++ API only. This file supplies the
// few engine conveniences the nanoarrow code relies on.
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb_cpp.hpp"
#include "duckdb_v2.h"

#include <atomic>
#include <cstdarg>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

namespace ext_nanoarrow {

using namespace duckdb::cxx;

using data_ptr_t = uint8_t*;
using const_data_ptr_t = const uint8_t*;

template <class... ARGS>
std::string Format(const char* fmt, ARGS... args) {
  int size = std::snprintf(nullptr, 0, fmt, args...);
  if (size <= 0) {
    return std::string(fmt);
  }
  std::string out(static_cast<size_t>(size), '\0');
  std::snprintf(&out[0], static_cast<size_t>(size) + 1, fmt, args...);
  return out;
}

inline std::string Format(const char* fmt) { return std::string(fmt); }

//! Error types the engine maps back to their prefixed error classes
template <int CODE>
class CodedException : public Exception {
 public:
  explicit CodedException(const std::string& message)
      : Exception(CODE, message, message) {}
  template <class... ARGS>
  explicit CodedException(const char* fmt, ARGS... args)
      : CodedException(Format(fmt, args...)) {}
};

using IOException = CodedException<DUCKDB_V2_ERROR_IO_GENERAL>;
using InternalException = CodedException<DUCKDB_V2_ERROR_RUNTIME_INTERNAL>;
using NotImplementedException = CodedException<DUCKDB_V2_ERROR_QUERY_NOT_IMPLEMENTED>;
using BinderException = CodedException<DUCKDB_V2_ERROR_QUERY_BINDER>;

inline std::string Lower(std::string s) {
  for (auto& c : s) {
    c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  }
  return s;
}

inline std::string Upper(std::string s) {
  for (auto& c : s) {
    c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
  }
  return s;
}

inline bool CIEquals(const std::string& a, const char* b) { return Lower(a) == Lower(b); }

//! Whether the bytes are well formed UTF-8
inline bool IsValidUtf8(const std::string& s) {
  size_t i = 0;
  const auto n = s.size();
  const auto* b = reinterpret_cast<const unsigned char*>(s.data());
  while (i < n) {
    const unsigned char c = b[i];
    size_t len;
    uint32_t cp;
    if (c < 0x80) {
      i++;
      continue;
    } else if ((c & 0xE0) == 0xC0) {
      len = 2;
      cp = c & 0x1F;
    } else if ((c & 0xF0) == 0xE0) {
      len = 3;
      cp = c & 0x0F;
    } else if ((c & 0xF8) == 0xF0) {
      len = 4;
      cp = c & 0x07;
    } else {
      return false;
    }
    if (i + len > n) {
      return false;
    }
    for (size_t k = 1; k < len; k++) {
      if ((b[i + k] & 0xC0) != 0x80) {
        return false;
      }
      cp = (cp << 6) | (b[i + k] & 0x3F);
    }
    if ((len == 2 && cp < 0x80) || (len == 3 && cp < 0x800) ||
        (len == 4 && cp < 0x10000) || cp > 0x10FFFF || (cp >= 0xD800 && cp <= 0xDFFF)) {
      return false;
    }
    i += len;
  }
  return true;
}

//! Pads to a multiple of 8
inline int64_t AlignTo8(int64_t value) { return (value + 7) & ~int64_t(7); }

}  // namespace ext_nanoarrow
