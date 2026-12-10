cmake_minimum_required(VERSION 3.5)
include(FetchContent)

# Set extension name here
set(TARGET_NAME nanoarrow)

set(NANOARROW_IPC ON)
set(NANOARROW_NAMESPACE "DuckDBExt${TARGET_NAME}")
# nanoarrow main with IPC body compression (#935) and run-end encoded IPC reading (#996),
# move to a release tag once one ships them
fetchcontent_declare(nanoarrow
                     URL "https://github.com/apache/arrow-nanoarrow/archive/ff94a0e1e21ee295b7fb11dc94fdc04bb281b10b.zip"
                     URL_HASH SHA256=5ccbe0e4f3a0cd1be1d63c3024e4d5bd767f36eae31c1b28c73ba05a29c010e3
)
# nanoarrow compresses and decompresses itself with liblz4 and libzstd, from vcpkg in CI.
# Builds without vcpkg, such as DuckDB-Wasm, can opt out of the codecs: compressed IPC
# bodies are then rejected when read and never written
option(NANOARROW_IPC_COMPRESSION "Read and write zstd and lz4 compressed IPC bodies" ON)
if(NANOARROW_IPC_COMPRESSION)
  set(NANOARROW_IPC_WITH_ZSTD ON)
  # DuckDB's bundled zstd is namespaced C++ that nanoarrow's C sources cannot link against
  find_path(ZSTD_INCLUDE_DIR zstd.h REQUIRED)
  # nanoarrow looks lz4 up through pkgconfig unless these variables are set
  find_path(LZ4_INCLUDE_DIR lz4frame.h REQUIRED)
  find_library(LZ4_LIBRARY NAMES lz4 liblz4 REQUIRED)
  get_filename_component(LZ4_LIBRARY_DIR "${LZ4_LIBRARY}" DIRECTORY)
  set(NANOARROW_IPC_WITH_LZ4 ON)
  set(LZ4_INCLUDE_DIRS "${LZ4_INCLUDE_DIR}")
  set(LZ4_LIBRARY_DIRS "${LZ4_LIBRARY_DIR}")
  set(LZ4_LIBRARIES "${LZ4_LIBRARY}")
else()
  set(NANOARROW_IPC_WITH_ZSTD OFF)
  set(NANOARROW_IPC_WITH_LZ4 OFF)
endif()
# DuckDB instruments only its C++ flags, so nanoarrow's C sources take the same sanitizer
if(ENABLE_THREAD_SANITIZER)
  set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -fsanitize=thread")
elseif(ENABLE_SANITIZER AND (FORCE_ASSERT OR RELEASE_SANITIZER))
  set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -fsanitize=address")
endif()
# Both libraries link into the extension transitively through nanoarrow_ipc (CMake 3.24)
fetchcontent_makeavailable(nanoarrow)
# DuckDB puts its namespaced zstd.h on every target, nanoarrow must see the real one first
foreach(nanoarrow_ipc_target nanoarrow_ipc_static nanoarrow_ipc_shared)
  if(TARGET ${nanoarrow_ipc_target})
    # The imported zstd target exports the same directory, this keeps it out of isystem
    set_target_properties(${nanoarrow_ipc_target} PROPERTIES NO_SYSTEM_FROM_IMPORTED ON)
    target_include_directories(${nanoarrow_ipc_target} BEFORE
                               PRIVATE "${ZSTD_INCLUDE_DIR}")
  endif()
endforeach()

project(${TARGET_NAME})

# The extension is written against DuckDB's stable C++ API only: it includes nothing but
# duckdb_cpp.hpp (and duckdb_cpp_extension.hpp for its entrypoint), and links the C++ API
# archive. It does not depend on the internals of the DuckDB it is loaded into.
set(CMAKE_CXX_STANDARD
    "17"
    CACHE STRING "C++ standard to enforce")
set(CMAKE_CXX_STANDARD_REQUIRED ON)

include_directories(src/include)

set(EXTENSION_SOURCES
    src/ipc/codecs.cpp
    src/ipc/stream_reader/base_stream_reader.cpp
    src/ipc/stream_reader/ipc_buffer_stream_reader.cpp
    src/ipc/stream_reader/ipc_file_stream_reader.cpp
    src/scanner/arrow_kv_metadata.cpp
    src/scanner/read_arrow.cpp
    src/scanner/scan_arrow_ipc.cpp
    src/nanoarrow_extension.cpp
    src/writer/arrow_stream_writer.cpp
    src/writer/ipc_serializer.cpp
    src/writer/write_arrow_stream.cpp
    src/writer/to_arrow_ipc.cpp)

build_loadable_extension_capi_unstable(${TARGET_NAME} "" ${EXTENSION_SOURCES})
set(LOADABLE_EXTENSION_NAME ${TARGET_NAME}_loadable_extension)
target_compile_definitions(${LOADABLE_EXTENSION_NAME} PRIVATE DUCKDB_CPP_API_LOADABLE)
if(NANOARROW_IPC_COMPRESSION)
  # The writer compresses zstd itself to reuse its contexts, with the real zstd.h
  target_compile_definitions(${LOADABLE_EXTENSION_NAME}
                             PRIVATE DUCKDB_NANOARROW_WITH_ZSTD)
  target_include_directories(${LOADABLE_EXTENSION_NAME} BEFORE
                             PRIVATE "${ZSTD_INCLUDE_DIR}")
endif()
target_include_directories(${LOADABLE_EXTENSION_NAME}
                           PRIVATE ${DUCKDB_MODULE_BASE_DIR}/tools/cpp)
target_link_libraries(${LOADABLE_EXTENSION_NAME} duckdb_cpp_api_loadable
                      nanoarrow::nanoarrow nanoarrow::nanoarrow_ipc)
