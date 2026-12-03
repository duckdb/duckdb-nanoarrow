#include "ipc/stream_reader/ipc_file_stream_reader.hpp"

#include <limits>
#include <unordered_set>

#include "ipc/file_format.hpp"

namespace ext_nanoarrow {

namespace {

IOException UnexpectedToken(uint32_t token) {
  return IOException("Expected continuation token (0xFFFFFFFF) but got " +
                     std::to_string(token));
}

//! Memory the decoder can read aligned views from
struct AlignedBuffer {
  explicit AlignedBuffer(idx_t size) : data(size + 64) {
    auto address = reinterpret_cast<uintptr_t>(data.data());
    aligned = reinterpret_cast<data_ptr_t>((address + 63) & ~uintptr_t(63));
  }
  std::vector<uint8_t> data;
  data_ptr_t aligned;
};

//! Names children as DuckDB names columns: empty names become v<index>, and names that
//! only differ in case or repeat get a _<n> suffix
void DeduplicateChildNames(ArrowSchema& schema) {
  std::unordered_set<std::string> seen;
  for (int64_t i = 0; i < schema.n_children; i++) {
    auto& child = *schema.children[i];
    std::string name = child.name && child.name[0] ? child.name : "v" + std::to_string(i);
    std::string candidate = name;
    idx_t repetition = 0;
    while (seen.count(Lower(candidate))) {
      candidate = name + "_" + std::to_string(++repetition);
    }
    seen.insert(Lower(candidate));
    if (!child.name || candidate != child.name) {
      NANOARROW_THROW_NOT_OK(ArrowSchemaSetName(&child, candidate.c_str()));
    }
    DeduplicateChildNames(child);
  }
  if (schema.dictionary) {
    DeduplicateChildNames(*schema.dictionary);
  }
}

}  // namespace

void IPCFileStreamReader::OnBaseSchema(ArrowSchema& schema) {
  if (name_like_columns) {
    DeduplicateChildNames(schema);
  }
}

IPCFileStreamReader::IPCFileStreamReader(FileHandle handle_p, std::string path_p,
                                         bool name_like_columns_p)
    : name_like_columns(name_like_columns_p),
      handle(std::move(handle_p)),
      path(std::move(path_p)) {
  file_size = handle.Size();
  TryReadFooter();
}

data_ptr_t IPCFileStreamReader::ReadData(data_ptr_t ptr, idx_t size) {
  idx_t done = 0;
  while (done < size) {
    const auto read = handle.Read(ptr + done, size - done);
    if (read == 0) {
      offset += done;
      throw EndOfInput{};
    }
    done += read;
  }
  offset += size;
  return ptr;
}

void IPCFileStreamReader::CheckInFile(idx_t size) {
  if (offset > file_size || size > file_size - offset) {
    throw IOException("Arrow IPC stream is truncated, it ends inside a message");
  }
}

void IPCFileStreamReader::EnsureInputStreamAligned() {
  uint8_t padding[8];
  const auto padding_bytes = 8 - (offset % 8);
  if (padding_bytes != 8) {
    ReadData(padding, padding_bytes);
  }
}

//! Copies blocks out of the decoder, which frees its own copy on the next message
static bool CopyFooterBlocks(const ArrowBuffer& source, idx_t file_size,
                             std::vector<ArrowIpcFileBlock>& blocks) {
  const auto count = static_cast<idx_t>(source.size_bytes) / sizeof(ArrowIpcFileBlock);
  const auto* begin = reinterpret_cast<const ArrowIpcFileBlock*>(source.data);
  for (idx_t i = 0; i < count; i++) {
    const auto& block = begin[i];
    // Messages start aligned after the leading magic, and a read seeks straight to them
    if (block.offset < static_cast<int64_t>(kArrowIPCFileHeaderSize) ||
        block.offset % 8 != 0 || block.body_length < 0 ||
        block.metadata_length < static_cast<int32_t>(sizeof(ArrowIpcMessagePrefix))) {
      return false;
    }
    // Each length is bounded by what is left, so their sum cannot wrap around
    const auto offset = static_cast<idx_t>(block.offset);
    const auto metadata_length = static_cast<idx_t>(block.metadata_length);
    if (offset > file_size || metadata_length > file_size - offset ||
        static_cast<idx_t>(block.body_length) > file_size - offset - metadata_length) {
      return false;
    }
    blocks.push_back(block);
  }
  return true;
}

bool IPCFileStreamReader::DecodeFooter(ArrowIpcDecoder& footer_decoder,
                                       ArrowBufferView window) {
  ArrowError footer_error{};
  return ArrowIpcDecoderPeekFooter(
             &footer_decoder,
             AllocatedDataView(
                 window.data.as_uint8 + window.size_bytes - kArrowIPCFileFooterTailSize,
                 kArrowIPCFileFooterTailSize),
             &footer_error) == NANOARROW_OK &&
         ArrowIpcDecoderVerifyFooter(&footer_decoder, window, &footer_error) ==
             NANOARROW_OK &&
         ArrowIpcDecoderDecodeFooter(&footer_decoder, window, &footer_error) ==
             NANOARROW_OK;
}

void IPCFileStreamReader::TryReadFooter() {
  if (file_size < kArrowIPCFileMagicSize) {
    return;
  }
  char start[kArrowIPCFileMagicSize];
  handle.ReadAt(start, kArrowIPCFileMagicSize, 0);
  if (std::memcmp(start, kArrowIPCFileMagic, kArrowIPCFileMagicSize) != 0) {
    return;
  }
  // A file ends with its footer, so one without it is a partial copy
  const auto truncated = [&]() {
    return IOException("Arrow IPC file \"%s\" is truncated, it has no footer",
                       path.c_str());
  };
  if (file_size < kArrowIPCFileHeaderSize + kArrowIPCFileFooterTailSize) {
    throw truncated();
  }
  uint8_t tail[kArrowIPCFileFooterTailSize];
  handle.ReadAt(tail, kArrowIPCFileFooterTailSize,
                file_size - kArrowIPCFileFooterTailSize);
  if (std::memcmp(tail + sizeof(int32_t), kArrowIPCFileMagic, kArrowIPCFileMagicSize) !=
      0) {
    throw truncated();
  }

  auto scratch = NewDuckDBArrowDecoder();
  ArrowError footer_error{};
  if (ArrowIpcDecoderPeekFooter(scratch.get(),
                                AllocatedDataView(tail, kArrowIPCFileFooterTailSize),
                                &footer_error) != NANOARROW_OK) {
    return;
  }
  // Verification adds the tail to this size in int32, so the sum must fit there too
  const auto footer_size = static_cast<int64_t>(scratch->header_size_bytes);
  if (footer_size <= 0 ||
      static_cast<idx_t>(footer_size) > file_size - kArrowIPCFileFooterTailSize ||
      footer_size > std::numeric_limits<int32_t>::max() -
                        static_cast<int64_t>(kArrowIPCFileFooterTailSize)) {
    return;
  }
  const auto window_size = static_cast<idx_t>(footer_size) + kArrowIPCFileFooterTailSize;
  // The verifier checks alignment and formats a mismatch from the buffer, so the window
  // gets its own allocation with a NUL past it
  auto window = std::make_shared<AlignedBuffer>(window_size + 1);
  window->aligned[window_size] = 0;
  handle.ReadAt(window->aligned, window_size, file_size - window_size);
  const auto window_view =
      AllocatedDataView(window->aligned, static_cast<int64_t>(window_size));
  if (!DecodeFooter(*scratch.get(), window_view)) {
    return;
  }

  const auto& footer = *scratch->footer;
  std::vector<ArrowIpcFileBlock> dictionary_blocks;
  std::vector<ArrowIpcFileBlock> batch_blocks;
  if (!CopyFooterBlocks(footer.dictionary_blocks, file_size, dictionary_blocks) ||
      !CopyFooterBlocks(footer.record_batch_blocks, file_size, batch_blocks) ||
      batch_blocks.empty()) {
    return;
  }
  // The footer is the schema of record of a file, as other readers of the format take it
  if (!DecodeFooter(*decoder.get(), window_view)) {
    throw InternalException("The footer decoded once does not decode again");
  }
  SchemaFromFooter();
  blocks = std::move(dictionary_blocks);
  blocks.insert(blocks.end(), batch_blocks.begin(), batch_blocks.end());
  use_blocks = true;
}

ArrowIpcMessageType IPCFileStreamReader::ReadNextBlock() {
  if (finished || next_block >= blocks.size()) {
    finished = true;
    return NANOARROW_IPC_MESSAGE_TYPE_UNINITIALIZED;
  }
  const auto& block = blocks[next_block++];
  handle.Seek(static_cast<idx_t>(block.offset));
  offset = static_cast<idx_t>(block.offset);
  try {
    ReadData(reinterpret_cast<data_ptr_t>(&message_prefix), sizeof(message_prefix));
    if (message_prefix.continuation_token != kContinuationToken) {
      throw UnexpectedToken(message_prefix.continuation_token);
    }
    return DecodeMessage();
  } catch (EndOfInput&) {
    throw IOException("Arrow IPC stream is truncated, it ends inside a message");
  }
}

ArrowIpcMessageType IPCFileStreamReader::ReadNextMessage() {
  if (use_blocks) {
    return ReadNextBlock();
  }
  return ReadNextStreamMessage();
}

ArrowIpcMessageType IPCFileStreamReader::ReadNextStreamMessage() {
  if (finished) {
    return NANOARROW_IPC_MESSAGE_TYPE_UNINITIALIZED;
  }
  const auto message_start = offset;
  try {
    EnsureInputStreamAligned();
    ReadData(reinterpret_cast<data_ptr_t>(&message_prefix), sizeof(message_prefix));

    // The stream embedded in a file follows the magic
    if (offset == kArrowIPCFileHeaderSize &&
        std::memcmp(kArrowIPCFileMagic, &message_prefix, kArrowIPCFileHeaderSize) == 0) {
      uint32_t token;
      do {
        ReadData(reinterpret_cast<data_ptr_t>(&token), sizeof(token));
      } while (token != kContinuationToken);
      message_prefix.continuation_token = kContinuationToken;
      ReadData(reinterpret_cast<data_ptr_t>(&message_prefix.metadata_size),
               sizeof(message_prefix.metadata_size));
    } else if (message_prefix.continuation_token != kContinuationToken) {
      throw UnexpectedToken(message_prefix.continuation_token);
    }
  } catch (EndOfInput&) {
    // A stream may stop at a message boundary, but not inside a prefix
    if (offset > message_start) {
      throw IOException("Arrow IPC stream is truncated, it ends inside a message prefix");
    }
    finished = true;
    return NANOARROW_IPC_MESSAGE_TYPE_UNINITIALIZED;
  }

  try {
    return DecodeMessage();
  } catch (EndOfInput&) {
    throw IOException("Arrow IPC stream is truncated, it ends inside a message");
  }
}

bool IPCFileStreamReader::DecodeHeader(idx_t message_header_size) {
  // The size comes from the file, so check it before allocating that much
  CheckInFile(message_header_size - sizeof(message_prefix));
  message_header.resize(message_header_size);
  std::memcpy(message_header.data(), &message_prefix, sizeof(message_prefix));
  ReadData(message_header.data() + sizeof(message_prefix),
           message_header_size - sizeof(message_prefix));
  return DecodeHeaderBuffer(AllocatedDataView(message_header.data(),
                                              static_cast<int64_t>(message_header_size)));
}

void IPCFileStreamReader::DecodeBody() {
  message_body.reset();
  cur_ptr = nullptr;
  cur_size = 0;
  if (decoder->body_size_bytes <= 0) {
    return;
  }
  EnsureInputStreamAligned();
  const auto body_size = static_cast<idx_t>(decoder->body_size_bytes);
  CheckInFile(body_size);
  auto buffer = std::make_shared<AlignedBuffer>(body_size);
  ReadData(buffer->aligned, body_size);
  cur_ptr = buffer->aligned;
  cur_size = static_cast<int64_t>(body_size);
  message_body = std::shared_ptr<std::vector<uint8_t>>(buffer, &buffer->data);
}

nanoarrow::UniqueBuffer IPCFileStreamReader::GetUniqueBuffer() {
  nanoarrow::UniqueBuffer out;
  if (message_body) {
    nanoarrow::BufferInitWrapped(out.get(), message_body, cur_ptr, cur_size);
  }
  return out;
}

}  // namespace ext_nanoarrow
