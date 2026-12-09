#pragma once

#include "ipc/stream_reader/base_stream_reader.hpp"

namespace ext_nanoarrow {

//! Memory the decoder can read aligned views from
struct AlignedBuffer;

//! Reads an IPC stream or file from a file handle, front to back
class IPCFileStreamReader final : public IPCStreamReader {
 public:
  //! The schema children are renamed as DuckDB names columns, unless asked not to
  IPCFileStreamReader(FileHandle handle, std::string path, bool name_like_columns = true);

  ArrowIpcMessageType ReadNextMessage() override;

  //! The record batches a trusted footer lists, zero for a stream
  idx_t RecordBatchBlockCount() const {
    return use_blocks ? blocks.size() - dictionary_block_count : 0;
  }

 private:
  //! Thrown when the file ends before a read is complete
  struct EndOfInput {};

  //! Reads exactly size bytes into ptr
  data_ptr_t ReadData(data_ptr_t ptr, idx_t size) override;
  bool DecodeHeader(idx_t message_header_size) override;
  void DecodeBody() override;
  nanoarrow::UniqueBuffer GetUniqueBuffer() override;

  //! Names children as DuckDB names columns, which the scan maps by name
  void OnBaseSchema(ArrowSchema& schema) override;
  void EnsureInputStreamAligned();
  //! Reads the footer of a file, which is the schema of record and lists its blocks. A
  //! footer that cannot be trusted leaves the reader on the stream the file carries
  void TryReadFooter();
  //! Decodes a footer window into a decoder, false when it is not valid
  static bool DecodeFooter(ArrowIpcDecoder& footer_decoder, ArrowBufferView window);
  //! The next message of the footer blocks, reading dictionaries before batches
  ArrowIpcMessageType ReadNextBlock();
  ArrowIpcMessageType ReadNextStreamMessage();
  //! The byte ranges of the body the projected columns read, merged, or false when the
  //! body is better read whole
  bool ProjectedRanges(ArrowIpcDecoder& body_decoder, ArrowError& body_error,
                       const_data_ptr_t base, idx_t body_size,
                       std::vector<std::pair<idx_t, idx_t>>& merged);
  //! Reads a body at an offset of the file, only the projected ranges when they are few
  std::shared_ptr<AlignedBuffer> ReadBodyAt(ArrowIpcDecoder& body_decoder,
                                            ArrowError& body_error, idx_t body_start,
                                            idx_t body_size);
  bool SupportsDeferredBodies() const override { return true; }
  nanoarrow::UniqueBuffer ReadDeferredBody(ArrowIpcDecoder& body_decoder,
                                           ArrowError& body_error,
                                           const DeferredBatch& batch,
                                           const_data_ptr_t& body) override;
  //! Rejects a message part that runs past the end of the file
  void CheckInFile(idx_t size);

  bool name_like_columns;
  FileHandle handle;
  std::string path;
  idx_t file_size = 0;
  idx_t offset = 0;
  //! The blocks of a trusted footer, the dictionary blocks first, empty without one
  std::vector<ArrowIpcFileBlock> blocks;
  idx_t next_block = 0;
  idx_t dictionary_block_count = 0;
  bool use_blocks = false;
  std::vector<uint8_t> message_header;
  std::shared_ptr<std::vector<uint8_t>> message_body;
  //! The zeroed buffer a row count reads in place of the bodies it skips
  std::shared_ptr<AlignedBuffer> zeroed_body;
};

}  // namespace ext_nanoarrow
