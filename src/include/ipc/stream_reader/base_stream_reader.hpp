//===----------------------------------------------------------------------===//
//                         DuckDB - nanoarrow
//
// ipc/stream_reader/base_stream_reader.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "nanoarrow/nanoarrow.hpp"
#include "nanoarrow/nanoarrow_ipc.hpp"

#include "compat.hpp"
#include "ipc/codecs.hpp"
#include "nanoarrow_errors.hpp"

namespace ext_nanoarrow {

struct ArrowIpcMessagePrefix {
  uint32_t continuation_token;
  int32_t metadata_size;
};

//! Makes a decode take the uncompressed path, which only does arithmetic on the header:
//! the views it gives have the lengths of the batch, not its values
struct CodecOverride {
  explicit CodecOverride(ArrowIpcDecoder& decoder)
      : decoder(decoder), saved(decoder.codec) {
    decoder.codec = NANOARROW_IPC_COMPRESSION_TYPE_NONE;
  }
  ~CodecOverride() { decoder.codec = saved; }
  ArrowIpcDecoder& decoder;
  ArrowIpcCompressionType saved;
};

//! Base IPC Reader
class IPCStreamReader {
 public:
  virtual ~IPCStreamReader() = default;
  IPCStreamReader() : decoder(NewDuckDBArrowDecoder()) {};
  //! Gets the output schema, which is the file schema with projection pushdown being
  //! considered
  const ArrowSchema* GetOutputSchema();
  //! Gets the next batch
  bool GetNextBatch(ArrowArray* out);
  //! The row count of the next batch, false at the end of the stream. Requires a row
  //! count only projection whose column reads nothing from the body
  bool NextBatchLength(int64_t& length);
  //! Whether the projection only counts rows and its column reads nothing from the body
  bool CountsWithoutBodies() const { return count_without_bodies; }
  //! Ends the stream after an error, so no other reader of it continues mid message
  void Abort() { finished = true; }
  //! Gets the unique buffer to get the next batch
  virtual nanoarrow::UniqueBuffer GetUniqueBuffer() {
    throw InternalException("IPCStreamReader::GetUniqueBuffer not implemented");
  };

  //! Sets the projection pushdown for this reader, by top level column index
  void SetColumnProjection(const std::vector<idx_t>& column_indexes);
  //! Declares that only the row counts of the batches are read, from the single projected
  //! column, so a body that is not needed to count can stay unread
  void SetRowCountOnly();
  //! Gets the base schema with no projection pushdown
  const ArrowSchema* GetBaseSchema();

  ArrowIpcMessageType ReadNextMessage(std::vector<ArrowIpcMessageType> expected_types,
                                      bool end_of_stream_ok = true);
  virtual ArrowIpcMessageType ReadNextMessage() {
    throw InternalException("IPCStreamReader::ReadNextMessage not implemented");
  }

 protected:
  virtual data_ptr_t ReadData(data_ptr_t ptr, idx_t size) {
    throw InternalException("IPCStreamReader::ReadData not implemented");
  }
  //! Decode Message is composed of 3 steps
  ArrowIpcMessageType DecodeMessage();
  //! 1. We decode the message metadata, and return the message_header_size
  idx_t DecodeMetadata();
  //! Validate and decode a complete header, returning true for end of stream
  bool DecodeHeaderBuffer(ArrowBufferView header);
  //! Decodes the schema message the decoder holds and prepares it for batches
  void DecodeSchema();
  //! Takes the schema of the footer the decoder decoded last, which files carry too
  void SchemaFromFooter();
  //! Called with the base schema as decoded, before the decoder is set up with it
  virtual void OnBaseSchema(ArrowSchema& schema) {}
  //! Prepares the decoder for batches of the base schema
  void SetSchema(const ArrowIpcDictionaryEncodings& dictionary_encodings);
  //! 2. We decode the message head, if message is finished we return true
  virtual bool DecodeHeader(idx_t message_header_size) {
    throw InternalException("IPCStreamReader::DecodeHead not implemented");
  }
  //! 3. We decode the message body
  virtual void DecodeBody() {
    throw InternalException("IPCStreamReader::DecodeBody not implemented");
  }

  bool HasProjection() const;
  //! Whether any projected column is dictionary encoded
  bool DictionariesNeeded() const { return dictionaries_needed; }
  //! Whether the decoder byte swaps buffers, which rewrites them outside the body
  bool NeedsEndianSwap() const;

  static ArrowBufferView AllocatedDataView(const_data_ptr_t data, int64_t size);

  static const char* MessageTypeString(ArrowIpcMessageType message_type);

  static int64_t CountFields(const ArrowSchema* schema);

  //! Keeps unaligned input headers alive in aligned storage for the decoder
  std::vector<uint8_t> aligned_header;
  ArrowError error{};
  nanoarrow::ipc::UniqueDecoder decoder{};
  //! The dictionaries of the stream, which the claim readers of one file share
  std::shared_ptr<nanoarrow::ipc::UniqueDictionaries> dictionaries =
      std::make_shared<nanoarrow::ipc::UniqueDictionaries>();
  //! The schema message endianness, which the decoder wipes before every message
  ArrowIpcEndianness stream_endianness = NANOARROW_IPC_ENDIANNESS_UNINITIALIZED;
  std::vector<int64_t> projected_fields;
  std::vector<idx_t> projected_column_indexes;
  bool count_without_bodies = false;
  bool dictionaries_needed = true;
  nanoarrow::UniqueSchema projected_schema;
  //! Schema without projection applied to it
  nanoarrow::UniqueSchema base_schema;

  //! Information on current buffer
  data_ptr_t cur_ptr{};
  int64_t cur_size{};

  bool finished{false};

  ArrowIpcMessagePrefix message_prefix{};
  static constexpr uint32_t kContinuationToken = 0xFFFFFFFF;
};

}  // namespace ext_nanoarrow
