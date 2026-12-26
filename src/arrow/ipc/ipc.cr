require "arrow-array"
require "arrow-select"
require "arrow-file"
require "flatbuffers"
require "./options"
require "./wire"
require "./compression"
require "./message"
require "./views"
require "./layouts"
require "./byte_order"
require "./projection"
require "./codec"

# Apache Arrow columnar data platform for Crystal.
module Arrow
  # Official Apache Arrow IPC Stream Format & Arrow IPC File (Feather v2) Format
  # encoder and decoder using `flatbuffers.cr`.
  #
  # Wire format compliance:
  # - **Stream format**: `0xFFFFFFFF` continuation marker + 4-byte LE padded metadata
  #   length + Flatbuffers `Message` (version `V5`, `Schema` / `RecordBatch`,
  #   `bodyLength`) padded to 8-byte alignment + 8-byte aligned body buffers,
  #   terminated by `0xFFFFFFFF 0x00000000` EOS marker.
  # - **File format (`.arrow` / `.feather`)**: `"ARROW1\0\0"` 8-byte header magic +
  #   encapsulated stream messages + EOS marker + Flatbuffers `Footer` (version `V5`,
  #   `Schema`, `recordBatches` `Block` structs) + 4-byte LE footer length +
  #   `"ARROW1"` 6-byte trailing magic.
  #
  # ```
  # require "arrow-ipc"
  #
  # schema = Arrow::Schema.new([Arrow::Field.new("x", Arrow::DataType.int64)])
  # col = Arrow::Int64Array.from_values([10_i64, 20_i64, 30_i64])
  # batch = Arrow::RecordBatch.new(schema, [col] of Arrow::ColumnArray)
  # begin
  #   bytes = Arrow::IPC.encode_stream(schema, [batch])
  #   decoded_schema, decoded_batches = Arrow::IPC.decode_stream(bytes)
  #   begin
  #     puts decoded_schema.fields[0].name # => "x"
  #     puts decoded_batches[0].row_count  # => 3
  #   ensure
  #     decoded_batches.each(&.release)
  #   end
  # ensure
  #   batch.release
  # end
  # ```
  module IPC
    extend self

    # :nodoc:
    alias FlatBuffers = ::FlatBuffers

    # Arrow IPC v5 encapsulated message continuation marker (`0xFFFFFFFF`).
    CONTINUATION_MARKER = 0xFFFFFFFF_u32
    # Arrow IPC end-of-stream marker (`0xFFFFFFFF` followed by 4 zero bytes).
    EOS_MARKER = Bytes[0xFF_u8, 0xFF_u8, 0xFF_u8, 0xFF_u8, 0x00_u8, 0x00_u8, 0x00_u8, 0x00_u8]
    # Six-byte Arrow IPC file trailing magic bytes (`"ARROW1"`).
    FILE_MAGIC = Bytes[0x41_u8, 0x52_u8, 0x52_u8, 0x4F_u8, 0x57_u8, 0x31_u8]
    # Eight-byte Arrow IPC file header magic (`"ARROW1\0\0"`).
    FILE_HEADER_MAGIC = Bytes[0x41_u8, 0x52_u8, 0x52_u8, 0x4F_u8, 0x57_u8, 0x31_u8, 0x00_u8, 0x00_u8]
    # Eight zero bytes used to pad buffers and metadata to 8-byte alignment.
    ZERO_PADDING_8 = Bytes[0_u8, 0_u8, 0_u8, 0_u8, 0_u8, 0_u8, 0_u8, 0_u8]

    # Arrow `Schema.fbs` `MetadataVersion::V1` (`0`).
    METADATA_VERSION_V1 = 0_i16
    # Arrow `Schema.fbs` `MetadataVersion::V2` (`1`).
    METADATA_VERSION_V2 = 1_i16
    # Arrow `Schema.fbs` `MetadataVersion::V3` (`2`).
    METADATA_VERSION_V3 = 2_i16
    # Arrow `Schema.fbs` `MetadataVersion::V4` (`3`).
    METADATA_VERSION_V4 = 3_i16
    # Arrow `Schema.fbs` `MetadataVersion::V5` (`4`).
    METADATA_VERSION_V5 = 4_i16

    # Arrow `Schema.fbs` `Endianness::Little` (`0`).
    ENDIANNESS_LITTLE = 0_i16
    # Arrow `Schema.fbs` `Endianness::Big` (`1`).
    ENDIANNESS_BIG = 1_i16

    # Arrow `Schema.fbs` `Precision::HALF` (`0`, 16-bit float).
    PRECISION_HALF = 0_i16
    # Arrow `Schema.fbs` `Precision::SINGLE` (`1`, 32-bit float).
    PRECISION_SINGLE = 1_i16
    # Arrow `Schema.fbs` `Precision::DOUBLE` (`2`, 64-bit float).
    PRECISION_DOUBLE = 2_i16

    # Arrow `Schema.fbs` `DateUnit::DAY` (`0`, days since UNIX epoch).
    DATE_UNIT_DAY = 0_i16
    # Arrow `Schema.fbs` `DateUnit::MILLISECOND` (`1`, milliseconds since UNIX epoch).
    DATE_UNIT_MILLISECOND = 1_i16

    # Arrow `Schema.fbs` `TimeUnit::SECOND` (`0`).
    TIME_UNIT_SECOND = 0_i16
    # Arrow `Schema.fbs` `TimeUnit::MILLISECOND` (`1`).
    TIME_UNIT_MILLISECOND = 1_i16
    # Arrow `Schema.fbs` `TimeUnit::MICROSECOND` (`2`).
    TIME_UNIT_MICROSECOND = 2_i16
    # Arrow `Schema.fbs` `TimeUnit::NANOSECOND` (`3`).
    TIME_UNIT_NANOSECOND = 3_i16

    # Arrow `Schema.fbs` `IntervalUnit::YEAR_MONTH` (`0`).
    INTERVAL_UNIT_YEAR_MONTH = 0_i16
    # Arrow `Schema.fbs` `IntervalUnit::DAY_TIME` (`1`).
    INTERVAL_UNIT_DAY_TIME = 1_i16
    # Arrow `Schema.fbs` `IntervalUnit::MONTH_DAY_NANO` (`2`).
    INTERVAL_UNIT_MONTH_DAY_NANO = 2_i16

    # Arrow `Schema.fbs` `Type::NONE` union discriminator (`0`).
    ARROW_TYPE_NONE = 0_u8
    # Arrow `Schema.fbs` `Type::Null` union discriminator (`1`).
    ARROW_TYPE_NULL = 1_u8
    # Arrow `Schema.fbs` `Type::Int` union discriminator (`2`).
    ARROW_TYPE_INT = 2_u8
    # Arrow `Schema.fbs` `Type::FloatingPoint` union discriminator (`3`).
    ARROW_TYPE_FLOATING_POINT = 3_u8
    # Arrow `Schema.fbs` `Type::Binary` union discriminator (`4`).
    ARROW_TYPE_BINARY = 4_u8
    # Arrow `Schema.fbs` `Type::Utf8` union discriminator (`5`).
    ARROW_TYPE_UTF8 = 5_u8
    # Arrow `Schema.fbs` `Type::Bool` union discriminator (`6`).
    ARROW_TYPE_BOOL = 6_u8
    # Arrow `Schema.fbs` `Type::Decimal` union discriminator (`7`).
    ARROW_TYPE_DECIMAL = 7_u8
    # Arrow `Schema.fbs` `Type::Date` union discriminator (`8`).
    ARROW_TYPE_DATE = 8_u8
    # Arrow `Schema.fbs` `Type::Time` union discriminator (`9`).
    ARROW_TYPE_TIME = 9_u8
    # Arrow `Schema.fbs` `Type::Timestamp` union discriminator (`10`).
    ARROW_TYPE_TIMESTAMP = 10_u8
    # Arrow `Schema.fbs` `Type::Interval` union discriminator (`11`).
    ARROW_TYPE_INTERVAL = 11_u8
    # Arrow `Schema.fbs` `Type::List` union discriminator (`12`).
    ARROW_TYPE_LIST = 12_u8
    # Arrow `Schema.fbs` `Type::Struct_` union discriminator (`13`).
    ARROW_TYPE_STRUCT = 13_u8
    # Arrow `Schema.fbs` `Type::Union` union discriminator (`14`).
    ARROW_TYPE_UNION = 14_u8
    # Arrow `Schema.fbs` `Type::FixedSizeBinary` union discriminator (`15`).
    ARROW_TYPE_FIXED_SIZE_BINARY = 15_u8
    # Arrow `Schema.fbs` `Type::FixedSizeList` union discriminator (`16`).
    ARROW_TYPE_FIXED_SIZE_LIST = 16_u8
    # Arrow `Schema.fbs` `Type::Map` union discriminator (`17`).
    ARROW_TYPE_MAP = 17_u8
    # Arrow `Schema.fbs` `Type::Duration` union discriminator (`18`).
    ARROW_TYPE_DURATION = 18_u8
    # Arrow `Schema.fbs` `Type::LargeBinary` union discriminator (`19`).
    ARROW_TYPE_LARGE_BINARY = 19_u8
    # Arrow `Schema.fbs` `Type::LargeUtf8` union discriminator (`20`).
    ARROW_TYPE_LARGE_UTF8 = 20_u8
    # Arrow `Schema.fbs` `Type::LargeList` union discriminator (`21`).
    ARROW_TYPE_LARGE_LIST = 21_u8
    # Arrow `Schema.fbs` `Type::RunEndEncoded` union discriminator (`22`).
    ARROW_TYPE_RUN_END_ENCODED = 22_u8
    # Arrow `Schema.fbs` `Type::BinaryView` union discriminator (`23`).
    ARROW_TYPE_BINARY_VIEW = 23_u8
    # Arrow `Schema.fbs` `Type::Utf8View` union discriminator (`24`).
    ARROW_TYPE_UTF8_VIEW = 24_u8
    # Arrow `Schema.fbs` `Type::ListView` union discriminator (`25`).
    ARROW_TYPE_LIST_VIEW = 25_u8
    # Arrow `Schema.fbs` `Type::LargeListView` union discriminator (`26`).
    ARROW_TYPE_LARGE_LIST_VIEW = 26_u8

    # Arrow `Schema.fbs` `UnionMode::Sparse` (`0`).
    UNION_MODE_SPARSE = 0_i16
    # Arrow `Schema.fbs` `UnionMode::Dense` (`1`).
    UNION_MODE_DENSE = 1_i16

    # Arrow `Message.fbs` `MessageHeader::NONE` union discriminator (`0`).
    MESSAGE_HEADER_NONE = 0_u8
    # Arrow `Message.fbs` `MessageHeader::Schema` union discriminator (`1`).
    MESSAGE_HEADER_SCHEMA = 1_u8
    # Arrow `Message.fbs` `MessageHeader::DictionaryBatch` union discriminator (`2`).
    MESSAGE_HEADER_DICTIONARY_BATCH = 2_u8
    # Arrow `Message.fbs` `MessageHeader::RecordBatch` union discriminator (`3`).
    MESSAGE_HEADER_RECORD_BATCH = 3_u8

    # Optional mixin for off-GC or growable byte buffers that expose a contiguous
    # writable slice so `Arrow::IPC::WireCodec` can encode directly into them with
    # zero intermediate copies.
    module DirectWritableBuffer
      # Returns a contiguous writable byte slice with at least `min_bytes` available.
      abstract def writable_slice(min_bytes : Int32) : Bytes

      # Advances the buffer's written length by `n` bytes after writing into `#writable_slice`.
      abstract def advance(n : Int32) : Nil
    end

    # Arrow `FieldNode` struct (16 bytes, align 8) describing a column array's
    # element count and null count inside a `RecordBatch` Flatbuffer.
    #
    # ```
    # node = Arrow::IPC::FieldNode.new(length: 100_i64, null_count: 2_i64)
    # node.length     # => 100
    # node.null_count # => 2
    # ```
    struct FieldNode
      # Number of logical elements (values) in the array.
      getter length : Int64
      # Number of null values in the array.
      getter null_count : Int64

      # Creates a `FieldNode` with the given `length` and `null_count`.
      def initialize(@length : Int64, @null_count : Int64)
      end
    end

    # Arrow `Buffer` struct (16 bytes, align 8) locating a single data buffer
    # relative to the start of a `RecordBatch` message body.
    #
    # ```
    # buf = Arrow::IPC::BufferMeta.new(offset: 0_i64, length: 64_i64)
    # buf.offset # => 0
    # buf.length # => 64
    # ```
    struct BufferMeta
      # Relative byte offset from the start of the message body.
      getter offset : Int64
      # Unpadded byte length of the buffer data.
      getter length : Int64

      # Creates a `BufferMeta` with the given body-relative `offset` and `length`.
      def initialize(@offset : Int64, @length : Int64)
      end
    end

    # Arrow `File.fbs` `Block` struct (24 bytes, align 8) recording the file
    # position and lengths of an encapsulated message in an Arrow IPC File.
    #
    # ```
    # block = Arrow::IPC::Block.new(offset: 256_i64, metadata_length: 128, body_length: 512_i64)
    # block.offset # => 256
    # ```
    struct Block
      # Byte offset of the encapsulated message from the start of the file.
      getter offset : Int64
      # Byte length of the encapsulated message header (including prefix and padding).
      getter metadata_length : Int32
      # Byte length of the 8-byte-aligned message body.
      getter body_length : Int64

      # Creates a `Block` entry with the given file `offset`, `metadata_length`, and `body_length`.
      def initialize(@offset : Int64, @metadata_length : Int32, @body_length : Int64)
      end
    end

    # Decoded Arrow IPC File `Footer` containing the file format version,
    # `Arrow::Schema`, dictionary blocks, and record batch blocks.
    #
    # ```
    # footer = Arrow::IPC::FileReader.read_footer(io)
    # puts footer.version
    # puts footer.record_batches.size
    # ```
    struct Footer
      # Arrow IPC `MetadataVersion` integer (e.g. `METADATA_VERSION_V5`).
      getter version : Int16
      # Schema shared by all record batches in the file.
      getter schema : Arrow::Schema
      # Dictionary batch block descriptors stored in the file.
      getter dictionaries : Array(Block)
      # Record batch block descriptors stored in the file.
      getter record_batches : Array(Block)

      # Creates a `Footer` with the given `version`, `schema`, `dictionaries`, and `record_batches`.
      def initialize(
        @version : Int16,
        @schema : Arrow::Schema,
        @dictionaries : Array(Block),
        @record_batches : Array(Block),
      )
      end
    end

    # Re-raises the errors malformed FlatBuffers, lengths, or truncated input trigger
    # as `Arrow::Error`. Other failures of the caller's `IO` pass through.
    protected def wrap_decode_errors(&)
      yield
    rescue ex : IO::EOFError
      raise Error.new("Truncated Arrow IPC data: #{ex.message}", cause: ex)
    rescue ex : ::FlatBuffers::Error | IndexError | OverflowError | ArgumentError
      raise Error.new("Malformed Arrow IPC data: #{ex.message}", cause: ex)
    end

    # Rounds `n` up to the next 8-byte boundary as required by Arrow IPC alignment.
    @[AlwaysInline]
    def align8(n : Int64) : Int64
      (n + 7_i64) & ~7_i64
    end

    # Encodes a `Schema` and `RecordBatch`es into an Apache Arrow IPC Stream byte buffer.
    def encode_stream(
      schema : Arrow::Schema,
      batches : Array(Arrow::RecordBatch),
      pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      options : WriteOptions = WriteOptions.new,
    ) : Bytes
      StreamWriter.encode_stream(schema, batches, pool, options)
    end

    # Decodes an Apache Arrow IPC Stream byte buffer into `{Schema, Array(RecordBatch)}`.
    def decode_stream(
      bytes : Bytes,
      pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
    ) : {Arrow::Schema, Array(Arrow::RecordBatch)}
      StreamReader.decode_stream(bytes, pool)
    end

    # Encodes `schema` as an encapsulated Apache Arrow IPC v5 Schema message:
    # `[0xFF, 0xFF, 0xFF, 0xFF]` + `uint32_le(padded_len)` + 8-byte-aligned
    # Flatbuffer `Message(Schema)`.
    #
    # Used for Arrow Flight `FlightInfo.schema`, Flight SQL
    # `ActionCreatePreparedStatementResult.{dataset_schema, parameter_schema}`,
    # and `CommandGetTables` `table_schema` column values.
    #
    # By default describes dictionary-encoded fields as plain ones, to match
    # `#encode_record_batch_parts`. Use `MessageEncoder` to keep them.
    def encode_schema_message(schema : Arrow::Schema, options : WriteOptions = WriteOptions.new(dictionaries: false)) : Bytes
      message = Message.new(:schema, encode_schema_flatbuffer(schema, options))
      buf = Bytes.new(message.size.to_i32)
      message.write_to(buf.to_unsafe)
      buf
    end

    # Encodes `schema` as a raw Flatbuffer `Message(Schema)` (without
    # continuation marker or length prefix), matching Arrow Flight
    # `FlightData.data_header`. Treats dictionaries like `#encode_schema_message`.
    def encode_schema_flatbuffer(schema : Arrow::Schema, options : WriteOptions = WriteOptions.new(dictionaries: false)) : Bytes
      MetadataCodec.encode_schema_message(schema, WireField.for_writing(schema, options))
    end

    # Encodes `batch` into `{raw_flatbuffer_message, aligned_data_body}`
    # matching Arrow Flight `FlightData.{data_header, data_body}`.
    # Dictionary-encoded columns are written as plain ones; use `MessageEncoder` to
    # keep them.
    def encode_record_batch_parts(
      batch : Arrow::RecordBatch,
      pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      compression : Compression = :none,
    ) : {Bytes, Bytes}
      WireCodec.with_batch_message(batch, pool, compression) { |message| {message.header, message.body} }
    end

    # Decodes an Arrow IPC `Schema` from either:
    # - Encapsulated IPC v5 (`0xFFFFFFFF` + `int32_le(len)` + Flatbuffer `Message(Schema)`)
    # - Encapsulated IPC v4 (`int32_le(len)` + Flatbuffer `Message(Schema)`)
    # - Raw Flatbuffer `Message(Schema)` (e.g. `FlightData.data_header`)
    def decode_schema_message(bytes : Bytes) : Arrow::Schema
      wrap_decode_errors { MetadataCodec.parse_schema_message(WireCodec.unwrap_message_table(bytes)) }
    end

    # Decodes a `RecordBatch` from Arrow Flight `FlightData.{data_header, data_body}`.
    # Accepts both raw Flatbuffer `Message(RecordBatch)` and encapsulated IPC framing.
    # Raises `Arrow::Error` when `schema` came from `#decode_schema_message` and has
    # dictionary-encoded fields, because their dictionary batches are not available here;
    # use `MessageDecoder` for those.
    def decode_record_batch_parts(
      header_fb : Bytes,
      body : Bytes,
      schema : Arrow::Schema,
      pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
    ) : Arrow::RecordBatch
      wrap_decode_errors do
        WireCodec.decode_record_batch_message(WireCodec.unwrap_message_table(header_fb), Body.new(body), schema, pool)
      end
    end

    # Inspects the `Message.header_type` discriminator from a raw or encapsulated
    # Arrow IPC Flatbuffer `Message`, returning `nil` if `bytes` is empty or invalid.
    def message_header_type(bytes : Bytes) : UInt8?
      return nil if bytes.size < 4
      WireCodec.unwrap_message_table(bytes).get_u8(1, 0_u8)
    rescue
      nil
    end

    # Flatbuffers metadata encoder/decoder for Arrow `Schema`, `Message`, `RecordBatch`, and `Footer`.
    #
    # ```
    # fb = Arrow::IPC::MetadataCodec.encode_schema_message(schema)
    # decoded = Arrow::IPC.decode_schema_message(fb)
    # ```
    module MetadataCodec
      extend self

      # Encodes `schema` into a raw Flatbuffer `Message(Schema)` byte slice, with
      # dictionary-encoded fields described as plain ones.
      def encode_schema_message(schema : Arrow::Schema) : Bytes
        encode_schema_message(schema, WireField.for_writing(schema, WriteOptions.new(dictionaries: false)))
      end

      # :nodoc:
      def encode_schema_message(schema : Arrow::Schema, wires : Array(WireField)) : Bytes
        fb = FlatBuffers::Builder.new(256)
        schema_off = build_schema(fb, schema, wires)

        fb.start_object(5)
        fb.add_i16(0, METADATA_VERSION_V5, 0_i16)
        fb.add_u8(1, MESSAGE_HEADER_SCHEMA, 0_u8)
        fb.add_uoffset(2, schema_off)
        fb.add_i64(3, 0_i64, 0_i64)
        msg_off = fb.end_object
        fb.finish(msg_off)
      end

      # Encodes a `Message(RecordBatch)` Flatbuffer from `row_count`, `nodes`,
      # `buffers`, and total padded `body_length`.
      def encode_record_batch_message(
        row_count : Int64,
        nodes : Array(FieldNode),
        buffers : Array(BufferMeta),
        body_length : Int64,
      ) : Bytes
        fb = FlatBuffers::Builder.new(256 + nodes.size * 16 + buffers.size * 16)
        msg_off = build_record_batch_message(fb, row_count, nodes, buffers, body_length)
        fb.finish(msg_off)
      end

      # Encodes the `Message` for a record batch, or for the values of dictionary
      # `dictionary_id` when given.
      # :nodoc:
      def encode_batch_message(
        row_count : Int64,
        nodes : Array(FieldNode),
        buffers : Array(BufferMeta),
        body_length : Int64,
        compression : Compression,
        dictionary_id : Int64? = nil,
        delta : Bool = false,
      ) : Bytes
        fb = FlatBuffers::Builder.new(256 + nodes.size * 16 + buffers.size * 16)
        fb.finish(build_record_batch_message(fb, row_count, nodes, buffers, body_length, compression, dictionary_id, delta))
      end

      private def build_record_batch_message(
        fb : FlatBuffers::Builder,
        row_count : Int64,
        nodes : Array(FieldNode),
        buffers : Array(BufferMeta),
        body_length : Int64,
        compression : Compression = :none,
        dictionary_id : Int64? = nil,
        delta : Bool = false,
      ) : UInt32
        # Build buffers vector (Buffer struct: 16 bytes, align 8)
        fb.start_vector(16, buffers.size, 8)
        (buffers.size - 1).downto(0) do |i|
          b = buffers.to_unsafe[i]
          fb.place_i64(b.length)
          fb.place_i64(b.offset)
        end
        buffers_vec = fb.end_vector(buffers.size)

        # Build nodes vector (FieldNode struct: 16 bytes, align 8)
        fb.start_vector(16, nodes.size, 8)
        (nodes.size - 1).downto(0) do |i|
          n = nodes.to_unsafe[i]
          fb.place_i64(n.null_count)
          fb.place_i64(n.length)
        end
        nodes_vec = fb.end_vector(nodes.size)

        # BodyCompression table: slot 0=codec, slot 1=method (0: per buffer)
        compression_off = 0_u32
        unless compression.none?
          fb.start_object(2)
          fb.add_u8(0, 1_u8, 0_u8) if compression.zstd?
          compression_off = fb.end_object
        end

        # RecordBatch table: slot 0=length, slot 1=nodes, slot 2=buffers, slot 3=compression
        fb.start_object(5)
        fb.add_i64(0, row_count, 0_i64)
        fb.add_uoffset(1, nodes_vec)
        fb.add_uoffset(2, buffers_vec)
        fb.add_uoffset(3, compression_off) unless compression.none?
        header_off = fb.end_object
        header_type = MESSAGE_HEADER_RECORD_BATCH

        if dictionary_id
          # DictionaryBatch table: slot 0=id, slot 1=data, slot 2=isDelta
          fb.start_object(3)
          fb.add_i64(0, dictionary_id, 0_i64)
          fb.add_uoffset(1, header_off)
          fb.add_bool(2, delta, false)
          header_off = fb.end_object
          header_type = MESSAGE_HEADER_DICTIONARY_BATCH
        end

        # Message table: slot 0=version, slot 1=header_type, slot 2=header, slot 3=bodyLength
        fb.start_object(5)
        fb.add_i16(0, METADATA_VERSION_V5, 0_i16)
        fb.add_u8(1, header_type, 0_u8)
        fb.add_uoffset(2, header_off)
        fb.add_i64(3, body_length, 0_i64)
        fb.end_object
      end

      # Encodes an Arrow IPC File `Footer` Flatbuffer containing `schema`,
      # `dictionaries`, and `record_batches`.
      def encode_footer(
        schema : Arrow::Schema,
        dictionaries : Array(Block),
        record_batches : Array(Block),
        wires : Array(WireField) = WireField.for_writing(schema, WriteOptions.new(dictionaries: false)),
      ) : Bytes
        fb = FlatBuffers::Builder.new(512 + record_batches.size * 24)
        schema_off = build_schema(fb, schema, wires)
        dicts_vec = build_block_vector(fb, dictionaries)
        batches_vec = build_block_vector(fb, record_batches)

        # Footer table: slot 0=version, slot 1=schema, slot 2=dictionaries, slot 3=recordBatches
        fb.start_object(5)
        fb.add_i16(0, METADATA_VERSION_V5, 0_i16)
        fb.add_uoffset(1, schema_off)
        fb.add_uoffset(2, dicts_vec)
        fb.add_uoffset(3, batches_vec)
        footer_off = fb.end_object

        fb.finish(footer_off)
      end

      # Decodes an Arrow IPC File `Footer` from raw Flatbuffer `bytes`.
      def parse_footer(bytes : Bytes) : Footer
        IPC.wrap_decode_errors { parse_footer_table(bytes) }
      end

      # Returns the metadata version of a `Message` or `Footer`. Raises for versions
      # before 4, whose buffers are laid out differently, and for ones not yet defined.
      protected def checked_version(table : FlatBuffers::Table) : Int16
        version = table.get_i16(0, METADATA_VERSION_V1)
        return version if METADATA_VERSION_V4 <= version <= METADATA_VERSION_V5
        raise UnsupportedError.new("Unsupported Arrow IPC metadata version V#{version.to_i32 + 1}")
      end

      # Returns the body codec of a message from Arrow 0.17, which named it in the custom
      # metadata of the message instead of the record batch.
      protected def legacy_codec(message : FlatBuffers::Table, version : Int16) : Int8?
        return nil unless version == METADATA_VERSION_V4
        message.get_table_vector(4).each do |entry|
          next unless entry.get_string(0) == "ARROW:experimental_compression"
          case name = entry.get_string(1).try(&.downcase)
          when "lz4", "lz4_frame"      then return BodyDecompressor::LZ4_FRAME
          when "zstd"                  then return BodyDecompressor::ZSTD
          when nil, "", "uncompressed" then return nil
          else                              raise UnsupportedError.new("Unsupported Arrow IPC body compression codec #{name.inspect}")
          end
        end
        nil
      end

      private def parse_footer_table(bytes : Bytes) : Footer
        tbl = FlatBuffers::Table.root(bytes)
        # Some files from before Arrow 1.0 leave the version out, so only their messages tell.
        version = tbl.get_i16(0, METADATA_VERSION_V1)
        checked_version(tbl) if version > METADATA_VERSION_V5
        schema_tbl = tbl.get_table(1) || raise Error.new("Arrow IPC Footer missing schema")
        schema = parse_schema(schema_tbl)
        dicts = parse_block_vector(tbl, 2)
        batches = parse_block_vector(tbl, 3)
        Footer.new(version, schema, dicts, batches)
      end

      # Decodes an `Arrow::Schema` from a Flatbuffer `Message(Schema)` `table`.
      protected def parse_schema_message(table : FlatBuffers::Table) : Arrow::Schema
        header_type = table.get_u8(1, 0_u8)
        unless header_type == MESSAGE_HEADER_SCHEMA
          raise Error.new("Expected Arrow IPC Schema message (1), got header_type=#{header_type}")
        end
        checked_version(table)
        parse_schema(table.get_table(2) || raise Error.new("Arrow IPC Schema message missing header table"))
      end

      # Decodes an `Arrow::Schema` from a Flatbuffer `Schema` `table`.
      #
      # Dictionary-encoded fields get type `dictionary(int32, value_type)`. The result
      # remembers the wire layout, so pass it unchanged when decoding record batches.
      def parse_schema(table : FlatBuffers::Table) : Arrow::Schema
        IPC.wrap_decode_errors do
          endianness = table.get_i16(0, ENDIANNESS_LITTLE)
          unless endianness == ENDIANNESS_LITTLE || endianness == ENDIANNESS_BIG
            raise UnsupportedError.new("Unsupported Arrow IPC endianness #{endianness}")
          end

          budget = ParseBudget.new(table.bytes.size)
          wires = [] of WireField
          fields = table.get_table_vector(1).map do |ft|
            field, wire = parse_field(ft, budget, 0)
            wires << wire
            field
          end
          metadata = parse_key_value_vector(table, 2, budget)
          WireSchema.new(fields, metadata, wires, budget.dictionaries, big_endian: endianness == ENDIANNESS_BIG)
        end
      end

      # Deepest accepted nesting of schema fields.
      MAX_FIELD_DEPTH = 64

      # Caps the work spent expanding a schema. FlatBuffers may point at the same
      # table many times, so a tiny hostile payload can describe a huge schema.
      private class ParseBudget
        getter dictionaries = {} of Int64 => {Arrow::DataType, WireField}
        @remaining : Int64

        # `payload_bytes` is the size of the FlatBuffer. A little sharing is legitimate.
        def initialize(payload_bytes : Int32)
          @remaining = 65_536_i64 + payload_bytes.to_i64 * 8
        end

        def spend(bytes : Int32) : Nil
          # No real field or metadata entry takes fewer than 16 bytes on the wire.
          @remaining -= Math.max(bytes, 16)
          raise Error.new("Arrow IPC schema is too large once expanded") if @remaining < 0
        end
      end

      # Parses a Flatbuffer `RecordBatch` `table` into `{row_count, nodes, buffers}`.
      def parse_record_batch_meta(
        table : FlatBuffers::Table,
      ) : {Int64, Array(FieldNode), Array(BufferMeta)}
        row_count = table.get_i64(0, 0_i64)

        nodes = if info = table.vector_info(1, elem_size: 16)
                  data_pos, len = info
                  Array(FieldNode).new(len) do |i|
                    pos = data_pos + i * 16
                    FieldNode.new(table.read_i64(pos), table.read_i64(pos + 8))
                  end
                else
                  [] of FieldNode
                end

        buffers = if info = table.vector_info(2, elem_size: 16)
                    data_pos, len = info
                    Array(BufferMeta).new(len) do |i|
                      pos = data_pos + i * 16
                      BufferMeta.new(table.read_i64(pos), table.read_i64(pos + 8))
                    end
                  else
                    [] of BufferMeta
                  end

        {row_count, nodes, buffers}
      rescue ex : ::FlatBuffers::Error | IndexError
        raise Error.new("Malformed Arrow IPC data: #{ex.message}", cause: ex)
      end

      # Parses the optional `variadicBufferCounts` vector (used by `BinaryView`
      # and `Utf8View` columns) from a Flatbuffer `RecordBatch` `table`.
      def parse_variadic_buffer_counts(table : FlatBuffers::Table) : Array(Int64)
        if info = table.vector_info(4, elem_size: 8)
          data_pos, len = info
          Array(Int64).new(len) do |i|
            table.read_i64(data_pos + i * 8)
          end
        else
          [] of Int64
        end
      rescue ex : ::FlatBuffers::Error | IndexError
        raise Error.new("Malformed Arrow IPC data: #{ex.message}", cause: ex)
      end

      private def build_schema(fb : FlatBuffers::Builder, schema : Arrow::Schema, wires : Array(WireField)) : UInt32
        field_offsets = schema.fields.map_with_index { |f, i| build_field(fb, f, wires[i]) }
        fields_vec = fb.create_offset_vector(field_offsets)
        meta_vec = build_key_value_vector(fb, schema.metadata)

        fb.start_object(4)
        fb.add_i16(0, ENDIANNESS_LITTLE, ENDIANNESS_LITTLE)
        fb.add_uoffset(1, fields_vec)
        fb.add_uoffset(2, meta_vec) if meta_vec != 0_u32
        fb.end_object
      end

      # `wire` says whether a dictionary type is kept. Otherwise it is written as its
      # value type, so that consumers need no DictionaryBatch preamble.
      private def build_field(fb : FlatBuffers::Builder, field : Arrow::Field, wire : WireField) : UInt32
        dt = WireField.plain_type(field.data_type)

        child_wires = dt.map? ? wire.children[0].children : wire.children
        child_offsets = (dt.child_fields || [] of Arrow::Field).map_with_index do |child, i|
          build_field(fb, child, child_wires[i])
        end
        child_offsets = [build_map_entries(fb, child_offsets)] if dt.map?
        children_vec = fb.create_offset_vector(child_offsets)

        type_disc, type_off = build_arrow_type(fb, dt)
        name_off = fb.create_string(field.name)
        meta_vec = build_key_value_vector(fb, field.metadata)
        dictionary_off = 0_u32
        if id = wire.dictionary_id
          _, index_off = build_arrow_type(fb, wire.index_type)
          # DictionaryEncoding table: slot 0=id, slot 1=indexType, slot 2=isOrdered
          fb.start_object(4)
          fb.add_i64(0, id, 0_i64)
          fb.add_uoffset(1, index_off)
          fb.add_bool(2, wire.ordered?, false)
          dictionary_off = fb.end_object
        end

        # Field table:
        # 0: name, 1: nullable, 2: type_type, 3: type, 4: dictionary, 5: children, 6: custom_metadata
        fb.start_object(7)
        fb.add_uoffset(0, name_off)
        fb.add_bool(1, field.nullable?, false)
        fb.add_u8(2, type_disc, 0_u8)
        fb.add_uoffset(3, type_off)
        fb.add_uoffset(4, dictionary_off) if dictionary_off != 0_u32
        fb.add_uoffset(5, children_vec)
        fb.add_uoffset(6, meta_vec) if meta_vec != 0_u32
        fb.end_object
      end

      # Wraps the key and value fields of a map in the struct the format asks for.
      private def build_map_entries(fb : FlatBuffers::Builder, children : Array(UInt32)) : UInt32
        children_vec = fb.create_offset_vector(children)
        fb.start_object(0)
        type_off = fb.end_object
        name_off = fb.create_string("entries")
        fb.start_object(7)
        fb.add_uoffset(0, name_off)
        fb.add_bool(1, false, false)
        fb.add_u8(2, ARROW_TYPE_STRUCT, 0_u8)
        fb.add_uoffset(3, type_off)
        fb.add_uoffset(5, children_vec)
        fb.end_object
      end

      private def build_arrow_type(fb : FlatBuffers::Builder, dt : Arrow::DataType) : {UInt8, UInt32}
        case dt.kind
        when .null?
          fb.start_object(0)
          {ARROW_TYPE_NULL, fb.end_object}
        when .boolean?
          fb.start_object(0)
          {ARROW_TYPE_BOOL, fb.end_object}
        when .int8?
          build_int_type(fb, 8, true)
        when .int16?
          build_int_type(fb, 16, true)
        when .int32?
          build_int_type(fb, 32, true)
        when .int64?
          build_int_type(fb, 64, true)
        when .uint8?
          build_int_type(fb, 8, false)
        when .uint16?
          build_int_type(fb, 16, false)
        when .uint32?
          build_int_type(fb, 32, false)
        when .uint64?
          build_int_type(fb, 64, false)
        when .float16?
          fb.start_object(1)
          fb.add_i16(0, PRECISION_HALF, 0_i16)
          {ARROW_TYPE_FLOATING_POINT, fb.end_object}
        when .float32?
          fb.start_object(1)
          fb.add_i16(0, PRECISION_SINGLE, 0_i16)
          {ARROW_TYPE_FLOATING_POINT, fb.end_object}
        when .float64?
          fb.start_object(1)
          fb.add_i16(0, PRECISION_DOUBLE, 0_i16)
          {ARROW_TYPE_FLOATING_POINT, fb.end_object}
        when .utf8_view?
          # Encoded as standard Arrow Utf8 (32-bit offsets + data) for maximum interop.
          fb.start_object(0)
          {ARROW_TYPE_UTF8, fb.end_object}
        when .binary_view?
          fb.start_object(0)
          {ARROW_TYPE_BINARY, fb.end_object}
        when .date32?
          # Schema.fbs: Date.unit defaults to MILLISECOND (1), so DAY (0) must be written explicitly.
          fb.start_object(1)
          fb.add_i16(0, DATE_UNIT_DAY, DATE_UNIT_MILLISECOND)
          {ARROW_TYPE_DATE, fb.end_object}
        when .date64?
          fb.start_object(1)
          fb.add_i16(0, DATE_UNIT_MILLISECOND, DATE_UNIT_MILLISECOND)
          {ARROW_TYPE_DATE, fb.end_object}
        when .time32?, .time64?
          unit = to_arrow_time_unit(dt.time_unit || Arrow::TimeUnit::Nanosecond)
          fb.start_object(2)
          fb.add_i16(0, unit, TIME_UNIT_MILLISECOND)
          fb.add_i32(1, dt.kind.time32? ? 32 : 64, 32)
          {ARROW_TYPE_TIME, fb.end_object}
        when .timestamp?
          tz_off = (tz = dt.timezone) ? fb.create_string(tz) : 0_u32
          unit = to_arrow_time_unit(dt.time_unit || Arrow::TimeUnit::Nanosecond)
          fb.start_object(2)
          fb.add_i16(0, unit, TIME_UNIT_SECOND)
          fb.add_uoffset(1, tz_off)
          {ARROW_TYPE_TIMESTAMP, fb.end_object}
        when .duration?
          # Schema.fbs: Duration.unit defaults to MILLISECOND (1).
          unit = to_arrow_time_unit(dt.time_unit || Arrow::TimeUnit::Nanosecond)
          fb.start_object(1)
          fb.add_i16(0, unit, TIME_UNIT_MILLISECOND)
          {ARROW_TYPE_DURATION, fb.end_object}
        when .fixed_size_binary?
          fb.start_object(1)
          fb.add_i32(0, dt.fixed_byte_width, 0)
          {ARROW_TYPE_FIXED_SIZE_BINARY, fb.end_object}
        when .fixed_size_list?
          fb.start_object(1)
          fb.add_i32(0, dt.fixed_list_size, 0)
          {ARROW_TYPE_FIXED_SIZE_LIST, fb.end_object}
        when .union?
          ids = dt.union_type_ids || [] of Int8
          fb.start_vector(4, ids.size, 4)
          ids.reverse_each { |id| fb.place_i32(id.to_i32) }
          ids_vec = fb.end_vector(ids.size)
          fb.start_object(2)
          fb.add_i16(0, dt.union_mode.try(&.dense?) ? UNION_MODE_DENSE : UNION_MODE_SPARSE, UNION_MODE_SPARSE)
          fb.add_uoffset(1, ids_vec)
          {ARROW_TYPE_UNION, fb.end_object}
        when .run_end_encoded?
          fb.start_object(0)
          {ARROW_TYPE_RUN_END_ENCODED, fb.end_object}
        when .list_view?
          fb.start_object(0)
          {ARROW_TYPE_LIST_VIEW, fb.end_object}
        when .list?
          fb.start_object(0)
          {ARROW_TYPE_LIST, fb.end_object}
        when .struct?
          fb.start_object(0)
          {ARROW_TYPE_STRUCT, fb.end_object}
        when .map?
          fb.start_object(1)
          fb.add_bool(0, dt.keys_sorted?, false)
          {ARROW_TYPE_MAP, fb.end_object}
        when .decimal32?, .decimal64?, .decimal128?, .decimal256?
          fb.start_object(3)
          fb.add_i32(0, dt.decimal_precision.to_i32, 0)
          fb.add_i32(1, dt.decimal_scale.to_i32, 0)
          fb.add_i32(2, (dt.primitive_byte_width || 16) * 8, 128)
          {ARROW_TYPE_DECIMAL, fb.end_object}
        when .interval?
          unit = case dt.interval_unit || Arrow::IntervalUnit::MonthDayNano
                 when .year_month? then INTERVAL_UNIT_YEAR_MONTH
                 when .day_time?   then INTERVAL_UNIT_DAY_TIME
                 else                   INTERVAL_UNIT_MONTH_DAY_NANO
                 end
          fb.start_object(1)
          fb.add_i16(0, unit, INTERVAL_UNIT_YEAR_MONTH)
          {ARROW_TYPE_INTERVAL, fb.end_object}
        else
          raise UnsupportedError.new("Arrow IPC does not support encoding DataType #{dt}")
        end
      end

      private def build_int_type(fb : FlatBuffers::Builder, bit_width : Int32, is_signed : Bool) : {UInt8, UInt32}
        fb.start_object(2)
        fb.add_i32(0, bit_width, 0)
        fb.add_bool(1, is_signed, false)
        {ARROW_TYPE_INT, fb.end_object}
      end

      private def parse_field(table : FlatBuffers::Table, budget : ParseBudget, depth : Int32) : {Arrow::Field, WireField}
        raise Error.new("Arrow IPC schema is nested too deep (limit #{MAX_FIELD_DEPTH})") if depth > MAX_FIELD_DEPTH
        name = table.get_string(0) || ""
        budget.spend(name.bytesize)
        nullable = table.get_bool(1, false)
        type_disc = table.get_u8(2, 0_u8)
        type_tbl = table.get_table(3)
        child_wires = [] of WireField
        children = table.get_table_vector(5).map do |ct|
          child, child_wire = parse_field(ct, budget, depth + 1)
          child_wires << child_wire
          child
        end
        metadata = parse_key_value_vector(table, 6, budget)

        dt = parse_arrow_type(type_disc, type_tbl, children)
        layout = case type_disc
                 when ARROW_TYPE_LARGE_UTF8, ARROW_TYPE_LARGE_BINARY, ARROW_TYPE_LARGE_LIST, ARROW_TYPE_LARGE_LIST_VIEW
                   WireField::Layout::Large
                 when ARROW_TYPE_UTF8_VIEW, ARROW_TYPE_BINARY_VIEW
                   WireField::Layout::View
                 else
                   WireField::Layout::Small
                 end
        wire = WireField.new(layout, child_wires)

        if encoding = table.get_table(4)
          id = encoding.get_i64(0, 0_i64)
          index_type = parse_index_type(encoding.get_table(1))
          known = budget.dictionaries[id]? || (budget.dictionaries[id] = {dt, wire})
          unless known[0].same_layout?(dt)
            raise Error.new("Arrow IPC dictionary #{id} is declared as both #{known[0]} and #{dt}")
          end
          ordered = encoding.get_bool(2, false)
          dt = Arrow::DataType.new(Arrow::TypeKind::Dictionary, child_types: [Arrow::DataType.int32, dt], keys_sorted: ordered)
          wire = WireField.new(layout, child_wires, id, index_type, ordered)
        end

        {Arrow::Field.new(name, dt, nullable: nullable, metadata: metadata), wire}
      end

      # An absent index type means signed 32-bit indices.
      private def parse_index_type(table : FlatBuffers::Table?) : Arrow::DataType
        return Arrow::DataType.int32 unless table
        parse_arrow_type(ARROW_TYPE_INT, table, [] of Arrow::Field)
      end

      private def parse_arrow_type(
        type_disc : UInt8,
        type_tbl : FlatBuffers::Table?,
        children : Array(Arrow::Field),
      ) : Arrow::DataType
        case type_disc
        when ARROW_TYPE_NULL
          Arrow::DataType.null
        when ARROW_TYPE_BOOL
          Arrow::DataType.boolean
        when ARROW_TYPE_INT
          t = type_tbl || raise Error.new("Arrow IPC Int field missing type table")
          bit_width = t.get_i32(0, 0)
          is_signed = t.get_bool(1, false)
          case {bit_width, is_signed}
          when {8, true}   then Arrow::DataType.int8
          when {16, true}  then Arrow::DataType.int16
          when {32, true}  then Arrow::DataType.int32
          when {64, true}  then Arrow::DataType.int64
          when {8, false}  then Arrow::DataType.uint8
          when {16, false} then Arrow::DataType.uint16
          when {32, false} then Arrow::DataType.uint32
          when {64, false} then Arrow::DataType.uint64
          else
            raise UnsupportedError.new("Unsupported Arrow Int(bitWidth=#{bit_width}, signed=#{is_signed})")
          end
        when ARROW_TYPE_FLOATING_POINT
          t = type_tbl || raise Error.new("Arrow IPC FloatingPoint field missing type table")
          precision = t.get_i16(0, PRECISION_HALF)
          case precision
          when PRECISION_HALF   then Arrow::DataType.float16
          when PRECISION_SINGLE then Arrow::DataType.float32
          when PRECISION_DOUBLE then Arrow::DataType.float64
          else
            raise UnsupportedError.new("Unsupported Arrow FloatingPoint precision #{precision}")
          end
        when ARROW_TYPE_UTF8, ARROW_TYPE_LARGE_UTF8, ARROW_TYPE_UTF8_VIEW
          Arrow::DataType.utf8_view
        when ARROW_TYPE_BINARY, ARROW_TYPE_LARGE_BINARY, ARROW_TYPE_BINARY_VIEW
          Arrow::DataType.binary_view
        when ARROW_TYPE_DATE
          t = type_tbl || raise Error.new("Arrow IPC Date field missing type table")
          unit = t.get_i16(0, DATE_UNIT_MILLISECOND)
          case unit
          when DATE_UNIT_DAY         then Arrow::DataType.date32
          when DATE_UNIT_MILLISECOND then Arrow::DataType.date64
          else
            raise UnsupportedError.new("Unsupported Arrow Date unit #{unit}")
          end
        when ARROW_TYPE_TIME
          t = type_tbl || raise Error.new("Arrow IPC Time field missing type table")
          unit = from_arrow_time_unit(t.get_i16(0, TIME_UNIT_MILLISECOND))
          case bit_width = t.get_i32(1, 32)
          when 32 then Arrow::DataType.time32(unit)
          when 64 then Arrow::DataType.time64(unit)
          else
            raise UnsupportedError.new("Unsupported Arrow Time bitWidth #{bit_width}")
          end
        when ARROW_TYPE_TIMESTAMP
          t = type_tbl || raise Error.new("Arrow IPC Timestamp field missing type table")
          unit = from_arrow_time_unit(t.get_i16(0, TIME_UNIT_SECOND))
          tz = t.get_string(1)
          tz = nil if tz && tz.empty?
          Arrow::DataType.timestamp(unit, tz)
        when ARROW_TYPE_DURATION
          t = type_tbl || raise Error.new("Arrow IPC Duration field missing type table")
          unit = from_arrow_time_unit(t.get_i16(0, TIME_UNIT_MILLISECOND))
          Arrow::DataType.duration(unit)
        when ARROW_TYPE_INTERVAL
          t = type_tbl || raise Error.new("Arrow IPC Interval field missing type table")
          case unit = t.get_i16(0, INTERVAL_UNIT_YEAR_MONTH)
          when INTERVAL_UNIT_YEAR_MONTH     then Arrow::DataType.interval(Arrow::IntervalUnit::YearMonth)
          when INTERVAL_UNIT_DAY_TIME       then Arrow::DataType.interval(Arrow::IntervalUnit::DayTime)
          when INTERVAL_UNIT_MONTH_DAY_NANO then Arrow::DataType.interval(Arrow::IntervalUnit::MonthDayNano)
          else
            raise UnsupportedError.new("Unsupported Arrow Interval unit #{unit}")
          end
        when ARROW_TYPE_LIST, ARROW_TYPE_LARGE_LIST
          if children.empty?
            raise Error.new("Arrow IPC List field missing element child")
          end
          Arrow::DataType.list(children[0])
        when ARROW_TYPE_LIST_VIEW, ARROW_TYPE_LARGE_LIST_VIEW
          Arrow::DataType.list_view(children[0]? || raise Error.new("Arrow IPC ListView field missing element child"))
        when ARROW_TYPE_FIXED_SIZE_LIST
          t = type_tbl || raise Error.new("Arrow IPC FixedSizeList field missing type table")
          element = children[0]? || raise Error.new("Arrow IPC FixedSizeList field missing element child")
          Arrow::DataType.fixed_size_list(element, t.get_i32(0, 0))
        when ARROW_TYPE_FIXED_SIZE_BINARY
          t = type_tbl || raise Error.new("Arrow IPC FixedSizeBinary field missing type table")
          Arrow::DataType.fixed_size_binary(t.get_i32(0, 0))
        when ARROW_TYPE_UNION
          parse_union_type(type_tbl || raise(Error.new("Arrow IPC Union field missing type table")), children)
        when ARROW_TYPE_RUN_END_ENCODED
          unless children.size == 2
            raise Error.new("Arrow IPC RunEndEncoded field must have 2 children, got #{children.size}")
          end
          Arrow::DataType.run_end_encoded(children[1], children[0].data_type)
        when ARROW_TYPE_STRUCT
          Arrow::DataType.struct_type(children)
        when ARROW_TYPE_MAP
          keys_sorted = type_tbl ? type_tbl.get_bool(0, false) : false
          if children.empty? || !children[0].data_type.struct?
            raise Error.new("Arrow IPC Map field missing entries struct child")
          end
          entry_fields = children[0].data_type.child_fields || [] of Arrow::Field
          unless entry_fields.size == 2
            raise Error.new("Arrow IPC Map entries struct must have 2 fields, got #{entry_fields.size}")
          end
          Arrow::DataType.map(entry_fields[0], entry_fields[1], keys_sorted: keys_sorted)
        when ARROW_TYPE_DECIMAL
          t = type_tbl || raise Error.new("Arrow IPC Decimal field missing type table")
          precision = t.get_i32(0, 0)
          scale = t.get_i32(1, 0)
          bit_width = t.get_i32(2, 128)
          case bit_width
          when  32 then Arrow::DataType.decimal32(precision, scale)
          when  64 then Arrow::DataType.decimal64(precision, scale)
          when 128 then Arrow::DataType.decimal128(precision, scale)
          when 256 then Arrow::DataType.decimal256(precision, scale)
          else
            raise UnsupportedError.new("Unsupported Arrow Decimal bitWidth #{bit_width}")
          end
        else
          raise UnsupportedError.new("Unsupported Arrow IPC Type discriminator #{type_disc}")
        end
      end

      # Members get the ids 0, 1, ... unless the type lists others.
      private def parse_union_type(table : FlatBuffers::Table, children : Array(Arrow::Field)) : Arrow::DataType
        mode = case raw = table.get_i16(0, UNION_MODE_SPARSE)
               when UNION_MODE_SPARSE then Arrow::UnionMode::Sparse
               when UNION_MODE_DENSE  then Arrow::UnionMode::Dense
               else                        raise UnsupportedError.new("Unsupported Arrow UnionMode #{raw}")
               end
        ids = nil
        if info = table.vector_info(1, elem_size: 4)
          position, count = info
          unless count == children.size
            raise Error.new("Arrow IPC Union has #{children.size} members but #{count} type ids")
          end
          ids = Array(Int8).new(count) { |i| table.read_i32(position + i * 4).to_i8 }
        end
        Arrow::DataType.union(children, mode, ids)
      end

      private def build_key_value_vector(fb : FlatBuffers::Builder, meta : Hash(String, String)?) : UInt32
        return 0_u32 unless meta && !meta.empty?
        kv_offsets = meta.map do |k, v|
          k_off = fb.create_string(k)
          v_off = fb.create_string(v)
          fb.start_object(2)
          fb.add_uoffset(0, k_off)
          fb.add_uoffset(1, v_off)
          fb.end_object
        end
        fb.create_offset_vector(kv_offsets)
      end

      private def parse_key_value_vector(table : FlatBuffers::Table, slot : Int32, budget : ParseBudget) : Hash(String, String)?
        kvs = table.get_table_vector(slot)
        return nil if kvs.empty?
        out = Hash(String, String).new(initial_capacity: kvs.size)
        kvs.each do |kv|
          k = kv.get_string(0)
          v = kv.get_string(1) || ""
          budget.spend((k.try(&.bytesize) || 0) + v.bytesize)
          out[k] = v if k
        end
        out.empty? ? nil : out
      end

      private def build_block_vector(fb : FlatBuffers::Builder, blocks : Array(Block)) : UInt32
        # Block struct: 24 bytes, align 8 (offset: i64, metaDataLength: i32, pad 4, bodyLength: i64)
        fb.start_vector(24, blocks.size, 8)
        (blocks.size - 1).downto(0) do |i|
          blk = blocks[i]
          fb.place_i64(blk.body_length)
          fb.pad(4)
          fb.place_i32(blk.metadata_length)
          fb.place_i64(blk.offset)
        end
        fb.end_vector(blocks.size)
      end

      private def parse_block_vector(table : FlatBuffers::Table, slot : Int32) : Array(Block)
        info = table.vector_info(slot, elem_size: 24)
        return [] of Block unless info
        data_pos, len = info
        Array(Block).new(len) do |i|
          pos = data_pos + i * 24
          Block.new(
            table.read_i64(pos),
            table.read_i32(pos + 8),
            table.read_i64(pos + 16),
          )
        end
      end

      private def to_arrow_time_unit(unit : Arrow::TimeUnit) : Int16
        case unit
        when .second?      then TIME_UNIT_SECOND
        when .millisecond? then TIME_UNIT_MILLISECOND
        when .microsecond? then TIME_UNIT_MICROSECOND
        when .nanosecond?  then TIME_UNIT_NANOSECOND
        else                    TIME_UNIT_NANOSECOND
        end
      end

      private def from_arrow_time_unit(raw : Int16) : Arrow::TimeUnit
        case raw
        when TIME_UNIT_SECOND      then Arrow::TimeUnit::Second
        when TIME_UNIT_MILLISECOND then Arrow::TimeUnit::Millisecond
        when TIME_UNIT_MICROSECOND then Arrow::TimeUnit::Microsecond
        when TIME_UNIT_NANOSECOND  then Arrow::TimeUnit::Nanosecond
        else
          raise UnsupportedError.new("Unsupported Arrow TimeUnit #{raw}")
        end
      end
    end

    # Internal wire framing & columnar buffer encoder/decoder.
    module WireCodec
      extend self

      # Yields the message for `batch` alone, with dictionaries unpacked.
      # :nodoc:
      def with_batch_message(batch : Arrow::RecordBatch, pool : Arrow::MemoryPool, compression : Compression = :none, & : Message -> T) : T forall T
        options = WriteOptions.new(compression: compression)
        messages = [] of Message
        begin
          MessagePlanner.plan_batch(batch, batch.schema, WireField.for_writing(batch.schema, options), nil, options, pool, messages)
          yield messages[0]
        ensure
          messages.each(&.release)
        end
      end

      # Encodes and writes `batch` as an encapsulated Arrow IPC message, with
      # dictionary-encoded columns written as plain ones.
      # Returns `{meta_data_length, body_length}`.
      def write_record_batch(io : IO, batch : Arrow::RecordBatch, pool : Arrow::MemoryPool) : {Int32, Int64}
        with_batch_message(batch, pool, &.write_to(io))
      end

      # Writes the 8-byte Arrow IPC end-of-stream (`EOS_MARKER`) sentinel to `io`.
      def write_eos(io : IO) : Nil
        io.write(EOS_MARKER)
      end

      # Maximum permitted byte length of a single IPC Flatbuffer metadata header (64 MiB).
      MAX_METADATA_BYTES = 64 * 1024 * 1024
      # Maximum permitted byte length of a single IPC message body (256 TiB, far beyond
      # real memory).
      MAX_BODY_BYTES = 1_i64 << 48

      # Reads the next encapsulated message from `io`, returning `{Message Table, body Bytes}`
      # or `nil` on clean EOS / EOF. Raises `Arrow::Error` for truncated or malformed
      # input and for a body over 2 GiB.
      def read_encapsulated_message(io : IO) : {FlatBuffers::Table, Bytes}?
        res = read_message(io, Arrow::MemoryPool.default)
        return nil unless res
        table, body = res
        begin
          if body.size > Int32::MAX
            raise Error.new("Arrow IPC body of #{body.size} bytes does not fit in one Bytes")
          end
          bytes = Bytes.new(body.ptr, body.size.to_i32)
          {table, body.owner ? bytes.dup : bytes}
        ensure
          body.owner.try(&.release)
        end
      end

      # Reads the next encapsulated message from `io`, or returns `nil` on clean EOS / EOF.
      # The body lives in `pool` memory (its `owner`, which the caller must release)
      # unless `io` is a read-only `IO::Memory`, whose memory it then points into.
      # :nodoc:
      def read_message(io : IO, pool : Arrow::MemoryPool) : {FlatBuffers::Table, Body}?
        IPC.wrap_decode_errors do
          meta_len = read_metadata_length(io)
          return nil unless meta_len
          if meta_len < 0 || meta_len > MAX_METADATA_BYTES
            raise Error.new("Invalid Arrow IPC metadata length: #{meta_len}")
          end
          check_available(io, meta_len.to_i64, "metadata")

          meta_bytes = Bytes.new(meta_len)
          io.read_fully(meta_bytes)
          table = FlatBuffers::Table.root(meta_bytes)
          body_len = table.get_i64(3, 0_i64)
          if body_len < 0_i64 || body_len > MAX_BODY_BYTES
            raise Error.new("Invalid Arrow IPC body length: #{body_len}")
          end
          bounded = check_available(io, body_len, "body")

          body = if body_len == 0
                   Body.new(Bytes.empty)
                 elsif io.is_a?(IO::Memory) && !io.writable?
                   slice = io.to_slice[io.pos, body_len.to_i32]
                   io.pos += slice.size
                   Body.new(slice)
                 else
                   Body.new(read_body(io, body_len, bounded, pool))
                 end
          {table, body}
        end
      end

      # Returns `nil` at the end of the stream.
      private def read_metadata_length(io : IO) : Int32?
        word_bytes = uninitialized UInt8[4]
        bytes_read = read_up_to_4(io, word_bytes.to_slice)
        return nil if bytes_read == 0
        raise Error.new("Truncated Arrow IPC message header (#{bytes_read} bytes)") if bytes_read < 4

        word = IO::ByteFormat::LittleEndian.decode(UInt32, word_bytes.to_slice)
        return nil if word == 0_u32
        unless word == CONTINUATION_MARKER
          raise Error.new("Invalid Arrow IPC metadata length: #{word}") if word > Int32::MAX.to_u32
          return word.to_i32
        end
        length = io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
        length == 0 ? nil : length
      end

      # Raises when `io` is known to end before `length` more bytes. Returns whether
      # that is known, that is, whether allocating `length` bytes up front is safe.
      private def check_available(io : IO, length : Int64, name : String) : Bool
        remaining = case io
                    when IO::Memory
                      io.bytesize.to_i64 - io.pos
                    when ::File
                      return false unless io.info.type.file?
                      io.size - io.pos
                    else
                      return false
                    end
        if length > remaining
          raise Error.new("Truncated Arrow IPC data: #{name} length #{length} exceeds the #{remaining} bytes left")
        end
        true
      end

      # Largest read buffer allocated on the word of a length prefix alone.
      READ_CHUNK_BYTES = 16 * 1024 * 1024

      # Reads exactly `size` bytes. Unless `bounded`, the buffer grows as data arrives,
      # so that a corrupt length on a short stream does not allocate gigabytes.
      private def read_body(io : IO, size : Int64, bounded : Bool, pool : Arrow::MemoryPool) : Arrow::AlignedBuffer
        capacity = bounded ? size : Math.min(size, READ_CHUNK_BYTES.to_i64)
        buffer = Arrow::AlignedBuffer.allocate(capacity, pool: pool, zero: false)
        filled = 0_i64
        begin
          while true
            while filled < capacity
              chunk = Math.min(capacity - filled, 1_i64 << 30).to_i32
              io.read_fully(Bytes.new(buffer.data_ptr + filled, chunk))
              filled += chunk
            end
            return buffer if filled == size
            capacity = Math.min(size, capacity * 4)
            grown = Arrow::AlignedBuffer.allocate(capacity, pool: pool, zero: false)
            buffer.data_ptr.copy_to(grown.data_ptr, filled)
            buffer.release
            buffer = grown
          end
        rescue ex
          buffer.release
          raise ex
        end
      ensure
        Arrow.keep_alive(grown)
      end

      # Unwraps a Flatbuffer `Message` table from:
      # - Encapsulated IPC v5 (`0xFFFFFFFF` + `int32_le(len)` + Flatbuffer `Message`)
      # - Encapsulated IPC v4 (`int32_le(len)` + Flatbuffer `Message`)
      # - Raw Flatbuffer `Message` (e.g. `FlightData.data_header`)
      def unwrap_message_table(bytes : Bytes) : FlatBuffers::Table
        raise Error.new("Arrow IPC message buffer too small (#{bytes.size} bytes)") if bytes.size < 4

        first_word = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[0, 4])
        fb_bytes = if first_word == CONTINUATION_MARKER
                     raise Error.new("Truncated Arrow IPC v5 message header") if bytes.size < 8
                     meta_len = IO::ByteFormat::LittleEndian.decode(Int32, bytes[4, 4])
                     if meta_len <= 0 || meta_len > bytes.size - 8
                       raise Error.new("Invalid Arrow IPC v5 metadata length: #{meta_len} (buffer size #{bytes.size})")
                     end
                     bytes[8, meta_len]
                   elsif first_word > 0_u32 &&
                         (4_i64 + first_word.to_i64 == bytes.size.to_i64 ||
                         4_i64 + first_word.to_i64 + 8_i64 == bytes.size.to_i64)
                     # Legacy IPC v4 length-prefixed Message (optionally followed by 8-byte EOS)
                     bytes[4, first_word.to_i32]
                   else
                     # Raw Flatbuffers Message (standard FlightData.data_header)
                     bytes
                   end

        FlatBuffers::Table.root(fb_bytes)
      rescue ex : ::FlatBuffers::Error | IndexError
        raise Error.new("Malformed Arrow IPC data: #{ex.message}", cause: ex)
      end

      # :nodoc:
      enum SegmentKind : UInt8
        RawBytes
        Utf8Offsets
        Utf8Data
        ListOffsets
      end

      # One buffer of a message body, materialized only when written.
      # :nodoc:
      struct BodySegment
        getter kind : SegmentKind
        # Start of the bytes of a `RawBytes` segment.
        getter ptr : Pointer(UInt8)
        getter view_col : (Arrow::Utf8ViewArray | Arrow::BinaryViewArray)?
        getter list_offsets : Pointer(Int32)
        getter list_len : Int32
        getter list_base : Int32
        getter byte_length : Int64

        def self.raw(ptr : Pointer(UInt8), byte_len : Int64) : BodySegment
          new(SegmentKind::RawBytes, ptr, nil, Pointer(Int32).null, 0, 0, byte_len)
        end

        def self.utf8_offsets(col : Arrow::Utf8ViewArray | Arrow::BinaryViewArray, byte_len : Int64) : BodySegment
          new(SegmentKind::Utf8Offsets, Pointer(UInt8).null, col, Pointer(Int32).null, 0, 0, byte_len)
        end

        def self.utf8_data(col : Arrow::Utf8ViewArray | Arrow::BinaryViewArray, byte_len : Int64) : BodySegment
          new(SegmentKind::Utf8Data, Pointer(UInt8).null, col, Pointer(Int32).null, 0, 0, byte_len)
        end

        def self.list_offsets(ptr : Pointer(Int32), len : Int32, base : Int32) : BodySegment
          new(SegmentKind::ListOffsets, Pointer(UInt8).null, nil, ptr, len, base, (len.to_i64 + 1_i64) * 4_i64)
        end

        def initialize(
          @kind : SegmentKind,
          @ptr : Pointer(UInt8),
          @view_col : (Arrow::Utf8ViewArray | Arrow::BinaryViewArray)?,
          @list_offsets : Pointer(Int32),
          @list_len : Int32,
          @list_base : Int32,
          @byte_length : Int64,
        )
        end
      end

      @[AlwaysInline]
      protected def alloc_uninitialized_bytes(size : Int32) : Bytes
        return Bytes.empty if size <= 0
        Bytes.new(GC.malloc_atomic(size.to_u64).as(Pointer(UInt8)), size)
      end

      @[AlwaysInline]
      private def zero_pad_ptr(dst : Pointer(UInt8), pad : Int32) : Nil
        k = 0
        while k < pad
          dst[k] = 0_u8
          k += 1
        end
      end

      @[AlwaysInline]
      private def copy_inline_exact(dst : Pointer(UInt8), src : Pointer(UInt8), slen : Int32) : Nil
        if slen >= 8
          Intrinsics.memcpy(dst.as(Void*), src.as(Void*), 8_u64, false)
          Intrinsics.memcpy((dst + slen - 4).as(Void*), (src + slen - 4).as(Void*), 4_u64, false)
        elsif slen >= 4
          Intrinsics.memcpy(dst.as(Void*), src.as(Void*), 4_u64, false)
          Intrinsics.memcpy((dst + slen - 4).as(Void*), (src + slen - 4).as(Void*), 4_u64, false)
        elsif slen > 0
          dst[0] = src[0]
          dst[1] = src[1] if slen >= 2
          dst[2] = src[2] if slen == 3
        end
      end

      protected def compute_utf8_total_bytes(col : Arrow::Utf8ViewArray | Arrow::BinaryViewArray) : Int64
        len = col.length
        null_cnt = col.null_count
        return 0_i64 if len == 0 || null_cnt == len

        views_ptr = col.views_ptr
        if null_cnt == 0
          s0 = 0_i64
          s1 = 0_i64
          s2 = 0_i64
          s3 = 0_i64
          i = 0
          lim = len - 3
          while i < lim
            s0 &+= views_ptr[i].length.to_i64
            s1 &+= views_ptr[i + 1].length.to_i64
            s2 &+= views_ptr[i + 2].length.to_i64
            s3 &+= views_ptr[i + 3].length.to_i64
            i += 4
          end
          total = s0 &+ s1 &+ s2 &+ s3
          while i < len
            total &+= views_ptr[i].length.to_i64
            i += 1
          end
          return total
        end

        validity = col.validity.not_nil!
        val_ptr = validity.buffer.data_ptr
        val_bit_off = validity.bit_offset
        total = 0_i64

        if val_bit_off == 0
          words_ptr = val_ptr.as(Pointer(UInt64))
          full_words = len >> 6
          w = 0
          while w < full_words
            word = words_ptr[w]
            base = w << 6
            if word == UInt64::MAX
              k = 0
              while k < 64
                total &+= views_ptr[base + k].length.to_i64
                k += 1
              end
            elsif word != 0_u64
              k = 0
              while k < 64
                vlen = views_ptr[base + k].length.to_i64
                total &+= ((word & 1_u64) != 0_u64 ? vlen : 0_i64)
                word >>= 1
                k += 1
              end
            end
            w += 1
          end
          i = full_words << 6
          while i < len
            if ((val_ptr[i >> 3] >> (i & 7)) & 1_u8) != 0_u8
              total &+= views_ptr[i].length.to_i64
            end
            i += 1
          end
        else
          i = 0
          while i < len
            bit_idx = val_bit_off + i
            if ((val_ptr[bit_idx >> 3] >> (bit_idx & 7)) & 1_u8) != 0_u8
              total &+= views_ptr[i].length.to_i64
            end
            i += 1
          end
        end

        total
      ensure
        Arrow.keep_alive(col)
      end

      private def write_utf8_offsets_to_ptr(
        col : Arrow::Utf8ViewArray | Arrow::BinaryViewArray,
        dst : Pointer(UInt8),
      ) : Nil
        len = col.length
        null_cnt = col.null_count
        if len == 0 || null_cnt == len
          Intrinsics.memset(dst.as(Void*), 0_u8, (len.to_u64 + 1_u64) * 4_u64, false)
          return
        end

        views_ptr = col.views_ptr
        total = 0_i32

        {% unless flag?(:big_endian) %}
          out_ptr = dst.as(Pointer(Int32))
          out_ptr[0] = 0_i32
          if null_cnt == 0
            i = 0
            while i < len
              total &+= views_ptr[i].length
              out_ptr[i + 1] = total
              i += 1
            end
          else
            validity = col.validity.not_nil!
            val_ptr = validity.buffer.data_ptr
            val_bit_off = validity.bit_offset
            if val_bit_off == 0
              words_ptr = val_ptr.as(Pointer(UInt64))
              full_words = len >> 6
              w = 0
              while w < full_words
                word = words_ptr[w]
                base = w << 6
                if word == UInt64::MAX
                  k = 0
                  while k < 64
                    total &+= views_ptr[base + k].length
                    out_ptr[base + k + 1] = total
                    k += 1
                  end
                elsif word == 0_u64
                  k = 0
                  while k < 64
                    out_ptr[base + k + 1] = total
                    k += 1
                  end
                else
                  k = 0
                  while k < 64
                    vlen = views_ptr[base + k].length
                    total &+= ((word & 1_u64) != 0_u64 ? vlen : 0)
                    out_ptr[base + k + 1] = total
                    word >>= 1
                    k += 1
                  end
                end
                w += 1
              end
              i = full_words << 6
              while i < len
                if ((val_ptr[i >> 3] >> (i & 7)) & 1_u8) != 0_u8
                  total &+= views_ptr[i].length
                end
                out_ptr[i + 1] = total
                i += 1
              end
            else
              i = 0
              while i < len
                bit_idx = val_bit_off + i
                if ((val_ptr[bit_idx >> 3] >> (bit_idx & 7)) & 1_u8) != 0_u8
                  total &+= views_ptr[i].length
                end
                out_ptr[i + 1] = total
                i += 1
              end
            end
          end
        {% else %}
          out_slice = Bytes.new(dst, (len + 1) * 4)
          IO::ByteFormat::LittleEndian.encode(0_i32, out_slice[0, 4])
          if null_cnt == 0
            i = 0
            while i < len
              total &+= views_ptr[i].length
              IO::ByteFormat::LittleEndian.encode(total, out_slice[(i + 1) * 4, 4])
              i += 1
            end
          else
            validity = col.validity.not_nil!
            val_ptr = validity.buffer.data_ptr
            val_bit_off = validity.bit_offset
            i = 0
            while i < len
              bit_idx = val_bit_off + i
              if ((val_ptr[bit_idx >> 3] >> (bit_idx & 7)) & 1_u8) != 0_u8
                total &+= views_ptr[i].length
              end
              IO::ByteFormat::LittleEndian.encode(total, out_slice[(i + 1) * 4, 4])
              i += 1
            end
          end
        {% end %}
      ensure
        Arrow.keep_alive(col)
      end

      private def write_utf8_data_to_ptr(
        col : Arrow::Utf8ViewArray | Arrow::BinaryViewArray,
        dst_base : Pointer(UInt8),
        total_data : Int64,
      ) : Nil
        return if total_data <= 0_i64
        len = col.length
        null_cnt = col.null_count
        views_ptr = col.views_ptr
        data_bufs = col.data_buffers
        pos = 0_i64
        safe_limit = total_data - 12_i64

        if null_cnt == 0
          if data_bufs.empty?
            i = 0
            while i < len
              v_ptr = views_ptr + i
              slen = v_ptr.value.length
              if slen > 0
                src = v_ptr.as(Pointer(UInt8)) + 4
                dst = dst_base + pos
                if pos <= safe_limit
                  Intrinsics.memcpy(dst.as(Void*), src.as(Void*), 8_u64, false)
                  Intrinsics.memcpy((dst + 8).as(Void*), (src + 8).as(Void*), 4_u64, false)
                else
                  copy_inline_exact(dst, src, slen)
                end
                pos += slen
              end
              i += 1
            end
          elsif data_bufs.size == 1
            single_src = data_bufs.to_unsafe[0].data_ptr
            i = 0
            while i < len
              v_ptr = views_ptr + i
              slen = v_ptr.value.length
              if slen <= Arrow::StringView::INLINE_MAX_LEN
                if slen > 0
                  src = v_ptr.as(Pointer(UInt8)) + 4
                  dst = dst_base + pos
                  if pos <= safe_limit
                    Intrinsics.memcpy(dst.as(Void*), src.as(Void*), 8_u64, false)
                    Intrinsics.memcpy((dst + 8).as(Void*), (src + 8).as(Void*), 4_u64, false)
                  else
                    copy_inline_exact(dst, src, slen)
                  end
                  pos += slen
                end
              else
                src = single_src + v_ptr.value.buffer_offset
                copy_outline_bytes(dst_base + pos, src, slen)
                pos += slen
              end
              i += 1
            end
          else
            n_bufs = data_bufs.size
            db_raw = data_bufs.to_unsafe
            stack_ptrs = uninitialized Pointer(UInt8)[256]
            heap_ptrs : Array(Pointer(UInt8))? = nil
            ptrs = if n_bufs <= 256
                     bi = 0
                     while bi < n_bufs
                       stack_ptrs[bi] = db_raw[bi].data_ptr
                       bi += 1
                     end
                     stack_ptrs.to_unsafe
                   else
                     arr = Array(Pointer(UInt8)).new(n_bufs) { |bi| db_raw[bi].data_ptr }
                     heap_ptrs = arr
                     arr.to_unsafe
                   end

            i = 0
            while i < len
              v_ptr = views_ptr + i
              slen = v_ptr.value.length
              if slen <= Arrow::StringView::INLINE_MAX_LEN
                if slen > 0
                  src = v_ptr.as(Pointer(UInt8)) + 4
                  dst = dst_base + pos
                  if pos <= safe_limit
                    Intrinsics.memcpy(dst.as(Void*), src.as(Void*), 8_u64, false)
                    Intrinsics.memcpy((dst + 8).as(Void*), (src + 8).as(Void*), 4_u64, false)
                  else
                    copy_inline_exact(dst, src, slen)
                  end
                  pos += slen
                end
              else
                src = ptrs[v_ptr.value.buffer_index] + v_ptr.value.buffer_offset
                copy_outline_bytes(dst_base + pos, src, slen)
                pos += slen
              end
              i += 1
            end
            _ = heap_ptrs
          end
          return
        end

        # Nullable path (0 < null_cnt < len)
        validity = col.validity.not_nil!
        val_ptr = validity.buffer.data_ptr
        val_bit_off = validity.bit_offset

        n_bufs = data_bufs.size
        db_raw = data_bufs.to_unsafe
        null_stack_ptrs = uninitialized Pointer(UInt8)[256]
        null_heap_ptrs : Array(Pointer(UInt8))? = nil
        ptrs = if n_bufs == 0
                 Pointer(Pointer(UInt8)).null
               elsif n_bufs <= 256
                 bi = 0
                 while bi < n_bufs
                   null_stack_ptrs[bi] = db_raw[bi].data_ptr
                   bi += 1
                 end
                 null_stack_ptrs.to_unsafe
               else
                 arr = Array(Pointer(UInt8)).new(n_bufs) { |bi| db_raw[bi].data_ptr }
                 null_heap_ptrs = arr
                 arr.to_unsafe
               end

        if val_bit_off == 0
          words_ptr = val_ptr.as(Pointer(UInt64))
          full_words = len >> 6
          w = 0
          while w < full_words
            word = words_ptr[w]
            if word != 0_u64
              base = w << 6
              while word != 0_u64
                tz = word.trailing_zeros_count.to_i32
                word &= word - 1_u64
                v_ptr = views_ptr + base + tz
                slen = v_ptr.value.length
                if slen <= Arrow::StringView::INLINE_MAX_LEN
                  if slen > 0
                    src = v_ptr.as(Pointer(UInt8)) + 4
                    dst = dst_base + pos
                    if pos <= safe_limit
                      Intrinsics.memcpy(dst.as(Void*), src.as(Void*), 8_u64, false)
                      Intrinsics.memcpy((dst + 8).as(Void*), (src + 8).as(Void*), 4_u64, false)
                    else
                      copy_inline_exact(dst, src, slen)
                    end
                    pos += slen
                  end
                else
                  src = ptrs[v_ptr.value.buffer_index] + v_ptr.value.buffer_offset
                  copy_outline_bytes(dst_base + pos, src, slen)
                  pos += slen
                end
              end
            end
            w += 1
          end
          i = full_words << 6
          while i < len
            if ((val_ptr[i >> 3] >> (i & 7)) & 1_u8) != 0_u8
              v_ptr = views_ptr + i
              slen = v_ptr.value.length
              if slen <= Arrow::StringView::INLINE_MAX_LEN
                if slen > 0
                  src = v_ptr.as(Pointer(UInt8)) + 4
                  dst = dst_base + pos
                  if pos <= safe_limit
                    Intrinsics.memcpy(dst.as(Void*), src.as(Void*), 8_u64, false)
                    Intrinsics.memcpy((dst + 8).as(Void*), (src + 8).as(Void*), 4_u64, false)
                  else
                    copy_inline_exact(dst, src, slen)
                  end
                  pos += slen
                end
              else
                src = ptrs[v_ptr.value.buffer_index] + v_ptr.value.buffer_offset
                copy_outline_bytes(dst_base + pos, src, slen)
                pos += slen
              end
            end
            i += 1
          end
        else
          i = 0
          while i < len
            bit_idx = val_bit_off + i
            if ((val_ptr[bit_idx >> 3] >> (bit_idx & 7)) & 1_u8) != 0_u8
              v_ptr = views_ptr + i
              slen = v_ptr.value.length
              if slen <= Arrow::StringView::INLINE_MAX_LEN
                if slen > 0
                  src = v_ptr.as(Pointer(UInt8)) + 4
                  dst = dst_base + pos
                  if pos <= safe_limit
                    Intrinsics.memcpy(dst.as(Void*), src.as(Void*), 8_u64, false)
                    Intrinsics.memcpy((dst + 8).as(Void*), (src + 8).as(Void*), 4_u64, false)
                  else
                    copy_inline_exact(dst, src, slen)
                  end
                  pos += slen
                end
              else
                src = ptrs[v_ptr.value.buffer_index] + v_ptr.value.buffer_offset
                copy_outline_bytes(dst_base + pos, src, slen)
                pos += slen
              end
            end
            i += 1
          end
        end
        _ = null_heap_ptrs
      ensure
        Arrow.keep_alive(col)
      end

      private def write_utf8_offsets_to_io(
        col : Arrow::Utf8ViewArray | Arrow::BinaryViewArray,
        io : IO,
      ) : Nil
        len = col.length
        null_cnt = col.null_count
        staging = uninitialized Int32[8192]
        staging_bytes = Bytes.new(staging.to_unsafe.as(Pointer(UInt8)), 8192 * 4)

        if len == 0 || null_cnt == len
          Intrinsics.memset(staging.to_unsafe.as(Void*), 0_u8, (8192 * 4).to_u64, false)
          rem = (len.to_i64 + 1) * 4
          while rem > 0
            chunk = rem < 32_768 ? rem : 32_768
            io.write(staging_bytes[0, chunk])
            rem -= chunk
          end
          return
        end

        views_ptr = col.views_ptr
        total = 0_i32
        out_idx = 0
        {% unless flag?(:big_endian) %}
          staging[0] = 0_i32
          out_idx = 1

          if null_cnt == 0
            i = 0
            while i < len
              total &+= views_ptr[i].length
              staging[out_idx] = total
              out_idx += 1
              if out_idx == 8192
                io.write(staging_bytes)
                out_idx = 0
              end
              i += 1
            end
          else
            validity = col.validity.not_nil!
            val_ptr = validity.buffer.data_ptr
            val_bit_off = validity.bit_offset
            i = 0
            while i < len
              bit_idx = val_bit_off + i
              if ((val_ptr[bit_idx >> 3] >> (bit_idx & 7)) & 1_u8) != 0_u8
                total &+= views_ptr[i].length
              end
              staging[out_idx] = total
              out_idx += 1
              if out_idx == 8192
                io.write(staging_bytes)
                out_idx = 0
              end
              i += 1
            end
          end
          io.write(staging_bytes[0, out_idx * 4]) if out_idx > 0
        {% else %}
          IO::ByteFormat::LittleEndian.encode(0_i32, staging_bytes[0, 4])
          out_idx = 1
          validity = col.validity
          val_ptr = validity ? validity.buffer.data_ptr : Pointer(UInt8).null
          val_bit_off = validity ? validity.bit_offset : 0
          i = 0
          while i < len
            if null_cnt == 0 || ((val_ptr[(val_bit_off + i) >> 3] >> ((val_bit_off + i) & 7)) & 1_u8) != 0_u8
              total &+= views_ptr[i].length
            end
            IO::ByteFormat::LittleEndian.encode(total, staging_bytes[out_idx * 4, 4])
            out_idx += 1
            if out_idx == 8192
              io.write(staging_bytes)
              out_idx = 0
            end
            i += 1
          end
          io.write(staging_bytes[0, out_idx * 4]) if out_idx > 0
        {% end %}
      ensure
        Arrow.keep_alive(col)
      end

      private def write_utf8_data_to_io(
        col : Arrow::Utf8ViewArray | Arrow::BinaryViewArray,
        io : IO,
        total_data : Int64,
      ) : Nil
        return if total_data <= 0_i64
        len = col.length
        null_cnt = col.null_count
        views_ptr = col.views_ptr
        data_bufs = col.data_buffers

        # 32 KiB L1-resident staging buffer with 16-byte slack for fast 8+4 inline stores
        staging = uninitialized UInt8[32_784]
        st_ptr = staging.to_unsafe
        st_cap = 32_768
        st_pos = 0

        n_bufs = data_bufs.size
        db_raw = data_bufs.to_unsafe
        null_stack_ptrs = uninitialized Pointer(UInt8)[256]
        null_heap_ptrs : Array(Pointer(UInt8))? = nil
        ptrs = if n_bufs == 0
                 Pointer(Pointer(UInt8)).null
               elsif n_bufs <= 256
                 bi = 0
                 while bi < n_bufs
                   null_stack_ptrs[bi] = db_raw[bi].data_ptr
                   bi += 1
                 end
                 null_stack_ptrs.to_unsafe
               else
                 arr = Array(Pointer(UInt8)).new(n_bufs) { |bi| db_raw[bi].data_ptr }
                 null_heap_ptrs = arr
                 arr.to_unsafe
               end

        if null_cnt == 0
          i = 0
          while i < len
            v_ptr = views_ptr + i
            slen = v_ptr.value.length
            if slen <= Arrow::StringView::INLINE_MAX_LEN
              if slen > 0
                if st_pos + 12 > st_cap
                  io.write(Bytes.new(st_ptr, st_pos))
                  st_pos = 0
                end
                src = v_ptr.as(Pointer(UInt8)) + 4
                dst = st_ptr + st_pos
                Intrinsics.memcpy(dst.as(Void*), src.as(Void*), 8_u64, false)
                Intrinsics.memcpy((dst + 8).as(Void*), (src + 8).as(Void*), 4_u64, false)
                st_pos += slen
              end
            else
              src = ptrs[v_ptr.value.buffer_index] + v_ptr.value.buffer_offset
              if slen > st_cap
                if st_pos > 0
                  io.write(Bytes.new(st_ptr, st_pos))
                  st_pos = 0
                end
                io.write(Bytes.new(src, slen))
              else
                if st_pos + slen > st_cap
                  io.write(Bytes.new(st_ptr, st_pos))
                  st_pos = 0
                end
                copy_outline_bytes(st_ptr + st_pos, src, slen)
                st_pos += slen
              end
            end
            i += 1
          end
        else
          validity = col.validity.not_nil!
          val_ptr = validity.buffer.data_ptr
          val_bit_off = validity.bit_offset
          i = 0
          while i < len
            bit_idx = val_bit_off + i
            if ((val_ptr[bit_idx >> 3] >> (bit_idx & 7)) & 1_u8) != 0_u8
              v_ptr = views_ptr + i
              slen = v_ptr.value.length
              if slen <= Arrow::StringView::INLINE_MAX_LEN
                if slen > 0
                  if st_pos + 12 > st_cap
                    io.write(Bytes.new(st_ptr, st_pos))
                    st_pos = 0
                  end
                  src = v_ptr.as(Pointer(UInt8)) + 4
                  dst = st_ptr + st_pos
                  Intrinsics.memcpy(dst.as(Void*), src.as(Void*), 8_u64, false)
                  Intrinsics.memcpy((dst + 8).as(Void*), (src + 8).as(Void*), 4_u64, false)
                  st_pos += slen
                end
              else
                src = ptrs[v_ptr.value.buffer_index] + v_ptr.value.buffer_offset
                if slen > st_cap
                  if st_pos > 0
                    io.write(Bytes.new(st_ptr, st_pos))
                    st_pos = 0
                  end
                  io.write(Bytes.new(src, slen))
                else
                  if st_pos + slen > st_cap
                    io.write(Bytes.new(st_ptr, st_pos))
                    st_pos = 0
                  end
                  copy_outline_bytes(st_ptr + st_pos, src, slen)
                  st_pos += slen
                end
              end
            end
            i += 1
          end
        end

        io.write(Bytes.new(st_ptr, st_pos)) if st_pos > 0
        _ = null_heap_ptrs
      ensure
        Arrow.keep_alive(col)
      end

      private def write_list_offsets_to_ptr(
        src_offsets : Pointer(Int32),
        list_len : Int32,
        base : Int32,
        dst : Pointer(UInt8),
      ) : Nil
        n_off = list_len + 1
        {% unless flag?(:big_endian) %}
          out_ptr = dst.as(Pointer(Int32))
          i = 0
          while i < n_off
            out_ptr[i] = src_offsets[i] - base
            i += 1
          end
        {% else %}
          out_slice = Bytes.new(dst, n_off * 4)
          i = 0
          while i < n_off
            IO::ByteFormat::LittleEndian.encode(src_offsets[i] - base, out_slice[i * 4, 4])
            i += 1
          end
        {% end %}
      end

      private def write_list_offsets_to_io(
        src_offsets : Pointer(Int32),
        list_len : Int32,
        base : Int32,
        io : IO,
      ) : Nil
        staging = uninitialized Int32[8192]
        staging_bytes = Bytes.new(staging.to_unsafe.as(Pointer(UInt8)), 8192 * 4)
        n_off = list_len + 1
        out_idx = 0
        i = 0
        while i < n_off
          {% unless flag?(:big_endian) %}
            staging[out_idx] = src_offsets[i] - base
          {% else %}
            IO::ByteFormat::LittleEndian.encode(src_offsets[i] - base, staging_bytes[out_idx * 4, 4])
          {% end %}
          out_idx += 1
          if out_idx == 8192
            io.write(staging_bytes)
            out_idx = 0
          end
          i += 1
        end
        io.write(staging_bytes[0, out_idx * 4]) if out_idx > 0
      end

      private def write_utf8_fused_to_ptr(
        col : Arrow::Utf8ViewArray | Arrow::BinaryViewArray,
        offsets_dst : Pointer(UInt8),
        data_dst : Pointer(UInt8),
        total_data : Int64,
      ) : Nil
        {% if flag?(:big_endian) %}
          write_utf8_offsets_to_ptr(col, offsets_dst)
          write_utf8_data_to_ptr(col, data_dst, total_data)
          return
        {% else %}
          len = col.length
          null_cnt = col.null_count
          out_ptr = offsets_dst.as(Pointer(Int32))
          out_ptr[0] = 0_i32
          views_ptr = col.views_ptr
          data_bufs = col.data_buffers
          pos = 0_i64
          safe_limit = total_data - 12_i64

          if null_cnt == 0
            if data_bufs.empty?
              i = 0
              while i < len
                v_ptr = views_ptr + i
                slen = v_ptr.value.length
                if slen > 0
                  src = v_ptr.as(Pointer(UInt8)) + 4
                  dst = data_dst + pos
                  if pos <= safe_limit
                    Intrinsics.memcpy(dst.as(Void*), src.as(Void*), 8_u64, false)
                    Intrinsics.memcpy((dst + 8).as(Void*), (src + 8).as(Void*), 4_u64, false)
                  else
                    copy_inline_exact(dst, src, slen)
                  end
                  pos &+= slen
                end
                out_ptr[i + 1] = pos.to_i32!
                i += 1
              end
            elsif data_bufs.size == 1
              single_src = data_bufs.to_unsafe[0].data_ptr
              i = 0
              while i < len
                v_ptr = views_ptr + i
                slen = v_ptr.value.length
                if slen <= Arrow::StringView::INLINE_MAX_LEN
                  if slen > 0
                    src = v_ptr.as(Pointer(UInt8)) + 4
                    dst = data_dst + pos
                    if pos <= safe_limit
                      Intrinsics.memcpy(dst.as(Void*), src.as(Void*), 8_u64, false)
                      Intrinsics.memcpy((dst + 8).as(Void*), (src + 8).as(Void*), 4_u64, false)
                    else
                      copy_inline_exact(dst, src, slen)
                    end
                    pos &+= slen
                  end
                else
                  src = single_src + v_ptr.value.buffer_offset
                  copy_outline_bytes(data_dst + pos, src, slen)
                  pos &+= slen
                end
                out_ptr[i + 1] = pos.to_i32!
                i += 1
              end
            else
              n_bufs = data_bufs.size
              db_raw = data_bufs.to_unsafe
              f_stack_ptrs = uninitialized Pointer(UInt8)[256]
              f_heap_ptrs : Array(Pointer(UInt8))? = nil
              ptrs = if n_bufs <= 256
                       bi = 0
                       while bi < n_bufs
                         f_stack_ptrs[bi] = db_raw[bi].data_ptr
                         bi += 1
                       end
                       f_stack_ptrs.to_unsafe
                     else
                       arr = Array(Pointer(UInt8)).new(n_bufs) { |bi| db_raw[bi].data_ptr }
                       f_heap_ptrs = arr
                       arr.to_unsafe
                     end

              i = 0
              while i < len
                v_ptr = views_ptr + i
                slen = v_ptr.value.length
                if slen <= Arrow::StringView::INLINE_MAX_LEN
                  if slen > 0
                    src = v_ptr.as(Pointer(UInt8)) + 4
                    dst = data_dst + pos
                    if pos <= safe_limit
                      Intrinsics.memcpy(dst.as(Void*), src.as(Void*), 8_u64, false)
                      Intrinsics.memcpy((dst + 8).as(Void*), (src + 8).as(Void*), 4_u64, false)
                    else
                      copy_inline_exact(dst, src, slen)
                    end
                    pos &+= slen
                  end
                else
                  src = ptrs[v_ptr.value.buffer_index] + v_ptr.value.buffer_offset
                  copy_outline_bytes(data_dst + pos, src, slen)
                  pos &+= slen
                end
                out_ptr[i + 1] = pos.to_i32!
                i += 1
              end
              _ = f_heap_ptrs
            end
            return
          end

          # Nullable fused path (0 < null_cnt < len)
          validity = col.validity.not_nil!
          val_ptr = validity.buffer.data_ptr
          val_bit_off = validity.bit_offset

          n_bufs = data_bufs.size
          db_raw = data_bufs.to_unsafe
          fn_stack_ptrs = uninitialized Pointer(UInt8)[256]
          fn_heap_ptrs : Array(Pointer(UInt8))? = nil
          ptrs = if n_bufs == 0
                   Pointer(Pointer(UInt8)).null
                 elsif n_bufs <= 256
                   bi = 0
                   while bi < n_bufs
                     fn_stack_ptrs[bi] = db_raw[bi].data_ptr
                     bi += 1
                   end
                   fn_stack_ptrs.to_unsafe
                 else
                   arr = Array(Pointer(UInt8)).new(n_bufs) { |bi| db_raw[bi].data_ptr }
                   fn_heap_ptrs = arr
                   arr.to_unsafe
                 end

          if val_bit_off == 0
            words_ptr = val_ptr.as(Pointer(UInt64))
            full_words = len >> 6
            w = 0
            while w < full_words
              word = words_ptr[w]
              base = w << 6
              if word == UInt64::MAX
                k = 0
                while k < 64
                  idx = base + k
                  v_ptr = views_ptr + idx
                  slen = v_ptr.value.length
                  if slen <= Arrow::StringView::INLINE_MAX_LEN
                    if slen > 0
                      src = v_ptr.as(Pointer(UInt8)) + 4
                      dst = data_dst + pos
                      if pos <= safe_limit
                        Intrinsics.memcpy(dst.as(Void*), src.as(Void*), 8_u64, false)
                        Intrinsics.memcpy((dst + 8).as(Void*), (src + 8).as(Void*), 4_u64, false)
                      else
                        copy_inline_exact(dst, src, slen)
                      end
                      pos &+= slen
                    end
                  else
                    src = ptrs[v_ptr.value.buffer_index] + v_ptr.value.buffer_offset
                    copy_outline_bytes(data_dst + pos, src, slen)
                    pos &+= slen
                  end
                  out_ptr[idx + 1] = pos.to_i32!
                  k += 1
                end
              elsif word == 0_u64
                cur_pos = pos.to_i32!
                k = 0
                while k < 64
                  out_ptr[base + k + 1] = cur_pos
                  k += 1
                end
              else
                k = 0
                while k < 64
                  idx = base + k
                  if (word & 1_u64) != 0_u64
                    v_ptr = views_ptr + idx
                    slen = v_ptr.value.length
                    if slen <= Arrow::StringView::INLINE_MAX_LEN
                      if slen > 0
                        src = v_ptr.as(Pointer(UInt8)) + 4
                        dst = data_dst + pos
                        if pos <= safe_limit
                          Intrinsics.memcpy(dst.as(Void*), src.as(Void*), 8_u64, false)
                          Intrinsics.memcpy((dst + 8).as(Void*), (src + 8).as(Void*), 4_u64, false)
                        else
                          copy_inline_exact(dst, src, slen)
                        end
                        pos &+= slen
                      end
                    else
                      src = ptrs[v_ptr.value.buffer_index] + v_ptr.value.buffer_offset
                      copy_outline_bytes(data_dst + pos, src, slen)
                      pos &+= slen
                    end
                  end
                  out_ptr[idx + 1] = pos.to_i32!
                  word >>= 1
                  k += 1
                end
              end
              w += 1
            end
            i = full_words << 6
            while i < len
              if ((val_ptr[i >> 3] >> (i & 7)) & 1_u8) != 0_u8
                v_ptr = views_ptr + i
                slen = v_ptr.value.length
                if slen <= Arrow::StringView::INLINE_MAX_LEN
                  if slen > 0
                    src = v_ptr.as(Pointer(UInt8)) + 4
                    dst = data_dst + pos
                    if pos <= safe_limit
                      Intrinsics.memcpy(dst.as(Void*), src.as(Void*), 8_u64, false)
                      Intrinsics.memcpy((dst + 8).as(Void*), (src + 8).as(Void*), 4_u64, false)
                    else
                      copy_inline_exact(dst, src, slen)
                    end
                    pos &+= slen
                  end
                else
                  src = ptrs[v_ptr.value.buffer_index] + v_ptr.value.buffer_offset
                  copy_outline_bytes(data_dst + pos, src, slen)
                  pos &+= slen
                end
              end
              out_ptr[i + 1] = pos.to_i32!
              i += 1
            end
          else
            i = 0
            while i < len
              bit_idx = val_bit_off + i
              if ((val_ptr[bit_idx >> 3] >> (bit_idx & 7)) & 1_u8) != 0_u8
                v_ptr = views_ptr + i
                slen = v_ptr.value.length
                if slen <= Arrow::StringView::INLINE_MAX_LEN
                  if slen > 0
                    src = v_ptr.as(Pointer(UInt8)) + 4
                    dst = data_dst + pos
                    if pos <= safe_limit
                      Intrinsics.memcpy(dst.as(Void*), src.as(Void*), 8_u64, false)
                      Intrinsics.memcpy((dst + 8).as(Void*), (src + 8).as(Void*), 4_u64, false)
                    else
                      copy_inline_exact(dst, src, slen)
                    end
                    pos &+= slen
                  end
                else
                  src = ptrs[v_ptr.value.buffer_index] + v_ptr.value.buffer_offset
                  copy_outline_bytes(data_dst + pos, src, slen)
                  pos &+= slen
                end
              end
              out_ptr[i + 1] = pos.to_i32!
              i += 1
            end
          end
          _ = fn_heap_ptrs
        {% end %}
      ensure
        Arrow.keep_alive(col)
      end

      protected def write_segments_to_ptr(dst_ptr : Pointer(UInt8), segments : Array(BodySegment)) : Int64
        pos = 0_i64
        idx = 0
        n = segments.size
        while idx < n
          seg = segments[idx]
          sz = seg.byte_length
          if sz == 0_i64
            idx += 1
            next
          end
          if seg.kind.utf8_offsets? && idx + 1 < n
            next_seg = segments[idx + 1]
            if next_seg.kind.utf8_data? && next_seg.byte_length > 0_i64
              if (vc = seg.view_col).is_a?(Arrow::Utf8ViewArray | Arrow::BinaryViewArray)
                off_rem = (sz & 7_i64).to_i32
                off_pad = off_rem == 0 ? 0 : 8 - off_rem
                data_off = pos + sz + off_pad.to_i64
                write_utf8_fused_to_ptr(vc, dst_ptr + pos, dst_ptr + data_off, next_seg.byte_length)
                zero_pad_ptr(dst_ptr + pos + sz, off_pad) if off_pad > 0
                dsz = next_seg.byte_length
                drem = (dsz & 7_i64).to_i32
                if drem != 0
                  dpad = 8 - drem
                  zero_pad_ptr(dst_ptr + data_off + dsz, dpad)
                  pos = data_off + dsz + dpad.to_i64
                else
                  pos = data_off + dsz
                end
                idx += 2
                next
              end
            end
          end
          case seg.kind
          when .raw_bytes?
            Intrinsics.memcpy((dst_ptr + pos).as(Void*), seg.ptr.as(Void*), sz.to_u64, false)
          when .utf8_offsets?
            if (vc = seg.view_col).is_a?(Arrow::Utf8ViewArray | Arrow::BinaryViewArray)
              write_utf8_offsets_to_ptr(vc, dst_ptr + pos)
            end
          when .utf8_data?
            if (vc = seg.view_col).is_a?(Arrow::Utf8ViewArray | Arrow::BinaryViewArray)
              write_utf8_data_to_ptr(vc, dst_ptr + pos, sz)
            end
          when .list_offsets?
            write_list_offsets_to_ptr(seg.list_offsets, seg.list_len, seg.list_base, dst_ptr + pos)
          end
          rem = (sz & 7_i64).to_i32
          if rem != 0
            pad = 8 - rem
            zero_pad_ptr(dst_ptr + pos + sz, pad)
            pos += sz + pad.to_i64
          else
            pos += sz
          end
          idx += 1
        end
        pos
      end

      # Writes the padded body to `io`, returning its size.
      protected def write_segments_to_io(io : IO, segments : Array(BodySegment)) : Int64
        written = 0_i64
        segments.each do |seg|
          size = seg.byte_length
          next if size == 0
          col = seg.view_col
          case seg.kind
          in .raw_bytes?
            offset = 0_i64
            while offset < size
              chunk = Math.min(size - offset, 1_i64 << 30).to_i32
              io.write(Bytes.new(seg.ptr + offset, chunk))
              offset += chunk
            end
          in .utf8_offsets?
            write_utf8_offsets_to_io(col, io) if col.is_a?(Arrow::Utf8ViewArray | Arrow::BinaryViewArray)
          in .utf8_data?
            write_utf8_data_to_io(col, io, size) if col.is_a?(Arrow::Utf8ViewArray | Arrow::BinaryViewArray)
          in .list_offsets?
            write_list_offsets_to_io(seg.list_offsets, seg.list_len, seg.list_base, io)
          end
          padded = IPC.align8(size)
          io.write(ZERO_PADDING_8[0, (padded - size).to_i32]) if padded > size
          written += padded
        end
        written
      end

      # Decodes a `Message(RecordBatch)` `table` and its body.
      protected def decode_record_batch_message(
        table : FlatBuffers::Table,
        body : Body,
        schema : Arrow::Schema,
        pool : Arrow::MemoryPool,
        dictionaries : DictionaryStore? = nil,
        projection : Projection? = nil,
      ) : Arrow::RecordBatch
        header_type = table.get_u8(1, 0_u8)
        unless header_type == MESSAGE_HEADER_RECORD_BATCH
          raise Error.new("Expected Arrow IPC RecordBatch message (3), got header_type=#{header_type}")
        end
        rb_table = table.get_table(2) || raise Error.new("Arrow IPC RecordBatch message missing header table")
        version = MetadataCodec.checked_version(table)
        decode_record_batch(rb_table, body, schema, pool, dictionaries, version, MetadataCodec.legacy_codec(table, version), projection)
      end

      # Decodes a `Message(DictionaryBatch)` `table` and its body into `store`.
      protected def decode_dictionary_batch_message(
        table : FlatBuffers::Table,
        body : Body,
        schema : Arrow::Schema,
        store : DictionaryStore,
        allow_replacement : Bool,
      ) : Nil
        header_type = table.get_u8(1, 0_u8)
        unless header_type == MESSAGE_HEADER_DICTIONARY_BATCH
          raise Error.new("Expected Arrow IPC DictionaryBatch message (2), got header_type=#{header_type}")
        end
        dict_table = table.get_table(2) || raise Error.new("Arrow IPC DictionaryBatch message missing header table")
        id = dict_table.get_i64(0, 0_i64)
        delta = dict_table.get_bool(2, false)
        rb_table = dict_table.get_table(1) || raise Error.new("Arrow IPC DictionaryBatch #{id} missing data")
        types = schema.is_a?(WireSchema) ? schema.dictionary_types : nil
        value_type, wire = types.try(&.[id]?) || raise Error.new("Arrow IPC DictionaryBatch id #{id} is not in the schema")
        if !delta && !allow_replacement && store.has?(id)
          raise Error.new("Arrow IPC file replaces dictionary #{id}; only deltas are allowed in files")
        end
        version = MetadataCodec.checked_version(table)
        values = decode_columns(
          rb_table, body, [value_type], [wire], store.pool, store, version,
          MetadataCodec.legacy_codec(table, version), big_endian?(schema)
        )[0]
        store.add(id, values, delta)
      end

      # Decodes a `RecordBatch` from its Flatbuffers `RecordBatch` table and message body bytes.
      # `dictionaries` supplies the values of dictionary-encoded columns, and
      # `metadata_version` is that of the message, which decides whether unions have a
      # validity buffer. `legacy_codec` names the codec of a body whose record batch does not,
      # and `projection` picks columns, leaving the others undecoded.
      def decode_record_batch(
        rb_table : FlatBuffers::Table,
        body : Bytes | Body,
        schema : Arrow::Schema,
        pool : Arrow::MemoryPool,
        dictionaries : DictionaryStore? = nil,
        metadata_version : Int16 = METADATA_VERSION_V5,
        legacy_codec : Int8? = nil,
        projection : Projection? = nil,
      ) : Arrow::RecordBatch
        body = Body.new(body) if body.is_a?(Bytes)
        IPC.wrap_decode_errors do
          row_count = rb_table.get_i64(0, 0_i64)
          if row_count < 0_i64 || row_count > Int32::MAX.to_i64
            raise Error.new("Invalid Arrow IPC RecordBatch row_count: #{row_count}")
          end

          wires = schema.is_a?(WireSchema) ? schema.wire_fields : nil
          cols = decode_columns(
            rb_table, body, schema.fields.map(&.data_type), wires, pool, dictionaries, metadata_version,
            legacy_codec, big_endian?(schema), projection
          )
          begin
            decoded = schema.is_a?(WireSchema) ? schema.written : schema
            Arrow::RecordBatch.new(projection.try(&.schema) || decoded, cols, row_count.to_i32)
          rescue ex
            cols.each(&.release)
            raise ex
          end
        end
      end

      private def big_endian?(schema : Arrow::Schema) : Bool
        schema.is_a?(WireSchema) && schema.big_endian?
      end

      private def decode_columns(
        rb_table : FlatBuffers::Table,
        body : Body,
        types : Array(Arrow::DataType),
        wires : Array(WireField)?,
        pool : Arrow::MemoryPool,
        dictionaries : DictionaryStore?,
        metadata_version : Int16,
        legacy_codec : Int8?,
        big_endian : Bool,
        projection : Projection? = nil,
      ) : Array(Arrow::ColumnArray)
        nodes_pos, nodes_len = rb_table.vector_info(1, elem_size: 16) || {0, 0}
        bufs_pos, bufs_len = rb_table.vector_info(2, elem_size: 16) || {0, 0}
        var_pos, var_len = rb_table.vector_info(4, elem_size: 8) || {0, 0}

        plain_metas : Array(BufferMeta)? = nil
        plain_body : Arrow::AlignedBuffer? = nil
        legacy_validity = metadata_version < METADATA_VERSION_V5
        cols = [] of Arrow::ColumnArray
        begin
          positions = nil
          if projection && (layouts = wires)
            variadic_counts = MetadataCodec.parse_variadic_buffer_counts(rb_table)
            positions = ColumnPositions.of(types, layouts, variadic_counts, bufs_len, legacy_validity)
          end
          codec = legacy_codec
          if compression = rb_table.get_table(3)
            method = compression.get_i8(1, 0_i8)
            raise UnsupportedError.new("Unsupported Arrow IPC body compression method #{method}") unless method == 0
            codec = compression.get_i8(0, BodyDecompressor::LZ4_FRAME)
          end
          if codec
            metas = needed_buffers(MetadataCodec.parse_record_batch_meta(rb_table)[2], positions, projection)
            plain_body, plain_metas = BodyDecompressor.decompress(body, metas, codec, pool)
            body = Body.new(plain_body)
          end
          if big_endian && wires
            metas = plain_metas || needed_buffers(MetadataCodec.parse_record_batch_meta(rb_table)[2], positions, projection)
            swapped, plain_metas = ByteOrder.to_little_endian(
              body, metas, types, wires, MetadataCodec.parse_variadic_buffer_counts(rb_table), legacy_validity, pool
            )
            plain_body.try(&.release)
            plain_body = swapped
            body = Body.new(swapped)
          end

          cursor = TableDecodeCursor.new(rb_table, nodes_pos, nodes_len, bufs_pos, bufs_len, var_pos, var_len, plain_metas, dictionaries, legacy_validity)
          if projection && positions
            return projection.collect do |i|
              cursor.move_to(positions[i])
              decode_checked_column(types[i], wires.try(&.[i]), pointerof(cursor), body, pool)
            end
          end
          types.each_with_index do |dt, i|
            cols << decode_checked_column(dt, wires.try(&.[i]), pointerof(cursor), body, pool)
          end
          return cols unless projection
          # Without the layout of a parsed schema, only decoding a column tells where it ends.
          projected = projection.columns.map { |i| cols[i].retain }
          cols.each(&.release)
          projected
        rescue ex
          cols.each(&.release)
          raise ex
        ensure
          plain_body.try(&.release)
        end
      end

      private def decode_checked_column(
        dt : Arrow::DataType,
        wire : WireField?,
        cursor : Pointer(TableDecodeCursor),
        body : Body,
        pool : Arrow::MemoryPool,
      ) : Arrow::ColumnArray
        column = decode_column(dt, wire, cursor, body, pool)
        # The other layouts are checked while they are decoded.
        return column unless checked_afterwards?(dt)
        begin
          column.validate!
          column
        rescue ex
          column.release
          raise ex
        end
      end

      # Returns `metas` with the buffers of columns that are not projected made empty.
      private def needed_buffers(
        metas : Array(BufferMeta),
        positions : Array(ColumnPositions::Position)?,
        projection : Projection?,
      ) : Array(BufferMeta)
        return metas unless positions && projection
        needed = Array(BufferMeta).new(metas.size, BufferMeta.new(0_i64, 0_i64))
        projection.columns.each do |i|
          (positions[i].buffer...Math.min(positions[i + 1].buffer, metas.size)).each { |k| needed[k] = metas[k] }
        end
        needed
      end

      # Stack-allocated zero-GC-allocation cursor reading FieldNodes, BufferMetas,
      # and variadicBufferCounts directly from the FlatBuffers `RecordBatch` table.
      private struct TableDecodeCursor
        @table : FlatBuffers::Table
        @nodes_pos : Int32
        @nodes_len : Int32
        @bufs_pos : Int32
        @bufs_len : Int32
        @var_pos : Int32
        @var_len : Int32
        @plain_metas : Array(BufferMeta)?
        # Values of dictionary-encoded columns, if the reader collected any.
        getter dictionaries : DictionaryStore?
        # Whether unions and run-end encoded columns have a validity buffer, as before
        # metadata version 5.
        getter? validity_everywhere : Bool
        @node_idx : Int32 = 0
        @buf_idx : Int32 = 0
        @var_idx : Int32 = 0

        def initialize(
          @table : FlatBuffers::Table,
          @nodes_pos : Int32,
          @nodes_len : Int32,
          @bufs_pos : Int32,
          @bufs_len : Int32,
          @var_pos : Int32,
          @var_len : Int32,
          @plain_metas : Array(BufferMeta)?,
          @dictionaries : DictionaryStore?,
          @validity_everywhere : Bool,
        )
        end

        def move_to(position : ColumnPositions::Position) : Nil
          @node_idx = position.node
          @buf_idx = position.buffer
          @var_idx = position.variadic
        end

        @[AlwaysInline]
        def has_variadic? : Bool
          @var_idx < @var_len
        end

        @[AlwaysInline]
        def next_variadic : Int64
          if @var_idx >= @var_len
            raise Error.new("Arrow IPC RecordBatch missing variadicBufferCounts at index #{@var_idx}")
          end
          val = @table.read_i64(@var_pos + @var_idx * 8)
          @var_idx += 1
          val
        end

        @[AlwaysInline]
        def next_node : FieldNode
          if @node_idx >= @nodes_len
            raise Error.new("Arrow IPC RecordBatch missing FieldNode at index #{@node_idx}")
          end
          pos = @nodes_pos + @node_idx * 16
          @node_idx += 1
          FieldNode.new(@table.read_i64(pos), @table.read_i64(pos + 8))
        end

        @[AlwaysInline]
        def next_buffer : BufferMeta
          if @buf_idx >= @bufs_len
            raise Error.new("Arrow IPC RecordBatch missing Buffer at index #{@buf_idx}")
          end
          idx = @buf_idx
          @buf_idx += 1
          if metas = @plain_metas
            return metas[idx]
          end
          pos = @bufs_pos + idx * 16
          BufferMeta.new(@table.read_i64(pos), @table.read_i64(pos + 8))
        end
      end

      private def read_up_to_4(io : IO, slice : Bytes) : Int32
        total = 0
        while total < 4
          n = io.read(slice[total, 4 - total])
          break if n == 0
          total += n
        end
        total
      end

      @[AlwaysInline]
      private def copy_outline_bytes(dst : Pointer(UInt8), src : Pointer(UInt8), slen : Int32) : Nil
        if slen <= 32
          if slen >= 16
            Intrinsics.memcpy(dst.as(Void*), src.as(Void*), 16_u64, false)
            Intrinsics.memcpy((dst + slen - 16).as(Void*), (src + slen - 16).as(Void*), 16_u64, false)
          else
            # 13..15 bytes
            Intrinsics.memcpy(dst.as(Void*), src.as(Void*), 8_u64, false)
            Intrinsics.memcpy((dst + slen - 8).as(Void*), (src + slen - 8).as(Void*), 8_u64, false)
          end
        else
          Intrinsics.memcpy(dst.as(Void*), src.as(Void*), slen.to_u64, false)
        end
      end

      private def validate_node_length(node : FieldNode) : Int32
        if node.length < 0_i64 || node.length > Int32::MAX.to_i64
          raise Error.new("Invalid Arrow IPC FieldNode length: #{node.length}")
        end
        node.length.to_i32
      end

      private def decode_validity(
        buf_meta : BufferMeta,
        body : Body,
        length : Int32,
        null_count : Int64,
        pool : Arrow::MemoryPool,
      ) : Arrow::ValidityBitmap?
        return nil if null_count == 0_i64 || length == 0
        if buf_meta.length == 0
          return nil if null_count < 0_i64
          raise Error.new("Arrow IPC null_count is #{null_count} but the validity buffer is empty")
        end
        raise Error.new("Invalid Arrow IPC validity length: #{length}") if length < 0
        if null_count > length.to_i64
          raise Error.new("Invalid Arrow IPC null_count #{null_count} exceeds length #{length}")
        end

        raw = body.slice(buf_meta)
        min_bytes = Arrow::ValidityBitmap.bytes_for_bits(length)
        if raw.size < min_bytes
          raise Error.new("Arrow IPC validity buffer too small (#{raw.size} < #{min_bytes} for length #{length})")
        end
        words = Arrow::ValidityBitmap.words_for_bits(length)
        aligned = Arrow::AlignedBuffer.allocate(words.to_i64 * 8_i64, pool: pool, zero: true)
        begin
          Intrinsics.memcpy(aligned.data_ptr.as(Void*), raw.ptr.as(Void*), min_bytes.to_u64, false) if min_bytes > 0

          # Mask trailing bits beyond `length` so hardware popcount is exact.
          rem = length & 63
          if rem > 0
            aligned.as_ptr(UInt64)[length >> 6] &= (1_u64 << rem) - 1_u64
          end

          # Count the bits rather than trusting the header's null_count.
          bm = Arrow::ValidityBitmap.new(aligned, 0, length)
          if bm.null_count == 0
            bm.release
            nil
          else
            bm
          end
        rescue ex
          aligned.release
          raise ex
        end
      end

      # `wire` is `nil` for schemas not parsed from IPC; offset widths and view
      # layouts are then inferred from buffer sizes.
      private def decode_column(
        dt : Arrow::DataType,
        wire : WireField?,
        cursor : Pointer(TableDecodeCursor),
        body : Body,
        pool : Arrow::MemoryPool,
      ) : Arrow::ColumnArray
        if wire && (id = wire.dictionary_id)
          return decode_dictionary(dt, wire.index_type, id, cursor, body, pool)
        end

        case dt.kind
        when .boolean?
          decode_boolean(cursor, body, pool)
        when .int8?
          decode_primitive(Int8, dt, cursor, body, pool)
        when .int16?
          decode_primitive(Int16, dt, cursor, body, pool)
        when .int32?, .date32?, .time32?, .decimal32?
          decode_primitive(Int32, dt, cursor, body, pool)
        when .int64?, .timestamp?, .duration?, .date64?, .time64?, .decimal64?
          decode_primitive(Int64, dt, cursor, body, pool)
        when .uint8?
          decode_primitive(UInt8, dt, cursor, body, pool)
        when .uint16?
          decode_primitive(UInt16, dt, cursor, body, pool)
        when .uint32?
          decode_primitive(UInt32, dt, cursor, body, pool)
        when .uint64?
          decode_primitive(UInt64, dt, cursor, body, pool)
        when .float16?
          decode_primitive(Arrow::Float16, dt, cursor, body, pool)
        when .decimal256?
          decode_primitive(Arrow::Int256, dt, cursor, body, pool)
        when .float32?
          decode_primitive(Float32, dt, cursor, body, pool)
        when .float64?
          decode_primitive(Float64, dt, cursor, body, pool)
        when .utf8_view?
          decode_utf8_to_view(wire, cursor, body, pool)
        when .binary_view?
          decode_binary_to_view(wire, cursor, body, pool)
        when .null?
          node = cursor.value.next_node
          Arrow::NullColumnArray.new(validate_node_length(node))
        when .decimal128?
          decode_fixed_width(dt, 16, alignof(Int128), cursor, body, pool) do |values, len, validity|
            Arrow::Decimal128Array.new(values, len, validity, dt)
          end
        when .interval?
          decode_fixed_width(dt, dt.primitive_byte_width || 16, alignof(Int64), cursor, body, pool) do |values, len, validity|
            Arrow::IntervalArray.new(values, len, validity, dt)
          end
        when .fixed_size_binary?
          decode_fixed_width(dt, dt.fixed_byte_width, 1, cursor, body, pool) do |values, len, validity|
            Arrow::FixedSizeBinaryArray.new(values, len, validity, dt)
          end
        when .fixed_size_list?
          decode_fixed_size_list(dt, wire, cursor, body, pool)
        when .list_view?
          decode_list_view(dt, wire, cursor, body, pool)
        when .union?
          decode_union(dt, wire, cursor, body, pool)
        when .run_end_encoded?
          decode_run_end_encoded(dt, wire, cursor, body, pool)
        when .list?
          decode_list(dt, wire, cursor, body, pool)
        when .struct?
          decode_struct(dt, wire, cursor, body, pool)
        when .map?
          decode_map(dt, wire, cursor, body, pool)
        when .dictionary?
          decoded = decode_column(dt.dict_value_type, wire, cursor, body, pool)
          if decoded.is_a?(Arrow::Utf8ViewArray)
            begin
              Arrow::DictionaryArray.encode(decoded, pool)
            ensure
              decoded.release
            end
          else
            decoded
          end
        else
          raise UnsupportedError.new("Arrow IPC cannot decode DataType #{dt}")
        end
      end

      private def decode_boolean(
        cursor : Pointer(TableDecodeCursor),
        body : Body,
        pool : Arrow::MemoryPool,
      ) : Arrow::BooleanArray
        node = cursor.value.next_node
        val_meta = cursor.value.next_buffer
        data_meta = cursor.value.next_buffer
        len = validate_node_length(node)

        validity = decode_validity(val_meta, body, len, node.null_count, pool)
        val_buf : Arrow::AlignedBuffer? = nil
        begin
          raw = body.slice(data_meta)
          min_bytes = Arrow::ValidityBitmap.bytes_for_bits(len)
          if len > 0 && raw.size < min_bytes
            raise Error.new("Arrow IPC boolean buffer too small (#{raw.size} < #{min_bytes} for length #{len})")
          end
          words = Arrow::ValidityBitmap.words_for_bits(len)
          vb = Arrow::AlignedBuffer.allocate(words.to_i64 * 8_i64, pool: pool, zero: true)
          val_buf = vb
          Intrinsics.memcpy(vb.data_ptr.as(Void*), raw.ptr.as(Void*), min_bytes.to_u64, false) if min_bytes > 0

          rem = len & 63
          if rem > 0
            vb.as_ptr(UInt64)[len >> 6] &= (1_u64 << rem) - 1_u64
          end

          Arrow::BooleanArray.new(Arrow::ValidityBitmap.new(vb, 0, len), validity, len)
        rescue ex
          val_buf.try(&.release)
          validity.try(&.release)
          raise ex
        end
      end

      private def decode_primitive(
        type : T.class,
        dt : Arrow::DataType,
        cursor : Pointer(TableDecodeCursor),
        body : Body,
        pool : Arrow::MemoryPool,
      ) : Arrow::PrimitiveArray(T) forall T
        node = cursor.value.next_node
        val_meta = cursor.value.next_buffer
        data_meta = cursor.value.next_buffer
        len = validate_node_length(node)

        validity = decode_validity(val_meta, body, len, node.null_count, pool)
        val_buf : Arrow::AlignedBuffer? = nil
        begin
          raw = body.slice(data_meta)
          needed = len.to_i64 * sizeof(T).to_i64
          if needed > raw.size
            raise Error.new("Arrow IPC primitive buffer too small (#{raw.size} < #{needed} for length #{len})")
          end
          vb = raw.to_buffer(needed, alignof(T), pool)
          val_buf = vb
          Arrow::PrimitiveArray(T).new(vb, len, validity, dt)
        rescue ex
          val_buf.try(&.release)
          validity.try(&.release)
          raise ex
        end
      end

      private def decode_utf8_to_view(
        wire : WireField?,
        cursor : Pointer(TableDecodeCursor),
        body : Body,
        pool : Arrow::MemoryPool,
      ) : Arrow::Utf8ViewArray
        views_buf, data_bufs, len, validity = decode_var_bytes_buffers(wire, cursor, body, pool)
        Arrow::Utf8ViewArray.new(views_buf, data_bufs, len, validity)
      end

      private def decode_binary_to_view(
        wire : WireField?,
        cursor : Pointer(TableDecodeCursor),
        body : Body,
        pool : Arrow::MemoryPool,
      ) : Arrow::BinaryViewArray
        views_buf, data_bufs, len, validity = decode_var_bytes_buffers(wire, cursor, body, pool)
        Arrow::BinaryViewArray.new(views_buf, data_bufs, len, validity)
      end

      private def decode_var_bytes_buffers(
        wire : WireField?,
        cursor : Pointer(TableDecodeCursor),
        body : Body,
        pool : Arrow::MemoryPool,
      ) : {Arrow::AlignedBuffer, Array(Arrow::AlignedBuffer), Int32, Arrow::ValidityBitmap?}
        node = cursor.value.next_node
        val_meta = cursor.value.next_buffer
        second_meta = cursor.value.next_buffer
        len = validate_node_length(node)

        # Native Arrow Utf8View / BinaryView layout (variadicBufferCounts present):
        # [validity, views (len * 16 bytes), data_buf_0, ..., data_buf_(n-1)]
        is_view = if wire
                    wire.layout.view?
                  else
                    cursor.value.has_variadic? && (len == 0 ? second_meta.length == 0_i64 : second_meta.length == len.to_i64 * 16_i64)
                  end
        if is_view
          return decode_native_view_buffers(node, val_meta, second_meta, len, cursor, body, pool)
        end

        data_meta = cursor.value.next_buffer
        offsets = body.slice(second_meta)
        data = body.slice(data_meta)

        if len == 0
          empty_views = Arrow::AlignedBuffer.allocate(0_i64, pool: pool, zero: false)
          return {empty_views, [] of Arrow::AlignedBuffer, 0, nil}
        end

        large = wire ? wire.layout.large? : offsets.size == (len.to_i64 + 1_i64) * 8_i64
        if offsets.size < (len.to_i64 + 1_i64) * (large ? 8_i64 : 4_i64)
          raise Error.new("Arrow IPC Utf8 offsets buffer too small (#{offsets.size} for length #{len})")
        end

        validity = decode_validity(val_meta, body, len, node.null_count, pool)
        views_buf : Arrow::AlignedBuffer? = nil
        begin
          vb = Arrow::AlignedBuffer.allocate(len.to_i64 * 16_i64, pool: pool, zero: false)
          views_buf = vb
          views = vb.as_ptr(Arrow::StringView)
          data_bufs = if large
                        ViewBuilder(Int64).new(offsets.ptr, data, len, validity, views).build(pool)
                      else
                        ViewBuilder(Int32).new(offsets.ptr, data, len, validity, views).build(pool)
                      end
          {vb, data_bufs, len, validity}
        rescue ex
          views_buf.try(&.release)
          validity.try(&.release)
          raise ex
        end
      ensure
        Arrow.keep_alive(vb)
      end

      # Checks views, and clears those of null rows.
      private def check_views(views : Pointer(Arrow::StringView), length : Int32, buffers : Array(Arrow::AlignedBuffer), validity : Arrow::ValidityBitmap?) : Nil
        Arrow::ViewCheck.copy_valid(views, views, length, validity) if validity
        data = buffers.map(&.data_ptr)
        sizes = buffers.map(&.byte_length)
        check = Arrow::ViewCheck.new(data.to_unsafe, sizes.to_unsafe, buffers.size)
        if row = check.first_invalid(views, length)
          raise Error.new("Arrow IPC Utf8View at row #{row} #{check.problem(views + row)}")
        end
      ensure
        Arrow.keep_alive(buffers)
      end

      private def decode_native_view_buffers(
        node : FieldNode,
        val_meta : BufferMeta,
        views_meta : BufferMeta,
        len : Int32,
        cursor : Pointer(TableDecodeCursor),
        body : Body,
        pool : Arrow::MemoryPool,
      ) : {Arrow::AlignedBuffer, Array(Arrow::AlignedBuffer), Int32, Arrow::ValidityBitmap?}
        n_variadic = cursor.value.next_variadic
        if n_variadic < 0_i64 || n_variadic > 100_000_i64
          raise Error.new("Invalid Arrow IPC variadic buffer count: #{n_variadic}")
        end

        validity : Arrow::ValidityBitmap? = nil
        views_buf : Arrow::AlignedBuffer? = nil
        data_bufs = Array(Arrow::AlignedBuffer).new(n_variadic.to_i32)

        begin
          validity = decode_validity(val_meta, body, len, node.null_count, pool)

          views_bytes_needed = len.to_i64 * 16_i64
          views_raw = body.slice(views_meta)
          if views_raw.size < views_bytes_needed
            raise Error.new("Arrow IPC Utf8View views buffer too small (#{views_raw.size} < #{views_bytes_needed})")
          end
          # Null slots are cleared below. The same bytes may back another column of a
          # hostile body, so do that in a private copy.
          source = validity ? Body.new(views_raw.ptr, views_raw.size) : views_raw
          vb = source.to_buffer(views_bytes_needed, alignof(Arrow::StringView), pool)
          views_buf = vb

          n_variadic.to_i32.times do
            dm = cursor.value.next_buffer
            raw = body.slice(dm)
            data_bufs << raw.to_buffer(raw.size, 1, pool)
          end

          check_views(vb.as_ptr(Arrow::StringView), len, data_bufs, validity)

          {vb, data_bufs, len, validity}
        rescue ex
          data_bufs.each(&.release)
          views_buf.try(&.release)
          validity.try(&.release)
          raise ex
        end
      ensure
        Arrow.keep_alive(vb)
      end

      private def decode_dictionary(
        dt : Arrow::DataType,
        index_type : Arrow::DataType,
        id : Int64,
        cursor : Pointer(TableDecodeCursor),
        body : Body,
        pool : Arrow::MemoryPool,
      ) : Arrow::DictionaryArray
        store = cursor.value.dictionaries
        raise Error.new("Arrow IPC column is dictionary-encoded, but dictionary #{id} is not available") unless store
        node = cursor.value.next_node
        val_meta = cursor.value.next_buffer
        data_meta = cursor.value.next_buffer
        len = validate_node_length(node)
        # A writer may omit the dictionary when no row of the column uses it.
        all_null = node.null_count == len
        values = all_null && !store.has?(id) ? Arrow.empty_array(dt.dict_value_type, pool) : store.fetch(id).retain

        validity : Arrow::ValidityBitmap? = nil
        keys_buf : Arrow::AlignedBuffer? = nil
        begin
          validity = decode_validity(val_meta, body, len, node.null_count, pool)
          raw = body.slice(data_meta)
          kb = Arrow::AlignedBuffer.allocate(len.to_i64 * 4_i64, pool: pool, zero: false)
          keys_buf = kb
          dst = kb.as_ptr(Int32)
          case index_type.kind
          when .int8?   then decode_keys(Int8, raw, dst, len, validity, values.length)
          when .int16?  then decode_keys(Int16, raw, dst, len, validity, values.length)
          when .int32?  then decode_keys(Int32, raw, dst, len, validity, values.length)
          when .int64?  then decode_keys(Int64, raw, dst, len, validity, values.length)
          when .uint8?  then decode_keys(UInt8, raw, dst, len, validity, values.length)
          when .uint16? then decode_keys(UInt16, raw, dst, len, validity, values.length)
          when .uint32? then decode_keys(UInt32, raw, dst, len, validity, values.length)
          else               decode_keys(UInt64, raw, dst, len, validity, values.length)
          end
          Arrow::DictionaryArray.new(Arrow::Int32Array.new(kb, len, nil, Arrow::DataType.int32), values, validity, dt)
        rescue ex
          keys_buf.try(&.release)
          validity.try(&.release)
          values.release
          raise ex
        end
      end

      # Widens indices to `Int32`, checking them against `size` and zeroing null slots.
      private def decode_keys(
        type : T.class,
        raw : Body,
        dst : Pointer(Int32),
        len : Int32,
        validity : Arrow::ValidityBitmap?,
        size : Int32,
      ) : Nil forall T
        if raw.size < len.to_i64 * sizeof(T)
          raise Error.new("Arrow IPC dictionary index buffer too small (#{raw.size} bytes for length #{len})")
        end
        i = 0
        while i < len
          if validity.nil? || validity.valid?(i)
            key = uninitialized T
            Intrinsics.memcpy(pointerof(key).as(Void*), (raw.ptr + i.to_i64 * sizeof(T)).as(Void*), sizeof(T).to_u64, false)
            if key < 0 || key >= size
              raise Error.new("Arrow IPC dictionary index #{key} at row #{i} out of bounds for #{size} values")
            end
            dst[i] = key.to_i32!
          else
            dst[i] = 0
          end
          i += 1
        end
      end

      protected def map_entries_type(dt : Arrow::DataType) : Arrow::DataType
        Arrow::DataType.struct_type(dt.child_fields || [] of Arrow::Field)
      end

      # Copies `len + 1` list or map offsets into a pool buffer, narrowing 64-bit ones.
      private def decode_offsets(meta : BufferMeta, body : Body, len : Int32, large : Bool, pool : Arrow::MemoryPool) : Arrow::AlignedBuffer
        raw = body.slice(meta)
        needed = (len.to_i64 + 1_i64) * (large ? 8_i64 : 4_i64)
        # Writers may leave the offsets of an empty array out, or leave one that points
        # past the child, which they cut to no elements.
        return Arrow::AlignedBuffer.allocate(4_i64, pool: pool, zero: true) if len == 0
        if raw.size < needed
          raise Error.new("Arrow IPC List offsets buffer too small (#{raw.size} < #{needed} for length #{len})")
        end

        if large
          buf = Arrow::AlignedBuffer.allocate((len.to_i64 + 1_i64) * 4_i64, pool: pool, zero: false)
          dst = buf.as_ptr(Int32)
          (len.to_i64 + 1).times do |i|
            value = 0_i64
            Intrinsics.memcpy(pointerof(value).as(Void*), (raw.ptr + i * 8).as(Void*), 8_u64, false)
            # Out-of-range values become -1, which `validate_offsets` rejects.
            dst[i] = 0 <= value <= Int32::MAX ? value.to_i32! : -1
          end
          buf
        else
          raw.to_buffer(needed, alignof(Int32), pool)
        end
      end

      # Raises unless offsets start at or above 0, never decrease, and end within the child.
      private def validate_offsets(offsets : Pointer(Int32), len : Int32, child_length : Int32) : Nil
        decreasing = false
        i = 0
        while i < len
          decreasing |= offsets[i] > offsets[i &+ 1]
          i &+= 1
        end
        if decreasing || offsets[0] < 0 || offsets[len] > child_length
          raise Error.new("Invalid Arrow IPC List offsets (first #{offsets[0]}, last #{offsets[len]}, child length #{child_length})")
        end
      end

      private def decode_map(
        dt : Arrow::DataType,
        wire : WireField?,
        cursor : Pointer(TableDecodeCursor),
        body : Body,
        pool : Arrow::MemoryPool,
      ) : Arrow::MapArray
        node = cursor.value.next_node
        val_meta = cursor.value.next_buffer
        off_meta = cursor.value.next_buffer
        len = validate_node_length(node)

        validity = decode_validity(val_meta, body, len, node.null_count, pool)
        off_buf : Arrow::AlignedBuffer? = nil
        entries : Arrow::StructArray? = nil
        begin
          ob = decode_offsets(off_meta, body, len, false, pool)
          off_buf = ob

          ch = decode_struct(map_entries_type(dt), wire.try(&.children[0]), cursor, body, pool)
          entries = ch
          validate_offsets(ob.as_ptr(Int32), len, ch.length)
          Arrow::MapArray.new(ob, ch, len, validity, 0, dt)
        rescue ex
          entries.try(&.release)
          off_buf.try(&.release)
          validity.try(&.release)
          raise ex
        end
      end

      private def decode_list(
        dt : Arrow::DataType,
        wire : WireField?,
        cursor : Pointer(TableDecodeCursor),
        body : Body,
        pool : Arrow::MemoryPool,
      ) : Arrow::ListArray
        node = cursor.value.next_node
        val_meta = cursor.value.next_buffer
        off_meta = cursor.value.next_buffer
        len = validate_node_length(node)

        validity = decode_validity(val_meta, body, len, node.null_count, pool)
        off_buf : Arrow::AlignedBuffer? = nil
        child : Arrow::ColumnArray? = nil
        begin
          ob = decode_offsets(off_meta, body, len, wire ? wire.layout.large? : false, pool)
          off_buf = ob

          ch = decode_column(dt.list_element_type, wire.try(&.children[0]), cursor, body, pool)
          child = ch
          validate_offsets(ob.as_ptr(Int32), len, ch.length)
          Arrow::ListArray.new(ob, ch, len, validity, 0, dt)
        rescue ex
          child.try(&.release)
          off_buf.try(&.release)
          validity.try(&.release)
          raise ex
        end
      end

      private def decode_struct(
        dt : Arrow::DataType,
        wire : WireField?,
        cursor : Pointer(TableDecodeCursor),
        body : Body,
        pool : Arrow::MemoryPool,
      ) : Arrow::StructArray
        node = cursor.value.next_node
        val_meta = cursor.value.next_buffer
        len = validate_node_length(node)

        validity = decode_validity(val_meta, body, len, node.null_count, pool)
        struct_fields = dt.struct_fields
        names = Array(String).new(struct_fields.size) { |i| struct_fields[i][0] }
        children = Array(Arrow::ColumnArray).new(struct_fields.size)
        begin
          struct_fields.each_with_index do |(_, cdt), i|
            children << decode_column(cdt, wire.try(&.children[i]), cursor, body, pool)
          end
          Arrow::StructArray.new(names, children, len, validity, dt)
        rescue ex
          children.each(&.release)
          validity.try(&.release)
          raise ex
        end
      end
    end

    # Streaming writer for the official Apache Arrow IPC Stream format.
    #
    # ```
    # io = IO::Memory.new
    # writer = Arrow::IPC::StreamWriter.new(io, schema)
    # writer.write_schema
    # writer.write_batch(batch)
    # writer.finish
    # ```
    class StreamWriter
      # Destination `IO` receiving the Arrow IPC Stream bytes.
      getter io : IO
      # Schema written at the head of the stream, or `nil` until provided.
      getter schema : Arrow::Schema?
      # Returns `true` after `#finish` has written the EOS marker.
      getter? finished : Bool = false

      @pool : Arrow::MemoryPool
      @encoder : MessageEncoder? = nil

      # Creates a streaming writer targeting `io` with optional initial `schema`, `pool`,
      # and `options`.
      def initialize(
        @io : IO,
        @schema : Arrow::Schema? = nil,
        @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        @options : WriteOptions = WriteOptions.new,
      )
      end

      # Writes the initial encapsulated Arrow IPC `Schema` message if not yet written.
      def write_schema(schema : Arrow::Schema? = @schema) : Nil
        raise Error.new("StreamWriter already finished") if @finished
        target = schema || raise Error.new("StreamWriter requires a schema")
        start(target)
      end

      private def start(schema : Arrow::Schema) : MessageEncoder
        if encoder = @encoder
          return encoder
        end
        encoder = MessageEncoder.new(schema, @options, @pool)
        encoder.schema_message.write_to(@io)
        @schema = schema
        @encoder = encoder
      end

      # Writes an encapsulated `RecordBatch` message, preceded by the dictionaries it
      # changes and automatically writing the schema first if needed.
      def write_batch(
        batch : Arrow::RecordBatch,
        pool : Arrow::MemoryPool = @pool,
      ) : Nil
        raise Error.new("StreamWriter already finished") if @finished
        start(@schema || batch.schema).encode(batch, pool) { |message| message.write_to(@io) }
      end

      # Writes the Arrow IPC end-of-stream (`0xFFFFFFFF 0x00000000`) marker and marks the writer finished.
      def finish : Nil
        return if @finished
        write_schema if @schema
        WireCodec.write_eos(@io)
        close
      end

      # Releases dictionaries kept for comparison. `#finish` does this too; call it when
      # abandoning a stream early. Does not close `#io`.
      def close : Nil
        @finished = true
        @encoder.try(&.close)
      end

      # Encodes `schema` and `batches` directly into an exact-sized Arrow IPC Stream byte buffer.
      def self.encode_stream(
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : WriteOptions = WriteOptions.new,
      ) : Bytes
        encoder = MessageEncoder.new(schema, options, pool)
        messages = [encoder.schema_message]
        begin
          batches.each { |batch| encoder.encode_into(messages, batch, pool) }
          size = messages.sum(&.size) + EOS_MARKER.size
          if size > Int32::MAX
            raise Error.new("Arrow IPC stream size #{size} exceeds maximum single Bytes capacity")
          end
          result = WireCodec.alloc_uninitialized_bytes(size.to_i32)
          target = result.to_unsafe
          messages.each { |message| target = message.write_to(target) }
          EOS_MARKER.copy_to(target, EOS_MARKER.size)
          result
        ensure
          messages.each(&.release)
          encoder.close
        end
      end

      # Drains an `Arrow::BatchStream` into `io` in Arrow IPC Stream format, releasing
      # each batch after writing and returning the total number of rows written.
      def self.write_stream(
        stream : Arrow::BatchStream,
        io : IO,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : WriteOptions = WriteOptions.new,
      ) : Int64
        # The stream is closed even if its schema cannot be written.
        writer = new(io, stream.schema, pool, options)
        writer.write_schema
        rows = 0_i64
        stream.each_batch do |batch|
          begin
            writer.write_batch(batch, pool)
            rows += batch.row_count
          ensure
            batch.release
          end
        end
        writer.finish
        rows
      ensure
        begin
          writer.try(&.close)
        ensure
          stream.close
        end
      end
    end

    # Streaming reader for the official Apache Arrow IPC Stream format.
    #
    # Threads may share one reader: each call to `#read_batch` returns a different batch.
    # Malformed or truncated input raises `Arrow::Error`; other failures of `#io` pass
    # through.
    #
    # ```
    # reader = Arrow::IPC::StreamReader.new(io)
    # schema = reader.read_schema
    # while batch = reader.read_batch
    #   begin
    #     puts batch.row_count
    #   ensure
    #     batch.release
    #   end
    # end
    # ```
    class StreamReader
      # Source `IO` containing the Arrow IPC Stream.
      getter io : IO

      @decoder = MessageDecoder.new
      @finished = false
      @lock = Sync::Mutex.new

      # Creates a streaming reader over `io`.
      def initialize(@io : IO)
      end

      # Cached `Arrow::Schema` parsed by `#read_schema`, or `nil` before reading.
      def schema : Arrow::Schema?
        @decoder.schema?
      end

      # Releases dictionaries kept for later batches. Reaching the end of the stream
      # does this too; call it when abandoning a stream early. Does not close `#io`.
      def close : Nil
        @decoder.close
      end

      # Reads and caches the leading Arrow IPC `Schema` message from the stream.
      def read_schema : Arrow::Schema
        @lock.synchronize { load_schema }
      end

      private def load_schema : Arrow::Schema
        if existing = @decoder.schema?
          return existing
        end

        table, body = WireCodec.read_message(@io, Arrow::MemoryPool.default) ||
                      raise Error.new("Unexpected EOF while reading Arrow IPC Schema message")
        body.owner.try(&.release)
        parsed = IPC.wrap_decode_errors { MetadataCodec.parse_schema_message(table) }
        @decoder = MessageDecoder.new(parsed)
        parsed
      end

      # Reads the next `RecordBatch` from the stream, or returns `nil` at EOS/EOF.
      # Caller owns the returned batch and must call `#release`.
      def read_batch(pool : Arrow::MemoryPool = Arrow::MemoryPool.default) : Arrow::RecordBatch?
        @lock.synchronize do
          return nil if @finished
          load_schema
          while message = WireCodec.read_message(@io, pool)
            table, body = message
            begin
              batch = @decoder.decode_message(table, body, pool)
            ensure
              body.owner.try(&.release)
            end
            return batch if batch
          end
          @finished = true
          close
          nil
        end
      end

      # Decodes a complete Arrow IPC Stream byte slice into `{Schema, Array(RecordBatch)}`.
      def self.decode_stream(
        bytes : Bytes,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : {Arrow::Schema, Array(Arrow::RecordBatch)}
        io = IO::Memory.new(bytes, writable: false)
        reader = new(io)
        schema = reader.read_schema
        batches = [] of Arrow::RecordBatch
        begin
          while batch = reader.read_batch(pool)
            batches << batch
          end
          {schema.is_a?(WireSchema) ? schema.written : schema, batches}
        rescue ex
          batches.each(&.release)
          raise ex
        ensure
          reader.close
        end
      end
    end

    # Writer for the official Apache Arrow IPC File (Feather v2, `.arrow`/`.feather`) format.
    #
    # ```
    # io = IO::Memory.new
    # writer = Arrow::IPC::FileWriter.new(io, schema)
    # writer.write_batch(batch)
    # writer.finish
    # ```
    class FileWriter
      # Destination `IO` receiving the Arrow IPC File (Feather v2) bytes.
      getter io : IO
      # Schema stored in the file header and footer, or `nil` until provided.
      getter schema : Arrow::Schema?
      # `Block` descriptors accumulated for each written `RecordBatch`.
      getter blocks : Array(Block)
      # `Block` descriptors accumulated for each written dictionary or dictionary delta.
      getter dictionary_blocks : Array(Block)
      # Returns `true` after `#finish` has written the footer and trailing magic.
      getter? finished : Bool = false

      @pool : Arrow::MemoryPool
      @pos : Int64 = 0_i64
      @encoder : MessageEncoder? = nil

      # Creates an Arrow IPC File writer targeting `io` with optional initial `schema`,
      # `pool`, and `options`.
      def initialize(
        @io : IO,
        @schema : Arrow::Schema? = nil,
        @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        @options : WriteOptions = WriteOptions.new,
      )
        @blocks = [] of Block
        @dictionary_blocks = [] of Block
      end

      # Writes the `"ARROW1\0\0"` file header magic and initial `Schema` message.
      def write_schema(schema : Arrow::Schema? = @schema) : Nil
        raise Error.new("FileWriter already finished") if @finished
        target = schema || raise Error.new("FileWriter requires a schema")
        start(target)
      end

      private def start(schema : Arrow::Schema) : MessageEncoder
        if encoder = @encoder
          return encoder
        end
        encoder = MessageEncoder.new(schema, @options, @pool, append_only: true)
        message = encoder.schema_message
        @io.write(FILE_HEADER_MAGIC)
        message.write_to(@io)
        @pos = FILE_HEADER_MAGIC.size.to_i64 + message.size
        @schema = schema
        @encoder = encoder
      end

      # Writes a `RecordBatch` block and records its `Block` offset/size for the file footer.
      def write_batch(
        batch : Arrow::RecordBatch,
        pool : Arrow::MemoryPool = @pool,
      ) : Block
        raise Error.new("FileWriter already finished") if @finished
        start(@schema || batch.schema).encode(batch, pool) do |message|
          message.write_to(@io)
          record(message)
        end
        @blocks.last
      end

      # Notes the block of a message just written.
      private def record(message : Message) : Nil
        block = Block.new(@pos, message.metadata_length, message.body_length)
        (message.kind.dictionary_batch? ? @dictionary_blocks : @blocks) << block
        @pos += message.size
      end

      # Writes the EOS marker, FlatBuffers `Footer`, 4-byte footer length, and trailing `"ARROW1"` magic.
      def finish : Nil
        return if @finished
        encoder = start(@schema || raise Error.new("FileWriter requires a schema"))
        write_trailer(@io, encoder)
        close
      end

      private def write_trailer(io : IO, encoder : MessageEncoder) : Nil
        WireCodec.write_eos(io)
        footer = MetadataCodec.encode_footer(encoder.schema, @dictionary_blocks, @blocks, encoder.wires)
        io.write(footer)
        io.write_bytes(footer.size.to_i32, IO::ByteFormat::LittleEndian)
        io.write(FILE_MAGIC)
      end

      # Releases dictionaries kept for comparison. `#finish` does this too; call it when
      # abandoning a file early. Does not close `#io`.
      def close : Nil
        @finished = true
        @encoder.try(&.close)
      end

      # Writes `schema` and all `batches` as a complete Arrow IPC File (Feather v2) to `io`.
      def self.write_file(
        io : IO,
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : WriteOptions = WriteOptions.new,
      ) : Nil
        writer = new(io, schema, pool, options)
        begin
          if io.is_a?(IO::Memory) && io.writable? && io.pos == 0 && io.bytesize == 0
            writer.write_all_into(io, batches)
          else
            writer.write_schema
            batches.each { |b| writer.write_batch(b, pool) }
            writer.finish
          end
        ensure
          writer.close
        end
      end

      # Writes a whole file into the empty `io`, growing it only once.
      protected def write_all_into(io : IO::Memory, batches : Array(Arrow::RecordBatch)) : Nil
        encoder = MessageEncoder.new(@schema || raise(Error.new("FileWriter requires a schema")), @options, @pool, append_only: true)
        @encoder = encoder
        messages = [encoder.schema_message]
        begin
          batches.each { |batch| encoder.encode_into(messages, batch, @pool) }
          @pos = FILE_HEADER_MAGIC.size.to_i64 + messages[0].size
          messages.each { |message| record(message) unless message.kind.schema? }
          trailer = IO::Memory.new
          write_trailer(trailer, encoder)
          total = @pos + trailer.size
          if total > Int32::MAX
            raise Error.new("Arrow IPC file size #{total} exceeds maximum single IO::Memory capacity")
          end

          io.pos = total.to_i32 - 1
          io.write_byte(0_u8)
          target = io.to_slice.to_unsafe
          FILE_HEADER_MAGIC.copy_to(target, FILE_HEADER_MAGIC.size)
          target += FILE_HEADER_MAGIC.size
          messages.each { |message| target = message.write_to(target) }
          trailer.to_slice.copy_to(target, trailer.size)
        ensure
          messages.each(&.release)
        end
      end

      # Streams batches from `stream` into a complete Arrow IPC File in `io`, releasing
      # each batch after writing and returning the total number of rows written.
      def self.write_stream(
        stream : Arrow::BatchStream,
        io : IO,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : WriteOptions = WriteOptions.new,
      ) : Int64
        # The stream is closed even if its schema cannot be written.
        writer = new(io, stream.schema, pool, options)
        writer.write_schema
        rows = 0_i64
        stream.each_batch do |batch|
          begin
            writer.write_batch(batch, pool)
            rows += batch.row_count
          ensure
            batch.release
          end
        end
        writer.finish
        rows
      ensure
        begin
          writer.try(&.close)
        ensure
          stream.close
        end
      end
    end

    # Random-access reader for the official Apache Arrow IPC File (Feather v2) format.
    #
    # Threads may share one reader. Two readers must not share one `IO` across threads.
    # Malformed or truncated input raises `Arrow::Error`; other failures of `#io` pass
    # through.
    #
    # ```
    # reader = Arrow::IPC::FileReader.new(io)
    # puts reader.schema
    # batch = reader.read_batch(0)
    # begin
    #   puts batch.row_count
    # ensure
    #   batch.release
    # end
    # ```
    class FileReader
      # Seekable source `IO` containing the Arrow IPC File.
      getter io : IO
      # Decoded `Footer` parsed from the end of the file.
      getter footer : Footer

      @dictionaries : DictionaryStore? = nil
      # Guards the position of `#io` and the dictionaries.
      @lock = Sync::Mutex.new

      # Opens an Arrow IPC File from seekable `io` and parses its footer.
      def initialize(@io : IO)
        @footer = FileReader.read_footer(@io)
      end

      # Reads batches from `io` using an already parsed `footer`.
      def initialize(@io : IO, @footer : Footer)
      end

      # Returns the `Arrow::Schema` stored in the file footer.
      def schema : Arrow::Schema
        @footer.schema
      end

      # Returns the number of `RecordBatch` blocks in the file.
      def num_record_batches : Int32
        @footer.record_batches.size
      end

      # Random-access reads the `RecordBatch` at `index`. Caller must call `#release`.
      def read_batch(
        index : Int32,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Arrow::RecordBatch
        read_batch(index, pool, nil)
      end

      # Decodes only the columns of `projection`.
      protected def read_batch(index : Int32, pool : Arrow::MemoryPool, projection : Projection?) : Arrow::RecordBatch
        if @footer.dictionaries.empty? || !(projection.nil? || projection.dictionaries?(@footer.schema))
          table, body = @lock.synchronize { FileReader.read_batch_message(@io, @footer, index, pool) }
          FileReader.decode_batch(table, body, @footer.schema, pool, projection) { nil }
        else
          @lock.synchronize do
            table, body = FileReader.read_batch_message(@io, @footer, index, pool)
            FileReader.decode_batch(table, body, @footer.schema, pool, projection) { dictionaries(pool) }
          end
        end
      end

      # Releases dictionaries cached for later reads. Does not close `#io`.
      def close : Nil
        @lock.synchronize { drop_dictionaries }
      end

      private def drop_dictionaries : Nil
        @dictionaries.try(&.release)
        @dictionaries = nil
      end

      private def dictionaries(pool : Arrow::MemoryPool) : DictionaryStore
        cached = @dictionaries
        return cached if cached && cached.pool.same?(pool)
        drop_dictionaries
        @dictionaries = FileReader.read_dictionaries(@io, @footer, pool)
      end

      # Reads every `RecordBatch` in the file. Caller must call `#release` on each.
      def read_all(pool : Arrow::MemoryPool = Arrow::MemoryPool.default) : Array(Arrow::RecordBatch)
        batches = Array(Arrow::RecordBatch).new(num_record_batches)
        begin
          num_record_batches.times do |i|
            batches << read_batch(i, pool)
          end
          batches
        rescue ex
          batches.each(&.release)
          raise ex
        end
      end

      # Validates header/footer magic and parses the FlatBuffers `Footer` from seekable `io`.
      def self.read_footer(io : IO) : Footer
        IPC.wrap_decode_errors { load_footer(io) }
      end

      private def self.load_footer(io : IO) : Footer
        file_size = Arrow::File::IOUtils.io_size(io)
        if file_size < 18_i64
          raise Error.new("Arrow IPC file too small (#{file_size} bytes)")
        end

        header = Arrow::File::IOUtils.read_range(io, 0_i64, 6)
        unless header == FILE_MAGIC
          raise UnsupportedError.new("Feather V1 files are not supported, only V2") if header[0, 4] == "FEA1".to_slice
          raise Error.new("Invalid Arrow IPC file header magic")
        end

        trailer_bytes, _, _ = Arrow::File::IOUtils.read_tail(io, 10)
        footer_len = IO::ByteFormat::LittleEndian.decode(Int32, trailer_bytes[0, 4])
        unless trailer_bytes[4, 6] == FILE_MAGIC
          raise Error.new("Invalid Arrow IPC file trailing magic")
        end

        if footer_len <= 0 || footer_len.to_i64 > file_size - 18_i64
          raise Error.new("Invalid Arrow IPC footer length: #{footer_len}")
        end

        footer_bytes = Arrow::File::IOUtils.read_range(io, file_size - 10_i64 - footer_len.to_i64, footer_len)
        MetadataCodec.parse_footer(footer_bytes)
      end

      # Decodes every dictionary block of `footer`. The caller must release the result.
      protected def self.read_dictionaries(io : IO, footer : Footer, pool : Arrow::MemoryPool) : DictionaryStore
        store = DictionaryStore.new(pool)
        begin
          footer.dictionaries.each_with_index do |block, i|
            table, body = read_block(io, block, "dictionary block #{i}", pool)
            begin
              IPC.wrap_decode_errors do
                WireCodec.decode_dictionary_batch_message(table, body, footer.schema, store, allow_replacement: false)
              end
            ensure
              body.owner.try(&.release)
            end
          end
          store
        rescue ex
          store.release
          raise ex
        end
      end

      private def self.read_block(io : IO, block : Block, name : String, pool : Arrow::MemoryPool) : {FlatBuffers::Table, Body}
        raise Error.new("Invalid Arrow IPC offset #{block.offset} for #{name}") if block.offset < 0
        message = IPC.wrap_decode_errors do
          io.seek(block.offset, IO::Seek::Set)
          WireCodec.read_message(io, pool)
        end
        message || raise Error.new("Unexpected EOF reading Arrow IPC #{name}")
      end

      protected def self.read_batch_message(io : IO, footer : Footer, index : Int32, pool : Arrow::MemoryPool) : {FlatBuffers::Table, Body}
        if index < 0 || index >= footer.record_batches.size
          raise IndexOutOfBoundsError.new(
            "Arrow IPC batch index #{index} out of bounds for #{footer.record_batches.size} batches"
          )
        end
        read_block(io, footer.record_batches[index], "RecordBatch block #{index}", pool)
      end

      # Decodes a batch message, releasing its body.
      protected def self.decode_batch(table : FlatBuffers::Table, body : Body, schema : Arrow::Schema, pool : Arrow::MemoryPool, projection : Projection? = nil, & : -> DictionaryStore?) : Arrow::RecordBatch
        IPC.wrap_decode_errors do
          WireCodec.decode_record_batch_message(table, body, schema, pool, yield, projection)
        end
      ensure
        body.owner.try(&.release)
      end

      # Seeks to block `index` in `footer` and decodes its `RecordBatch` from `io`.
      # Reads the file's dictionaries on every call unless `dictionaries` is given;
      # prefer `#read_batch` for files with dictionary-encoded columns.
      def self.read_batch_at(
        io : IO,
        footer : Footer,
        index : Int32,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        dictionaries : DictionaryStore? = nil,
      ) : Arrow::RecordBatch
        table, body = read_batch_message(io, footer, index, pool)
        own_store : DictionaryStore? = nil
        begin
          decode_batch(table, body, footer.schema, pool) do
            dictionaries || (own_store = read_dictionaries(io, footer, pool) unless footer.dictionaries.empty?)
          end
        ensure
          own_store.try(&.release)
        end
      end

      # Reads an entire Arrow IPC File from `io`, returning `{Schema, Array(RecordBatch)}`.
      def self.read_file(
        io : IO,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : {Arrow::Schema, Array(Arrow::RecordBatch)}
        reader = new(io)
        begin
          schema = reader.schema
          {schema.is_a?(WireSchema) ? schema.written : schema, reader.read_all(pool)}
        ensure
          reader.close
        end
      end
    end
  end
end
