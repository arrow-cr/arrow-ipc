require "arrow-array"
require "arrow-select"
require "./flatbuffers"

module Arrow
  # Official Apache Arrow IPC Stream Format & Arrow IPC File (Feather v2) Format
  # encoder and decoder.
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
  module IPC
    extend self

    CONTINUATION_MARKER = 0xFFFFFFFF_u32
    EOS_MARKER          = Bytes[0xFF_u8, 0xFF_u8, 0xFF_u8, 0xFF_u8, 0x00_u8, 0x00_u8, 0x00_u8, 0x00_u8]
    FILE_MAGIC          = Bytes[0x41_u8, 0x52_u8, 0x52_u8, 0x4F_u8, 0x57_u8, 0x31_u8]
    FILE_HEADER_MAGIC   = Bytes[0x41_u8, 0x52_u8, 0x52_u8, 0x4F_u8, 0x57_u8, 0x31_u8, 0x00_u8, 0x00_u8]
    ZERO_PADDING_8      = Bytes[0_u8, 0_u8, 0_u8, 0_u8, 0_u8, 0_u8, 0_u8, 0_u8]

    # Arrow Schema.fbs MetadataVersion
    METADATA_VERSION_V1 = 0_i16
    METADATA_VERSION_V2 = 1_i16
    METADATA_VERSION_V3 = 2_i16
    METADATA_VERSION_V4 = 3_i16
    METADATA_VERSION_V5 = 4_i16

    # Arrow Schema.fbs Endianness
    ENDIANNESS_LITTLE = 0_i16
    ENDIANNESS_BIG    = 1_i16

    # Arrow Schema.fbs Precision
    PRECISION_HALF   = 0_i16
    PRECISION_SINGLE = 1_i16
    PRECISION_DOUBLE = 2_i16

    # Arrow Schema.fbs DateUnit
    DATE_UNIT_DAY         = 0_i16
    DATE_UNIT_MILLISECOND = 1_i16

    # Arrow Schema.fbs TimeUnit
    TIME_UNIT_SECOND      = 0_i16
    TIME_UNIT_MILLISECOND = 1_i16
    TIME_UNIT_MICROSECOND = 2_i16
    TIME_UNIT_NANOSECOND  = 3_i16

    # Arrow Schema.fbs Type union discriminators
    ARROW_TYPE_NONE           =  0_u8
    ARROW_TYPE_NULL           =  1_u8
    ARROW_TYPE_INT            =  2_u8
    ARROW_TYPE_FLOATING_POINT =  3_u8
    ARROW_TYPE_BINARY         =  4_u8
    ARROW_TYPE_UTF8           =  5_u8
    ARROW_TYPE_BOOL           =  6_u8
    ARROW_TYPE_DECIMAL        =  7_u8
    ARROW_TYPE_DATE           =  8_u8
    ARROW_TYPE_TIME           =  9_u8
    ARROW_TYPE_TIMESTAMP      = 10_u8
    ARROW_TYPE_INTERVAL       = 11_u8
    ARROW_TYPE_LIST           = 12_u8
    ARROW_TYPE_STRUCT         = 13_u8
    ARROW_TYPE_MAP            = 17_u8
    ARROW_TYPE_DURATION       = 18_u8
    ARROW_TYPE_LARGE_BINARY   = 19_u8
    ARROW_TYPE_LARGE_UTF8     = 20_u8
    ARROW_TYPE_BINARY_VIEW    = 23_u8
    ARROW_TYPE_UTF8_VIEW      = 24_u8

    # Arrow Message.fbs MessageHeader union discriminators
    MESSAGE_HEADER_NONE             = 0_u8
    MESSAGE_HEADER_SCHEMA           = 1_u8
    MESSAGE_HEADER_DICTIONARY_BATCH = 2_u8
    MESSAGE_HEADER_RECORD_BATCH     = 3_u8

    # Arrow `FieldNode` struct (16 bytes, align 8).
    struct FieldNode
      getter length : Int64
      getter null_count : Int64

      def initialize(@length : Int64, @null_count : Int64)
      end
    end

    # Arrow `Buffer` struct (16 bytes, align 8).
    struct BufferMeta
      getter offset : Int64
      getter length : Int64

      def initialize(@offset : Int64, @length : Int64)
      end
    end

    # Arrow File.fbs `Block` struct (24 bytes, align 8).
    struct Block
      getter offset : Int64
      getter metadata_length : Int32
      getter body_length : Int64

      def initialize(@offset : Int64, @metadata_length : Int32, @body_length : Int64)
      end
    end

    # Decoded Arrow IPC File `Footer`.
    struct Footer
      getter version : Int16
      getter schema : Arrow::Schema
      getter dictionaries : Array(Block)
      getter record_batches : Array(Block)

      def initialize(
        @version : Int16,
        @schema : Arrow::Schema,
        @dictionaries : Array(Block),
        @record_batches : Array(Block),
      )
      end
    end

    @[AlwaysInline]
    def align8(n : Int64) : Int64
      (n + 7_i64) & ~7_i64
    end

    # Encodes a `Schema` and `RecordBatch`es into an Apache Arrow IPC Stream byte buffer.
    def encode_stream(
      schema : Arrow::Schema,
      batches : Array(Arrow::RecordBatch),
      pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
    ) : Bytes
      StreamWriter.encode_stream(schema, batches, pool)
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
    def encode_schema_message(schema : Arrow::Schema) : Bytes
      fb_bytes = MetadataCodec.encode_schema_message(schema)
      padded_fb_len = align8(fb_bytes.size.to_i64).to_i32
      buf = Bytes.new(8 + padded_fb_len, 0_u8)
      IO::ByteFormat::LittleEndian.encode(CONTINUATION_MARKER, buf[0, 4])
      IO::ByteFormat::LittleEndian.encode(padded_fb_len, buf[4, 4])
      fb_bytes.copy_to(buf[8, fb_bytes.size]) if fb_bytes.size > 0
      buf
    end

    # Encodes `schema` as a raw Flatbuffer `Message(Schema)` (without
    # continuation marker or length prefix), matching Arrow Flight
    # `FlightData.data_header`.
    def encode_schema_flatbuffer(schema : Arrow::Schema) : Bytes
      MetadataCodec.encode_schema_message(schema)
    end

    # Encodes `batch` into `{raw_flatbuffer_message, aligned_data_body}`
    # matching Arrow Flight `FlightData.{data_header, data_body}`.
    def encode_record_batch_parts(
      batch : Arrow::RecordBatch,
      pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
    ) : {Bytes, Bytes}
      WireCodec.encode_record_batch_parts(batch, pool)
    end

    # Decodes an Arrow IPC `Schema` from either:
    # - Encapsulated IPC v5 (`0xFFFFFFFF` + `int32_le(len)` + Flatbuffer `Message(Schema)`)
    # - Encapsulated IPC v4 (`int32_le(len)` + Flatbuffer `Message(Schema)`)
    # - Raw Flatbuffer `Message(Schema)` (e.g. `FlightData.data_header`)
    def decode_schema_message(bytes : Bytes) : Arrow::Schema
      msg_table = WireCodec.unwrap_message_table(bytes)
      header_type = msg_table.get_u8(1, 0_u8)
      unless header_type == MESSAGE_HEADER_SCHEMA
        raise Error.new("Expected Arrow IPC Schema message (1), got header_type=#{header_type}")
      end
      schema_tbl = msg_table.get_table(2) || raise Error.new("Arrow IPC Schema message missing header table")
      MetadataCodec.parse_schema(schema_tbl)
    end

    # Decodes a `RecordBatch` from Arrow Flight `FlightData.{data_header, data_body}`.
    # Accepts both raw Flatbuffer `Message(RecordBatch)` and encapsulated IPC framing.
    def decode_record_batch_parts(
      header_fb : Bytes,
      body : Bytes,
      schema : Arrow::Schema,
      pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
    ) : Arrow::RecordBatch
      msg_table = WireCodec.unwrap_message_table(header_fb)
      header_type = msg_table.get_u8(1, 0_u8)
      unless header_type == MESSAGE_HEADER_RECORD_BATCH
        raise Error.new("Expected Arrow IPC RecordBatch message (3), got header_type=#{header_type}")
      end
      rb_tbl = msg_table.get_table(2) || raise Error.new("Arrow IPC RecordBatch message missing header table")
      WireCodec.decode_record_batch(rb_tbl, body, schema, pool)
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
    module MetadataCodec
      extend self

      def encode_schema_message(schema : Arrow::Schema) : Bytes
        fb = FlatBuffers::Builder.new(256)
        schema_off = build_schema(fb, schema)

        fb.start_object(5)
        fb.add_i16(0, METADATA_VERSION_V5, 0_i16)
        fb.add_u8(1, MESSAGE_HEADER_SCHEMA, 0_u8)
        fb.add_uoffset(2, schema_off)
        fb.add_i64(3, 0_i64, 0_i64)
        msg_off = fb.end_object
        fb.finish(msg_off)
      end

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

      # Encodes a `Message(RecordBatch)` Flatbuffer into a caller-supplied scratch buffer
      # (transparently growing onto the heap if `scratch` is too small) and returns a
      # zero-copy slice of the finished Flatbuffer.
      def encode_record_batch_message_into(
        scratch : Bytes,
        row_count : Int64,
        nodes : Array(FieldNode),
        buffers : Array(BufferMeta),
        body_length : Int64,
      ) : Bytes
        fb = FlatBuffers::Builder.new(scratch)
        msg_off = build_record_batch_message(fb, row_count, nodes, buffers, body_length)
        fb.finish_slice(msg_off)
      end

      private def build_record_batch_message(
        fb : FlatBuffers::Builder,
        row_count : Int64,
        nodes : Array(FieldNode),
        buffers : Array(BufferMeta),
        body_length : Int64,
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

        # RecordBatch table: slot 0=length, slot 1=nodes, slot 2=buffers
        fb.start_object(5)
        fb.add_i64(0, row_count, 0_i64)
        fb.add_uoffset(1, nodes_vec)
        fb.add_uoffset(2, buffers_vec)
        rb_off = fb.end_object

        # Message table: slot 0=version, slot 1=header_type, slot 2=header, slot 3=bodyLength
        fb.start_object(5)
        fb.add_i16(0, METADATA_VERSION_V5, 0_i16)
        fb.add_u8(1, MESSAGE_HEADER_RECORD_BATCH, 0_u8)
        fb.add_uoffset(2, rb_off)
        fb.add_i64(3, body_length, 0_i64)
        fb.end_object
      end

      def encode_footer(
        schema : Arrow::Schema,
        dictionaries : Array(Block),
        record_batches : Array(Block),
      ) : Bytes
        fb = FlatBuffers::Builder.new(512 + record_batches.size * 24)
        schema_off = build_schema(fb, schema)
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

      def parse_footer(bytes : Bytes) : Footer
        tbl = FlatBuffers::Table.root(bytes)
        version = tbl.get_i16(0, 0_i16)
        schema_tbl = tbl.get_table(1) || raise Error.new("Arrow IPC Footer missing schema")
        schema = parse_schema(schema_tbl)
        dicts = parse_block_vector(tbl, 2)
        batches = parse_block_vector(tbl, 3)
        Footer.new(version, schema, dicts, batches)
      end

      def parse_schema(table : FlatBuffers::Table) : Arrow::Schema
        endianness = table.get_i16(0, ENDIANNESS_LITTLE)
        unless endianness == ENDIANNESS_LITTLE
          raise UnsupportedError.new("Big-endian Arrow IPC streams are not supported")
        end

        field_tables = table.get_table_vector(1)
        fields = field_tables.map { |ft| parse_field(ft) }
        metadata = parse_key_value_vector(table, 2)
        Arrow::Schema.new(fields, metadata)
      end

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
      end

      def parse_variadic_buffer_counts(table : FlatBuffers::Table) : Array(Int64)
        if info = table.vector_info(4, elem_size: 8)
          data_pos, len = info
          Array(Int64).new(len) do |i|
            table.read_i64(data_pos + i * 8)
          end
        else
          [] of Int64
        end
      end

      private def build_schema(fb : FlatBuffers::Builder, schema : Arrow::Schema) : UInt32
        field_offsets = schema.fields.map { |f| build_field(fb, f) }
        fields_vec = fb.create_offset_vector(field_offsets)
        meta_vec = build_key_value_vector(fb, schema.metadata)

        fb.start_object(4)
        fb.add_i16(0, ENDIANNESS_LITTLE, ENDIANNESS_LITTLE)
        fb.add_uoffset(1, fields_vec)
        fb.add_uoffset(2, meta_vec) if meta_vec != 0_u32
        fb.end_object
      end

      private def build_field(fb : FlatBuffers::Builder, field : Arrow::Field) : UInt32
        dt = field.data_type
        if dt.kind.dictionary?
          # Unpack Dictionary<index, value> to its logical value type on the wire so
          # stateless single-message Flight/IPC consumers need no DictionaryBatch preamble.
          dt = dt.dict_value_type
        end

        child_offsets = case dt.kind
                        when .list?
                          elem_field = Arrow::Field.new(dt.list_element_name, dt.list_element_type, nullable: true)
                          [build_field(fb, elem_field)]
                        when .struct?
                          dt.struct_fields.map do |cname, cdt|
                            build_field(fb, Arrow::Field.new(cname, cdt, nullable: true))
                          end
                        when .map?
                          key_off = build_field(fb, Arrow::Field.new(dt.map_key_name, dt.map_key_type, nullable: false))
                          val_off = build_field(fb, Arrow::Field.new(dt.map_value_name, dt.map_value_type, nullable: true))
                          kv_vec = fb.create_offset_vector([key_off, val_off])
                          fb.start_object(0)
                          st_type_off = fb.end_object
                          entries_name_off = fb.create_string("entries")
                          fb.start_object(7)
                          fb.add_uoffset(0, entries_name_off)
                          fb.add_bool(1, false, false)
                          fb.add_u8(2, ARROW_TYPE_STRUCT, 0_u8)
                          fb.add_uoffset(3, st_type_off)
                          fb.add_uoffset(5, kv_vec)
                          [fb.end_object]
                        else
                          [] of UInt32
                        end
        children_vec = fb.create_offset_vector(child_offsets)

        type_disc, type_off = build_arrow_type(fb, dt)
        name_off = fb.create_string(field.name)
        meta_vec = build_key_value_vector(fb, field.metadata)

        # Field table:
        # 0: name, 1: nullable, 2: type_type, 3: type, 4: dictionary, 5: children, 6: custom_metadata
        fb.start_object(7)
        fb.add_uoffset(0, name_off)
        fb.add_bool(1, field.nullable?, false)
        fb.add_u8(2, type_disc, 0_u8)
        fb.add_uoffset(3, type_off)
        fb.add_uoffset(5, children_vec)
        fb.add_uoffset(6, meta_vec) if meta_vec != 0_u32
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
        when .decimal128?
          fb.start_object(3)
          fb.add_i32(0, dt.decimal_precision.to_i32, 0)
          fb.add_i32(1, dt.decimal_scale.to_i32, 0)
          fb.add_i32(2, 128, 128)
          {ARROW_TYPE_DECIMAL, fb.end_object}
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

      private def parse_field(table : FlatBuffers::Table) : Arrow::Field
        name = table.get_string(0) || ""
        nullable = table.get_bool(1, false)
        type_disc = table.get_u8(2, 0_u8)
        type_tbl = table.get_table(3)
        child_tables = table.get_table_vector(5)
        children = child_tables.map { |ct| parse_field(ct) }
        metadata = parse_key_value_vector(table, 6)

        dt = parse_arrow_type(type_disc, type_tbl, children)
        Arrow::Field.new(name, dt, nullable: nullable, metadata: metadata)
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
          unless unit == DATE_UNIT_DAY
            raise UnsupportedError.new("Unsupported Arrow Date unit #{unit} (only Date32/DAY supported)")
          end
          Arrow::DataType.date32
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
        when ARROW_TYPE_LIST
          if children.empty?
            raise Error.new("Arrow IPC List field missing element child")
          end
          Arrow::DataType.list(children[0].data_type, children[0].name)
        when ARROW_TYPE_STRUCT
          struct_fields = children.map { |c| {c.name, c.data_type} }
          Arrow::DataType.struct_type(struct_fields)
        when ARROW_TYPE_MAP
          keys_sorted = type_tbl ? type_tbl.get_bool(0, false) : false
          if children.empty? || !children[0].data_type.struct?
            raise Error.new("Arrow IPC Map field missing entries struct child")
          end
          sfields = children[0].data_type.struct_fields
          if sfields.size < 2
            raise Error.new("Arrow IPC Map entries struct must have at least 2 fields")
          end
          Arrow::DataType.map(
            sfields[0][1],
            sfields[1][1],
            key_name: sfields[0][0],
            value_name: sfields[1][0],
            keys_sorted: keys_sorted,
          )
        when ARROW_TYPE_DECIMAL
          t = type_tbl || raise Error.new("Arrow IPC Decimal field missing type table")
          precision = t.get_i32(0, 38)
          scale = t.get_i32(1, 0)
          bit_width = t.get_i32(2, 128)
          unless bit_width == 128
            raise UnsupportedError.new("Unsupported Arrow Decimal bitWidth #{bit_width} (only 128 supported)")
          end
          Arrow::DataType.decimal128(precision, scale)
        else
          raise UnsupportedError.new("Unsupported Arrow IPC Type discriminator #{type_disc}")
        end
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

      private def parse_key_value_vector(table : FlatBuffers::Table, slot : Int32) : Hash(String, String)?
        kvs = table.get_table_vector(slot)
        return nil if kvs.empty?
        out = Hash(String, String).new(initial_capacity: kvs.size)
        kvs.each do |kv|
          k = kv.get_string(0)
          v = kv.get_string(1) || ""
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
        info = table.vector_info(slot)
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

      # Writes an Arrow V5 encapsulated message:
      # `0xFFFFFFFF` + 4-byte padded metadata len + Flatbuffers Message + 8-byte pad + aligned body buffers.
      # Returns `{total_metadata_bytes, total_body_bytes}`.
      def write_encapsulated_message(
        io : IO,
        fb_bytes : Bytes,
        body_chunks : Array(Bytes),
        body_length : Int64,
      ) : {Int32, Int64}
        padded_fb_len = IPC.align8(fb_bytes.size.to_i64).to_i32
        fb_pad = padded_fb_len - fb_bytes.size

        header = uninitialized UInt8[8]
        IO::ByteFormat::LittleEndian.encode(CONTINUATION_MARKER, header.to_slice[0, 4])
        IO::ByteFormat::LittleEndian.encode(padded_fb_len, header.to_slice[4, 4])
        io.write(header.to_slice)
        io.write(fb_bytes) if fb_bytes.size > 0
        io.write(ZERO_PADDING_8[0, fb_pad]) if fb_pad > 0

        written_body = 0_i64
        body_chunks.each do |chunk|
          sz = chunk.size
          next if sz == 0
          io.write(chunk)
          rem = sz & 7
          if rem != 0
            pad = 8 - rem
            io.write(ZERO_PADDING_8[0, pad])
            written_body += sz.to_i64 + pad.to_i64
          else
            written_body += sz.to_i64
          end
        end

        if written_body != body_length
          raise Error.new("Arrow IPC body length mismatch: wrote #{written_body}, expected #{body_length}")
        end

        {8 + padded_fb_len, body_length}
      end

      def write_eos(io : IO) : Nil
        io.write(EOS_MARKER)
      end

      # Reads the next encapsulated message from `io`, returning `{Message Table, body Bytes}`
      # or `nil` on clean EOS / EOF.
      MAX_METADATA_BYTES = 64 * 1024 * 1024
      MAX_BODY_BYTES     = 512_i64 * 1024 * 1024

      def read_encapsulated_message(io : IO) : {FlatBuffers::Table, Bytes}?
        first_buf = uninitialized UInt8[4]
        bytes_read = read_up_to_4(io, first_buf.to_slice)
        return nil if bytes_read == 0
        raise Error.new("Truncated Arrow IPC message header (#{bytes_read} bytes)") if bytes_read < 4

        first_word = IO::ByteFormat::LittleEndian.decode(UInt32, first_buf.to_slice)
        meta_len = if first_word == CONTINUATION_MARKER
                     len = io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
                     return nil if len == 0
                     len
                   elsif first_word == 0_u32
                     return nil
                   else
                     if first_word > Int32::MAX.to_u32
                       raise Error.new("Invalid Arrow IPC metadata length: #{first_word}")
                     end
                     first_word.to_i32
                   end

        if meta_len < 0 || meta_len > MAX_METADATA_BYTES
          raise Error.new("Invalid Arrow IPC metadata length: #{meta_len}")
        end
        if io.is_a?(IO::Memory) && meta_len > io.bytesize - io.pos
          raise IO::EOFError.new("Arrow IPC metadata length #{meta_len} exceeds remaining buffer (#{io.bytesize - io.pos})")
        end

        meta_bytes = if io.is_a?(IO::Memory) && !io.writable?
                       slice = meta_len > 0 ? io.to_slice[io.pos, meta_len] : Bytes.empty
                       io.pos += meta_len
                       slice
                     else
                       buf = Bytes.new(meta_len)
                       io.read_fully(buf) if meta_len > 0
                       buf
                     end

        msg_table = FlatBuffers::Table.root(meta_bytes)
        body_len = msg_table.get_i64(3, 0_i64)
        if body_len < 0_i64 || body_len > MAX_BODY_BYTES
          raise Error.new("Invalid Arrow IPC body length: #{body_len}")
        end
        if io.is_a?(IO::Memory) && body_len > (io.bytesize - io.pos).to_i64
          raise IO::EOFError.new("Arrow IPC body length #{body_len} exceeds remaining buffer (#{io.bytesize - io.pos})")
        end

        body_bytes = if body_len > 0_i64
                       blen = body_len.to_i32
                       if io.is_a?(IO::Memory) && !io.writable?
                         slice = io.to_slice[io.pos, blen]
                         io.pos += blen
                         slice
                       else
                         buf = Bytes.new(blen)
                         io.read_fully(buf)
                         buf
                       end
                     else
                       Bytes.empty
                     end

        {msg_table, body_bytes}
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
                     if meta_len <= 0 || 8 + meta_len > bytes.size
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
      end

      # Encodes a `RecordBatch` into `{raw_flatbuffer_message, aligned_data_body}`
      # with `bodyLength == aligned_data_body.size`, suitable for Arrow Flight
      # `FlightData.{data_header, data_body}`.
      def encode_record_batch_parts(
        batch : Arrow::RecordBatch,
        pool : Arrow::MemoryPool,
      ) : {Bytes, Bytes}
        dense = batch.filtered? ? Arrow::Kernels.compact(batch, pool) : nil
        target = dense || batch
        temp_arrays = [] of Arrow::ColumnArray
        temp_buffers = [] of Arrow::AlignedBuffer

        begin
          col_count = target.columns.size
          nodes = Array(FieldNode).new(col_count)
          buffers = Array(BufferMeta).new(col_count * 3)
          chunks = Array(Bytes).new(col_count * 3)
          body_offset = 0_i64

          target.columns.each do |col|
            body_offset = encode_column(col, nodes, buffers, chunks, body_offset, temp_arrays, temp_buffers, pool)
          end

          fb_bytes = MetadataCodec.encode_record_batch_message(
            target.row_count.to_i64,
            nodes,
            buffers,
            body_offset,
          )

          body = if body_offset > 0_i64
                   buf = Bytes.new(body_offset.to_i32, 0_u8)
                   dst_ptr = buf.to_unsafe
                   pos = 0_i64
                   chunks.each do |chunk|
                     sz = chunk.size
                     next if sz == 0
                     Intrinsics.memcpy((dst_ptr + pos).as(Void*), chunk.to_unsafe.as(Void*), sz.to_u64, false)
                     pos += IPC.align8(sz.to_i64)
                   end
                   if pos != body_offset
                     raise Error.new("Arrow IPC body length mismatch: wrote #{pos}, expected #{body_offset}")
                   end
                   buf
                 else
                   Bytes.empty
                 end

          {fb_bytes, body}
        ensure
          temp_buffers.each(&.release)
          temp_arrays.each(&.release)
          dense.try(&.release)
        end
      end

      # Encodes and writes a `RecordBatch` as an encapsulated Arrow IPC message.
      # Returns `{meta_data_length, body_length}`.
      def write_record_batch(
        io : IO,
        batch : Arrow::RecordBatch,
        pool : Arrow::MemoryPool,
      ) : {Int32, Int64}
        dense = batch.filtered? ? Arrow::Kernels.compact(batch, pool) : nil
        target = dense || batch
        temp_arrays = [] of Arrow::ColumnArray
        temp_buffers = [] of Arrow::AlignedBuffer

        begin
          col_count = target.columns.size
          nodes = Array(FieldNode).new(col_count)
          buffers = Array(BufferMeta).new(col_count * 3)
          chunks = Array(Bytes).new(col_count * 3)
          body_offset = 0_i64

          target.columns.each do |col|
            body_offset = encode_column(col, nodes, buffers, chunks, body_offset, temp_arrays, temp_buffers, pool)
          end

          stack_fb = uninitialized UInt8[2048]
          fb_bytes = MetadataCodec.encode_record_batch_message_into(
            stack_fb.to_slice,
            target.row_count.to_i64,
            nodes,
            buffers,
            body_offset,
          )

          write_encapsulated_message(io, fb_bytes, chunks, body_offset)
        ensure
          temp_buffers.each(&.release)
          temp_arrays.each(&.release)
          dense.try(&.release)
        end
      end

      # Decodes a `RecordBatch` from its Flatbuffers `RecordBatch` table and message body bytes.
      def decode_record_batch(
        rb_table : FlatBuffers::Table,
        body : Bytes,
        schema : Arrow::Schema,
        pool : Arrow::MemoryPool,
      ) : Arrow::RecordBatch
        row_count, nodes, buffers = MetadataCodec.parse_record_batch_meta(rb_table)
        variadic_counts = MetadataCodec.parse_variadic_buffer_counts(rb_table)
        if row_count < 0_i64 || row_count > Int32::MAX.to_i64
          raise Error.new("Invalid Arrow IPC RecordBatch row_count: #{row_count}")
        end
        cursor = DecodeCursor.new(variadic_counts)
        cols = Array(Arrow::ColumnArray).new(schema.size)

        begin
          schema.fields.each do |field|
            cols << decode_column(field.data_type, cursor, nodes, buffers, body, pool)
          end
          Arrow::RecordBatch.new(schema, cols, row_count.to_i32, nil)
        rescue ex
          cols.each(&.release)
          raise ex
        end
      end

      private class DecodeCursor
        property node_idx : Int32 = 0
        property buf_idx : Int32 = 0
        property variadic_idx : Int32 = 0
        getter variadic_counts : Array(Int64)

        def initialize(@variadic_counts : Array(Int64) = [] of Int64)
        end

        def has_variadic? : Bool
          @variadic_idx < @variadic_counts.size
        end

        def next_variadic : Int64
          if @variadic_idx >= @variadic_counts.size
            raise Error.new("Arrow IPC RecordBatch missing variadicBufferCounts at index #{@variadic_idx}")
          end
          c = @variadic_counts[@variadic_idx]
          @variadic_idx += 1
          c
        end

        def next_node(nodes : Array(FieldNode)) : FieldNode
          if @node_idx >= nodes.size
            raise Error.new("Arrow IPC RecordBatch missing FieldNode at index #{@node_idx}")
          end
          n = nodes[@node_idx]
          @node_idx += 1
          n
        end

        def next_buffer(buffers : Array(BufferMeta)) : BufferMeta
          if @buf_idx >= buffers.size
            raise Error.new("Arrow IPC RecordBatch missing Buffer at index #{@buf_idx}")
          end
          b = buffers[@buf_idx]
          @buf_idx += 1
          b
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

      private def push_buffer(
        bytes : Bytes,
        buffers : Array(BufferMeta),
        chunks : Array(Bytes),
        body_offset : Int64,
      ) : Int64
        buffers << BufferMeta.new(body_offset, bytes.size.to_i64)
        if bytes.size > 0
          chunks << bytes
          body_offset + IPC.align8(bytes.size.to_i64)
        else
          body_offset
        end
      end

      private def extract_bitmap_bytes(
        bm : Arrow::ValidityBitmap,
        temp_buffers : Array(Arrow::AlignedBuffer),
        pool : Arrow::MemoryPool,
      ) : Bytes
        byte_len = Arrow::ValidityBitmap.bytes_for_bits(bm.length)
        return Bytes.empty if byte_len == 0

        bit_off = bm.bit_offset
        if (bit_off & 7) == 0
          Bytes.new(bm.buffer.data_ptr + (bit_off >> 3), byte_len)
        else
          buf = Arrow::AlignedBuffer.allocate(byte_len.to_i64, pool: pool, zero: false)
          temp_buffers << buf
          src_byte_off = bit_off >> 3
          src_total_bytes = Arrow::ValidityBitmap.bytes_for_bits(bit_off + bm.length)
          src = bm.buffer.data_ptr + src_byte_off
          dst = buf.data_ptr
          shift = bit_off & 7
          inv_shift = 8 - shift

          i = 0
          while i < byte_len
            lo = src[i] >> shift
            hi = (src_byte_off + i + 1 < src_total_bytes) ? (src[i + 1] << inv_shift) : 0_u8
            dst[i] = lo | hi
            i += 1
          end

          rem = bm.length & 7
          if rem > 0
            dst[byte_len - 1] &= ((1_u8 << rem) - 1_u8)
          end
          buf.to_slice
        end
      end

      private def push_validity(
        col : Arrow::ColumnArray,
        buffers : Array(BufferMeta),
        chunks : Array(Bytes),
        body_offset : Int64,
        temp_buffers : Array(Arrow::AlignedBuffer),
        pool : Arrow::MemoryPool,
      ) : Int64
        if (v = col.validity) && col.null_count > 0
          push_buffer(extract_bitmap_bytes(v, temp_buffers, pool), buffers, chunks, body_offset)
        else
          push_buffer(Bytes.empty, buffers, chunks, body_offset)
        end
      end

      private def encode_list_or_map(
        col : Arrow::ListArray | Arrow::MapArray,
        child_col : Arrow::ColumnArray,
        nodes : Array(FieldNode),
        buffers : Array(BufferMeta),
        chunks : Array(Bytes),
        body_offset : Int64,
        temp_arrays : Array(Arrow::ColumnArray),
        temp_buffers : Array(Arrow::AlignedBuffer),
        pool : Arrow::MemoryPool,
      ) : Int64
        nodes << FieldNode.new(col.length.to_i64, col.null_count.to_i64)
        body_offset = push_validity(col, buffers, chunks, body_offset, temp_buffers, pool)

        src_offsets = col.offsets_ptr
        base = col.length > 0 ? src_offsets[col.offset] : 0_i32
        end_idx = col.length > 0 ? src_offsets[col.offset + col.length] : 0_i32

        if base == 0
          off_bytes = Bytes.new((src_offsets + col.offset).as(Pointer(UInt8)), (col.length + 1) * 4)
          body_offset = push_buffer(off_bytes, buffers, chunks, body_offset)
        else
          norm_buf = Arrow::AlignedBuffer.allocate((col.length.to_i64 + 1_i64) * 4_i64, pool: pool, zero: false)
          temp_buffers << norm_buf
          {% unless flag?(:big_endian) %}
            dst_offsets = norm_buf.as_ptr(Int32)
            i = 0
            n_off = col.length + 1
            while i < n_off
              dst_offsets[i] = src_offsets[col.offset + i] - base
              i += 1
            end
          {% else %}
            norm_slice = norm_buf.to_slice
            (col.length + 1).times do |i|
              val = src_offsets[col.offset + i] - base
              IO::ByteFormat::LittleEndian.encode(val, norm_slice[i * 4, 4])
            end
          {% end %}
          body_offset = push_buffer(norm_buf.to_slice, buffers, chunks, body_offset)
        end

        child = if base == 0 && end_idx == child_col.length
                  child_col
                else
                  sliced = child_col.slice(base, end_idx - base)
                  temp_arrays << sliced
                  sliced
                end

        encode_column(child, nodes, buffers, chunks, body_offset, temp_arrays, temp_buffers, pool)
      end

      private def encode_column(
        col : Arrow::ColumnArray,
        nodes : Array(FieldNode),
        buffers : Array(BufferMeta),
        chunks : Array(Bytes),
        body_offset : Int64,
        temp_arrays : Array(Arrow::ColumnArray),
        temp_buffers : Array(Arrow::AlignedBuffer),
        pool : Arrow::MemoryPool,
      ) : Int64
        if col.is_a?(Arrow::ConstantArray)
          mat = materialize_constant(col, pool)
          temp_arrays << mat
          return encode_column(mat, nodes, buffers, chunks, body_offset, temp_arrays, temp_buffers, pool)
        end

        case col
        when Arrow::BooleanArray
          nodes << FieldNode.new(col.length.to_i64, col.null_count.to_i64)
          body_offset = push_validity(col, buffers, chunks, body_offset, temp_buffers, pool)
          push_buffer(extract_bitmap_bytes(col.values, temp_buffers, pool), buffers, chunks, body_offset)
        when Arrow::Int8Array
          encode_primitive(col, nodes, buffers, chunks, body_offset, temp_buffers, pool)
        when Arrow::Int16Array
          encode_primitive(col, nodes, buffers, chunks, body_offset, temp_buffers, pool)
        when Arrow::Int32Array
          encode_primitive(col, nodes, buffers, chunks, body_offset, temp_buffers, pool)
        when Arrow::Int64Array
          encode_primitive(col, nodes, buffers, chunks, body_offset, temp_buffers, pool)
        when Arrow::UInt8Array
          encode_primitive(col, nodes, buffers, chunks, body_offset, temp_buffers, pool)
        when Arrow::UInt16Array
          encode_primitive(col, nodes, buffers, chunks, body_offset, temp_buffers, pool)
        when Arrow::UInt32Array
          encode_primitive(col, nodes, buffers, chunks, body_offset, temp_buffers, pool)
        when Arrow::UInt64Array
          encode_primitive(col, nodes, buffers, chunks, body_offset, temp_buffers, pool)
        when Arrow::Float32Array
          encode_primitive(col, nodes, buffers, chunks, body_offset, temp_buffers, pool)
        when Arrow::Float64Array
          encode_primitive(col, nodes, buffers, chunks, body_offset, temp_buffers, pool)
        when Arrow::Utf8ViewArray, Arrow::BinaryViewArray
          encode_utf8_as_arrow_utf8(col, nodes, buffers, chunks, body_offset, temp_buffers, pool)
        when Arrow::ListArray
          encode_list_or_map(col, col.values, nodes, buffers, chunks, body_offset, temp_arrays, temp_buffers, pool)
        when Arrow::MapArray
          encode_list_or_map(col, col.entries, nodes, buffers, chunks, body_offset, temp_arrays, temp_buffers, pool)
        when Arrow::StructArray
          nodes << FieldNode.new(col.length.to_i64, col.null_count.to_i64)
          body_offset = push_validity(col, buffers, chunks, body_offset, temp_buffers, pool)
          col.children.each do |child|
            body_offset = encode_column(child, nodes, buffers, chunks, body_offset, temp_arrays, temp_buffers, pool)
          end
          body_offset
        when Arrow::NullColumnArray
          # Arrow IPC Null layout: 1 FieldNode, 0 Buffers.
          nodes << FieldNode.new(col.length.to_i64, col.length.to_i64)
          body_offset
        when Arrow::Decimal128Array
          nodes << FieldNode.new(col.length.to_i64, col.null_count.to_i64)
          body_offset = push_validity(col, buffers, chunks, body_offset, temp_buffers, pool)
          byte_len = col.length * 16
          val_bytes = byte_len > 0 ? Bytes.new(col.values.data_ptr, byte_len) : Bytes.empty
          push_buffer(val_bytes, buffers, chunks, body_offset)
        when Arrow::DictionaryArray
          mat = if col.values.is_a?(Arrow::Utf8ViewArray)
                  col.decode_utf8(pool)
                elsif col.values.length == 0
                  build_null_array(col.data_type.dict_value_type, col.length, pool)
                else
                  idx_buf = Arrow::AlignedBuffer.allocate(col.length.to_i64 * 4_i64, pool: pool, zero: false)
                  idx_ptr = idx_buf.as_ptr(UInt32)
                  col.length.times do |i|
                    idx_ptr[i] = col.null?(i) ? 0_u32 : col.key_at(i).to_u32
                  end
                  sel = Arrow::SelectionVector.new(idx_buf, col.length)
                  begin
                    Arrow::Kernels.take(col.values, sel, pool)
                  ensure
                    sel.release
                  end
                end
          temp_arrays << mat
          encode_column(mat, nodes, buffers, chunks, body_offset, temp_arrays, temp_buffers, pool)
        else
          raise UnsupportedError.new("Arrow IPC cannot encode column array type #{col.class}")
        end
      end

      private def build_null_array(dt : Arrow::DataType, len : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        return Arrow.empty_array(dt, pool) if len == 0
        bm = Arrow::ValidityBitmap.new_filled(len, false, pool: pool)
        begin
          case dt.kind
          when .null?
            bm.release
            Arrow::NullColumnArray.new(len)
          when .boolean?
            vals = Arrow::ValidityBitmap.new_filled(len, false, pool: pool)
            Arrow::BooleanArray.new(vals, bm, len)
          when .int8?
            Arrow::PrimitiveArray(Int8).new(Arrow::AlignedBuffer.allocate(len.to_i64, pool: pool, zero: true), len, bm, dt)
          when .int16?
            Arrow::PrimitiveArray(Int16).new(Arrow::AlignedBuffer.allocate(len.to_i64 * 2, pool: pool, zero: true), len, bm, dt)
          when .int32?, .date32?
            Arrow::PrimitiveArray(Int32).new(Arrow::AlignedBuffer.allocate(len.to_i64 * 4, pool: pool, zero: true), len, bm, dt)
          when .int64?, .timestamp?, .duration?
            Arrow::PrimitiveArray(Int64).new(Arrow::AlignedBuffer.allocate(len.to_i64 * 8, pool: pool, zero: true), len, bm, dt)
          when .uint8?
            Arrow::PrimitiveArray(UInt8).new(Arrow::AlignedBuffer.allocate(len.to_i64, pool: pool, zero: true), len, bm, dt)
          when .uint16?
            Arrow::PrimitiveArray(UInt16).new(Arrow::AlignedBuffer.allocate(len.to_i64 * 2, pool: pool, zero: true), len, bm, dt)
          when .uint32?
            Arrow::PrimitiveArray(UInt32).new(Arrow::AlignedBuffer.allocate(len.to_i64 * 4, pool: pool, zero: true), len, bm, dt)
          when .uint64?
            Arrow::PrimitiveArray(UInt64).new(Arrow::AlignedBuffer.allocate(len.to_i64 * 8, pool: pool, zero: true), len, bm, dt)
          when .float32?
            Arrow::PrimitiveArray(Float32).new(Arrow::AlignedBuffer.allocate(len.to_i64 * 4, pool: pool, zero: true), len, bm, dt)
          when .float64?
            Arrow::PrimitiveArray(Float64).new(Arrow::AlignedBuffer.allocate(len.to_i64 * 8, pool: pool, zero: true), len, bm, dt)
          when .utf8_view?
            Arrow::Utf8ViewArray.new(Arrow::AlignedBuffer.allocate(len.to_i64 * 16, pool: pool, zero: true), [] of Arrow::AlignedBuffer, len, bm)
          when .binary_view?
            Arrow::BinaryViewArray.new(Arrow::AlignedBuffer.allocate(len.to_i64 * 16, pool: pool, zero: true), [] of Arrow::AlignedBuffer, len, bm)
          when .decimal128?
            Arrow::Decimal128Array.new(Arrow::AlignedBuffer.allocate(len.to_i64 * 16, pool: pool, zero: true), len, bm, dt)
          else
            raise UnsupportedError.new("Arrow IPC cannot construct all-null column for DataType #{dt}")
          end
        rescue ex
          bm.release
          raise ex
        end
      end

      private def encode_primitive(
        col : Arrow::PrimitiveArray(T),
        nodes : Array(FieldNode),
        buffers : Array(BufferMeta),
        chunks : Array(Bytes),
        body_offset : Int64,
        temp_buffers : Array(Arrow::AlignedBuffer),
        pool : Arrow::MemoryPool,
      ) : Int64 forall T
        nodes << FieldNode.new(col.length.to_i64, col.null_count.to_i64)
        body_offset = push_validity(col, buffers, chunks, body_offset, temp_buffers, pool)
        byte_len = col.length * sizeof(T)
        val_bytes = byte_len > 0 ? Bytes.new(col.values.data_ptr, byte_len) : Bytes.empty
        push_buffer(val_bytes, buffers, chunks, body_offset)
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

      private def encode_utf8_as_arrow_utf8(
        col : Arrow::Utf8ViewArray | Arrow::BinaryViewArray,
        nodes : Array(FieldNode),
        buffers : Array(BufferMeta),
        chunks : Array(Bytes),
        body_offset : Int64,
        temp_buffers : Array(Arrow::AlignedBuffer),
        pool : Arrow::MemoryPool,
      ) : Int64
        len = col.length
        null_cnt = col.null_count
        nodes << FieldNode.new(len.to_i64, null_cnt.to_i64)
        body_offset = push_validity(col, buffers, chunks, body_offset, temp_buffers, pool)

        offsets_byte_len = (len.to_i64 + 1_i64) * 4_i64

        # Fast path for empty or all-null columns: zero-filled offsets + empty data buffer.
        if len == 0 || null_cnt == len
          offsets_buf = Arrow::AlignedBuffer.allocate(offsets_byte_len, pool: pool, zero: true)
          temp_buffers << offsets_buf
          body_offset = push_buffer(offsets_buf.to_slice, buffers, chunks, body_offset)
          return push_buffer(Bytes.empty, buffers, chunks, body_offset)
        end

        offsets_buf = Arrow::AlignedBuffer.allocate(offsets_byte_len, pool: pool, zero: false)
        temp_buffers << offsets_buf
        views_ptr = col.views_ptr
        data_bufs = col.data_buffers
        total_data = 0_i64

        if null_cnt == 0
          # Pass 1 (non-null): compute offsets directly from StringView lengths.
          {% unless flag?(:big_endian) %}
            offsets_ptr = offsets_buf.as_ptr(Int32)
            offsets_ptr[0] = 0_i32
            i = 0
            while i < len
              total_data += views_ptr[i].length.to_i64
              offsets_ptr[i + 1] = total_data.to_i32!
              i += 1
            end
          {% else %}
            off_slice = offsets_buf.to_slice
            IO::ByteFormat::LittleEndian.encode(0_i32, off_slice[0, 4])
            i = 0
            while i < len
              total_data += views_ptr[i].length.to_i64
              IO::ByteFormat::LittleEndian.encode(total_data.to_i32!, off_slice[(i + 1) * 4, 4])
              i += 1
            end
          {% end %}

          if total_data > Int32::MAX.to_i64
            raise Error.new("Arrow IPC Utf8 column data size #{total_data} exceeds 32-bit offset limit")
          end

          # Pass 2 (non-null): pack bytes into a single off-heap buffer with 16-byte slack
          # so inline <= 12B strings copy via fixed 8+4 byte unaligned loads/stores (zero libc calls).
          data_bytes = if total_data > 0_i64
                         data_buf = Arrow::AlignedBuffer.allocate(total_data + 16_i64, pool: pool, zero: false)
                         temp_buffers << data_buf
                         data_ptr = data_buf.data_ptr
                         pos = 0_i64

                         if data_bufs.empty?
                           # Every string is guaranteed inline (<= 12 bytes).
                           i = 0
                           while i < len
                             v_ptr = views_ptr + i
                             slen = v_ptr.value.length
                             if slen > 0
                               src = v_ptr.as(Pointer(UInt8)) + 4
                               dst = data_ptr + pos
                               Intrinsics.memcpy(dst.as(Void*), src.as(Void*), 8_u64, false)
                               Intrinsics.memcpy((dst + 8).as(Void*), (src + 8).as(Void*), 4_u64, false)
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
                                 dst = data_ptr + pos
                                 Intrinsics.memcpy(dst.as(Void*), src.as(Void*), 8_u64, false)
                                 Intrinsics.memcpy((dst + 8).as(Void*), (src + 8).as(Void*), 4_u64, false)
                                 pos += slen
                               end
                             else
                               src = single_src + v_ptr.value.buffer_offset
                               copy_outline_bytes(data_ptr + pos, src, slen)
                               pos += slen
                             end
                             i += 1
                           end
                         elsif data_bufs.size <= 64
                           buf_ptrs = uninitialized Pointer(UInt8)[64]
                           n_bufs = data_bufs.size
                           db_raw = data_bufs.to_unsafe
                           bi = 0
                           while bi < n_bufs
                             buf_ptrs[bi] = db_raw[bi].data_ptr
                             bi += 1
                           end
                           i = 0
                           while i < len
                             v_ptr = views_ptr + i
                             slen = v_ptr.value.length
                             if slen <= Arrow::StringView::INLINE_MAX_LEN
                               if slen > 0
                                 src = v_ptr.as(Pointer(UInt8)) + 4
                                 dst = data_ptr + pos
                                 Intrinsics.memcpy(dst.as(Void*), src.as(Void*), 8_u64, false)
                                 Intrinsics.memcpy((dst + 8).as(Void*), (src + 8).as(Void*), 4_u64, false)
                                 pos += slen
                               end
                             else
                               src = buf_ptrs[v_ptr.value.buffer_index] + v_ptr.value.buffer_offset
                               copy_outline_bytes(data_ptr + pos, src, slen)
                               pos += slen
                             end
                             i += 1
                           end
                         else
                           db_raw = data_bufs.to_unsafe
                           i = 0
                           while i < len
                             v_ptr = views_ptr + i
                             slen = v_ptr.value.length
                             if slen <= Arrow::StringView::INLINE_MAX_LEN
                               if slen > 0
                                 src = v_ptr.as(Pointer(UInt8)) + 4
                                 dst = data_ptr + pos
                                 Intrinsics.memcpy(dst.as(Void*), src.as(Void*), 8_u64, false)
                                 Intrinsics.memcpy((dst + 8).as(Void*), (src + 8).as(Void*), 4_u64, false)
                                 pos += slen
                               end
                             else
                               src = db_raw[v_ptr.value.buffer_index].data_ptr + v_ptr.value.buffer_offset
                               copy_outline_bytes(data_ptr + pos, src, slen)
                               pos += slen
                             end
                             i += 1
                           end
                         end

                         Bytes.new(data_ptr, total_data.to_i32)
                       else
                         Bytes.empty
                       end

          body_offset = push_buffer(offsets_buf.to_slice, buffers, chunks, body_offset)
          return push_buffer(data_bytes, buffers, chunks, body_offset)
        end

        # Nullable path (0 < null_cnt < len).
        validity = col.validity.not_nil!
        val_ptr = validity.buffer.data_ptr
        val_bit_off = validity.bit_offset

        {% unless flag?(:big_endian) %}
          offsets_ptr = offsets_buf.as_ptr(Int32)
          offsets_ptr[0] = 0_i32
          i = 0
          while i < len
            bit_idx = val_bit_off + i
            if ((val_ptr[bit_idx >> 3] >> (bit_idx & 7)) & 1_u8) != 0_u8
              total_data += views_ptr[i].length.to_i64
            end
            offsets_ptr[i + 1] = total_data.to_i32!
            i += 1
          end
        {% else %}
          off_slice = offsets_buf.to_slice
          IO::ByteFormat::LittleEndian.encode(0_i32, off_slice[0, 4])
          i = 0
          while i < len
            bit_idx = val_bit_off + i
            if ((val_ptr[bit_idx >> 3] >> (bit_idx & 7)) & 1_u8) != 0_u8
              total_data += views_ptr[i].length.to_i64
            end
            IO::ByteFormat::LittleEndian.encode(total_data.to_i32!, off_slice[(i + 1) * 4, 4])
            i += 1
          end
        {% end %}

        if total_data > Int32::MAX.to_i64
          raise Error.new("Arrow IPC Utf8 column data size #{total_data} exceeds 32-bit offset limit")
        end

        data_bytes = if total_data > 0_i64
                       data_buf = Arrow::AlignedBuffer.allocate(total_data + 16_i64, pool: pool, zero: false)
                       temp_buffers << data_buf
                       data_ptr = data_buf.data_ptr
                       pos = 0_i64

                       if data_bufs.empty?
                         i = 0
                         while i < len
                           bit_idx = val_bit_off + i
                           if ((val_ptr[bit_idx >> 3] >> (bit_idx & 7)) & 1_u8) != 0_u8
                             v_ptr = views_ptr + i
                             slen = v_ptr.value.length
                             if slen > 0
                               src = v_ptr.as(Pointer(UInt8)) + 4
                               dst = data_ptr + pos
                               Intrinsics.memcpy(dst.as(Void*), src.as(Void*), 8_u64, false)
                               Intrinsics.memcpy((dst + 8).as(Void*), (src + 8).as(Void*), 4_u64, false)
                               pos += slen
                             end
                           end
                           i += 1
                         end
                       elsif data_bufs.size <= 64
                         null_buf_ptrs = uninitialized Pointer(UInt8)[64]
                         n_bufs = data_bufs.size
                         db_raw = data_bufs.to_unsafe
                         bi = 0
                         while bi < n_bufs
                           null_buf_ptrs[bi] = db_raw[bi].data_ptr
                           bi += 1
                         end
                         i = 0
                         while i < len
                           bit_idx = val_bit_off + i
                           if ((val_ptr[bit_idx >> 3] >> (bit_idx & 7)) & 1_u8) != 0_u8
                             v_ptr = views_ptr + i
                             slen = v_ptr.value.length
                             if slen <= Arrow::StringView::INLINE_MAX_LEN
                               if slen > 0
                                 src = v_ptr.as(Pointer(UInt8)) + 4
                                 dst = data_ptr + pos
                                 Intrinsics.memcpy(dst.as(Void*), src.as(Void*), 8_u64, false)
                                 Intrinsics.memcpy((dst + 8).as(Void*), (src + 8).as(Void*), 4_u64, false)
                                 pos += slen
                               end
                             else
                               src = null_buf_ptrs[v_ptr.value.buffer_index] + v_ptr.value.buffer_offset
                               copy_outline_bytes(data_ptr + pos, src, slen)
                               pos += slen
                             end
                           end
                           i += 1
                         end
                       else
                         db_raw = data_bufs.to_unsafe
                         i = 0
                         while i < len
                           bit_idx = val_bit_off + i
                           if ((val_ptr[bit_idx >> 3] >> (bit_idx & 7)) & 1_u8) != 0_u8
                             v_ptr = views_ptr + i
                             slen = v_ptr.value.length
                             if slen <= Arrow::StringView::INLINE_MAX_LEN
                               if slen > 0
                                 src = v_ptr.as(Pointer(UInt8)) + 4
                                 dst = data_ptr + pos
                                 Intrinsics.memcpy(dst.as(Void*), src.as(Void*), 8_u64, false)
                                 Intrinsics.memcpy((dst + 8).as(Void*), (src + 8).as(Void*), 4_u64, false)
                                 pos += slen
                               end
                             else
                               src = db_raw[v_ptr.value.buffer_index].data_ptr + v_ptr.value.buffer_offset
                               copy_outline_bytes(data_ptr + pos, src, slen)
                               pos += slen
                             end
                           end
                           i += 1
                         end
                       end

                       Bytes.new(data_ptr, total_data.to_i32)
                     else
                       Bytes.empty
                     end

        body_offset = push_buffer(offsets_buf.to_slice, buffers, chunks, body_offset)
        push_buffer(data_bytes, buffers, chunks, body_offset)
      end

      private def materialize_constant(
        arr : Arrow::ConstantArray,
        pool : Arrow::MemoryPool,
      ) : Arrow::ColumnArray
        val = arr.value
        len = arr.length
        is_null = val.null?(0)

        case val
        when Arrow::BooleanArray
          if is_null
            vals = Arrow::ValidityBitmap.new_filled(len, false, pool: pool)
            begin
              bm = len > 0 ? Arrow::ValidityBitmap.new_filled(len, false, pool: pool) : nil
              Arrow::BooleanArray.new(vals, bm, len)
            rescue ex
              vals.release
              raise ex
            end
          else
            vals = Arrow::ValidityBitmap.new_filled(len, val.raw_value(0), pool: pool)
            Arrow::BooleanArray.new(vals, nil, len)
          end
        when Arrow::Int8Array    then materialize_const_prim(val, len, is_null, pool)
        when Arrow::Int16Array   then materialize_const_prim(val, len, is_null, pool)
        when Arrow::Int32Array   then materialize_const_prim(val, len, is_null, pool)
        when Arrow::Int64Array   then materialize_const_prim(val, len, is_null, pool)
        when Arrow::UInt8Array   then materialize_const_prim(val, len, is_null, pool)
        when Arrow::UInt16Array  then materialize_const_prim(val, len, is_null, pool)
        when Arrow::UInt32Array  then materialize_const_prim(val, len, is_null, pool)
        when Arrow::UInt64Array  then materialize_const_prim(val, len, is_null, pool)
        when Arrow::Float32Array then materialize_const_prim(val, len, is_null, pool)
        when Arrow::Float64Array then materialize_const_prim(val, len, is_null, pool)
        when Arrow::Utf8ViewArray
          builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
          begin
            if is_null
              len.times { builder.append_null }
            else
              bytes = val.raw_bytes(0)
              len.times { builder.append_bytes(bytes) }
            end
            builder.finish
          rescue ex
            builder.release
            raise ex
          end
        when Arrow::BinaryViewArray
          builder = Arrow::BinaryViewArrayBuilder.new(len, pool: pool)
          begin
            if is_null
              len.times { builder.append_null }
            else
              bytes = val.raw_bytes(0)
              len.times { builder.append_bytes(bytes) }
            end
            builder.finish
          rescue ex
            builder.release
            raise ex
          end
        when Arrow::NullColumnArray
          Arrow::NullColumnArray.new(len)
        when Arrow::Decimal128Array
          bw = 16
          if is_null
            buf = Arrow::AlignedBuffer.allocate(len.to_i64 * bw, pool: pool, zero: true)
            begin
              bm = len > 0 ? Arrow::ValidityBitmap.new_filled(len, false, pool: pool) : nil
              Arrow::Decimal128Array.new(buf, len, bm, val.data_type)
            rescue ex
              buf.release
              raise ex
            end
          else
            buf = Arrow::AlignedBuffer.allocate(len.to_i64 * bw, pool: pool, zero: false)
            src = Bytes.new(val.values.data_ptr, bw)
            len.times { |i| src.copy_to(Bytes.new(buf.data_ptr + i * bw, bw)) }
            Arrow::Decimal128Array.new(buf, len, nil, val.data_type)
          end
        else
          raise UnsupportedError.new("Arrow IPC cannot materialize ConstantArray wrapping #{val.class}")
        end
      end

      private def materialize_const_prim(
        val : Arrow::PrimitiveArray(T),
        len : Int32,
        is_null : Bool,
        pool : Arrow::MemoryPool,
      ) : Arrow::PrimitiveArray(T) forall T
        if is_null
          buf = Arrow::AlignedBuffer.allocate(len * sizeof(T), pool: pool, zero: true)
          begin
            bm = Arrow::ValidityBitmap.new_filled(len, false, pool: pool)
            Arrow::PrimitiveArray(T).new(buf, len, bm, val.data_type)
          rescue ex
            buf.release
            raise ex
          end
        else
          v = val.raw_value(0)
          buf = Arrow::AlignedBuffer.allocate(len * sizeof(T), pool: pool, zero: false)
          ptr = buf.as_ptr(T)
          len.times { |i| ptr[i] = v }
          Arrow::PrimitiveArray(T).new(buf, len, nil, val.data_type)
        end
      end

      private def slice_body(body : Bytes, meta : BufferMeta) : Bytes
        return Bytes.empty if meta.length == 0_i64
        if meta.offset < 0_i64 || meta.length < 0_i64 || meta.offset > body.size.to_i64 || meta.length > body.size.to_i64 - meta.offset
          raise Error.new("Arrow IPC buffer [#{meta.offset}, #{meta.offset + meta.length}) out of bounds for body size #{body.size}")
        end
        body[meta.offset.to_i32, meta.length.to_i32]
      end

      private def validate_node_length(node : FieldNode) : Int32
        if node.length < 0_i64 || node.length > Int32::MAX.to_i64
          raise Error.new("Invalid Arrow IPC FieldNode length: #{node.length}")
        end
        node.length.to_i32
      end

      private def decode_validity(
        buf_meta : BufferMeta,
        body : Bytes,
        length : Int32,
        null_count : Int64,
        pool : Arrow::MemoryPool,
      ) : Arrow::ValidityBitmap?
        return nil if buf_meta.length == 0 || null_count == 0_i64 || length == 0
        raise Error.new("Invalid Arrow IPC validity length: #{length}") if length < 0
        if null_count > length.to_i64
          raise Error.new("Invalid Arrow IPC null_count #{null_count} exceeds length #{length}")
        end

        raw = slice_body(body, buf_meta)
        min_bytes = Arrow::ValidityBitmap.bytes_for_bits(length)
        if raw.size < min_bytes
          raise Error.new("Arrow IPC validity buffer too small (#{raw.size} < #{min_bytes} for length #{length})")
        end
        words = Arrow::ValidityBitmap.words_for_bits(length)
        aligned = Arrow::AlignedBuffer.allocate(words.to_i64 * 8_i64, pool: pool, zero: true)
        begin
          Intrinsics.memcpy(aligned.data_ptr.as(Void*), raw.to_unsafe.as(Void*), min_bytes.to_u64, false) if min_bytes > 0

          # Mask trailing bits beyond `length` so hardware popcount is exact.
          rem = length & 63
          if rem > 0
            aligned.as_ptr(UInt64)[length >> 6] &= (1_u64 << rem) - 1_u64
          end

          if null_count >= 0_i64
            Arrow::ValidityBitmap.new(aligned, 0, length, null_count.to_i32)
          else
            bm = Arrow::ValidityBitmap.new(aligned, 0, length)
            if bm.null_count == 0
              bm.release
              nil
            else
              bm
            end
          end
        rescue ex
          aligned.release
          raise ex
        end
      end

      private def decode_column(
        dt : Arrow::DataType,
        cursor : DecodeCursor,
        nodes : Array(FieldNode),
        buffers : Array(BufferMeta),
        body : Bytes,
        pool : Arrow::MemoryPool,
      ) : Arrow::ColumnArray
        case dt.kind
        when .boolean?
          decode_boolean(cursor, nodes, buffers, body, pool)
        when .int8?
          decode_primitive(Int8, dt, cursor, nodes, buffers, body, pool)
        when .int16?
          decode_primitive(Int16, dt, cursor, nodes, buffers, body, pool)
        when .int32?, .date32?
          decode_primitive(Int32, dt, cursor, nodes, buffers, body, pool)
        when .int64?, .timestamp?, .duration?
          decode_primitive(Int64, dt, cursor, nodes, buffers, body, pool)
        when .uint8?
          decode_primitive(UInt8, dt, cursor, nodes, buffers, body, pool)
        when .uint16?
          decode_primitive(UInt16, dt, cursor, nodes, buffers, body, pool)
        when .uint32?
          decode_primitive(UInt32, dt, cursor, nodes, buffers, body, pool)
        when .uint64?
          decode_primitive(UInt64, dt, cursor, nodes, buffers, body, pool)
        when .float32?
          decode_primitive(Float32, dt, cursor, nodes, buffers, body, pool)
        when .float64?
          decode_primitive(Float64, dt, cursor, nodes, buffers, body, pool)
        when .utf8_view?
          decode_utf8_to_view(cursor, nodes, buffers, body, pool)
        when .binary_view?
          decode_binary_to_view(cursor, nodes, buffers, body, pool)
        when .null?
          node = cursor.next_node(nodes)
          Arrow::NullColumnArray.new(node.length.to_i32)
        when .decimal128?
          decode_decimal128(dt, cursor, nodes, buffers, body, pool)
        when .list?
          decode_list(dt, cursor, nodes, buffers, body, pool)
        when .struct?
          decode_struct(dt, cursor, nodes, buffers, body, pool)
        when .map?
          decode_map(dt, cursor, nodes, buffers, body, pool)
        when .dictionary?
          decoded = decode_column(dt.dict_value_type, cursor, nodes, buffers, body, pool)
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
        cursor : DecodeCursor,
        nodes : Array(FieldNode),
        buffers : Array(BufferMeta),
        body : Bytes,
        pool : Arrow::MemoryPool,
      ) : Arrow::BooleanArray
        node = cursor.next_node(nodes)
        val_meta = cursor.next_buffer(buffers)
        data_meta = cursor.next_buffer(buffers)
        len = validate_node_length(node)

        validity = decode_validity(val_meta, body, len, node.null_count, pool)
        val_buf : Arrow::AlignedBuffer? = nil
        begin
          raw = slice_body(body, data_meta)
          min_bytes = Arrow::ValidityBitmap.bytes_for_bits(len)
          if len > 0 && raw.size < min_bytes
            raise Error.new("Arrow IPC boolean buffer too small (#{raw.size} < #{min_bytes} for length #{len})")
          end
          words = Arrow::ValidityBitmap.words_for_bits(len)
          vb = Arrow::AlignedBuffer.allocate(words.to_i64 * 8_i64, pool: pool, zero: true)
          val_buf = vb
          Intrinsics.memcpy(vb.data_ptr.as(Void*), raw.to_unsafe.as(Void*), min_bytes.to_u64, false) if min_bytes > 0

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
        cursor : DecodeCursor,
        nodes : Array(FieldNode),
        buffers : Array(BufferMeta),
        body : Bytes,
        pool : Arrow::MemoryPool,
      ) : Arrow::PrimitiveArray(T) forall T
        node = cursor.next_node(nodes)
        val_meta = cursor.next_buffer(buffers)
        data_meta = cursor.next_buffer(buffers)
        len = validate_node_length(node)

        validity = decode_validity(val_meta, body, len, node.null_count, pool)
        val_buf : Arrow::AlignedBuffer? = nil
        begin
          raw = slice_body(body, data_meta)
          needed = len.to_i64 * sizeof(T).to_i64
          if needed > raw.size.to_i64
            raise Error.new("Arrow IPC primitive buffer too small (#{raw.size} < #{needed} for length #{len})")
          end
          vb = Arrow::AlignedBuffer.allocate(needed, pool: pool, zero: false)
          val_buf = vb
          Intrinsics.memcpy(vb.data_ptr.as(Void*), raw.to_unsafe.as(Void*), needed.to_u64, false) if needed > 0_i64
          Arrow::PrimitiveArray(T).new(vb, len, validity, dt)
        rescue ex
          val_buf.try(&.release)
          validity.try(&.release)
          raise ex
        end
      end

      @[AlwaysInline]
      private def read_le_i32(ptr : Pointer(UInt8), byte_offset : Int32) : Int32
        {% unless flag?(:big_endian) %}
          val = 0_i32
          Intrinsics.memcpy(pointerof(val).as(Void*), (ptr + byte_offset).as(Void*), 4_u64, false)
          val
        {% else %}
          IO::ByteFormat::LittleEndian.decode(Int32, Bytes.new(ptr + byte_offset, 4))
        {% end %}
      end

      @[AlwaysInline]
      private def read_le_i64(ptr : Pointer(UInt8), byte_offset : Int32) : Int64
        {% unless flag?(:big_endian) %}
          val = 0_i64
          Intrinsics.memcpy(pointerof(val).as(Void*), (ptr + byte_offset).as(Void*), 8_u64, false)
          val
        {% else %}
          IO::ByteFormat::LittleEndian.decode(Int64, Bytes.new(ptr + byte_offset, 8))
        {% end %}
      end

      @[AlwaysInline]
      private def read_u32_unaligned(ptr : Pointer(UInt8)) : UInt32
        val = 0_u32
        Intrinsics.memcpy(pointerof(val).as(Void*), ptr.as(Void*), 4_u64, false)
        val
      end

      # Writes an inline `StringView` (`0 <= slen <= 12`) directly into `v_ptr`
      # without calling libc `memcpy`, preserving exact zero-padding in unused inline bytes.
      @[AlwaysInline]
      private def write_inline_view(
        v_ptr : Pointer(Arrow::StringView),
        src : Pointer(UInt8),
        slen : Int32,
      ) : Nil
        v_ptr.value = Arrow::StringView.new(slen, 0_u32, 0, 0)
        return if slen == 0
        dst = v_ptr.as(Pointer(UInt8)) + 4
        if slen >= 8
          Intrinsics.memcpy(dst.as(Void*), src.as(Void*), 8_u64, false)
          Intrinsics.memcpy((dst + slen - 4).as(Void*), (src + slen - 4).as(Void*), 4_u64, false)
        elsif slen >= 4
          Intrinsics.memcpy(dst.as(Void*), src.as(Void*), 4_u64, false)
          Intrinsics.memcpy((dst + slen - 4).as(Void*), (src + slen - 4).as(Void*), 4_u64, false)
        else
          dst[0] = src[0]
          dst[1] = src[1] if slen >= 2
          dst[2] = src[2] if slen == 3
        end
      end

      private def decode_utf8_to_view(
        cursor : DecodeCursor,
        nodes : Array(FieldNode),
        buffers : Array(BufferMeta),
        body : Bytes,
        pool : Arrow::MemoryPool,
      ) : Arrow::Utf8ViewArray
        views_buf, data_bufs, len, validity = decode_var_bytes_buffers(cursor, nodes, buffers, body, pool)
        Arrow::Utf8ViewArray.new(views_buf, data_bufs, len, validity)
      end

      private def decode_binary_to_view(
        cursor : DecodeCursor,
        nodes : Array(FieldNode),
        buffers : Array(BufferMeta),
        body : Bytes,
        pool : Arrow::MemoryPool,
      ) : Arrow::BinaryViewArray
        views_buf, data_bufs, len, validity = decode_var_bytes_buffers(cursor, nodes, buffers, body, pool)
        Arrow::BinaryViewArray.new(views_buf, data_bufs, len, validity)
      end

      private def decode_var_bytes_buffers(
        cursor : DecodeCursor,
        nodes : Array(FieldNode),
        buffers : Array(BufferMeta),
        body : Bytes,
        pool : Arrow::MemoryPool,
      ) : {Arrow::AlignedBuffer, Array(Arrow::AlignedBuffer), Int32, Arrow::ValidityBitmap?}
        node = cursor.next_node(nodes)
        val_meta = cursor.next_buffer(buffers)
        second_meta = cursor.next_buffer(buffers)
        len = validate_node_length(node)

        # Native Arrow Utf8View / BinaryView layout (variadicBufferCounts present):
        # [validity, views (len * 16 bytes), data_buf_0, ..., data_buf_(n-1)]
        if cursor.has_variadic? && (len == 0 ? second_meta.length == 0_i64 : second_meta.length == len.to_i64 * 16_i64)
          return decode_native_view_buffers(node, val_meta, second_meta, len, cursor, buffers, body, pool)
        end

        data_meta = cursor.next_buffer(buffers)
        off_bytes = slice_body(body, second_meta)
        data_bytes = slice_body(body, data_meta)

        if len == 0
          empty_views = Arrow::AlignedBuffer.allocate(0_i64, pool: pool, zero: false)
          return {empty_views, [] of Arrow::AlignedBuffer, 0, nil}
        end

        if off_bytes.size.to_i64 < (len.to_i64 + 1_i64) * 4_i64
          raise Error.new("Arrow IPC Utf8 offsets buffer too small (#{off_bytes.size} for length #{len})")
        end
        is_large_offsets = off_bytes.size.to_i64 == (len.to_i64 + 1_i64) * 8_i64

        validity = decode_validity(val_meta, body, len, node.null_count, pool)
        views_buf : Arrow::AlignedBuffer? = nil
        data_buf : Arrow::AlignedBuffer? = nil

        begin
          vb = Arrow::AlignedBuffer.allocate(len.to_i64 * 16_i64, pool: pool, zero: false)
          views_buf = vb
          views_ptr = vb.as_ptr(Arrow::StringView)
          off_ptr = off_bytes.to_unsafe
          data_ptr = data_bytes.to_unsafe
          data_size = data_bytes.size
          data_size_u32 = data_size.to_u32
          has_outline = false

          if !is_large_offsets
            if validity.nil?
              # Fast non-null 32-bit Arrow Utf8 / Binary path:
              # Roll start offset `s = e` (1 load per row), write views directly into `vb`.
              s = read_le_i32(off_ptr, 0)
              i = 0
              while i < len
                e = read_le_i32(off_ptr, (i + 1) * 4)
                if s.to_u32! > e.to_u32! || e.to_u32! > data_size_u32
                  raise Error.new("Arrow IPC Utf8 offsets [#{s}, #{e}) out of bounds for data size #{data_size}")
                end
                slen = e - s
                v_ptr = views_ptr + i
                if slen <= Arrow::StringView::INLINE_MAX_LEN
                  write_inline_view(v_ptr, data_ptr + s, slen)
                else
                  has_outline = true
                  prefix = read_u32_unaligned(data_ptr + s)
                  v_ptr.value = Arrow::StringView.new(slen, prefix, 0, s)
                end
                s = e
                i += 1
              end
            else
              # Nullable 32-bit Arrow Utf8 / Binary path (`validity.bit_offset == 0`).
              val_ptr = validity.buffer.data_ptr
              i = 0
              while i < len
                if ((val_ptr[i >> 3] >> (i & 7)) & 1_u8) != 0_u8
                  s = read_le_i32(off_ptr, i * 4)
                  e = read_le_i32(off_ptr, (i + 1) * 4)
                  if s.to_u32! > e.to_u32! || e.to_u32! > data_size_u32
                    raise Error.new("Arrow IPC Utf8 offsets [#{s}, #{e}) out of bounds for data size #{data_size}")
                  end
                  slen = e - s
                  v_ptr = views_ptr + i
                  if slen <= Arrow::StringView::INLINE_MAX_LEN
                    write_inline_view(v_ptr, data_ptr + s, slen)
                  else
                    has_outline = true
                    prefix = read_u32_unaligned(data_ptr + s)
                    v_ptr.value = Arrow::StringView.new(slen, prefix, 0, s)
                  end
                else
                  views_ptr[i] = Arrow::StringView.new
                end
                i += 1
              end
            end
          else
            # 64-bit Arrow LargeUtf8 / LargeBinary path.
            val_ptr = validity ? validity.buffer.data_ptr : Pointer(UInt8).null
            data_size_i64 = data_size.to_i64
            i = 0
            while i < len
              if val_ptr.null? || ((val_ptr[i >> 3] >> (i & 7)) & 1_u8) != 0_u8
                s64 = read_le_i64(off_ptr, i * 8)
                e64 = read_le_i64(off_ptr, (i + 1) * 8)
                if s64 < 0_i64 || e64 < s64 || e64 > data_size_i64
                  raise Error.new("Arrow IPC Utf8 offsets [#{s64}, #{e64}) out of bounds for data size #{data_size}")
                end
                s = s64.to_i32
                slen = (e64 - s64).to_i32
                v_ptr = views_ptr + i
                if slen <= Arrow::StringView::INLINE_MAX_LEN
                  write_inline_view(v_ptr, data_ptr + s, slen)
                else
                  has_outline = true
                  prefix = read_u32_unaligned(data_ptr + s)
                  v_ptr.value = Arrow::StringView.new(slen, prefix, 0, s)
                end
              else
                views_ptr[i] = Arrow::StringView.new
              end
              i += 1
            end
          end

          # Copy the contiguous Arrow data buffer ONCE only if at least one out-of-line (> 12B) value exists.
          data_bufs = if has_outline
                        db = Arrow::AlignedBuffer.allocate(data_size.to_i64, pool: pool, zero: false)
                        data_buf = db
                        Intrinsics.memcpy(db.data_ptr.as(Void*), data_ptr.as(Void*), data_size.to_u64, false) if data_size > 0
                        [db]
                      else
                        [] of Arrow::AlignedBuffer
                      end

          {vb, data_bufs, len, validity}
        rescue ex
          data_buf.try(&.release)
          views_buf.try(&.release)
          validity.try(&.release)
          raise ex
        end
      end

      private def decode_native_view_buffers(
        node : FieldNode,
        val_meta : BufferMeta,
        views_meta : BufferMeta,
        len : Int32,
        cursor : DecodeCursor,
        buffers : Array(BufferMeta),
        body : Bytes,
        pool : Arrow::MemoryPool,
      ) : {Arrow::AlignedBuffer, Array(Arrow::AlignedBuffer), Int32, Arrow::ValidityBitmap?}
        n_variadic = cursor.next_variadic
        if n_variadic < 0_i64 || n_variadic > 100_000_i64
          raise Error.new("Invalid Arrow IPC variadic buffer count: #{n_variadic}")
        end

        validity : Arrow::ValidityBitmap? = nil
        views_buf : Arrow::AlignedBuffer? = nil
        data_bufs = Array(Arrow::AlignedBuffer).new(n_variadic.to_i32)

        begin
          validity = decode_validity(val_meta, body, len, node.null_count, pool)

          views_bytes_needed = len.to_i64 * 16_i64
          views_raw = slice_body(body, views_meta)
          if views_raw.size.to_i64 < views_bytes_needed
            raise Error.new("Arrow IPC Utf8View views buffer too small (#{views_raw.size} < #{views_bytes_needed})")
          end
          vb = Arrow::AlignedBuffer.allocate(views_bytes_needed, pool: pool, zero: false)
          views_buf = vb
          Intrinsics.memcpy(vb.data_ptr.as(Void*), views_raw.to_unsafe.as(Void*), views_bytes_needed.to_u64, false) if views_bytes_needed > 0_i64

          n_variadic.to_i32.times do
            dm = cursor.next_buffer(buffers)
            raw = slice_body(body, dm)
            ab = Arrow::AlignedBuffer.allocate(raw.size.to_i64, pool: pool, zero: false)
            Intrinsics.memcpy(ab.data_ptr.as(Void*), raw.to_unsafe.as(Void*), raw.size.to_u64, false) if raw.size > 0
            data_bufs << ab
          end

          # Validate out-of-line view pointers against data buffer bounds.
          vptr = vb.as_ptr(Arrow::StringView)
          n_data = data_bufs.size
          db_raw = data_bufs.to_unsafe
          val_ptr = validity ? validity.buffer.data_ptr : Pointer(UInt8).null
          i = 0
          while i < len
            if val_ptr.null? || ((val_ptr[i >> 3] >> (i & 7)) & 1_u8) != 0_u8
              v = vptr[i]
              if v.length < 0
                raise Error.new("Arrow IPC Utf8View negative string length #{v.length} at row #{i}")
              end
              unless v.inline?
                bi = v.buffer_index
                off = v.buffer_offset
                if bi < 0 || bi >= n_data || off < 0 || off.to_i64 + v.length.to_i64 > db_raw[bi].byte_length
                  raise Error.new("Arrow IPC Utf8View out-of-bounds view (buf=#{bi}, off=#{off}, len=#{v.length}) at row #{i}")
                end
              end
            end
            i += 1
          end

          {vb, data_bufs, len, validity}
        rescue ex
          data_bufs.each(&.release)
          views_buf.try(&.release)
          validity.try(&.release)
          raise ex
        end
      end

      private def decode_decimal128(
        dt : Arrow::DataType,
        cursor : DecodeCursor,
        nodes : Array(FieldNode),
        buffers : Array(BufferMeta),
        body : Bytes,
        pool : Arrow::MemoryPool,
      ) : Arrow::Decimal128Array
        node = cursor.next_node(nodes)
        val_meta = cursor.next_buffer(buffers)
        data_meta = cursor.next_buffer(buffers)
        len = validate_node_length(node)

        validity = decode_validity(val_meta, body, len, node.null_count, pool)
        val_buf : Arrow::AlignedBuffer? = nil
        begin
          raw = slice_body(body, data_meta)
          needed = len.to_i64 * Arrow::Decimal128Array::BYTE_WIDTH.to_i64
          if needed > raw.size.to_i64
            raise Error.new("Arrow IPC Decimal128 buffer too small (#{raw.size} < #{needed} for length #{len})")
          end
          vb = Arrow::AlignedBuffer.allocate(needed, pool: pool, zero: false)
          val_buf = vb
          Intrinsics.memcpy(vb.data_ptr.as(Void*), raw.to_unsafe.as(Void*), needed.to_u64, false) if needed > 0_i64
          Arrow::Decimal128Array.new(vb, len, validity, dt)
        rescue ex
          val_buf.try(&.release)
          validity.try(&.release)
          raise ex
        end
      end

      private def decode_map(
        dt : Arrow::DataType,
        cursor : DecodeCursor,
        nodes : Array(FieldNode),
        buffers : Array(BufferMeta),
        body : Bytes,
        pool : Arrow::MemoryPool,
      ) : Arrow::MapArray
        node = cursor.next_node(nodes)
        val_meta = cursor.next_buffer(buffers)
        off_meta = cursor.next_buffer(buffers)
        len = validate_node_length(node)

        validity = decode_validity(val_meta, body, len, node.null_count, pool)
        off_buf : Arrow::AlignedBuffer? = nil
        entries : Arrow::StructArray? = nil
        begin
          raw_off = slice_body(body, off_meta)
          needed = (len.to_i64 + 1_i64) * 4_i64
          if len > 0 && raw_off.size.to_i64 < needed
            raise Error.new("Arrow IPC Map offsets buffer too small (#{raw_off.size} < #{needed} for length #{len})")
          end
          copy_len = Math.min(raw_off.size, needed.to_i32)
          ob = Arrow::AlignedBuffer.allocate(needed, pool: pool, zero: copy_len < needed.to_i32)
          off_buf = ob
          Intrinsics.memcpy(ob.data_ptr.as(Void*), raw_off.to_unsafe.as(Void*), copy_len.to_u64, false) if copy_len > 0

          entries_dt = Arrow::DataType.struct_type([
            {dt.map_key_name, dt.map_key_type},
            {dt.map_value_name, dt.map_value_type},
          ])
          ch = decode_struct(entries_dt, cursor, nodes, buffers, body, pool)
          entries = ch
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
        cursor : DecodeCursor,
        nodes : Array(FieldNode),
        buffers : Array(BufferMeta),
        body : Bytes,
        pool : Arrow::MemoryPool,
      ) : Arrow::ListArray
        node = cursor.next_node(nodes)
        val_meta = cursor.next_buffer(buffers)
        off_meta = cursor.next_buffer(buffers)
        len = validate_node_length(node)

        validity = decode_validity(val_meta, body, len, node.null_count, pool)
        off_buf : Arrow::AlignedBuffer? = nil
        child : Arrow::ColumnArray? = nil
        begin
          raw_off = slice_body(body, off_meta)
          needed = (len.to_i64 + 1_i64) * 4_i64
          if len > 0 && raw_off.size.to_i64 < needed
            raise Error.new("Arrow IPC List offsets buffer too small (#{raw_off.size} < #{needed} for length #{len})")
          end
          copy_len = Math.min(raw_off.size, needed.to_i32)
          ob = Arrow::AlignedBuffer.allocate(needed, pool: pool, zero: copy_len < needed.to_i32)
          off_buf = ob
          Intrinsics.memcpy(ob.data_ptr.as(Void*), raw_off.to_unsafe.as(Void*), copy_len.to_u64, false) if copy_len > 0

          ch = decode_column(dt.list_element_type, cursor, nodes, buffers, body, pool)
          child = ch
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
        cursor : DecodeCursor,
        nodes : Array(FieldNode),
        buffers : Array(BufferMeta),
        body : Bytes,
        pool : Arrow::MemoryPool,
      ) : Arrow::StructArray
        node = cursor.next_node(nodes)
        val_meta = cursor.next_buffer(buffers)
        len = node.length.to_i32

        validity = decode_validity(val_meta, body, len, node.null_count, pool)
        struct_fields = dt.struct_fields
        names = Array(String).new(struct_fields.size) { |i| struct_fields[i][0] }
        children = Array(Arrow::ColumnArray).new(struct_fields.size)
        begin
          struct_fields.each do |_, cdt|
            children << decode_column(cdt, cursor, nodes, buffers, body, pool)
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
    class StreamWriter
      getter io : IO
      getter schema : Arrow::Schema?
      getter? finished : Bool = false

      @pool : Arrow::MemoryPool
      @schema_written : Bool = false

      def initialize(
        @io : IO,
        @schema : Arrow::Schema? = nil,
        @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      )
      end

      def write_schema(schema : Arrow::Schema? = @schema) : Nil
        raise Error.new("StreamWriter already finished") if @finished
        target = schema || raise Error.new("StreamWriter requires a schema")
        @schema = target
        return if @schema_written

        fb_bytes = MetadataCodec.encode_schema_message(target)
        WireCodec.write_encapsulated_message(@io, fb_bytes, [] of Bytes, 0_i64)
        @schema_written = true
      end

      def write_batch(
        batch : Arrow::RecordBatch,
        pool : Arrow::MemoryPool = @pool,
      ) : Nil
        raise Error.new("StreamWriter already finished") if @finished
        write_schema(batch.schema) unless @schema_written
        WireCodec.write_record_batch(@io, batch, pool)
      end

      def finish : Nil
        return if @finished
        write_schema if !@schema_written && @schema
        WireCodec.write_eos(@io)
        @finished = true
      end

      def self.encode_stream(
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Bytes
        io = IO::Memory.new
        writer = new(io, schema, pool)
        writer.write_schema(schema)
        batches.each { |b| writer.write_batch(b, pool) }
        writer.finish
        io.to_slice
      end

      def self.write_stream(
        stream : Arrow::BatchStream,
        io : IO,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Int64
        writer = new(io, stream.schema, pool)
        writer.write_schema(stream.schema)
        rows = 0_i64
        stream.each_batch do |batch|
          begin
            unless batch.empty?
              writer.write_batch(batch, pool)
              rows += batch.row_count
            end
          ensure
            batch.release
          end
        end
        writer.finish
        rows
      end
    end

    # Streaming reader for the official Apache Arrow IPC Stream format.
    class StreamReader
      getter io : IO
      getter schema : Arrow::Schema?

      def initialize(@io : IO)
      end

      def read_schema : Arrow::Schema
        if existing = @schema
          return existing
        end

        res = WireCodec.read_encapsulated_message(@io)
        raise Error.new("Unexpected EOF while reading Arrow IPC Schema message") unless res

        msg_table, _ = res
        header_type = msg_table.get_u8(1, 0_u8)
        unless header_type == MESSAGE_HEADER_SCHEMA
          raise Error.new("Expected Arrow IPC Schema message (1), got header_type=#{header_type}")
        end

        schema_tbl = msg_table.get_table(2) || raise Error.new("Arrow IPC Schema message missing header table")
        parsed = MetadataCodec.parse_schema(schema_tbl)
        @schema = parsed
        parsed
      end

      def read_batch(pool : Arrow::MemoryPool = Arrow::MemoryPool.default) : Arrow::RecordBatch?
        schema = @schema || read_schema
        res = WireCodec.read_encapsulated_message(@io)
        return nil unless res

        msg_table, body = res
        header_type = msg_table.get_u8(1, 0_u8)
        unless header_type == MESSAGE_HEADER_RECORD_BATCH
          raise Error.new("Expected Arrow IPC RecordBatch message (3), got header_type=#{header_type}")
        end

        rb_tbl = msg_table.get_table(2) || raise Error.new("Arrow IPC RecordBatch message missing header table")
        WireCodec.decode_record_batch(rb_tbl, body, schema, pool)
      end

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
          {schema, batches}
        rescue ex
          batches.each(&.release)
          raise ex
        end
      end
    end

    # Writer for the official Apache Arrow IPC File (Feather v2, `.arrow`/`.feather`) format.
    class FileWriter
      getter io : IO
      getter schema : Arrow::Schema?
      getter blocks : Array(Block)
      getter? finished : Bool = false

      @pool : Arrow::MemoryPool
      @pos : Int64 = 0_i64
      @header_written : Bool = false

      def initialize(
        @io : IO,
        @schema : Arrow::Schema? = nil,
        @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      )
        @blocks = [] of Block
      end

      def write_schema(schema : Arrow::Schema? = @schema) : Nil
        raise Error.new("FileWriter already finished") if @finished
        target = schema || raise Error.new("FileWriter requires a schema")
        @schema = target
        return if @header_written

        @io.write(FILE_HEADER_MAGIC)
        @pos += FILE_HEADER_MAGIC.size.to_i64

        fb_bytes = MetadataCodec.encode_schema_message(target)
        meta_len, _ = WireCodec.write_encapsulated_message(@io, fb_bytes, [] of Bytes, 0_i64)
        @pos += meta_len.to_i64
        @header_written = true
      end

      def write_batch(
        batch : Arrow::RecordBatch,
        pool : Arrow::MemoryPool = @pool,
      ) : Block
        raise Error.new("FileWriter already finished") if @finished
        write_schema(batch.schema) unless @header_written

        block_offset = @pos
        meta_len, body_len = WireCodec.write_record_batch(@io, batch, pool)
        @pos += meta_len.to_i64 + body_len

        block = Block.new(block_offset, meta_len, body_len)
        @blocks << block
        block
      end

      def finish : Nil
        return if @finished
        write_schema unless @header_written
        target_schema = @schema || raise Error.new("FileWriter cannot finish without schema")

        WireCodec.write_eos(@io)
        @pos += 8_i64

        footer_bytes = MetadataCodec.encode_footer(target_schema, [] of Block, @blocks)
        @io.write(footer_bytes)
        @io.write_bytes(footer_bytes.size.to_i32, IO::ByteFormat::LittleEndian)
        @io.write(FILE_MAGIC)
        @pos += footer_bytes.size.to_i64 + 10_i64
        @finished = true
      end

      def self.write_file(
        io : IO,
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Nil
        writer = new(io, schema, pool)
        writer.write_schema(schema)
        batches.each { |b| writer.write_batch(b, pool) }
        writer.finish
      end

      def self.write_stream(
        stream : Arrow::BatchStream,
        io : IO,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Int64
        writer = new(io, stream.schema, pool)
        writer.write_schema(stream.schema)
        rows = 0_i64
        stream.each_batch do |batch|
          begin
            unless batch.empty?
              writer.write_batch(batch, pool)
              rows += batch.row_count
            end
          ensure
            batch.release
          end
        end
        writer.finish
        rows
      end
    end

    # Random-access reader for the official Apache Arrow IPC File (Feather v2) format.
    class FileReader
      getter io : IO
      getter footer : Footer

      def initialize(@io : IO)
        @footer = FileReader.read_footer(@io)
      end

      def schema : Arrow::Schema
        @footer.schema
      end

      def num_record_batches : Int32
        @footer.record_batches.size
      end

      def read_batch(
        index : Int32,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Arrow::RecordBatch
        FileReader.read_batch_at(@io, @footer, index, pool)
      end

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

      def self.read_footer(io : IO) : Footer
        io.seek(0, IO::Seek::End)
        file_size = io.pos.to_i64
        if file_size < 18_i64
          raise Error.new("Arrow IPC file too small (#{file_size} bytes)")
        end

        io.seek(0, IO::Seek::Set)
        header = Bytes.new(8)
        io.read_fully(header)
        unless header[0, 6] == FILE_MAGIC
          raise Error.new("Invalid Arrow IPC file header magic")
        end

        io.seek(file_size - 10_i64, IO::Seek::Set)
        footer_len = io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
        trailer = Bytes.new(6)
        io.read_fully(trailer)
        unless trailer == FILE_MAGIC
          raise Error.new("Invalid Arrow IPC file trailing magic")
        end

        if footer_len <= 0 || footer_len.to_i64 > file_size - 18_i64
          raise Error.new("Invalid Arrow IPC footer length: #{footer_len}")
        end

        io.seek(file_size - 10_i64 - footer_len.to_i64, IO::Seek::Set)
        footer_bytes = Bytes.new(footer_len)
        io.read_fully(footer_bytes)
        MetadataCodec.parse_footer(footer_bytes)
      end

      def self.read_batch_at(
        io : IO,
        footer : Footer,
        index : Int32,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Arrow::RecordBatch
        if index < 0 || index >= footer.record_batches.size
          raise IndexOutOfBoundsError.new(
            "Arrow IPC batch index #{index} out of bounds for #{footer.record_batches.size} batches"
          )
        end

        block = footer.record_batches[index]
        io.seek(block.offset, IO::Seek::Set)
        res = WireCodec.read_encapsulated_message(io)
        raise Error.new("Unexpected EOF reading Arrow IPC RecordBatch block #{index}") unless res

        msg_table, body = res
        header_type = msg_table.get_u8(1, 0_u8)
        unless header_type == MESSAGE_HEADER_RECORD_BATCH
          raise Error.new("Expected Arrow IPC RecordBatch at block #{index}, got header_type=#{header_type}")
        end

        rb_tbl = msg_table.get_table(2) || raise Error.new("Arrow IPC RecordBatch block #{index} missing header table")
        WireCodec.decode_record_batch(rb_tbl, body, footer.schema, pool)
      end

      def self.read_file(
        io : IO,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : {Arrow::Schema, Array(Arrow::RecordBatch)}
        reader = new(io)
        {reader.schema, reader.read_all(pool)}
      end
    end
  end
end
