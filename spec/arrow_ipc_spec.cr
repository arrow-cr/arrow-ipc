require "./spec_helper"

include Querious
include Querious::Columnar

describe Querious::ArrowIpc::FlatBuffers do
  it "round-trips scalars, defaults, strings, nested tables, vectors, and structs" do
    fb = ArrowIpc::FlatBuffers::Builder.new(32) # intentionally small to exercise buffer growth

    # Build two child tables (also exercises vtable deduplication)
    c1_name = fb.create_string("alpha")
    fb.start_object(2)
    fb.add_uoffset(0, c1_name)
    fb.add_i32(1, 100, 0)
    c1 = fb.end_object

    c2_name = fb.create_string("beta-longer-string-test")
    fb.start_object(2)
    fb.add_uoffset(0, c2_name)
    fb.add_i32(1, 200, 0)
    c2 = fb.end_object

    children_vec = fb.create_offset_vector([c1, c2])
    nums_vec = fb.create_i64_vector([10_i64, -20_i64, 300_000_000_000_i64])
    title_off = fb.create_string("hello flatbuffers 🚀")

    # Build vector of 16-byte aligned structs (pair of Int64)
    fb.start_vector(16, 2, 8)
    fb.place_i64(44_i64)
    fb.place_i64(33_i64)
    fb.place_i64(22_i64)
    fb.place_i64(11_i64)
    structs_vec = fb.end_vector(2)

    # Root table with 10 fields including an inline struct
    fb.start_object(10)
    fb.add_uoffset(0, title_off)
    fb.add_bool(1, true, false)
    fb.add_i16(2, -123_i16, 0_i16)
    fb.add_i32(3, 42, 42) # equals default -> omitted on wire
    fb.add_f32(4, 3.5_f32, 0.0_f32)
    fb.add_f64(5, -12.75_f64, 0.0_f64)
    fb.add_uoffset(6, children_vec)
    fb.add_uoffset(7, nums_vec)
    fb.add_uoffset(8, structs_vec)

    # Inline struct (8 bytes: Int32 + Int32) at slot 9
    fb.prep(4, 8)
    fb.place_i32(999)
    fb.place_i32(888)
    fb.add_struct(9, fb.current_offset)

    root_off = fb.end_object
    bytes = fb.finish(root_off)

    tbl = ArrowIpc::FlatBuffers::Table.root(bytes)
    tbl.get_string(0).should eq("hello flatbuffers 🚀")
    tbl.get_bool(1, false).should be_true
    tbl.get_i16(2, 0_i16).should eq(-123_i16)
    tbl.field_pos(3).should eq(0) # default omitted
    tbl.get_i32(3, 42).should eq(42)
    tbl.get_f32(4, 0.0_f32).should eq(3.5_f32)
    tbl.get_f64(5, 0.0_f64).should eq(-12.75_f64)

    kids = tbl.get_table_vector(6)
    kids.size.should eq(2)
    kids[0].get_string(0).should eq("alpha")
    kids[0].get_i32(1).should eq(100)
    kids[1].get_string(0).should eq("beta-longer-string-test")
    kids[1].get_i32(1).should eq(200)

    tbl.get_i64_vector(7).should eq([10_i64, -20_i64, 300_000_000_000_i64])

    sinfo = tbl.vector_info(8).not_nil!
    sinfo[1].should eq(2)
    (sinfo[0] % 8).should eq(0) # 8-byte aligned struct vector elements!
    tbl.read_i64(sinfo[0]).should eq(11_i64)
    tbl.read_i64(sinfo[0] + 8).should eq(22_i64)
    tbl.read_i64(sinfo[0] + 16).should eq(33_i64)
    tbl.read_i64(sinfo[0] + 24).should eq(44_i64)

    inline_pos = tbl.get_struct_pos(9).not_nil!
    tbl.read_i32(inline_pos).should eq(888)
    tbl.read_i32(inline_pos + 4).should eq(999)
  end
end

describe Querious::ArrowIpc do
  describe "Arrow IPC Stream wire format" do
    it "emits exact V5 continuation markers, 8-byte alignment, and EOS marker" do
      with_checked_pool do |pool|
        schema = Schema.new([
          Field.new("id", DataType.int64, nullable: false),
          Field.new("name", DataType.utf8_view, nullable: true),
        ])

        b1 = RecordBatch.new(schema, [
          Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool).as(ColumnArray),
          Utf8ViewArray.from_nullable(["a", nil, "long-string-exceeding-12-bytes"], pool: pool).as(ColumnArray),
        ])

        begin
          bytes = ArrowIpc.encode_stream(schema, [b1], pool)

          # Verify leading continuation marker 0xFFFFFFFF
          IO::ByteFormat::LittleEndian.decode(UInt32, bytes[0, 4]).should eq(0xFFFFFFFF_u32)
          schema_meta_len = IO::ByteFormat::LittleEndian.decode(Int32, bytes[4, 4])
          (schema_meta_len % 8).should eq(0)

          # Inspect Schema Message flatbuffer
          schema_msg = ArrowIpc::FlatBuffers::Table.root(bytes[8, schema_meta_len])
          schema_msg.get_i16(0).should eq(ArrowIpc::METADATA_VERSION_V5)
          schema_msg.get_u8(1).should eq(ArrowIpc::MESSAGE_HEADER_SCHEMA)
          schema_msg.get_i64(3).should eq(0_i64)

          # Verify Utf8View is encoded as standard Arrow Utf8 (type_type == 5)
          schema_tbl = schema_msg.get_table(2).not_nil!
          fields = schema_tbl.get_table_vector(1)
          fields[1].get_u8(2).should eq(ArrowIpc::ARROW_TYPE_UTF8)

          # Next message sits at 8-byte aligned offset right after schema message
          rb_pos = 8 + schema_meta_len
          (rb_pos % 8).should eq(0)
          IO::ByteFormat::LittleEndian.decode(UInt32, bytes[rb_pos, 4]).should eq(0xFFFFFFFF_u32)
          rb_meta_len = IO::ByteFormat::LittleEndian.decode(Int32, bytes[rb_pos + 4, 4])
          (rb_meta_len % 8).should eq(0)

          rb_msg = ArrowIpc::FlatBuffers::Table.root(bytes[rb_pos + 8, rb_meta_len])
          rb_msg.get_i16(0).should eq(ArrowIpc::METADATA_VERSION_V5)
          rb_msg.get_u8(1).should eq(ArrowIpc::MESSAGE_HEADER_RECORD_BATCH)
          body_len = rb_msg.get_i64(3)
          (body_len % 8).should eq(0)

          # Verify every buffer offset in RecordBatch is 8-byte aligned
          rb_hdr = rb_msg.get_table(2).not_nil!
          _, _, buffers = ArrowIpc::MetadataCodec.parse_record_batch_meta(rb_hdr)
          buffers.size.should eq(5) # id: [val, data] + name: [val, offsets, data]
          buffers.each { |buf| (buf.offset % 8).should eq(0_i64) }

          # Verify trailing 8-byte EOS marker: 0xFFFFFFFF 0x00000000
          eos_pos = rb_pos + 8 + rb_meta_len + body_len.to_i32
          (eos_pos + 8).should eq(bytes.size)
          IO::ByteFormat::LittleEndian.decode(UInt32, bytes[eos_pos, 4]).should eq(0xFFFFFFFF_u32)
          IO::ByteFormat::LittleEndian.decode(Int32, bytes[eos_pos + 4, 4]).should eq(0)

          # Decode and verify values
          dec_schema, dec_batches = ArrowIpc.decode_stream(bytes, pool)
          begin
            dec_schema.should eq(schema)
            dec_batches.size.should eq(1)
            dec_batches[0][0].as(Int64Array).to_a.should eq([1_i64, 2_i64, 3_i64])
            dec_batches[0][1].as(Utf8ViewArray).to_a.should eq(["a", nil, "long-string-exceeding-12-bytes"])
          ensure
            dec_batches.each(&.release)
          end
        ensure
          b1.release
        end
      end
    end

    it "round-trips multi-batch streams with NULLs across all primitive, temporal, boolean, utf8, list, and struct types" do
      with_checked_pool do |pool|
        struct_dt = DataType.struct_type([
          {"x", DataType.int32},
          {"label", DataType.utf8_view},
        ])
        schema = Schema.new([
          Field.new("c_bool", DataType.boolean, nullable: true),
          Field.new("c_i8", DataType.int8, nullable: true),
          Field.new("c_i16", DataType.int16, nullable: true),
          Field.new("c_i32", DataType.int32, nullable: true),
          Field.new("c_i64", DataType.int64, nullable: true),
          Field.new("c_u8", DataType.uint8, nullable: true),
          Field.new("c_u16", DataType.uint16, nullable: true),
          Field.new("c_u32", DataType.uint32, nullable: true),
          Field.new("c_u64", DataType.uint64, nullable: true),
          Field.new("c_f32", DataType.float32, nullable: true),
          Field.new("c_f64", DataType.float64, nullable: true),
          Field.new("c_str", DataType.utf8_view, nullable: true),
          Field.new("c_date", DataType.date32, nullable: true),
          Field.new("c_ts_ns", DataType.timestamp(TimeUnit::Nanosecond, "UTC"), nullable: true),
          Field.new("c_ts_ms", DataType.timestamp(TimeUnit::Millisecond), nullable: true),
          Field.new("c_dur_s", DataType.duration(TimeUnit::Second), nullable: true),
          Field.new("c_dur_ms", DataType.duration(TimeUnit::Millisecond), nullable: true),
          Field.new("c_list_i64", DataType.list(DataType.int64), nullable: true),
          Field.new("c_list_str", DataType.list(DataType.utf8_view), nullable: true),
          Field.new("c_struct", struct_dt, nullable: true),
        ], metadata: {"producer" => "querious-arrow-ipc"})

        make_batch = ->(seed : Int32) do
          sx = Int32Array.from_nullable([seed, nil, seed + 2], pool: pool)
          slabel = Utf8ViewArray.from_nullable(["s#{seed}", "inline", "outline-struct-string-#{seed}"], pool: pool)
          svalid = ValidityBitmap.from_bools([true, false, true], pool: pool)
          struct_arr = StructArray.new(["x", "label"], [sx.as(ColumnArray), slabel.as(ColumnArray)], 3, svalid, struct_dt)

          RecordBatch.new(schema, [
            BooleanArray.from_nullable([true, nil, false], pool: pool).as(ColumnArray),
            Int8Array.from_nullable([(-10 + seed).to_i8, nil, 127_i8], pool: pool).as(ColumnArray),
            Int16Array.from_nullable([(-1000 + seed).to_i16, 0_i16, nil], pool: pool).as(ColumnArray),
            Int32Array.from_nullable([nil, 100_000 + seed, -42], pool: pool).as(ColumnArray),
            Int64Array.from_nullable([1_000_000_000_000_i64 + seed, nil, -99_i64], pool: pool).as(ColumnArray),
            UInt8Array.from_nullable([0_u8, 255_u8, nil], pool: pool).as(ColumnArray),
            UInt16Array.from_nullable([nil, 65535_u16, seed.to_u16], pool: pool).as(ColumnArray),
            UInt32Array.from_nullable([4_000_000_000_u32, nil, seed.to_u32], pool: pool).as(ColumnArray),
            UInt64Array.from_nullable([10_000_000_000_000_u64 + seed.to_u64, 0_u64, nil], pool: pool).as(ColumnArray),
            Float32Array.from_nullable([1.25_f32 + seed, nil, -0.5_f32], pool: pool).as(ColumnArray),
            Float64Array.from_nullable([nil, 3.141592653589793, -2.5e10], pool: pool).as(ColumnArray),
            Utf8ViewArray.from_nullable(["", nil, "streaming-utf8-value-longer-than-twelve-#{seed}"], pool: pool).as(ColumnArray),
            Int32Array.from_nullable([19_723 + seed, nil, 0], pool: pool, data_type: DataType.date32).as(ColumnArray),
            Int64Array.from_nullable([1_700_000_000_000_000_000_i64 + seed, nil, 0_i64], pool: pool, data_type: DataType.timestamp(TimeUnit::Nanosecond, "UTC")).as(ColumnArray),
            Int64Array.from_nullable([nil, 1_700_000_000_000_i64 + seed, -1000_i64], pool: pool, data_type: DataType.timestamp(TimeUnit::Millisecond)).as(ColumnArray),
            Int64Array.from_nullable([60_i64 * seed, nil, 3600_i64], pool: pool, data_type: DataType.duration(TimeUnit::Second)).as(ColumnArray),
            Int64Array.from_nullable([nil, 500_i64, 1500_i64 + seed], pool: pool, data_type: DataType.duration(TimeUnit::Millisecond)).as(ColumnArray),
            ListArray.from_int64_lists([[1_i64, 2_i64 + seed], nil, [] of Int64], pool: pool).as(ColumnArray),
            ListArray.from_utf8_lists([["a", "longer-list-element-string"], [] of String, nil], pool: pool).as(ColumnArray),
            struct_arr.as(ColumnArray),
          ])
        end

        b1 = make_batch.call(1)
        b2 = make_batch.call(2)

        begin
          io = IO::Memory.new
          writer = ArrowIpc::StreamWriter.new(io, schema, pool)
          writer.write_schema
          writer.write_batch(b1)
          writer.write_batch(b2)
          writer.finish

          reader = ArrowIpc::StreamReader.new(IO::Memory.new(io.to_slice, writable: false))
          dec_schema = reader.read_schema
          dec_schema.should eq(schema)
          dec_schema.metadata.should eq({"producer" => "querious-arrow-ipc"})

          out1 = reader.read_batch(pool).not_nil!
          out2 = reader.read_batch(pool).not_nil!
          reader.read_batch(pool).should be_nil

          begin
            [{b1, out1}, {b2, out2}].each do |orig, dec|
              dec.row_count.should eq(3)
              dec[0].as(BooleanArray).to_a.should eq(orig[0].as(BooleanArray).to_a)
              dec[1].as(Int8Array).to_a.should eq(orig[1].as(Int8Array).to_a)
              dec[2].as(Int16Array).to_a.should eq(orig[2].as(Int16Array).to_a)
              dec[3].as(Int32Array).to_a.should eq(orig[3].as(Int32Array).to_a)
              dec[4].as(Int64Array).to_a.should eq(orig[4].as(Int64Array).to_a)
              dec[5].as(UInt8Array).to_a.should eq(orig[5].as(UInt8Array).to_a)
              dec[6].as(UInt16Array).to_a.should eq(orig[6].as(UInt16Array).to_a)
              dec[7].as(UInt32Array).to_a.should eq(orig[7].as(UInt32Array).to_a)
              dec[8].as(UInt64Array).to_a.should eq(orig[8].as(UInt64Array).to_a)
              dec[9].as(Float32Array).to_a.should eq(orig[9].as(Float32Array).to_a)
              dec[10].as(Float64Array).to_a.should eq(orig[10].as(Float64Array).to_a)
              dec[11].as(Utf8ViewArray).to_a.should eq(orig[11].as(Utf8ViewArray).to_a)
              dec[12].as(Int32Array).to_a.should eq(orig[12].as(Int32Array).to_a)
              dec[13].as(Int64Array).to_a.should eq(orig[13].as(Int64Array).to_a)
              dec[14].as(Int64Array).to_a.should eq(orig[14].as(Int64Array).to_a)
              dec[15].as(Int64Array).to_a.should eq(orig[15].as(Int64Array).to_a)
              dec[16].as(Int64Array).to_a.should eq(orig[16].as(Int64Array).to_a)

              # Verify List<Int64>
              dec_list_i = dec[17].as(ListArray)
              dec_list_i.valid?(0).should be_true
              dec_list_i.null?(1).should be_true
              dec_list_i.valid?(2).should be_true
              dec_list_i.list_length(2).should eq(0)
              s0 = dec_list_i.list_slice(0)
              begin
                orig_s0 = orig[17].as(ListArray).list_slice(0)
                begin
                  s0.as(Int64Array).to_a.should eq(orig_s0.as(Int64Array).to_a)
                ensure
                  orig_s0.release
                end
              ensure
                s0.release
              end

              # Verify List<Utf8View>
              dec_list_s = dec[18].as(ListArray)
              dec_list_s.valid?(0).should be_true
              dec_list_s.list_length(1).should eq(0)
              dec_list_s.null?(2).should be_true
              ls0 = dec_list_s.list_slice(0)
              begin
                ls0.as(Utf8ViewArray).to_a.should eq(["a", "longer-list-element-string"])
              ensure
                ls0.release
              end

              # Verify Struct<x: Int32, label: Utf8View>
              dec_st = dec[19].as(StructArray)
              dec_st.valid?(0).should be_true
              dec_st.null?(1).should be_true
              dec_st.valid?(2).should be_true
              dec_st.child("x").as(Int32Array).to_a.should eq(orig[19].as(StructArray).child("x").as(Int32Array).to_a)
              dec_st.child("label").as(Utf8ViewArray).to_a.should eq(orig[19].as(StructArray).child("label").as(Utf8ViewArray).to_a)
            end
          ensure
            out1.release
            out2.release
          end
        ensure
          b1.release
          b2.release
        end
      end
    end

    it "correctly serializes sliced batches with non-zero bit offsets, sliced lists, and SelectionVectors" do
      with_checked_pool do |pool|
        schema = Schema.new([
          Field.new("flag", DataType.boolean, nullable: true),
          Field.new("val", DataType.int64, nullable: true),
          Field.new("tags", DataType.list(DataType.int64), nullable: true),
        ])

        full = RecordBatch.new(schema, [
          BooleanArray.from_nullable([true, false, nil, true, false, true, nil, false, true, true], pool: pool).as(ColumnArray),
          Int64Array.from_nullable([10_i64, 20_i64, nil, 40_i64, 50_i64, nil, 70_i64, 80_i64, 90_i64, 100_i64], pool: pool).as(ColumnArray),
          ListArray.from_int64_lists([
            [1_i64], [2_i64, 3_i64], nil, [4_i64, 5_i64, 6_i64], [] of Int64,
            [7_i64], nil, [8_i64, 9_i64], [10_i64], [11_i64, 12_i64],
          ], pool: pool).as(ColumnArray),
        ])

        # Slice starting at odd bit offset 3 (non-byte-aligned bit_offset!)
        sliced = full.slice(3, 5)
        begin
          bytes = ArrowIpc.encode_stream(schema, [sliced], pool)
          _, decoded = ArrowIpc.decode_stream(bytes, pool)
          begin
            decoded.size.should eq(1)
            d = decoded[0]
            d.row_count.should eq(5)
            d[0].as(BooleanArray).to_a.should eq([true, false, true, nil, false])
            d[1].as(Int64Array).to_a.should eq([40_i64, 50_i64, nil, 70_i64, 80_i64])

            dl = d[2].as(ListArray)
            dl.null?(0).should be_false
            dl.list_length(1).should eq(0)
            dl.null?(3).should be_true
            elem0 = dl.list_slice(0)
            elem4 = dl.list_slice(4)
            begin
              elem0.as(Int64Array).to_a.should eq([4_i64, 5_i64, 6_i64])
              elem4.as(Int64Array).to_a.should eq([8_i64, 9_i64])
            ensure
              elem0.release
              elem4.release
            end
          ensure
            decoded.each(&.release)
          end
        ensure
          sliced.release
          full.release
        end
      end
    end

    it "compacts SelectionVector batches and materializes ConstantArray columns cleanly" do
      with_checked_pool do |pool|
        schema = Schema.new([
          Field.new("id", DataType.int64, nullable: false),
          Field.new("tag", DataType.utf8_view, nullable: false),
          Field.new("const_i", DataType.int32, nullable: false),
          Field.new("const_s", DataType.utf8_view, nullable: false),
        ])

        const_i_val = Int32Array.from_values([777], pool: pool)
        const_s_val = Utf8ViewArray.from_values(["constant-long-string-value"], pool: pool)
        base = RecordBatch.new(schema, [
          Int64Array.from_values([10_i64, 20_i64, 30_i64, 40_i64], pool: pool).as(ColumnArray),
          Utf8ViewArray.from_values(["a", "b", "c", "d"], pool: pool).as(ColumnArray),
          ConstantArray.new(const_i_val, 4).as(ColumnArray),
          ConstantArray.new(const_s_val, 4).as(ColumnArray),
        ])
        sel = SelectionVector.from_indices([1_u32, 3_u32], pool: pool)
        filtered = base.with_selection(sel, pool)

        begin
          bytes = ArrowIpc.encode_stream(schema, [filtered], pool)
          dec_schema, dec_batches = ArrowIpc.decode_stream(bytes, pool)
          begin
            dec_schema.should eq(schema)
            dec_batches.size.should eq(1)
            d = dec_batches[0]
            d.row_count.should eq(2)
            d[0].as(Int64Array).to_a.should eq([20_i64, 40_i64])
            d[1].as(Utf8ViewArray).to_a.should eq(["b", "d"])
            d[2].as(Int32Array).to_a.should eq([777, 777])
            d[3].as(Utf8ViewArray).to_a.should eq(["constant-long-string-value", "constant-long-string-value"])
          ensure
            dec_batches.each(&.release)
          end
        ensure
          filtered.release
          sel.release
          base.release
        end
      end
    end

    it "round-trips empty streams, 0-row batches, all temporal units, and deeply nested List/Struct columns" do
      with_checked_pool do |pool|
        inner_list_dt = DataType.list(DataType.int64)
        nested_list_dt = DataType.list(inner_list_dt)
        struct_dt = DataType.struct_type([
          {"tags", DataType.list(DataType.utf8_view)},
          {"matrix", nested_list_dt},
        ])

        schema = Schema.new([
          Field.new("ts_s", DataType.timestamp(TimeUnit::Second), nullable: true),
          Field.new("ts_ms", DataType.timestamp(TimeUnit::Millisecond, "America/Toronto"), nullable: true),
          Field.new("ts_us", DataType.timestamp(TimeUnit::Microsecond), nullable: true),
          Field.new("ts_ns", DataType.timestamp(TimeUnit::Nanosecond, "UTC"), nullable: true),
          Field.new("dur_us", DataType.duration(TimeUnit::Microsecond), nullable: true),
          Field.new("dur_ns", DataType.duration(TimeUnit::Nanosecond), nullable: true),
          Field.new("nested", struct_dt, nullable: true),
        ])

        # 0-batch empty stream
        empty_bytes = ArrowIpc.encode_stream(schema, [] of RecordBatch, pool)
        e_schema, e_batches = ArrowIpc.decode_stream(empty_bytes, pool)
        e_schema.should eq(schema)
        e_batches.should be_empty

        # Deeply nested non-empty batch
        tags_arr = ListArray.from_utf8_lists([["k1", "k2"], nil], pool: pool)
        inner_vals = ListArray.from_int64_lists([[1_i64, 2_i64], [3_i64], [] of Int64], pool: pool)
        outer_builder = ListArrayBuilder.new(2, pool: pool)
        outer_builder.append_list(2) # [[1, 2], [3]]
        outer_builder.append_list(1) # [[]]
        matrix_arr = outer_builder.finish(inner_vals, nested_list_dt)
        nested_struct = StructArray.new(["tags", "matrix"], [tags_arr.as(ColumnArray), matrix_arr.as(ColumnArray)], 2, nil, struct_dt)

        batch = RecordBatch.new(schema, [
          Int64Array.from_nullable([100_i64, nil], pool: pool, data_type: DataType.timestamp(TimeUnit::Second)).as(ColumnArray),
          Int64Array.from_nullable([nil, 200_i64], pool: pool, data_type: DataType.timestamp(TimeUnit::Millisecond, "America/Toronto")).as(ColumnArray),
          Int64Array.from_nullable([300_i64, 400_i64], pool: pool, data_type: DataType.timestamp(TimeUnit::Microsecond)).as(ColumnArray),
          Int64Array.from_nullable([500_i64, nil], pool: pool, data_type: DataType.timestamp(TimeUnit::Nanosecond, "UTC")).as(ColumnArray),
          Int64Array.from_nullable([600_i64, 700_i64], pool: pool, data_type: DataType.duration(TimeUnit::Microsecond)).as(ColumnArray),
          Int64Array.from_nullable([nil, 800_i64], pool: pool, data_type: DataType.duration(TimeUnit::Nanosecond)).as(ColumnArray),
          nested_struct.as(ColumnArray),
        ])

        begin
          bytes = ArrowIpc.encode_stream(schema, [batch], pool)
          d_schema, d_batches = ArrowIpc.decode_stream(bytes, pool)
          begin
            d_schema.should eq(schema)
            d_batches.size.should eq(1)
            d = d_batches[0]
            d[0].as(Int64Array).to_a.should eq([100_i64, nil])
            d[1].as(Int64Array).to_a.should eq([nil, 200_i64])
            d[2].as(Int64Array).to_a.should eq([300_i64, 400_i64])
            d[3].as(Int64Array).to_a.should eq([500_i64, nil])
            d[4].as(Int64Array).to_a.should eq([600_i64, 700_i64])
            d[5].as(Int64Array).to_a.should eq([nil, 800_i64])

            ds = d[6].as(StructArray)
            d_tags = ds.child("tags").as(ListArray)
            d_tags.null?(1).should be_true
            t0 = d_tags.list_slice(0)
            begin
              t0.as(Utf8ViewArray).to_a.should eq(["k1", "k2"])
            ensure
              t0.release
            end

            d_mat = ds.child("matrix").as(ListArray)
            m0 = d_mat.list_slice(0).as(ListArray)
            begin
              m0.length.should eq(2)
              m0_0 = m0.list_slice(0)
              m0_1 = m0.list_slice(1)
              begin
                m0_0.as(Int64Array).to_a.should eq([1_i64, 2_i64])
                m0_1.as(Int64Array).to_a.should eq([3_i64])
              ensure
                m0_0.release
                m0_1.release
              end
            ensure
              m0.release
            end
          ensure
            d_batches.each(&.release)
          end
        ensure
          batch.release
        end
      end
    end
  end

  describe "Arrow IPC File (Feather v2) format" do
    it "writes valid ARROW1 header & trailer, Footer Block offsets, and supports random-access batch reads" do
      with_checked_pool do |pool|
        schema = Schema.new([
          Field.new("k", DataType.int32, nullable: false),
          Field.new("v", DataType.utf8_view, nullable: true),
        ])

        batches = [
          RecordBatch.new(schema, [
            Int32Array.from_values([1, 2], pool: pool).as(ColumnArray),
            Utf8ViewArray.from_nullable(["one", "two"], pool: pool).as(ColumnArray),
          ]),
          RecordBatch.new(schema, [
            Int32Array.from_values([3, 4, 5], pool: pool).as(ColumnArray),
            Utf8ViewArray.from_nullable([nil, "four-is-a-longer-string", "five"], pool: pool).as(ColumnArray),
          ]),
          RecordBatch.new(schema, [
            Int32Array.from_values([6], pool: pool).as(ColumnArray),
            Utf8ViewArray.from_nullable(["six"], pool: pool).as(ColumnArray),
          ]),
        ]

        begin
          io = IO::Memory.new
          ArrowIpc::FileWriter.write_file(io, schema, batches, pool)
          file_bytes = io.to_slice

          # Verify exact header "ARROW1\0\0" (8 bytes) and trailing "ARROW1" (6 bytes)
          file_bytes[0, 8].should eq(ArrowIpc::FILE_HEADER_MAGIC)
          file_bytes[file_bytes.size - 6, 6].should eq(ArrowIpc::FILE_MAGIC)

          # Verify footer length + parsed Footer & Block metadata
          footer_len = IO::ByteFormat::LittleEndian.decode(Int32, file_bytes[file_bytes.size - 10, 4])
          footer_len.should be > 0

          read_io = IO::Memory.new(file_bytes, writable: false)
          footer = ArrowIpc::FileReader.read_footer(read_io)
          footer.version.should eq(ArrowIpc::METADATA_VERSION_V5)
          footer.schema.should eq(schema)
          footer.record_batches.size.should eq(3)

          footer.record_batches.each_with_index do |blk, idx|
            (blk.offset % 8).should eq(0_i64)
            (blk.metadata_length % 8).should eq(0)
            (blk.body_length % 8).should eq(0_i64)
            # Each Block.offset must point directly to a 0xFFFFFFFF continuation marker
            IO::ByteFormat::LittleEndian.decode(UInt32, file_bytes[blk.offset.to_i32, 4]).should eq(0xFFFFFFFF_u32)
            if idx > 0
              prev = footer.record_batches[idx - 1]
              blk.offset.should eq(prev.offset + prev.metadata_length.to_i64 + prev.body_length)
            end
          end

          # Random-access reads out of order: batch 2, then batch 0, then batch 1
          reader = ArrowIpc::FileReader.new(IO::Memory.new(file_bytes, writable: false))
          reader.num_record_batches.should eq(3)

          r2 = reader.read_batch(2, pool)
          r0 = reader.read_batch(0, pool)
          r1 = reader.read_batch(1, pool)
          begin
            r2[0].as(Int32Array).to_a.should eq([6])
            r2[1].as(Utf8ViewArray).to_a.should eq(["six"])

            r0[0].as(Int32Array).to_a.should eq([1, 2])
            r0[1].as(Utf8ViewArray).to_a.should eq(["one", "two"])

            r1[0].as(Int32Array).to_a.should eq([3, 4, 5])
            r1[1].as(Utf8ViewArray).to_a.should eq([nil, "four-is-a-longer-string", "five"])
          ensure
            r2.release
            r0.release
            r1.release
          end

          # Full FileReader.read_file round-trip
          dec_schema, dec_batches = ArrowIpc::FileReader.read_file(IO::Memory.new(file_bytes, writable: false), pool)
          begin
            dec_schema.should eq(schema)
            dec_batches.size.should eq(3)
            dec_batches.sum(&.row_count).should eq(6)
          ensure
            dec_batches.each(&.release)
          end
        ensure
          batches.each(&.release)
        end
      end
    end

    it "handles 0-batch files and rejects corrupted magic bytes without leaking" do
      with_checked_pool do |pool|
        schema = Schema.new([Field.new("x", DataType.int64, nullable: false)])
        io = IO::Memory.new
        ArrowIpc::FileWriter.write_file(io, schema, [] of RecordBatch, pool)
        bytes = io.to_slice

        dec_schema, dec_batches = ArrowIpc::FileReader.read_file(IO::Memory.new(bytes, writable: false), pool)
        dec_schema.should eq(schema)
        dec_batches.should be_empty

        expect_raises(Querious::Error, /header magic/) do
          ArrowIpc::FileReader.read_footer(IO::Memory.new("NOTARROW12345678901234".to_slice, writable: false))
        end

        corrupt_tail = bytes.dup
        corrupt_tail[corrupt_tail.size - 1] = 'X'.ord.to_u8
        expect_raises(Querious::Error, /trailing magic/) do
          ArrowIpc::FileReader.read_footer(IO::Memory.new(corrupt_tail, writable: false))
        end
      end
    end
  end

  describe "Session integration & SQL pushdown" do
    it "supports write_arrow_ipc, register_arrow_ipc (file & stream), SQL projection, filter, and limit" do
      with_checked_pool do |pool|
        env = RuntimeEnv.new(memory_pool: pool)
        session = Session.new(runtime_env: env)

        schema = Schema.new([
          Field.new("id", DataType.int64, nullable: false),
          Field.new("region", DataType.utf8_view, nullable: false),
          Field.new("amount", DataType.float64, nullable: true),
          Field.new("active", DataType.boolean, nullable: false),
        ])

        b1 = RecordBatch.new(schema, [
          Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool).as(ColumnArray),
          Utf8ViewArray.from_values(["us-east", "eu-west", "us-east"], pool: pool).as(ColumnArray),
          Float64Array.from_nullable([10.5, nil, 42.0], pool: pool).as(ColumnArray),
          BooleanArray.from_values([true, false, true], pool: pool).as(ColumnArray),
        ])
        b2 = RecordBatch.new(schema, [
          Int64Array.from_values([4_i64, 5_i64], pool: pool).as(ColumnArray),
          Utf8ViewArray.from_values(["ap-south-region-long", "us-east"], pool: pool).as(ColumnArray),
          Float64Array.from_nullable([99.5, 25.0], pool: pool).as(ColumnArray),
          BooleanArray.from_values([true, true], pool: pool).as(ColumnArray),
        ])

        begin
          session.register_batches("src", schema, [b1, b2])

          # Write Arrow IPC File format (.arrow)
          rows_file = session.write_arrow_ipc(session.table("src"), "mem://sales.arrow", file_format: true)
          rows_file.should eq(5_i64)

          # Write Arrow IPC Stream format (.arrows)
          rows_stream = session.write_arrow_ipc(session.table("src"), "mem://sales.arrows", file_format: false)
          rows_stream.should eq(5_i64)

          tbl_file = session.register_arrow_ipc("sales_file", "mem://sales.arrow")
          tbl_file.file_format?.should be_true

          tbl_stream = session.register_arrow_ipc("sales_stream", "mem://sales.arrows")
          tbl_stream.file_format?.should be_false

          # Verify projection & limit pushdown in physical plan
          plan_proj = session.sql("SELECT id, amount FROM sales_file LIMIT 2")
          phys_proj = session.create_physical_plan(plan_proj)
          explain_str = phys_proj.explain
          explain_str.should contain("ArrowIpcScanExec(file)")
          explain_str.should contain("projection=[id, amount]")
          explain_str.should contain("fetch=2")

          # Execute SQL with projection + filter on both file & stream tables
          ["sales_file", "sales_stream"].each do |tbl_name|
            res = session.collect(
              session.sql("SELECT id, region, amount FROM #{tbl_name} WHERE region = 'us-east' AND amount > 20.0 ORDER BY id")
            )
            begin
              ids = [] of Int64?
              regions = [] of String?
              amounts = [] of Float64?
              res.each do |rb|
                dense = rb.filtered? ? Kernels.compact(rb, pool) : rb.retain
                begin
                  ids.concat(dense[0].as(Int64Array).to_a)
                  regions.concat(dense[1].as(Utf8ViewArray).to_a)
                  amounts.concat(dense[2].as(Float64Array).to_a)
                ensure
                  dense.release
                end
              end
              ids.should eq([3_i64, 5_i64])
              regions.should eq(["us-east", "us-east"])
              amounts.should eq([42.0, 25.0])
            ensure
              res.each(&.release)
            end
          end

          # Execute LIMIT query (tests fetch pushdown & leak-free early stop across batches)
          limited = session.collect(session.sql("SELECT id, amount FROM sales_file LIMIT 2"))
          begin
            total_rows = limited.sum(&.row_count)
            total_rows.should eq(2)
            limited[0].schema.column_names.should eq(["id", "amount"])
          ensure
            limited.each(&.release)
          end
        ensure
          b1.release
          b2.release
        end
      end
    end
  end

  describe "Arrow Flight split-message helpers & extended types" do
    it "encodes encapsulated IPC v5 Schema, raw Flatbuffer Schema, and decodes v5/v4/raw" do
      schema = Schema.new([
        Field.new("trace_id", DataType.utf8_view, nullable: false),
        Field.new("start_time", DataType.timestamp(TimeUnit::Nanosecond, nil), nullable: false),
        Field.new("utc_time", DataType.timestamp(TimeUnit::Nanosecond, "UTC"), nullable: true),
        Field.new("duration_ns", DataType.duration(TimeUnit::Nanosecond), nullable: false),
        Field.new("raw_bin", DataType.binary_view, nullable: true),
        Field.new("amount", DataType.decimal128(18, 4), nullable: true),
        Field.new("attrs", DataType.map(DataType.utf8_view, DataType.utf8_view), nullable: true),
        Field.new("empty_col", DataType.null, nullable: true),
        Field.new("buckets", DataType.list(DataType.uint64, "item"), nullable: true),
      ])

      # 1. Encapsulated IPC v5 Schema (FlightInfo.schema / ActionCreatePreparedStatementResult)
      enc_v5 = ArrowIpc.encode_schema_message(schema)
      IO::ByteFormat::LittleEndian.decode(UInt32, enc_v5[0, 4]).should eq(0xFFFFFFFF_u32)
      padded_len = IO::ByteFormat::LittleEndian.decode(Int32, enc_v5[4, 4])
      (padded_len % 8).should eq(0)
      enc_v5.size.should eq(8 + padded_len)
      ArrowIpc.decode_schema_message(enc_v5).should eq(schema)

      # 2. Raw Flatbuffer Message(Schema) (FlightData.data_header)
      raw_fb = ArrowIpc.encode_schema_flatbuffer(schema)
      IO::ByteFormat::LittleEndian.decode(UInt32, raw_fb[0, 4]).should_not eq(0xFFFFFFFF_u32)
      ArrowIpc.message_header_type(raw_fb).should eq(ArrowIpc::MESSAGE_HEADER_SCHEMA)
      ArrowIpc.decode_schema_message(raw_fb).should eq(schema)

      # 3. Legacy IPC v4 length-prefixed Message(Schema)
      v4 = Bytes.new(4 + raw_fb.size)
      IO::ByteFormat::LittleEndian.encode(raw_fb.size.to_i32, v4[0, 4])
      raw_fb.copy_to(v4[4, raw_fb.size])
      ArrowIpc.decode_schema_message(v4).should eq(schema)
    end

    it "round-trips encode_record_batch_parts / decode_record_batch_parts across Null, BinaryView, Decimal128, Map, Dictionary, and 0-row batches" do
      with_checked_pool do |pool|
        map_dt = DataType.map(DataType.utf8_view, DataType.int64, keys_sorted: true)
        dec_dt = DataType.decimal128(18, 2)
        schema = Schema.new([
          Field.new("n", DataType.null, nullable: true),
          Field.new("b", DataType.binary_view, nullable: true),
          Field.new("d", dec_dt, nullable: true),
          Field.new("m", map_dt, nullable: true),
          Field.new("s", DataType.utf8_view, nullable: true),
          Field.new("ts", DataType.timestamp(TimeUnit::Nanosecond, nil), nullable: false),
        ])

        # Build BinaryView with real binary (non-UTF8) bytes + null
        bv_builder = Utf8ViewArrayBuilder.new(2, pool: pool)
        bv_builder.append_bytes(Bytes[0xFF_u8, 0x00_u8, 0xFE_u8, 0x42_u8])
        bv_builder.append_null
        bv_utf8 = bv_builder.finish
        bin_col = SchemaEvolution::BinaryViewNullArray.new(
          bv_utf8.views.retain,
          bv_utf8.data_buffers.map(&.retain),
          bv_utf8.length,
          bv_utf8.validity.try(&.retain),
        )
        bv_utf8.release

        # Build Decimal128 column with 2 rows (1 non-null, 1 null)
        dec_buf = AlignedBuffer.allocate(32, pool: pool, zero: true)
        IO::ByteFormat::LittleEndian.encode(12345_i64, Bytes.new(dec_buf.data_ptr, 8))
        dec_valid = ValidityBitmap.from_bools([true, false], pool: pool)
        dec_col = SchemaEvolution::Decimal128NullArray.new(dec_buf, 2, dec_valid, dec_dt)

        # Build Map<Utf8View, Int64> column: [{"a" => 10, "b" => 20}, nil]
        map_offsets = AlignedBuffer.allocate(12, pool: pool, zero: true)
        map_offsets.as_ptr(Int32)[0] = 0
        map_offsets.as_ptr(Int32)[1] = 2
        map_offsets.as_ptr(Int32)[2] = 2
        m_keys = Utf8ViewArray.from_values(["a", "b"], pool: pool)
        m_vals = Int64Array.from_nullable([10_i64, 20_i64], pool: pool)
        m_entries = StructArray.new(["key", "value"], [m_keys.as(ColumnArray), m_vals.as(ColumnArray)], 2, nil)
        map_valid = ValidityBitmap.from_bools([true, false], pool: pool)
        map_col = ListArray.new(map_offsets, m_entries, 2, map_valid, 0, map_dt)

        batch = RecordBatch.new(schema, [
          SchemaEvolution::NullColumnArray.new(2).as(ColumnArray),
          bin_col.as(ColumnArray),
          dec_col.as(ColumnArray),
          map_col.as(ColumnArray),
          Utf8ViewArray.from_nullable(["only-one-utf8", nil], pool: pool).as(ColumnArray),
          Int64Array.from_values([1_700_000_000_000_000_000_i64, 1_700_000_000_000_000_001_i64], pool: pool, data_type: DataType.timestamp(TimeUnit::Nanosecond, nil)).as(ColumnArray),
        ])

        begin
          header_fb, body = ArrowIpc.encode_record_batch_parts(batch, pool)

          # Verify FlightData.data_header is a raw Flatbuffer Message(RecordBatch)
          IO::ByteFormat::LittleEndian.decode(UInt32, header_fb[0, 4]).should_not eq(0xFFFFFFFF_u32)
          ArrowIpc.message_header_type(header_fb).should eq(ArrowIpc::MESSAGE_HEADER_RECORD_BATCH)
          msg_tbl = ArrowIpc::FlatBuffers::Table.root(header_fb)
          msg_tbl.get_i16(0).should eq(ArrowIpc::METADATA_VERSION_V5)
          msg_tbl.get_i64(3).should eq(body.size.to_i64)
          (body.size % 8).should eq(0)

          decoded = ArrowIpc.decode_record_batch_parts(header_fb, body, schema, pool)
          begin
            decoded.row_count.should eq(2)
            decoded[0].data_type.should eq(DataType.null)
            decoded[0].null_count.should eq(2)

            dec_bin = decoded[1].as(SchemaEvolution::BinaryViewNullArray)
            dec_bin.data_type.should eq(DataType.binary_view)
            dec_bin.raw_bytes(0).should eq(Bytes[0xFF_u8, 0x00_u8, 0xFE_u8, 0x42_u8])
            dec_bin.null?(1).should be_true

            dec_d = decoded[2].as(SchemaEvolution::Decimal128NullArray)
            dec_d.data_type.should eq(dec_dt)
            IO::ByteFormat::LittleEndian.decode(Int64, Bytes.new(dec_d.values.data_ptr, 8)).should eq(12345_i64)
            dec_d.null?(1).should be_true

            dec_m = decoded[3].as(ListArray)
            dec_m.data_type.should eq(map_dt)
            dec_m.value_range(0).should eq({0, 2})
            dec_m.null?(1).should be_true
            dec_entries = dec_m.values.as(StructArray)
            dec_entries.children[0].as(Utf8ViewArray).to_a.should eq(["a", "b"])
            dec_entries.children[1].as(Int64Array).to_a.should eq([10_i64, 20_i64])

            decoded[4].as(Utf8ViewArray).to_a.should eq(["only-one-utf8", nil])
            decoded[5].as(Int64Array).to_a.should eq([1_700_000_000_000_000_000_i64, 1_700_000_000_000_000_001_i64])
          ensure
            decoded.release
          end

          # Verify DictionaryArray round-trip (unpacked cleanly to Utf8 on the wire)
          dict_src = Utf8ViewArray.from_nullable(["svc-a", "svc-b", nil, "svc-a"], pool: pool)
          dict_col = DictionaryArray.encode(dict_src, pool)
          dict_src.release
          dict_schema = Schema.new([Field.new("svc", dict_col.data_type, nullable: true)])
          dict_batch = RecordBatch.new(dict_schema, [dict_col.as(ColumnArray)])
          begin
            wire_schema = ArrowIpc.decode_schema_message(ArrowIpc.encode_schema_flatbuffer(dict_schema))
            wire_schema[0].data_type.should eq(DataType.utf8_view)
            dh, db = ArrowIpc.encode_record_batch_parts(dict_batch, pool)
            dec_utf8_batch = ArrowIpc.decode_record_batch_parts(dh, db, wire_schema, pool)
            begin
              dec_utf8_batch[0].as(Utf8ViewArray).to_a.should eq(["svc-a", "svc-b", nil, "svc-a"])
            ensure
              dec_utf8_batch.release
            end
          ensure
            dict_batch.release
          end

          # Verify 0-row batch with empty body round-trips cleanly
          empty_schema = Schema.new([Field.new("v", DataType.int64, nullable: false)])
          empty_batch = RecordBatch.new(empty_schema, [Int64Array.from_values([] of Int64, pool: pool).as(ColumnArray)])
          begin
            eh, eb = ArrowIpc.encode_record_batch_parts(empty_batch, pool)
            eb.should be_empty
            dec_empty = ArrowIpc.decode_record_batch_parts(eh, eb, empty_schema, pool)
            begin
              dec_empty.row_count.should eq(0)
            ensure
              dec_empty.release
            end
          ensure
            empty_batch.release
          end
        ensure
          batch.release
        end
      end
    end
  end

  describe "Utf8View and BinaryView fast-path edge cases" do
    it "round-trips empty, all-null, inline (0..12B), outline (13B..4KiB), and multibyte UTF-8 with zero leaks" do
      with_checked_pool do |pool|
        # 1. Empty 0-row Utf8View & BinaryView batch
        schema = Schema.new([
          Field.new("s", DataType.utf8_view, nullable: true),
          Field.new("b", DataType.binary_view, nullable: true),
        ])
        empty_batch = RecordBatch.new(schema, [
          Utf8ViewArray.from_values([] of String, pool: pool).as(ColumnArray),
          BinaryViewArray.from_values([] of Bytes, pool: pool).as(ColumnArray),
        ])
        begin
          bytes = ArrowIpc.encode_stream(schema, [empty_batch], pool)
          _, dec = ArrowIpc.decode_stream(bytes, pool)
          begin
            dec.size.should eq(1)
            dec[0].row_count.should eq(0)
            dec[0][0].as(Utf8ViewArray).to_a.should eq([] of String?)
            dec[0][1].as(BinaryViewArray).to_a.should eq([] of Bytes?)
          ensure
            dec.each(&.release)
          end
        ensure
          empty_batch.release
        end

        # 2. All-null Utf8View & BinaryView (17 rows — non-byte-aligned bitmap)
        all_null_s = Array(String?).new(17, nil)
        all_null_b = Array(Bytes?).new(17, nil)
        null_batch = RecordBatch.new(schema, [
          Utf8ViewArray.from_nullable(all_null_s, pool: pool).as(ColumnArray),
          BinaryViewArray.from_nullable(all_null_b, pool: pool).as(ColumnArray),
        ])
        begin
          bytes = ArrowIpc.encode_stream(schema, [null_batch], pool)
          _, dec = ArrowIpc.decode_stream(bytes, pool)
          begin
            dec[0].row_count.should eq(17)
            dec[0][0].as(Utf8ViewArray).null_count.should eq(17)
            dec[0][0].as(Utf8ViewArray).to_a.should eq(all_null_s)
            dec[0][0].as(Utf8ViewArray).data_buffers.should be_empty
            dec[0][1].as(BinaryViewArray).null_count.should eq(17)
            dec[0][1].as(BinaryViewArray).to_a.should eq(all_null_b)
            dec[0][1].as(BinaryViewArray).data_buffers.should be_empty
          ensure
            dec.each(&.release)
          end
        ensure
          null_batch.release
        end

        # 3. Exhaustive length sweep (0..12 inline, 13..15, 16..32, >32 outline, multibyte UTF-8, raw binary)
        lengths = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 24, 31, 32, 33, 64, 128, 4096]
        str_vals = lengths.map_with_index do |len, idx|
          String.build(len) do |io|
            len.times { |j| io << ('a'.ord + ((idx + j) % 26)).chr }
          end
        end
        # Add multibyte UTF-8 strings spanning inline (<=12B) and outline (>12B)
        str_vals << "é"           # 2 bytes
        str_vals << "日本語"         # 9 bytes (inline)
        str_vals << "🚀🔥✨"         # 11 bytes (inline: 4+4+3)
        str_vals << "🚀🔥🚀"         # 12 bytes (exact inline boundary!)
        str_vals << "🚀🔥🚀!"        # 13 bytes (first outline!)
        str_vals << "こんにちは世界🎉テスト" # > 12 bytes (outline)

        bin_vals = str_vals.map_with_index do |s, idx|
          Bytes.new(s.bytesize) { |j| ((idx * 31 + j * 17 + 0x80) & 0xFF).to_u8 }
        end
        # Ensure NUL bytes and high bytes exist inside inline & outline binary values
        bin_vals[4] = Bytes[0x00_u8, 0xFF_u8, 0x00_u8, 0xFE_u8]
        bin_vals[12] = Bytes[0x00_u8, 0x01_u8, 0x02_u8, 0x03_u8, 0x04_u8, 0x05_u8, 0x06_u8, 0x07_u8, 0x08_u8, 0x09_u8, 0xFE_u8, 0xFF_u8]

        # Test both non-null and mixed-null variants
        sweep_non_null = RecordBatch.new(schema, [
          Utf8ViewArray.from_values(str_vals, pool: pool).as(ColumnArray),
          BinaryViewArray.from_values(bin_vals, pool: pool).as(ColumnArray),
        ])
        mixed_s = Array(String?).new(str_vals.size * 2) { |i| i.even? ? str_vals[i // 2] : nil }
        mixed_b = Array(Bytes?).new(bin_vals.size * 2) { |i| i.odd? ? bin_vals[i // 2] : nil }
        sweep_nullable = RecordBatch.new(schema, [
          Utf8ViewArray.from_nullable(mixed_s, pool: pool).as(ColumnArray),
          BinaryViewArray.from_nullable(mixed_b, pool: pool).as(ColumnArray),
        ])

        begin
          bytes = ArrowIpc.encode_stream(schema, [sweep_non_null, sweep_nullable], pool)
          _, dec = ArrowIpc.decode_stream(bytes, pool)
          begin
            dec.size.should eq(2)
            dec[0][0].as(Utf8ViewArray).to_a.should eq(str_vals.map(&.as(String?)))
            dec[0][1].as(BinaryViewArray).to_a.should eq(bin_vals.map(&.as(Bytes?)))
            dec[1][0].as(Utf8ViewArray).to_a.should eq(mixed_s)
            dec[1][1].as(BinaryViewArray).to_a.should eq(mixed_b)
          ensure
            dec.each(&.release)
          end
        ensure
          sweep_non_null.release
          sweep_nullable.release
        end

        # 4. Inline-only column decodes with zero data_buffers (zero bulk data copy!)
        inline_only_s = ["", "a", "ab", "1234", "exactly12chr", "short"]
        inline_only_b = inline_only_s.map(&.to_slice)
        inline_batch = RecordBatch.new(schema, [
          Utf8ViewArray.from_values(inline_only_s, pool: pool).as(ColumnArray),
          BinaryViewArray.from_values(inline_only_b, pool: pool).as(ColumnArray),
        ])
        begin
          hdr, body = ArrowIpc.encode_record_batch_parts(inline_batch, pool)
          dec = ArrowIpc.decode_record_batch_parts(hdr, body, schema, pool)
          begin
            dec_s = dec[0].as(Utf8ViewArray)
            dec_b = dec[1].as(BinaryViewArray)
            dec_s.data_buffers.should be_empty
            dec_b.data_buffers.should be_empty
            dec_s.to_a.should eq(inline_only_s.map(&.as(String?)))
            dec_b.to_a.should eq(inline_only_b.map(&.as(Bytes?)))
          ensure
            dec.release
          end
        ensure
          inline_batch.release
        end
      end
    end

    it "round-trips sliced Utf8ViewArray and BinaryViewArray batches at byte-aligned and odd bit offsets" do
      with_checked_pool do |pool|
        schema = Schema.new([
          Field.new("s_nn", DataType.utf8_view, nullable: false),
          Field.new("s_null", DataType.utf8_view, nullable: true),
          Field.new("b_null", DataType.binary_view, nullable: true),
        ])

        n = 40
        s_nn = Array(String).new(n) { |i| i % 2 == 0 ? "inl-#{i}" : "outline-string-value-number-#{i}" }
        s_null = Array(String?).new(n) do |i|
          if i % 4 == 0
            nil
          elsif i % 3 == 0
            "x#{i}"
          else
            "nullable-outline-payload-#{i}-end"
          end
        end
        b_null = Array(Bytes?).new(n) do |i|
          if i % 5 == 0
            nil
          elsif i % 2 == 0
            Bytes[0xDE_u8, 0xAD_u8, i.to_u8]
          else
            Bytes.new(20) { |j| ((i + j) & 0xFF).to_u8 }
          end
        end

        full = RecordBatch.new(schema, [
          Utf8ViewArray.from_values(s_nn, pool: pool).as(ColumnArray),
          Utf8ViewArray.from_nullable(s_null, pool: pool).as(ColumnArray),
          BinaryViewArray.from_nullable(b_null, pool: pool).as(ColumnArray),
        ])

        begin
          # Slice at odd bit offset (3), byte-aligned offset (8), and cross-byte odd offset (13)
          [{3, 19}, {8, 16}, {13, 21}].each do |offset, len|
            sliced = full.slice(offset, len)
            begin
              bytes = ArrowIpc.encode_stream(schema, [sliced], pool)
              _, dec = ArrowIpc.decode_stream(bytes, pool)
              begin
                dec.size.should eq(1)
                d = dec[0]
                d.row_count.should eq(len)
                d[0].as(Utf8ViewArray).to_a.should eq(s_nn[offset, len].map(&.as(String?)))
                d[1].as(Utf8ViewArray).to_a.should eq(s_null[offset, len])
                d[2].as(BinaryViewArray).to_a.should eq(b_null[offset, len])
              ensure
                dec.each(&.release)
              end
            ensure
              sliced.release
            end
          end
        ensure
          full.release
        end
      end
    end

    it "round-trips large 10k-row batches with multi-block outline strings and wide schemas without leaks" do
      with_checked_pool do |pool|
        # 1. 10k-row batch spanning multiple 64 KiB Utf8View data_buffers
        schema = Schema.new([
          Field.new("id", DataType.int64, nullable: false),
          Field.new("svc", DataType.utf8_view, nullable: false),
          Field.new("span", DataType.utf8_view, nullable: true),
          Field.new("trace_id", DataType.utf8_view, nullable: false),
          Field.new("payload", DataType.binary_view, nullable: true),
        ])

        n = 10_000
        ids = Array(Int64).new(n, &.to_i64)
        svcs = Array(String).new(n) { |i| "svc-#{i % 100}" } # all inline <= 12B
        spans = Array(String?).new(n) do |i|
          if i % 11 == 0
            nil
          elsif i % 3 == 0
            "GET /ok"
          else
            "POST /api/v1/checkout/orders/#{i}"
          end
        end
        traces = Array(String).new(n) { |i| sprintf("%032x", i) } # 320 KiB -> 5x 64 KiB blocks
        payloads = Array(Bytes?).new(n) do |i|
          if i % 9 == 0
            nil
          elsif i % 2 == 0
            Bytes[i.to_u8!, (i >> 8).to_u8!, 0x00_u8, 0xFF_u8]
          else
            Bytes.new(24) { |j| ((i + j) & 0xFF).to_u8 }
          end
        end

        batch = RecordBatch.new(schema, [
          Int64Array.from_values(ids, pool: pool).as(ColumnArray),
          Utf8ViewArray.from_values(svcs, pool: pool).as(ColumnArray),
          Utf8ViewArray.from_nullable(spans, pool: pool).as(ColumnArray),
          Utf8ViewArray.from_values(traces, pool: pool).as(ColumnArray),
          BinaryViewArray.from_nullable(payloads, pool: pool).as(ColumnArray),
        ])

        begin
          # Stream round-trip
          stream_bytes = ArrowIpc.encode_stream(schema, [batch], pool)
          _, dec_stream = ArrowIpc.decode_stream(stream_bytes, pool)
          begin
            d = dec_stream[0]
            d.row_count.should eq(n)
            d[0].as(Int64Array).to_a.should eq(ids.map(&.as(Int64?)))
            d[1].as(Utf8ViewArray).data_buffers.should be_empty
            d[1].as(Utf8ViewArray).to_a.should eq(svcs.map(&.as(String?)))
            d[2].as(Utf8ViewArray).to_a.should eq(spans)
            d[3].as(Utf8ViewArray).data_buffers.size.should eq(1)
            d[3].as(Utf8ViewArray).to_a.should eq(traces.map(&.as(String?)))
            d[4].as(BinaryViewArray).to_a.should eq(payloads)
          ensure
            dec_stream.each(&.release)
          end

          # Split-parts (Flight) round-trip
          hdr, body = ArrowIpc.encode_record_batch_parts(batch, pool)
          dec_parts = ArrowIpc.decode_record_batch_parts(hdr, body, schema, pool)
          begin
            dec_parts.row_count.should eq(n)
            dec_parts[2].as(Utf8ViewArray).to_a.should eq(spans)
            dec_parts[3].as(Utf8ViewArray).to_a.should eq(traces.map(&.as(String?)))
            dec_parts[4].as(BinaryViewArray).to_a.should eq(payloads)
          ensure
            dec_parts.release
          end
        ensure
          batch.release
        end

        # 2. Wide schema (60 string columns -> RecordBatch Flatbuffer > 2048B stack buffer fallback)
        wide_fields = Array(Field).new(60) { |c| Field.new("c#{c}", DataType.utf8_view, nullable: true) }
        wide_schema = Schema.new(wide_fields)
        wide_cols = Array(ColumnArray).new(60) do |c|
          Utf8ViewArray.from_nullable(["short-#{c}", nil, "longer-column-value-#{c}-payload"], pool: pool).as(ColumnArray)
        end
        wide_batch = RecordBatch.new(wide_schema, wide_cols)
        begin
          wide_bytes = ArrowIpc.encode_stream(wide_schema, [wide_batch], pool)
          dec_ws, dec_wb = ArrowIpc.decode_stream(wide_bytes, pool)
          begin
            dec_ws.size.should eq(60)
            dec_wb.size.should eq(1)
            dec_wb[0].row_count.should eq(3)
            dec_wb[0][0].as(Utf8ViewArray).to_a.should eq(["short-0", nil, "longer-column-value-0-payload"])
            dec_wb[0][59].as(Utf8ViewArray).to_a.should eq(["short-59", nil, "longer-column-value-59-payload"])
          ensure
            dec_wb.each(&.release)
          end
        ensure
          wide_batch.release
        end
      end
    end

    it "decodes LargeUtf8 (64-bit offsets) and rejects corrupt offsets without leaking pool memory" do
      with_checked_pool do |pool|
        schema = Schema.new([Field.new("s", DataType.utf8_view, nullable: true)])
        # Build a valid Arrow RecordBatch message with 64-bit LargeUtf8 offsets: ["hi", nil, "long-large-utf8-string!"]
        s0 = "hi"
        s2 = "long-large-utf8-string!"
        data_bytes = (s0 + s2).to_slice
        val_bytes = Bytes[0b0000_0101_u8] # row 0 valid, row 1 null, row 2 valid
        off_bytes = Bytes.new(4 * 8, 0_u8)
        IO::ByteFormat::LittleEndian.encode(0_i64, off_bytes[0, 8])
        IO::ByteFormat::LittleEndian.encode(s0.bytesize.to_i64, off_bytes[8, 8])
        IO::ByteFormat::LittleEndian.encode(s0.bytesize.to_i64, off_bytes[16, 8])
        IO::ByteFormat::LittleEndian.encode((s0.bytesize + s2.bytesize).to_i64, off_bytes[24, 8])

        val_off = 0_i64
        off_off = ArrowIpc.align8(val_bytes.size.to_i64)
        data_off = off_off + ArrowIpc.align8(off_bytes.size.to_i64)
        body_len = data_off + ArrowIpc.align8(data_bytes.size.to_i64)

        body = Bytes.new(body_len.to_i32, 0_u8)
        val_bytes.copy_to(body[val_off.to_i32, val_bytes.size])
        off_bytes.copy_to(body[off_off.to_i32, off_bytes.size])
        data_bytes.copy_to(body[data_off.to_i32, data_bytes.size])

        nodes = [ArrowIpc::FieldNode.new(3_i64, 1_i64)]
        buffers = [
          ArrowIpc::BufferMeta.new(val_off, val_bytes.size.to_i64),
          ArrowIpc::BufferMeta.new(off_off, off_bytes.size.to_i64),
          ArrowIpc::BufferMeta.new(data_off, data_bytes.size.to_i64),
        ]
        hdr = ArrowIpc::MetadataCodec.encode_record_batch_message(3_i64, nodes, buffers, body_len)

        dec = ArrowIpc.decode_record_batch_parts(hdr, body, schema, pool)
        begin
          dec[0].as(Utf8ViewArray).to_a.should eq(["hi", nil, "long-large-utf8-string!"])
        ensure
          dec.release
        end

        # Corrupt offset exceeding data_bytes.size must raise cleanly with 0 leaked bytes
        bad_body = body.dup
        IO::ByteFormat::LittleEndian.encode(9999_i64, bad_body[off_off.to_i32 + 24, 8])
        expect_raises(Querious::Error, /out of bounds/) do
          ArrowIpc.decode_record_batch_parts(hdr, bad_body, schema, pool)
        end
      end
    end
  end
end
