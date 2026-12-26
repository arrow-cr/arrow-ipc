require "./spec_helper"
require "./support/gold_fixtures"

private alias IPC = Arrow::IPC
private alias T = Arrow::DataType

private def with_pool(& : Arrow::MemoryPool ->) : Nil
  pool = Arrow::MemoryPool.new
  yield pool
  pool.trim_cache
  pool.used_bytes.should eq(0)
end

private def read_file(bytes : Bytes, pool : Arrow::MemoryPool) : Array(Arrow::RecordBatch)
  IPC::FileReader.read_file(IO::Memory.new(bytes), pool)[1]
end

# A stream of one batch without columns, whose schema and batch have the given versions.
private def empty_stream(schema_version : Int16, batch_version : Int16) : Bytes
  io = IO::Memory.new
  { {IPC::MESSAGE_HEADER_SCHEMA, schema_version}, {IPC::MESSAGE_HEADER_RECORD_BATCH, batch_version} }.each do |header, version|
    fb = FlatBuffers::Builder.new(256)
    vector = fb.create_offset_vector([] of UInt32)
    fb.start_object(4)
    fb.add_uoffset(1, vector)
    table = fb.end_object
    fb.start_object(5)
    fb.add_i16(0, version, 0_i16)
    fb.add_u8(1, header, 0_u8)
    fb.add_uoffset(2, table)
    message = fb.finish(fb.end_object)
    padding = -(message.size) % 8
    io.write_bytes(UInt32::MAX)
    io.write_bytes(message.size + padding)
    io.write(message)
    padding.times { io.write_byte(0_u8) }
  end
  io.to_slice
end

describe "Arrow::IPC files of other implementations" do
  it "reads big-endian streams like the little-endian ones with the same data" do
    with_pool do |pool|
      GoldFixtures.each_pair do |name, big, little|
        schema, batches = IPC.decode_stream(big, pool)
        expected_schema, expected = IPC.decode_stream(little, pool)
        {name, schema}.should eq({name, expected_schema})
        {name, batches.size}.should eq({name, expected.size})
        batches.zip(expected) do |batch, wanted|
          batch.columns.each(&.validate!)
          # Written again it is little-endian, for which the schema of the batch and of the stream will do.
          header, body = IPC.encode_record_batch_parts(batch, pool)
          {batch.schema, schema}.each do |target|
            next if name.includes?("dictionary")
            copy = IPC.decode_record_batch_parts(header, body, target, pool)
            copy.columns.zip(wanted.columns) { |a, b| {name, a.value_equal?(b)}.should eq({name, true}) }
            copy.release
          end
          batch.columns.zip(wanted.columns) { |a, b| {name, a.value_equal?(b)}.should eq({name, true}) }
        end
        (batches + expected).each(&.release)
      end
    end
  end

  it "turns values of every width around" do
    with_pool do |pool|
      sizes = {T.decimal256(76, 0) => 32, T.decimal128(38, 0) => 16, T.decimal64(18, 0) => 8, T.float16 => 2, T.fixed_size_binary(3) => 1}
      sizes.each do |type, width|
        body = Bytes.new(96) { |i| i.to_u8 }
        metas = [IPC::BufferMeta.new(0_i64, 0_i64), IPC::BufferMeta.new(0_i64, 96_i64)]
        wires = [IPC::WireField.new(IPC::WireField::Layout::Small, [] of IPC::WireField)]
        converted, placed = IPC::ByteOrder.to_little_endian(IPC::Body.new(body), metas, [type], wires, [] of Int64, false, pool)
        placed.map(&.length).should eq([0, 96])
        converted.to_slice[0, 96].to_a.should eq(body.each_slice(width).flat_map(&.reverse).to_a)
        converted.release
      end
    end
  end

  it "only raises Arrow::Error, without leaking, for damaged big-endian streams" do
    rng = Random.new(4)
    pool = Arrow::MemoryPool.new(limit_bytes: 16_i64 * 1024 * 1024)
    GoldFixtures.each_pair do |_, big, _|
      150.times do |i|
        data = i < 30 ? big[0, rng.rand(big.size)].dup : big.dup
        rng.rand(1..3).times { data[rng.rand(data.size)] = {0_u8, 1_u8, 0x7f_u8, 0x80_u8, 0xff_u8, rng.rand(256).to_u8}.sample(rng) } if data.size > 0
        begin
          IPC.decode_stream(data, pool)[1].each(&.release)
        rescue Arrow::Error
        end
        pool.trim_cache
        pool.used_bytes.should eq(0)
      end
    end
  end

  # Arrow 0.17 named the codec in the metadata of the message, before the format had a place.
  it "decompresses what Arrow 0.17 wrote instead of returning compressed bytes as values" do
    with_pool do |pool|
      batches = read_file(GoldFixtures::FEATHER_0_17_LZ4, pool)
      values = batches[0]["r"].as(Arrow::Float64Array)
      values.length.should eq(64)
      {values[0], values[1], values[2]}.should eq({0.13436424411240122, 0.8474337369372327, 0.763774618976614})
      values.to_a.compact.all? { |value| 0 <= value < 1 }.should be_true
      batches.each(&.release)

      batches = read_file(GoldFixtures::FEATHER_0_17_ZSTD, pool)
      batches[0]["x"].as(Arrow::Int64Array).to_a.should eq([7_i64] * 40)
      batches.each(&.release)
    end
  end

  it "reads metadata versions 4 and 5 only" do
    with_pool do |pool|
      {3_i16, 4_i16}.each { |version| IPC.decode_stream(empty_stream(version, version), pool)[1].each(&.release) }
      { {2, 4}, {5, 4}, {4, 2}, {4, 5}, {-1, 4} }.each do |schema, batch|
        expect_raises(Arrow::UnsupportedError, /metadata version/) { IPC.decode_stream(empty_stream(schema.to_i16, batch.to_i16), pool) }
      end
    end
  end

  it "accepts nulls below unions and runs that are declared not to be null" do
    with_pool do |pool|
      ints = -> { Arrow::Int32Array.from_nullable([1, nil, 3], pool: pool).as(Arrow::ColumnArray) }
      runs = Arrow::RunEndEncodedArrayBuilder.new(pool: pool)
      3.times { runs.append_run(1) }
      ids = Arrow::AlignedBuffer.from_bytes(Bytes.new(3), pool: pool)
      type = T.union([Arrow::Field.new("i", T.int32)], Arrow::UnionMode::Sparse)
      columns = [runs.finish(ints.call), Arrow::UnionArray.new(ids, [ints.call], 3, type)] of Arrow::ColumnArray
      nullable = Arrow::RecordBatch.new(Arrow::Schema.new(columns.map_with_index { |column, i| Arrow::Field.new("c#{i}", column.data_type) }), columns)
      strict = Arrow::Schema.new(nullable.schema.fields.map { |field| Arrow::Field.new(field.name, field.data_type, nullable: false) })

      header, body = IPC.encode_record_batch_parts(nullable, pool)
      batch = IPC.decode_record_batch_parts(header, body, strict, pool)
      batch.schema.fields.none?(&.nullable?).should be_true
      batch.columns.zip(columns) { |a, b| a.value_equal?(b).should be_true }
      batch.release
      nullable.release
    end
  end
end
