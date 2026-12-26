require "./spec_helper"
require "./support/pyarrow_fixtures"

private def with_stream(bytes : Bytes, &)
  pool = Arrow::MemoryPool.new
  schema, batches = Arrow::IPC.decode_stream(bytes, pool)
  begin
    yield schema, batches, pool
  ensure
    batches.each(&.release)
  end
  pool.trim_cache
  pool.used_bytes.should eq(0)
end

private def ints(col : Arrow::ColumnArray) : Array(Int32?)
  dict = col.as(Arrow::DictionaryArray)
  vals = dict.values.as(Arrow::Int32Array)
  Array(Int32?).new(dict.length) { |i| dict.null?(i) ? nil : vals.raw_value(dict.key_at(i)) }
end

private def strs(col : Arrow::ColumnArray) : Array(String?)
  dict = col.as(Arrow::DictionaryArray)
  Array(String?).new(dict.length) { |i| dict.null?(i) ? nil : dict.value_string_at(i) }
end

# Returns `bytes` with the only occurrence of `needle` replaced.
private def patch(bytes : Bytes, needle : Array(Int32), with replacement : Array(Int32)) : Bytes
  pattern = Bytes.new(needle.to_unsafe.as(UInt8*), needle.size * 4)
  hits = (0..bytes.size - pattern.size).select { |i| bytes[i, pattern.size] == pattern }
  hits.size.should eq(1)
  out_bytes = bytes.dup
  Bytes.new(replacement.to_unsafe.as(UInt8*), replacement.size * 4).copy_to(out_bytes[hits[0], replacement.size * 4])
  out_bytes
end

describe "Arrow::IPC interop with pyarrow payloads" do
  it "decodes LZ4_FRAME compressed streams and files instead of returning compressed bytes as values" do
    check = ->(batch : Arrow::RecordBatch) do
      x = batch["x"].as(Arrow::Int64Array)
      s = batch["s"].as(Arrow::Utf8ViewArray)
      batch.row_count.should eq(200)
      200.times do |i|
        x[i].should eq(i % 7 == 0 ? nil : (i // 10).to_i64)
        s[i].should eq(i % 5 == 0 ? nil : "value-with-a-long-body-#{i % 3}")
      end
    end
    with_stream(PyarrowFixtures::LZ4_STREAM) { |_, batches, _| check.call(batches[0]) }
    pool = Arrow::MemoryPool.new
    _, batches = Arrow::IPC::FileReader.read_file(IO::Memory.new(PyarrowFixtures::LZ4_FILE), pool)
    check.call(batches[0])
    batches.each(&.release)
    pool.trim_cache
    pool.used_bytes.should eq(0)
  end

  it "decodes ZSTD compressed streams without a require in the application" do
    with_stream(PyarrowFixtures::ZSTD_STREAM) do |_, batches, _|
      batches[0]["x"].as(Arrow::Int64Array).to_a.should eq(Array(Int64?).new(200) { |i| i % 7 == 0 ? nil : (i // 10).to_i64 })
      batches[0]["s"].as(Arrow::Utf8ViewArray)[1].should eq("value-with-a-long-body-1")
    end
  end

  it "decodes dictionary batches in streams, including delta and replacement" do
    with_stream(PyarrowFixtures::DICT_STREAM) do |schema, batches, _|
      schema.fields[0].data_type.should eq(Arrow::DataType.dictionary(Arrow::DataType.int32, Arrow::DataType.utf8_view))
      long = "a dictionary value past twelve bytes"
      batches.map { |b| strs(b["s"]) }.should eq([[long, nil, "a"], ["c", long, "a"], ["z", "y"]])
      batches.map { |b| ints(b["n"]) }.should eq([[20, nil, 10], [30, 20, 10], [7, 8]])
    end
  end

  it "decodes dictionary blocks in files instead of returning the indices as values" do
    pool = Arrow::MemoryPool.new
    format = Arrow::IPC::Format.new(pool)
    stream = format.open_stream(IO::Memory.new(PyarrowFixtures::DICT_FILE), Arrow::File::ReadOptions.new(projection: [1], pool: pool))
    seen = [] of Array(Int32?)
    stream.each_batch do |b|
      seen << ints(b[0])
      b.release
    end
    stream.close
    seen.should eq([[20, nil, 10], [30, 20, 10]])

    reader = Arrow::IPC::FileReader.new(IO::Memory.new(PyarrowFixtures::DICT_FILE))
    second = reader.read_batch(1, pool)
    strs(second["s"])[0].should eq("c")
    second.release
    reader.close
    pool.trim_cache
    pool.used_bytes.should eq(0)
  end

  it "refuses to decode a dictionary-encoded batch without its dictionaries" do
    io = IO::Memory.new(PyarrowFixtures::DICT_STREAM)
    schema = Arrow::IPC::StreamReader.new(io).read_schema
    io.rewind
    header, body = Bytes.empty, Bytes.empty
    4.times do
      io.skip(4)
      header = Bytes.new(io.read_bytes(Int32, IO::ByteFormat::LittleEndian))
      io.read_fully(header)
      body = Bytes.new(FlatBuffers::Table.root(header).get_i64(3, 0_i64))
      io.read_fully(body)
    end
    Arrow::IPC.message_header_type(header).should eq(Arrow::IPC::MESSAGE_HEADER_RECORD_BATCH)
    expect_raises(Arrow::Error, /dictionary/i) { Arrow::IPC.decode_record_batch_parts(header, body, schema) }
  end

  it "decodes a LargeUtf8 column that precedes a Utf8View column" do
    with_stream(PyarrowFixtures::LARGE_BEFORE_VIEW_STREAM) do |_, batches, _|
      batches[0]["l"].as(Arrow::Utf8ViewArray)[0].should eq("large one")
      batches[0]["v"].as(Arrow::Utf8ViewArray)[0].should eq("a view past twelve bytes")
    end
  end

  it "decodes LargeList, and round-trips Interval columns" do
    with_stream(PyarrowFixtures::LARGE_LIST_INTERVAL_STREAM) do |schema, batches, pool|
      list = batches[0]["ll"].as(Arrow::ListArray)
      list.offsets_ptr[3].should eq(3)
      list.null?(1).should be_true
      again = Arrow::IPC.encode_stream(schema, batches, pool)
      with_stream(again) do |_, copies, _|
        iv = copies[0]["iv"].as(Arrow::IntervalArray)
        iv[0].should eq(Arrow::IntervalMonthDayNano.new(1, 2, 3_i64))
        iv[1].should be_nil
        iv[2].should eq(Arrow::IntervalMonthDayNano.new(-1, 0, 5_i64))
      end
    end
  end
end

describe "Arrow::IPC writer nulls" do
  it "keeps null rows of non-string dictionaries null" do
    pool = Arrow::MemoryPool.new
    keys = Arrow::Int32Array.from_nullable([1, nil, 0], pool: pool)
    dict = Arrow::DictionaryArray.new(keys, Arrow::Int64Array.from_values([10_i64, 20_i64], pool: pool))
    schema = Arrow::Schema.new([Arrow::Field.new("d", dict.data_type)])
    batch = Arrow::RecordBatch.new(schema, [dict] of Arrow::ColumnArray)
    bytes = Arrow::IPC.encode_stream(schema, [batch], pool, Arrow::IPC::WriteOptions.new(dictionaries: false))
    batch.release
    with_stream(bytes) { |_, batches, _| batches[0][0].as(Arrow::Int64Array).to_a.should eq([20_i64, nil, 10_i64]) }
    pool.trim_cache
    pool.used_bytes.should eq(0)
  end
end

describe "Arrow::IPC hostile input" do
  it "rejects list and map offsets that are negative, decreasing, or past the child" do
    pool = Arrow::MemoryPool.new
    offsets = Arrow::AlignedBuffer.allocate(16, pool: pool)
    [0, 2, 3, 5].each_with_index { |v, i| offsets.as_ptr(Int32)[i] = v }
    list = Arrow::ListArray.new(offsets, Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64, 5_i64], pool: pool), 3)
    schema = Arrow::Schema.new([Arrow::Field.new("l", list.data_type)])
    batch = Arrow::RecordBatch.new(schema, [list] of Arrow::ColumnArray)
    bytes = Arrow::IPC.encode_stream(schema, [batch], pool)
    batch.release
    [[0, 2, 3, 6], [0, 3, 2, 5], [-1, 2, 3, 5], [0, 2, Int32::MAX, 5]].each do |bad|
      expect_raises(Arrow::Error, /offsets/) { Arrow::IPC.decode_stream(patch(bytes, [0, 2, 3, 5], bad), pool) }
    end
    pool.trim_cache
    pool.used_bytes.should eq(0)
  end

  it "only raises Arrow::Error, without leaking, for truncated and mutated payloads" do
    rng = Random.new(42)
    pool = Arrow::MemoryPool.new(limit_bytes: 64_i64 * 1024 * 1024)
    {% begin %}
      { {% for name in %w(LZ4_STREAM ZSTD_STREAM DICT_STREAM LARGE_LIST_INTERVAL_STREAM LARGE_BEFORE_VIEW_STREAM LZ4_FILE DICT_FILE) %}
        { PyarrowFixtures::{{ name.id }}, {{ name.ends_with?("FILE") }} },
      {% end %} }.each do |source, file|
        400.times do |i|
          data = source.dup
          if i < 100
            data = data[0, rng.rand(data.size)]
          else
            rng.rand(1..3).times { data[rng.rand(data.size)] = {0_u8, 1_u8, 0x7f_u8, 0x80_u8, 0xff_u8, rng.rand(256).to_u8}.sample(rng) }
          end
          begin
            io = IO::Memory.new(data, writable: false)
            _, batches = file ? Arrow::IPC::FileReader.read_file(io, pool) : Arrow::IPC::StreamReader.decode_stream(data, pool)
            batches.each(&.release)
          rescue Arrow::Error
          end
          pool.trim_cache
          pool.used_bytes.should eq(0)
        end
      end
    {% end %}
  end

  it "bounds schema recursion depth and shared-child expansion" do
    # Each struct field lists the same child twice: 2**60 fields once expanded.
    fb = FlatBuffers::Builder.new(4096)
    name = fb.create_string("f")
    child = 0_u32
    60.times do |i|
      kids = fb.create_offset_vector(i == 0 ? [] of UInt32 : [child, child])
      fb.start_object(0)
      type = fb.end_object
      fb.start_object(7)
      fb.add_uoffset(0, name)
      fb.add_u8(2, Arrow::IPC::ARROW_TYPE_STRUCT, 0_u8)
      fb.add_uoffset(3, type)
      fb.add_uoffset(5, kids)
      child = fb.end_object
    end
    fields = fb.create_offset_vector([child])
    fb.start_object(4)
    fb.add_uoffset(1, fields)
    schema = fb.end_object
    fb.start_object(5)
    fb.add_i16(0, 4_i16, 0_i16)
    fb.add_u8(1, Arrow::IPC::MESSAGE_HEADER_SCHEMA, 0_u8)
    fb.add_uoffset(2, schema)
    expect_raises(Arrow::Error, /too (large|deep)/) { Arrow::IPC.decode_schema_message(fb.finish(fb.end_object)) }
  end
end
