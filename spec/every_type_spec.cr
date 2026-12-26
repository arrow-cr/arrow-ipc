require "./spec_helper"
require "./support/sample_arrays"
require "./support/every_type_fixtures"

private alias IPC = Arrow::IPC
private alias DT = Arrow::DataType

private def with_pool(& : Arrow::MemoryPool ->) : Nil
  pool = Arrow::MemoryPool.new
  yield pool
  pool.trim_cache
  pool.used_bytes.should eq(0)
end

private def batch_of(columns : Array(Arrow::ColumnArray)) : Arrow::RecordBatch
  fields = columns.map_with_index { |column, i| Arrow::Field.new("c#{i}", column.data_type) }
  Arrow::RecordBatch.new(Arrow::Schema.new(fields), columns)
end

private def expect_same(got : Arrow::RecordBatch, expected : Arrow::RecordBatch) : Nil
  got.schema.fields.zip(expected.schema.fields) do |field, wanted|
    fail "#{field} should be #{wanted}" unless field.equals_with_metadata?(wanted)
  end
  got.columns.each_with_index do |column, i|
    column.data_type.equals_with_metadata?(expected.schema[i].data_type).should be_true
    fail "column #{i} (#{column.data_type}) differs" unless column.value_equal?(expected[i])
  end
  got.validate!(values: true)
end

private def write_file(schema : Arrow::Schema, batches : Array(Arrow::RecordBatch), pool, options) : IO::Memory
  io = IO::Memory.new
  IPC::FileWriter.write_file(io, schema, batches, pool, options)
  io.rewind
end

private def message_kinds(bytes : Bytes) : Array(UInt8)
  io = IO::Memory.new(bytes)
  kinds = [] of UInt8
  while message = IPC::WireCodec.read_encapsulated_message(io)
    kinds << message[0].get_u8(1)
  end
  kinds
end

describe "Arrow::IPC with every Arrow type" do
  it "reads what pyarrow writes, in metadata versions 5 and 4" do
    with_pool do |pool|
      expected = batch_of(SampleArrays.all(pool))
      {EveryTypeFixtures::EVERY_TYPE_STREAM, EveryTypeFixtures::EVERY_TYPE_V4_STREAM}.each do |bytes|
        _, batches = IPC.decode_stream(bytes, pool)
        batches.size.should eq(2)
        expect_same(batches[0], expected)
        middle = expected.slice(1, 4)
        expect_same(batches[1], middle)
        middle.release
        batches.each(&.release)
      end
      expected.release
    end
  end

  it "round-trips all types and slices through streams, files, and messages" do
    with_pool do |pool|
      whole = batch_of(SampleArrays.all(pool))
      batches = [whole, whole.slice(1, 5), whole.slice(2, 1), whole.slice(6, 0)]
      {IPC::Compression::None, IPC::Compression::LZ4Frame}.each do |codec|
        options = IPC::WriteOptions.new(compression: codec)
        _, streamed = IPC.decode_stream(IPC.encode_stream(whole.schema, batches, pool, options), pool)
        _, filed = IPC::FileReader.read_file(write_file(whole.schema, batches, pool, options), pool)

        encoder = IPC::MessageEncoder.new(whole.schema, options, pool)
        decoder = IPC::MessageDecoder.new(pool: pool)
        decoder.decode(encoder.schema_message.header)
        sent = [] of Arrow::RecordBatch
        batches.each do |batch|
          encoder.encode(batch) { |message| decoder.decode(message.header, message.body).try { |got| sent << got } }
        end
        encoder.close
        decoder.close

        {streamed, filed, sent}.each do |all|
          all.size.should eq(4)
          all.zip(batches) { |got, expected| expect_same(got, expected) }
          all.each(&.release)
        end
      end
      batches.each(&.release)
    end
  end

  it "trims what slices do not use" do
    with_pool do |pool|
      rows = 4000
      values = Arrow::Int64Array.from_values(Array.new(rows, &.to_i64), pool: pool)
      views = Arrow::ListViewArrayBuilder.new(pool: pool)
      rows.times { |i| views.append_view(i, 1) }
      whole = batch_of([views.finish(values)] of Arrow::ColumnArray)
      part = whole.slice(1000, 10)
      bytes = IPC.encode_stream(whole.schema, [part], pool)
      bytes.size.should be < 1000
      _, batches = IPC.decode_stream(bytes, pool)
      expect_same(batches[0], part)
      (batches + [part, whole]).each(&.release)
    end
  end

  it "rejects run ends, type ids, and list views that point outside their children" do
    with_pool do |pool|
      {
        {SampleArrays.run_end_encoded(pool).as(Arrow::ColumnArray), Slice[2_i16, 3_i16, 6_i16].to_unsafe_bytes, Slice[2_i16, 1_i16, 6_i16].to_unsafe_bytes},
        {SampleArrays.union(pool, :dense).as(Arrow::ColumnArray), Slice[7_i8, 3_i8, 3_i8, 7_i8, 7_i8, 3_i8].to_unsafe_bytes, Slice[7_i8, 3_i8, 4_i8, 7_i8, 7_i8, 3_i8].to_unsafe_bytes},
        {SampleArrays.union(pool, :dense).as(Arrow::ColumnArray), Slice[0, 0, 1, 1, 2, 2].to_unsafe_bytes, Slice[0, 0, 1, 3, 2, 2].to_unsafe_bytes},
        {SampleArrays.list_view(pool).as(Arrow::ColumnArray), Slice[2, 4, 0, 0, 1, 1].to_unsafe_bytes, Slice[2, 4, 0, 0, 2, 1].to_unsafe_bytes},
      }.each do |(array, buffer, broken)|
        batch = batch_of([array])
        bytes = IPC.encode_stream(batch.schema, [batch], pool)
        batch.release
        at = (0..bytes.size - buffer.size).select { |i| bytes[i, buffer.size] == buffer }
        at.size.should eq(1)
        broken.copy_to(bytes[at[0], broken.size])
        expect_raises(Arrow::ValidationError) { IPC.decode_stream(bytes, pool) }
      end
    end
  end

  it "rejects views whose padding or prefix would break comparing them as words" do
    with_pool do |pool|
      bytes = EveryTypeFixtures::EVERY_TYPE_STREAM
      short = Bytes[2, 0, 0, 0, 's'.ord, '0'.ord, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]
      long = Bytes[35, 0, 0, 0, 'a'.ord, ' '.ord, 's'.ord, 't'.ord]
      { {short, 6}, {short, 7}, {short, 15}, {long, 4}, {long, 7} }.each do |(view, position)|
        copy = bytes.dup
        copy[(0..).find! { |i| bytes[i, view.size] == view } + position] ^= 1
        expect_raises(Arrow::Error, /padding|prefix/) { IPC.decode_stream(copy, pool) }
      end
    end
  end

  it "reads lists of zero rows whatever their offsets buffer holds" do
    with_pool do |pool|
      list = Arrow::ListArray.from_int64_lists([[1_i64, 2_i64]], pool: pool)
      batch = batch_of([list.slice(1, 0)] of Arrow::ColumnArray)
      list.release
      _, batches = IPC.decode_stream(IPC.encode_stream(batch.schema, [batch], pool), pool)
      batches[0].row_count.should eq(0)
      (batches + [batch]).each(&.release)
    end
  end
end

describe "Arrow::IPC defaults" do
  it "keeps dictionaries, and unpacks them on request" do
    with_pool do |pool|
      batch = batch_of([SampleArrays.dictionary(pool)] of Arrow::ColumnArray)
      _, kept = IPC.decode_stream(IPC.encode_stream(batch.schema, [batch], pool), pool)
      expect_same(kept[0], batch) # Including the ordered flag.
      kept.each(&.release)
      batch.release

      strings = Arrow::DictionaryArray.new(Arrow::Int32Array.from_values([1, 0, 1], pool: pool), Arrow::Utf8ViewArray.from_values(["a", "b"], pool: pool))
      batch = batch_of([strings] of Arrow::ColumnArray)
      schema, plain = IPC.decode_stream(IPC.encode_stream(batch.schema, [batch], pool, IPC::WriteOptions.new(dictionaries: false)), pool)
      schema[0].data_type.should eq(DT.utf8_view)
      plain[0][0].as(Arrow::Utf8ViewArray).to_a.should eq(["b", "a", "b"])
      plain.each(&.release)
      batch.release
    end
  end

  it "encodes a plain column whose field declares a dictionary" do
    with_pool do |pool|
      schema = Arrow::Schema.new([Arrow::Field.new("d", DT.dictionary(DT.int8, DT.utf8_view))])
      plain = Arrow::Utf8ViewArray.from_nullable(["x", nil, "y", "x"], pool: pool)
      batch = Arrow::RecordBatch.new(Arrow::Schema.new([Arrow::Field.new("d", DT.utf8_view)]), [plain] of Arrow::ColumnArray)
      _, batches = IPC.decode_stream(IPC.encode_stream(schema, [batch], pool), pool)
      dictionary = batches[0][0].as(Arrow::DictionaryArray)
      (0..3).map { |i| dictionary.value_string_at?(i) }.should eq(["x", nil, "y", "x"])
      dictionary.values.length.should eq(2)
      (batches + [batch]).each(&.release)
    end
  end

  it "writes the empty batches of a stream" do
    with_pool do |pool|
      whole = batch_of([Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool)] of Arrow::ColumnArray)
      batches = [whole.slice(0, 0), whole.retain, whole.slice(0, 0)]
      stream = IO::Memory.new
      IPC::StreamWriter.write_stream(Arrow::ArrayBatchStream.new(whole.schema, batches.map(&.retain)), stream, pool).should eq(2)
      message_kinds(stream.to_slice).size.should eq(4)
      file = IO::Memory.new
      IPC::FileWriter.write_stream(Arrow::ArrayBatchStream.new(whole.schema, batches), file, pool).should eq(2)
      _, streamed = IPC.decode_stream(stream.to_slice, pool)
      _, filed = IPC::FileReader.read_file(file.rewind, pool)
      {streamed, filed}.each do |got|
        got.map(&.row_count).should eq([0, 2, 0])
        got.each(&.release)
      end
      whole.release
    end
  end
end
