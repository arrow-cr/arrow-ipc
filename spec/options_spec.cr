require "./spec_helper"
require "./support/pyarrow_fixtures"

private def dictionary(pool : Arrow::MemoryPool, values : Array(String?), keys : Array(Int32?)) : Arrow::DictionaryArray
  Arrow::DictionaryArray.new(
    Arrow::Int32Array.from_nullable(keys, pool: pool),
    Arrow::Utf8ViewArray.from_nullable(values, pool: pool)
  )
end

private def batch_of(col : Arrow::ColumnArray, type : Arrow::DataType = col.data_type) : Arrow::RecordBatch
  Arrow::RecordBatch.new(Arrow::Schema.new([Arrow::Field.new("d", type)]), [col] of Arrow::ColumnArray)
end

private def strings(col : Arrow::ColumnArray) : Array(String?)
  case col
  when Arrow::DictionaryArray
    Array(String?).new(col.length) { |i| col.value_string_at?(i) }
  else
    col.as(Arrow::Utf8ViewArray).to_a
  end
end

# Kinds of the messages in an encoded stream, and whether each dictionary is a delta.
private def message_kinds(stream : Bytes) : Array(String)
  kinds = [] of String
  io = IO::Memory.new(stream)
  while message = Arrow::IPC::WireCodec.read_encapsulated_message(io)
    table = message[0]
    kinds << case table.get_u8(1)
    when Arrow::IPC::MESSAGE_HEADER_SCHEMA           then "schema"
    when Arrow::IPC::MESSAGE_HEADER_DICTIONARY_BATCH then table.get_table(2).not_nil!.get_bool(2) ? "delta" : "dictionary"
    else                                                  "batch"
    end
  end
  kinds
end

private def dictionaries(update : Arrow::IPC::DictionaryUpdate = :replace, ids : Array(Int64)? = nil)
  Arrow::IPC::WriteOptions.new(dictionaries: true, dictionary_update: update, dictionary_ids: ids)
end

private def round_trip(batches : Array(Arrow::RecordBatch), options : Arrow::IPC::WriteOptions, pool : Arrow::MemoryPool, file : Bool, &) : Nil
  schema = batches[0].schema
  io = IO::Memory.new
  if file
    Arrow::IPC::FileWriter.write_file(io, schema, batches, pool, options)
    io.rewind
    got_schema, got = Arrow::IPC::FileReader.read_file(io, pool)
  else
    got_schema, got = Arrow::IPC.decode_stream(Arrow::IPC.encode_stream(schema, batches, pool, options), pool)
  end
  begin
    yield got_schema, got
  ensure
    got.each(&.release)
  end
end

private STRINGS = Array(String?).new(3000) { |i| i % 7 == 0 ? nil : i % 2 == 0 ? "s#{i % 11}" : "a value that is long, number #{i % 100}" }

describe Arrow::IPC::WriteOptions do
  {Arrow::IPC::Compression::LZ4Frame, Arrow::IPC::Compression::ZSTD}.each do |codec|
    it "writes #{codec} bodies in streams, files, and through Format" do
      with_checked_pool do |pool|
        ints = Array(Int64?).new(3000) { |i| i % 5 == 0 ? nil : (i % 50).to_i64 }
        schema = Arrow::Schema.new([Arrow::Field.new("i", Arrow::DataType.int64), Arrow::Field.new("s", Arrow::DataType.utf8_view)])
        batch = Arrow::RecordBatch.new(schema, [
          Arrow::Int64Array.from_nullable(ints, pool: pool),
          Arrow::Utf8ViewArray.from_nullable(STRINGS, pool: pool),
        ] of Arrow::ColumnArray)
        options = Arrow::IPC::WriteOptions.new(compression: codec)
        plain = Arrow::IPC.encode_stream(schema, [batch], pool)
        packed = Arrow::IPC.encode_stream(schema, [batch], pool, options)
        packed.size.should be < plain.size // 3

        {false, true}.each do |file|
          round_trip([batch, batch], options, pool, file) do |_, got|
            got.size.should eq(2)
            got[1]["i"].as(Arrow::Int64Array).to_a.should eq(ints)
            strings(got[1]["s"]).should eq(STRINGS)
          end
        end

        io = IO::Memory.new
        Arrow::IPC::Format.new(pool, options).write_batches(io, schema, [batch])
        io.size.should be < plain.size // 3
        io.rewind
        Arrow::IPC::Format.new(pool).read_metadata(io).row_count.should eq(3000)
        batch.release
      end
    end
  end

  it "stores buffers that do not shrink, and empty ones" do
    with_checked_pool do |pool|
      rng = Random.new(3)
      noise = Array.new(500) { rng.rand(Int64) }
      batch = batch_of(Arrow::Int64Array.from_values(noise, pool: pool))
      empty = batch.slice(0, 0)
      {Arrow::IPC::Compression::LZ4Frame, Arrow::IPC::Compression::ZSTD}.each do |codec|
        options = Arrow::IPC::WriteOptions.new(compression: codec)
        Arrow::IPC.encode_stream(batch.schema, [batch], pool, options).size.should be < 4000 + 600
        round_trip([batch, empty], options, pool, false) do |_, got|
          got[0][0].as(Arrow::Int64Array).to_a.should eq(noise)
          got[1].row_count.should eq(0)
        end
      end
      empty.release
      batch.release
    end
  end

  it "keeps dictionaries, sending each only when it changes" do
    with_checked_pool do |pool|
      long = "a dictionary value past twelve bytes"
      first = batch_of(dictionary(pool, ["a", long, nil], [1, nil, 0, 2]))
      same = batch_of(dictionary(pool, ["a", long, nil], [0, 1]))
      other = batch_of(dictionary(pool, ["z", "y"], [1, 0, nil]))
      batches = [first, same, other, first]
      expected = [[long, nil, "a", nil], ["a", long], ["y", "z", nil], [long, nil, "a", nil]]

      stream = Arrow::IPC.encode_stream(first.schema, batches, pool, dictionaries)
      message_kinds(stream).should eq(%w(schema dictionary batch batch dictionary batch dictionary batch))
      {false, true}.each do |file|
        round_trip(batches, dictionaries, pool, file) do |schema, got|
          schema.fields[0].data_type.dictionary?.should be_true
          got.all?(&.[](0).is_a?(Arrow::DictionaryArray)).should be_true
          got.map { |b| strings(b[0]) }.should eq(expected)
        end
      end
      batches.uniq!.each(&.release)
    end
  end

  it "sends grown dictionaries as deltas, and only deltas in files" do
    with_checked_pool do |pool|
      small = batch_of(dictionary(pool, ["a", "b"], [1, 0]))
      grown = batch_of(dictionary(pool, ["a", "b", "c"], [2, 1]))
      other = batch_of(dictionary(pool, ["x"], [0]))
      batches = [small, grown, other]
      kinds = message_kinds(Arrow::IPC.encode_stream(small.schema, batches, pool, dictionaries(:delta)))
      kinds.should eq(%w(schema dictionary batch delta batch dictionary batch))

      writer = Arrow::IPC::FileWriter.new(IO::Memory.new, small.schema, pool, dictionaries)
      batches.each { |b| writer.write_batch(b) }
      writer.finish
      writer.dictionary_blocks.size.should eq(3)
      {false, true}.each do |file|
        round_trip(batches, dictionaries(:delta), pool, file) do |_, got|
          got.map { |b| strings(b[0]) }.should eq([["b", "a"], ["c", "b"], ["x"]])
        end
      end
      batches.each(&.release)
    end
  end

  it "sends a grown dictionary whole if its values contain dictionaries" do
    with_checked_pool do |pool|
      nested = ->(inner : Array(Int32?), rows : Array(Int32?)) do
        values = Arrow::StructArray.new(["s"], [dictionary(pool, ["a", "b"], inner)] of Arrow::ColumnArray)
        batch_of(Arrow::DictionaryArray.new(Arrow::Int32Array.from_nullable(rows, pool: pool), values))
      end
      small = nested.call([1, 0] of Int32?, [0, 1] of Int32?)
      grown = nested.call([1, 0, 0] of Int32?, [2, 0] of Int32?)
      kinds = message_kinds(Arrow::IPC.encode_stream(small.schema, [small, grown], pool, dictionaries(:delta)))
      kinds.should eq(%w(schema dictionary dictionary batch dictionary batch))
      {false, true}.each do |file|
        round_trip([small, grown], dictionaries(:delta), pool, file) do |_, got|
          got.zip([small, grown]).all? { |a, b| a.value_equal?(b) }.should be_true
        end
      end
      small.release
      grown.release
    end
  end

  it "shares one dictionary between fields with the same id" do
    with_checked_pool do |pool|
      left = dictionary(pool, ["a", "b"], [0, 1])
      right = dictionary(pool, ["c", "a"], [0, 1])
      schema = Arrow::Schema.new([Arrow::Field.new("l", left.data_type), Arrow::Field.new("r", right.data_type)])
      batch = Arrow::RecordBatch.new(schema, [left, right] of Arrow::ColumnArray)
      {false, true}.each do |file|
        round_trip([batch, batch], dictionaries(ids: [7_i64, 7_i64]), pool, file) do |got_schema, got|
          got.each do |b|
            strings(b["l"]).should eq(["a", "b"])
            strings(b["r"]).should eq(["c", "a"])
          end
          # A schema read from IPC keeps its ids.
          again = Arrow::IPC.encode_stream(got_schema, got, pool, dictionaries)
          message_kinds(again).should eq(%w(schema dictionary batch batch))
        end
      end
      expect_raises(Arrow::SchemaError, /dictionary_ids/) { Arrow::IPC.encode_schema_message(schema, dictionaries(ids: [1_i64])) }
      batch.release
    end
  end

  it "writes dictionaries nested in lists, structs, and other dictionaries" do
    with_checked_pool do |pool|
      inner = dictionary(pool, ["a", "b"], [1, 0, nil, 1])
      offsets = Arrow::AlignedBuffer.allocate(12, pool: pool)
      [0, 1, 4].each_with_index { |v, i| offsets.as_ptr(Int32)[i] = v }
      list = Arrow::ListArray.new(offsets, inner, 2)
      struct_col = Arrow::StructArray.new(["d"], [dictionary(pool, ["q"], [0, nil])] of Arrow::ColumnArray, 2)
      doubled = Arrow::DictionaryArray.new(Arrow::Int32Array.from_values([1, 0], pool: pool), dictionary(pool, ["m", "n"], [1, 0]))
      schema = Arrow::Schema.new([
        Arrow::Field.new("l", list.data_type), Arrow::Field.new("s", struct_col.data_type), Arrow::Field.new("dd", doubled.data_type),
      ])
      batch = Arrow::RecordBatch.new(schema, [list, struct_col, doubled] of Arrow::ColumnArray)
      sliced = batch.slice(1, 1)
      {false, true}.each do |file|
        round_trip([batch, sliced], dictionaries, pool, file) do |_, got|
          strings(got[0]["l"].as(Arrow::ListArray).values).should eq(["b", "a", nil, "b"])
          strings(got[0]["s"].as(Arrow::StructArray).children[0]).should eq(["q", nil])
          strings(got[0]["dd"]).should eq(["m", "n"])
          strings(got[1]["l"].as(Arrow::ListArray).values).should eq(["a", nil, "b"])
          strings(got[1]["dd"]).should eq(["n"])
        end
      end
      sliced.release
      batch.release
    end
  end

  it "uses the index type of the schema, and raises for dictionaries past its range or keys past the dictionary" do
    with_checked_pool do |pool|
      type = Arrow::DataType.dictionary(Arrow::DataType.uint8, Arrow::DataType.utf8_view)
      schema = Arrow::Schema.new([Arrow::Field.new("d", type)])
      fits = dictionary(pool, Array(String?).new(256, &.to_s), [255, nil, 0])
      batch = batch_of(fits)
      bytes = Arrow::IPC.encode_stream(schema, [batch], pool, dictionaries)
      got_schema, got = Arrow::IPC.decode_stream(bytes, pool)
      strings(got[0][0]).should eq(["255", nil, "0"])
      # The narrow index type survives a second trip.
      Arrow::IPC.encode_stream(got_schema, got, pool, dictionaries).should eq(bytes)
      got.each(&.release)
      batch.release

      large = batch_of(dictionary(pool, Array(String?).new(257, &.to_s), [0]))
      expect_raises(Arrow::Error, /UInt8/) { Arrow::IPC.encode_stream(schema, [large], pool, dictionaries) }
      large.release
      bad = batch_of(dictionary(pool, ["a"], [0, 1]))
      expect_raises(Arrow::Error, /outside/) { Arrow::IPC.encode_stream(bad.schema, [bad], pool, dictionaries) }
      bad.release
    end
  end

  it "gives back all memory if a limit stops the unpacking of a dictionary" do
    with_checked_pool do |pool|
      names = Arrow::Utf8ViewArray.from_values(["a", "b"], pool: pool)
      flags = Arrow::BooleanArray.from_values([true, false], pool: pool)
      lists = Arrow::ListArray.new(
        Arrow::Int32Array.from_values([0, 1, 2], pool: pool).values,
        Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool), 2
      )
      values = Arrow::StructArray.new(["n", "f", "l"], [names, flags, lists] of Arrow::ColumnArray, 2)
      col = Arrow::DictionaryArray.new(Arrow::Int32Array.from_nullable([1, nil, 0], pool: pool), values)
      batch = batch_of(col)
      plain = Arrow::IPC::WriteOptions.new(dictionaries: false)
      refused = 0
      (0..64).each do |kilo|
        limited = Arrow::MemoryPool.new(limit_bytes: kilo.to_i64 * 64)
        begin
          Arrow::IPC.encode_stream(batch.schema, [batch], limited, plain)
        rescue Arrow::Error
          refused += 1
        end
        limited.used_bytes.should eq(0)
      end
      refused.should be > 3
      round_trip([batch], plain, pool, file: false) do |_, got|
        rows = got[0][0].as(Arrow::StructArray)
        Array(Bool).new(3) { |i| rows.valid?(i) }.should eq([true, false, true])
        rows.children[0].as(Arrow::Utf8ViewArray).to_a.values_at(0, 2).should eq({"b", "a"})
      end
      batch.release
    end
  end

  it "stays usable after a batch fails to encode" do
    with_checked_pool do |pool|
      good = batch_of(dictionary(pool, ["a"], [0]))
      bad = batch_of(dictionary(pool, ["b"], [5]))
      io = IO::Memory.new
      writer = Arrow::IPC::StreamWriter.new(io, good.schema, pool, dictionaries)
      writer.write_batch(good)
      expect_raises(Arrow::Error) { writer.write_batch(bad) }
      writer.write_batch(good)
      writer.finish
      message_kinds(io.to_slice).should eq(%w(schema dictionary batch batch))
      good.release
      bad.release
    end
  end

  it "rejects batches that do not match the schema" do
    with_checked_pool do |pool|
      batch = batch_of(Arrow::Int64Array.from_values([1_i64], pool: pool))
      schema = Arrow::Schema.new([Arrow::Field.new("d", Arrow::DataType.int32)])
      expect_raises(Arrow::SchemaError) { Arrow::IPC.encode_stream(schema, [batch], pool) }
      expect_raises(Arrow::SchemaError) { Arrow::IPC.encode_stream(Arrow::Schema.new([] of Arrow::Field), [batch], pool) }
      batch.release
    end
  end
end

describe Arrow::IPC::MessageDecoder do
  it "decodes what MessageEncoder sends, one message at a time" do
    with_checked_pool do |pool|
      batches = [
        batch_of(dictionary(pool, ["a", "b"], [1, nil])),
        batch_of(dictionary(pool, ["a", "b", "c"], [2])),
      ]
      {Arrow::IPC::Compression::None, Arrow::IPC::Compression::ZSTD}.each do |codec|
        options = Arrow::IPC::WriteOptions.new(dictionaries: true, compression: codec, dictionary_update: :delta)
        encoder = Arrow::IPC::MessageEncoder.new(batches[0].schema, options, pool)
        decoder = Arrow::IPC::MessageDecoder.new(pool: pool)
        expect_raises(Arrow::Error, /schema/) { decoder.schema }
        decoder.decode(encoder.schema_message.header).should be_nil
        decoder.schema.should eq(batches[0].schema)

        kinds = [] of Arrow::IPC::Message::Kind
        got = [] of Arrow::RecordBatch
        batches.each do |batch|
          encoder.encode(batch) do |message|
            kinds << message.kind
            message.body.size.should eq(message.body_length)
            # As Bytes, then as a shared buffer.
            if kinds.size.odd?
              decoded = decoder.decode(message.header, message.body)
            else
              buffer = Arrow::AlignedBuffer.from_bytes(message.body, pool)
              decoded = decoder.decode(message.header, buffer)
              buffer.release
            end
            decoded.try { |b| got << b }
          end
        end
        kinds.map(&.to_s).should eq(%w(DictionaryBatch RecordBatch DictionaryBatch RecordBatch))
        encoder.close
        decoder.close
        got.map { |b| strings(b[0]) }.should eq([["b", nil], ["c"]])
        got.each(&.release)
      end
      batches.each(&.release)
    end
  end

  it "raises for data before the schema, and for a second schema" do
    with_checked_pool do |pool|
      batch = batch_of(dictionary(pool, ["a"], [0]))
      encoder = Arrow::IPC::MessageEncoder.new(batch.schema, pool: pool)
      decoder = Arrow::IPC::MessageDecoder.new(pool: pool)
      encoder.encode(batch) do |message|
        expect_raises(Arrow::Error, /before the schema/) { decoder.decode(message.header, message.body) }
      end
      decoder.decode(encoder.schema_message.header)
      expect_raises(Arrow::Error, /second schema/) { decoder.decode(encoder.schema_message.header) }
      encoder.close
      decoder.close
      batch.release
    end
  end
end

describe Arrow::IPC::LZ4Frame do
  # `lz4.frame.compress(b"arrow-" * 20 + bytes(range(64)), block_checksum=True, content_checksum=True)`
  frame = Base64.decode("BCJNGHxAuAAAAAAAAADoTAAAAG9hcnJvdy0GAF/wMQABAgMEBQYHCAkKCwwNDg8QERITFBUWFxgZGhscHR4fICEiIyQlJicoKSorLC0uLzAxMjM0NTY3ODk6Ozw9Pj9x9BuZAAAAAIWKZKk=")

  it "verifies header, block, and content checksums" do
    plain = Bytes.new(184)
    Arrow::IPC::LZ4Frame.decompress_into(frame, plain)
    String.new(plain[0, 120]).should eq("arrow-" * 20)
    plain[120, 64].should eq(Bytes.new(64, &.to_u8))

    { {14, "header"}, {40, "block"}, {frame.size - 9, "block"}, {frame.size - 1, "content"} }.each do |position, name|
      broken = frame.dup
      broken[position] ^= 0x40
      expect_raises(Arrow::Error, "#{name} checksum") { Arrow::IPC::LZ4Frame.decompress_into(broken, plain) }
    end
  end

  it "computes XXH32 like the reference" do
    { {"", 0x02CC5D05_u32}, {"a", 0x550D7456_u32}, {"abc", 0x32D153FF_u32}, {"Nobody inspects the spammish repetition", 0xE2293B2F_u32} }.each do |text, hash|
      Arrow::IPC::XXH32.hash(text.to_unsafe, text.bytesize.to_i64).should eq(hash)
    end
  end

  it "round-trips inputs of every shape" do
    rng = Random.new(5)
    {0, 1, 12, 13, 17, 64, 1000, 65_537, 300_000}.each do |size|
      { {1, 1}, {4, 7}, {256, 1}, {256, 5000} }.each do |symbols, period|
        pattern = rng.random_bytes(period).map { |b| (b % symbols).to_u8 }
        plain = Bytes.new(size) { |i| symbols == 256 && period == 1 ? rng.rand(256).to_u8 : pattern[i % period] }
        packed = Bytes.new(Arrow::IPC::LZ4Frame.compress_bound(size.to_i64))
        written = Arrow::IPC::LZ4Frame.compress_into(plain.to_unsafe, size.to_i64, packed.to_unsafe)
        back = Bytes.new(size)
        Arrow::IPC::LZ4Frame.decompress_into(packed[0, written], back)
        back.should eq(plain)
      end
    end
  end
end

describe Arrow::IPC::ViewBuilder do
  it "builds the views of short, long, and mixed values with and without nulls" do
    with_checked_pool do |pool|
      rng = Random.new(9)
      { {0, 12}, {13, 40}, {0, 30} }.each do |low, high|
        {0.0, 0.3}.each do |nulls|
          {1, 7, 511, 512, 513, 1400}.each do |count|
            values = Array(String?).new(count) { rng.rand < nulls ? nil : rng.random_bytes(rng.rand(low..high)).map { |b| b % 26 + 97 }.try { |b| String.new(b) } }
            batch = batch_of(Arrow::Utf8ViewArray.from_nullable(values, pool: pool))
            _, got = Arrow::IPC.decode_stream(Arrow::IPC.encode_stream(batch.schema, [batch], pool), pool)
            strings(got[0][0]).should eq(values)
            got.each(&.release)
            batch.release
          end
        end
      end
    end
  end
end

describe "Arrow::IPC offsets of strings" do
  it "never reads behind the body, whatever the offsets are" do
    with_checked_pool do |pool|
      rows = 600
      batch = batch_of(Arrow::Utf8ViewArray.from_values(["x" * 8] + [""] * (rows - 1), pool: pool))
      header, body = Arrow::IPC.encode_record_batch_parts(batch, pool)
      schema = batch.schema
      batch.release
      # The body ends where memory that cannot be read begins.
      page = 16_384
      memory = LibC.mmap(nil, page * 2, LibC::PROT_READ | LibC::PROT_WRITE, LibC::MAP_PRIVATE | LibC::MAP_ANON, -1, 0).as(UInt8*)
      LibC.mprotect(memory + page, page, LibC::PROT_NONE).should eq(0)
      hostile = Bytes.new(memory + page - body.size, body.size)
      body.copy_to(hostile)
      offsets = Slice.new(hostile.to_unsafe.as(Int32*), rows + 1)
      offsets[1..].all?(8).should be_true
      # The last byte of the data as a value of its own, and only 512 rows later offsets that
      # go back to the start.
      {1, 300, 511}.each do |row|
        (0..rows).each { |i| offsets[i] = i < row || i > 512 ? 0 : (i == row ? 7 : 8) }
        expect_raises(Arrow::Error, /offsets/) { Arrow::IPC.decode_record_batch_parts(header, hostile, schema, pool) }
      end
      LibC.munmap(memory, page * 2)
    end
  end
end

describe "Arrow::IPC input that ends early" do
  it "raises Arrow::Error for a message whose metadata length is near Int32::MAX" do
    [Int32::MAX, Int32::MAX - 7, -1, 100].each do |length|
      header = Bytes.new(64)
      IO::ByteFormat::LittleEndian.encode(UInt32::MAX, header)
      IO::ByteFormat::LittleEndian.encode(length, header + 4)
      expect_raises(Arrow::Error) { Arrow::IPC.decode_schema_message(header) }
      expect_raises(Arrow::Error) { Arrow::IPC::MessageDecoder.new.decode(header) }
    end
  end

  it "raises Arrow::Error at every length, from streams, files, and non-seekable sources" do
    with_checked_pool do |pool|
      batch = batch_of(dictionary(pool, ["a", "b"], [1, nil, 0]))
      stream = Arrow::IPC.encode_stream(batch.schema, [batch], pool, dictionaries)
      file_io = IO::Memory.new
      Arrow::IPC::FileWriter.write_file(file_io, batch.schema, [batch], pool, dictionaries)
      file = file_io.to_slice
      batch.release

      full = 0
      (1...stream.size).each do |size|
        reader = IO::Memory.new(stream[0, size], writable: false)
        source = size.odd? ? reader : IO::Sized.new(reader, size.to_u64)
        begin
          stream_reader = Arrow::IPC::StreamReader.new(source)
          while got = stream_reader.read_batch(pool)
            got.release
          end
          full += 1
        rescue Arrow::Error
        ensure
          stream_reader.try(&.close)
        end
      end
      # A stream may end without a marker, at any message boundary after the schema.
      full.should be <= 12

      (0...file.size).each do |size|
        expect_raises(Arrow::Error) { Arrow::IPC::FileReader.read_file(IO::Memory.new(file[0, size]), pool) }
      end
    end
  end
end

describe "Arrow::IPC readers shared between threads" do
  it "hands every batch to exactly one caller" do
    with_checked_pool do |pool|
      batches = Array.new(40) { |i| batch_of(dictionary(pool, ["v#{i}", "w#{i // 10}"], [0, 1, nil])) }
      io = IO::Memory.new
      Arrow::IPC::FileWriter.write_file(io, batches[0].schema, batches, pool, dictionaries)
      stream = Arrow::IPC.encode_stream(batches[0].schema, batches, pool, dictionaries)
      batches.each(&.release)

      path = File.tempname("arrow-ipc", ".arrow")
      File.write(path, io.to_slice)
      begin
        File.open(path) do |file|
          reader = Arrow::IPC::StreamReader.new(IO::Memory.new(stream))
          format_stream = Arrow::IPC::Format.new(pool).open_stream(file, Arrow::File::ReadOptions.new(pool: pool))
          {-> { reader.read_batch(pool) }, -> { format_stream.next_batch }}.each do |pull|
            seen = Array.new(4) { [] of String }
            in_threads(4) do |t|
              while batch = pull.call
                seen[t] << strings(batch[0]).join(",")
                batch.release
                Fiber.yield
              end
            end
            seen.sum(&.size).should eq(40)
            seen.flatten.to_set.should eq((0...40).map { |i| "v#{i},w#{i // 10}," }.to_set)
          end
          reader.close
          format_stream.close
        end

        File.open(path) do |file|
          reader = Arrow::IPC::FileReader.new(file)
          good = Atomic(Int32).new(0)
          in_threads(4) do |t|
            40.times do |i|
              at = (i * 7 + t) % 40
              batch = reader.read_batch(at, pool)
              good.add(1) if strings(batch[0]) == ["v#{at}", "w#{at // 10}", nil]
              batch.release
            end
          end
          good.get.should eq(160)
          reader.close
        end
      ensure
        File.delete(path)
      end
    end
  end
end
