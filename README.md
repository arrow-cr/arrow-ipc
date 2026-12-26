# arrow-ipc

Pure-Crystal Apache Arrow IPC Stream Format and Arrow IPC File (Feather v2, `.arrow`/`.ipc`/`.feather`) encoder and decoder using `flatbuffers.cr` (`Arrow::IPC`).

Part of the [arrow-cr](https://github.com/arrow-cr) workspace.

## Features

- **Arrow IPC Stream Format**: `Arrow::IPC::StreamWriter`, `Arrow::IPC::StreamReader`, and one-shot `Arrow::IPC.encode_stream` / `Arrow::IPC.decode_stream` implementing official v5 encapsulated framing (`0xFFFFFFFF` continuation marker, 8-byte aligned FlatBuffers metadata and body buffers, EOS terminator).
- **Arrow IPC File (Feather v2) Format**: Random-access `Arrow::IPC::FileWriter` and `Arrow::IPC::FileReader` with `"ARROW1"` header/footer magic and FlatBuffers `Footer` block directory.
- **Uniform `Arrow::File::Format` Integration**:
  - `Arrow::IPC::Format` (`name = "ipc"`, extensions `[".arrow", ".ipc", ".feather"]`) for reading metadata, opening lazy projected/limited streams, and writing batches or streams.
  - `Arrow::IPC::FileMetadata` implementing `Arrow::File::Metadata` (schema, total row count, version, and `RecordBatch` block descriptors).
  - `Arrow::IPC::FileBatchStream` implementing `Arrow::BatchStream` for lazy block-by-block reads with column projection, which decompresses and decodes only the projected columns, and `Arrow::Stats::ReadMetrics`.
- **Arrow Flight Wire Helpers**: `encode_schema_message`, `encode_schema_flatbuffer`, `decode_schema_message`, `encode_record_batch_parts`, `decode_record_batch_parts`, and `DirectWritableBuffer` for zero-copy serialization into off-GC buffers.
- **Every Arrow Type**: All integer, floating-point (including Float16), decimal (32 to 256 bits), date, time, timestamp, duration, interval, string, and binary types, FixedSizeBinary, List, ListView, FixedSizeList, Struct, Map, sparse and dense Union, RunEndEncoded, and Dictionary, nested in any way. Names, nullability, and metadata of nested fields are kept, so extension types survive. The 64-bit layouts (LargeUtf8, LargeBinary, LargeList, LargeListView) are read as the 32-bit types.
- **Dictionaries**: Reads and writes dictionary-encoded columns with any index type, including shared and nested dictionaries, delta batches, and replacement batches in streams.
- **Compressed Bodies**: Reads and writes LZ4 frame and ZSTD bodies, and verifies the checksums of both. Also reads the compressed files of Arrow 0.17, which marked them differently.
- **Other Machines and Versions**: Reads big-endian streams and files, and metadata versions 4 (Arrow 0.8) and 5. Always writes version 5, little-endian. Feather V1 files are not Arrow IPC and raise `Arrow::UnsupportedError`.
- **Message API**: `Arrow::IPC::MessageEncoder` and `Arrow::IPC::MessageDecoder` handle schema, dictionary, and batch messages one at a time, for transports with their own framing such as Arrow Flight.

## Limits and errors

- `DataType` cannot hold a name other than `entries`, or metadata, for the entries of a map, nor metadata of dictionary values; both are dropped.
- Everything read is checked, so that no value points outside its buffers. That includes the prefix and padding of string views.
- A column larger than `Int32::MAX` rows, or a list with more child elements than that, is refused.
- Malformed input and input that ends too early raise an `Arrow::Error`. Other errors of the `IO` you pass in, such as `IO::TimeoutError`, reach you unchanged.
- One batch may hold more than 2 GiB, but one string column at most 2 GiB of data when written.
- `StreamReader` and `FileReader` hold dictionaries between batches, and writers hold them when they write any. Call `#close` when you stop early.
- Threads may share a reader. They must not share a writer, or one `IO` between two readers.

## Requirements

ZSTD needs `libzstd`: `brew install zstd` on macOS, or `apt-get install libzstd-dev` on Debian and Ubuntu.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  arrow-ipc:
    github: arrow-cr/arrow-ipc
    version: ~> 1.0.0
```

Then run `shards install`.

## Quick Example

```crystal
require "arrow-ipc"

schema = Arrow::Schema.new([
  Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
  Arrow::Field.new("name", Arrow::DataType.utf8_view, nullable: true),
])

ids = Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64])
names = Arrow::Utf8ViewArray.from_values(["alice", "bob", "carol"])
batch = Arrow::RecordBatch.new(schema, [ids, names] of Arrow::ColumnArray)

begin
  # 1. Encode and decode an Arrow IPC Stream in memory
  stream_bytes = Arrow::IPC.encode_stream(schema, [batch])
  decoded_schema, decoded_batches = Arrow::IPC.decode_stream(stream_bytes)
  begin
    puts "Stream decoded #{decoded_batches.sum(&.row_count)} rows (#{decoded_schema.fields.map(&.name)})"
  ensure
    decoded_batches.each(&.release)
  end

  # 2. Write and lazily scan an Arrow IPC File (Feather v2) via Arrow::IPC::Format
  format = Arrow::IPC::Format.new
  io = IO::Memory.new
  format.write_batches(io, schema, [batch])

  io.rewind
  meta = format.read_metadata(io)
  puts "File has #{meta.row_count} rows across #{meta.row_group_count} record batch(es)"

  io.rewind
  stream = format.open_stream(io, Arrow::File::ReadOptions.new(projection: [1]))
  begin
    stream.each_batch do |projected|
      begin
        puts "Projected column 0: #{projected.schema.fields[0].name}, rows=#{projected.row_count}"
      ensure
        projected.release
      end
    end
  ensure
    stream.close
  end
ensure
  batch.release
end
```

## Compression and dictionaries

```crystal
options = Arrow::IPC::WriteOptions.new(compression: :zstd)
bytes = Arrow::IPC.encode_stream(schema, [batch], options: options)

# The same options work for files.
File.open("data.arrow", "wb") do |file|
  Arrow::IPC::Format.new(options: options).write_batches(file, schema, [batch])
end
```

Dictionary-encoded columns keep their encoding, as with pyarrow. For readers that do not support dictionaries, `Arrow::IPC::WriteOptions.new(dictionaries: false)` writes the plain values instead.

A stream sends a dictionary again when it changes. With `dictionary_update: :delta` it sends only the added values when the new dictionary extends the old one. Files cannot replace a dictionary, so they always append. Arrow C++ and pyarrow cannot extend a dictionary whose values contain dictionaries themselves: streams send those whole, and a file in which one changes is only readable by other implementations.

## One message at a time

```crystal
encoder = Arrow::IPC::MessageEncoder.new(schema)
decoder = Arrow::IPC::MessageDecoder.new
begin
  decoder.decode(encoder.schema_message.header)
  encoder.encode(batch) do |message|
    # Send message.header and message.body; the receiver then calls:
    if received = decoder.decode(message.header, message.body)
      received.release
    end
  end
ensure
  encoder.close
  decoder.close
end
```

## Testing

```bash
crystal spec
crystal spec --release -Darrow_gc_stress # finds buffers used after they were garbage-collected
```

## License

MIT
