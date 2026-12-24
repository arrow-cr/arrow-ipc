# arrow-ipc

Pure-Crystal Apache Arrow IPC Stream Format and Arrow IPC File (Feather v2, `.arrow`/`.ipc`/`.feather`) encoder and decoder using `flatbuffers.cr` (`Arrow::IPC`).

Part of the [arrow-cr](https://github.com/arrow-cr) workspace.

## Features

- **Arrow IPC Stream Format**: `Arrow::IPC::StreamWriter`, `Arrow::IPC::StreamReader`, and one-shot `Arrow::IPC.encode_stream` / `Arrow::IPC.decode_stream` implementing official v5 encapsulated framing (`0xFFFFFFFF` continuation marker, 8-byte aligned FlatBuffers metadata and body buffers, EOS terminator).
- **Arrow IPC File (Feather v2) Format**: Random-access `Arrow::IPC::FileWriter` and `Arrow::IPC::FileReader` with `"ARROW1"` header/footer magic and FlatBuffers `Footer` block directory.
- **Uniform `Arrow::File::Format` Integration**:
  - `Arrow::IPC::Format` (`name = "ipc"`, extensions `[".arrow", ".ipc", ".feather"]`) for reading metadata, opening lazy projected/limited streams, and writing batches or streams.
  - `Arrow::IPC::FileMetadata` implementing `Arrow::File::Metadata` (schema, total row count, version, and `RecordBatch` block descriptors).
  - `Arrow::IPC::FileBatchStream` implementing `Arrow::BatchStream` for lazy block-by-block reads with column projection and `Arrow::Stats::ReadMetrics`.
- **Arrow Flight Wire Helpers**: `encode_schema_message`, `encode_schema_flatbuffer`, `decode_schema_message`, `encode_record_batch_parts`, `decode_record_batch_parts`, and `DirectWritableBuffer` for zero-copy serialization into off-GC buffers.
- **Broad Type Coverage**: Null, Boolean, Int8–Int64, UInt8–UInt64, Float32/Float64, Utf8/LargeUtf8/Utf8View, Binary/LargeBinary/BinaryView, Date32, Timestamp (s/ms/us/ns with timezone), Duration, Decimal128, List, Struct, Map, and unpacked Dictionary arrays.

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

## Testing

```bash
crystal spec
```

## License

MIT
