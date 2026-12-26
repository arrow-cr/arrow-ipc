require "./spec_helper"
require "./support/gold_fixtures"
require "file_utils"

include Arrow

private def build_format_test_batches(pool : MemoryPool) : {Schema, Array(RecordBatch)}
  schema = Schema.new([
    Field.new("id", DataType.int64, nullable: false),
    Field.new("name", DataType.utf8_view, nullable: true),
    Field.new("score", DataType.float64, nullable: true),
  ])

  b1 = RecordBatch.new(schema, [
    Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool).as(ColumnArray),
    Utf8ViewArray.from_nullable(["alice", nil, "charlie-long-string"], pool: pool).as(ColumnArray),
    Float64Array.from_nullable([10.5, 20.0, nil], pool: pool).as(ColumnArray),
  ])

  b2 = RecordBatch.new(schema, [
    Int64Array.from_values([4_i64, 5_i64], pool: pool).as(ColumnArray),
    Utf8ViewArray.from_nullable(["dave", "eve"], pool: pool).as(ColumnArray),
    Float64Array.from_nullable([40.25, 50.75], pool: pool).as(ColumnArray),
  ])

  {schema, [b1, b2]}
end

describe Arrow::IPC::Format do
  it "registers with Arrow::File::Registry by name and extensions (.arrow, .ipc, .feather)" do
    fmt = IPC::Format.new
    fmt.is_a?(Arrow::File::Format).should be_true
    fmt.name.should eq("ipc")
    fmt.file_extensions.should eq([".arrow", ".ipc", ".feather"])

    reg = Arrow::File::Registry.new
    reg.register(fmt)

    reg.names.should eq(["ipc"])
    reg.for_name?("ipc").should be(fmt)
    reg.for_name?("IPC").should be(fmt)
    reg.for_path?("s3://bucket/part-000.arrow?version=1").should be(fmt)
    reg.for_path?("/tmp/table.ipc").should be(fmt)
    reg.for_path?("C:\\data\\dataset.FEATHER#frag").should be(fmt)
    reg.for_path?("/tmp/table.parquet").should be_nil
  end

  it "round-trips write_batches, read_metadata, read_all, and write_stream with zero MemoryPool leaks" do
    with_checked_pool do |pool|
      schema, batches = build_format_test_batches(pool)
      fmt = IPC::Format.new(pool)

      io = IO::Memory.new
      begin
        fmt.write_batches(io, schema, batches)
      ensure
        batches.each(&.release)
      end

      # Verify Arrow::File::Metadata interface
      io.rewind
      meta = fmt.read_metadata(io)
      meta.is_a?(Arrow::File::Metadata).should be_true
      meta.schema.fields.map(&.name).should eq(["id", "name", "score"])
      meta.row_count.should eq(5_i64)
      meta.row_group_count.should eq(2)
      meta.version.should eq(IPC::METADATA_VERSION_V5)
      meta.record_batches.size.should eq(2)

      # Verify read_all + metrics
      metrics = Arrow::Stats::ReadMetrics.new
      opts = Arrow::File::ReadOptions.new(pool: pool, metrics: metrics)
      decoded = fmt.read_all(io, opts)
      begin
        decoded.size.should eq(2)
        decoded[0][0].as(Int64Array).to_a.should eq([1_i64, 2_i64, 3_i64])
        decoded[0][1].as(Utf8ViewArray).to_a.should eq(["alice", nil, "charlie-long-string"])
        decoded[0][2].as(Float64Array).to_a.should eq([10.5, 20.0, nil])
        decoded[1][0].as(Int64Array).to_a.should eq([4_i64, 5_i64])
        decoded[1][1].as(Utf8ViewArray).to_a.should eq(["dave", "eve"])
        decoded[1][2].as(Float64Array).to_a.should eq([40.25, 50.75])
      ensure
        decoded.each(&.release)
      end

      metrics.files_total.should eq(1_i64)
      metrics.files_pruned.should eq(0_i64)
      metrics.files_read.should eq(1_i64)
      metrics.row_groups_read.should eq(2_i64)
      metrics.rows_read.should eq(5_i64)
      metrics.bytes_read.should be > 0_i64

      # Verify write_stream from open_stream releases all streamed batches
      io2 = IO::Memory.new
      src_stream = fmt.open_stream(io, Arrow::File::ReadOptions.new(pool: pool))
      written_rows = begin
        fmt.write_stream(io2, src_stream)
      ensure
        src_stream.close
      end
      written_rows.should eq(5_i64)

      meta2 = fmt.read_metadata(io2)
      meta2.row_count.should eq(5_i64)
      meta2.row_group_count.should eq(2)
    end
  end

  it "supports column projection, row limits, cancellation, and AlwaysFalse predicate pruning" do
    with_checked_pool do |pool|
      schema, batches = build_format_test_batches(pool)
      fmt = IPC::Format.new(pool)

      io = IO::Memory.new
      begin
        fmt.write_batches(io, schema, batches)
      ensure
        batches.each(&.release)
      end

      # Column projection (reordered subset)
      proj_opts = Arrow::File::ReadOptions.new(projection: [2, 0], pool: pool)
      proj_batches = fmt.read_all(io, proj_opts)
      begin
        proj_batches.size.should eq(2)
        proj_batches[0].schema.fields.map(&.name).should eq(["score", "id"])
        proj_batches[0][0].as(Float64Array).to_a.should eq([10.5, 20.0, nil])
        proj_batches[0][1].as(Int64Array).to_a.should eq([1_i64, 2_i64, 3_i64])
        proj_batches[1][0].as(Float64Array).to_a.should eq([40.25, 50.75])
        proj_batches[1][1].as(Int64Array).to_a.should eq([4_i64, 5_i64])
      ensure
        proj_batches.each(&.release)
      end

      # Limit slicing across batch boundary (limit = 4 out of 5 rows)
      lim_metrics = Arrow::Stats::ReadMetrics.new
      lim_opts = Arrow::File::ReadOptions.new(projection: [0], limit: 4_i64, pool: pool, metrics: lim_metrics)
      lim_batches = fmt.read_all(io, lim_opts)
      begin
        ids = [] of Int64
        lim_batches.each do |b|
          b.schema.fields.map(&.name).should eq(["id"])
          b[0].as(Int64Array).to_a.each { |v| ids << v.not_nil! }
        end
        ids.should eq([1_i64, 2_i64, 3_i64, 4_i64])
      ensure
        lim_batches.each(&.release)
      end
      lim_metrics.rows_read.should eq(4_i64)

      # Limit = 0 returns EmptyBatchStream with projected schema and reads 0 files
      zero_metrics = Arrow::Stats::ReadMetrics.new
      zero_stream = fmt.open_stream(io, Arrow::File::ReadOptions.new(projection: [1], limit: 0_i64, pool: pool, metrics: zero_metrics))
      begin
        zero_stream.schema.fields.map(&.name).should eq(["name"])
        zero_stream.next_batch.should be_nil
      ensure
        zero_stream.close
      end
      zero_metrics.files_total.should eq(1_i64)
      zero_metrics.files_read.should eq(0_i64)
      zero_metrics.rows_read.should eq(0_i64)

      # AlwaysFalse predicate prunes file in preflight_stream
      prune_metrics = Arrow::Stats::ReadMetrics.new
      prune_opts = Arrow::File::ReadOptions.new(
        projection: [0],
        predicates: [Arrow::Predicate.always_false],
        pool: pool,
        metrics: prune_metrics,
      )
      pruned = fmt.read_all(io, prune_opts)
      pruned.should be_empty
      prune_metrics.files_total.should eq(1_i64)
      prune_metrics.files_pruned.should eq(1_i64)
      prune_metrics.files_read.should eq(0_i64)
      prune_metrics.rows_read.should eq(0_i64)

      # Pre-cancelled token returns empty stream immediately
      pre_cancel = Arrow::CancellationToken.new
      pre_cancel.cancel
      cancel_metrics = Arrow::Stats::ReadMetrics.new
      cancelled = fmt.read_all(io, Arrow::File::ReadOptions.new(pool: pool, cancellation: pre_cancel, metrics: cancel_metrics))
      cancelled.should be_empty
      cancel_metrics.files_total.should eq(1_i64)
      cancel_metrics.files_read.should eq(0_i64)

      # Mid-stream cooperative cancellation stops after first batch without leaking
      mid_cancel = Arrow::CancellationToken.new
      mid_metrics = Arrow::Stats::ReadMetrics.new
      stream = fmt.open_stream(io, Arrow::File::ReadOptions.new(pool: pool, cancellation: mid_cancel, metrics: mid_metrics))
      begin
        first = stream.next_batch.not_nil!
        begin
          first.row_count.should eq(3)
        ensure
          first.release
        end
        mid_cancel.cancel
        stream.next_batch.should be_nil
      ensure
        stream.close
      end
      mid_metrics.rows_read.should eq(3_i64)
      mid_metrics.row_groups_read.should eq(1_i64)
    end
  end

  it "decodes projected columns alone, wherever they are" do
    pool = Arrow::MemoryPool.new
    options = [
      Arrow::IPC::WriteOptions.new,
      Arrow::IPC::WriteOptions.new(compression: :lz4_frame, dictionaries: false),
      Arrow::IPC::WriteOptions.new(compression: :zstd),
    ]
    GoldFixtures.each_pair do |name, _, little|
      schema, batches = Arrow::IPC.decode_stream(little, pool)
      options.each do |option|
        io = IO::Memory.new
        Arrow::IPC::FileWriter.write_file(io, schema, batches, pool, option)
        footer = Arrow::IPC::FileReader.read_footer(io)
        written = Arrow::IPC::FileReader.read_file(io, pool)[1]
        last = schema.size - 1
        projections = (0..last).map { |i| [i] }.to_a << (0..last).to_a.reverse! << [last, 0, last] << [] of Int32
        # A schema that was not read from a file does not tell where columns end.
        plain = Arrow::IPC::Footer.new(footer.version, Arrow::Schema.new(footer.schema.fields), footer.dictionaries, footer.record_batches)
        projections.map { |projection| {footer, projection} }.push({plain, [last]}).each do |source, projection|
          next if source.schema.same?(plain.schema) && !footer.dictionaries.empty?
          stream = Arrow::IPC::FileBatchStream.new(io, source, projection, pool)
          got = stream.collect_batches
          stream.close
          got.size.should eq(batches.size)
          got.zip(written) do |batch, whole|
            batch.row_count.should eq(whole.row_count)
            batch.columns.zip(projection) do |column, i|
              {name, projection, column.value_equal?(whole[i])}.should eq({name, projection, true})
            end
          end
          got.each(&.release)
        end
        written.each(&.release)
      end
      batches.each(&.release)
    end
    pool.trim_cache
    pool.used_bytes.should eq(0)
  end

  it "leaves columns that are not projected alone" do
    pool = Arrow::MemoryPool.new
    columns = [Arrow::Int64Array.from_values([1_i64] * 100, pool: pool), Arrow::Int64Array.from_values([2_i64] * 100, pool: pool)] of Arrow::ColumnArray
    schema = Arrow::Schema.new([Arrow::Field.new("a", Arrow::DataType.int64), Arrow::Field.new("b", Arrow::DataType.int64)])
    batch = Arrow::RecordBatch.new(schema, columns)
    io = IO::Memory.new
    format = Arrow::IPC::Format.new(pool, Arrow::IPC::WriteOptions.new(compression: :zstd))
    format.write_batches(io, schema, [batch])
    batch.release
    # Damages the first compressed buffer behind its length.
    magic = Bytes[0x28, 0xb5, 0x2f, 0xfd]
    bytes = io.to_slice
    bytes[(0..).find! { |i| bytes[i, 4] == magic }] = 0
    got = format.read_all(IO::Memory.new(bytes), Arrow::File::ReadOptions.new(projection: [1], pool: pool))
    got[0]["b"].as(Arrow::Int64Array).to_a.should eq([2_i64] * 100)
    got.each(&.release)
    expect_raises(Arrow::Error) { format.read_all(IO::Memory.new(bytes), Arrow::File::ReadOptions.new(projection: [0], pool: pool)) }
    pool.trim_cache
    pool.used_bytes.should eq(0)
  end

  it "names Feather V1 files as what they are" do
    expect_raises(Arrow::UnsupportedError, "Feather V1") do
      Arrow::IPC::FileReader.read_footer(IO::Memory.new("FEA1#{"\0" * 32}FEA1"))
    end
  end

  it "reads metadata and streams from a real File IO and wraps corrupt FlatBuffers in Arrow::Error" do
    with_checked_pool do |pool|
      schema, batches = build_format_test_batches(pool)
      fmt = IPC::Format.new(pool)

      tmp_path = ::File.tempname("arrow_ipc_format", ".arrow")
      begin
        ::File.open(tmp_path, "wb") do |f|
          begin
            fmt.write_batches(f, schema, batches)
          ensure
            batches.each(&.release)
          end
        end

        ::File.open(tmp_path, "rb") do |f|
          meta = fmt.read_metadata(f)
          meta.row_count.should eq(5_i64)
          meta.row_group_count.should eq(2)

          decoded = fmt.read_all(f, Arrow::File::ReadOptions.new(projection: [0, 1], limit: 2_i64, pool: pool))
          begin
            decoded.size.should eq(1)
            decoded[0][0].as(Int64Array).to_a.should eq([1_i64, 2_i64])
            decoded[0][1].as(Utf8ViewArray).to_a.should eq(["alice", nil])
          ensure
            decoded.each(&.release)
          end
        end
      ensure
        FileUtils.rm_rf(tmp_path)
      end

      # Corrupt FlatBuffers footer must raise Arrow::Error (wrapped from ::FlatBuffers::Error)
      corrupt = IO::Memory.new
      corrupt.write(IPC::FILE_HEADER_MAGIC)
      corrupt.write(Bytes[0xFF_u8, 0xFF_u8, 0xFF_u8, 0xFF_u8, 0x00_u8, 0x00_u8, 0x00_u8, 0x00_u8])
      corrupt.write_bytes(8_i32, IO::ByteFormat::LittleEndian)
      corrupt.write(IPC::FILE_MAGIC)
      expect_raises(Arrow::Error) do
        fmt.read_metadata(corrupt)
      end
    end
  end
end
