require "arrow-file"
require "./ipc"

module Arrow
  module IPC
    # Parsed Arrow IPC File (Feather v2) metadata implementing `Arrow::File::Metadata`.
    #
    # ```
    # meta = Arrow::IPC::Format.new.read_metadata(io)
    # puts meta.row_count
    # puts meta.record_batches.size
    # ```
    struct FileMetadata
      include Arrow::File::Metadata

      # Decoded Arrow IPC `Footer`.
      getter footer : Footer
      # Total number of rows across all record batch blocks.
      getter row_count : Int64

      # Creates a `FileMetadata` wrapper around `footer` and precomputed `row_count`.
      def initialize(@footer : Footer, @row_count : Int64)
      end

      # Returns the `Arrow::Schema` from the file footer.
      def schema : Arrow::Schema
        @footer.schema
      end

      # Returns the number of record batch blocks in the file.
      def row_group_count : Int32
        @footer.record_batches.size
      end

      # Returns the Arrow IPC `MetadataVersion` recorded in the file footer.
      def version : Int16
        @footer.version
      end

      # Returns the array of `Block` descriptors for all record batches in the file.
      def record_batches : Array(Block)
        @footer.record_batches
      end
    end

    # Pull-based `Arrow::BatchStream` lazily reading an Apache Arrow IPC File
    # one record batch block at a time with optional column projection and metrics.
    #
    # ```
    # footer = Arrow::IPC::FileReader.read_footer(io)
    # stream = Arrow::IPC::FileBatchStream.new(io, footer, projection: [0])
    # begin
    #   while batch = stream.next_batch
    #     begin
    #       puts batch.row_count
    #     ensure
    #       batch.release
    #     end
    #   end
    # ensure
    #   stream.close
    # end
    # ```
    class FileBatchStream
      include Arrow::BatchStream

      # Output `Arrow::Schema` (projected when a column projection is configured).
      getter schema : Arrow::Schema

      @io : IO
      @footer : Footer
      @projection : Array(Int32)?
      @pool : Arrow::MemoryPool
      @metrics : Arrow::Stats::ReadMetrics?
      @batch_idx : Int32 = 0
      @closed : Bool = false

      # Creates a lazy batch stream over `io` using parsed `footer`, optional
      # column `projection`, memory `pool`, and `metrics` collector.
      def initialize(
        @io : IO,
        @footer : Footer,
        @projection : Array(Int32)? = nil,
        @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        @metrics : Arrow::Stats::ReadMetrics? = nil,
      )
        @schema = if proj = @projection
                    @footer.schema.project(proj)
                  else
                    @footer.schema
                  end
      end

      def next_batch : Arrow::RecordBatch?
        return nil if @closed
        batches = @footer.record_batches
        return nil if @batch_idx >= batches.size

        idx = @batch_idx
        @batch_idx += 1
        block = batches[idx]

        batch = FileReader.read_batch_at(@io, @footer, idx, @pool)
        @metrics.try do |m|
          m.record_row_groups_read
          m.record_bytes_read(block.metadata_length.to_i64 + block.body_length)
        end

        if proj = @projection
          begin
            batch.project_with_schema(proj, @schema)
          ensure
            batch.release
          end
        else
          batch
        end
      end

      def close : Nil
        @closed = true
      end
    end

    # Uniform `Arrow::File::Format` implementation for Apache Arrow IPC File
    # (Feather v2: `.arrow`, `.ipc`, `.feather`) files.
    #
    # ```
    # format = Arrow::IPC::Format.new
    # io = IO::Memory.new
    # format.write_batches(io, schema, [batch])
    #
    # io.rewind
    # meta = format.read_metadata(io)
    # puts meta.row_count
    #
    # io.rewind
    # stream = format.open_stream(io, Arrow::File::ReadOptions.new(projection: [0], limit: 100_i64))
    # begin
    #   stream.each_batch do |b|
    #     b.release
    #   end
    # ensure
    #   stream.close
    # end
    # ```
    class Format
      include Arrow::File::Format

      # Memory pool used for allocating temporary write/read buffers.
      getter pool : Arrow::MemoryPool

      # Creates an `Arrow::IPC::Format` using `pool`.
      def initialize(@pool : Arrow::MemoryPool = Arrow::MemoryPool.default)
      end

      def name : String
        "ipc"
      end

      def file_extensions : Array(String)
        [".arrow", ".ipc", ".feather"]
      end

      def read_metadata(io : IO) : FileMetadata
        footer = FileReader.read_footer(io)
        total_rows = 0_i64
        footer.record_batches.each_with_index do |block, idx|
          if block.metadata_length <= 0
            raise Error.new("Invalid Arrow IPC RecordBatch block #{idx} metadata_length: #{block.metadata_length}")
          end
          meta_bytes = Arrow::File::IOUtils.read_range(io, block.offset, block.metadata_length)
          msg_table = WireCodec.unwrap_message_table(meta_bytes)
          header_type = msg_table.get_u8(1, 0_u8)
          unless header_type == MESSAGE_HEADER_RECORD_BATCH
            raise Error.new("Expected Arrow IPC RecordBatch at block #{idx}, got header_type=#{header_type}")
          end
          rb_tbl = msg_table.get_table(2) || raise Error.new("Arrow IPC RecordBatch block #{idx} missing header table")
          total_rows += rb_tbl.get_i64(0, 0_i64)
        end
        FileMetadata.new(footer, total_rows)
      rescue ex : ::FlatBuffers::Error
        raise Error.new(ex.message, cause: ex)
      end

      def open_stream(io : IO, options : Arrow::File::ReadOptions = Arrow::File::ReadOptions.new) : Arrow::BatchStream
        footer = FileReader.read_footer(io)
        if empty = preflight_stream(footer.schema, options)
          return empty
        end

        options.metrics.try(&.record_files_read)
        inner = FileBatchStream.new(
          io: io,
          footer: footer,
          projection: options.projection,
          pool: options.pool,
          metrics: options.metrics,
        )
        Arrow::File::LimitedBatchStream.new(
          inner: inner,
          limit: options.limit,
          cancellation: options.cancellation,
          metrics: options.metrics,
        )
      end

      def write_batches(io : IO, schema : Arrow::Schema, batches : Array(Arrow::RecordBatch)) : Nil
        FileWriter.write_file(io, schema, batches, @pool)
      end

      def write_stream(io : IO, stream : Arrow::BatchStream) : Int64
        FileWriter.write_stream(stream, io, @pool)
      end
    end
  end
end
