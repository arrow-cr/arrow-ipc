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
    # one record batch block at a time with optional column projection and metrics. Columns that
    # are not projected are neither decompressed nor decoded.
    #
    # Threads may share one stream: each call to `#next_batch` returns a different batch.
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

      @reader : FileReader
      @io : IO
      @footer : Footer
      @projection : Projection?
      @pool : Arrow::MemoryPool
      @metrics : Arrow::Stats::ReadMetrics?
      @batch_idx : Int32 = 0
      # Number of callers reading a block.
      @reading : Int32 = 0
      @closed : Bool = false
      @error : Exception? = nil
      @lock = Sync::Mutex.new

      # Creates a lazy batch stream over `io` using parsed `footer`, optional
      # column `projection`, memory `pool`, and `metrics` collector.
      def initialize(
        @io : IO,
        @footer : Footer,
        projection : Array(Int32)? = nil,
        @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        @metrics : Arrow::Stats::ReadMetrics? = nil,
      )
        @reader = FileReader.new(@io, @footer)
        @projection = projection.try { |columns| Projection.new(@footer.schema, columns) }
        @schema = @projection.try(&.schema) || @footer.schema
      end

      def next_batch : Arrow::RecordBatch?
        idx = claim_block || return nil
        block = @footer.record_batches[idx]
        begin
          batch = @reader.read_batch(idx, @pool, @projection)
        rescue ex
          close_reader_if_idle do
            @error ||= ex
            @reading -= 1
          end
          raise ex
        else
          close_reader_if_idle { @reading -= 1 }
        end
        @metrics.try do |m|
          m.record_row_groups_read
          m.record_bytes_read(block.metadata_length.to_i64 + block.body_length)
        end
        batch
      end

      # Takes the index of the next block, or `nil` when none is left.
      private def claim_block : Int32?
        err = nil
        idx = @lock.synchronize do
          if e = @error
            err = e
            next nil
          end
          return nil if @closed || @batch_idx >= @footer.record_batches.size
          i = @batch_idx
          @batch_idx += 1
          @reading += 1
          i
        end
        raise err if err
        idx
      end

      # Stops handing out batches. Batches being read by other callers are still completed.
      def close : Nil
        close_reader_if_idle { @closed = true }
      end

      # Releases the dictionaries of the reader once no block is left to read. A read
      # that is still going on would load them again.
      private def close_reader_if_idle(&) : Nil
        idle = @lock.synchronize do
          yield
          @reading == 0 && (@closed || @batch_idx >= @footer.record_batches.size)
        end
        @reader.close if idle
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
      # Compression and dictionary encoding of the files written.
      getter options : WriteOptions

      # Creates an `Arrow::IPC::Format` using `pool`, writing files with `options`.
      def initialize(
        @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        @options : WriteOptions = WriteOptions.new,
      )
      end

      def name : String
        "ipc"
      end

      def file_extensions : Array(String)
        [".arrow", ".ipc", ".feather"]
      end

      def read_metadata(io : IO) : FileMetadata
        IPC.wrap_decode_errors do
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
            rows = rb_tbl.get_i64(0, 0_i64)
            raise Error.new("Invalid Arrow IPC RecordBatch row_count: #{rows}") unless 0 <= rows <= Int32::MAX
            total_rows += rows
          end
          FileMetadata.new(footer, total_rows)
        end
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
        FileWriter.write_file(io, schema, batches, @pool, @options)
      end

      def write_stream(io : IO, stream : Arrow::BatchStream) : Int64
        FileWriter.write_stream(stream, io, @pool, @options)
      end
    end
  end
end
