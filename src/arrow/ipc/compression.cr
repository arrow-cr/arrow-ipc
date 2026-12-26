require "zstd"
require "./body"
require "./lz4"
require "./options"

module Arrow
  module IPC
    # Compresses the buffers of Arrow IPC bodies.
    # :nodoc:
    module BodyCompressor
      extend self

      # Returns `segment` as a pool buffer in its wire form: the uncompressed size as
      # Int64, then the frame. A buffer that would not shrink is stored behind the
      # size -1 instead. The caller must release the result.
      def compress(segment : WireCodec::BodySegment, options : WriteOptions, pool : Arrow::MemoryPool) : Arrow::AlignedBuffer
        size = segment.byte_length
        plain : Arrow::AlignedBuffer? = nil
        begin
          src = segment.ptr
          unless segment.kind.raw_bytes?
            plain = Arrow::AlignedBuffer.allocate(IPC.align8(size), pool: pool, zero: false)
            WireCodec.write_segments_to_ptr(plain.data_ptr, [segment])
            src = plain.data_ptr
          end

          bound = options.compression.lz4_frame? ? LZ4Frame.compress_bound(size) : LibZstd.compress_bound(size).to_i64
          target = Arrow::AlignedBuffer.allocate(bound + 8, pool: pool, zero: false)
          begin
            written = if options.compression.lz4_frame?
                        LZ4Frame.compress_into(src, size, target.data_ptr + 8)
                      else
                        zstd(src, size, target.data_ptr + 8, bound, options.compression_level)
                      end
            return store(segment, size, pool) if written + 8 >= size
            IO::ByteFormat::LittleEndian.encode(size, Bytes.new(target.data_ptr, 8))
            target.slice(0, written + 8)
          ensure
            target.release
          end
        ensure
          plain.try(&.release)
        end
      ensure
        Arrow.keep_alive(plain)
      end

      private def store(segment : WireCodec::BodySegment, size : Int64, pool : Arrow::MemoryPool) : Arrow::AlignedBuffer
        target = Arrow::AlignedBuffer.allocate(IPC.align8(size) + 8, pool: pool, zero: false)
        begin
          IO::ByteFormat::LittleEndian.encode(-1_i64, Bytes.new(target.data_ptr, 8))
          WireCodec.write_segments_to_ptr(target.data_ptr + 8, [segment])
          target.slice(0, size + 8)
        ensure
          target.release
        end
      end

      private def zstd(src : Pointer(UInt8), size : Int64, target : Pointer(UInt8), capacity : Int64, level : Int32) : Int64
        written = ::Zstd.with_cctx do |ctx|
          LibZstd.compress_cctx(ctx, target.as(Void*), LibC::SizeT.new(capacity), src.as(Void*), LibC::SizeT.new(size), level)
        end
        unless LibZstd.is_error(written) == 0
          raise Error.new("Arrow IPC could not compress a buffer with ZSTD: #{String.new(LibZstd.get_error_name(written))}")
        end
        written.to_i64
      rescue ex : ::Zstd::Error
        raise Error.new("Arrow IPC could not compress a buffer with ZSTD: #{ex.message}", cause: ex)
      end
    end

    # Decompresses Arrow IPC `BodyCompression` buffers.
    # :nodoc:
    module BodyDecompressor
      extend self

      # `CompressionType::LZ4_FRAME`.
      LZ4_FRAME = 0_i8
      # `CompressionType::ZSTD`.
      ZSTD = 1_i8

      # Most bytes one compressed byte can expand to. Larger claims are corrupt.
      private LZ4_MAX_RATIO  =    255_i64
      private ZSTD_MAX_RATIO = 65_536_i64

      # Returns a pool buffer holding every buffer of `metas` uncompressed, plus
      # their new positions. The caller must release the buffer.
      def decompress(
        body : Body,
        metas : Array(BufferMeta),
        codec : Int8,
        pool : Arrow::MemoryPool,
      ) : {Arrow::AlignedBuffer, Array(BufferMeta)}
        unless codec == LZ4_FRAME || codec == ZSTD
          raise UnsupportedError.new("Unsupported Arrow IPC body compression codec #{codec}")
        end
        # Real writers never share a buffer, and sharing would multiply the output.
        if metas.sum(0_i64, &.length) > body.size
          raise Error.new("Arrow IPC compressed buffers exceed their body of #{body.size} bytes")
        end
        total = 0_i64
        sizes = metas.map do |meta|
          size = uncompressed_size(body, meta, codec)
          total += IPC.align8(size)
          size
        end

        target = Arrow::AlignedBuffer.allocate(total, pool: pool, zero: false)
        begin
          offset = 0_i64
          plain = metas.map_with_index do |meta, i|
            size = sizes[i]
            unless size == 0
              src = body.slice(meta)
              if stored?(src)
                (src.ptr + 8).copy_to(target.data_ptr + offset, size)
              else
                decompress_buffer(codec, src.ptr + 8, src.size - 8, target.data_ptr + offset, size)
              end
            end
            placed = BufferMeta.new(offset, size)
            offset += IPC.align8(size)
            placed
          end
          {target, plain}
        rescue ex
          target.release
          raise ex
        end
      ensure
        Arrow.keep_alive(body)
      end

      private def prefix(buffer : Body) : Int64
        IO::ByteFormat::LittleEndian.decode(Int64, Bytes.new(buffer.ptr, 8))
      end

      # A length prefix of -1 marks a buffer left uncompressed.
      private def stored?(buffer : Body) : Bool
        prefix(buffer) == -1
      end

      private def uncompressed_size(body : Body, meta : BufferMeta, codec : Int8) : Int64
        return 0_i64 if meta.length == 0
        buffer = body.slice(meta)
        raise Error.new("Arrow IPC compressed buffer of #{buffer.size} bytes has no length prefix") if buffer.size < 8
        size = prefix(buffer)
        return buffer.size - 8 if size == -1
        ratio = codec == LZ4_FRAME ? LZ4_MAX_RATIO : ZSTD_MAX_RATIO
        if size < 0 || size // ratio > buffer.size
          raise Error.new("Invalid Arrow IPC uncompressed buffer length: #{size}")
        end
        size
      end

      private def decompress_buffer(codec : Int8, src : Pointer(UInt8), src_size : Int64, dst : Pointer(UInt8), dst_size : Int64) : Nil
        return LZ4Frame.decompress_into(src, src_size, dst, dst_size) if codec == LZ4_FRAME
        begin
          written = ::Zstd.with_dctx do |ctx|
            LibZstd.decompress_dctx(ctx, dst.as(Void*), LibC::SizeT.new(dst_size), src.as(Void*), LibC::SizeT.new(src_size))
          end
        rescue ex : ::Zstd::Error
          raise Error.new("Arrow IPC could not read a ZSTD buffer: #{ex.message}", cause: ex)
        end
        unless LibZstd.is_error(written) == 0
          raise Error.new("Corrupt ZSTD buffer in Arrow IPC body: #{String.new(LibZstd.get_error_name(written))}")
        end
        unless written == dst_size
          raise Error.new("Arrow IPC ZSTD buffer produced #{written} bytes, expected #{dst_size}")
        end
      end
    end
  end
end
