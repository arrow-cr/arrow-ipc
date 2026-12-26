require "./xxh32"

module Arrow
  module IPC
    # Pure-Crystal codec for the LZ4 *frame* format used by Arrow IPC
    # `LZ4_FRAME` compressed bodies.
    #
    # The decoder handles independent and linked blocks, stored blocks, and
    # concatenated and skippable frames, and verifies header, block, and content
    # checksums. The encoder writes one frame of independent blocks without
    # block or content checksums, as Arrow C++ does.
    # :nodoc:
    module LZ4Frame
      extend self

      MAGIC           = 0x184D2204_u32
      SKIPPABLE_MAGIC = 0x184D2A50_u32

      # Largest match distance of the format.
      private MAX_DISTANCE = 65_535
      # The last match must start this many bytes before the end of a block.
      private MATCH_START_LIMIT = 12
      # The last bytes of a block are always literals.
      private LAST_LITERALS = 5
      private MIN_MATCH     = 4
      private MAX_BLOCK     = 4 * 1024 * 1024
      # Magic, FLG, BD, header checksum.
      private HEADER_BYTES = 7

      # Decompresses every frame in `src` into `dst`, which must be exactly the
      # uncompressed size. Raises `Arrow::Error` for corrupt or mis-sized input.
      def decompress_into(src : Bytes, dst : Bytes) : Nil
        decompress_into(src.to_unsafe, src.size.to_i64, dst.to_unsafe, dst.size.to_i64)
      end

      # :ditto:
      def decompress_into(src : Pointer(UInt8), src_size : Int64, dst : Pointer(UInt8), dst_size : Int64) : Nil
        src_end = src + src_size
        dst_end = dst + dst_size
        out_ptr = dst
        while src < src_end
          magic = read_u32(src, src_end)
          src += 4
          if (magic & 0xFFFFFFF0_u32) == SKIPPABLE_MAGIC
            src = advance(src, src_end, 4_i64 + read_u32(src, src_end))
            next
          end
          corrupt("bad magic number") unless magic == MAGIC

          corrupt("truncated header") if src_end - src < 3
          flags = src[0]
          corrupt("unsupported version") unless (flags >> 6) == 1
          block_checksum = flags.bit(4) == 1
          content_checksum = flags.bit(2) == 1
          # FLG, BD, [content size], [dictionary id], header checksum
          descriptor = 2_i64 + (flags.bit(3) == 1 ? 8 : 0) + (flags.bit(0) == 1 ? 4 : 0)
          header_end = advance(src, src_end, descriptor + 1)
          unless ((XXH32.hash(src, descriptor) >> 8) & 0xFF_u32) == src[descriptor]
            corrupt("header checksum mismatch")
          end
          src = header_end

          frame_start = out_ptr
          loop do
            header = read_u32(src, src_end)
            src += 4
            break if header == 0
            size = (header & 0x7FFFFFFF_u32).to_i64
            block_end = advance(src, src_end, size)
            if block_checksum && XXH32.hash(src, size) != read_u32(block_end, src_end)
              corrupt("block checksum mismatch")
            end
            if header.bit(31) == 1
              corrupt("output overflow") if size > dst_end - out_ptr
              src.copy_to(out_ptr, size)
              out_ptr += size
            else
              out_ptr = decode_block(src, block_end, out_ptr, dst_end, frame_start)
            end
            src = block_checksum ? block_end + 4 : block_end
          end
          if content_checksum
            unless XXH32.hash(frame_start, out_ptr - frame_start) == read_u32(src, src_end)
              corrupt("content checksum mismatch")
            end
            src += 4
          end
        end
        corrupt("produced #{out_ptr - dst} bytes, expected #{dst_size}") unless out_ptr == dst_end
      end

      # Largest frame `compress_into` writes for `size` input bytes.
      def compress_bound(size : Int64) : Int64
        blocks = (size + MAX_BLOCK - 1) // MAX_BLOCK
        # The last 16 are room for `wild_copy`.
        size + size // 255 + 16 + blocks * 4 + HEADER_BYTES + 4 + 16
      end

      # Compresses `size` bytes at `src` into one frame at `dst`, which must have
      # room for `compress_bound(size)` bytes. Returns the frame size.
      def compress_into(src : Pointer(UInt8), size : Int64, dst : Pointer(UInt8)) : Int64
        class_id = case size
                   when ..65_536    then 4_u8
                   when ..262_144   then 5_u8
                   when ..1_048_576 then 6_u8
                   else                  7_u8
                   end
        write_u32(dst, MAGIC)
        dst[4] = 0x60_u8 # Version 1, independent blocks.
        dst[5] = class_id << 4
        dst[6] = ((XXH32.hash(dst + 4, 2_i64) >> 8) & 0xFF_u32).to_u8!
        pos = dst + HEADER_BYTES

        table = uninitialized UInt32[4096]
        offset = 0_i64
        while offset < size
          block_size = Math.min(size - offset, MAX_BLOCK.to_i64).to_i32
          Intrinsics.memset(table.to_unsafe.as(Void*), 0_u8, 4096_u64 * 4, false)
          written = encode_block(src + offset, block_size, pos + 4, table.to_unsafe)
          if written < block_size
            write_u32(pos, written.to_u32)
          else
            write_u32(pos, block_size.to_u32 | 0x80000000_u32)
            (src + offset).copy_to(pos + 4, block_size)
            written = block_size
          end
          pos += 4 + written
          offset += block_size
        end
        write_u32(pos, 0_u32)
        pos + 4 - dst
      end

      private def corrupt(reason : String) : NoReturn
        raise Error.new("Corrupt LZ4 frame in Arrow IPC body: #{reason}")
      end

      private def read_u32(src : Pointer(UInt8), src_end : Pointer(UInt8)) : UInt32
        corrupt("truncated") if src_end - src < 4
        IO::ByteFormat::LittleEndian.decode(UInt32, Bytes.new(src, 4))
      end

      private def advance(src : Pointer(UInt8), src_end : Pointer(UInt8), count : Int64) : Pointer(UInt8)
        corrupt("truncated") if count > src_end - src
        src + count
      end

      private def write_u32(dst : Pointer(UInt8), value : UInt32) : Nil
        IO::ByteFormat::LittleEndian.encode(value, Bytes.new(dst, 4))
      end

      # Decodes one LZ4 block to `out_ptr`; returns the new write position.
      # Matches may reach back to `window` (linked blocks).
      private def decode_block(
        src : Pointer(UInt8),
        src_end : Pointer(UInt8),
        out_ptr : Pointer(UInt8),
        out_end : Pointer(UInt8),
        window : Pointer(UInt8),
      ) : Pointer(UInt8)
        # Inside these limits a token without extended lengths needs no bounds
        # checks: at most 14 literals and 18 match bytes, copied in 16-byte steps.
        # The addresses may precede the buffers, so compare them as integers.
        fast_src = src_end.address.to_i64! &- 18
        fast_out = out_end.address.to_i64! &- 48

        while true
          corrupt("truncated block") if src >= src_end
          token = src.value.to_u32!
          src += 1
          literals = (token >> 4).to_i64!
          length = (token & 0x0F_u32).to_i64!

          if literals != 15 && src.address.to_i64! <= fast_src && out_ptr.address.to_i64! <= fast_out
            copy16(out_ptr, src)
            src += literals
            out_ptr += literals
          else
            if literals == 15
              extra, src = read_length(src, src_end)
              literals += extra
            end
            corrupt("literal overflow") if literals > src_end - src || literals > out_end - out_ptr
            if src_end - src >= literals + 16 && out_end - out_ptr >= literals + 16
              wild_copy(out_ptr, src, literals)
            else
              Intrinsics.memcpy(out_ptr.as(Void*), src.as(Void*), literals.to_u64!, false)
            end
            src += literals
            out_ptr += literals
            return out_ptr if src == src_end # The last sequence has literals only.
            corrupt("truncated match") if src_end - src < 2
          end

          distance = src[0].to_i64! | (src[1].to_i64! << 8)
          src += 2
          corrupt("bad match distance") if distance == 0 || distance > out_ptr - window
          from = out_ptr - distance

          if length == 15
            extra, src = read_length(src, src_end)
            length += extra
          elsif distance >= 16 && out_end - out_ptr >= 32
            copy16(out_ptr, from)
            copy2(out_ptr + 16, from + 16)
            out_ptr += length + MIN_MATCH
            next
          end
          length += MIN_MATCH
          corrupt("match overflow") if length > out_end - out_ptr

          if distance >= 16 && out_end - out_ptr >= length + 16
            wild_copy(out_ptr, from, length)
          else
            copy_overlapping(out_ptr, from, distance, length)
          end
          out_ptr += length
        end
      end

      @[AlwaysInline]
      private def copy16(dst : Pointer(UInt8), src : Pointer(UInt8)) : Nil
        Intrinsics.memmove(dst.as(Void*), src.as(Void*), 16_u64, false)
      end

      @[AlwaysInline]
      private def copy2(dst : Pointer(UInt8), src : Pointer(UInt8)) : Nil
        Intrinsics.memmove(dst.as(Void*), src.as(Void*), 2_u64, false)
      end

      # Copies in 16-byte steps, writing up to 15 bytes past `length`.
      @[AlwaysInline]
      private def wild_copy(dst : Pointer(UInt8), src : Pointer(UInt8), length : Int64) : Nil
        stop = dst + length
        while true
          copy16(dst, src)
          dst += 16
          src += 16
          break if dst >= stop
        end
      end

      # Repeats the `distance` bytes at `from`; each pass doubles the pattern.
      private def copy_overlapping(dst : Pointer(UInt8), from : Pointer(UInt8), distance : Int64, length : Int64) : Nil
        copied = 0_i64
        available = distance
        while copied < length
          chunk = Math.min(available, length - copied)
          Intrinsics.memcpy((dst + copied).as(Void*), from.as(Void*), chunk.to_u64!, false)
          copied += chunk
          available += chunk
        end
      end

      @[AlwaysInline]
      private def read_length(src : Pointer(UInt8), src_end : Pointer(UInt8)) : {Int64, Pointer(UInt8)}
        total = 0_i64
        while true
          corrupt("truncated length") if src >= src_end
          byte = src.value
          src += 1
          total &+= byte
          return {total, src} unless byte == 255
        end
      end

      # Encodes one independent block; returns its size, at most
      # `size + size // 255 + 16`. `table` maps hashes to positions in `src`.
      private def encode_block(
        src : Pointer(UInt8),
        size : Int32,
        dst : Pointer(UInt8),
        table : Pointer(UInt32),
      ) : Int32
        out_ptr = dst
        anchor = 0
        if size > MATCH_START_LIMIT
          last_start = size - MATCH_START_LIMIT
          match_end = size - LAST_LITERALS
          pos = 1
          while true
            # Search, skipping faster the longer nothing matches.
            attempts = 64
            candidate = 0
            found = false
            while pos <= last_start
              word = load_u64(src + pos)
              slot = hash(word)
              candidate = table[slot].to_i32!
              table[slot] = pos.to_u32!
              if pos &- candidate <= MAX_DISTANCE && load_u32(src + candidate) == word.to_u32!
                found = true
                break
              end
              pos &+= attempts >> 6
              attempts &+= 1
            end
            break unless found

            while pos > anchor && candidate > 0 && src[pos &- 1] == src[candidate &- 1]
              pos &-= 1
              candidate &-= 1
            end
            matched = MIN_MATCH + common_length(src, pos + MIN_MATCH, candidate + MIN_MATCH, match_end)
            out_ptr = emit_token(out_ptr, pos &- anchor, Math.min(matched &- MIN_MATCH, 15))
            if pos &+ 16 <= size
              wild_copy(out_ptr, src + anchor, (pos &- anchor).to_i64!)
            else
              (src + anchor).copy_to(out_ptr, pos &- anchor)
            end
            out_ptr += pos &- anchor
            distance = pos - candidate
            out_ptr[0] = distance.to_u8!
            out_ptr[1] = (distance >> 8).to_u8!
            out_ptr += 2
            out_ptr = emit_length(out_ptr, matched - MIN_MATCH - 15) if matched - MIN_MATCH >= 15

            pos += matched
            anchor = pos
            break if pos > last_start
            table[hash(load_u64(src + pos - 2))] = (pos - 2).to_u32!
          end
        end
        out_ptr = emit_token(out_ptr, size - anchor, 0)
        (src + anchor).copy_to(out_ptr, size - anchor)
        (out_ptr - dst).to_i32 + size - anchor
      end

      # Hashes the first 5 of the 8 bytes in `word` to 12 bits. Five find fewer but
      # longer matches than four, which is faster to encode and to decode.
      @[AlwaysInline]
      private def hash(word : UInt64) : UInt64
        ((word << 24) &* 889_523_592_379_u64) >> 52
      end

      # Number of equal bytes at `pos` and `candidate`, stopping at `limit`.
      @[AlwaysInline]
      private def common_length(src : Pointer(UInt8), pos : Int32, candidate : Int32, limit : Int32) : Int32
        start = pos
        while pos + 8 <= limit
          diff = load_u64(src + pos) ^ load_u64(src + candidate)
          return pos - start + (diff.trailing_zeros_count >> 3).to_i32! unless diff == 0
          pos += 8
          candidate += 8
        end
        while pos < limit && src[pos] == src[candidate]
          pos += 1
          candidate += 1
        end
        pos - start
      end

      # Writes a token for `count` literals with `match_code` in its low bits.
      @[AlwaysInline]
      private def emit_token(out_ptr : Pointer(UInt8), count : Int32, match_code : Int32) : Pointer(UInt8)
        out_ptr.value = ((Math.min(count, 15) << 4) | match_code).to_u8!
        out_ptr += 1
        count >= 15 ? emit_length(out_ptr, count &- 15) : out_ptr
      end

      @[AlwaysInline]
      private def emit_length(out_ptr : Pointer(UInt8), rest : Int32) : Pointer(UInt8)
        while rest >= 255
          out_ptr.value = 255_u8
          out_ptr += 1
          rest -= 255
        end
        out_ptr.value = rest.to_u8!
        out_ptr + 1
      end

      # Unaligned load. Byte order does not matter for hashing and equality.
      @[AlwaysInline]
      private def load_u32(ptr : Pointer(UInt8)) : UInt32
        value = uninitialized UInt32
        Intrinsics.memcpy(pointerof(value).as(Void*), ptr.as(Void*), 4_u64, false)
        value
      end

      # Little-endian unaligned load, so trailing zeros count leading equal bytes.
      @[AlwaysInline]
      private def load_u64(ptr : Pointer(UInt8)) : UInt64
        IO::ByteFormat::LittleEndian.decode(UInt64, Bytes.new(ptr, 8))
      end
    end
  end
end
