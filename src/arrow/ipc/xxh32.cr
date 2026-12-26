module Arrow
  module IPC
    # One-shot XXH32, the checksum of the LZ4 frame format.
    # :nodoc:
    module XXH32
      extend self

      private P1 = 0x9E3779B1_u32
      private P2 = 0x85EBCA77_u32
      private P3 = 0xC2B2AE3D_u32
      private P4 = 0x27D4EB2F_u32
      private P5 = 0x165667B1_u32

      # Hashes `size` bytes at `ptr` with seed 0.
      def hash(ptr : Pointer(UInt8), size : Int64) : UInt32
        stop = ptr + size
        if size >= 16
          v1 = P1 &+ P2
          v2 = P2
          v3 = 0_u32
          v4 = 0_u32 &- P1
          limit = stop - 16
          while ptr <= limit
            v1 = round(v1, read_u32(ptr))
            v2 = round(v2, read_u32(ptr + 4))
            v3 = round(v3, read_u32(ptr + 8))
            v4 = round(v4, read_u32(ptr + 12))
            ptr += 16
          end
          h = v1.rotate_left(1) &+ v2.rotate_left(7) &+ v3.rotate_left(12) &+ v4.rotate_left(18)
        else
          h = P5
        end
        h &+= size.to_u32!

        while stop - ptr >= 4
          h = (h &+ read_u32(ptr) &* P3).rotate_left(17) &* P4
          ptr += 4
        end
        while ptr < stop
          h = (h &+ ptr.value.to_u32 &* P5).rotate_left(11) &* P1
          ptr += 1
        end

        h = (h ^ (h >> 15)) &* P2
        h = (h ^ (h >> 13)) &* P3
        h ^ (h >> 16)
      end

      @[AlwaysInline]
      private def round(acc : UInt32, input : UInt32) : UInt32
        (acc &+ input &* P2).rotate_left(13) &* P1
      end

      @[AlwaysInline]
      private def read_u32(ptr : Pointer(UInt8)) : UInt32
        IO::ByteFormat::LittleEndian.decode(UInt32, Bytes.new(ptr, 4))
      end
    end
  end
end
