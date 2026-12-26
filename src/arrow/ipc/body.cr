require "arrow-array"

module Arrow
  module IPC
    # The body of one IPC message. Lengths are 64-bit because a body may exceed
    # the 2 GiB a `Bytes` can describe.
    #
    # When `#owner` is set, the bytes live in pool memory and decoded columns
    # share them. Otherwise they belong to the caller and are copied.
    # :nodoc:
    struct Body
      getter ptr : Pointer(UInt8)
      getter size : Int64
      getter owner : Arrow::AlignedBuffer?

      def initialize(@ptr : Pointer(UInt8), @size : Int64, @owner : Arrow::AlignedBuffer? = nil)
      end

      def self.new(bytes : Bytes) : Body
        new(bytes.to_unsafe, bytes.size.to_i64)
      end

      def self.new(owner : Arrow::AlignedBuffer) : Body
        new(owner.data_ptr, owner.byte_length, owner)
      end

      # Returns the buffer `meta` describes, checking that it lies inside the body.
      def slice(meta : BufferMeta) : Body
        return Body.new(@ptr, 0_i64, @owner) if meta.length == 0
        if meta.offset < 0 || meta.length < 0 || meta.offset > @size || meta.length > @size - meta.offset
          raise Error.new("Arrow IPC buffer at offset #{meta.offset} of length #{meta.length} out of bounds for body size #{@size}")
        end
        Body.new(@ptr + meta.offset, meta.length, @owner)
      end

      # Returns the `length` bytes from `offset` as a pool buffer that the caller
      # must release: shared when the body owns its memory and the address suits
      # values of `alignment` bytes, otherwise copied.
      def to_buffer(length : Int64, alignment : Int32, pool : Arrow::MemoryPool, offset : Int64 = 0_i64) : Arrow::AlignedBuffer
        if length > 0 && (owner = @owner) && (@ptr + offset).address % alignment == 0
          return owner.slice((@ptr + offset) - owner.data_ptr, length)
        end
        buffer = Arrow::AlignedBuffer.allocate(length, pool: pool, zero: false)
        (@ptr + offset).copy_to(buffer.data_ptr, length) if length > 0
        buffer
      ensure
        Arrow.keep_alive(@owner)
      end
    end
  end
end
