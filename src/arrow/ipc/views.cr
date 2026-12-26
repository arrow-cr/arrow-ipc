require "arrow-array"
require "./body"

module Arrow
  module IPC
    # Builds the 16-byte views of a string or binary column that arrived as offsets
    # (`Int32`, or `Int64` for the large types) and contiguous data.
    # :nodoc:
    struct ViewBuilder(O)
      # Rows handled at a time; those with only long values take a shorter path.
      private CHUNK = 512

      # Bytes of a view's inline data kept for each length up to 12, as the two
      # 64-bit words of the view: length and first 4 bytes, then the other 8. Longer
      # values use `LONG_SLOT`, which keeps only the first word.
      private MASKS = begin
        masks = StaticArray(UInt64, 32).new(UInt64::MAX)
        13.times do |length|
          head = Math.min(length, 4)
          tail = length - head
          masks[length * 2] = head == 4 ? UInt64::MAX : (1_u64 << (32 + head * 8)) - 1
          masks[length * 2 + 1] = tail == 8 ? UInt64::MAX : (1_u64 << (tail * 8)) - 1
        end
        masks[LONG_SLOT * 2 + 1] = 0_u64
        masks
      end
      private LONG_SLOT = 13_i64

      def initialize(
        @offsets : Pointer(UInt8),
        @data : Body,
        @length : Int32,
        @validity : Arrow::ValidityBitmap?,
        @views : Pointer(Arrow::StringView),
      )
      end

      # Fills the views and returns the data buffers they refer to, which the caller
      # must release. Raises `Arrow::Error` for offsets outside the data.
      def build(pool : Arrow::MemoryPool) : Array(Arrow::AlignedBuffer)
        {% if flag?(:big_endian) %}
          return build_windows(pool)
        {% else %}
          return build_windows(pool) if @data.size > Int32::MAX || offset(0) < 0

          outlined = false
          start = 0
          while start < @length
            stop = Math.min(start &+ CHUNK, @length)
            shortest, longest = lengths(start, stop) || return build_windows(pool)
            if shortest > Arrow::StringView::INLINE_MAX_LEN
              fill_long(start, stop)
              outlined = true
            else
              middle = overread_limit(start, stop)
              if longest > Arrow::StringView::INLINE_MAX_LEN
                fill_loading_ahead(start, middle, mixed: true)
              else
                fill_loading_ahead(start, middle, mixed: false)
              end
              fill(middle, stop, 0_i64, 0)
              outlined ||= longest > Arrow::StringView::INLINE_MAX_LEN
            end
            start = stop
          end
          outlined ? [@data.to_buffer(@data.size, 1, pool)] : [] of Arrow::AlignedBuffer
        {% end %}
      ensure
        Arrow.keep_alive(@data, @validity)
      end

      @[AlwaysInline]
      private def offset(index : Int32) : Int64
        value = uninitialized O
        source = @offsets + index.to_i64! &* sizeof(O)
        {% if flag?(:big_endian) %}
          IO::ByteFormat::LittleEndian.decode(O, Bytes.new(source, sizeof(O))).to_i64
        {% else %}
          Intrinsics.memcpy(pointerof(value).as(Void*), source.as(Void*), sizeof(O).to_u64!, false)
          value.to_i64!
        {% end %}
      end

      # Returns where the values of rows `start...stop`, whose offsets do not decrease, begin
      # too close to the end of the data for loading 12 bytes.
      private def overread_limit(start : Int32, stop : Int32) : Int32
        while stop > start && offset(stop &- 1) + 12 > @data.size
          stop &-= 1
        end
        stop
      end

      # Returns the shortest and longest value among rows `start...stop`, or `nil`
      # unless their offsets never decrease and end inside the data.
      private def lengths(start : Int32, stop : Int32) : {Int64, Int64}?
        decreases = O.zero
        shortest = O::MAX
        longest = O.zero
        offsets = @offsets.as(Pointer(O)) + start
        count = (stop &- start).to_u64!
        i = 0_u64
        while i < count
          from = load(offsets + i)
          to = load(offsets + (i &+ 1))
          decreases |= from > to ? O.new(1) : O.zero
          length = to &- from
          shortest = length < shortest ? length : shortest
          longest = length > longest ? length : longest
          i &+= 1
        end
        {shortest.to_i64, longest.to_i64} unless decreases != 0 || offset(stop) > @data.size
      end

      @[AlwaysInline]
      private def load(source : Pointer(O)) : O
        value = uninitialized O
        Intrinsics.memcpy(pointerof(value).as(Void*), source.as(Void*), sizeof(O).to_u64!, false)
        value
      end

      # All ones when row `i` is valid, else zero.
      @[AlwaysInline]
      private def valid_mask(bits : Pointer(UInt8), i : UInt64) : UInt64
        0_u64 &- ((bits[i >> 3] >> (i & 7)) & 1_u8).to_u64!
      end

      private def validity_bits : Pointer(UInt8)
        @validity.try(&.buffer.data_ptr) || Pointer(UInt8).null
      end

      # Fills rows `start...stop`, all longer than fits inline.
      private def fill_long(start : Int32, stop : Int32) : Nil
        bits = validity_bits
        data = @data.ptr
        offsets = @offsets.as(Pointer(O))
        views = @views.as(Pointer(UInt64))
        i = start.to_u64!
        while i < stop
          from = load(offsets + i).to_i64!
          to = load(offsets + (i &+ 1)).to_i64!
          prefix = uninitialized UInt32
          Intrinsics.memcpy(pointerof(prefix).as(Void*), (data + from).as(Void*), 4_u64, false)
          valid = bits.null? ? UInt64::MAX : valid_mask(bits, i)
          views[i &* 2] = ((to &- from).to_u64! | (prefix.to_u64! << 32)) & valid
          # Buffer index 0, then the offset.
          views[i &* 2 &+ 1] = (from.to_u64! << 32) & valid
          i &+= 1
        end
      end

      # Fills rows `start...stop` without branches on their length, which may pass
      # what fits inline only if `mixed`. Loads 12 bytes for each.
      @[AlwaysInline]
      private def fill_loading_ahead(start : Int32, stop : Int32, *, mixed : Bool) : Nil
        masks = pointerof(MASKS).as(Pointer(UInt64))
        bits = validity_bits
        data = @data.ptr
        offsets = @offsets.as(Pointer(O))
        views = @views.as(Pointer(UInt64))
        i = start.to_u64!
        while i < stop
          from = load(offsets + i).to_i64!
          length = load(offsets + (i &+ 1)).to_i64! &- from
          source = data + from
          low = uninitialized UInt64
          high = uninitialized UInt32
          Intrinsics.memcpy(pointerof(low).as(Void*), source.as(Void*), 8_u64, false)
          Intrinsics.memcpy(pointerof(high).as(Void*), (source + 8).as(Void*), 4_u64, false)

          long = mixed && length > Arrow::StringView::INLINE_MAX_LEN
          slot = long ? LONG_SLOT : length
          valid = bits.null? ? UInt64::MAX : valid_mask(bits, i)
          views[i &* 2] = (length.to_u64! | (low << 32)) & masks[slot &* 2] & valid
          inline = ((low >> 32) | (high.to_u64! << 32)) & masks[slot &* 2 &+ 1]
          outline = (from.to_u64! << 32) & (long ? UInt64::MAX : 0_u64)
          views[i &* 2 &+ 1] = (inline | outline) & valid
          i &+= 1
        end
      end

      # Fills rows `start...stop` one by one, checking each non-null one. Long values
      # refer to data buffer `index`, which starts at `window`.
      private def fill(start : Int32, stop : Int32, window : Int64, index : Int32) : Bool
        outlined = false
        validity = @validity
        start.upto(stop - 1) do |i|
          if validity && validity.null?(i)
            @views[i] = Arrow::StringView.new
            next
          end
          from, length = bounds(i)
          if length <= Arrow::StringView::INLINE_MAX_LEN
            @views[i] = Arrow::StringView.make_inline_unchecked(@data.ptr + from, length)
          else
            @views[i] = Arrow::StringView.make_outline_unchecked(@data.ptr + from, length, index, (from - window).to_i32)
            outlined = true
          end
        end
        outlined
      end

      private def bounds(i : Int32) : {Int64, Int32}
        from, to = offset(i), offset(i + 1)
        if from < 0 || to < from || to > @data.size
          raise Error.new("Arrow IPC Utf8 offsets [#{from}, #{to}) out of bounds for data size #{@data.size}")
        end
        raise Error.new("Arrow IPC Utf8 value of #{to - from} bytes at row #{i} is too long") if to - from > Int32::MAX
        {from, (to - from).to_i32}
      end

      # View offsets are 32-bit, so splits the data into buffers of at most 2 GiB,
      # which may overlap when offsets are out of order.
      private def build_windows(pool : Arrow::MemoryPool) : Array(Arrow::AlignedBuffer)
        buffers = [] of Arrow::AlignedBuffer
        validity = @validity
        row = 0
        while row < @length
          low = high = 0_i64
          used = false
          stop = row
          while stop < @length
            unless validity && validity.null?(stop)
              from, length = bounds(stop)
              if length > Arrow::StringView::INLINE_MAX_LEN
                next_low = used ? Math.min(low, from) : from
                next_high = used ? Math.max(high, from + length) : from + length
                break if next_high - next_low > Int32::MAX
                low, high, used = next_low, next_high, true
              end
            end
            stop += 1
          end
          fill(row, stop, low, buffers.size)
          buffers << @data.to_buffer(high - low, 1, pool, low) if used
          row = stop
        end
        buffers
      rescue ex
        buffers.try(&.each(&.release))
        raise ex
      end
    end
  end
end
