require "arrow-array"
require "./body"
require "./wire"

module Arrow
  module IPC
    # Converts the body of a record batch written on a big-endian machine. Only the values
    # in the buffers depend on the machine: FlatBuffers, message lengths, and the length
    # prefixes of compressed buffers are always little-endian.
    # :nodoc:
    struct ByteOrder
      @position = 0
      @variadic_position = 0
      @end = 0_i64

      # Returns a pool buffer with every buffer of `metas` in little-endian order, plus their
      # new positions. The caller must release the buffer.
      #
      # `variadic_counts` are those of the batch, and `legacy_validity` says whether unions
      # and run-end encoded columns have a validity buffer.
      def self.to_little_endian(
        body : Body,
        metas : Array(BufferMeta),
        types : Array(Arrow::DataType),
        wires : Array(WireField),
        variadic_counts : Array(Int64),
        legacy_validity : Bool,
        pool : Arrow::MemoryPool,
      ) : {Arrow::AlignedBuffer, Array(BufferMeta)}
        total = metas.sum(0_i64) { |meta| IPC.align8(body.slice(meta).size) }
        # Real writers never share a buffer, and sharing would multiply the output.
        if metas.sum(0_i64, &.length) > body.size
          raise Error.new("Arrow IPC buffers exceed their body of #{body.size} bytes")
        end
        target = Arrow::AlignedBuffer.allocate(total, pool: pool, zero: true)
        begin
          order = new(body, metas, variadic_counts, legacy_validity, target.data_ptr)
          types.each_with_index { |type, i| order.convert(type, wires[i]) }
          {target, order.placed}
        rescue ex
          target.release
          raise ex
        end
      ensure
        Arrow.keep_alive(body)
      end

      # Positions of the converted buffers.
      getter placed = [] of BufferMeta

      protected def initialize(
        @body : Body,
        @metas : Array(BufferMeta),
        @variadic_counts : Array(Int64),
        @legacy_validity : Bool,
        @target : Pointer(UInt8),
      )
      end

      # Converts the buffers of one column and its children.
      protected def convert(type : Arrow::DataType, wire : WireField) : Nil
        if wire.dictionary_id
          copy
          return swap(wire.index_type.primitive_byte_width || 4)
        end

        kind = type.kind
        copy if has_validity?(kind)
        case kind
        when .null?, .struct?, .fixed_size_list?, .run_end_encoded?
          # No buffers besides the validity.
        when .boolean?, .fixed_size_binary?
          copy
        when .utf8_view?, .binary_view?
          convert_bytes(wire.layout)
        when .list?, .map?
          swap(wire.layout.large? ? 8 : 4)
        when .list_view?
          2.times { swap(wire.layout.large? ? 8 : 4) }
        when .union?
          copy
          swap(4) if type.union_mode.try(&.dense?)
        when .interval?
          convert_intervals(type.interval_unit || Arrow::IntervalUnit::MonthDayNano)
        else
          swap(type.primitive_byte_width || raise UnsupportedError.new("Arrow IPC cannot decode DataType #{type}"))
        end

        children = wire.children
        if kind.map?
          copy # The validity of the entries.
          children = children[0].children
        end
        type.child_types.try &.each_with_index { |child, i| convert(child, children[i]) }
      end

      private def has_validity?(kind : Arrow::TypeKind) : Bool
        return false if kind.null?
        kind.union? || kind.run_end_encoded? ? @legacy_validity : true
      end

      private def convert_bytes(layout : WireField::Layout) : Nil
        unless layout.view?
          swap(layout.large? ? 8 : 4)
          return copy
        end

        copy { |views, size| swap_views(views, size // 16) }
        count = @variadic_counts[@variadic_position]? || raise Error.new("Arrow IPC RecordBatch missing variadicBufferCounts at index #{@variadic_position}")
        @variadic_position += 1
        raise Error.new("Invalid Arrow IPC variadic buffer count: #{count}") unless 0 <= count <= @metas.size
        count.times { copy }
      end

      # The bytes of short values and prefixes are in order already.
      private def swap_views(views : Pointer(UInt8), count : Int64) : Nil
        count.times do |i|
          view = views + i * 16
          reverse(view, 4)
          next if view.as(Pointer(Int32)).value <= Arrow::StringView::INLINE_MAX_LEN
          reverse(view + 8, 4)
          reverse(view + 12, 4)
        end
      end

      private def convert_intervals(unit : Arrow::IntervalUnit) : Nil
        return swap(4) unless unit.month_day_nano?
        copy do |values, size|
          (size // 16).times do |i|
            value = values + i * 16
            reverse(value, 4)
            reverse(value + 4, 4)
            reverse(value + 8, 8)
          end
        end
      end

      # Copies the next buffer, reversing each value of `width` bytes.
      private def swap(width : Int32) : Nil
        copy do |values, size|
          case width
          when 1 then nil
          when 2 then swap_all(values.as(Pointer(UInt16)), size // 2)
          when 4 then swap_all(values.as(Pointer(UInt32)), size // 4)
          when 8 then swap_all(values.as(Pointer(UInt64)), size // 8)
          else        (size // width).times { |i| reverse(values + i * width, width) }
          end
        end
      end

      private def swap_all(values : Pointer(T), count : Int64) : Nil forall T
        i = 0_i64
        while i < count
          values[i] = values[i].byte_swap
          i &+= 1
        end
      end

      private def reverse(value : Pointer(UInt8), width : Int32) : Nil
        Slice.new(value, width).reverse!
      end

      # Copies the next buffer and yields the copy.
      private def copy(&) : Nil
        meta = @metas[@position]? || raise Error.new("Arrow IPC RecordBatch missing Buffer at index #{@position}")
        @position += 1
        source = @body.slice(meta)
        values = @target + @end
        source.ptr.copy_to(values, source.size)
        yield values, source.size
        @placed << BufferMeta.new(@end, source.size)
        @end += IPC.align8(source.size)
      end

      private def copy : Nil
        copy { }
      end
    end
  end
end
