require "arrow-array"
require "arrow-select"

module Arrow
  module IPC
    # Conservative content comparison of dictionary values. May answer `false` for
    # equal arrays of unusual layout, which only costs sending a dictionary again.
    # :nodoc:
    module DictionaryValues
      extend self

      # Whether the first `length` values of `a` and `b` are the same.
      def same_prefix?(a : Arrow::ColumnArray, b : Arrow::ColumnArray, length : Int32) : Bool
        return false if a.length < length || b.length < length
        return true if length == 0
        return false unless same_nulls?(a, b, length)

        if (x = fixed_values(a)) && (y = fixed_values(b))
          return a.data_type == b.data_type && same_fixed?(a, x.data_ptr, y.data_ptr, length)
        end

        case a
        when Arrow::BooleanArray
          other = b.as?(Arrow::BooleanArray) || return false
          (0...length).all? { |i| a.null?(i) || a.raw_value(i) == other.raw_value(i) }
        when Arrow::Utf8ViewArray, Arrow::BinaryViewArray
          return false unless b.is_a?(Arrow::Utf8ViewArray | Arrow::BinaryViewArray)
          return true if a.views_ptr == b.views_ptr
          (0...length).all? { |i| a.null?(i) || a.raw_bytes(i) == b.raw_bytes(i) }
        when Arrow::ListArray
          other = b.as?(Arrow::ListArray) || return false
          same_lists?(a.offsets_ptr, a.values, other.offsets_ptr, other.values, length)
        when Arrow::MapArray
          other = b.as?(Arrow::MapArray) || return false
          same_lists?(a.offsets_ptr, a.entries, other.offsets_ptr, other.entries, length)
        when Arrow::StructArray
          other = b.as?(Arrow::StructArray) || return false
          a.children.size == other.children.size &&
            a.children.zip(other.children).all? { |x, y| same_prefix?(x, y, length) }
        when Arrow::FixedSizeListArray
          other = b.as?(Arrow::FixedSizeListArray) || return false
          a.list_size == other.list_size && same_prefix?(a.values, other.values, length * a.list_size)
        when Arrow::ListViewArray
          other = b.as?(Arrow::ListViewArray) || return false
          stop = 0
          same_ranges = (0...length).all? do |i|
            range = a.value_range(i)
            stop = Math.max(stop, range[1])
            range == other.value_range(i)
          end
          same_ranges && same_prefix?(a.values, other.values, stop)
        when Arrow::UnionArray
          other = b.as?(Arrow::UnionArray) || return false
          same_unions?(a, other, length)
        when Arrow::RunEndEncodedArray
          other = b.as?(Arrow::RunEndEncodedArray) || return false
          same_runs?(a, other, length)
        when Arrow::DictionaryArray
          other = b.as?(Arrow::DictionaryArray) || return false
          a.values.length == other.values.length &&
            same_prefix?(a.keys, other.keys, length) &&
            same_prefix?(a.values, other.values, a.values.length)
        when Arrow::NullColumnArray
          b.is_a?(Arrow::NullColumnArray)
        else
          false
        end
      ensure
        Arrow.keep_alive(x, y, b, a)
      end

      private def same_nulls?(a : Arrow::ColumnArray, b : Arrow::ColumnArray, length : Int32) : Bool
        return true if a.null_count == 0 && b.null_count == 0
        (0...length).all? { |i| a.null?(i) == b.null?(i) }
      end

      # The values of a fixed-width column of whole bytes.
      private def fixed_values(col : Arrow::ColumnArray) : Arrow::AlignedBuffer?
        case col
        when Arrow::Int8Array, Arrow::Int16Array, Arrow::Int32Array, Arrow::Int64Array,
             Arrow::UInt8Array, Arrow::UInt16Array, Arrow::UInt32Array, Arrow::UInt64Array,
             Arrow::Float32Array, Arrow::Float64Array, Arrow::Float16Array, Arrow::Int256Array,
             Arrow::Decimal128Array, Arrow::IntervalArray, Arrow::FixedSizeBinaryArray
          col.values
        end
      end

      private def same_fixed?(col : Arrow::ColumnArray, x : Pointer(UInt8), y : Pointer(UInt8), length : Int32) : Bool
        return true if x == y
        width = col.data_type.primitive_byte_width || col.data_type.fixed_size || return false
        return x.memcmp(y, length.to_i64 * width) == 0 if col.null_count == 0
        (0...length).all? { |i| col.null?(i) || (x + i.to_i64 * width).memcmp(y + i.to_i64 * width, width) == 0 }
      end

      private def same_unions?(a : Arrow::UnionArray, b : Arrow::UnionArray, length : Int32) : Bool
        return false unless a.data_type.same_layout?(b.data_type)
        # How many elements of each member the rows refer to.
        used = Array(Int32).new(a.children.size, a.mode.sparse? ? length : 0)
        length.times do |i|
          return false unless a.type_id(i) == b.type_id(i)
          _, row = a.locate(i)
          _, other_row = b.locate(i)
          return false unless row == other_row
          member = a.child_index(i)
          used[member] = Math.max(used[member], row + 1)
        end
        used.each_with_index.all? { |count, i| same_prefix?(a.children[i], b.children[i], count) }
      end

      private def same_runs?(a : Arrow::RunEndEncodedArray, b : Arrow::RunEndEncodedArray, length : Int32) : Bool
        runs, other_runs = {a, b}.map do |col|
          found = [] of {Int32, Int32}
          head = col.slice(0, length)
          begin
            head.each_run { |row, _, run| found << {row, run} }
          ensure
            head.release
          end
          found
        end
        return false unless runs.map(&.[0]) == other_runs.map(&.[0])
        first, other_first = runs[0][1], other_runs[0][1]
        x = a.values.slice(first, runs.size)
        begin
          y = b.values.slice(other_first, runs.size)
          begin
            same_prefix?(x, y, runs.size)
          ensure
            y.release
          end
        ensure
          x.release
        end
      end

      private def same_lists?(
        a_offsets : Pointer(Int32), a_child : Arrow::ColumnArray,
        b_offsets : Pointer(Int32), b_child : Arrow::ColumnArray, length : Int32,
      ) : Bool
        a_base, b_base = a_offsets[0], b_offsets[0]
        return false unless (1..length).all? { |i| a_offsets[i] - a_base == b_offsets[i] - b_base }
        count = a_offsets[length] - a_base
        x = a_child.slice(a_base, count)
        begin
          y = b_child.slice(b_base, count)
          begin
            same_prefix?(x, y, count)
          ensure
            y.release
          end
        ensure
          x.release
        end
      end
    end

    # What a writer has told its reader about each dictionary, so that batches send
    # only what changed. One batch is one transaction: `#commit` it once planned, or
    # `#rollback` if planning failed.
    # :nodoc:
    class DictionaryTracker
      # Values the reader holds from position `base` of a dictionary.
      private record Segment, base : Int32, values : Arrow::ColumnArray

      private record State, segments : Array(Segment), total : Int32

      @states = {} of Int64 => State
      @committed = {} of Int64 => State
      @touched = Set(Int64).new
      @added = [] of Arrow::ColumnArray
      @dropped = [] of Arrow::ColumnArray

      # `append_only` never replaces a dictionary, as the file format requires.
      def initialize(@append_only : Bool, @update : DictionaryUpdate)
      end

      # Makes `values` available as dictionary `id` and returns the position of its
      # first value there. Yields the values to send, if any, and whether they are a
      # delta.
      def register(id : Int64, values : Arrow::ColumnArray, & : Arrow::ColumnArray, Bool ->) : Int32
        first_use = @touched.add?(id)
        state = @states[id]?
        unless state
          yield values, false
          return keep(id, [] of Segment, values, 0)
        end

        segments = state.segments
        segments.each do |known|
          return known.base if DictionaryValues.same_prefix?(values, known.values, values.length)
        end

        # Once a batch has used a dictionary, replacing it would break those columns.
        must_append = @append_only || !first_use
        last = segments.last
        if (must_append || (@update.delta? && !encoded_inside?(values.data_type))) && last.values.length > 0 &&
           DictionaryValues.same_prefix?(last.values, values, last.values.length)
          tail = values.slice(last.values.length, values.length - last.values.length)
          begin
            yield tail, true
          ensure
            tail.release
          end
          @dropped << last.values
          keep(id, segments[0...-1], values, last.base)
        elsif must_append
          yield values, true
          keep(id, segments, values, state.total)
        else
          yield values, false
          segments.each { |segment| @dropped << segment.values }
          keep(id, [] of Segment, values, 0)
        end
      end

      # Whether values of `type` refer to another dictionary. Arrow C++ and pyarrow cannot
      # read a delta of those.
      private def encoded_inside?(type : Arrow::DataType) : Bool
        type.dictionary? || type.child_types.try(&.any? { |child| encoded_inside?(child) }) || false
      end

      private def keep(id : Int64, before : Array(Segment), values : Arrow::ColumnArray, base : Int32) : Int32
        if base.to_i64 + values.length > Int32::MAX
          raise Error.new("Arrow IPC dictionary #{id} grew past #{Int32::MAX} values")
        end
        kept = values.retain
        @added << kept
        @states[id] = State.new(before + [Segment.new(base, kept)], base + values.length)
        base
      end

      # Ends a successfully planned batch.
      def commit : Nil
        @dropped.each(&.release)
        start_batch
      end

      # Forgets everything registered since the last `#commit`.
      def rollback : Nil
        @states = @committed
        @added.each(&.release)
        start_batch
      end

      private def start_batch : Nil
        @committed = @states.dup
        @touched.clear
        @added.clear
        @dropped.clear
      end

      # Releases the values kept for comparison. Idempotent.
      def release : Nil
        rollback
        @states.each_value(&.segments.each(&.values.release))
        @states.clear
        @committed.clear
      end
    end
  end
end
