require "arrow-array"
require "./wire"

module Arrow
  module IPC
    # Some columns of a schema parsed from IPC, for decoding only those of each batch.
    # :nodoc:
    class Projection
      # Indices of the columns, in any order and with repeats.
      getter columns : Array(Int32)
      # The schema of the projected batches.
      getter schema : Arrow::Schema

      def initialize(schema : Arrow::Schema, @columns : Array(Int32))
        @schema = schema.project(@columns)
      end

      # Whether decoding the columns takes dictionaries.
      def dictionaries?(source : Arrow::Schema) : Bool
        return true unless source.is_a?(WireSchema)
        @columns.any? { |i| dictionary?(source.wire_fields[i]) }
      end

      private def dictionary?(wire : WireField) : Bool
        !wire.dictionary_id.nil? || wire.children.any? { |child| dictionary?(child) }
      end

      # Yields each decoded column once and returns them in the order of `#columns`. Takes
      # ownership of what the block returns.
      def collect(& : Int32 -> Arrow::ColumnArray) : Array(Arrow::ColumnArray)
        decoded = {} of Int32 => Arrow::ColumnArray
        result = Array(Arrow::ColumnArray).new(@columns.size)
        begin
          @columns.each do |i|
            if known = decoded[i]?
              result << known.retain
            else
              column = yield i
              decoded[i] = column
              result << column
            end
          end
          result
        rescue ex
          result.each(&.release)
          raise ex
        end
      end
    end

    # Where the nodes, buffers and variadic buffer counts of each column of a record batch
    # start. Unlike decoding, finding out does not read the body.
    # :nodoc:
    struct ColumnPositions
      record Position, node : Int32, buffer : Int32, variadic : Int32

      @node = 0
      @buffer = 0
      @variadic = 0

      # The position of each column, and then that of the end.
      def self.of(
        types : Array(Arrow::DataType),
        wires : Array(WireField),
        variadic_counts : Array(Int64),
        buffers : Int32,
        legacy_validity : Bool,
      ) : Array(Position)
        walk = new(variadic_counts, buffers, legacy_validity)
        positions = types.map_with_index { |type, i| walk.pass(type, wires[i]) }
        positions << walk.position
      end

      protected def initialize(@variadic_counts : Array(Int64), @buffers : Int32, @legacy_validity : Bool)
      end

      protected def position : Position
        Position.new(@node, @buffer, @variadic)
      end

      # Moves behind a column and its children, and returns where it started.
      protected def pass(type : Arrow::DataType, wire : WireField) : Position
        start = position
        @node += 1
        if wire.dictionary_id
          @buffer += 2
          return start
        end

        kind = type.kind
        @buffer += 1 if kind.union? || kind.run_end_encoded? ? @legacy_validity : !kind.null?
        case kind
        when .null?, .struct?, .fixed_size_list?, .run_end_encoded?
          # No buffers besides the validity.
        when .utf8_view?, .binary_view?
          pass_bytes(wire.layout)
        when .list_view? then @buffer += 2
        when .union?     then @buffer += type.union_mode.try(&.dense?) ? 2 : 1
        else                  @buffer += 1
        end

        children = wire.children
        if kind.map?
          @node += 1 # The entries, which have a validity.
          @buffer += 1
          children = children[0].children
        end
        type.child_types.try &.each_with_index { |child, i| pass(child, children[i]) }
        start
      end

      private def pass_bytes(layout : WireField::Layout) : Nil
        return @buffer += 2 unless layout.view?
        count = @variadic_counts[@variadic]? || raise Error.new("Arrow IPC RecordBatch missing variadicBufferCounts at index #{@variadic}")
        raise Error.new("Invalid Arrow IPC variadic buffer count: #{count}") unless 0 <= count <= @buffers
        @variadic += 1
        @buffer += 1 + count.to_i32
      end
    end
  end
end
