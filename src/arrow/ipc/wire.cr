require "arrow-array"
require "arrow-select"
require "./options"

module Arrow
  module IPC
    # Physical wire layout of one IPC field, for details `Arrow::DataType` does
    # not carry: 32/64-bit offsets or views, and dictionary encoding.
    # :nodoc:
    class WireField
      enum Layout
        Small
        Large
        View
      end

      getter layout : Layout
      getter children : Array(WireField)
      # Id of the dictionary holding this field's values, or `nil` if plain.
      getter dictionary_id : Int64?
      # Integer type of the indices when dictionary-encoded.
      getter index_type : Arrow::DataType
      # Whether the order of the dictionary's values has a meaning.
      getter? ordered : Bool

      def initialize(
        @layout : Layout,
        @children : Array(WireField),
        @dictionary_id : Int64? = nil,
        @index_type : Arrow::DataType = Arrow::DataType.int32,
        @ordered : Bool = false,
      )
      end

      # The layout of the values of a dictionary-encoded field.
      def without_dictionary : WireField
        WireField.new(@layout, @children)
      end

      # Whether this is the layout in which fields are written.
      def written? : Bool
        @layout.small? && @children.all?(&.written?)
      end

      # This field in the layout in which fields are written.
      def written : WireField
        return self if written?
        WireField.new(:small, @children.map(&.written), @dictionary_id, @index_type, @ordered)
      end

      # Returns the layout in which `schema` is written with `options`.
      def self.for_writing(schema : Arrow::Schema, options : WriteOptions) : Array(WireField)
        known = schema.is_a?(WireSchema) ? schema.wire_fields : nil
        ids = DictionaryIds.new(options, schema.is_a?(WireSchema) ? schema.dictionary_types.keys : [] of Int64)
        wires = schema.fields.map_with_index { |field, i| plan(field.data_type, known.try(&.[i]), ids) }
        ids.finish
        wires
      end

      private def self.plan(type : Arrow::DataType, known : WireField?, ids : DictionaryIds) : WireField
        if type.dictionary?
          value_type = WireField.plain_type(type)
          id = ids.next(known.try(&.dictionary_id), value_type)
          values = plan(value_type, known, ids)
          return values unless id
          # Arrays index with Int32, so a schema read from IPC remembers the original type.
          index_type = type.dict_index_type
          index_type = known.index_type if known && known.dictionary_id && index_type.kind.int32?
          return new(values.layout, values.children, id, index_type, type.keys_sorted?)
        end

        inner = known.try(&.children)
        inner = inner.try(&.[0]?).try(&.children) if type.map?
        children = (type.child_types || [] of Arrow::DataType).map_with_index do |child, i|
          plan(child, inner.try(&.[i]?), ids)
        end
        # The key and value of a map are wrapped in a struct.
        children = [new(:small, children)] if type.map?
        new(:small, children)
      end

      # The type left after removing every directly nested dictionary encoding.
      def self.plain_type(type : Arrow::DataType) : Arrow::DataType
        while type.dictionary?
          type = type.dict_value_type
        end
        type
      end

      # Hands out dictionary ids while a schema is walked.
      private class DictionaryIds
        @chosen : Array(Int64)?
        @types = {} of Int64 => Arrow::DataType
        @position = 0

        def initialize(options : WriteOptions, known : Array(Int64))
          @enabled = options.dictionaries?.as(Bool)
          @chosen = options.dictionary_ids
          @unused = known.empty? ? 0_i64 : known.max &+ 1
        end

        def next(known : Int64?, value_type : Arrow::DataType) : Int64?
          return nil unless @enabled
          if chosen = @chosen
            id = chosen[@position]? || raise SchemaError.new("Arrow IPC dictionary_ids has too few ids for the schema")
            @position += 1
          elsif known
            id = known
          else
            id = @unused
            @unused &+= 1
          end
          declared = @types[id] ||= value_type
          unless declared.same_layout?(value_type)
            raise SchemaError.new("Arrow IPC dictionary #{id} is used for both #{declared} and #{value_type}")
          end
          id
        end

        def finish : Nil
          if @enabled && (chosen = @chosen) && chosen.size != @position
            raise SchemaError.new("Arrow IPC dictionary_ids has #{chosen.size} ids for #{@position} dictionary-encoded fields")
          end
        end
      end
    end

    # `Arrow::Schema` parsed from an IPC payload together with its wire layout.
    # :nodoc:
    class WireSchema < Arrow::Schema
      # Physical layout of each top-level field.
      getter wire_fields : Array(WireField)
      # Value type and layout for every dictionary id used in the schema.
      getter dictionary_types : Hash(Int64, {Arrow::DataType, WireField})
      # Whether the values in message bodies are big-endian.
      getter? big_endian : Bool

      def initialize(
        fields : Array(Arrow::Field),
        metadata : Hash(String, String)?,
        @wire_fields : Array(WireField),
        @dictionary_types : Hash(Int64, {Arrow::DataType, WireField}),
        @big_endian : Bool = false,
      )
        super(fields, metadata)
        return if !@big_endian && @wire_fields.all?(&.written?) && @dictionary_types.each_value.all?(&.[1].written?)
        types = @dictionary_types.transform_values { |(type, wire)| {type, wire.written} }
        @written = WireSchema.new(fields, metadata, @wire_fields.map(&.written), types)
      end

      @written : WireSchema?

      # This schema for decoded batches. If they are encoded again, their values are no longer
      # in the layout or byte order in which they arrived.
      def written : WireSchema
        @written || self
      end
    end

    # Dictionary values received so far by one reader, keyed by dictionary id.
    # :nodoc:
    class DictionaryStore
      @chunks = {} of Int64 => Array(Arrow::ColumnArray)

      # Pool backing the stored values.
      getter pool : Arrow::MemoryPool

      def initialize(@pool : Arrow::MemoryPool)
      end

      # Whether values were received for `id`.
      def has?(id : Int64) : Bool
        @chunks.has_key?(id)
      end

      # Stores `values` (taking ownership), appending when `delta`, else replacing.
      def add(id : Int64, values : Arrow::ColumnArray, delta : Bool) : Nil
        existing = @chunks[id]?
        if delta
          unless existing
            values.release
            raise Error.new("Arrow IPC delta for unknown dictionary #{id}")
          end
          existing << values
        else
          @chunks[id] = [values]
          existing.try(&.each(&.release))
        end
      end

      # Returns the current values for `id`, still owned by the store.
      def fetch(id : Int64) : Arrow::ColumnArray
        chunks = @chunks[id]? || raise Error.new("Arrow IPC RecordBatch uses dictionary #{id}, but no such dictionary batch was read")
        if chunks.size > 1
          merged = Arrow::Kernels.concat_arrays(chunks, @pool)
          chunks.each(&.release)
          chunks.clear
          chunks << merged
        end
        chunks[0]
      end

      # Releases all stored values. Idempotent.
      def release : Nil
        @chunks.each_value(&.each(&.release))
        @chunks.clear
      end
    end
  end
end
