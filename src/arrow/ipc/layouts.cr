require "arrow-array"
require "./body"

# Decoding of fixed-width columns without a class per element type, list variants,
# unions, and run-end encoded columns.
module Arrow
  module IPC
    module WireCodec
      # Whether columns of type `dt` hold references between buffers that decoding does
      # not check, so that they need `ColumnArray#validate!`.
      private def checked_afterwards?(dt : Arrow::DataType) : Bool
        kind = dt.kind
        return true if kind.list_view? || kind.union? || kind.run_end_encoded?
        types = dt.child_types
        !types.nil? && types.any? { |type| checked_afterwards?(type) }
      end

      # Decodes a validity buffer and one of `width` bytes per row, and yields the array's
      # parts. They belong to the block unless it raises.
      private def decode_fixed_width(
        dt : Arrow::DataType,
        width : Int32,
        alignment : Int32,
        cursor : Pointer(TableDecodeCursor),
        body : Body,
        pool : Arrow::MemoryPool,
        & : Arrow::AlignedBuffer, Int32, Arrow::ValidityBitmap? -> A
      ) : A forall A
        node = cursor.value.next_node
        validity_meta = cursor.value.next_buffer
        values_meta = cursor.value.next_buffer
        length = validate_node_length(node)
        Arrow::Handles.collect do |handles|
          validity = handles.add(decode_validity(validity_meta, body, length, node.null_count, pool))
          raw = body.slice(values_meta)
          needed = length.to_i64 * width
          if needed > raw.size
            raise Error.new("Arrow IPC #{dt} buffer too small (#{raw.size} < #{needed} for length #{length})")
          end
          values = handles.add(raw.to_buffer(needed, alignment, pool))
          yield values, length, validity
        end
      end

      # Returns the buffer of `length` values of `T` that `meta` describes.
      private def decode_values(type : T.class, meta : BufferMeta, length : Int32, name : String, body : Body, pool : Arrow::MemoryPool) : Arrow::AlignedBuffer forall T
        raw = body.slice(meta)
        needed = length.to_i64 * sizeof(T)
        if needed > raw.size
          raise Error.new("Arrow IPC #{name} buffer too small (#{raw.size} < #{needed} for length #{length})")
        end
        raw.to_buffer(needed, alignof(T), pool)
      end

      private def decode_children(
        types : Array(Arrow::DataType),
        wire : WireField?,
        cursor : Pointer(TableDecodeCursor),
        body : Body,
        pool : Arrow::MemoryPool,
        handles : Arrow::Handles,
      ) : Array(Arrow::ColumnArray)
        types.map_with_index do |type, i|
          handles.add(decode_column(type, wire.try(&.children[i]), cursor, body, pool)).as(Arrow::ColumnArray)
        end
      end

      private def decode_fixed_size_list(
        dt : Arrow::DataType,
        wire : WireField?,
        cursor : Pointer(TableDecodeCursor),
        body : Body,
        pool : Arrow::MemoryPool,
      ) : Arrow::FixedSizeListArray
        node = cursor.value.next_node
        validity_meta = cursor.value.next_buffer
        length = validate_node_length(node)
        Arrow::Handles.collect do |handles|
          validity = handles.add(decode_validity(validity_meta, body, length, node.null_count, pool))
          values = decode_children([dt.list_element_type], wire, cursor, body, pool, handles)[0]
          Arrow::FixedSizeListArray.new(values, dt.fixed_list_size, length, validity, dt)
        end
      end

      private def decode_list_view(
        dt : Arrow::DataType,
        wire : WireField?,
        cursor : Pointer(TableDecodeCursor),
        body : Body,
        pool : Arrow::MemoryPool,
      ) : Arrow::ListViewArray
        node = cursor.value.next_node
        validity_meta = cursor.value.next_buffer
        offsets_meta = cursor.value.next_buffer
        sizes_meta = cursor.value.next_buffer
        length = validate_node_length(node)
        large = wire ? wire.layout.large? : false
        Arrow::Handles.collect do |handles|
          validity = handles.add(decode_validity(validity_meta, body, length, node.null_count, pool))
          offsets, sizes = {offsets_meta, sizes_meta}.map do |meta|
            handles.add(large ? decode_values(Int64, meta, length, "ListView", body, pool) : decode_values(Int32, meta, length, "ListView", body, pool))
          end
          values = decode_children([dt.list_element_type], wire, cursor, body, pool, handles)[0]
          if large
            Arrow::ListViewArray.from_large(offsets, sizes, values, length, validity, dt, pool)
          else
            Arrow::ListViewArray.new(offsets, sizes, values, length, validity, dt)
          end
        end
      end

      # Before metadata version 5, unions and run-end encoded columns had a validity buffer
      # too. What it means next to the nulls of the children was never agreed on, and
      # arrow-cpp does not read it either.
      private def skip_legacy_validity(node : FieldNode, cursor : Pointer(TableDecodeCursor)) : Nil
        return unless cursor.value.validity_everywhere?
        if cursor.value.next_buffer.length > 0 && node.null_count != 0
          raise UnsupportedError.new("Arrow IPC unions and run-end encoded columns with a validity bitmap of their own are not supported")
        end
      end

      private def decode_union(
        dt : Arrow::DataType,
        wire : WireField?,
        cursor : Pointer(TableDecodeCursor),
        body : Body,
        pool : Arrow::MemoryPool,
      ) : Arrow::UnionArray
        node = cursor.value.next_node
        length = validate_node_length(node)
        skip_legacy_validity(node, cursor)
        ids_meta = cursor.value.next_buffer
        offsets_meta = dt.union_mode.try(&.dense?) ? cursor.value.next_buffer : nil
        Arrow::Handles.collect do |handles|
          type_ids = handles.add(decode_values(Int8, ids_meta, length, "union type id", body, pool))
          offsets = offsets_meta.try { |meta| handles.add(decode_values(Int32, meta, length, "union offset", body, pool)) }
          children = decode_children(dt.child_types || [] of Arrow::DataType, wire, cursor, body, pool, handles)
          Arrow::UnionArray.new(type_ids, children, length, dt, offsets)
        end
      end

      private def decode_run_end_encoded(
        dt : Arrow::DataType,
        wire : WireField?,
        cursor : Pointer(TableDecodeCursor),
        body : Body,
        pool : Arrow::MemoryPool,
      ) : Arrow::RunEndEncodedArray
        node = cursor.value.next_node
        length = validate_node_length(node)
        skip_legacy_validity(node, cursor)
        Arrow::Handles.collect do |handles|
          run_ends, values = decode_children([dt.run_end_type, dt.run_value_type], wire, cursor, body, pool, handles)
          Arrow::RunEndEncodedArray.new(run_ends, values, length, 0, dt)
        end
      end
    end
  end
end
