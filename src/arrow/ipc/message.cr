require "arrow-array"
require "arrow-select"
require "./body"
require "./compression"
require "./dictionaries"
require "./options"
require "./wire"

module Arrow
  module IPC
    # One Arrow IPC message ready to be sent: a FlatBuffers header plus a body whose
    # buffers still point into the arrays it was made from.
    #
    # Obtain messages from `MessageEncoder`. A message is valid until `#release`, or
    # until the arrays it was made from are released.
    class Message
      # What a message carries.
      enum Kind : UInt8
        Schema          = 1
        DictionaryBatch = 2
        RecordBatch     = 3
      end

      # What this message carries.
      getter kind : Kind
      # FlatBuffers `Message`, as sent in Arrow Flight `FlightData.data_header`.
      getter header : Bytes
      # Size of the body in bytes, a multiple of 8.
      getter body_length : Int64

      @segments : Array(WireCodec::BodySegment)
      @arrays : Array(Arrow::ColumnArray)
      @buffers : Array(Arrow::AlignedBuffer)
      # The segments point into this batch, which the caller may no longer refer to.
      @source : Arrow::RecordBatch?

      # :nodoc:
      def initialize(@kind, @header, @body_length = 0_i64, @segments = [] of WireCodec::BodySegment, @arrays = [] of Arrow::ColumnArray, @buffers = [] of Arrow::AlignedBuffer, @source = nil)
      end

      # Size of the encapsulated header: marker, length, `#header`, and padding.
      def metadata_length : Int32
        8 + IPC.align8(@header.size.to_i64).to_i32
      end

      # Size of the whole encapsulated message, as `#write_to` writes it.
      def size : Int64
        metadata_length.to_i64 + @body_length
      end

      # Copies the body into new memory. Raises `Arrow::Error` beyond 2 GiB.
      def body : Bytes
        return Bytes.empty if @body_length == 0
        if @body_length > Int32::MAX
          raise Error.new("Arrow IPC body of #{@body_length} bytes does not fit in one Bytes; write smaller batches")
        end
        bytes = WireCodec.alloc_uninitialized_bytes(@body_length.to_i32)
        write_body_to(bytes)
        bytes
      end

      # Writes the body to the start of `target`, which must hold `#body_length` bytes.
      def write_body_to(target : Bytes) : Nil
        if target.size < @body_length
          raise Error.new("Arrow IPC body needs #{@body_length} bytes, got room for #{target.size}")
        end
        write_body_to(target.to_unsafe)
      end

      private def write_body_to(target : Pointer(UInt8)) : Nil
        written = WireCodec.write_segments_to_ptr(target, @segments)
        check_written(written)
      ensure
        Arrow.keep_alive(self)
      end

      # Writes the encapsulated message at `target`, which must hold `#size` bytes.
      # Returns the address after it.
      protected def write_to(target : Pointer(UInt8)) : Pointer(UInt8)
        prefix(target)
        padded = metadata_length - 8
        @header.copy_to(target + 8, @header.size)
        (target + 8 + @header.size).clear(padded - @header.size)
        write_body_to(target + metadata_length)
        target + size
      end

      # Writes the encapsulated message to `io`, returning the sizes of its metadata
      # and body.
      def write_to(io : IO) : {Int32, Int64}
        if io.is_a?(DirectWritableBuffer) && size <= Int32::MAX
          write_to(io.writable_slice(size.to_i32).to_unsafe)
          io.advance(size.to_i32)
          return {metadata_length, @body_length}
        end

        start = uninitialized UInt8[8]
        prefix(start.to_unsafe)
        io.write(start.to_slice)
        io.write(@header)
        io.write(ZERO_PADDING_8[0, metadata_length - 8 - @header.size])
        check_written(WireCodec.write_segments_to_io(io, @segments))
        {metadata_length, @body_length}
      ensure
        Arrow.keep_alive(self)
      end

      private def prefix(target : Pointer(UInt8)) : Nil
        IO::ByteFormat::LittleEndian.encode(CONTINUATION_MARKER, Bytes.new(target, 4))
        IO::ByteFormat::LittleEndian.encode(metadata_length - 8, Bytes.new(target + 4, 4))
      end

      private def check_written(written : Int64) : Nil
        unless written == @body_length
          raise Error.new("Arrow IPC body length mismatch: wrote #{written}, expected #{@body_length}")
        end
      end

      # Releases temporary memory. Idempotent.
      def release : Nil
        @segments.clear
        @buffers.each(&.release)
        @buffers.clear
        @arrays.each(&.release)
        @arrays.clear
        @source = nil
      end
    end

    # Turns the columns of one batch into messages: first those for dictionaries that
    # changed, then the batch itself.
    # :nodoc:
    class MessagePlanner
      @nodes = [] of FieldNode
      @metas = [] of BufferMeta
      @segments = [] of WireCodec::BodySegment
      @arrays = [] of Arrow::ColumnArray
      @temp_buffers = [] of Arrow::AlignedBuffer
      @body_length = 0_i64

      # Appends the messages for `batch` to `messages`; the caller releases them.
      # `tracker` is `nil` when dictionaries are written as plain values.
      def self.plan_batch(
        batch : Arrow::RecordBatch,
        schema : Arrow::Schema,
        wires : Array(WireField),
        tracker : DictionaryTracker?,
        options : WriteOptions,
        pool : Arrow::MemoryPool,
        messages : Array(Message),
      ) : Nil
        unless wires.size == batch.columns.size
          raise SchemaError.new("Arrow IPC batch has #{batch.columns.size} columns, but the schema has #{wires.size}")
        end
        batch.columns.each_with_index do |col, i|
          unless same_layout?(col.data_type, schema[i].data_type)
            raise SchemaError.new("Arrow IPC batch column #{i} is #{col.data_type}, but the schema says #{schema[i].data_type}")
          end
        end
        start = messages.size
        planner = new(tracker, options, pool, messages, batch)
        begin
          columns = batch.columns
          if batch.filtered?
            dense = Arrow::Kernels.compact(batch, pool)
            begin
              columns = dense.columns.map(&.retain)
              planner.keep(columns)
            ensure
              dense.release
            end
          end
          columns.each_with_index { |col, i| planner.plan_column(col, wires[i]) }
          messages << planner.finish(batch.row_count)
          tracker.try(&.commit)
        rescue ex
          planner.release
          messages.pop(messages.size - start).each(&.release)
          tracker.try(&.rollback)
          raise ex
        end
      end

      # Whether arrays of type `a` can be written under a field of type `b`. Names of
      # nested fields may differ, and so may dictionary encoding.
      private def self.same_layout?(a : Arrow::DataType, b : Arrow::DataType) : Bool
        return true if a == b
        a, b = WireField.plain_type(a), WireField.plain_type(b)
        return true if a == b
        return false unless a.kind == b.kind && (x = a.child_types) && (y = b.child_types)
        x.size == y.size && a.fixed_size == b.fixed_size && a.union_mode == b.union_mode &&
          a.union_type_ids == b.union_type_ids &&
          x.zip(y).all? { |child, other| same_layout?(child, other) }
      end

      def initialize(@tracker : DictionaryTracker?, @options : WriteOptions, @pool : Arrow::MemoryPool, @messages : Array(Message), @source : Arrow::RecordBatch)
      end

      # Takes ownership of arrays the message will point into.
      protected def keep(arrays : Array(Arrow::ColumnArray)) : Nil
        @arrays.concat(arrays)
      end

      protected def release : Nil
        @temp_buffers.each(&.release)
        @arrays.each(&.release)
      end

      # Builds the message for the planned columns, handing over their temporary memory.
      protected def finish(rows : Int32, dictionary_id : Int64? = nil, delta : Bool = false) : Message
        compress_segments unless @options.compression.none?
        header = MetadataCodec.encode_batch_message(
          rows.to_i64, @nodes, @metas, @body_length, @options.compression, dictionary_id, delta
        )
        kind = dictionary_id ? Message::Kind::DictionaryBatch : Message::Kind::RecordBatch
        Message.new(kind, header, @body_length, @segments, @arrays, @temp_buffers, @source)
      end

      # Replaces every buffer by its length-prefixed compressed form.
      private def compress_segments : Nil
        plain = @segments
        @segments = Array(WireCodec::BodySegment).new(plain.size)
        @body_length = 0_i64
        next_segment = 0
        @metas.map! do |meta|
          next BufferMeta.new(@body_length, 0_i64) if meta.length == 0
          segment = plain[next_segment]
          next_segment += 1
          buffer = BodyCompressor.compress(segment, @options, @pool)
          @temp_buffers << buffer
          offset = @body_length
          @segments << WireCodec::BodySegment.raw(buffer.data_ptr, buffer.byte_length)
          @body_length += IPC.align8(buffer.byte_length)
          BufferMeta.new(offset, buffer.byte_length)
        end
      end

      private def push(segment : WireCodec::BodySegment) : Nil
        @metas << BufferMeta.new(@body_length, segment.byte_length)
        return if segment.byte_length == 0
        @segments << segment
        @body_length += IPC.align8(segment.byte_length)
      end

      private def push_bytes(ptr : Pointer(UInt8), length : Int64) : Nil
        push(WireCodec::BodySegment.raw(ptr, length))
      end

      private def push_bits(bits : Arrow::ValidityBitmap) : Nil
        bytes = extract_bitmap_bytes(bits)
        push_bytes(bytes.to_unsafe, bytes.size.to_i64)
      end

      # Starts a column: its field node and validity buffer.
      private def push_node(col : Arrow::ColumnArray) : Nil
        nulls = col.null_count
        @nodes << FieldNode.new(col.length.to_i64, nulls.to_i64)
        if nulls > 0 && (validity = col.validity)
          push_bits(validity)
        else
          push_bytes(Pointer(UInt8).null, 0_i64)
        end
      end

      private def plan_fixed_width(col : Arrow::ColumnArray, values : Arrow::AlignedBuffer, width : Int32) : Nil
        push_node(col)
        push_bytes(values.data_ptr, col.length.to_i64 * width)
      ensure
        Arrow.keep_alive(values)
      end

      private def plan_primitive(col : Arrow::PrimitiveArray(T)) : Nil forall T
        plan_fixed_width(col, col.values, sizeof(T))
      end

      protected def plan_temporary(col : Arrow::ColumnArray, wire : WireField) : Nil
        @arrays << col
        plan_column(col, wire)
      end

      # Appends `col` and its children to the message.
      def plan_column(col : Arrow::ColumnArray, wire : WireField) : Nil
        if wire.dictionary_id && @tracker && !col.is_a?(Arrow::DictionaryArray | Arrow::ConstantArray)
          return plan_temporary(encode_dictionary(col), wire)
        end

        case col
        when Arrow::ConstantArray
          plan_temporary(Arrow::Kernels.materialize_constant(col, @pool), wire)
        when Arrow::BooleanArray
          push_node(col)
          push_bits(col.values)
        when Arrow::Int8Array, Arrow::Int16Array, Arrow::Int32Array, Arrow::Int64Array,
             Arrow::UInt8Array, Arrow::UInt16Array, Arrow::UInt32Array, Arrow::UInt64Array,
             Arrow::Float32Array, Arrow::Float64Array, Arrow::Float16Array, Arrow::Int256Array
          plan_primitive(col)
        when Arrow::FixedSizeBinaryArray
          plan_fixed_width(col, col.values, col.byte_width)
        when Arrow::Decimal128Array
          plan_fixed_width(col, col.values, Arrow::Decimal128Array::BYTE_WIDTH)
        when Arrow::IntervalArray
          plan_fixed_width(col, col.values, col.byte_width)
        when Arrow::Utf8ViewArray, Arrow::BinaryViewArray
          plan_views(col)
        when Arrow::ListArray
          plan_list(col, col.values, wire)
        when Arrow::MapArray
          plan_list(col, col.entries, wire)
        when Arrow::StructArray
          push_node(col)
          col.children.each_with_index { |child, i| plan_column(child, wire.children[i]) }
        when Arrow::FixedSizeListArray
          push_node(col)
          plan_range(col.values, 0, col.length * col.list_size, wire.children[0])
        when Arrow::ListViewArray
          plan_list_view(col, wire)
        when Arrow::UnionArray
          plan_union(col, wire)
        when Arrow::RunEndEncodedArray
          plan_runs(col, wire)
        when Arrow::NullColumnArray
          # One field node and no buffers.
          @nodes << FieldNode.new(col.length.to_i64, col.length.to_i64)
        when Arrow::DictionaryArray
          plan_dictionary(col, wire)
        else
          raise UnsupportedError.new("Arrow IPC cannot encode column array type #{col.class}")
        end
      end

      private def plan_views(col : Arrow::Utf8ViewArray | Arrow::BinaryViewArray) : Nil
        push_node(col)
        total = WireCodec.compute_utf8_total_bytes(col)
        if total > Int32::MAX
          raise Error.new("Arrow IPC Utf8 column data size #{total} exceeds 32-bit offset limit; write smaller batches")
        end
        push(WireCodec::BodySegment.utf8_offsets(col, (col.length.to_i64 + 1) * 4))
        push(WireCodec::BodySegment.utf8_data(col, total))
      end

      private def plan_list(col : Arrow::ListArray | Arrow::MapArray, child : Arrow::ColumnArray, wire : WireField) : Nil
        push_node(col)
        offsets = col.offsets_ptr
        first = offsets[0]
        last = offsets[col.length]
        if first == 0
          push_bytes(offsets.as(Pointer(UInt8)), (col.length.to_i64 + 1) * 4)
        else
          push(WireCodec::BodySegment.list_offsets(offsets, col.length, first))
        end

        plan_range(child, first, last - first, wire.children[0])
      ensure
        Arrow.keep_alive(col)
      end

      # Appends rows `start...start + length` of `child`.
      private def plan_range(child : Arrow::ColumnArray, start : Int32, length : Int32, wire : WireField) : Nil
        if start == 0 && length == child.length
          plan_column(child, wire)
        else
          plan_temporary(child.slice(start, length), wire)
        end
      end

      private def push_int32s(length : Int32, & : Int32 -> Int32) : Nil
        buffer = Arrow::AlignedBuffer.allocate(length.to_i64 * 4, pool: @pool, zero: false)
        @temp_buffers << buffer
        target = buffer.as_ptr(Int32)
        length.times { |i| target[i] = yield i }
        push_bytes(buffer.data_ptr, buffer.byte_length)
      ensure
        Arrow.keep_alive(buffer)
      end

      # Sends only the range of the child that some row refers to.
      private def plan_list_view(col : Arrow::ListViewArray, wire : WireField) : Nil
        push_node(col)
        low, high = Int32::MAX, 0
        col.length.times do |i|
          from, to = col.value_range(i)
          next if from == to
          low = from if from < low
          high = to if to > high
        end
        low = high if low > high

        if low == 0 && high == col.values.length
          push_bytes(col.offsets_ptr.as(Pointer(UInt8)), col.length.to_i64 * 4)
        else
          offsets, sizes = col.offsets_ptr, col.sizes_ptr
          push_int32s(col.length) { |i| sizes[i] == 0 ? 0 : offsets[i] - low }
        end
        push_bytes(col.sizes_ptr.as(Pointer(UInt8)), col.length.to_i64 * 4)
        plan_range(col.values, low, high - low, wire.children[0])
      ensure
        Arrow.keep_alive(col)
      end

      private def plan_union(col : Arrow::UnionArray, wire : WireField) : Nil
        # The nulls of a union are those of its members.
        @nodes << FieldNode.new(col.length.to_i64, 0_i64)
        push_bytes(col.type_ids_ptr.as(Pointer(UInt8)), col.length.to_i64)
        offsets = col.offsets_ptr?
        unless offsets
          col.length.times { |i| col.child_index(i) } # Raises for ids the type does not have.
          col.children.each_with_index { |child, i| plan_range(child, 0, col.length, wire.children[i]) }
          return
        end

        low = Array(Int32).new(col.children.size, Int32::MAX)
        high = Array(Int32).new(col.children.size, 0)
        members = low.size
        col.length.times do |i|
          _, row = col.locate(i)
          member = col.child_index(i)
          low[member] = row if row < low[member]
          high[member] = row + 1 if row >= high[member]
        end
        members.times { |i| low[i] = high[i] if low[i] > high[i] }

        if low.all?(&.zero?)
          push_bytes(offsets.as(Pointer(UInt8)), col.length.to_i64 * 4)
        else
          push_int32s(col.length) { |i| offsets[i] - low[col.child_index(i)] }
        end
        col.children.each_with_index { |child, i| plan_range(child, low[i], high[i] - low[i], wire.children[i]) }
      ensure
        Arrow.keep_alive(col)
      end

      # The format has no offset for runs, so those of a slice are cut to size.
      private def plan_runs(col : Arrow::RunEndEncodedArray, wire : WireField) : Nil
        @nodes << FieldNode.new(col.length.to_i64, 0_i64)
        ends = col.run_ends
        runs = ends.length
        whole = col.offset == 0 && col.values.length == runs && (runs == 0 ? 0_i64 : col.run_end(runs - 1)) == col.length
        if whole
          plan_column(ends, wire.children[0])
          plan_column(col.values, wire.children[1])
          return
        end

        first = -1
        stops = [] of Int32
        col.each_run do |row, count, run|
          first = run if first < 0
          stops << row + count
        end
        type = ends.data_type
        cut = case type.kind
              when .int16? then Arrow::Int16Array.from_values(stops.map(&.to_i16), pool: @pool)
              when .int32? then Arrow::Int32Array.from_values(stops, pool: @pool)
              else              Arrow::Int64Array.from_values(stops.map(&.to_i64), pool: @pool)
              end
        plan_temporary(cut, wire.children[0])
        plan_range(col.values, Math.max(first, 0), stops.size, wire.children[1])
      end

      # Gives a plain column the dictionary encoding that its field declares.
      private def encode_dictionary(col : Arrow::ColumnArray) : Arrow::DictionaryArray
        return Arrow::DictionaryArray.encode(col, @pool) if col.is_a?(Arrow::Utf8ViewArray)
        Arrow::Handles.collect do |handles|
          keys = handles.add(Arrow::AlignedBuffer.allocate(col.length.to_i64 * 4, pool: @pool, zero: false))
          target = keys.as_ptr(Int32)
          col.length.times { |i| target[i] = i }
          validity = handles.add(col.validity.try(&.retain))
          Arrow::DictionaryArray.new(Arrow::Int32Array.new(keys, col.length), handles.add(col.retain), validity)
        end
      end

      private def plan_dictionary(col : Arrow::DictionaryArray, wire : WireField) : Nil
        values = col.values
        id = wire.dictionary_id
        tracker = @tracker
        unless id && tracker
          plain = values.is_a?(Arrow::Utf8ViewArray) ? col.decode_utf8(@pool) : unpack_dictionary(col, @pool)
          return plan_temporary(plain, wire)
        end

        # The format has no dictionary of dictionaries, so expand inner encodings.
        while values.is_a?(Arrow::DictionaryArray | Arrow::ConstantArray)
          values = values.is_a?(Arrow::ConstantArray) ? Arrow::Kernels.materialize_constant(values, @pool) : unpack_dictionary(values, @pool)
          @arrays << values
        end

        base = tracker.register(id, values) do |part, delta|
          plan_dictionary_message(id, part, delta, wire)
        end
        push_node(col)
        push_keys(col, base, values.length, wire.index_type)
      end

      private def plan_dictionary_message(id : Int64, values : Arrow::ColumnArray, delta : Bool, wire : WireField) : Nil
        kept = values.retain
        planner = MessagePlanner.new(@tracker, @options, @pool, @messages, @source)
        begin
          planner.plan_temporary(kept, wire.without_dictionary)
          @messages << planner.finish(kept.length, id, delta)
        rescue ex
          planner.release
          raise ex
        end
      end

      # Appends the keys of `col` shifted by `base`, as `index_type`.
      private def push_keys(col : Arrow::DictionaryArray, base : Int32, size : Int32, index_type : Arrow::DataType) : Nil
        length = col.length
        keys = col.keys.values_ptr
        validity = col.null_count > 0 ? col.validity : nil
        limit = size.to_u32!
        invalid = false
        length.times { |i| invalid |= keys[i].to_u32! >= limit && (validity.nil? || validity.valid?(i)) }
        raise Error.new("Arrow IPC dictionary column has a key outside its #{size} values") if invalid

        if index_type.kind.int32? && base == 0
          return push_bytes(keys.as(Pointer(UInt8)), length.to_i64 * 4)
        end
        case index_type.kind
        when .int8?   then convert_keys(Int8, keys, length, validity, base, size)
        when .int16?  then convert_keys(Int16, keys, length, validity, base, size)
        when .int32?  then convert_keys(Int32, keys, length, validity, base, size)
        when .int64?  then convert_keys(Int64, keys, length, validity, base, size)
        when .uint8?  then convert_keys(UInt8, keys, length, validity, base, size)
        when .uint16? then convert_keys(UInt16, keys, length, validity, base, size)
        when .uint32? then convert_keys(UInt32, keys, length, validity, base, size)
        else               convert_keys(UInt64, keys, length, validity, base, size)
        end
      ensure
        Arrow.keep_alive(col)
      end

      private def convert_keys(type : T.class, keys : Pointer(Int32), length : Int32, validity : Arrow::ValidityBitmap?, base : Int32, size : Int32) : Nil forall T
        if size > 0 && base.to_i64 + size - 1 > T::MAX
          raise Error.new(
            "Arrow IPC dictionary of #{base.to_i64 + size} values does not fit the #{T} indices of the schema; " \
            "write with WriteOptions.new(dictionaries: false), or with a schema that has wider indices"
          )
        end
        buffer = Arrow::AlignedBuffer.allocate(length.to_i64 * sizeof(T), pool: @pool, zero: false)
        @temp_buffers << buffer
        target = buffer.as_ptr(T)
        length.times { |i| target[i] = validity.nil? || validity.valid?(i) ? T.new!(keys[i] &+ base) : T.zero }
        push_bytes(buffer.data_ptr, buffer.byte_length)
      ensure
        Arrow.keep_alive(buffer)
      end

      private def extract_bitmap_bytes(bm : Arrow::ValidityBitmap) : Bytes
        byte_len = Arrow::ValidityBitmap.bytes_for_bits(bm.length)
        return Bytes.empty if byte_len == 0

        bit_off = bm.bit_offset
        if (bit_off & 7) == 0
          Bytes.new(bm.buffer.data_ptr + (bit_off >> 3), byte_len)
        else
          buf = Arrow::AlignedBuffer.allocate(byte_len.to_i64, pool: @pool, zero: false)
          @temp_buffers << buf
          src_byte_off = bit_off >> 3
          src_total_bytes = Arrow::ValidityBitmap.bytes_for_bits(bit_off + bm.length)
          src = bm.buffer.data_ptr + src_byte_off
          dst = buf.data_ptr
          shift = bit_off & 7
          inv_shift = 8 - shift

          i = 0
          while i < byte_len
            lo = src[i] >> shift
            hi = (src_byte_off + i + 1 < src_total_bytes) ? (src[i + 1] << inv_shift) : 0_u8
            dst[i] = lo | hi
            i += 1
          end

          rem = bm.length & 7
          if rem > 0
            dst[byte_len - 1] &= ((1_u8 << rem) - 1_u8)
          end
          buf.to_slice
        end
      ensure
        Arrow.keep_alive(bm, buf)
      end

      # Expands `col` to its value type.
      private def unpack_dictionary(col : Arrow::DictionaryArray, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        values = col.values
        if col.null_count > 0
          rows = Array(Int32).new(col.length) do |i|
            next -1 if col.null?(i)
            key = col.key_at(i)
            raise Error.new("Arrow IPC dictionary column has a key outside its #{values.length} values") if key < 0
            key
          end
          return Arrow::Kernels.take_nullable(values, rows, pool)
        end
        # Keys below zero become ones beyond any length, which are refused.
        keys = col.keys.values.retain
        selection = Arrow::SelectionVector.new(keys, col.length)
        begin
          Arrow::Kernels.take(values, selection, pool)
        ensure
          selection.release
        end
      end
    end
  end
end
