require "arrow-buffer"

module Arrow
  module IPC
    # Pure-Crystal Flatbuffers binary builder & reader implementing the official
    # Flatbuffers wire specification (little-endian scalars, vtables with
    # deduplication, tables, vectors, strings, and aligned inline structs).
    module FlatBuffers
      # Builds Flatbuffers payloads back-to-front per the binary specification.
      class Builder
        @buf : Bytes
        @head : Int32
        @minalign : Int32 = 1
        @nested : Bool = false
        @object_start : UInt32 = 0_u32
        @vtable : Array(UInt32) = [] of UInt32
        @vtable_entries : Array(UInt16) = [] of UInt16
        @vtables : Array(UInt32) = [] of UInt32
        @vector_num_elems : Int32 = 0
        @finished : Bool = false
        @force_defaults : Bool = false

        property? force_defaults : Bool

        def initialize(initial_size : Int32 = 256)
          cap = initial_size < 16 ? 16 : initial_size
          @buf = Bytes.new(cap, 0_u8)
          @head = cap
        end

        # Creates a builder backed by an existing scratch buffer (e.g., stack-allocated).
        # Transparently grows to a heap buffer if more space is required.
        def initialize(buffer : Bytes)
          if buffer.size < 16
            @buf = Bytes.new(16, 0_u8)
            @head = 16
          else
            @buf = buffer
            @head = buffer.size
          end
        end

        # Current offset from the end of the internal buffer.
        @[AlwaysInline]
        def current_offset : UInt32
          (@buf.size - @head).to_u32
        end

        # Pads buffer so that `current_offset + additional_bytes` is aligned to `size`.
        def prep(size : Int32, additional_bytes : Int32 = 0) : Nil
          @minalign = size if size > @minalign
          cur = (@buf.size - @head) + additional_bytes
          rem = cur & (size - 1)
          align_size = rem == 0 ? 0 : size - rem
          grow_buffer(align_size + size + additional_bytes)
          pad(align_size)
        end

        def pad(bytes : Int32) : Nil
          return if bytes <= 0
          grow_buffer(bytes)
          @head -= bytes
          @buf[@head, bytes].fill(0_u8)
        end

        # Raw unaligned little-endian placement (caller must have called `prep`).
        @[AlwaysInline]
        def place_bool(v : Bool) : Nil
          place_u8(v ? 1_u8 : 0_u8)
        end

        @[AlwaysInline]
        def place_u8(v : UInt8) : Nil
          @head -= 1
          @buf[@head] = v
        end

        @[AlwaysInline]
        def place_i8(v : Int8) : Nil
          place_u8(v.to_u8!)
        end

        @[AlwaysInline]
        def place_u16(v : UInt16) : Nil
          @head -= 2
          {% unless flag?(:big_endian) %}
            Intrinsics.memcpy((@buf.to_unsafe + @head).as(Void*), pointerof(v).as(Void*), 2_u64, false)
          {% else %}
            IO::ByteFormat::LittleEndian.encode(v, @buf[@head, 2])
          {% end %}
        end

        @[AlwaysInline]
        def place_i16(v : Int16) : Nil
          @head -= 2
          {% unless flag?(:big_endian) %}
            Intrinsics.memcpy((@buf.to_unsafe + @head).as(Void*), pointerof(v).as(Void*), 2_u64, false)
          {% else %}
            IO::ByteFormat::LittleEndian.encode(v, @buf[@head, 2])
          {% end %}
        end

        @[AlwaysInline]
        def place_u32(v : UInt32) : Nil
          @head -= 4
          {% unless flag?(:big_endian) %}
            Intrinsics.memcpy((@buf.to_unsafe + @head).as(Void*), pointerof(v).as(Void*), 4_u64, false)
          {% else %}
            IO::ByteFormat::LittleEndian.encode(v, @buf[@head, 4])
          {% end %}
        end

        @[AlwaysInline]
        def place_i32(v : Int32) : Nil
          @head -= 4
          {% unless flag?(:big_endian) %}
            Intrinsics.memcpy((@buf.to_unsafe + @head).as(Void*), pointerof(v).as(Void*), 4_u64, false)
          {% else %}
            IO::ByteFormat::LittleEndian.encode(v, @buf[@head, 4])
          {% end %}
        end

        @[AlwaysInline]
        def place_u64(v : UInt64) : Nil
          @head -= 8
          {% unless flag?(:big_endian) %}
            Intrinsics.memcpy((@buf.to_unsafe + @head).as(Void*), pointerof(v).as(Void*), 8_u64, false)
          {% else %}
            IO::ByteFormat::LittleEndian.encode(v, @buf[@head, 8])
          {% end %}
        end

        @[AlwaysInline]
        def place_i64(v : Int64) : Nil
          @head -= 8
          {% unless flag?(:big_endian) %}
            Intrinsics.memcpy((@buf.to_unsafe + @head).as(Void*), pointerof(v).as(Void*), 8_u64, false)
          {% else %}
            IO::ByteFormat::LittleEndian.encode(v, @buf[@head, 8])
          {% end %}
        end

        @[AlwaysInline]
        def place_f32(v : Float32) : Nil
          @head -= 4
          {% unless flag?(:big_endian) %}
            Intrinsics.memcpy((@buf.to_unsafe + @head).as(Void*), pointerof(v).as(Void*), 4_u64, false)
          {% else %}
            IO::ByteFormat::LittleEndian.encode(v, @buf[@head, 4])
          {% end %}
        end

        @[AlwaysInline]
        def place_f64(v : Float64) : Nil
          @head -= 8
          {% unless flag?(:big_endian) %}
            Intrinsics.memcpy((@buf.to_unsafe + @head).as(Void*), pointerof(v).as(Void*), 8_u64, false)
          {% else %}
            IO::ByteFormat::LittleEndian.encode(v, @buf[@head, 8])
          {% end %}
        end

        # Places a relative forward `uoffset_t` pointing to `target_offset`.
        @[AlwaysInline]
        def place_uoffset(target_offset : UInt32) : Nil
          rel = (current_offset + 4_u32) - target_offset
          place_u32(rel)
        end

        # Aligned scalar prepend helpers.
        def prepend_bool(v : Bool) : Nil
          prep(1, 0)
          place_bool(v)
        end

        def prepend_u8(v : UInt8) : Nil
          prep(1, 0)
          place_u8(v)
        end

        def prepend_i8(v : Int8) : Nil
          prep(1, 0)
          place_i8(v)
        end

        def prepend_u16(v : UInt16) : Nil
          prep(2, 0)
          place_u16(v)
        end

        def prepend_i16(v : Int16) : Nil
          prep(2, 0)
          place_i16(v)
        end

        def prepend_u32(v : UInt32) : Nil
          prep(4, 0)
          place_u32(v)
        end

        def prepend_i32(v : Int32) : Nil
          prep(4, 0)
          place_i32(v)
        end

        def prepend_u64(v : UInt64) : Nil
          prep(8, 0)
          place_u64(v)
        end

        def prepend_i64(v : Int64) : Nil
          prep(8, 0)
          place_i64(v)
        end

        def prepend_f32(v : Float32) : Nil
          prep(4, 0)
          place_f32(v)
        end

        def prepend_f64(v : Float64) : Nil
          prep(8, 0)
          place_f64(v)
        end

        def prepend_uoffset(target_offset : UInt32) : Nil
          prep(4, 0)
          place_uoffset(target_offset)
        end

        # Begins building a Flatbuffers table with `num_fields` vtable slots.
        def start_object(num_fields : Int32) : Nil
          raise Error.new("FlatBuffers::Builder cannot nest objects") if @nested
          @nested = true
          @vtable.clear
          num_fields.times { @vtable << 0_u32 }
          @object_start = current_offset
        end

        # Records the current buffer offset in vtable slot `voffset`.
        def slot(voffset : Int32) : Nil
          @vtable[voffset] = current_offset
        end

        def add_bool(voffset : Int32, v : Bool, default : Bool = false) : Nil
          if @force_defaults || v != default
            prepend_bool(v)
            slot(voffset)
          end
        end

        def add_u8(voffset : Int32, v : UInt8, default : UInt8 = 0_u8) : Nil
          if @force_defaults || v != default
            prepend_u8(v)
            slot(voffset)
          end
        end

        def add_i8(voffset : Int32, v : Int8, default : Int8 = 0_i8) : Nil
          if @force_defaults || v != default
            prepend_i8(v)
            slot(voffset)
          end
        end

        def add_u16(voffset : Int32, v : UInt16, default : UInt16 = 0_u16) : Nil
          if @force_defaults || v != default
            prepend_u16(v)
            slot(voffset)
          end
        end

        def add_i16(voffset : Int32, v : Int16, default : Int16 = 0_i16) : Nil
          if @force_defaults || v != default
            prepend_i16(v)
            slot(voffset)
          end
        end

        def add_u32(voffset : Int32, v : UInt32, default : UInt32 = 0_u32) : Nil
          if @force_defaults || v != default
            prepend_u32(v)
            slot(voffset)
          end
        end

        def add_i32(voffset : Int32, v : Int32, default : Int32 = 0_i32) : Nil
          if @force_defaults || v != default
            prepend_i32(v)
            slot(voffset)
          end
        end

        def add_u64(voffset : Int32, v : UInt64, default : UInt64 = 0_u64) : Nil
          if @force_defaults || v != default
            prepend_u64(v)
            slot(voffset)
          end
        end

        def add_i64(voffset : Int32, v : Int64, default : Int64 = 0_i64) : Nil
          if @force_defaults || v != default
            prepend_i64(v)
            slot(voffset)
          end
        end

        def add_f32(voffset : Int32, v : Float32, default : Float32 = 0.0_f32) : Nil
          if @force_defaults || v != default
            prepend_f32(v)
            slot(voffset)
          end
        end

        def add_f64(voffset : Int32, v : Float64, default : Float64 = 0.0_f64) : Nil
          if @force_defaults || v != default
            prepend_f64(v)
            slot(voffset)
          end
        end

        # Adds a table, string, or vector offset field.
        def add_uoffset(voffset : Int32, off : UInt32) : Nil
          if off != 0_u32
            prepend_uoffset(off)
            slot(voffset)
          end
        end

        # Adds an inline struct field whose bytes were just written at `struct_off`.
        def add_struct(voffset : Int32, struct_off : UInt32) : Nil
          if struct_off != 0_u32
            unless struct_off == current_offset
              raise Error.new("FlatBuffers inline struct must be written directly in table")
            end
            slot(voffset)
          end
        end

        # Finishes the current table, emits or deduplicates its vtable, patches
        # the table's vtable soffset, and returns the table offset.
        def end_object : UInt32
          raise Error.new("FlatBuffers::Builder end_object called without start_object") unless @nested

          # Placeholder for soffset_t pointing to vtable
          prepend_i32(0_i32)
          vtableloc = current_offset

          # Trim trailing unset slots
          trimmed_len = @vtable.size
          while trimmed_len > 0 && @vtable[trimmed_len - 1] == 0_u32
            trimmed_len -= 1
          end

          vtable_size = (4 + trimmed_len * 2).to_u16
          object_size = (vtableloc - @object_start).to_u16

          entries = @vtable_entries
          entries.clear
          trimmed_len.times do |i|
            off = @vtable[i]
            entries << (off == 0_u32 ? 0_u16 : (vtableloc - off).to_u16)
          end

          # Check if an identical vtable was already emitted
          existing_vtable = find_matching_vtable(vtable_size, object_size, entries)

          vtable_offset = if existing_vtable
                            existing_vtable
                          else
                            (trimmed_len - 1).downto(0) do |i|
                              prepend_u16(entries[i])
                            end
                            prepend_u16(object_size)
                            prepend_u16(vtable_size)
                            off = current_offset
                            @vtables << off
                            off
                          end

          # Patch table's leading soffset_t: reader computes vtable_pos = table_pos - soffset
          soffset = vtable_offset.to_i32 - vtableloc.to_i32
          table_pos = @buf.size - vtableloc.to_i32
          {% unless flag?(:big_endian) %}
            Intrinsics.memcpy((@buf.to_unsafe + table_pos).as(Void*), pointerof(soffset).as(Void*), 4_u64, false)
          {% else %}
            IO::ByteFormat::LittleEndian.encode(soffset, @buf[table_pos, 4])
          {% end %}

          @nested = false
          vtableloc
        end

        # Starts building a vector of `num_elems` elements of `elem_size` bytes
        # aligned to `alignment`. Elements must be written in reverse order.
        def start_vector(elem_size : Int32, num_elems : Int32, alignment : Int32) : Nil
          raise Error.new("FlatBuffers::Builder cannot nest vectors") if @nested
          @nested = true
          @vector_num_elems = num_elems
          total = elem_size * num_elems
          prep(4, total)
          prep(alignment, total)
        end

        # Finishes the current vector by placing its 4-byte length prefix.
        def end_vector(num_elems : Int32 = @vector_num_elems) : UInt32
          raise Error.new("FlatBuffers::Builder end_vector called without start_vector") unless @nested
          @nested = false
          place_u32(num_elems.to_u32)
          current_offset
        end

        # Creates a vector of table/string/vector offsets.
        def create_offset_vector(offsets : Array(UInt32)) : UInt32
          start_vector(4, offsets.size, 4)
          (offsets.size - 1).downto(0) do |i|
            prepend_uoffset(offsets[i])
          end
          end_vector(offsets.size)
        end

        # Creates a vector of Int64 scalars.
        def create_i64_vector(values : Array(Int64)) : UInt32
          start_vector(8, values.size, 8)
          (values.size - 1).downto(0) do |i|
            place_i64(values[i])
          end
          end_vector(values.size)
        end

        # Creates a null-terminated UTF-8 Flatbuffers string.
        def create_string(str : String) : UInt32
          bytes = str.to_slice
          prepend_u8(0_u8)
          start_vector(1, bytes.size, 1)
          if bytes.size > 0
            grow_buffer(bytes.size)
            @head -= bytes.size
            bytes.copy_to(@buf[@head, bytes.size])
          end
          end_vector(bytes.size)
        end

        # Creates a raw byte vector.
        def create_byte_vector(bytes : Bytes) : UInt32
          start_vector(1, bytes.size, 1)
          if bytes.size > 0
            grow_buffer(bytes.size)
            @head -= bytes.size
            bytes.copy_to(@buf[@head, bytes.size])
          end
          end_vector(bytes.size)
        end

        # Finishes the Flatbuffer with `root_table` as root and returns the
        # completed byte slice.
        def finish(root_table : UInt32) : Bytes
          prep(@minalign, 4)
          place_uoffset(root_table)
          @finished = true
          finished_bytes
        end

        # Finishes the Flatbuffer and returns a zero-copy slice aliasing the
        # builder's backing buffer.
        def finish_slice(root_table : UInt32) : Bytes
          prep(@minalign, 4)
          place_uoffset(root_table)
          @finished = true
          @buf[@head, @buf.size - @head]
        end

        def finished_bytes : Bytes
          raise Error.new("FlatBuffers::Builder not yet finished") unless @finished
          len = @buf.size - @head
          result = Bytes.new(len)
          @buf[@head, len].copy_to(result) if len > 0
          result
        end

        private def grow_buffer(min_free : Int32) : Nil
          return if @head >= min_free

          used = @buf.size - @head
          new_cap = @buf.size
          while new_cap - used < min_free
            new_cap *= 2
          end
          new_buf = Bytes.new(new_cap, 0_u8)
          new_head = new_cap - used
          @buf[@head, used].copy_to(new_buf[new_head, used]) if used > 0
          @buf = new_buf
          @head = new_head
        end

        private def find_matching_vtable(
          vtable_size : UInt16,
          object_size : UInt16,
          entries : Array(UInt16),
        ) : UInt32?
          buf_ptr = @buf.to_unsafe
          buf_size = @buf.size
          ent_ptr = entries.to_unsafe
          ent_len = entries.size
          @vtables.each do |vt_off|
            pos = buf_size - vt_off.to_i32
            {% unless flag?(:big_endian) %}
              vt_sz = 0_u16
              obj_sz = 0_u16
              Intrinsics.memcpy(pointerof(vt_sz).as(Void*), (buf_ptr + pos).as(Void*), 2_u64, false)
              next unless vt_sz == vtable_size
              Intrinsics.memcpy(pointerof(obj_sz).as(Void*), (buf_ptr + pos + 2).as(Void*), 2_u64, false)
              next unless obj_sz == object_size

              match = true
              i = 0
              while i < ent_len
                val = 0_u16
                Intrinsics.memcpy(pointerof(val).as(Void*), (buf_ptr + pos + 4 + i * 2).as(Void*), 2_u64, false)
                if val != ent_ptr[i]
                  match = false
                  break
                end
                i += 1
              end
              return vt_off if match
            {% else %}
              next unless IO::ByteFormat::LittleEndian.decode(UInt16, @buf[pos, 2]) == vtable_size
              next unless IO::ByteFormat::LittleEndian.decode(UInt16, @buf[pos + 2, 2]) == object_size

              match = true
              entries.each_with_index do |entry, i|
                if IO::ByteFormat::LittleEndian.decode(UInt16, @buf[pos + 4 + i * 2, 2]) != entry
                  match = false
                  break
                end
              end
              return vt_off if match
            {% end %}
          end
          nil
        end
      end

      # Zero-copy Flatbuffers table reader operating over an immutable `Bytes` slice.
      struct Table
        getter bytes : Bytes
        getter pos : Int32

        def self.root(bytes : Bytes) : Table
          raise Error.new("FlatBuffers buffer too small (#{bytes.size} bytes)") if bytes.size < 4
          root_pos_i64 = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[0, 4]).to_i64
          if root_pos_i64 < 4_i64 || root_pos_i64 + 4_i64 > bytes.size.to_i64
            raise Error.new("FlatBuffers root offset #{root_pos_i64} out of bounds for size #{bytes.size}")
          end
          new(bytes, root_pos_i64.to_i32)
        end

        def initialize(@bytes : Bytes, @pos : Int32)
          if @pos < 0 || @pos + 4 > @bytes.size
            raise Error.new("FlatBuffers table position #{@pos} out of bounds for size #{@bytes.size}")
          end
        end

        @[AlwaysInline]
        def vtable_pos : Int32
          vt_pos = @pos.to_i64 - read_i32(@pos).to_i64
          if vt_pos < 0_i64 || vt_pos + 4_i64 > @bytes.size.to_i64
            raise Error.new("FlatBuffers vtable position #{vt_pos} out of bounds")
          end
          vt_pos.to_i32
        end

        # Returns the absolute byte offset of field `slot` (0-based), or `0` if absent.
        @[AlwaysInline]
        def field_pos(slot : Int32) : Int32
          voffset(4 + slot * 2)
        end

        # Returns the absolute byte offset of the field at vtable byte offset `vt_byte_off`, or `0` if absent.
        @[AlwaysInline]
        def voffset(vt_byte_off : Int32) : Int32
          vt_pos = vtable_pos
          vt_len = read_u16(vt_pos).to_i32
          if vt_len < 4 || vt_pos.to_i64 + vt_len.to_i64 > @bytes.size.to_i64
            raise Error.new("FlatBuffers vtable length #{vt_len} out of bounds")
          end
          return 0 if vt_byte_off + 2 > vt_len
          rel = read_u16(vt_pos + vt_byte_off).to_i32
          return 0 if rel == 0
          abs = @pos.to_i64 + rel.to_i64
          if abs < 0_i64 || abs >= @bytes.size.to_i64
            raise Error.new("FlatBuffers field offset #{abs} out of bounds")
          end
          abs.to_i32
        end

        def get_bool(slot : Int32, default : Bool = false) : Bool
          fpos = field_pos(slot)
          fpos == 0 ? default : read_u8(fpos) != 0_u8
        end

        def get_u8(slot : Int32, default : UInt8 = 0_u8) : UInt8
          fpos = field_pos(slot)
          fpos == 0 ? default : read_u8(fpos)
        end

        def get_i8(slot : Int32, default : Int8 = 0_i8) : Int8
          fpos = field_pos(slot)
          fpos == 0 ? default : read_u8(fpos).to_i8!
        end

        def get_u16(slot : Int32, default : UInt16 = 0_u16) : UInt16
          fpos = field_pos(slot)
          fpos == 0 ? default : read_u16(fpos)
        end

        def get_i16(slot : Int32, default : Int16 = 0_i16) : Int16
          fpos = field_pos(slot)
          fpos == 0 ? default : read_i16(fpos)
        end

        def get_u32(slot : Int32, default : UInt32 = 0_u32) : UInt32
          fpos = field_pos(slot)
          fpos == 0 ? default : read_u32(fpos)
        end

        def get_i32(slot : Int32, default : Int32 = 0_i32) : Int32
          fpos = field_pos(slot)
          fpos == 0 ? default : read_i32(fpos)
        end

        def get_u64(slot : Int32, default : UInt64 = 0_u64) : UInt64
          fpos = field_pos(slot)
          fpos == 0 ? default : read_u64(fpos)
        end

        def get_i64(slot : Int32, default : Int64 = 0_i64) : Int64
          fpos = field_pos(slot)
          fpos == 0 ? default : read_i64(fpos)
        end

        def get_f32(slot : Int32, default : Float32 = 0.0_f32) : Float32
          fpos = field_pos(slot)
          fpos == 0 ? default : read_f32(fpos)
        end

        def get_f64(slot : Int32, default : Float64 = 0.0_f64) : Float64
          fpos = field_pos(slot)
          fpos == 0 ? default : read_f64(fpos)
        end

        def get_string(slot : Int32) : String?
          fpos = field_pos(slot)
          return nil if fpos == 0
          str_pos = fpos.to_i64 + read_u32(fpos).to_i64
          if str_pos < 0_i64 || str_pos + 4_i64 > @bytes.size.to_i64
            raise Error.new("FlatBuffers string offset #{str_pos} out of bounds")
          end
          len = read_u32(str_pos.to_i32).to_i64
          if len < 0_i64 || str_pos + 4_i64 + len > @bytes.size.to_i64
            raise Error.new("FlatBuffers string length #{len} out of bounds")
          end
          String.new(@bytes[str_pos.to_i32 + 4, len.to_i32])
        end

        def get_table(slot : Int32) : Table?
          fpos = field_pos(slot)
          return nil if fpos == 0
          sub_pos = fpos.to_i64 + read_u32(fpos).to_i64
          if sub_pos < 0_i64 || sub_pos + 4_i64 > @bytes.size.to_i64
            raise Error.new("FlatBuffers sub-table offset #{sub_pos} out of bounds")
          end
          Table.new(@bytes, sub_pos.to_i32)
        end

        # Returns the starting byte offset of an inline struct field, or `nil` if absent.
        def get_struct_pos(slot : Int32) : Int32?
          fpos = field_pos(slot)
          fpos == 0 ? nil : fpos
        end

        # Returns `{elements_start_pos, element_count}` for a vector field, or `nil` if absent.
        # Validates that `element_count * elem_size` fits inside `@bytes` to prevent OOM allocation bombs.
        def vector_info(slot : Int32, elem_size : Int32 = 1) : {Int32, Int32}?
          fpos = field_pos(slot)
          return nil if fpos == 0
          vec_pos = fpos.to_i64 + read_u32(fpos).to_i64
          if vec_pos < 0_i64 || vec_pos + 4_i64 > @bytes.size.to_i64
            raise Error.new("FlatBuffers vector offset #{vec_pos} out of bounds")
          end
          len = read_u32(vec_pos.to_i32).to_i64
          data_pos = vec_pos + 4_i64
          byte_span = len * elem_size.to_i64
          if len < 0_i64 || len > Int32::MAX.to_i64 || byte_span > (@bytes.size.to_i64 - data_pos)
            raise Error.new("FlatBuffers vector length #{len} (elem_size=#{elem_size}) exceeds buffer size #{@bytes.size}")
          end
          {data_pos.to_i32, len.to_i32}
        end

        def get_table_vector(slot : Int32) : Array(Table)
          info = vector_info(slot, elem_size: 4)
          return [] of Table unless info
          data_pos, len = info
          Array(Table).new(len) do |i|
            epos = data_pos + i * 4
            sub_pos = epos.to_i64 + read_u32(epos).to_i64
            if sub_pos < 0_i64 || sub_pos + 4_i64 > @bytes.size.to_i64
              raise Error.new("FlatBuffers table vector element offset #{sub_pos} out of bounds")
            end
            Table.new(@bytes, sub_pos.to_i32)
          end
        end

        def get_i64_vector(slot : Int32) : Array(Int64)
          info = vector_info(slot, elem_size: 8)
          return [] of Int64 unless info
          data_pos, len = info
          Array(Int64).new(len) { |i| read_i64(data_pos + i * 8) }
        end

        def get_byte_vector(slot : Int32) : Bytes?
          info = vector_info(slot, elem_size: 1)
          return nil unless info
          data_pos, len = info
          @bytes[data_pos, len]
        end

        @[AlwaysInline]
        def read_u8(offset : Int32) : UInt8
          @bytes[offset]
        end

        @[AlwaysInline]
        def read_u16(offset : Int32) : UInt16
          {% unless flag?(:big_endian) %}
            raise IndexError.new if offset < 0 || offset + 2 > @bytes.size
            v = 0_u16
            Intrinsics.memcpy(pointerof(v).as(Void*), (@bytes.to_unsafe + offset).as(Void*), 2_u64, false)
            v
          {% else %}
            IO::ByteFormat::LittleEndian.decode(UInt16, @bytes[offset, 2])
          {% end %}
        end

        @[AlwaysInline]
        def read_i16(offset : Int32) : Int16
          {% unless flag?(:big_endian) %}
            raise IndexError.new if offset < 0 || offset + 2 > @bytes.size
            v = 0_i16
            Intrinsics.memcpy(pointerof(v).as(Void*), (@bytes.to_unsafe + offset).as(Void*), 2_u64, false)
            v
          {% else %}
            IO::ByteFormat::LittleEndian.decode(Int16, @bytes[offset, 2])
          {% end %}
        end

        @[AlwaysInline]
        def read_u32(offset : Int32) : UInt32
          {% unless flag?(:big_endian) %}
            raise IndexError.new if offset < 0 || offset + 4 > @bytes.size
            v = 0_u32
            Intrinsics.memcpy(pointerof(v).as(Void*), (@bytes.to_unsafe + offset).as(Void*), 4_u64, false)
            v
          {% else %}
            IO::ByteFormat::LittleEndian.decode(UInt32, @bytes[offset, 4])
          {% end %}
        end

        @[AlwaysInline]
        def read_i32(offset : Int32) : Int32
          {% unless flag?(:big_endian) %}
            raise IndexError.new if offset < 0 || offset + 4 > @bytes.size
            v = 0_i32
            Intrinsics.memcpy(pointerof(v).as(Void*), (@bytes.to_unsafe + offset).as(Void*), 4_u64, false)
            v
          {% else %}
            IO::ByteFormat::LittleEndian.decode(Int32, @bytes[offset, 4])
          {% end %}
        end

        @[AlwaysInline]
        def read_u64(offset : Int32) : UInt64
          {% unless flag?(:big_endian) %}
            raise IndexError.new if offset < 0 || offset + 8 > @bytes.size
            v = 0_u64
            Intrinsics.memcpy(pointerof(v).as(Void*), (@bytes.to_unsafe + offset).as(Void*), 8_u64, false)
            v
          {% else %}
            IO::ByteFormat::LittleEndian.decode(UInt64, @bytes[offset, 8])
          {% end %}
        end

        @[AlwaysInline]
        def read_i64(offset : Int32) : Int64
          {% unless flag?(:big_endian) %}
            raise IndexError.new if offset < 0 || offset + 8 > @bytes.size
            v = 0_i64
            Intrinsics.memcpy(pointerof(v).as(Void*), (@bytes.to_unsafe + offset).as(Void*), 8_u64, false)
            v
          {% else %}
            IO::ByteFormat::LittleEndian.decode(Int64, @bytes[offset, 8])
          {% end %}
        end

        @[AlwaysInline]
        def read_f32(offset : Int32) : Float32
          {% unless flag?(:big_endian) %}
            raise IndexError.new if offset < 0 || offset + 4 > @bytes.size
            v = 0.0_f32
            Intrinsics.memcpy(pointerof(v).as(Void*), (@bytes.to_unsafe + offset).as(Void*), 4_u64, false)
            v
          {% else %}
            IO::ByteFormat::LittleEndian.decode(Float32, @bytes[offset, 4])
          {% end %}
        end

        @[AlwaysInline]
        def read_f64(offset : Int32) : Float64
          {% unless flag?(:big_endian) %}
            raise IndexError.new if offset < 0 || offset + 8 > @bytes.size
            v = 0.0_f64
            Intrinsics.memcpy(pointerof(v).as(Void*), (@bytes.to_unsafe + offset).as(Void*), 8_u64, false)
            v
          {% else %}
            IO::ByteFormat::LittleEndian.decode(Float64, @bytes[offset, 8])
          {% end %}
        end
      end
    end
  end
end
