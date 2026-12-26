module Arrow
  module IPC
    # Codec for record batch bodies.
    enum Compression
      # Plain buffers, readable without copying.
      None
      # LZ4 frame format: fast, moderate ratio.
      LZ4Frame
      # Zstandard: slower, better ratio.
      ZSTD
    end

    # How a dictionary-encoded column whose dictionary changed between batches is
    # written to a stream.
    enum DictionaryUpdate
      # Send the whole new dictionary.
      Replace
      # Send only the added values when the new dictionary extends the previous one,
      # and the whole dictionary otherwise. Some readers do not support deltas, and Arrow
      # C++ not those of values that contain dictionaries, which are always sent whole.
      Delta
    end

    # Settings for writing Arrow IPC streams, files, and messages.
    #
    # ```
    # options = Arrow::IPC::WriteOptions.new(compression: :zstd)
    # bytes = Arrow::IPC.encode_stream(schema, batches, options: options)
    # ```
    struct WriteOptions
      # Codec applied to every buffer that shrinks under it.
      getter compression : Compression
      # Zstandard level. LZ4 has only one.
      getter compression_level : Int32
      # Whether dictionary-encoded columns keep their encoding, as pyarrow does. Pass
      # `false` to write them as plain columns of their value type, for readers without
      # support for dictionaries.
      getter? dictionaries : Bool
      # How streams send a changed dictionary. Files always append, since the format
      # forbids replacing one.
      getter dictionary_update : DictionaryUpdate
      # Ids of the dictionary-encoded fields, in depth-first schema order. Fields with
      # the same id share one dictionary. By default a schema read from IPC keeps its
      # ids, and any other schema gets one id per field.
      getter dictionary_ids : Array(Int64)?

      def initialize(
        *,
        @compression : Compression = :none,
        @compression_level : Int32 = 1,
        @dictionaries : Bool = true,
        @dictionary_update : DictionaryUpdate = :replace,
        @dictionary_ids : Array(Int64)? = nil,
      )
      end
    end
  end
end
