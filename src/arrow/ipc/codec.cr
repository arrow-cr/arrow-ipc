require "sync"

module Arrow
  module IPC
    # Encodes batches of one schema as separate Arrow IPC messages, for transports that
    # frame messages themselves, such as Arrow Flight. Remembers which dictionary
    # values were already sent.
    #
    # Unlike the stream and file writers, keeps dictionary encoding by default. Send
    # `#schema_message` first, then the messages of each batch in order.
    #
    # Not safe for concurrent use.
    #
    # ```
    # encoder = Arrow::IPC::MessageEncoder.new(schema)
    # begin
    #   transport.send(encoder.schema_message.header, Bytes.empty)
    #   encoder.encode(batch) do |message|
    #     transport.send(message.header, message.body)
    #   end
    # ensure
    #   encoder.close
    # end
    # ```
    class MessageEncoder
      # Schema every encoded batch must match.
      getter schema : Arrow::Schema
      # Settings the messages are written with.
      getter options : WriteOptions

      # :nodoc:
      getter wires : Array(WireField)

      @tracker : DictionaryTracker?

      # Creates an encoder for `schema`. Temporary buffers come from `pool`.
      def self.new(schema : Arrow::Schema, options : WriteOptions = WriteOptions.new(dictionaries: true), pool : Arrow::MemoryPool = Arrow::MemoryPool.default) : self
        new(schema, options, pool, append_only: false)
      end

      # :nodoc:
      def initialize(@schema : Arrow::Schema, @options : WriteOptions, @pool : Arrow::MemoryPool, *, append_only : Bool)
        @wires = WireField.for_writing(@schema, @options)
        @tracker = DictionaryTracker.new(append_only, @options.dictionary_update) if @options.dictionaries?
      end

      # Returns the message describing `#schema`. It has no body.
      def schema_message : Message
        Message.new(:schema, MetadataCodec.encode_schema_message(@schema, @wires))
      end

      # Yields a message for each dictionary that `batch` changes, then the one for
      # `batch` itself. Each is valid only inside the block.
      def encode(batch : Arrow::RecordBatch, pool : Arrow::MemoryPool = @pool, & : Message ->) : Nil
        messages = encode(batch, pool)
        begin
          messages.each { |message| yield message }
        ensure
          messages.each(&.release)
        end
      end

      # Returns the messages for `batch`, dictionaries first. They refer to it and are valid until
      # `batch` is released. The caller must release each.
      def encode(batch : Arrow::RecordBatch, pool : Arrow::MemoryPool = @pool) : Array(Message)
        messages = [] of Message
        encode_into(messages, batch, pool)
        messages
      end

      protected def encode_into(messages : Array(Message), batch : Arrow::RecordBatch, pool : Arrow::MemoryPool) : Nil
        MessagePlanner.plan_batch(batch, @schema, @wires, @tracker, @options, pool, messages)
      end

      # Releases the dictionary values kept for comparison. Idempotent.
      def close : Nil
        @tracker.try(&.release)
      end
    end

    # Decodes separate Arrow IPC messages, such as those of an Arrow Flight stream,
    # keeping the dictionaries they refer to.
    #
    # Safe for concurrent use, though messages must arrive in order for the result
    # to make sense.
    #
    # ```
    # decoder = Arrow::IPC::MessageDecoder.new
    # begin
    #   transport.each_message do |header, body|
    #     next unless batch = decoder.decode(header, body)
    #     begin
    #       puts batch.row_count
    #     ensure
    #       batch.release
    #     end
    #   end
    # ensure
    #   decoder.close
    # end
    # ```
    class MessageDecoder
      @schema : Arrow::Schema?
      @dictionaries : DictionaryStore? = nil
      @lock = Sync::Mutex.new

      # Creates a decoder that learns its schema from the first schema message, unless
      # `schema` is given. Dictionaries are only decoded for a schema that came from
      # an IPC message.
      def initialize(@schema : Arrow::Schema? = nil, @pool : Arrow::MemoryPool = Arrow::MemoryPool.default)
      end

      # Schema received so far.
      def schema? : Arrow::Schema?
        @lock.synchronize { @schema }
      end

      # Schema received so far. Raises `Arrow::Error` before the schema message.
      def schema : Arrow::Schema
        schema? || raise Error.new("No Arrow IPC schema message was received yet")
      end

      # Decodes one message, encapsulated or a bare FlatBuffers `header`. Returns the
      # batch of a record batch message, which the caller must release, or `nil` for a
      # schema or dictionary message.
      #
      # `body` is copied when given as `Bytes`. Columns share an `AlignedBuffer`, which
      # stays the caller's to release.
      def decode(
        header : Bytes,
        body : Bytes | Arrow::AlignedBuffer = Bytes.empty,
        pool : Arrow::MemoryPool = @pool,
      ) : Arrow::RecordBatch?
        decode_message(WireCodec.unwrap_message_table(header), Body.new(body), pool)
      end

      protected def decode_message(table : FlatBuffers::Table, body : Body, pool : Arrow::MemoryPool) : Arrow::RecordBatch?
        IPC.wrap_decode_errors do
          @lock.synchronize do
            case kind = table.get_u8(1, 0_u8)
            when MESSAGE_HEADER_SCHEMA
              raise Error.new("Arrow IPC stream has a second schema message") if @schema
              @schema = MetadataCodec.parse_schema_message(table)
              nil
            when MESSAGE_HEADER_DICTIONARY_BATCH
              WireCodec.decode_dictionary_batch_message(table, body, require_schema, @dictionaries ||= DictionaryStore.new(pool), allow_replacement: true)
              nil
            when MESSAGE_HEADER_RECORD_BATCH
              WireCodec.decode_record_batch_message(table, body, require_schema, pool, @dictionaries)
            else
              raise UnsupportedError.new("Unsupported Arrow IPC message type #{kind}")
            end
          end
        end
      end

      private def require_schema : Arrow::Schema
        @schema || raise Error.new("Arrow IPC data message arrived before the schema")
      end

      # Releases the dictionaries kept for later messages. Idempotent. Batches already
      # returned stay valid.
      def close : Nil
        @lock.synchronize do
          @dictionaries.try(&.release)
          @dictionaries = nil
        end
      end
    end
  end
end
