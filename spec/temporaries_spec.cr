require "./spec_helper"
require "arrow-buffer/arrow/eager_gc"

# Arguments that nothing else refers to may be collected while a kernel runs, together with
# their memory. Only optimised builds do so (`crystal spec --release`).

private module Temporary
  # Not inlined, or the caller may still have the address of the result on its stack.
  @[NoInline]
  def self.batch(pool : Arrow::MemoryPool) : Arrow::RecordBatch
    numbers = Arrow::Int64Array.from_nullable(Array(Int64?).new(300) { |i| i % 5 == 0 ? nil : i.to_i64 }, pool: pool)
    texts = Arrow::Utf8ViewArray.from_nullable(Array(String?).new(300) { |i| i % 7 == 0 ? nil : "a value of some length #{i}" }, pool: pool)
    keys = Arrow::Int32Array.from_nullable(Array(Int32?).new(300) { |i| i % 5 == 0 ? nil : i % 2 }, pool: pool)
    words = Arrow::DictionaryArray.new(keys, Arrow::Utf8ViewArray.from_values(["x", "a longer value than fits"], pool: pool))
    Arrow::RecordBatch.new(schema(words.data_type), [numbers, texts, words] of Arrow::ColumnArray)
  end

  @[NoInline]
  def self.encode(encoder : Arrow::IPC::MessageEncoder, pool : Arrow::MemoryPool) : Array(Arrow::IPC::Message)
    encoder.encode(batch(pool))
  end

  def self.schema(words : Arrow::DataType) : Arrow::Schema
    Arrow::Schema.new([
      Arrow::Field.new("n", Arrow::DataType.int64),
      Arrow::Field.new("t", Arrow::DataType.utf8_view),
      Arrow::Field.new("w", words),
    ])
  end
end

describe "Arrow::IPC with temporary batches" do
  Arrow::IPC::Compression.each do |compression|
    it "has messages that keep the memory they point into (#{compression})" do
      pool = Arrow::MemoryPool.new
      batch = Temporary.batch(pool)
      options = Arrow::IPC::WriteOptions.new(compression: compression, dictionaries: true)
      encoder = Arrow::IPC::MessageEncoder.new(batch.schema, options, pool)
      expected = Arrow::IPC::MessageEncoder.new(batch.schema, options, pool).encode(batch).map(&.body)
      Arrow::EagerGC.run do
        messages = Temporary.encode(encoder, pool)
        # As a transport might that sends the messages later.
        Arrow::AlignedBuffer.allocate(64, pool: pool).release
        messages.map(&.body).should eq(expected)
        messages.each(&.release)
      end
      Arrow.keep_alive(batch)
    end

    it "writes and reads streams (#{compression})" do
      pool = Arrow::MemoryPool.new
      batch = Temporary.batch(pool)
      options = Arrow::IPC::WriteOptions.new(compression: compression, dictionaries: true)
      expected = Arrow::IPC.encode_stream(batch.schema, [batch], pool, options)
      Arrow::EagerGC.run do
        bytes = Arrow::IPC.encode_stream(batch.schema, [Temporary.batch(pool)], pool, options)
        bytes.should eq(expected)
        Arrow::IPC.decode_stream(bytes, pool)[1][0].value_equal?(batch).should be_true
      end
      Arrow.keep_alive(batch)
    end
  end
end
