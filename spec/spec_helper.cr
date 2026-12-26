require "spec"
require "../src/arrow-ipc"

def with_checked_pool(limit_bytes : Int64? = nil, &block : Arrow::MemoryPool ->)
  pool = Arrow::MemoryPool.new(limit_bytes: limit_bytes)
  begin
    yield pool
    pool.used_bytes.should eq(0_i64)
    pool.live_allocations.should eq(0_i64)
  ensure
    pool.trim_cache
  end
end

# Runs the block once per thread, or per fiber when threads are not available.
def in_threads(count : Int32, &block : Int32 ->) : Nil
  failures = Channel(Exception?).new(count)
  {% if flag?(:execution_context) %}
    context = Fiber::ExecutionContext::Parallel.new("spec", count)
  {% end %}
  count.times do |i|
    work = -> do
      begin
        block.call(i)
        failures.send(nil)
      rescue ex
        failures.send(ex)
      end
    end
    {% if flag?(:execution_context) %}
      context.spawn { work.call }
    {% else %}
      spawn { work.call }
    {% end %}
  end
  count.times { failures.receive.try { |ex| raise ex } }
end
