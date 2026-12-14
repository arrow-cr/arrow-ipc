require "querious-engine"
require "./querious/arrow_ipc/flatbuffers"
require "./querious/arrow_ipc/ipc"

module Querious
  class Session
    def register_arrow_ipc(name : String, uri : String) : ArrowIpc::ArrowIpcTable
      store, path = @object_stores.resolve(uri)
      tbl = ArrowIpc::ArrowIpcTable.new(store, path)
      register_table(name, tbl)
      tbl
    end

    def write_arrow_ipc(
      plan : LogicalPlan | LogicalPlanBuilder,
      uri : String,
      file_format : Bool = true,
    ) : Int64
      store, path = @object_stores.resolve(uri)
      rows = 0_i64
      store.open_write(path) do |io|
        stream = execute_stream(plan)
        if file_format
          rows = ArrowIpc::FileWriter.write_stream(stream, io, memory_pool)
        else
          rows = ArrowIpc::StreamWriter.write_stream(stream, io, memory_pool)
        end
      end
      rows
    end
  end
end
