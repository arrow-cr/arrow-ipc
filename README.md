# querious-arrow-ipc

Pure-Crystal Apache Arrow IPC Stream and File (Feather v2 / `.arrow`) reader and writer for Querious—the Crystal equivalent of Rust's `arrow-ipc` crate in the Apache Arrow / DataFusion ecosystem.

## Features

- **Spec-compliant FlatBuffers codec:** Built-in zero-dependency `ArrowIpc::FlatBuffers::Builder` and `Table` reader implementing Arrow `Schema`, `RecordBatch`, `DictionaryBatch`, and `Footer` FlatBuffers messages.
- **Stream & Feather v2 File formats:** Provides `StreamReader` / `StreamWriter` (continuation-framed IPC streams for network/Flight/HTTP transport) and `FileReader` / `FileWriter` (`ARROW1` magic + footer for random-access `.arrow` files).
- **Projection & limit pushdown:** `ArrowIpcTable` decodes only requested columns and stops early on `LIMIT` queries.
- **Zero-leak `MemoryPool` integration:** Reads Arrow IPC buffers directly into `Querious::Columnar` off-GC `AlignedBuffer`s and `RecordBatch`es.
- **`Session` helpers:** Extends `Querious::Session` with `Session#register_arrow_ipc` and `Session#write_arrow_ipc`.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  querious-arrow-ipc:
    github: querious-cr/arrow-ipc
    branch: main
```

No external native libraries beyond `querious-engine` prerequisites are required.

## Quick Example

```crystal
require "querious-arrow-ipc"

session = Querious::Session.new
session.register_arrow_ipc("orders", "file:///data/orders.arrow")

plan = session.sql("SELECT id, total FROM orders WHERE total > 100")
rows = session.write_arrow_ipc(plan, "file:///tmp/high_value.arrow", file_format: true)
puts "Exported #{rows} rows in Feather v2 format"
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```
