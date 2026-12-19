require "file_utils"
require "process"
require "../src/querious-arrow-ipc"

def assert_true(cond : Bool, msg : String) : Nil
  raise "ASSERTION FAILED: #{msg}" unless cond
end

def assert_eq(actual, expected, msg : String) : Nil
  unless actual == expected
    raise "ASSERTION FAILED: #{msg} (expected #{expected.inspect}, got #{actual.inspect})"
  end
end

def run_cmd(exe : String, args : Array(String)) : {Int32, String, String}
  out_io = IO::Memory.new
  err_io = IO::Memory.new
  status = Process.run(exe, args, output: out_io, error: err_io)
  {status.exit_code, out_io.to_s, err_io.to_s}
end

I8_EXP   = [1_i8, -128_i8, nil, 127_i8, 0_i8, -1_i8, 42_i8, nil]
I16_EXP  = [100_i16, -32768_i16, 32767_i16, nil, 0_i16, -500_i16, 1234_i16, 42_i16]
I32_EXP  = [1000_i32, -2147483648_i32, 2147483647_i32, 0_i32, nil, -99999_i32, 55555_i32, 7_i32]
I64_EXP  = [10_i64, -42_i64, nil, 0_i64, 9007199254740993_i64, -9007199254740993_i64, nil, 777_i64]
U32_EXP  = [0_u32, 1_u32, UInt32::MAX, nil, 123456_u32, 789_u32, 0_u32, 42_u32]
U64_EXP  = [0_u64, 1_u64, UInt64::MAX, 42_u64, nil, 98765432101234_u64, 7_u64, 99_u64]
F32_EXP  = [1.5_f32, nil, -3.25_f32, 0.0_f32, 12.75_f32, -0.125_f32, 100.5_f32, nil]
F64_EXP  = [1.5, nil, -3.25, 0.0, 42.125, nil, 99.75, -0.5]
BOOL_EXP = [true, false, true, nil, false, true, nil, true]
STR_EXP  = [
  "",
  "hello",
  nil,
  "this_is_an_outline_string_over_12_bytes",
  "twelve_chars",
  "café 🚀",
  "another_long_outline_utf8_payload_0123456789",
  nil,
]
BIN_EXP = [
  Bytes.empty,
  Bytes[0x00, 0x01, 0x02, 0xff],
  nil,
  Bytes[0xde, 0xad, 0xbe, 0xef, 0x10, 0x20, 0x30, 0x40, 0x50, 0x60, 0x70, 0x80, 0x90, 0xa0, 0xb0, 0xc0],
  nil,
  Bytes[0x41, 0x42, 0x43],
  Bytes[0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e],
  Bytes[0x00, 0x01, 0x02, 0xff],
]
TS_EXP = [
  1_700_000_000_000_000_i64,
  0_i64,
  nil,
  -1_000_000_i64,
  1_700_000_123_456_789_i64,
  nil,
  42_i64,
  1_700_001_000_000_000_i64,
]
DICT_EXP = [
  "us-east",
  "eu-central-long-region",
  nil,
  "us-east",
  "ap-south",
  "eu-central-long-region",
  nil,
  "ap-south",
]
LIST_EXP = [
  [1_i64, 2_i64],
  [] of Int64,
  nil,
  [10_i64, 20_i64, 30_i64],
  [99_i64],
  nil,
  [-5_i64, -6_i64],
  [42_i64],
]
STRUCT_VALID_EXP = [true, true, false, true, true, true, false, true]
STRUCT_A_EXP     = [100_i64, nil, 0_i64, 300_i64, 400_i64, 500_i64, 0_i64, nil]
STRUCT_B_EXP     = ["s0", "struct_outline_value_one", nil, nil, "s4", "struct_outline_value_five", nil, "s7"]

def build_crystal_rich_batch(pool : Querious::Columnar::MemoryPool) : Querious::Columnar::RecordBatch
  c_i8 = Querious::Columnar::Int8Array.from_nullable(I8_EXP, pool: pool)
  c_i16 = Querious::Columnar::Int16Array.from_nullable(I16_EXP, pool: pool)
  c_i32 = Querious::Columnar::Int32Array.from_nullable(I32_EXP, pool: pool)
  c_i64 = Querious::Columnar::Int64Array.from_nullable(I64_EXP, pool: pool)
  c_u32 = Querious::Columnar::UInt32Array.from_nullable(U32_EXP, pool: pool)
  c_u64 = Querious::Columnar::UInt64Array.from_nullable(U64_EXP, pool: pool)
  c_f32 = Querious::Columnar::Float32Array.from_nullable(F32_EXP, pool: pool)
  c_f64 = Querious::Columnar::Float64Array.from_nullable(F64_EXP, pool: pool)
  c_bool = Querious::Columnar::BooleanArray.from_nullable(BOOL_EXP, pool: pool)
  c_str = Querious::Columnar::Utf8ViewArray.from_nullable(STR_EXP, pool: pool)

  bin_b = Querious::Columnar::BinaryViewArrayBuilder.new(8, pool: pool)
  BIN_EXP.each do |b|
    if b.nil?
      bin_b.append_null
    else
      bin_b.append_bytes(b)
    end
  end
  c_bin = bin_b.finish

  ts_dt = Querious::Columnar::DataType.timestamp(Querious::Columnar::TimeUnit::Microsecond, "UTC")
  ts_b = Querious::Columnar::PrimitiveArrayBuilder(Int64).new(8, pool: pool, data_type: ts_dt)
  TS_EXP.each { |v| v.nil? ? ts_b.append_null : ts_b.append(v) }
  c_ts = ts_b.finish

  dict_src = Querious::Columnar::Utf8ViewArray.from_nullable(DICT_EXP, pool: pool)
  c_dict = Querious::Columnar::DictionaryArray.encode(dict_src, pool)
  dict_src.release

  c_list = Querious::Columnar::ListArray.from_int64_lists(LIST_EXP, pool: pool)

  sa = Querious::Columnar::Int64Array.from_nullable(STRUCT_A_EXP, pool: pool)
  sb = Querious::Columnar::Utf8ViewArray.from_nullable(STRUCT_B_EXP, pool: pool)
  stb = Querious::Columnar::StructArrayBuilder.new(["a", "b"], 8, pool: pool)
  STRUCT_VALID_EXP.each { |v| stb.append(v) }
  c_struct = stb.finish([sa, sb] of Querious::Columnar::ColumnArray)

  schema = Querious::Columnar::Schema.new([
    Querious::Columnar::Field.new("c_i8", Querious::Columnar::DataType.int8, nullable: true),
    Querious::Columnar::Field.new("c_i16", Querious::Columnar::DataType.int16, nullable: true),
    Querious::Columnar::Field.new("c_i32", Querious::Columnar::DataType.int32, nullable: true),
    Querious::Columnar::Field.new("c_i64", Querious::Columnar::DataType.int64, nullable: true),
    Querious::Columnar::Field.new("c_u32", Querious::Columnar::DataType.uint32, nullable: true),
    Querious::Columnar::Field.new("c_u64", Querious::Columnar::DataType.uint64, nullable: true),
    Querious::Columnar::Field.new("c_f32", Querious::Columnar::DataType.float32, nullable: true),
    Querious::Columnar::Field.new("c_f64", Querious::Columnar::DataType.float64, nullable: true),
    Querious::Columnar::Field.new("c_bool", Querious::Columnar::DataType.boolean, nullable: true),
    Querious::Columnar::Field.new("c_str", Querious::Columnar::DataType.utf8_view, nullable: true),
    Querious::Columnar::Field.new("c_bin", Querious::Columnar::DataType.binary_view, nullable: true),
    Querious::Columnar::Field.new("c_ts", ts_dt, nullable: true),
    Querious::Columnar::Field.new("c_dict", c_dict.data_type, nullable: true),
    Querious::Columnar::Field.new("c_list", c_list.data_type, nullable: true),
    Querious::Columnar::Field.new("c_struct", c_struct.data_type, nullable: true),
  ])

  Querious::Columnar::RecordBatch.new(
    schema,
    [c_i8, c_i16, c_i32, c_i64, c_u32, c_u64, c_f32, c_f64, c_bool, c_str, c_bin, c_ts, c_dict, c_list, c_struct] of Querious::Columnar::ColumnArray,
    8,
    nil,
  )
end

def build_crystal_10k_batch(pool : Querious::Columnar::MemoryPool) : Querious::Columnar::RecordBatch
  n = 10_000
  ids = Querious::Columnar::Int64Array.from_values(Array(Int64).new(n, &.to_i64), pool: pool)
  vals = Querious::Columnar::Float64Array.from_nullable(
    Array(Float64?).new(n) { |i| i % 13 == 0 ? nil : i.to_f64 * 0.25 - 100.0 },
    pool: pool,
  )
  flags = Querious::Columnar::BooleanArray.from_nullable(
    Array(Bool?).new(n) { |i| i % 17 == 0 ? nil : (i % 3 == 0) },
    pool: pool,
  )
  labels = Querious::Columnar::Utf8ViewArray.from_nullable(
    Array(String?).new(n) do |i|
      if i % 11 == 0
        nil
      elsif i % 2 == 0
        "s_#{i}"
      else
        "long_outline_string_payload_row_#{i}"
      end
    end,
    pool: pool,
  )
  schema = Querious::Columnar::Schema.new([
    Querious::Columnar::Field.new("row_id", Querious::Columnar::DataType.int64, nullable: false),
    Querious::Columnar::Field.new("val", Querious::Columnar::DataType.float64, nullable: true),
    Querious::Columnar::Field.new("flag", Querious::Columnar::DataType.boolean, nullable: true),
    Querious::Columnar::Field.new("label", Querious::Columnar::DataType.utf8_view, nullable: true),
  ])
  Querious::Columnar::RecordBatch.new(schema, [ids, vals, flags, labels] of Querious::Columnar::ColumnArray, n, nil)
end

def verify_rust_rich_batch(batch : Querious::Columnar::RecordBatch, start : Int32, len : Int32, label : String) : Nil
  assert_eq(batch.row_count, len, "#{label} row_count")
  assert_eq(batch.column_count, 16, "#{label} column_count")
  assert_eq(
    batch.schema.column_names,
    ["c_i8", "c_i16", "c_i32", "c_i64", "c_u32", "c_u64", "c_f32", "c_f64", "c_bool", "c_utf8", "c_utf8_view", "c_bin", "c_bin_view", "c_ts", "c_list", "c_struct"],
    "#{label} schema names",
  )

  c_i8 = batch["c_i8"].as(Querious::Columnar::Int8Array)
  c_i16 = batch["c_i16"].as(Querious::Columnar::Int16Array)
  c_i32 = batch["c_i32"].as(Querious::Columnar::Int32Array)
  c_i64 = batch["c_i64"].as(Querious::Columnar::Int64Array)
  c_u32 = batch["c_u32"].as(Querious::Columnar::UInt32Array)
  c_u64 = batch["c_u64"].as(Querious::Columnar::UInt64Array)
  c_f32 = batch["c_f32"].as(Querious::Columnar::Float32Array)
  c_f64 = batch["c_f64"].as(Querious::Columnar::Float64Array)
  c_bool = batch["c_bool"].as(Querious::Columnar::BooleanArray)
  c_utf8 = batch["c_utf8"].as(Querious::Columnar::Utf8ViewArray)
  c_utf8_view = batch["c_utf8_view"].as(Querious::Columnar::Utf8ViewArray)
  c_bin = batch["c_bin"].as(Querious::Columnar::BinaryViewArray)
  c_bin_view = batch["c_bin_view"].as(Querious::Columnar::BinaryViewArray)
  c_ts = batch["c_ts"].as(Querious::Columnar::Int64Array)
  c_list = batch["c_list"].as(Querious::Columnar::ListArray)
  c_struct = batch["c_struct"].as(Querious::Columnar::StructArray)
  sa = c_struct.child(0).as(Querious::Columnar::Int64Array)
  sb = c_struct.child(1).as(Querious::Columnar::Utf8ViewArray)

  len.times do |i|
    r = start + i
    assert_eq(c_i8[i], I8_EXP[r], "#{label} c_i8[#{i}]")
    assert_eq(c_i16[i], I16_EXP[r], "#{label} c_i16[#{i}]")
    assert_eq(c_i32[i], I32_EXP[r], "#{label} c_i32[#{i}]")
    assert_eq(c_i64[i], I64_EXP[r], "#{label} c_i64[#{i}]")
    assert_eq(c_u32[i], U32_EXP[r], "#{label} c_u32[#{i}]")
    assert_eq(c_u64[i], U64_EXP[r], "#{label} c_u64[#{i}]")
    assert_eq(c_f32[i], F32_EXP[r], "#{label} c_f32[#{i}]")
    assert_eq(c_f64[i], F64_EXP[r], "#{label} c_f64[#{i}]")
    assert_eq(c_bool[i], BOOL_EXP[r], "#{label} c_bool[#{i}]")
    assert_eq(c_utf8[i], STR_EXP[r], "#{label} c_utf8[#{i}]")
    assert_eq(c_utf8_view[i], STR_EXP[r], "#{label} c_utf8_view[#{i}]")
    assert_eq(c_bin[i], BIN_EXP[r], "#{label} c_bin[#{i}]")
    assert_eq(c_bin_view[i], BIN_EXP[r], "#{label} c_bin_view[#{i}]")
    assert_eq(c_ts[i], TS_EXP[r], "#{label} c_ts[#{i}]")

    exp_list = LIST_EXP[r]
    if exp_list.nil?
      assert_true(c_list.null?(i), "#{label} c_list[#{i}] null")
    else
      assert_true(!c_list.null?(i), "#{label} c_list[#{i}] valid")
      sl = c_list.list_slice(i).as(Querious::Columnar::Int64Array)
      begin
        got = Array(Int64).new(sl.length) { |j| sl[j].not_nil! }
        assert_eq(got, exp_list, "#{label} c_list[#{i}]")
      ensure
        sl.release
      end
    end

    assert_eq(!c_struct.null?(i), STRUCT_VALID_EXP[r], "#{label} c_struct valid[#{i}]")
    if STRUCT_VALID_EXP[r]
      assert_eq(sa[i], STRUCT_A_EXP[r], "#{label} c_struct.a[#{i}]")
      assert_eq(sb[i], STRUCT_B_EXP[r], "#{label} c_struct.b[#{i}]")
    end
  end
end

def verify_rust_10k_batch(batch : Querious::Columnar::RecordBatch, label : String) : Nil
  assert_eq(batch.row_count, 10_000, "#{label} row_count")
  ids = batch["row_id"].as(Querious::Columnar::Int64Array)
  vals = batch["val"].as(Querious::Columnar::Float64Array)
  flags = batch["flag"].as(Querious::Columnar::BooleanArray)
  labels = batch["label"].as(Querious::Columnar::Utf8ViewArray)

  10_000.times do |i|
    assert_eq(ids[i], i.to_i64, "#{label} row_id[#{i}]")
    if i % 13 == 0
      assert_true(vals.null?(i), "#{label} val[#{i}] null")
    else
      exp = i.to_f64 * 0.25 - 100.0
      assert_true((vals[i].not_nil! - exp).abs < 1e-12, "#{label} val[#{i}]")
    end
    if i % 17 == 0
      assert_true(flags.null?(i), "#{label} flag[#{i}] null")
    else
      assert_eq(flags[i], i % 3 == 0, "#{label} flag[#{i}]")
    end
    if i % 11 == 0
      assert_true(labels.null?(i), "#{label} label[#{i}] null")
    else
      exp = i % 2 == 0 ? "s_#{i}" : "long_outline_string_payload_row_#{i}"
      assert_eq(labels[i], exp, "#{label} label[#{i}]")
    end
  end
end

puts "=== querious-arrow-ipc <-> Rust arrow-ipc 58 Bidirectional Validation ==="

cargo = Process.find_executable("cargo") || raise "cargo not found"
rs_dir = File.expand_path("rs", __DIR__)
rs_manifest = File.join(rs_dir, "Cargo.toml")
rs_bin = File.join(rs_dir, "target", "release", "querious_arrow_ipc_interop")

rc, _out, err = run_cmd(cargo, ["build", "--release", "--manifest-path", rs_manifest])
assert_true(rc == 0, "cargo build failed:\n#{err}")
assert_true(File.exists?(rs_bin), "Rust binary missing at #{rs_bin}")

work_dir = File.tempname("querious_arrow_ipc_interop")
Dir.mkdir_p(work_dir)
pool = Querious::Columnar::MemoryPool.new

begin
  # ------------------------------------------------------------------
  # Part 1: Crystal -> Rust (StreamWriter & FileWriter)
  # ------------------------------------------------------------------
  rich = build_crystal_rich_batch(pool)
  sliced = rich.slice(2, 5)
  b10k = build_crystal_10k_batch(pool)

  begin
    File.open(File.join(work_dir, "cr_rich.arrows"), "wb") do |io|
      w = Querious::ArrowIpc::StreamWriter.new(io, rich.schema, pool)
      w.write_batch(rich, pool)
      w.write_batch(sliced, pool)
      w.finish
    end
    File.open(File.join(work_dir, "cr_rich.arrow"), "wb") do |io|
      Querious::ArrowIpc::FileWriter.write_file(io, rich.schema, [rich, sliced], pool)
    end
    File.open(File.join(work_dir, "cr_10k.arrows"), "wb") do |io|
      w = Querious::ArrowIpc::StreamWriter.new(io, b10k.schema, pool)
      w.write_batch(b10k, pool)
      w.finish
    end
    File.open(File.join(work_dir, "cr_10k.arrow"), "wb") do |io|
      Querious::ArrowIpc::FileWriter.write_file(io, b10k.schema, [b10k], pool)
    end
  ensure
    b10k.release
    sliced.release
    rich.release
  end

  assert_eq(pool.used_bytes, 0_i64, "0 pool used_bytes after Crystal write")
  assert_eq(pool.live_allocations, 0_i64, "0 pool live_allocations after Crystal write")

  vrc, vout, verr = run_cmd(rs_bin, ["verify-crystal", work_dir])
  assert_true(vrc == 0 && vout.includes?("RUST_VERIFY_OK"), "Rust verify-crystal failed (exit=#{vrc}):\nSTDOUT: #{vout}\nSTDERR: #{verr}")
  puts "  [PASS] Crystal -> Rust arrow-ipc 58: StreamReader & FileReader verified all 15 types, nulls, sliced batch, and 10k-row batch"

  # ------------------------------------------------------------------
  # Part 2: Rust -> Crystal (StreamReader, FileReader, WireCodec)
  # ------------------------------------------------------------------
  wrc, wout, werr = run_cmd(rs_bin, ["write-rust", work_dir])
  assert_true(wrc == 0 && wout.includes?("RUST_WRITE_OK"), "Rust write-rust failed (exit=#{wrc}):\nSTDOUT: #{wout}\nSTDERR: #{werr}")

  # 2a. StreamReader on rs_rich.arrows
  stream_bytes = File.read(File.join(work_dir, "rs_rich.arrows")).to_slice
  _rs_schema, rs_stream_batches = Querious::ArrowIpc::StreamReader.decode_stream(stream_bytes, pool)
  begin
    assert_eq(rs_stream_batches.size, 2, "rs_rich.arrows batch count")
    verify_rust_rich_batch(rs_stream_batches[0], 0, 8, "Rust->Crystal StreamReader full")
    verify_rust_rich_batch(rs_stream_batches[1], 2, 5, "Rust->Crystal StreamReader sliced")
  ensure
    rs_stream_batches.each(&.release)
  end

  # 2b. WireCodec direct encapsulated message decode on rs_rich.arrows
  wc_io = IO::Memory.new(stream_bytes, writable: false)
  schema_msg = Querious::ArrowIpc::WireCodec.read_encapsulated_message(wc_io).not_nil!
  wc_schema = Querious::ArrowIpc::MetadataCodec.parse_schema(schema_msg[0].get_table(2).not_nil!)
  wc_batches = [] of Querious::Columnar::RecordBatch
  begin
    while msg = Querious::ArrowIpc::WireCodec.read_encapsulated_message(wc_io)
      rb_tbl = msg[0].get_table(2).not_nil!
      wc_batches << Querious::ArrowIpc::WireCodec.decode_record_batch(rb_tbl, msg[1], wc_schema, pool)
    end
    assert_eq(wc_batches.size, 2, "WireCodec batch count")
    verify_rust_rich_batch(wc_batches[0], 0, 8, "Rust->Crystal WireCodec full")
    verify_rust_rich_batch(wc_batches[1], 2, 5, "Rust->Crystal WireCodec sliced")
  ensure
    wc_batches.each(&.release)
  end

  # 2c. FileReader on rs_rich.arrow
  File.open(File.join(work_dir, "rs_rich.arrow"), "rb") do |io|
    _fschema, fbatches = Querious::ArrowIpc::FileReader.read_file(io, pool)
    begin
      assert_eq(fbatches.size, 2, "rs_rich.arrow batch count")
      verify_rust_rich_batch(fbatches[0], 0, 8, "Rust->Crystal FileReader full")
      verify_rust_rich_batch(fbatches[1], 2, 5, "Rust->Crystal FileReader sliced")
    ensure
      fbatches.each(&.release)
    end
  end

  # 2d. 10k-row StreamReader & FileReader (including native Rust Utf8View!)
  b10k_stream_bytes = File.read(File.join(work_dir, "rs_10k.arrows")).to_slice
  _s10k, b10k_s = Querious::ArrowIpc::StreamReader.decode_stream(b10k_stream_bytes, pool)
  begin
    assert_eq(b10k_s.size, 1, "rs_10k.arrows batch count")
    verify_rust_10k_batch(b10k_s[0], "Rust->Crystal 10k StreamReader")
  ensure
    b10k_s.each(&.release)
  end

  File.open(File.join(work_dir, "rs_10k.arrow"), "rb") do |io|
    _f10k, b10k_f = Querious::ArrowIpc::FileReader.read_file(io, pool)
    begin
      assert_eq(b10k_f.size, 1, "rs_10k.arrow batch count")
      verify_rust_10k_batch(b10k_f[0], "Rust->Crystal 10k FileReader")
    ensure
      b10k_f.each(&.release)
    end
  end

  puts "  [PASS] Rust arrow-ipc 58 -> Crystal WireCodec/StreamReader/FileReader verified all 16 columns (incl. Utf8View & BinaryView), nulls, sliced batch, and 10k-row batch"

  assert_eq(pool.used_bytes, 0_i64, "final 0 MemoryPool used_bytes")
  assert_eq(pool.live_allocations, 0_i64, "final 0 MemoryPool live_allocations")
  puts "  [PASS] Zero MemoryPool leaks (used_bytes=0, live_allocations=0)"
ensure
  FileUtils.rm_rf(work_dir)
end

puts "PASS: querious-arrow-ipc bidirectional Rust arrow-ipc 58 validation succeeded!"
