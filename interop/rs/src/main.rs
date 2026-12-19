use std::env;
use std::fs::File;
use std::sync::Arc;

use arrow_array::builder::{Int64Builder, ListBuilder};
use arrow_array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, Float32Array, Float64Array, Int16Array,
    Int32Array, Int64Array, Int8Array, ListArray, RecordBatch, StringArray, StringViewArray,
    StructArray, TimestampMicrosecondArray, UInt32Array, UInt64Array,
};
use arrow_buffer::NullBuffer;
use arrow_ipc::reader::{FileReader, StreamReader};
use arrow_ipc::writer::{FileWriter, StreamWriter};
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};

const I8_EXPECTED: [Option<i8>; 8] = [
    Some(1),
    Some(-128),
    None,
    Some(127),
    Some(0),
    Some(-1),
    Some(42),
    None,
];
const I16_EXPECTED: [Option<i16>; 8] = [
    Some(100),
    Some(-32768),
    Some(32767),
    None,
    Some(0),
    Some(-500),
    Some(1234),
    Some(42),
];
const I32_EXPECTED: [Option<i32>; 8] = [
    Some(1000),
    Some(-2147483648),
    Some(2147483647),
    Some(0),
    None,
    Some(-99999),
    Some(55555),
    Some(7),
];
const I64_EXPECTED: [Option<i64>; 8] = [
    Some(10),
    Some(-42),
    None,
    Some(0),
    Some(9007199254740993),
    Some(-9007199254740993),
    None,
    Some(777),
];
const U32_EXPECTED: [Option<u32>; 8] = [
    Some(0),
    Some(1),
    Some(u32::MAX),
    None,
    Some(123456),
    Some(789),
    Some(0),
    Some(42),
];
const U64_EXPECTED: [Option<u64>; 8] = [
    Some(0),
    Some(1),
    Some(u64::MAX),
    Some(42),
    None,
    Some(98765432101234),
    Some(7),
    Some(99),
];
const F32_EXPECTED: [Option<f32>; 8] = [
    Some(1.5),
    None,
    Some(-3.25),
    Some(0.0),
    Some(12.75),
    Some(-0.125),
    Some(100.5),
    None,
];
const F64_EXPECTED: [Option<f64>; 8] = [
    Some(1.5),
    None,
    Some(-3.25),
    Some(0.0),
    Some(42.125),
    None,
    Some(99.75),
    Some(-0.5),
];
const BOOL_EXPECTED: [Option<bool>; 8] = [
    Some(true),
    Some(false),
    Some(true),
    None,
    Some(false),
    Some(true),
    None,
    Some(true),
];
const STR_EXPECTED: [Option<&str>; 8] = [
    Some(""),
    Some("hello"),
    None,
    Some("this_is_an_outline_string_over_12_bytes"),
    Some("twelve_chars"),
    Some("café 🚀"),
    Some("another_long_outline_utf8_payload_0123456789"),
    None,
];
const BIN_EXPECTED: [Option<&[u8]>; 8] = [
    Some(&[]),
    Some(&[0x00, 0x01, 0x02, 0xff]),
    None,
    Some(&[
        0xde, 0xad, 0xbe, 0xef, 0x10, 0x20, 0x30, 0x40, 0x50, 0x60, 0x70, 0x80, 0x90, 0xa0, 0xb0,
        0xc0,
    ]),
    None,
    Some(&[0x41, 0x42, 0x43]),
    Some(&[
        0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e,
    ]),
    Some(&[0x00, 0x01, 0x02, 0xff]),
];
const TS_EXPECTED: [Option<i64>; 8] = [
    Some(1_700_000_000_000_000),
    Some(0),
    None,
    Some(-1_000_000),
    Some(1_700_000_123_456_789),
    None,
    Some(42),
    Some(1_700_001_000_000_000),
];
const DICT_EXPECTED: [Option<&str>; 8] = [
    Some("us-east"),
    Some("eu-central-long-region"),
    None,
    Some("us-east"),
    Some("ap-south"),
    Some("eu-central-long-region"),
    None,
    Some("ap-south"),
];
const LIST_EXPECTED: [Option<&[i64]>; 8] = [
    Some(&[1, 2]),
    Some(&[]),
    None,
    Some(&[10, 20, 30]),
    Some(&[99]),
    None,
    Some(&[-5, -6]),
    Some(&[42]),
];
const STRUCT_VALID: [bool; 8] = [true, true, false, true, true, true, false, true];
const STRUCT_A: [Option<i64>; 8] = [
    Some(100),
    None,
    Some(0),
    Some(300),
    Some(400),
    Some(500),
    Some(0),
    None,
];
const STRUCT_B: [Option<&str>; 8] = [
    Some("s0"),
    Some("struct_outline_value_one"),
    None,
    None,
    Some("s4"),
    Some("struct_outline_value_five"),
    None,
    Some("s7"),
];

fn verify_rich_batch(batch: &RecordBatch, start: usize, expected_len: usize) {
    assert_eq!(batch.num_rows(), expected_len, "row_count mismatch");
    assert_eq!(batch.num_columns(), 15, "column_count mismatch");

    let schema = batch.schema();
    let names: Vec<&str> = schema
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();
    assert_eq!(
        names,
        vec![
            "c_i8", "c_i16", "c_i32", "c_i64", "c_u32", "c_u64", "c_f32", "c_f64", "c_bool",
            "c_str", "c_bin", "c_ts", "c_dict", "c_list", "c_struct"
        ]
    );

    let c_i8 = batch.column(0).as_any().downcast_ref::<Int8Array>().unwrap();
    let c_i16 = batch.column(1).as_any().downcast_ref::<Int16Array>().unwrap();
    let c_i32 = batch.column(2).as_any().downcast_ref::<Int32Array>().unwrap();
    let c_i64 = batch.column(3).as_any().downcast_ref::<Int64Array>().unwrap();
    let c_u32 = batch.column(4).as_any().downcast_ref::<UInt32Array>().unwrap();
    let c_u64 = batch.column(5).as_any().downcast_ref::<UInt64Array>().unwrap();
    let c_f32 = batch.column(6).as_any().downcast_ref::<Float32Array>().unwrap();
    let c_f64 = batch.column(7).as_any().downcast_ref::<Float64Array>().unwrap();
    let c_bool = batch.column(8).as_any().downcast_ref::<BooleanArray>().unwrap();
    let c_str = batch.column(9).as_any().downcast_ref::<StringArray>().unwrap();
    let c_bin = batch.column(10).as_any().downcast_ref::<BinaryArray>().unwrap();
    let c_ts = batch
        .column(11)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();
    let c_dict = batch.column(12).as_any().downcast_ref::<StringArray>().unwrap();
    let c_list = batch.column(13).as_any().downcast_ref::<ListArray>().unwrap();
    let c_struct = batch.column(14).as_any().downcast_ref::<StructArray>().unwrap();

    // Verify exact null counts match expectations for the slice
    assert_eq!(
        c_i8.null_count(),
        I8_EXPECTED[start..start + expected_len].iter().filter(|x| x.is_none()).count()
    );
    assert_eq!(
        c_i64.null_count(),
        I64_EXPECTED[start..start + expected_len].iter().filter(|x| x.is_none()).count()
    );
    assert_eq!(
        c_str.null_count(),
        STR_EXPECTED[start..start + expected_len].iter().filter(|x| x.is_none()).count()
    );
    assert_eq!(
        c_struct.null_count(),
        STRUCT_VALID[start..start + expected_len].iter().filter(|&&v| !v).count()
    );

    let sa = c_struct.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    let sb = c_struct.column(1).as_any().downcast_ref::<StringArray>().unwrap();

    for i in 0..expected_len {
        let r = start + i;
        assert_eq!(if c_i8.is_null(i) { None } else { Some(c_i8.value(i)) }, I8_EXPECTED[r]);
        assert_eq!(if c_i16.is_null(i) { None } else { Some(c_i16.value(i)) }, I16_EXPECTED[r]);
        assert_eq!(if c_i32.is_null(i) { None } else { Some(c_i32.value(i)) }, I32_EXPECTED[r]);
        assert_eq!(if c_i64.is_null(i) { None } else { Some(c_i64.value(i)) }, I64_EXPECTED[r]);
        assert_eq!(if c_u32.is_null(i) { None } else { Some(c_u32.value(i)) }, U32_EXPECTED[r]);
        assert_eq!(if c_u64.is_null(i) { None } else { Some(c_u64.value(i)) }, U64_EXPECTED[r]);
        assert_eq!(if c_f32.is_null(i) { None } else { Some(c_f32.value(i)) }, F32_EXPECTED[r]);
        assert_eq!(if c_f64.is_null(i) { None } else { Some(c_f64.value(i)) }, F64_EXPECTED[r]);
        assert_eq!(if c_bool.is_null(i) { None } else { Some(c_bool.value(i)) }, BOOL_EXPECTED[r]);
        assert_eq!(if c_str.is_null(i) { None } else { Some(c_str.value(i)) }, STR_EXPECTED[r]);
        assert_eq!(if c_bin.is_null(i) { None } else { Some(c_bin.value(i)) }, BIN_EXPECTED[r]);
        assert_eq!(if c_ts.is_null(i) { None } else { Some(c_ts.value(i)) }, TS_EXPECTED[r]);
        assert_eq!(if c_dict.is_null(i) { None } else { Some(c_dict.value(i)) }, DICT_EXPECTED[r]);

        match LIST_EXPECTED[r] {
            None => assert!(c_list.is_null(i), "expected list null at row {r}"),
            Some(exp_slice) => {
                assert!(c_list.is_valid(i), "expected list valid at row {r}");
                let val_arr = c_list.value(i);
                let ints = val_arr.as_any().downcast_ref::<Int64Array>().unwrap();
                let got: Vec<i64> = (0..ints.len()).map(|j| ints.value(j)).collect();
                assert_eq!(got.as_slice(), exp_slice, "list mismatch at row {r}");
            }
        }

        assert_eq!(c_struct.is_valid(i), STRUCT_VALID[r], "struct validity at row {r}");
        if STRUCT_VALID[r] {
            assert_eq!(if sa.is_null(i) { None } else { Some(sa.value(i)) }, STRUCT_A[r]);
            assert_eq!(if sb.is_null(i) { None } else { Some(sb.value(i)) }, STRUCT_B[r]);
        }
    }
}

fn verify_10k_batch(batch: &RecordBatch) {
    assert_eq!(batch.num_rows(), 10_000, "10k batch row_count mismatch");
    assert_eq!(batch.num_columns(), 4);
    let ids = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    let vals = batch.column(1).as_any().downcast_ref::<Float64Array>().unwrap();
    let flags = batch.column(2).as_any().downcast_ref::<BooleanArray>().unwrap();
    let labels = batch.column(3).as_any().downcast_ref::<StringArray>().unwrap();

    for i in 0..10_000usize {
        assert_eq!(ids.value(i), i as i64);
        if i % 13 == 0 {
            assert!(vals.is_null(i));
        } else {
            let exp = (i as f64) * 0.25 - 100.0;
            assert!((vals.value(i) - exp).abs() < 1e-12);
        }
        if i % 17 == 0 {
            assert!(flags.is_null(i));
        } else {
            assert_eq!(flags.value(i), i % 3 == 0);
        }
        if i % 11 == 0 {
            assert!(labels.is_null(i));
        } else {
            let exp = if i % 2 == 0 {
                format!("s_{i}")
            } else {
                format!("long_outline_string_payload_row_{i}")
            };
            assert_eq!(labels.value(i), exp);
        }
    }
}

fn cmd_verify_crystal(dir: &str) {
    // 1. Rich StreamReader (2 batches: full 8 rows + sliced 5 rows)
    {
        let f = File::open(format!("{dir}/cr_rich.arrows")).expect("open cr_rich.arrows");
        let reader = StreamReader::try_new(f, None).expect("StreamReader::try_new");
        let batches: Vec<RecordBatch> = reader.map(|r| r.expect("read stream batch")).collect();
        assert_eq!(batches.len(), 2, "cr_rich.arrows batch count");
        verify_rich_batch(&batches[0], 0, 8);
        verify_rich_batch(&batches[1], 2, 5);
    }

    // 2. Rich FileReader (2 batches: full 8 rows + sliced 5 rows)
    {
        let f = File::open(format!("{dir}/cr_rich.arrow")).expect("open cr_rich.arrow");
        let reader = FileReader::try_new(f, None).expect("FileReader::try_new");
        assert_eq!(reader.num_batches(), 2, "cr_rich.arrow batch count");
        let batches: Vec<RecordBatch> = reader.map(|r| r.expect("read file batch")).collect();
        verify_rich_batch(&batches[0], 0, 8);
        verify_rich_batch(&batches[1], 2, 5);
    }

    // 3. 10k-row StreamReader & FileReader
    {
        let f = File::open(format!("{dir}/cr_10k.arrows")).expect("open cr_10k.arrows");
        let reader = StreamReader::try_new(f, None).expect("10k StreamReader");
        let batches: Vec<RecordBatch> = reader.map(|r| r.expect("read 10k stream batch")).collect();
        assert_eq!(batches.len(), 1);
        verify_10k_batch(&batches[0]);
    }
    {
        let f = File::open(format!("{dir}/cr_10k.arrow")).expect("open cr_10k.arrow");
        let reader = FileReader::try_new(f, None).expect("10k FileReader");
        assert_eq!(reader.num_batches(), 1);
        let batches: Vec<RecordBatch> = reader.map(|r| r.expect("read 10k file batch")).collect();
        verify_10k_batch(&batches[0]);
    }

    println!("RUST_VERIFY_OK");
}

fn build_rust_rich_batch() -> RecordBatch {
    let c_i8 = Arc::new(Int8Array::from(I8_EXPECTED.to_vec()));
    let c_i16 = Arc::new(Int16Array::from(I16_EXPECTED.to_vec()));
    let c_i32 = Arc::new(Int32Array::from(I32_EXPECTED.to_vec()));
    let c_i64 = Arc::new(Int64Array::from(I64_EXPECTED.to_vec()));
    let c_u32 = Arc::new(UInt32Array::from(U32_EXPECTED.to_vec()));
    let c_u64 = Arc::new(UInt64Array::from(U64_EXPECTED.to_vec()));
    let c_f32 = Arc::new(Float32Array::from(F32_EXPECTED.to_vec()));
    let c_f64 = Arc::new(Float64Array::from(F64_EXPECTED.to_vec()));
    let c_bool = Arc::new(BooleanArray::from(BOOL_EXPECTED.to_vec()));
    let c_utf8 = Arc::new(StringArray::from(STR_EXPECTED.to_vec()));
    let c_utf8_view = Arc::new(StringViewArray::from(STR_EXPECTED.to_vec()));
    let c_bin = Arc::new(BinaryArray::from(BIN_EXPECTED.to_vec()));
    let c_bin_view = Arc::new(BinaryViewArray::from(BIN_EXPECTED.to_vec()));
    let c_ts = Arc::new(
        TimestampMicrosecondArray::from(TS_EXPECTED.to_vec()).with_timezone("UTC"),
    );

    let mut lb = ListBuilder::new(Int64Builder::new());
    for item in LIST_EXPECTED {
        match item {
            None => lb.append(false),
            Some(vals) => {
                for &v in vals {
                    lb.values().append_value(v);
                }
                lb.append(true);
            }
        }
    }
    let c_list = Arc::new(lb.finish());

    let sa = Arc::new(Int64Array::from(STRUCT_A.to_vec()));
    let sb = Arc::new(StringArray::from(STRUCT_B.to_vec()));
    let struct_fields = Fields::from(vec![
        Field::new("a", DataType::Int64, true),
        Field::new("b", DataType::Utf8, true),
    ]);
    let c_struct = Arc::new(StructArray::new(
        struct_fields.clone(),
        vec![sa, sb],
        Some(NullBuffer::from(STRUCT_VALID.to_vec())),
    ));

    let schema = Arc::new(Schema::new(vec![
        Field::new("c_i8", DataType::Int8, true),
        Field::new("c_i16", DataType::Int16, true),
        Field::new("c_i32", DataType::Int32, true),
        Field::new("c_i64", DataType::Int64, true),
        Field::new("c_u32", DataType::UInt32, true),
        Field::new("c_u64", DataType::UInt64, true),
        Field::new("c_f32", DataType::Float32, true),
        Field::new("c_f64", DataType::Float64, true),
        Field::new("c_bool", DataType::Boolean, true),
        Field::new("c_utf8", DataType::Utf8, true),
        Field::new("c_utf8_view", DataType::Utf8View, true),
        Field::new("c_bin", DataType::Binary, true),
        Field::new("c_bin_view", DataType::BinaryView, true),
        Field::new("c_ts", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), true),
        Field::new("c_list", c_list.data_type().clone(), true),
        Field::new("c_struct", DataType::Struct(struct_fields), true),
    ]));

    RecordBatch::try_new(
        schema,
        vec![
            c_i8,
            c_i16,
            c_i32,
            c_i64,
            c_u32,
            c_u64,
            c_f32,
            c_f64,
            c_bool,
            c_utf8,
            c_utf8_view,
            c_bin,
            c_bin_view,
            c_ts,
            c_list,
            c_struct,
        ],
    )
    .expect("build rust rich batch")
}

fn build_rust_10k_batch() -> RecordBatch {
    let ids: Vec<i64> = (0..10_000).collect();
    let vals: Vec<Option<f64>> = (0..10_000)
        .map(|i| if i % 13 == 0 { None } else { Some((i as f64) * 0.25 - 100.0) })
        .collect();
    let flags: Vec<Option<bool>> = (0..10_000)
        .map(|i| if i % 17 == 0 { None } else { Some(i % 3 == 0) })
        .collect();
    let labels: Vec<Option<String>> = (0..10_000)
        .map(|i| {
            if i % 11 == 0 {
                None
            } else if i % 2 == 0 {
                Some(format!("s_{i}"))
            } else {
                Some(format!("long_outline_string_payload_row_{i}"))
            }
        })
        .collect();

    let schema = Arc::new(Schema::new(vec![
        Field::new("row_id", DataType::Int64, false),
        Field::new("val", DataType::Float64, true),
        Field::new("flag", DataType::Boolean, true),
        Field::new("label", DataType::Utf8View, true),
    ]));

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Float64Array::from(vals)),
            Arc::new(BooleanArray::from(flags)),
            Arc::new(StringViewArray::from(labels)),
        ],
    )
    .expect("build rust 10k batch")
}

fn cmd_write_rust(dir: &str) {
    let rich = build_rust_rich_batch();
    let sliced = rich.slice(2, 5);
    let schema = rich.schema();

    // Rich stream
    {
        let f = File::create(format!("{dir}/rs_rich.arrows")).expect("create rs_rich.arrows");
        let mut w = StreamWriter::try_new(f, &schema).expect("StreamWriter");
        w.write(&rich).expect("write rich");
        w.write(&sliced).expect("write sliced");
        w.finish().expect("finish rich stream");
    }

    // Rich file
    {
        let f = File::create(format!("{dir}/rs_rich.arrow")).expect("create rs_rich.arrow");
        let mut w = FileWriter::try_new(f, &schema).expect("FileWriter");
        w.write(&rich).expect("write rich");
        w.write(&sliced).expect("write sliced");
        w.finish().expect("finish rich file");
    }

    let b10k = build_rust_10k_batch();
    let s10k = b10k.schema();

    // 10k stream
    {
        let f = File::create(format!("{dir}/rs_10k.arrows")).expect("create rs_10k.arrows");
        let mut w = StreamWriter::try_new(f, &s10k).expect("StreamWriter 10k");
        w.write(&b10k).expect("write 10k");
        w.finish().expect("finish 10k stream");
    }

    // 10k file
    {
        let f = File::create(format!("{dir}/rs_10k.arrow")).expect("create rs_10k.arrow");
        let mut w = FileWriter::try_new(f, &s10k).expect("FileWriter 10k");
        w.write(&b10k).expect("write 10k");
        w.finish().expect("finish 10k file");
    }

    println!("RUST_WRITE_OK");
}

fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() != 3 {
        eprintln!("Usage: {} <verify-crystal|write-rust> <work_dir>", args[0]);
        std::process::exit(2);
    }
    match args[1].as_str() {
        "verify-crystal" => cmd_verify_crystal(&args[2]),
        "write-rust" => cmd_write_rust(&args[2]),
        other => {
            eprintln!("Unknown command: {other}");
            std::process::exit(2);
        }
    }
}
