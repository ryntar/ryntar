use parquet::basic::{Compression, Repetition, Type as PhysicalType};
use parquet::data_type::DoubleType;
use parquet::file::properties::WriterProperties;
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::types::Type;
use std::fs::File;
use std::sync::Arc;
use std::time::Instant;

fn main() {
    let cols: usize = std::env::args().nth(1).and_then(|v| v.parse().ok()).unwrap_or(2000);
    let rows: usize = 65536;
    let groups = 4;
    let path = std::env::temp_dir().join(format!("pq-check-{cols}.parquet"));
    let fields: Vec<Arc<Type>> = (0..cols)
        .map(|i| Arc::new(Type::primitive_type_builder(&format!("m{i:04}"), PhysicalType::DOUBLE).with_repetition(Repetition::REQUIRED).build().unwrap()))
        .collect();
    let schema = Arc::new(Type::group_type_builder("schema").with_fields(fields).build().unwrap());
    let props = Arc::new(WriterProperties::builder().set_compression(Compression::UNCOMPRESSED).build());
    let mut w = SerializedFileWriter::new(File::create(&path).unwrap(), schema, props).unwrap();
    for g in 0..groups {
        let mut rg = w.next_row_group().unwrap();
        let mut c = 0u64;
        while let Some(mut cw) = rg.next_column().unwrap() {
            let vals: Vec<f64> = (0..rows as u64).map(|r| ((r * 2654435761 + c * 40503 + g as u64) % 1_000_000) as f64 / 100.0).collect();
            cw.typed::<DoubleType>().write_batch(&vals, None, None).unwrap();
            cw.close().unwrap();
            c += 1;
        }
        rg.close().unwrap();
    }
    w.close().unwrap();
    let size = std::fs::metadata(&path).unwrap().len();
    // размер футера: последние 8 байт = длина метаданных + "PAR1"
    let bytes = std::fs::read(&path).unwrap();
    let n = bytes.len();
    let footer_len = u32::from_le_bytes([bytes[n - 8], bytes[n - 7], bytes[n - 6], bytes[n - 5]]);
    drop(bytes);
    let mut best_open = f64::MAX;
    let mut best_col = f64::MAX;
    for _ in 0..30 {
        let t = Instant::now();
        let r = SerializedFileReader::new(File::open(&path).unwrap()).unwrap();
        let md = r.metadata();
        assert_eq!(md.num_row_groups(), groups);
        best_open = best_open.min(t.elapsed().as_secs_f64() * 1e6);
        // одна колонка из одной группы строк
        let rg = r.get_row_group(0).unwrap();
        let mut cr = rg.get_column_reader(cols * 3 / 5).unwrap();
        let mut out = Vec::with_capacity(rows);
        if let parquet::column::reader::ColumnReader::DoubleColumnReader(ref mut d) = cr {
            d.read_records(rows, None, None, &mut out).unwrap();
        }
        assert_eq!(out.len(), rows);
        best_col = best_col.min(t.elapsed().as_secs_f64() * 1e6);
    }
    println!("parquet: {cols} колонок × {rows} строк × {groups} групп строк, файл {:.1} МБ, футер (Thrift) {} байт", size as f64 / 1e6, footer_len);
    println!("parquet: открыть файл и разобрать метаданные: {best_open:.0} мкс (лучшее из 30)");
    println!("parquet: открыть + прочитать одну колонку одной группы строк: {best_col:.0} мкс (лучшее из 30)");
    let _ = std::fs::remove_file(&path);
}
