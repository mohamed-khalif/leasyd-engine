//! The schemas must be exactly those of the Parquet files Leasyd's current engine writes
//! (`tests/fixtures/`, made by its compaction from its demo data), so either engine reads the other's files.

use std::fs::File;
use std::path::PathBuf;

use leasyd_schema::Signal;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

fn fixture(signal: Signal) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!("../../tests/fixtures/{}.parquet", signal.table()))
}

#[test]
fn schemas_match_the_current_engines_parquet() {
    for signal in Signal::ALL {
        let file = File::open(fixture(signal)).expect("fixture file");
        let builder = ParquetRecordBatchReaderBuilder::try_new(file).expect("a Parquet file");
        let theirs = builder.schema();
        let ours = signal.schema();
        let names =
            |s: &arrow_schema::Schema| s.fields().iter().map(|f| f.name().clone()).collect::<Vec<_>>();
        assert_eq!(
            names(&ours),
            names(theirs),
            "{}: columns or their order differ",
            signal.table()
        );
        for (a, b) in ours.fields().iter().zip(theirs.fields()) {
            assert_eq!(
                a.data_type(),
                b.data_type(),
                "{}.{}: type differs",
                signal.table(),
                a.name()
            );
            assert_eq!(
                a.is_nullable(),
                b.is_nullable(),
                "{}.{}: nullability differs",
                signal.table(),
                a.name()
            );
        }
    }
}

#[test]
fn the_fixtures_have_rows_to_read() {
    for signal in Signal::ALL {
        let file = File::open(fixture(signal)).expect("fixture file");
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)
            .unwrap()
            .build()
            .unwrap();
        let rows: usize = reader.map(|b| b.unwrap().num_rows()).sum();
        assert!(rows > 0, "{} fixture is empty", signal.table());
    }
}
