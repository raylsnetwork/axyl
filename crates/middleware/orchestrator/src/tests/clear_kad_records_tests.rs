//! Unit tests for `clear_kad_records`: it empties the four kad tables of a stopped node's
//! consensus DB and leaves every other table as it was.

use crate::clear_kad_records;
use rayls_infrastructure_config::RaylsDirs;
use rayls_infrastructure_storage::{
    mdbx::MdbxConfig,
    open_db_with_consensus_config,
    tables::{
        BatchSeqCounter, KadProviderRecords, KadRecords, KadWorkerProviderRecords, KadWorkerRecords,
    },
};
use rayls_infrastructure_types::{BlockHash, Database};
use std::path::PathBuf;
use tempfile::tempdir;

/// Seeds every kad table and one unrelated table, clears, and checks only the kad tables emptied.
#[test]
fn clears_kad_tables_only() {
    let dir = tempdir().expect("temp dir");
    let datadir = PathBuf::from(dir.path());
    let config = MdbxConfig::default();

    {
        let db = open_db_with_consensus_config(datadir.consensus_db_path(), &config);
        for i in 0..3u8 {
            let key = BlockHash::repeat_byte(i);
            db.insert::<KadRecords>(&key, &vec![i]).expect("insert");
            db.insert::<KadProviderRecords>(&key, &vec![i]).expect("insert");
            db.insert::<KadWorkerRecords>(&key, &vec![i]).expect("insert");
            db.insert::<KadWorkerProviderRecords>(&key, &vec![i]).expect("insert");
        }
        db.insert::<BatchSeqCounter>(&0, &42).expect("insert");
        // dropping the layered DB joins its writer thread, so every insert is on disk
    }
    {
        // the rows survive a reopen, so the emptiness checked below is the clear's doing
        let db = open_db_with_consensus_config(datadir.consensus_db_path(), &config);
        assert_eq!(db.iter::<KadRecords>().count(), 3);
        assert_eq!(db.iter::<KadWorkerRecords>().count(), 3);
    }

    clear_kad_records(datadir.clone(), &config).expect("clear");

    let db = open_db_with_consensus_config(datadir.consensus_db_path(), &config);
    assert!(db.is_empty::<KadRecords>());
    assert!(db.is_empty::<KadProviderRecords>());
    assert!(db.is_empty::<KadWorkerRecords>());
    assert!(db.is_empty::<KadWorkerProviderRecords>());
    assert_eq!(db.get::<BatchSeqCounter>(&0).expect("get"), Some(42));
}

/// A datadir without a consensus DB is an error, not an empty success: a mistyped --datadir
/// must not report the tables cleared.
#[test]
fn missing_consensus_db_fails() {
    let dir = tempdir().expect("temp dir");
    let datadir = PathBuf::from(dir.path()).join("nope");

    let err = clear_kad_records(datadir.clone(), &MdbxConfig::default())
        .expect_err("missing DB must fail");
    assert!(err.to_string().contains("no consensus DB"), "{err}");
    assert!(!datadir.consensus_db_path().exists(), "the clear must not create the DB");
}
