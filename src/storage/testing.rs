//! A real storage engine for unit tests: an LSM engine in a temporary
//! directory, removed when the test is done with it.

use std::sync::Arc;

use crate::io::{IoBackend, IoEngine};
use crate::storage::traits::{KeyValue, WriteOp};
use crate::storage::{LsmConfig, LsmEngine, StorageEngine};

/// An engine and the directory it lives in. Dereferences to the engine;
/// the directory goes when this is dropped.
pub(crate) struct TestEngine {
    engine: Arc<dyn StorageEngine>,
    _dir: tempfile::TempDir,
}

impl std::ops::Deref for TestEngine {
    type Target = Arc<dyn StorageEngine>;

    fn deref(&self) -> &Self::Target {
        &self.engine
    }
}

/// A fresh engine holding `rows`.
pub(crate) async fn engine_with(rows: Vec<KeyValue>) -> TestEngine {
    let dir = tempfile::tempdir().expect("temporary directory");
    let io = IoEngine::new(IoBackend::from_env().expect("I/O backend")).expect("I/O engine");
    let engine: Arc<dyn StorageEngine> = Arc::new(
        LsmEngine::open(
            io,
            LsmConfig {
                dir: dir.path().to_path_buf(),
                ..Default::default()
            },
        )
        .await
        .expect("engine opens"),
    );
    if !rows.is_empty() {
        let batch = rows.into_iter().map(|(k, v)| WriteOp::Put(k, v)).collect();
        engine.write_batch(batch).await.expect("rows written");
    }
    TestEngine { engine, _dir: dir }
}
