//! Integration tests for Raft cluster functionality

use crate::test_utils;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::RwLock;
use roodb::catalog::Catalog;
use roodb::io::{IoBackend, IoEngine};
use roodb::raft::{ChangeSet, Durability, LogStore, LogStoreConfig, RaftNode, RowChange};
use roodb::storage::{LsmConfig, LsmEngine, StorageEngine};
use roodb::tls::RaftTlsConfig;
use test_utils::certs::{test_raft_tls_config, write_raft_cluster_certs};

/// Get a unique port for testing (based on process ID to avoid conflicts)
fn test_port(base: u16) -> u16 {
    base + (std::process::id() as u16 % 1000)
}

/// Create a temporary storage engine and Raft log for testing
async fn test_storage(name: &str) -> (Arc<dyn StorageEngine>, LogStore) {
    let path = crate::test_utils::cleanup::scratch_dir(name);
    let factory = IoEngine::new(IoBackend::from_env().unwrap()).unwrap();
    let log = LogStore::open(
        factory.clone(),
        LogStoreConfig {
            segment_bytes: 1024 * 1024,
            ..LogStoreConfig::for_data_dir(&path, Durability::Os)
        },
    )
    .await
    .unwrap();
    let config = LsmConfig {
        dir: path,
        total_cache_bytes: 16 * 1024 * 1024,
        ..Default::default()
    };
    let storage: Arc<dyn StorageEngine> = Arc::new(LsmEngine::open(factory, config).await.unwrap());
    (storage, log)
}

/// Create a test catalog for Raft tests
fn test_catalog() -> Arc<RwLock<Catalog>> {
    Arc::new(RwLock::new(Catalog::with_system_tables()))
}

/// Helper to create a ChangeSet with a single insert
fn insert_change(key: &[u8], value: &[u8]) -> ChangeSet {
    let mut cs = ChangeSet::new();
    cs.push(RowChange::insert(key.to_vec(), value.to_vec()));
    cs
}

/// Wait for leader election with polling (handles system load better than fixed sleep)
async fn wait_for_leader<'a>(nodes: &[&'a RaftNode], timeout_ms: u64) -> Option<&'a RaftNode> {
    let start = std::time::Instant::now();
    while start.elapsed().as_millis() < timeout_ms as u128 {
        for node in nodes {
            if node.is_leader().await {
                return Some(*node);
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    None
}

/// Propose a changeset to whichever node currently leads the cluster,
/// re-resolving the leader if leadership moves before or during the proposal.
async fn propose_on_leader(
    nodes: &[&RaftNode],
    changeset: ChangeSet,
    timeout_ms: u64,
) -> Result<(), String> {
    let deadline = std::time::Instant::now() + Duration::from_millis(timeout_ms);
    loop {
        let remaining = deadline
            .saturating_duration_since(std::time::Instant::now())
            .as_millis() as u64;
        let leader = wait_for_leader(nodes, remaining)
            .await
            .expect("leader elected");
        match leader.propose_changes(changeset.clone()).await {
            Ok(()) => return Ok(()),
            Err(e) => {
                let msg = e.to_string();
                if msg.contains(roodb::raft::NOT_PRIMARY) && std::time::Instant::now() < deadline {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
                return Err(msg);
            }
        }
    }
}

/// Generate mTLS configs for a 3-node cluster (CA + 3 unique node certs)
fn generate_cluster_tls_configs() -> (
    RaftTlsConfig,
    RaftTlsConfig,
    RaftTlsConfig,
    test_utils::certs::RaftCertFiles,
) {
    let files = write_raft_cluster_certs();

    let ca_pem = std::fs::read(&files.ca_cert_path).unwrap();
    let node1_cert = std::fs::read(&files.node1_cert_path).unwrap();
    let node1_key = std::fs::read(&files.node1_key_path).unwrap();
    let node2_cert = std::fs::read(&files.node2_cert_path).unwrap();
    let node2_key = std::fs::read(&files.node2_key_path).unwrap();
    let node3_cert = std::fs::read(&files.node3_cert_path).unwrap();
    let node3_key = std::fs::read(&files.node3_key_path).unwrap();

    let tls1 = RaftTlsConfig::from_pem_with_ca(&node1_cert, &node1_key, &ca_pem).unwrap();
    let tls2 = RaftTlsConfig::from_pem_with_ca(&node2_cert, &node2_key, &ca_pem).unwrap();
    let tls3 = RaftTlsConfig::from_pem_with_ca(&node3_cert, &node3_key, &ca_pem).unwrap();

    (tls1, tls2, tls3, files)
}

#[tokio::test]
async fn test_single_node_bootstrap() {
    let tls_config = test_raft_tls_config();
    let addr: SocketAddr = format!("127.0.0.1:{}", test_port(15000)).parse().unwrap();
    let storage = test_storage("single_bootstrap").await;
    let catalog = test_catalog();

    let mut node = RaftNode::new(1, addr, tls_config, storage.0, catalog, storage.1, true)
        .await
        .unwrap();

    // Start RPC server
    node.start_rpc_server().await.unwrap();

    // Bootstrap as single node
    node.bootstrap_single_node().await.unwrap();

    // Wait for leader election
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Should be leader
    assert!(node.is_leader().await);

    // Propose a change
    let changeset = insert_change(b"key1", b"value1");
    node.propose_changes(changeset).await.unwrap();

    // Shutdown
    node.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_single_node_multiple_writes() {
    let tls_config = test_raft_tls_config();
    let addr: SocketAddr = format!("127.0.0.1:{}", test_port(15100)).parse().unwrap();
    let storage = test_storage("single_writes").await;
    let catalog = test_catalog();

    let mut node = RaftNode::new(1, addr, tls_config, storage.0, catalog, storage.1, true)
        .await
        .unwrap();
    node.start_rpc_server().await.unwrap();
    node.bootstrap_single_node().await.unwrap();

    tokio::time::sleep(Duration::from_millis(500)).await;

    // Write multiple values
    for i in 0..10 {
        let key = format!("key{}", i).into_bytes();
        let value = format!("value{}", i).into_bytes();
        let changeset = insert_change(&key, &value);
        node.propose_changes(changeset).await.unwrap();
    }

    // Propose a delete
    let mut delete_cs = ChangeSet::new();
    delete_cs.push(RowChange::delete(b"key5".to_vec()));
    node.propose_changes(delete_cs).await.unwrap();

    node.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_three_node_cluster_bootstrap() {
    let (tls1, tls2, tls3, _cert_files) = generate_cluster_tls_configs();
    let base_port = test_port(15200);

    let addr1: SocketAddr = format!("127.0.0.1:{}", base_port).parse().unwrap();
    let addr2: SocketAddr = format!("127.0.0.1:{}", base_port + 1).parse().unwrap();
    let addr3: SocketAddr = format!("127.0.0.1:{}", base_port + 2).parse().unwrap();

    let storage1 = test_storage("cluster_boot1").await;
    let storage2 = test_storage("cluster_boot2").await;
    let storage3 = test_storage("cluster_boot3").await;
    let catalog1 = test_catalog();
    let catalog2 = test_catalog();
    let catalog3 = test_catalog();

    // Create nodes with unique per-node mTLS certs
    let mut node1 = RaftNode::new(1, addr1, tls1, storage1.0, catalog1, storage1.1, false)
        .await
        .unwrap();
    let mut node2 = RaftNode::new(2, addr2, tls2, storage2.0, catalog2, storage2.1, false)
        .await
        .unwrap();
    let mut node3 = RaftNode::new(3, addr3, tls3, storage3.0, catalog3, storage3.1, false)
        .await
        .unwrap();

    // Add peers to each node
    node1.add_peer(2, addr2);
    node1.add_peer(3, addr3);
    node2.add_peer(1, addr1);
    node2.add_peer(3, addr3);
    node3.add_peer(1, addr1);
    node3.add_peer(2, addr2);

    // Start RPC servers
    node1.start_rpc_server().await.unwrap();
    node2.start_rpc_server().await.unwrap();
    node3.start_rpc_server().await.unwrap();

    // Bootstrap cluster from node 1
    let members = vec![(1, addr1), (2, addr2), (3, addr3)];
    node1.bootstrap_cluster(members).await.unwrap();

    // Wait for leader election with polling (30s timeout for system load)
    let nodes = [&node1, &node2, &node3];
    let leader = wait_for_leader(&nodes, 30_000).await;

    assert!(leader.is_some(), "No leader elected");

    // Shutdown nodes
    node1.shutdown().await.unwrap();
    node2.shutdown().await.unwrap();
    node3.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_log_replication() {
    let (tls1, tls2, tls3, _cert_files) = generate_cluster_tls_configs();
    let base_port = test_port(15300);

    let addr1: SocketAddr = format!("127.0.0.1:{}", base_port).parse().unwrap();
    let addr2: SocketAddr = format!("127.0.0.1:{}", base_port + 1).parse().unwrap();
    let addr3: SocketAddr = format!("127.0.0.1:{}", base_port + 2).parse().unwrap();

    let storage1 = test_storage("replication1").await;
    let storage2 = test_storage("replication2").await;
    let storage3 = test_storage("replication3").await;
    let catalog1 = test_catalog();
    let catalog2 = test_catalog();
    let catalog3 = test_catalog();

    let mut node1 = RaftNode::new(1, addr1, tls1, storage1.0, catalog1, storage1.1, false)
        .await
        .unwrap();
    let mut node2 = RaftNode::new(2, addr2, tls2, storage2.0, catalog2, storage2.1, false)
        .await
        .unwrap();
    let mut node3 = RaftNode::new(3, addr3, tls3, storage3.0, catalog3, storage3.1, false)
        .await
        .unwrap();

    node1.add_peer(2, addr2);
    node1.add_peer(3, addr3);
    node2.add_peer(1, addr1);
    node2.add_peer(3, addr3);
    node3.add_peer(1, addr1);
    node3.add_peer(2, addr2);

    node1.start_rpc_server().await.unwrap();
    node2.start_rpc_server().await.unwrap();
    node3.start_rpc_server().await.unwrap();

    let members = vec![(1, addr1), (2, addr2), (3, addr3)];
    node1.bootstrap_cluster(members).await.unwrap();

    // Wait for leader election with polling (30s timeout for system load)
    let nodes = [&node1, &node2, &node3];
    wait_for_leader(&nodes, 30_000)
        .await
        .expect("No leader found");

    // Propose changes through the current leader
    let changeset = insert_change(b"replicated_key", b"replicated_value");
    propose_on_leader(&nodes, changeset, 30_000).await.unwrap();

    // Wait for replication
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Note: Without a shared storage engine, we can't verify replication
    // at the storage level. The test verifies that the Raft log replicates.
    // In a real setup, each node would have a storage engine that receives
    // the applied changes.

    node1.shutdown().await.unwrap();
    node2.shutdown().await.unwrap();
    node3.shutdown().await.unwrap();
}

/// Start a single-node Raft over fresh storage and return the node with the
/// storage it applies to.
async fn single_node(name: &str) -> (RaftNode, Arc<dyn StorageEngine>) {
    // Port 0: the node never talks to a peer, and a fixed port could collide.
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let (storage, log) = test_storage(name).await;
    let mut node = RaftNode::new(
        1,
        addr,
        test_raft_tls_config(),
        storage.clone(),
        test_catalog(),
        log,
        true,
    )
    .await
    .unwrap();
    node.start_rpc_server().await.unwrap();
    node.bootstrap_single_node().await.unwrap();
    assert!(wait_for_leader(&[&node], 5000).await.is_some());
    (node, storage)
}

/// The row data stored under a key, if a live row is there.
async fn stored_row(storage: &Arc<dyn StorageEngine>, key: &[u8]) -> Option<Vec<u8>> {
    storage.get(key).await.unwrap()
}

/// Each applied entry is stored at its log index: the engine's visible
/// sequence is the last applied index, and a snapshot taken between two
/// entries reads the first's rows and not the second's.
#[tokio::test]
async fn entries_are_stored_at_their_log_index() {
    use openraft::async_runtime::WatchReceiver;
    let (node, storage) = single_node("log_index_seq").await;
    let applied = || {
        node.raft()
            .metrics()
            .borrow_watched()
            .last_applied
            .map(|log_id| log_id.index)
            .unwrap()
    };

    node.propose_changes(insert_change(b"first", b"1"))
        .await
        .unwrap();
    let first = applied();
    assert_eq!(storage.visible_seq(), first);
    let snapshot = storage.snapshot();
    assert_eq!(snapshot.seq(), first);

    node.propose_changes(insert_change(b"second", b"2"))
        .await
        .unwrap();
    let second = applied();
    assert!(second > first);
    assert_eq!(storage.visible_seq(), second);
    assert!(snapshot.get(b"first").await.unwrap().is_some());
    assert_eq!(snapshot.get(b"second").await.unwrap(), None);
    assert!(storage.get(b"second").await.unwrap().is_some());

    node.shutdown().await.unwrap();
}

/// A changeset that fails any check writes nothing: not the rows before the
/// failing one either.
#[tokio::test]
async fn a_rejected_changeset_writes_nothing() {
    let (node, storage) = single_node("atomic_reject").await;

    node.propose_changes(insert_change(b"existing", b"v1"))
        .await
        .unwrap();

    // Two new rows, then a duplicate of the existing one.
    let mut cs = ChangeSet::new();
    cs.push(RowChange::insert(b"new-a".to_vec(), b"a".to_vec()));
    cs.push(RowChange::insert(b"new-b".to_vec(), b"b".to_vec()));
    cs.push(RowChange::insert(b"existing".to_vec(), b"v2".to_vec()));
    let err = node.propose_changes(cs).await.unwrap_err().to_string();
    assert!(err.contains("Duplicate key"), "{err}");

    assert_eq!(stored_row(&storage, b"new-a").await, None, "partial write");
    assert_eq!(stored_row(&storage, b"new-b").await, None, "partial write");
    assert_eq!(
        stored_row(&storage, b"existing").await,
        Some(b"v1".to_vec())
    );

    // A version conflict on a later change undoes the earlier ones too.
    let mut cs = ChangeSet::new();
    cs.push(RowChange::insert(b"new-c".to_vec(), b"c".to_vec()));
    cs.push(RowChange::update_with_version(
        b"existing".to_vec(),
        b"v3".to_vec(),
        999,
    ));
    let err = node.propose_changes(cs).await.unwrap_err().to_string();
    assert!(err.contains("Write conflict"), "{err}");
    assert_eq!(stored_row(&storage, b"new-c").await, None, "partial write");

    // The node is fine: later changesets apply.
    node.propose_changes(insert_change(b"after", b"ok"))
        .await
        .unwrap();
    assert_eq!(stored_row(&storage, b"after").await, Some(b"ok".to_vec()));

    node.shutdown().await.unwrap();
}

/// Checks see the changeset's own earlier changes: deleting a row and
/// inserting it again in one transaction is not a duplicate, inserting the
/// same new key twice is.
#[tokio::test]
async fn a_changeset_sees_its_own_earlier_changes() {
    let (node, storage) = single_node("atomic_overlay").await;

    node.propose_changes(insert_change(b"row", b"old"))
        .await
        .unwrap();

    let mut cs = ChangeSet::new();
    cs.push(RowChange::delete(b"row".to_vec()));
    cs.push(RowChange::insert(b"row".to_vec(), b"new".to_vec()));
    node.propose_changes(cs).await.unwrap();
    assert_eq!(stored_row(&storage, b"row").await, Some(b"new".to_vec()));

    let mut cs = ChangeSet::new();
    cs.push(RowChange::insert(b"twice".to_vec(), b"1".to_vec()));
    cs.push(RowChange::insert(b"twice".to_vec(), b"2".to_vec()));
    let err = node.propose_changes(cs).await.unwrap_err().to_string();
    assert!(err.contains("Duplicate key"), "{err}");
    assert_eq!(stored_row(&storage, b"twice").await, None);

    // INSERT IGNORE skips the duplicate and keeps the rest.
    let mut cs = ChangeSet::new_with_changes_ignore(
        vec![
            RowChange::insert(b"row".to_vec(), b"ignored".to_vec()),
            RowChange::insert(b"fresh".to_vec(), b"kept".to_vec()),
        ],
        true,
    );
    cs.push(RowChange::delete(b"gone".to_vec()));
    node.propose_changes(cs).await.unwrap();
    assert_eq!(stored_row(&storage, b"row").await, Some(b"new".to_vec()));
    assert_eq!(stored_row(&storage, b"fresh").await, Some(b"kept".to_vec()));

    node.shutdown().await.unwrap();
}

/// The log is purged as the state machine is checkpointed, so it stays
/// within its budget - and never past what has been flushed to disk, since
/// a purged entry that was only in memory could not be recovered.
#[tokio::test]
async fn the_log_is_purged_only_up_to_what_is_flushed() {
    use openraft::storage::RaftLogStorage;
    use roodb::io::PAGE_SIZE;

    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let path = crate::test_utils::cleanup::scratch_dir("purge");
    let io = IoEngine::new(IoBackend::from_env().unwrap()).unwrap();
    // 256 KiB segments and a 1 MiB budget, against ~20 MiB of commits.
    let segment_bytes = 64 * PAGE_SIZE as u64;
    let mut log = LogStore::open(
        io.clone(),
        LogStoreConfig {
            segment_bytes,
            ..LogStoreConfig::for_data_dir(&path, Durability::Os)
        },
    )
    .await
    .unwrap();
    let storage: Arc<dyn StorageEngine> = Arc::new(
        LsmEngine::open(
            io,
            LsmConfig {
                dir: path,
                ..Default::default()
            },
        )
        .await
        .unwrap(),
    );
    let mut node = RaftNode::new(
        1,
        addr,
        test_raft_tls_config(),
        storage.clone(),
        test_catalog(),
        log.clone(),
        true,
    )
    .await
    .unwrap();
    let budget = 1 << 20;
    node.set_log_budget(budget);
    node.start_rpc_server().await.unwrap();
    node.bootstrap_single_node().await.unwrap();
    assert!(wait_for_leader(&[&node], 5000).await.is_some());

    let value = vec![7u8; 2000];
    for i in 0..10_000u64 {
        let key = format!("row{i:08}").into_bytes();
        node.propose_changes(insert_change(&key, &value))
            .await
            .unwrap();

        if i % 500 == 499 {
            // Wherever the purge point is, the flushed state has reached it.
            let state = log.get_log_state().await.unwrap();
            if let Some(purged) = state.last_purged_log_id {
                let flushed = storage
                    .get_durable(b"_raft:sm:last_applied")
                    .await
                    .unwrap()
                    .expect("log purged with nothing flushed");
                let flushed: roodb::raft::LogId = bincode::deserialize(&flushed).unwrap();
                assert!(
                    flushed.index >= purged.index,
                    "log purged to {} but only {} is flushed",
                    purged.index,
                    flushed.index
                );
            }
        }
    }

    // The log size is looked at a few times a second, so a burst overshoots
    // the budget; once the checkpoint and purge have run it is back within a
    // couple of segments of it.
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while log.disk_bytes() > budget + 2 * segment_bytes {
        assert!(
            std::time::Instant::now() < deadline,
            "log still {} bytes against a budget of {budget}",
            log.disk_bytes()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let state = log.get_log_state().await.unwrap();
    let purged = state.last_purged_log_id.expect("the log was never purged");
    let flushed = storage
        .get_durable(b"_raft:sm:last_applied")
        .await
        .unwrap()
        .expect("log purged with nothing flushed");
    let flushed: roodb::raft::LogId = bincode::deserialize(&flushed).unwrap();
    assert!(flushed.index >= purged.index);

    assert_eq!(
        stored_row(&storage, b"row00000000").await,
        Some(value.clone())
    );
    assert_eq!(stored_row(&storage, b"row00009999").await, Some(value));

    node.shutdown().await.unwrap();
}

/// A change to a table says which table it means, by ID. If the name has
/// come to mean another table by the time the change is applied (one
/// session dropped and re-created it while another was preparing its
/// change), the change is refused: it is not applied to the wrong table.
#[tokio::test]
async fn a_change_meant_for_another_table_of_the_name_is_refused() {
    use roodb::catalog::store::{self, TableRecord};
    use roodb::catalog::{ColumnDef, DataType, TableDef};
    use roodb::executor::encoding::TableId;

    let tls_config = test_raft_tls_config();
    let addr: SocketAddr = format!("127.0.0.1:{}", test_port(15900)).parse().unwrap();
    let storage = test_storage("stale_table_change").await;
    let catalog = test_catalog();
    let mut node = RaftNode::new(
        1,
        addr,
        tls_config,
        storage.0,
        catalog.clone(),
        storage.1,
        true,
    )
    .await
    .unwrap();
    node.start_rpc_server().await.unwrap();
    node.bootstrap_single_node().await.unwrap();

    let record = |id: u64, columns: &[&str]| {
        let mut def = TableDef::new("racing").with_id(TableId(id));
        for column in columns {
            def = def.column(ColumnDef::new(*column, DataType::Int));
        }
        TableRecord { def }
    };
    let propose = |change| node.propose_changes(ChangeSet::new_with_changes(vec![change]));
    let id_now = || catalog.read().get_table(&"racing".into()).map(|def| def.id);

    // The table as it is: ID 7001.
    propose(store::create_table(&record(7001, &["a"])))
        .await
        .unwrap();
    assert_eq!(id_now(), Some(TableId(7001)));

    // Changes prepared against an earlier table of the name (ID 7000).
    assert!(propose(store::drop_table(&"racing".into(), TableId(7000)))
        .await
        .is_err());
    assert!(propose(store::replace_table(&record(7000, &["a", "b"])))
        .await
        .is_err());
    assert_eq!(id_now(), Some(TableId(7001)));
    assert_eq!(
        catalog
            .read()
            .get_table(&"racing".into())
            .unwrap()
            .columns
            .len(),
        1
    );

    // Changes that mean this table go through.
    propose(store::replace_table(&record(7001, &["a", "b"])))
        .await
        .unwrap();
    assert_eq!(
        catalog
            .read()
            .get_table(&"racing".into())
            .unwrap()
            .columns
            .len(),
        2
    );

    // Two statements read the table at the same moment and each changed
    // it. The first to be applied stands; the second was made from a
    // definition that is no longer the table's, and is refused instead of
    // silently undoing the first.
    let read = || TableRecord {
        def: catalog.read().get_table(&"racing".into()).unwrap().clone(),
    };
    let (mut one, mut other) = (read(), read());
    one.def = one.def.column(ColumnDef::new("c", DataType::Int));
    other.def = other.def.column(ColumnDef::new("d", DataType::Int));
    propose(store::replace_table(&one)).await.unwrap();
    assert!(propose(store::replace_table(&other)).await.is_err());
    let columns = || -> Vec<String> {
        let catalog = catalog.read();
        let def = catalog.get_table(&"racing".into()).unwrap();
        def.columns.iter().map(|c| c.name.clone()).collect()
    };
    assert_eq!(columns(), ["a", "b", "c"]);
    // Made again from the table as it now is, the second goes through.
    let mut other = read();
    other.def = other.def.column(ColumnDef::new("d", DataType::Int));
    propose(store::replace_table(&other)).await.unwrap();
    assert_eq!(columns(), ["a", "b", "c", "d"]);

    // Rows are made for a table as it is at the time, and say so: they
    // are applied only if the table is still at that version.
    let version = catalog.read().get_table(&"racing".into()).unwrap().version;
    let rows_for = |row: u64, version: u64| {
        let change = RowChange::insert(
            roodb::executor::encoding::encode_row_key(TableId(7001), row),
            vec![1],
        );
        node.propose_changes(
            ChangeSet::new_with_changes(vec![change]).for_tables(vec![(TableId(7001), version)]),
        )
    };
    rows_for(1, version).await.unwrap();
    assert!(rows_for(2, version - 1).await.is_err());
    assert!(rows_for(2, version + 1).await.is_err());
    // The table changes: rows made before the change are refused, rows
    // made after it are taken.
    let mut wider = read();
    wider.def = wider.def.column(ColumnDef::new("e", DataType::Int));
    propose(store::replace_table(&wider)).await.unwrap();
    assert!(rows_for(2, version).await.is_err());
    rows_for(2, version + 1).await.unwrap();

    propose(store::drop_table(&"racing".into(), TableId(7001)))
        .await
        .unwrap();
    assert_eq!(id_now(), None);
    // Rows for a table that is gone are refused, whatever they say.
    assert!(rows_for(3, version + 1).await.is_err());

    // And a change to a table that is no longer there is refused too.
    assert!(propose(store::replace_table(&record(7001, &["a"])))
        .await
        .is_err());
    assert!(propose(store::drop_table(&"racing".into(), TableId(7001)))
        .await
        .is_err());

    node.shutdown().await.unwrap();
}

/// Forgetting a dropped table's key range replicates across a 3-node cluster,
/// survives restart + log replay, and omits the forgotten rows from snapshots.
#[tokio::test]
async fn forget_table_survives_replication_restart_and_snapshot() {
    use roodb::catalog::store::{self, TableRecord};
    use roodb::catalog::{ColumnDef, DataType, TableDef};
    use roodb::executor::encoding::{encode_row_key, table_range, TableId};

    let (tls1, tls2, tls3, _certs) = generate_cluster_tls_configs();
    let base = test_port(15400);
    let addr1: SocketAddr = format!("127.0.0.1:{base}").parse().unwrap();
    let addr2: SocketAddr = format!("127.0.0.1:{}", base + 1).parse().unwrap();
    let addr3: SocketAddr = format!("127.0.0.1:{}", base + 2).parse().unwrap();

    let dir1 = tempfile::tempdir().unwrap();
    let dir2 = tempfile::tempdir().unwrap();
    let dir3 = tempfile::tempdir().unwrap();

    let open_dir = |path: &std::path::Path| {
        let path = path.to_path_buf();
        async move {
            let io = IoEngine::new(IoBackend::from_env().unwrap()).unwrap();
            let log = LogStore::open(
                io.clone(),
                LogStoreConfig {
                    segment_bytes: 1024 * 1024,
                    ..LogStoreConfig::for_data_dir(&path, Durability::Os)
                },
            )
            .await
            .unwrap();
            let storage: Arc<dyn StorageEngine> = Arc::new(
                LsmEngine::open(
                    io,
                    LsmConfig {
                        dir: path,
                        total_cache_bytes: 16 * 1024 * 1024,
                        ..Default::default()
                    },
                )
                .await
                .unwrap(),
            );
            (storage, log)
        }
    };

    let (s1, l1) = open_dir(dir1.path()).await;
    let (s2, l2) = open_dir(dir2.path()).await;
    let (s3, l3) = open_dir(dir3.path()).await;

    let mut n1 = RaftNode::new(
        1,
        addr1,
        tls1.clone(),
        s1.clone(),
        test_catalog(),
        l1,
        false,
    )
    .await
    .unwrap();
    let mut n2 = RaftNode::new(
        2,
        addr2,
        tls2.clone(),
        s2.clone(),
        test_catalog(),
        l2,
        false,
    )
    .await
    .unwrap();
    let mut n3 = RaftNode::new(
        3,
        addr3,
        tls3.clone(),
        s3.clone(),
        test_catalog(),
        l3,
        false,
    )
    .await
    .unwrap();

    n1.add_peer(2, addr2);
    n1.add_peer(3, addr3);
    n2.add_peer(1, addr1);
    n2.add_peer(3, addr3);
    n3.add_peer(1, addr1);
    n3.add_peer(2, addr2);

    n1.start_rpc_server().await.unwrap();
    n2.start_rpc_server().await.unwrap();
    n3.start_rpc_server().await.unwrap();

    n1.bootstrap_cluster(vec![(1, addr1), (2, addr2), (3, addr3)])
        .await
        .unwrap();
    let nodes = [&n1, &n2, &n3];
    let initial_leader = wait_for_leader(&nodes, 30_000)
        .await
        .expect("leader elected");

    let tid = TableId(7100);
    let rec = TableRecord {
        def: TableDef::new("forget_me")
            .with_id(tid)
            .column(ColumnDef::new("a", DataType::Int)),
    };
    propose_on_leader(
        &nodes,
        ChangeSet::new_with_changes(vec![store::create_table(&rec)]),
        30_000,
    )
    .await
    .unwrap();

    let mut insert_cs = ChangeSet::new();
    for i in 1..=20u64 {
        insert_cs.push(RowChange::insert(encode_row_key(tid, i), vec![i as u8; 16]));
    }
    propose_on_leader(&nodes, insert_cs, 30_000).await.unwrap();

    // Wait for replication and flush so the table's rows live in SSTables.
    let (r_start, r_end) = table_range(tid);
    for s in [&s1, &s2, &s3] {
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while s.scan(Some(&r_start), Some(&r_end)).await.unwrap().len() < 20 {
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for inserted rows to replicate"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        s.flush().await.unwrap();
    }

    // Leadership can move to another voter while nodes flush (e.g. under CI load);
    // force a transfer here so the subsequent live-table rejection and drop+forget
    // are exercised across a leadership change.
    if initial_leader.is_leader().await {
        let next_primary = if initial_leader.id() == 1 { 2 } else { 1 };
        if let Err(e) = initial_leader.transfer_primary(next_primary).await {
            let msg = e.to_string();
            assert!(
                msg.contains(roodb::raft::NOT_PRIMARY)
                    || msg.contains("The primary role went to node"),
                "unexpected transfer_primary error: {msg}"
            );
        }
    }

    // Forgetting a live table must be rejected and leave rows intact.
    let mut bad = ChangeSet::new();
    bad.forget_table(tid);
    let bad_err = propose_on_leader(&nodes, bad, 30_000).await.unwrap_err();
    assert!(
        bad_err.contains("cannot forget table"),
        "expected live-table forget rejection, got: {bad_err}"
    );
    assert_eq!(
        s1.scan(Some(&r_start), Some(&r_end)).await.unwrap().len(),
        20
    );

    // Drop the table and forget its range in one log entry.
    let mut drop_cs =
        ChangeSet::new_with_changes(vec![store::drop_table(&"forget_me".into(), tid)]);
    drop_cs.forget_table(tid);
    propose_on_leader(&nodes, drop_cs, 30_000).await.unwrap();

    // Every node must see the forgotten range as empty.
    for s in [&s1, &s2, &s3] {
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while !s
            .scan(Some(&r_start), Some(&r_end))
            .await
            .unwrap()
            .is_empty()
        {
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for forgotten table range to vanish"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    // Snapshot view on node 1 after flush must omit the forgotten rows.
    s1.flush().await.unwrap();
    let view = s1.snapshot_view().await.unwrap();
    let mut after: Option<Vec<u8>> = None;
    loop {
        let (chunk, done) = view.next_chunk(after.as_deref(), 4096).await.unwrap();
        for (k, _, _) in &chunk {
            assert!(
                !(k.as_slice() >= r_start.as_slice() && k.as_slice() < r_end.as_slice()),
                "snapshot_view must not emit keys from a forgotten table"
            );
        }
        after = chunk.last().map(|(k, _, _)| k.clone());
        if done {
            break;
        }
    }

    n1.shutdown().await.unwrap();
    n2.shutdown().await.unwrap();
    n3.shutdown().await.unwrap();
    s1.close().await.unwrap();
    s2.close().await.unwrap();
    s3.close().await.unwrap();

    // Restart node 1 with a fresh catalog and verify forgotten rows remain gone.
    let (s1_reopened, l1_reopened) = open_dir(dir1.path()).await;
    let n1_reopened = RaftNode::new(
        1,
        addr1,
        tls1,
        s1_reopened.clone(),
        test_catalog(),
        l1_reopened,
        false,
    )
    .await
    .unwrap();
    assert!(s1_reopened
        .scan(Some(&r_start), Some(&r_end))
        .await
        .unwrap()
        .is_empty());
    n1_reopened.shutdown().await.unwrap();
    s1_reopened.close().await.unwrap();

    // Also test crash-style restart (unflushed forget replayed from the Raft log).
    let replay_dir = tempfile::tempdir().unwrap();
    let tid2 = TableId(7101);
    let (rs_start, rs_end) = table_range(tid2);
    {
        let (s, l) = open_dir(replay_dir.path()).await;
        let mut node = RaftNode::new(
            1,
            "127.0.0.1:0".parse().unwrap(),
            test_raft_tls_config(),
            s.clone(),
            test_catalog(),
            l,
            true,
        )
        .await
        .unwrap();
        node.start_rpc_server().await.unwrap();
        node.bootstrap_single_node().await.unwrap();
        assert!(wait_for_leader(&[&node], 5000).await.is_some());

        let rec2 = TableRecord {
            def: TableDef::new("replay_forget")
                .with_id(tid2)
                .column(ColumnDef::new("a", DataType::Int)),
        };
        node.propose_changes(ChangeSet::new_with_changes(vec![store::create_table(
            &rec2,
        )]))
        .await
        .unwrap();
        node.propose_changes(ChangeSet::new_with_changes(vec![RowChange::insert(
            encode_row_key(tid2, 1),
            vec![42; 16],
        )]))
        .await
        .unwrap();
        // Flush rows to SSTable, then forget WITHOUT flushing storage before drop.
        s.flush().await.unwrap();

        let mut drop2 =
            ChangeSet::new_with_changes(vec![store::drop_table(&"replay_forget".into(), tid2)]);
        drop2.forget_table(tid2);
        node.propose_changes(drop2).await.unwrap();
        assert!(s
            .scan(Some(&rs_start), Some(&rs_end))
            .await
            .unwrap()
            .is_empty());
        // Drop without closing/flushing LSM so recovery replays the forget from the log.
        node.shutdown().await.unwrap();
        drop(node);
        drop(s);
    }
    {
        let (s, l) = open_dir(replay_dir.path()).await;
        let mut node = RaftNode::new(
            1,
            "127.0.0.1:0".parse().unwrap(),
            test_raft_tls_config(),
            s.clone(),
            test_catalog(),
            l,
            true,
        )
        .await
        .unwrap();
        node.start_rpc_server().await.unwrap();
        node.bootstrap_single_node().await.unwrap();
        assert!(wait_for_leader(&[&node], 5000).await.is_some());
        assert!(
            s.scan(Some(&rs_start), Some(&rs_end))
                .await
                .unwrap()
                .is_empty(),
            "replayed Raft log entry must re-apply Forget::Table over flushed SSTables"
        );
        node.shutdown().await.unwrap();
        s.close().await.unwrap();
    }
}

/// Raft apply enforces secondary UNIQUE constraints deterministically across
/// direct ChangeSets (bypassing statement locks): duplicate non-NULL unique
/// prefixes are rejected atomically, NULL prefixes are allowed, and
/// delete+insert in the same changeset succeeds.
#[tokio::test]
async fn raft_apply_enforces_secondary_unique_constraint() {
    use roodb::catalog::store::{self, TableRecord};
    use roodb::catalog::{ColumnDef, DataType, IndexPartSpec, IndexSpec, TableDef};
    use roodb::executor::datum::Datum;
    use roodb::executor::encoding::{encode_pk_key, TableId};
    use roodb::executor::index_maint::{encode_index_key, TableIndexes};
    use roodb::executor::row::Row;

    let (node, storage) = single_node("raft_unique").await;

    let tid = TableId(7200);
    let mut def = TableDef::new("uq_raft")
        .with_id(tid)
        .column(ColumnDef::new("id", DataType::Int).nullable(false))
        .column(ColumnDef::new("u", DataType::Int));
    def.apply_index_spec(&IndexSpec {
        is_primary: true,
        name: Some("PRIMARY".to_string()),
        parts: vec![IndexPartSpec {
            column: "id".to_string(),
            descending: false,
            prefix_len: None,
        }],
        unique: true,
        visible: true,
        comment: String::new(),
        explicit_using_btree: false,
    })
    .unwrap();
    def.apply_index_spec(&IndexSpec {
        is_primary: false,
        name: Some("uq_u".to_string()),
        parts: vec![IndexPartSpec {
            column: "u".to_string(),
            descending: false,
            prefix_len: None,
        }],
        unique: true,
        visible: true,
        comment: String::new(),
        explicit_using_btree: false,
    })
    .unwrap();

    let indexes = TableIndexes::from_table_def(&def);
    let uq_idx = &indexes.indexes[0];

    let rec = TableRecord { def };
    node.propose_changes(ChangeSet::new_with_changes(vec![store::create_table(&rec)]))
        .await
        .unwrap();

    // Insert row (1, 100) + its unique index entry.
    let rk1 = encode_pk_key(tid, &[Datum::Int(1)]);
    let row1 = Row::new(vec![Datum::Int(1), Datum::Int(100)]);
    let ik1 = encode_index_key(tid, uq_idx, &row1, &rk1);
    node.propose_changes(ChangeSet::new_with_changes(vec![
        RowChange::insert(rk1.clone(), b"row1".to_vec()),
        RowChange::insert(ik1.clone(), Vec::new()),
    ]))
    .await
    .unwrap();

    // Distinct PK (2, 100) with colliding unique prefix -> rejected atomically (no partial row).
    let rk2 = encode_pk_key(tid, &[Datum::Int(2)]);
    let row2 = Row::new(vec![Datum::Int(2), Datum::Int(100)]);
    let ik2 = encode_index_key(tid, uq_idx, &row2, &rk2);
    let err = node
        .propose_changes(ChangeSet::new_with_changes(vec![
            RowChange::insert(rk2.clone(), b"row2".to_vec()),
            RowChange::insert(ik2.clone(), Vec::new()),
        ]))
        .await
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("Duplicate entry for key 'uq_raft.uq_u'"),
        "unexpected error: {err}"
    );
    assert_eq!(stored_row(&storage, &rk2).await, None, "partial row write");

    // Multiple NULL unique keys are allowed.
    let rk3 = encode_pk_key(tid, &[Datum::Int(3)]);
    let row3 = Row::new(vec![Datum::Int(3), Datum::Null]);
    let ik3 = encode_index_key(tid, uq_idx, &row3, &rk3);
    let rk4 = encode_pk_key(tid, &[Datum::Int(4)]);
    let row4 = Row::new(vec![Datum::Int(4), Datum::Null]);
    let ik4 = encode_index_key(tid, uq_idx, &row4, &rk4);
    node.propose_changes(ChangeSet::new_with_changes(vec![
        RowChange::insert(rk3, b"row3".to_vec()),
        RowChange::insert(ik3, Vec::new()),
        RowChange::insert(rk4, b"row4".to_vec()),
        RowChange::insert(ik4, Vec::new()),
    ]))
    .await
    .unwrap();

    // Intra-changeset duplicate unique key -> rejected atomically.
    let rk5 = encode_pk_key(tid, &[Datum::Int(5)]);
    let row5 = Row::new(vec![Datum::Int(5), Datum::Int(200)]);
    let ik5 = encode_index_key(tid, uq_idx, &row5, &rk5);
    let rk6 = encode_pk_key(tid, &[Datum::Int(6)]);
    let row6 = Row::new(vec![Datum::Int(6), Datum::Int(200)]);
    let ik6 = encode_index_key(tid, uq_idx, &row6, &rk6);
    let err = node
        .propose_changes(ChangeSet::new_with_changes(vec![
            RowChange::insert(rk5.clone(), b"row5".to_vec()),
            RowChange::insert(ik5, Vec::new()),
            RowChange::insert(rk6.clone(), b"row6".to_vec()),
            RowChange::insert(ik6, Vec::new()),
        ]))
        .await
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("Duplicate entry for key 'uq_raft.uq_u'"),
        "unexpected error: {err}"
    );
    assert_eq!(stored_row(&storage, &rk5).await, None);
    assert_eq!(stored_row(&storage, &rk6).await, None);

    // Deleting row 1's unique entry and inserting row 2 with value 100 in the
    // same changeset succeeds.
    node.propose_changes(ChangeSet::new_with_changes(vec![
        RowChange::delete(rk1.clone()),
        RowChange::delete(ik1),
        RowChange::insert(rk2.clone(), b"row2".to_vec()),
        RowChange::insert(ik2, Vec::new()),
    ]))
    .await
    .unwrap();
    assert_eq!(stored_row(&storage, &rk1).await, None);
    assert_eq!(stored_row(&storage, &rk2).await, Some(b"row2".to_vec()));

    // INSERT IGNORE (ignore_duplicates = true):
    // 1. PK collision on row 2 must skip BOTH row 2 AND its secondary index entry
    //    (leaving zero orphan index entries in storage).
    let row2_dup = Row::new(vec![Datum::Int(2), Datum::Int(777)]);
    let ik2_orphan = encode_index_key(tid, uq_idx, &row2_dup, &rk2);
    let mut cs_pk_ign = ChangeSet::new_with_changes(vec![
        RowChange::insert(rk2.clone(), b"row2_new".to_vec()),
        RowChange::insert(ik2_orphan.clone(), Vec::new()),
    ]);
    cs_pk_ign.ignore_duplicates = true;
    node.propose_changes(cs_pk_ign).await.unwrap();
    assert_eq!(stored_row(&storage, &rk2).await, Some(b"row2".to_vec()));
    assert_eq!(
        stored_row(&storage, &ik2_orphan).await,
        None,
        "skipped PK duplicate must not write orphan secondary index entry"
    );

    // 2. Secondary UNIQUE collision on row 7 (u=100, colliding with row 2) under
    //    ignore_duplicates must roll back row 7 cleanly while still applying
    //    non-conflicting row 8 (u=800) in the same batch.
    let rk7 = encode_pk_key(tid, &[Datum::Int(7)]);
    let row7 = Row::new(vec![Datum::Int(7), Datum::Int(100)]);
    let ik7 = encode_index_key(tid, uq_idx, &row7, &rk7);
    let rk8 = encode_pk_key(tid, &[Datum::Int(8)]);
    let row8 = Row::new(vec![Datum::Int(8), Datum::Int(800)]);
    let ik8 = encode_index_key(tid, uq_idx, &row8, &rk8);
    let mut cs_uq_ign = ChangeSet::new_with_changes(vec![
        RowChange::insert(rk7.clone(), b"row7".to_vec()),
        RowChange::insert(ik7.clone(), Vec::new()),
        RowChange::insert(rk8.clone(), b"row8".to_vec()),
        RowChange::insert(ik8.clone(), Vec::new()),
    ]);
    cs_uq_ign.ignore_duplicates = true;
    node.propose_changes(cs_uq_ign).await.unwrap();
    assert_eq!(
        stored_row(&storage, &rk7).await,
        None,
        "secondary UNIQUE conflict under ignore_duplicates must roll back clustered row"
    );
    assert_eq!(stored_row(&storage, &ik7).await, None);
    assert_eq!(stored_row(&storage, &rk8).await, Some(b"row8".to_vec()));
    assert_eq!(stored_row(&storage, &ik8).await, Some(Vec::new()));

    node.shutdown().await.unwrap();
}

/// Every peer-directed Raft RPC carries the expected target node ID and
/// verifies the responder's node ID. If an address now belongs to a different
/// node, Vote, AppendEntries, and SnapshotStream are all refused before
/// touching the answering node's Raft state or storage.
#[tokio::test]
async fn rpc_rejects_wrong_target_node_id() {
    use openraft::async_runtime::WatchReceiver;
    use openraft::network::v2::RaftNetworkV2;
    use openraft::network::{RPCOption, RaftNetworkFactory};
    use roodb::raft::{
        AppendEntriesRequest, Node, RaftNetworkFactoryImpl, Snapshot, SnapshotData, SnapshotMeta,
        Vote, VoteRequest,
    };

    let (tls1, tls2, _tls3, _cert_files) = generate_cluster_tls_configs();
    let addr3: SocketAddr = format!("127.0.0.1:{}", test_port(15450)).parse().unwrap();
    let (storage3, log3) = test_storage("wrong_target_node3").await;
    let mut node3 = RaftNode::new(3, addr3, tls1, storage3.clone(), test_catalog(), log3, true)
        .await
        .unwrap();
    node3.start_rpc_server().await.unwrap();
    node3.bootstrap_single_node().await.unwrap();
    node3
        .propose_changes(insert_change(b"keep", b"original"))
        .await
        .unwrap();

    let metrics_before = node3.raft().metrics().borrow_watched().clone();
    let vote_before = metrics_before.vote;
    let opt = RPCOption::new(Duration::from_secs(5));
    let mut factory = RaftNetworkFactoryImpl::new(tls2);

    // 1. Vote meant for node 2 sent to node 3's address must be refused
    //    without advancing node 3's vote/term.
    let mut wrong_client = factory.new_client(2, &Node::new(addr3.to_string())).await;
    let vote_req = VoteRequest::new(
        Vote::new(vote_before.leader_id().term + 10, 1),
        metrics_before.last_applied,
    );
    let err = wrong_client
        .vote(vote_req.clone(), opt.clone())
        .await
        .unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("wrong node") && msg.contains("node 2") && msg.contains("node 3"),
        "expected wrong-node error on Vote, got: {msg}"
    );
    assert_eq!(
        node3.raft().metrics().borrow_watched().vote,
        vote_before,
        "misrouted Vote must not modify node 3's vote"
    );

    // 2. AppendEntries meant for node 2 sent to node 3 must be refused.
    let append_req = AppendEntriesRequest {
        vote: Vote::new_committed(vote_before.leader_id().term + 10, 1),
        prev_log_id: None,
        entries: Vec::new(),
        leader_commit: None,
    };
    let err = wrong_client
        .append_entries(append_req.clone(), opt.clone())
        .await
        .unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("wrong node") && msg.contains("node 2") && msg.contains("node 3"),
        "expected wrong-node error on AppendEntries, got: {msg}"
    );
    assert_eq!(
        node3.raft().metrics().borrow_watched().vote,
        vote_before,
        "misrouted AppendEntries must not modify node 3's vote"
    );

    // 3. SnapshotStream meant for node 2 sent to node 3 must be refused
    //    before touching node 3's storage.
    let (src_storage, _src_log) = test_storage("wrong_target_src").await;
    let snap_view = src_storage.snapshot_view().await.unwrap();
    let snap = Snapshot {
        meta: SnapshotMeta::default(),
        snapshot: SnapshotData::Stored(snap_view),
    };
    let err = wrong_client
        .full_snapshot(
            Vote::new(vote_before.leader_id().term + 10, 1),
            snap,
            std::future::pending(),
            opt.clone(),
        )
        .await
        .unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("wrong node") && msg.contains("node 2") && msg.contains("node 3"),
        "expected wrong-node error on SnapshotStream, got: {msg}"
    );
    assert_eq!(
        stored_row(&storage3, b"keep").await,
        Some(b"original".to_vec()),
        "misrouted SnapshotStream must not overwrite node 3's storage"
    );

    // 4. Targeting the actual node 3 reaches node 3's Raft engine cleanly.
    let mut right_client = factory.new_client(3, &Node::new(addr3.to_string())).await;
    right_client.vote(vote_req, opt.clone()).await.unwrap();
    let _ = right_client.append_entries(append_req, opt).await.unwrap();
    assert_eq!(
        node3
            .raft()
            .metrics()
            .borrow_watched()
            .vote
            .leader_id()
            .term,
        vote_before.leader_id().term + 10,
        "correctly targeted AppendEntries must reach node 3's Raft engine"
    );

    node3.shutdown().await.unwrap();
}

/// A first node starts alone, then admits secondaries. Once others have
/// joined, a checkpoint on node 1 must retain OpenRaft's log tail behind
/// the snapshot rather than purging everything, so a secondary that was
/// briefly offline catches up from the log instead of a full snapshot.
#[tokio::test]
async fn first_node_retains_log_tail_after_follower_joins() {
    use openraft::async_runtime::WatchReceiver;
    use openraft::storage::RaftLogStorage;
    use roodb::io::PAGE_SIZE;

    let (tls1, tls2, tls3, _cert_files) = generate_cluster_tls_configs();
    let base_port = test_port(15480);
    let addr1: SocketAddr = format!("127.0.0.1:{base_port}").parse().unwrap();
    let addr2: SocketAddr = format!("127.0.0.1:{}", base_port + 1).parse().unwrap();
    let addr3: SocketAddr = format!("127.0.0.1:{}", base_port + 2).parse().unwrap();

    let io = IoEngine::new(IoBackend::from_env().unwrap()).unwrap();
    let segment_bytes = 64 * PAGE_SIZE as u64; // 256 KiB
    let budget = segment_bytes; // trigger checkpoint after ~256 KiB of commits

    let path1 = crate::test_utils::cleanup::scratch_dir("tail_n1");
    let path2 = crate::test_utils::cleanup::scratch_dir("tail_n2");
    let path3 = crate::test_utils::cleanup::scratch_dir("tail_n3");

    let open_node_stores = |io: IoEngine, path: &std::path::PathBuf| {
        let path = path.clone();
        async move {
            let log = LogStore::open(
                io.clone(),
                LogStoreConfig {
                    segment_bytes,
                    ..LogStoreConfig::for_data_dir(&path, Durability::Os)
                },
            )
            .await
            .unwrap();
            let storage: Arc<dyn StorageEngine> = Arc::new(
                LsmEngine::open(
                    io,
                    LsmConfig {
                        dir: path,
                        ..Default::default()
                    },
                )
                .await
                .unwrap(),
            );
            (storage, log)
        }
    };

    // Node 1 starts alone (single_node = true), exactly like a real first node.
    let (storage1, mut log1) = open_node_stores(io.clone(), &path1).await;
    let mut node1 = RaftNode::new(1, addr1, tls1, storage1, test_catalog(), log1.clone(), true)
        .await
        .unwrap();
    node1.set_log_budget(budget);
    node1.start_rpc_server().await.unwrap();
    node1.bootstrap_single_node().await.unwrap();

    // Admit nodes 2 and 3 via request_membership (flipping node 1 out of solo mode).
    let id2 = RaftNode::request_membership(&tls2, &[addr1.to_string()], &addr2.to_string())
        .await
        .unwrap();
    let (storage2, log2) = open_node_stores(io.clone(), &path2).await;
    let mut node2 = RaftNode::new(
        id2,
        addr2,
        tls2.clone(),
        storage2,
        test_catalog(),
        log2,
        false,
    )
    .await
    .unwrap();
    node2.start_rpc_server().await.unwrap();
    node2.wait_until_ready().await.unwrap();

    let id3 = RaftNode::request_membership(&tls3, &[addr1.to_string()], &addr3.to_string())
        .await
        .unwrap();
    let (storage3, log3) = open_node_stores(io.clone(), &path3).await;
    let mut node3 = RaftNode::new(
        id3,
        addr3,
        tls3.clone(),
        storage3,
        test_catalog(),
        log3,
        false,
    )
    .await
    .unwrap();
    node3.start_rpc_server().await.unwrap();
    node3.wait_until_ready().await.unwrap();

    // Wait until all 3 nodes are voting members (PRIMARY + 2 SECONDARY).
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let members = node1.members();
        if members.len() == 3 && members.iter().all(|(_, _, r)| *r != "LEARNER") {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "cluster did not promote joiners to voters: {members:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Take node 3 offline briefly while nodes 1 & 2 commit enough data to
    // trigger a checkpoint on node 1.
    node3.shutdown().await.unwrap();
    drop(node3);

    let before_burst_idx = node1
        .raft()
        .metrics()
        .borrow_watched()
        .last_applied
        .map_or(0, |id| id.index);

    let payload = vec![0xABu8; 3000];
    for i in 0..150u64 {
        let key = format!("tail_row_{i:04}").into_bytes();
        propose_on_leader(&[&node1, &node2], insert_change(&key, &payload), 30_000)
            .await
            .unwrap();
    }

    // Wait for node 1's checkpointer to build a snapshot covering the burst.
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    let snap_idx = loop {
        let snap = node1
            .raft()
            .metrics()
            .borrow_watched()
            .snapshot
            .map_or(0, |id| id.index);
        if snap > before_burst_idx {
            break snap;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "node 1 never checkpointed after exceeding log budget (disk_bytes={})",
            log1.disk_bytes()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };

    // Give any scheduled purge a moment to settle.
    tokio::time::sleep(Duration::from_millis(400)).await;

    // Node 1 must NOT have purged past `before_burst_idx` (total burst is
    // ~150 entries, well within the 1000-entry retained tail).
    let log_state = log1.get_log_state().await.unwrap();
    let purged_idx = log_state.last_purged_log_id.map_or(0, |id| id.index);
    assert!(
        purged_idx < before_burst_idx.max(1) && purged_idx < snap_idx,
        "node 1 purged its log tail up to {purged_idx} (snapshot={snap_idx}, before_burst={before_burst_idx}) after secondaries joined"
    );

    // Bring node 3 back: it must catch up via log replication, with no
    // snapshot transfer from node 1.
    let (storage3, log3) = open_node_stores(io.clone(), &path3).await;
    let mut node3 = RaftNode::new(
        id3,
        addr3,
        tls3,
        storage3.clone(),
        test_catalog(),
        log3,
        false,
    )
    .await
    .unwrap();
    node3.start_rpc_server().await.unwrap();
    node3.wait_until_ready().await.unwrap();

    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while stored_row(&storage3, b"tail_row_0149").await.is_none() {
        assert!(
            std::time::Instant::now() < deadline,
            "node 3 did not catch up on tail_row_0149"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let node3_snap = node3
        .raft()
        .metrics()
        .borrow_watched()
        .snapshot
        .map_or(0, |id| id.index);
    assert!(
        node3_snap <= before_burst_idx,
        "node 3 should have caught up via log entries, not a snapshot at {node3_snap}"
    );

    node3.shutdown().await.unwrap();
    node2.shutdown().await.unwrap();
    node1.shutdown().await.unwrap();
}

/// Any member of a multi-node cluster (secondary or former primary) can
/// restart with a new advertised Raft address (`--advertise-host` /
/// `--raft-port`), update the cluster membership automatically, and continue
/// replicating over the new address. Conflicting or unspecified addresses are
/// refused.
#[tokio::test]
async fn member_can_change_advertised_address_in_cluster() {
    let (tls1, tls2, tls3, _cert_files) = generate_cluster_tls_configs();
    let base_port = test_port(15520);
    let addr1: SocketAddr = format!("127.0.0.1:{base_port}").parse().unwrap();
    let addr2: SocketAddr = format!("127.0.0.1:{}", base_port + 1).parse().unwrap();
    let addr3: SocketAddr = format!("127.0.0.1:{}", base_port + 2).parse().unwrap();
    let addr3_new: SocketAddr = format!("127.0.0.1:{}", base_port + 3).parse().unwrap();
    let addr1_new: SocketAddr = format!("127.0.0.1:{}", base_port + 4).parse().unwrap();

    let io = IoEngine::new(IoBackend::from_env().unwrap()).unwrap();
    let path1 = crate::test_utils::cleanup::scratch_dir("readdr_n1");
    let path2 = crate::test_utils::cleanup::scratch_dir("readdr_n2");
    let path3 = crate::test_utils::cleanup::scratch_dir("readdr_n3");

    let open_stores = |io: IoEngine, path: &std::path::PathBuf| {
        let path = path.clone();
        async move {
            let log = LogStore::open(
                io.clone(),
                LogStoreConfig::for_data_dir(&path, Durability::Os),
            )
            .await
            .unwrap();
            let storage: Arc<dyn StorageEngine> = Arc::new(
                LsmEngine::open(
                    io,
                    LsmConfig {
                        dir: path,
                        ..Default::default()
                    },
                )
                .await
                .unwrap(),
            );
            (storage, log)
        }
    };

    // Start 3-node cluster: node 1 solo, then nodes 2 and 3 join.
    let (storage1, log1) = open_stores(io.clone(), &path1).await;
    let mut node1 = RaftNode::new(1, addr1, tls1.clone(), storage1, test_catalog(), log1, true)
        .await
        .unwrap();
    node1.set_advertised_addr(addr1.to_string());
    node1.start_rpc_server().await.unwrap();
    node1.bootstrap_single_node().await.unwrap();

    let id2 = RaftNode::request_membership(&tls2, &[addr1.to_string()], &addr2.to_string())
        .await
        .unwrap();
    let (storage2, log2) = open_stores(io.clone(), &path2).await;
    let mut node2 = RaftNode::new(
        id2,
        addr2,
        tls2.clone(),
        storage2.clone(),
        test_catalog(),
        log2,
        false,
    )
    .await
    .unwrap();
    node2.set_advertised_addr(addr2.to_string());
    node2.start_rpc_server().await.unwrap();
    node2.wait_until_ready().await.unwrap();

    let id3 = RaftNode::request_membership(&tls3, &[addr1.to_string()], &addr3.to_string())
        .await
        .unwrap();
    let (storage3, log3) = open_stores(io.clone(), &path3).await;
    let mut node3 = RaftNode::new(
        id3,
        addr3,
        tls3.clone(),
        storage3,
        test_catalog(),
        log3,
        false,
    )
    .await
    .unwrap();
    node3.set_advertised_addr(addr3.to_string());
    node3.start_rpc_server().await.unwrap();
    node3.wait_until_ready().await.unwrap();

    // Wait for all 3 nodes to be voting members.
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let members = node1.members();
        if members.len() == 3 && members.iter().all(|(_, _, r)| *r != "LEARNER") {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "cluster did not stabilize: {members:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // 1. Secondary (node 3) restarts on a new Raft address `addr3_new`.
    node3.shutdown().await.unwrap();
    drop(node3);

    let (storage3, log3) = open_stores(io.clone(), &path3).await;
    let mut node3 = RaftNode::new(
        id3,
        addr3_new,
        tls3.clone(),
        storage3.clone(),
        test_catalog(),
        log3,
        false,
    )
    .await
    .unwrap();
    node3.set_advertised_addr(addr3_new.to_string());
    node3.start_rpc_server().await.unwrap();
    node3.wait_until_ready().await.unwrap();

    // Membership on node 1 must reflect node 3's new address (wait briefly in
    // case another node led when node 3 committed the update), and replication
    // to node 3 over `addr3_new` must work immediately.
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    loop {
        let n3_addr = node1
            .members()
            .into_iter()
            .find(|(id, _, _)| *id == id3)
            .map(|(_, a, _)| a);
        if n3_addr == Some(addr3_new.to_string()) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "node 1 did not observe node 3's new address {addr3_new}: {n3_addr:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    propose_on_leader(
        &[&node1, &node2, &node3],
        insert_change(b"after_n3_move", b"val3"),
        30_000,
    )
    .await
    .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while stored_row(&storage3, b"after_n3_move").await != Some(b"val3".to_vec()) {
        assert!(
            std::time::Instant::now() < deadline,
            "node 3 did not receive writes after moving to {addr3_new}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // 2. Primary (node 1) restarts on a new Raft address `addr1_new` (with
    //    `single_node = true`, matching how `startup.rs` starts node 1).
    node1.shutdown().await.unwrap();
    drop(node1);

    // Wait for node 2 or node 3 to take over leadership so node 1 updates
    // through the new leader.
    let new_leader = wait_for_leader(&[&node2, &node3], 20_000)
        .await
        .expect("remaining nodes did not elect a leader");
    let new_leader_id = new_leader.id();
    assert!(new_leader_id == id2 || new_leader_id == id3);

    let (storage1, log1) = open_stores(io.clone(), &path1).await;
    let mut node1 = RaftNode::new(
        1,
        addr1_new,
        tls1,
        storage1.clone(),
        test_catalog(),
        log1,
        true,
    )
    .await
    .unwrap();
    assert!(
        !node1.is_alone(),
        "restarted node 1 must know it is in a cluster"
    );
    node1.set_advertised_addr(addr1_new.to_string());
    node1.start_rpc_server().await.unwrap();
    node1.wait_until_ready().await.unwrap();

    // Cluster must record node 1's new address and replicate writes to it.
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    loop {
        let leader = wait_for_leader(&[&node1, &node2, &node3], 20_000)
            .await
            .expect("no leader after node 1 moved");
        let n1_addr = leader
            .members()
            .into_iter()
            .find(|(id, _, _)| *id == 1)
            .map(|(_, a, _)| a);
        if n1_addr == Some(addr1_new.to_string()) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "leader did not observe node 1's new address {addr1_new}: {n1_addr:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    propose_on_leader(
        &[&node1, &node2, &node3],
        insert_change(b"after_n1_move", b"val1"),
        30_000,
    )
    .await
    .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while stored_row(&storage1, b"after_n1_move").await != Some(b"val1".to_vec()) {
        assert!(
            std::time::Instant::now() < deadline,
            "node 1 did not receive writes after moving to {addr1_new}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // 3. Conflicting address (belonging to another member) and unspecified
    //    address (`0.0.0.0:...`) are both refused cleanly.
    node3.shutdown().await.unwrap();
    drop(node3);
    drop(storage3);

    let (storage3_bad, log3_bad) = open_stores(io.clone(), &path3).await;
    let mut node3_conflict = RaftNode::new(
        id3,
        addr3_new,
        tls3.clone(),
        storage3_bad,
        test_catalog(),
        log3_bad,
        false,
    )
    .await
    .unwrap();
    node3_conflict.set_advertised_addr(addr2.to_string());
    node3_conflict.start_rpc_server().await.unwrap();
    let err = node3_conflict
        .wait_until_ready()
        .await
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("already the address"),
        "expected address conflict refusal, got: {err}"
    );
    node3_conflict.shutdown().await.unwrap();
    drop(node3_conflict);

    let (storage3_unspec, log3_unspec) = open_stores(io, &path3).await;
    let mut node3_unspec = RaftNode::new(
        id3,
        addr3_new,
        tls3,
        storage3_unspec,
        test_catalog(),
        log3_unspec,
        false,
    )
    .await
    .unwrap();
    node3_unspec.set_advertised_addr("0.0.0.0:15599".to_string());
    node3_unspec.start_rpc_server().await.unwrap();
    let err = node3_unspec
        .wait_until_ready()
        .await
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("--advertise-host"),
        "expected unspecified address refusal, got: {err}"
    );
    node3_unspec.shutdown().await.unwrap();

    node2.shutdown().await.unwrap();
    node1.shutdown().await.unwrap();
}

#[tokio::test]
#[serial_test::serial]
async fn test_central_leadership_coordinator_initializes_once_per_term() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let tls = test_raft_tls_config();
    let (storage1, log1) = test_storage("leadership_coord_n1").await;
    let (storage2, log2) = test_storage("leadership_coord_n2").await;
    let (storage3, log3) = test_storage("leadership_coord_n3").await;

    let addr1: SocketAddr = format!("127.0.0.1:{}", test_port(29101)).parse().unwrap();
    let addr2: SocketAddr = format!("127.0.0.1:{}", test_port(29102)).parse().unwrap();
    let addr3: SocketAddr = format!("127.0.0.1:{}", test_port(29103)).parse().unwrap();

    let mut node1 = RaftNode::new(1, addr1, tls.clone(), storage1, test_catalog(), log1, false)
        .await
        .unwrap();
    let mut node2 = RaftNode::new(2, addr2, tls.clone(), storage2, test_catalog(), log2, false)
        .await
        .unwrap();
    let mut node3 = RaftNode::new(3, addr3, tls, storage3, test_catalog(), log3, false)
        .await
        .unwrap();

    node1.start_rpc_server().await.unwrap();
    node2.start_rpc_server().await.unwrap();
    node3.start_rpc_server().await.unwrap();

    let members = vec![(1, addr1), (2, addr2), (3, addr3)];
    node1.bootstrap_cluster(members).await.unwrap();

    let node1 = Arc::new(node1);
    let node2 = Arc::new(node2);
    let node3 = Arc::new(node3);
    let nodes = [node1.as_ref(), node2.as_ref(), node3.as_ref()];

    let initial_leader_id = wait_for_leader(&nodes, 15_000)
        .await
        .expect("cluster must elect a leader")
        .id();
    let leader_arc = match initial_leader_id {
        1 => node1.clone(),
        2 => node2.clone(),
        _ => node3.clone(),
    };
    let target_id = if initial_leader_id == 1 { 2 } else { 1 };
    let target_arc = if target_id == 1 {
        node1.clone()
    } else {
        node2.clone()
    };

    // Wait for coordinator to reach Primary on the initial leader.
    let mut rx = leader_arc.subscribe_leadership();
    tokio::time::timeout(Duration::from_secs(10), rx.wait_for(|s| s.is_primary()))
        .await
        .expect("initial leader should publish Primary")
        .unwrap();
    let init_before = leader_arc.leadership_init_count();
    assert_eq!(
        init_before, 1,
        "must initialize exactly once for first term"
    );

    // Register 4 separate subscribers; none may trigger extra initializations.
    let mut promote_counts = Vec::new();
    let mut demote_counts = Vec::new();
    for _ in 0..4 {
        let p = Arc::new(AtomicUsize::new(0));
        let d = Arc::new(AtomicUsize::new(0));
        let p2 = p.clone();
        let d2 = d.clone();
        leader_arc.watch_leadership(move |leads| {
            if leads {
                p2.fetch_add(1, Ordering::SeqCst);
            } else {
                d2.fetch_add(1, Ordering::SeqCst);
            }
        });
        promote_counts.push(p);
        demote_counts.push(d);
    }

    tokio::time::sleep(Duration::from_millis(200)).await;
    for p in &promote_counts {
        assert_eq!(
            p.load(Ordering::SeqCst),
            1,
            "each subscriber must see initial Primary state"
        );
    }
    assert_eq!(
        leader_arc.leadership_init_count(),
        1,
        "adding subscribers must not re-run leadership initialization"
    );

    // Transfer leadership to target, then back to original leader.
    leader_arc.transfer_primary(target_id).await.unwrap();
    let mut target_rx = target_arc.subscribe_leadership();
    tokio::time::timeout(
        Duration::from_secs(10),
        target_rx.wait_for(|s| s.is_primary()),
    )
    .await
    .expect("target should become Primary")
    .unwrap();
    tokio::time::timeout(Duration::from_secs(10), rx.wait_for(|s| !s.is_primary()))
        .await
        .expect("old leader should step down")
        .unwrap();

    // Give subscriber tasks a moment to observe demotion.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while demote_counts.iter().any(|d| d.load(Ordering::SeqCst) < 1) {
        assert!(
            std::time::Instant::now() < deadline,
            "subscribers did not observe demotion"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    target_arc
        .transfer_primary(initial_leader_id)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), rx.wait_for(|s| s.is_primary()))
        .await
        .expect("original leader should regain Primary")
        .unwrap();
    assert_eq!(
        leader_arc.leadership_init_count(),
        2,
        "regaining leadership in a new term must initialize exactly once"
    );
    let (raft_tel, _) = leader_arc.telemetry();
    assert!(
        raft_tel.leader_changes >= 3,
        "expected >= 3 leadership transitions, got {}",
        raft_tel.leader_changes
    );

    node1.shutdown().await.unwrap();
    node2.shutdown().await.unwrap();
    node3.shutdown().await.unwrap();
}

async fn test_storage_fsync(name: &str) -> (Arc<dyn StorageEngine>, LogStore) {
    let path = crate::test_utils::cleanup::scratch_dir(name);
    let factory = IoEngine::new(IoBackend::from_env().unwrap()).unwrap();
    let log = LogStore::open(
        factory.clone(),
        LogStoreConfig {
            segment_bytes: 32 * 1024 * 1024,
            ..LogStoreConfig::for_data_dir(&path, Durability::Fsync)
        },
    )
    .await
    .unwrap();
    let config = LsmConfig {
        dir: path,
        total_cache_bytes: 32 * 1024 * 1024,
        ..Default::default()
    };
    let storage: Arc<dyn StorageEngine> = Arc::new(LsmEngine::open(factory, config).await.unwrap());
    (storage, log)
}

#[tokio::test]
#[serial_test::serial]
async fn test_large_transaction_replication_without_timeouts() {
    let tls = test_raft_tls_config();
    let (storage1, log1) = test_storage_fsync("large_tx_repl_n1").await;
    let (storage2, log2) = test_storage_fsync("large_tx_repl_n2").await;
    let (storage3, log3) = test_storage_fsync("large_tx_repl_n3").await;

    let addr1: SocketAddr = format!("127.0.0.1:{}", test_port(29111)).parse().unwrap();
    let addr2: SocketAddr = format!("127.0.0.1:{}", test_port(29112)).parse().unwrap();
    let addr3: SocketAddr = format!("127.0.0.1:{}", test_port(29113)).parse().unwrap();

    let mut node1 = RaftNode::new(
        1,
        addr1,
        tls.clone(),
        storage1.clone(),
        test_catalog(),
        log1,
        false,
    )
    .await
    .unwrap();
    let mut node2 = RaftNode::new(
        2,
        addr2,
        tls.clone(),
        storage2.clone(),
        test_catalog(),
        log2,
        false,
    )
    .await
    .unwrap();
    let mut node3 = RaftNode::new(3, addr3, tls, storage3.clone(), test_catalog(), log3, false)
        .await
        .unwrap();

    node1.start_rpc_server().await.unwrap();
    node2.start_rpc_server().await.unwrap();
    node3.start_rpc_server().await.unwrap();

    node1
        .bootstrap_cluster(vec![(1, addr1), (2, addr2), (3, addr3)])
        .await
        .unwrap();

    let nodes = [&node1, &node2, &node3];
    let leader = wait_for_leader(&nodes, 15_000)
        .await
        .expect("cluster must elect a leader");
    let leader_id = leader.id();
    let term_before = leader.telemetry().0.term;

    for (label, size) in [
        ("1MiB", 1024 * 1024usize),
        ("4MiB", 4 * 1024 * 1024usize),
        ("8MiB", 8 * 1024 * 1024usize),
        ("16MiB", 16 * 1024 * 1024usize),
    ] {
        let key = format!("large_{label}").into_bytes();
        let val = vec![b'X'; size];
        let started = std::time::Instant::now();
        leader
            .propose_changes(insert_change(&key, &val))
            .await
            .unwrap_or_else(|e| panic!("{label} proposal failed: {e}"));
        let elapsed_ms = started.elapsed().as_millis();
        let (r, _w) = leader.telemetry();
        eprintln!(
            "[large_tx_repl] {label}: elapsed={elapsed_ms}ms timeouts={} retries={} rtt_max_us={}",
            r.repl_timeouts, r.repl_retries, r.repl_rtt.max_us
        );
    }

    // Verify all 3 replicas applied the 16 MiB entry and leadership stayed stable.
    let expected_key = b"large_16MiB";
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    for (nid, storage) in [(1, &storage1), (2, &storage2), (3, &storage3)] {
        loop {
            if let Ok(Some(v)) = storage.get(expected_key).await {
                assert_eq!(
                    v.len(),
                    16 * 1024 * 1024,
                    "node {nid} value length mismatch"
                );
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "node {nid} did not apply 16MiB entry"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    let (r, _w) = leader.telemetry();
    assert_eq!(leader.id(), leader_id);
    assert_eq!(
        r.term, term_before,
        "large transactions must not trigger elections (term {} -> {})",
        term_before, r.term
    );
    assert_eq!(
        r.repl_timeouts, 0,
        "large transactions must replicate with zero timeouts (got {}, retries={})",
        r.repl_timeouts, r.repl_retries
    );

    // Admission control must cleanly reject an oversized proposal.
    leader.set_max_tx_bytes(2 * 1024 * 1024);
    let oversized_err = leader
        .propose_changes(insert_change(b"too_big", &vec![b'Z'; 3 * 1024 * 1024]))
        .await
        .expect_err("oversized proposal must be rejected");
    assert!(
        oversized_err.to_string().contains("exceeds maximum"),
        "unexpected error: {oversized_err}"
    );
    assert!(leader.telemetry().0.proposals_rejected >= 1);

    node1.shutdown().await.unwrap();
    node2.shutdown().await.unwrap();
    node3.shutdown().await.unwrap();
}

/// Byte-aware retention purges large entries as soon as retained history
/// exceeds the byte budget (even with far fewer than 1,000 entries), allowing
/// a lagging follower to catch up via snapshot while bounding disk usage.
#[tokio::test]
#[serial_test::serial]
async fn byte_aware_retention_purges_large_entries_and_enforces_hard_cap() {
    use openraft::async_runtime::WatchReceiver;
    use openraft::storage::RaftLogStorage;
    use roodb::io::PAGE_SIZE;

    let (tls1, tls2, tls3, _certs) = generate_cluster_tls_configs();
    let base_port = test_port(15620);
    let addr1: SocketAddr = format!("127.0.0.1:{base_port}").parse().unwrap();
    let addr2: SocketAddr = format!("127.0.0.1:{}", base_port + 1).parse().unwrap();
    let addr3: SocketAddr = format!("127.0.0.1:{}", base_port + 2).parse().unwrap();

    let io = IoEngine::new(IoBackend::from_env().unwrap()).unwrap();
    let segment_bytes = 64 * PAGE_SIZE as u64; // 256 KiB
    let budget = 2 * segment_bytes; // 512 KiB

    let path1 = crate::test_utils::cleanup::scratch_dir("byte_ret_n1");
    let path2 = crate::test_utils::cleanup::scratch_dir("byte_ret_n2");
    let path3 = crate::test_utils::cleanup::scratch_dir("byte_ret_n3");

    let open_node_stores = |io: IoEngine, path: &std::path::PathBuf| {
        let path = path.clone();
        async move {
            let log = LogStore::open(
                io.clone(),
                LogStoreConfig {
                    segment_bytes,
                    ..LogStoreConfig::for_data_dir(&path, Durability::Os)
                },
            )
            .await
            .unwrap();
            let storage: Arc<dyn StorageEngine> = Arc::new(
                LsmEngine::open(
                    io,
                    LsmConfig {
                        dir: path,
                        ..Default::default()
                    },
                )
                .await
                .unwrap(),
            );
            (storage, log)
        }
    };

    let (storage1, mut log1) = open_node_stores(io.clone(), &path1).await;
    let mut node1 = RaftNode::new(
        1,
        addr1,
        tls1,
        storage1,
        test_catalog(),
        log1.clone(),
        false,
    )
    .await
    .unwrap();
    node1.set_log_budget(budget);
    node1.set_retention_budget(budget);

    let (storage2, log2) = open_node_stores(io.clone(), &path2).await;
    let mut node2 = RaftNode::new(2, addr2, tls2, storage2, test_catalog(), log2, false)
        .await
        .unwrap();
    node2.set_log_budget(budget);
    node2.set_retention_budget(budget);

    let (storage3, log3) = open_node_stores(io.clone(), &path3).await;
    let mut node3 = RaftNode::new(
        3,
        addr3,
        tls3.clone(),
        storage3,
        test_catalog(),
        log3,
        false,
    )
    .await
    .unwrap();

    node1.start_rpc_server().await.unwrap();
    node2.start_rpc_server().await.unwrap();
    node3.start_rpc_server().await.unwrap();

    node1
        .bootstrap_cluster(vec![(1, addr1), (2, addr2), (3, addr3)])
        .await
        .unwrap();
    assert!(wait_for_leader(&[&node1, &node2, &node3], 15_000)
        .await
        .is_some());

    // Take node 3 offline, then write ONLY 25 large (~128 KiB) entries (~3.2 MiB).
    // With entry-count retention (1,000 entries), none of these would ever purge.
    node3.shutdown().await.unwrap();
    drop(node3);

    let before_idx = node1
        .raft()
        .metrics()
        .borrow_watched()
        .last_applied
        .map_or(0, |id| id.index);

    let payload = vec![0xCDu8; 128 * 1024];
    for i in 0..25u64 {
        let key = format!("big_ret_{i:04}").into_bytes();
        propose_on_leader(&[&node1, &node2], insert_change(&key, &payload), 30_000)
            .await
            .unwrap();
    }

    // Wait for byte-aware retention to checkpoint AND purge past `before_idx`.
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        let state = log1.get_log_state().await.unwrap();
        let purged = state.last_purged_log_id.map_or(0, |id| id.index);
        if purged > before_idx {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "byte-aware retention did not purge 25 large entries (purged={purged}, before={before_idx}, disk={})",
            log1.disk_bytes()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Bring node 3 back: it must catch up via snapshot transfer and hold all 25 rows.
    let (storage3, log3) = open_node_stores(io.clone(), &path3).await;
    let mut node3 = RaftNode::new(
        3,
        addr3,
        tls3,
        storage3.clone(),
        test_catalog(),
        log3,
        false,
    )
    .await
    .unwrap();
    node3.start_rpc_server().await.unwrap();
    node3.wait_until_ready().await.unwrap();

    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while stored_row(&storage3, b"big_ret_0024").await.is_none() {
        assert!(
            std::time::Instant::now() < deadline,
            "node 3 did not catch up via snapshot"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(stored_row(&storage3, b"big_ret_0000").await, Some(payload));

    // Verify hard disk-capacity admission control rejects writes when over cap.
    let leader = wait_for_leader(&[&node1, &node2, &node3], 10_000)
        .await
        .unwrap();
    leader.set_hard_log_limit(1);
    let err = leader
        .propose_changes(insert_change(b"over_cap", b"v"))
        .await
        .expect_err("write over hard WAL limit must be rejected");
    assert!(
        err.to_string().contains("hard operational limit"),
        "unexpected error: {err}"
    );
    leader.set_hard_log_limit(0);

    node3.shutdown().await.unwrap();
    node2.shutdown().await.unwrap();
    node1.shutdown().await.unwrap();
}
