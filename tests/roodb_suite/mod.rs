//! RooDB integration test suite.
//!
//! - ddl, dml, queries, types, errors, edge_cases, prepared, auth: SQL through
//!   the `mysql_async` client, against one shared server process
//! - tds: the same server through TDS clients
//! - protocol_tests: the RooDB wire protocol
//! - crash, restart: durability across a kill and a restart
//! - raft_cluster, cluster: Raft nodes inside the test process

mod harness;

pub mod auth;
pub mod cluster;
pub mod cluster_binary;
pub mod collation;
pub mod config_file;
pub mod crash;
pub mod ddl;
pub mod dml;
pub mod edge_cases;
pub mod errors;
pub mod expressions;
pub mod fkc;
pub mod kill;
pub mod lifecycle;
pub mod lock_tables;
pub mod locking;
pub mod metadata_locks;
pub mod migration;
pub mod mts_pillar1;
pub mod mts_pillar2;
pub mod mts_pillar3;
pub mod mts_pillar4_5;
pub mod prepared;
pub mod processlist;
pub mod protocol_tests;
pub mod queries;
pub mod raft_cluster;
pub mod restart;
pub mod snapshots;
pub mod tds;
pub mod transactions;
pub mod types;
pub mod user_locks;
#[cfg(windows)]
pub mod windows_installer;

pub use harness::TestServer;
