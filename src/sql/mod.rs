//! SQL layer - parsing, resolution, and type checking
//!
//! This module provides:
//! - `Parser`: Parses SQL text into sqlparser AST
//! - `Resolver`: Resolves names and types against the catalog
//! - `TypeChecker`: Validates types in expressions
//! - `privileges`: MySQL-compatible privilege system

pub mod acl_stmt;
pub mod diagnostics;
pub mod error;
pub mod load_data;
pub mod parser;
pub mod privileges;
pub mod resolver;
pub mod routine;
pub mod sql_mode;
pub mod sysvar;
pub mod txn_stmt;
pub mod typecheck;
pub mod xa_stmt;

pub use diagnostics::{
    parse_show_diagnostics_limit, DiagnosticCondition, DiagnosticLevel, DiagnosticsArea,
    DEFAULT_MAX_ERROR_COUNT, MAX_ERROR_COUNT_UPPER,
};
pub use error::{SqlError, SqlResult};
pub use parser::Parser;
pub use privileges::{
    check_privilege, check_privileges, AccountId, AclSnapshot, AclStore, AclUser, Authorized,
    AuthzError, DefaultRoles, DynamicPrivs, EffectivePrivileges, GrantEntry, HostPattern,
    Privilege, PrivilegeObject, PrivilegeRequirement, RequiredPrivilege, RoutineKind, SqlSecurity,
    StaticPrivs,
};
pub use resolver::{convert_data_type, Resolver};
pub use sql_mode::SqlMode;
pub use sysvar::{
    parse_bool_sysvar, parse_set_assignments, parse_uint_sysvar, GlobalSysVars, ParsedSetItem,
    SysVar, SysVarKind, SysVarScope, SysVarSpec, SysVarValue, VarMutability, VarScopeSpec,
};
pub use typecheck::TypeChecker;
