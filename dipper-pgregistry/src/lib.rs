//! # A PostgreSQL-based registry for indexing operations.

use sqlx::{
    Acquire, PgConnection,
    migrate::{Migrate, MigrateError},
};

mod indexing_agreement;
mod indexing_request;
mod postgres;
mod result;
pub mod writer_fence;

pub use indexing_agreement::{
    Indexer as IndexingAgreementIndexer, IndexingAgreement, Status as IndexingAgreementStatus,
    Terms as IndexingAgreementTerms, TermsMetadata as IndexingAgreementTermsMetadata,
    rejection_reason,
};
pub use indexing_request::{
    IndexingRequest, SetTargetOutcome as IndexingRequestSetTargetOutcome,
    Status as IndexingRequestStatus,
};
pub use postgres::{
    AdvisoryLockConnection, CancelKind, CancellingAgreement, ChainListenerStateRow, DipsInfoChecks,
    EndCorrection, NewAgreementParams, PendingAcceptedEvent, PendingExpiredEvent,
    PendingTerminatedEvent, PgRegistry, Reconciliation, ReconciliationAudit, ReconciliationItem,
    ReconciliationOutcome, RecordedEnd, SetAsideChange, SetAsideRequest, WithheldIndexers,
};
pub use result::{Error, Result};

/// Run the DB migrations.
///
/// It is used to ensure that the database is up to date with the latest migrations.
pub async fn run_db_migrations<'a, A>(conn: A) -> Result<(), MigrateError>
where
    A: Acquire<'a>,
    <A::Connection as std::ops::Deref>::Target: Migrate,
{
    let mut migrator = sqlx::migrate!("./migrations");
    migrator.set_ignore_missing(true);
    migrator.run(conn).await?;
    Ok(())
}

/// The checks on stored values that the database doesn't enforce, by name: a migration leaves off
/// any that rows already stored break.
pub async fn missing_stored_value_checks(conn: &mut PgConnection) -> sqlx::Result<Vec<String>> {
    sqlx::query_scalar(
        "SELECT c.name FROM dipper_stored_value_checks() c \
         WHERE NOT EXISTS (SELECT 1 FROM pg_constraint p \
                           WHERE p.conrelid = to_regclass(c.tbl) AND p.conname = c.name \
                             AND p.convalidated) \
         ORDER BY 1",
    )
    .fetch_all(conn)
    .await
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, fs, path::Path};

    /// Every crate's migrations are recorded in 1 table, by version alone, so a version used twice
    /// would fail dipper's start.
    #[test]
    fn no_2_migrations_share_a_version() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .expect("the workspace's folder");
        let mut by_version: BTreeMap<String, Vec<String>> = BTreeMap::new();
        let mut crates = 0;
        let folders = [root.to_path_buf(), root.join("bin")]
            .map(|parent| fs::read_dir(parent).expect("the workspace's folders can be read"));
        for folder in folders.into_iter().flatten() {
            let migrations = folder.expect("a folder entry").path().join("migrations");
            if !migrations.is_dir() {
                continue;
            }
            crates += 1;
            for migration in fs::read_dir(&migrations).expect("the migrations can be read") {
                let path = migration.expect("a migration").path();
                if path.extension().is_none_or(|extension| extension != "sql") {
                    continue;
                }
                let name = path.file_name().expect("a file name").to_string_lossy();
                let (version, _) = name.split_once('_').expect("a version, then a name");
                by_version
                    .entry(version.to_owned())
                    .or_default()
                    .push(path.display().to_string());
            }
        }

        by_version.retain(|_, paths| paths.len() > 1);
        assert!(crates >= 2, "the queue's and the registry's: {crates}");
        assert!(by_version.is_empty(), "{by_version:#?}");
    }
}
