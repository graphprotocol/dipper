//! Postgres data conversion for the `indexing_agreement` table, through `sqlx`'s `FromRow`
//! and the status's own reader and writer.

use num_traits::ToPrimitive;
use sqlx::{
    Postgres, Row,
    encode::IsNull,
    error::BoxDynError,
    postgres::{PgArgumentBuffer, PgRow, PgTypeInfo, PgValueRef},
};

use super::common::{PgIndexerId, PgUrl};
use crate::indexing_agreement::{Indexer, IndexingAgreement, Status};

impl sqlx::FromRow<'_, PgRow> for IndexingAgreement {
    #[expect(
        clippy::cast_sign_loss,
        reason = "predates this lint; fix when next touched"
    )]
    fn from_row(row: &'_ PgRow) -> Result<Self, sqlx::Error> {
        let id = row.try_get("id")?;
        let nonce_uuid = row.try_get("nonce_uuid")?;
        let created_at = row.try_get("created_at")?;
        let updated_at = row.try_get("updated_at")?;
        let status = row.try_get("status")?;
        let indexing_request_id = row.try_get("indexing_request_id")?;
        let indexer = sqlx::FromRow::from_row(row)?;
        let sqlx::types::Json(terms) = row.try_get("terms")?;
        let last_block_height: Option<i64> = row.try_get("last_block_height")?;
        let last_progress_at = row.try_get("last_progress_at")?;
        let rejection_reason: Option<String> = row.try_get("rejection_reason")?;
        let terms_version_hash: Option<Vec<u8>> = row.try_get("terms_version_hash")?;

        Ok(Self {
            id,
            nonce_uuid,
            created_at,
            updated_at,
            status,
            indexing_request_id,
            indexer,
            terms,
            last_block_height: last_block_height.map(|v| v as u64),
            last_progress_at,
            rejection_reason,
            terms_version_hash,
        })
    }
}

impl From<i32> for Status {
    fn from(value: i32) -> Self {
        num_traits::FromPrimitive::from_i32(value).unwrap_or(Status::Unknown)
    }
}

impl sqlx::Type<Postgres> for Status {
    fn type_info() -> PgTypeInfo {
        <i32 as sqlx::Type<Postgres>>::type_info()
    }
}

impl sqlx::Encode<'_, Postgres> for Status {
    fn encode_by_ref(&self, buf: &mut PgArgumentBuffer) -> Result<IsNull, BoxDynError> {
        let value: i32 = self.to_i32().ok_or(sqlx::Error::Encode(
            "enum variant value out of range for i32".into(),
        ))?;
        <i32 as sqlx::Encode<Postgres>>::encode_by_ref(&value, buf)
    }
}

/// A status this release doesn't know, as a newer release could store, reads as `Unknown`
/// rather than failing the read, so a caller can tell the row is there but unreadable.
impl<'r> sqlx::Decode<'r, Postgres> for Status {
    fn decode(value: PgValueRef<'r>) -> Result<Self, BoxDynError> {
        let value: i32 = sqlx::Decode::<Postgres>::decode(value)?;
        Ok(Self::from(value))
    }
}

impl sqlx::FromRow<'_, PgRow> for Indexer {
    fn from_row(row: &'_ PgRow) -> Result<Self, sqlx::Error> {
        let PgIndexerId(id) = row.try_get("indexer_id")?;
        let PgUrl(url) = row.try_get("indexer_url")?;

        Ok(Self { id, url })
    }
}
