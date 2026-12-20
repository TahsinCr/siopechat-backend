//! Reusable `@tag` key-value macro store backed by SQLite.

use rusqlite::params;
use siopechat_protocol::{ErrorCode, RpcError, TagRecord};

use crate::concurrency::now_unix;
use crate::storage::StorageActor;

pub struct TagsService {
    db: StorageActor,
}

impl TagsService {
    pub fn new(db: StorageActor) -> Self {
        Self { db }
    }

    pub fn validate_name(name: &str) -> Result<String, RpcError> {
        let trimmed = name.trim().trim_start_matches('@');
        if trimmed.is_empty()
            || !trimmed
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
        {
            return Err(RpcError::new(
                ErrorCode::ValidationError,
                format!("Invalid tag name: '{name}'"),
            ));
        }
        Ok(trimmed.to_ascii_lowercase())
    }

    pub async fn list(&self) -> Result<Vec<TagRecord>, RpcError> {
        self.db
            .query(|conn| {
                let mut stmt =
                    conn.prepare("SELECT name, value, updated_at FROM tags ORDER BY name ASC")?;
                let rows = stmt
                    .query_map([], |r| {
                        Ok(TagRecord {
                            name: r.get(0)?,
                            value: r.get(1)?,
                            updated_at: r.get(2)?,
                        })
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            })
            .await
    }

    pub async fn get(&self, name: &str) -> Result<Option<TagRecord>, RpcError> {
        let key = Self::validate_name(name)?;
        self.db
            .query(move |conn| {
                let res = conn.query_row(
                    "SELECT name, value, updated_at FROM tags WHERE name = ?1",
                    params![key],
                    |r| {
                        Ok(TagRecord {
                            name: r.get(0)?,
                            value: r.get(1)?,
                            updated_at: r.get(2)?,
                        })
                    },
                );
                match res {
                    Ok(v) => Ok(Some(v)),
                    Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
                    Err(e) => Err(e),
                }
            })
            .await
    }

    pub async fn set(&self, name: &str, value: &str) -> Result<TagRecord, RpcError> {
        let key = Self::validate_name(name)?;
        let val = value.to_owned();
        let ts = now_unix();
        let rec = TagRecord {
            name: key.clone(),
            value: val.clone(),
            updated_at: ts,
        };
        self.db
            .query(move |conn| {
                conn.execute(
                    "INSERT INTO tags(name, value, updated_at) VALUES(?1, ?2, ?3)
                     ON CONFLICT(name) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
                    params![key, val, ts],
                )?;
                Ok(())
            })
            .await?;
        Ok(rec)
    }

    pub async fn delete(&self, name: &str) -> Result<bool, RpcError> {
        let key = Self::validate_name(name)?;
        let affected = self
            .db
            .query(move |conn| conn.execute("DELETE FROM tags WHERE name = ?1", params![key]))
            .await?;
        Ok(affected > 0)
    }
}
