//! Unified SQLite search with Unicode/Turkish case-folding (`contains_folded`).

use rusqlite::params;
use siopechat_protocol::{RpcError, SearchResult, SearchResultKind, SearchScope};

use crate::storage::{fold_search_text, StorageActor};

pub struct SearchService {
    db: StorageActor,
}

impl SearchService {
    pub fn new(db: StorageActor) -> Self {
        Self { db }
    }

    pub async fn query(
        &self,
        raw_query: &str,
        scope: SearchScope,
        account_key: Option<&str>,
        limit: usize,
    ) -> Result<Vec<SearchResult>, RpcError> {
        let needle = fold_search_text(raw_query.trim());
        if needle.is_empty() {
            return Ok(Vec::new());
        }
        let max_hits = limit.clamp(1, 200);
        let acc = account_key.map(str::to_owned);

        self.db
            .query(move |conn| {
                let mut hits = Vec::new();
                if matches!(scope, SearchScope::All | SearchScope::Chats) {
                    let sql = if acc.is_some() {
                        "SELECT id, title FROM chats WHERE account_key = ?1 AND contains_folded(title, ?2) ORDER BY updated_at DESC LIMIT ?3"
                    } else {
                        "SELECT id, title FROM chats WHERE contains_folded(title, ?1) ORDER BY updated_at DESC LIMIT ?2"
                    };
                    let mut stmt = conn.prepare(sql)?;
                    let rows: Vec<SearchResult> = if let Some(ref a) = acc {
                        stmt.query_map(params![a, needle, max_hits as i64], |r| {
                            Ok(SearchResult {
                                kind: SearchResultKind::Chat,
                                id: r.get(0)?,
                                title: r.get(1)?,
                                snippet: String::new(),
                                chat_id: Some(r.get(0)?),
                                message_id: None,
                                ordinal: None,
                                url: None,
                                local_path: None,
                            })
                        })?
                        .collect::<rusqlite::Result<_>>()?
                    } else {
                        stmt.query_map(params![needle, max_hits as i64], |r| {
                            Ok(SearchResult {
                                kind: SearchResultKind::Chat,
                                id: r.get(0)?,
                                title: r.get(1)?,
                                snippet: String::new(),
                                chat_id: Some(r.get(0)?),
                                message_id: None,
                                ordinal: None,
                                url: None,
                                local_path: None,
                            })
                        })?
                        .collect::<rusqlite::Result<_>>()?
                    };
                    hits.extend(rows);
                }

                if hits.len() < max_hits && matches!(scope, SearchScope::All | SearchScope::Projects) {
                    let rem = (max_hits - hits.len()) as i64;
                    let mut stmt = conn.prepare(
                        "SELECT id, name, instructions FROM projects
                         WHERE (contains_folded(name, ?1) OR contains_folded(instructions, ?1))
                           AND (?2 IS NULL OR account_key = ?2)
                         ORDER BY updated_at DESC LIMIT ?3",
                    )?;
                    let rows = stmt
                        .query_map(params![needle, acc, rem], |r| {
                            let instr: String = r.get(2)?;
                            Ok(SearchResult {
                                kind: SearchResultKind::Project,
                                id: r.get(0)?,
                                title: r.get(1)?,
                                snippet: make_snippet(&instr, 140),
                                chat_id: None,
                                message_id: None,
                                ordinal: None,
                                url: None,
                                local_path: None,
                            })
                        })?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    hits.extend(rows);
                }

                if hits.len() < max_hits && matches!(scope, SearchScope::All | SearchScope::Messages) {
                    let rem = (max_hits - hits.len()) as i64;
                    let mut stmt = conn.prepare(
                        "SELECT m.id, m.chat_id, m.ordinal, m.text, c.title
                         FROM messages m JOIN chats c ON c.id = m.chat_id
                         WHERE contains_folded(m.text, ?1)
                           AND (?2 IS NULL OR c.account_key = ?2)
                         ORDER BY m.created_at DESC LIMIT ?3",
                    )?;
                    let rows = stmt
                        .query_map(params![needle, acc, rem], |r| {
                            let text: String = r.get(3)?;
                            Ok(SearchResult {
                                kind: SearchResultKind::Message,
                                id: r.get(0)?,
                                title: r.get(4)?,
                                snippet: make_snippet(&text, 160),
                                chat_id: Some(r.get(1)?),
                                message_id: Some(r.get(0)?),
                                ordinal: Some(r.get(2)?),
                                url: None,
                                local_path: None,
                            })
                        })?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    hits.extend(rows);
                }

                hits.truncate(max_hits);
                Ok(hits)
            })
            .await
    }
}

fn make_snippet(text: &str, max_chars: usize) -> String {
    let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if flat.chars().count() <= max_chars {
        flat
    } else {
        let mut s: String = flat.chars().take(max_chars.saturating_sub(1)).collect();
        s.push('…');
        s
    }
}
