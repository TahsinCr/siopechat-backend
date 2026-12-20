//! Unified 5-scope SQLite search with Unicode/Turkish case-folding (`contains_folded`).

use rusqlite::params;
use siopechat_protocol::{
    ArtifactRecord, RpcError, SearchResult, SearchResultKind, SearchScope, SourceRecord,
};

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
        chat_id: Option<&str>,
        limit: usize,
    ) -> Result<Vec<SearchResult>, RpcError> {
        let needle = fold_search_text(raw_query.trim());
        if needle.is_empty() {
            return Ok(Vec::new());
        }
        let max_hits = limit.clamp(1, 200);
        let acc = account_key.map(str::to_owned);
        let cid = chat_id.map(str::to_owned);

        self.db
            .query(move |conn| {
                let mut hits = Vec::new();
                if matches!(scope, SearchScope::All | SearchScope::Chats) {
                    let mut stmt = conn.prepare(
                        "SELECT id, title FROM chats
                         WHERE contains_folded(title, ?1)
                           AND (?2 IS NULL OR account_key = ?2)
                           AND (?3 IS NULL OR id = ?3)
                         ORDER BY updated_at DESC LIMIT ?4",
                    )?;
                    let rows = stmt
                        .query_map(params![needle, acc, cid, max_hits as i64], |r| {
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
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    hits.extend(rows);
                }

                if hits.len() < max_hits
                    && cid.is_none()
                    && matches!(scope, SearchScope::All | SearchScope::Projects)
                {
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

                if hits.len() < max_hits
                    && matches!(scope, SearchScope::All | SearchScope::Messages)
                {
                    let rem = (max_hits - hits.len()) as i64;
                    let mut stmt = conn.prepare(
                        "SELECT m.id, m.chat_id, m.ordinal, m.text, c.title
                         FROM messages m JOIN chats c ON c.id = m.chat_id
                         WHERE contains_folded(m.text, ?1)
                           AND (?2 IS NULL OR c.account_key = ?2)
                           AND (?3 IS NULL OR m.chat_id = ?3)
                         ORDER BY m.created_at DESC LIMIT ?4",
                    )?;
                    let rows = stmt
                        .query_map(params![needle, acc, cid, rem], |r| {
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

                if hits.len() < max_hits
                    && matches!(
                        scope,
                        SearchScope::All | SearchScope::Artifacts | SearchScope::Sources
                    )
                {
                    let mut stmt = conn.prepare(
                        "SELECT m.id, m.chat_id, m.ordinal, m.artifacts_json, m.sources_json
                         FROM messages m JOIN chats c ON c.id = m.chat_id
                         WHERE (?1 IS NULL OR c.account_key = ?1)
                           AND (?2 IS NULL OR m.chat_id = ?2)
                           AND (m.artifacts_json != '[]' OR m.sources_json != '[]')
                         ORDER BY m.created_at DESC",
                    )?;
                    let rows = stmt
                        .query_map(params![acc, cid], |r| {
                            Ok((
                                r.get::<_, String>(0)?,
                                r.get::<_, String>(1)?,
                                r.get::<_, i64>(2)?,
                                r.get::<_, String>(3)?,
                                r.get::<_, String>(4)?,
                            ))
                        })?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    for (mid, m_cid, ord, arts_j, srcs_j) in rows {
                        if hits.len() >= max_hits {
                            break;
                        }
                        if matches!(scope, SearchScope::All | SearchScope::Artifacts) {
                            if let Ok(arts) = serde_json::from_str::<Vec<ArtifactRecord>>(&arts_j) {
                                for a in arts {
                                    let hay =
                                        format!("{} {}", a.name, a.title.as_deref().unwrap_or(""));
                                    if fold_search_text(&hay).contains(&needle) {
                                        hits.push(SearchResult {
                                            kind: SearchResultKind::Artifact,
                                            id: a.id,
                                            title: a.title.unwrap_or(a.name),
                                            snippet: a.mime_type,
                                            chat_id: Some(m_cid.clone()),
                                            message_id: Some(mid.clone()),
                                            ordinal: Some(ord),
                                            url: a.download_url,
                                            local_path: a.local_path,
                                        });
                                        if hits.len() >= max_hits {
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                        if hits.len() < max_hits
                            && matches!(scope, SearchScope::All | SearchScope::Sources)
                        {
                            if let Ok(srcs) = serde_json::from_str::<Vec<SourceRecord>>(&srcs_j) {
                                for s in srcs {
                                    let hay = format!("{} {} {}", s.title, s.url, s.snippet);
                                    if fold_search_text(&hay).contains(&needle) {
                                        hits.push(SearchResult {
                                            kind: SearchResultKind::Source,
                                            id: s.id,
                                            title: if s.title.is_empty() {
                                                s.url.clone()
                                            } else {
                                                s.title
                                            },
                                            snippet: make_snippet(&s.snippet, 160),
                                            chat_id: Some(m_cid.clone()),
                                            message_id: Some(mid.clone()),
                                            ordinal: Some(ord),
                                            url: Some(s.url),
                                            local_path: None,
                                        });
                                        if hits.len() >= max_hits {
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                    }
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
