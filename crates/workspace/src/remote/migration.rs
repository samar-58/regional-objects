//! Offline, idempotent migration. Process physical scopes before their fork
//! references and verify remote packs independently of the process cache.
use super::*;
use rusqlite::{Connection, OpenFlags};
use std::path::Path;

fn verify(id: &str, data: &[u8]) -> Result<()> {
    if data.len() > MAX_FILE
        || (store::digest(Kind::File, data) != id && store::digest(Kind::Dir, data) != id)
    {
        return Err("corrupt workspace artifact");
    }
    Ok(())
}

impl Remote {
    pub(crate) fn migrate(&self, source: &Path, name: &str) -> Result<Stats> {
        let layer = format!("layer/{name}");
        tenant(&layer)?;
        let prefix = format!("agent/{name}/");
        let db =
            Connection::open_with_flags(source, OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(io)?;
        db.execute_batch("PRAGMA trusted_schema=OFF; BEGIN")
            .map_err(io)?;
        // Whole-blob stores predating the workspace API have neither table.
        // Supply empty temporary tables on this connection only. Never upgrade the source.
        const LEGACY: &str = "SELECT count(*)=0 FROM sqlite_schema
            WHERE name IN ('workspace_links','workspace_uploads','workspace_parts')";
        let legacy: bool = db.query_row(LEGACY, [], |r| r.get(0)).map_err(io)?;
        if legacy {
            db.execute_batch(
                "CREATE TEMP TABLE workspace_links(scope,digest,owner);
                              CREATE TEMP TABLE workspace_uploads(scope,expires);",
            )
            .map_err(io)?;
        }
        const ACTIVE: &str = "SELECT EXISTS(SELECT 1 FROM workspace_uploads
            WHERE instr(scope,?1)=1 AND expires>unixepoch())";
        let active: bool = db
            .query_row(ACTIVE, [&prefix], |row| row.get(0))
            .map_err(io)?;
        if active {
            return Err("complete or discard active uploads before migration");
        }
        let mut stmt = db
            .prepare(
                "SELECT DISTINCT scope FROM workspace_artifacts
            WHERE instr(scope,?1)=1 OR scope=?2 UNION SELECT DISTINCT scope FROM workspace_links
            WHERE instr(scope,?1)=1 ORDER BY scope",
            )
            .map_err(io)?;
        let scopes = stmt
            .query_map([&prefix, &layer], |r| r.get::<_, String>(0))
            .map_err(io)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(io)?;
        if scopes.is_empty() {
            return Err("no artifacts for this tenant");
        }
        let mut stats = Stats::default();
        for scope in &scopes {
            let session = Session::new(self.clone(), scope)?;
            let mut physical = db
                .prepare(
                    "SELECT digest, CASE WHEN length(body)<=?2 THEN body END
                FROM workspace_artifacts WHERE scope=?1 ORDER BY digest",
                )
                .map_err(io)?;
            let mut rows = physical
                .query(rusqlite::params![scope, MAX_FILE as i64])
                .map_err(io)?;
            session.stage(|| {
                while let Some(row) = rows.next().map_err(io)? {
                    let id: String = row.get(0).map_err(io)?;
                    let data: Vec<u8> = row.get(1).map_err(io)?;
                    verify(&id, &data)?;
                    session.put(&id, &data, &mut stats)?;
                }
                Ok(())
            })?;
        }
        for scope in &scopes {
            let mut links = db
                .prepare(
                    "SELECT owner,digest FROM workspace_links WHERE scope=?1 ORDER BY owner,digest",
                )
                .map_err(io)?;
            let mut rows = links.query([scope]).map_err(io)?;
            let mut delta = Catalog::default();
            let mut last = String::new();
            let mut index = Catalog::default();
            while let Some(row) = rows.next().map_err(io)? {
                let owner: String = row.get(0).map_err(io)?;
                if tenant(&owner)? != name {
                    return Err("invalid fork owner");
                }
                if owner != last {
                    index = self.catalog(&owner)?.0;
                    last = owner;
                }
                let key = hash(&row.get::<_, String>(1).map_err(io)?)?;
                delta.add(key, *index.rows.get(&key).ok_or("missing fork artifact")?)?;
            }
            self.extend(scope, &delta)?;
            self.verify_scope(scope, &db, &mut stats)?;
        }
        Ok(stats)
    }

    fn verify_scope(&self, scope: &str, db: &Connection, stats: &mut Stats) -> Result<()> {
        let (catalog, _) = self.catalog(scope)?;
        let mut by_pack: BTreeMap<Hash, Vec<(Hash, Location)>> = BTreeMap::new();
        let mut stmt = db
            .prepare(
                "SELECT digest FROM workspace_artifacts WHERE scope=?1
            UNION SELECT digest FROM workspace_links WHERE scope=?1",
            )
            .map_err(io)?;
        let mut rows = stmt.query([scope]).map_err(io)?;
        while let Some(row) = rows.next().map_err(io)? {
            let id = hash(&row.get::<_, String>(0).map_err(io)?)?;
            let loc = *catalog.rows.get(&id).ok_or("incomplete S3 index")?;
            by_pack.entry(loc.pack).or_default().push((id, loc));
        }
        for (pack, items) in by_pack {
            let key = format!("packs/{}/{}", tenant(scope)?, hex(&pack));
            let (data, _) = self
                .0
                .read(&key, MAX_FILE, None)?
                .ok_or("missing S3 pack")?;
            let actual: Hash = Sha256::digest(&data).into();
            if actual != pack {
                return Err("corrupt S3 pack");
            }
            for (id, loc) in items {
                let start = loc.offset as usize;
                let slice = data
                    .get(start..start + loc.size as usize)
                    .ok_or("invalid pack range")?;
                verify(&hex(&id), slice)?;
                stats.bytes_read += slice.len();
                stats.blobs_read += 1;
            }
        }
        Ok(())
    }
}
