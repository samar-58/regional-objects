//! One conditional session list per agent, plus immutable temporary parts.
//! Each session uses a fresh nonce so lifecycle expiry cannot affect a new upload.
use super::*;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Pending {
    spec: Upload,
    nonce: String,
    expires: u64,
    parts: BTreeMap<usize, String>,
}
type Sessions = BTreeMap<String, Pending>;

impl Session {
    fn sessions(&self) -> Result<(Sessions, PutMode, u64)> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(io)?
            .as_secs();
        let key = format!("sessions/{}", &self.scope);
        let Some((bytes, version)) = self.backend.0.read(&key, 128 * 1024, None)? else {
            return Ok((Sessions::new(), PutMode::Create, now));
        };
        let mut sessions: Sessions = serde_json::from_slice(&bytes).map_err(io)?;
        sessions.retain(|_, s| s.expires > now);
        for s in sessions.values() {
            if s.spec.size > MAX_FILE
                || s.nonce.len() != 32
                || !s.nonce.bytes().all(|c| c.is_ascii_hexdigit())
            {
                return Err("EIO");
            }
        }
        Ok((sessions, PutMode::Update(version), now))
    }

    fn update(&self, mut f: impl FnMut(&mut Sessions, u64) -> Result<bool>) -> Result<()> {
        for _ in 0..RETRIES {
            let (mut sessions, mode, now) = self.sessions()?;
            if !f(&mut sessions, now)? {
                return Ok(());
            }
            let key = format!("sessions/{}", &self.scope);
            if self
                .backend
                .0
                .put(&key, serde_json::to_vec(&sessions).map_err(io)?, mode)?
            {
                return Ok(());
            }
        }
        Err("EIO")
    }

    pub(crate) fn begin(&self, id: &str, spec: &Upload) -> Result<()> {
        if id.is_empty()
            || id.len() > 64
            || !id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"_-".contains(&c))
        {
            return Err("EINVAL");
        }
        self.update(|sessions, now| {
            if let Some(old) = sessions.get(id) {
                return if old.spec == *spec {
                    Ok(false)
                } else {
                    Err("ECONFLICT")
                };
            }
            if sessions.len() >= 8 {
                return Err("ENOSPC");
            }
            sessions.insert(
                id.into(),
                Pending {
                    spec: spec.clone(),
                    nonce: format!("{:032x}", rand::random::<u128>()),
                    expires: now + 3600,
                    parts: BTreeMap::new(),
                },
            );
            Ok(true)
        })
    }

    fn part_path(&self, session: &Pending, digest: &str) -> Result<String> {
        hash(digest)?;
        Ok(format!(
            "temporary/{}/{}/{}",
            self.scope, session.nonce, digest
        ))
    }

    pub(crate) fn part(&self, id: &str, offset: usize, data: &[u8]) -> Result<()> {
        let mut staged = None;
        self.update(|sessions, _| {
            let s = sessions.get_mut(id).ok_or("ENOENT")?;
            if !offset.is_multiple_of(CHUNK)
                || offset >= s.spec.size
                || data.len() != (s.spec.size - offset).min(CHUNK)
            {
                return Err("EINVAL");
            }
            let digest = format!("{:x}", Sha256::digest(data));
            if let Some(old) = s.parts.get(&offset) {
                return if *old == digest {
                    Ok(false)
                } else {
                    Err("ECONFLICT")
                };
            }
            if let Some(nonce) = &staged {
                if &s.nonce != nonce {
                    return Err("ECONFLICT");
                }
            } else {
                self.backend
                    .0
                    .immutable(&self.part_path(s, &digest)?, data.to_vec())?;
                staged = Some(s.nonce.clone());
            }
            s.parts.insert(offset, digest);
            Ok(true)
        })
    }
    pub(crate) fn parts(&self, id: &str) -> Result<Vec<i64>> {
        let (sessions, _, _) = self.sessions()?;
        let s = sessions.get(id).ok_or("ENOENT")?;
        Ok(s.parts.keys().map(|&offset| offset as i64).collect())
    }
    pub(crate) fn assemble(&self, id: &str) -> Result<(Upload, Vec<u8>)> {
        let (mut sessions, _, _) = self.sessions()?;
        let s = sessions.remove(id).ok_or("ENOENT")?;
        let mut bytes = Vec::with_capacity(s.spec.size);
        for offset in (0..s.spec.size).step_by(CHUNK) {
            let digest = s.parts.get(&offset).ok_or("incomplete_upload")?;
            let (part, _) = self
                .backend
                .0
                .read(&self.part_path(&s, digest)?, CHUNK, None)?
                .ok_or("EIO")?;
            if part.len() != (s.spec.size - offset).min(CHUNK)
                || format!("{:x}", Sha256::digest(&part)) != *digest
            {
                return Err("EIO");
            }
            bytes.extend(part);
        }
        if format!("{:x}", Sha256::digest(&bytes)) != s.spec.sha256 {
            return Err("checksum_mismatch");
        }
        Ok((s.spec, bytes))
    }
    pub(crate) fn discard(&self, id: &str) -> Result<()> {
        self.update(|sessions, _| Ok(sessions.remove(id).is_some()))
    }
}
