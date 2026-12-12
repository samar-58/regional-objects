//! The embedded host can request operations only on this attempt's inodes.
//! Paths are guest absolute names. Neither side passes host paths or blob IDs.
use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::{json, Value};

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Request {
    Stat {
        path: String,
    },
    List {
        path: String,
    },
    Link {
        path: String,
        target: String,
    },
    Readlink {
        path: String,
    },
    Open {
        path: String,
        truncate: bool,
    },
    Create {
        path: String,
        mode: u32,
    },
    Mkdir {
        path: String,
        mode: u32,
    },
    Remove {
        path: String,
        dir: bool,
    },
    Rename {
        from: String,
        to: String,
    },
    Read {
        ino: usize,
        offset: usize,
        length: usize,
    },
    Write {
        ino: usize,
        offset: usize,
        data: String,
    },
    Fstat {
        ino: usize,
    },
    Setattr {
        path: String,
        attr: Attrs,
    },
    Fsetattr {
        ino: usize,
        attr: Attrs,
    },
}
#[derive(Deserialize)]
struct Attrs {
    mode: Option<u32>,
    size: Option<usize>,
}

fn rel(path: &str) -> Result<&str> {
    path.strip_prefix('/').ok_or("EINVAL")
}

impl Tree {
    fn attr(&self, i: usize) -> Result<Value> {
        let n = self.nodes.get(i).ok_or("EBADF")?;
        let e = &n.entry;
        Ok(
            json!({"type":e.kind,"ino":i+1,"mode":e.mode,"uid":1000,"gid":1000,
            "nlink":if e.kind==Kind::Dir{2}else{1},"version":n.version,
            "size":if e.kind==Kind::Dir{4096}else{e.size},
            "mtimeMs":n.version*1000,"atimeMs":0,"ctimeMs":n.version*1000}),
        )
    }

    fn setattr(&mut self, i: usize, attr: Attrs) -> Result<()> {
        if let Some(size) = attr.size {
            self.resize(i, size)?;
        }
        let n = self.nodes.get_mut(i).ok_or("EBADF")?;
        if let Some(mode) = attr.mode {
            n.entry.mode = mode & 0o777;
            n.changed();
        }
        Ok(())
    }

    pub fn request(&mut self, request: &[u8]) -> Result<Value> {
        use Request::*;
        let req: Request = serde_json::from_slice(request).map_err(|_| "EINVAL")?;
        match req {
            Stat { path } => {
                let i = self.lookup(rel(&path)?)?;
                return self.attr(i);
            }
            List { path } => {
                let i = self.lookup(rel(&path)?)?;
                let entries = self.directory(i)?.clone();
                return Ok(Value::Array(entries.into_iter().map(|(name,id)|
                    json!({"name":name,"type":self.nodes[id].entry.kind,"ino":id+1})).collect()));
            }
            Link { path, target } => {
                self.create(rel(&path)?, Entry::link(&target)?)?;
            }
            Readlink { path } => {
                let i = self.lookup(rel(&path)?)?;
                let entry = &self.nodes[i].entry;
                if entry.kind != Kind::Symlink {
                    return Err("EINVAL");
                }
                return Ok(json!(entry.id));
            }
            Open { path, truncate } => {
                let i = self.lookup(rel(&path)?)?;
                if self.nodes[i].entry.kind != Kind::File {
                    return Err("EISDIR");
                }
                if truncate {
                    self.resize(i, 0)?;
                }
                return Ok(json!(i + 1));
            }
            Create { path, mode } => {
                return Ok(json!(
                    self.create(rel(&path)?, Entry::fresh(Kind::File, mode))? + 1
                ))
            }
            Mkdir { path, mode } => {
                self.create(rel(&path)?, Entry::fresh(Kind::Dir, mode))?;
            }
            Remove { path, dir } => self.remove(rel(&path)?, dir)?,
            Rename { from, to } => self.rename(rel(&from)?, rel(&to)?)?,
            Read {
                ino,
                offset,
                length,
            } => {
                let i = ino.checked_sub(1).ok_or("EBADF")?;
                self.load_file(i)?;
                let data = self.nodes[i].data.as_ref().unwrap();
                let start = offset.min(data.len());
                let end = (start + length.min(256 << 10)).min(data.len());
                return Ok(json!(STANDARD.encode(&data[start..end])));
            }
            Write { ino, offset, data } => {
                let bytes = STANDARD.decode(data).map_err(|_| "EINVAL")?;
                self.write(ino.checked_sub(1).ok_or("EBADF")?, offset, &bytes)?;
                return Ok(json!(bytes.len()));
            }
            Fstat { ino } => return self.attr(ino.checked_sub(1).ok_or("EBADF")?),
            Setattr { path, attr } => {
                let i = self.lookup(rel(&path)?)?;
                self.setattr(i, attr)?;
            }
            Fsetattr { ino, attr } => self.setattr(ino.checked_sub(1).ok_or("EBADF")?, attr)?,
        }
        Ok(Value::Null)
    }
}
