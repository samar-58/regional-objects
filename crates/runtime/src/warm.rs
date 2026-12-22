//! Resident memory held by warm in-memory object databases.
//!
//! A count limit alone cannot bound the cache: one object may be a page or
//! several MiB. Each open database carries a charge against its worker's
//! total and returns it when dropped, on whichever path drops it.

use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use rusqlite::Connection;

/// Image bytes resident across one worker's warm databases.
#[derive(Clone, Default)]
pub(crate) struct Resident(Arc<AtomicUsize>);

impl Resident {
    pub(crate) fn bytes(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }

    pub(crate) fn hold(&self, conn: Connection, bytes: usize) -> Warm {
        self.0.fetch_add(bytes, Ordering::Relaxed);
        Warm {
            conn,
            bytes,
            total: self.clone(),
        }
    }
}

/// An open in-memory database and the image bytes charged for it.
pub(crate) struct Warm {
    conn: Connection,
    bytes: usize,
    total: Resident,
}

impl Warm {
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    /// Record the image size after a turn grew or shrank it.
    pub(crate) fn resize(&mut self, bytes: usize) {
        self.total.0.fetch_add(bytes, Ordering::Relaxed);
        self.total.0.fetch_sub(self.bytes, Ordering::Relaxed);
        self.bytes = bytes;
    }
}

impl Drop for Warm {
    fn drop(&mut self) {
        self.total.0.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

impl Deref for Warm {
    type Target = Connection;
    fn deref(&self) -> &Connection {
        &self.conn
    }
}

impl DerefMut for Warm {
    fn deref_mut(&mut self) -> &mut Connection {
        &mut self.conn
    }
}
