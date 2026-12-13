//! Trusted handler type registry.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::error::{Error, Result};
pub(crate) use regional_handler::Handler;
use regional_handler::{ApplyFn, FnHandler, InspectFn};

/// Maps the `<type>` segment of a key to its handler.
#[derive(Clone, Default)]
pub struct Registry {
    types: BTreeMap<String, Arc<dyn Handler>>,
}

impl Registry {
    /// No types registered.
    pub fn empty() -> Self {
        Self::default()
    }

    /// Register or replace a type. Names follow key segment rules.
    pub fn register(&mut self, type_name: &str, handler: impl Handler) -> Result<&mut Self> {
        crate::key::ObjectKey::parse(&format!("{type_name}/t/n"))?;
        self.types.insert(type_name.to_owned(), Arc::new(handler));
        Ok(self)
    }

    pub fn register_fns(
        &mut self,
        type_name: &str,
        apply: ApplyFn,
        inspect: InspectFn,
    ) -> Result<&mut Self> {
        self.register(type_name, FnHandler::new(apply, inspect))
    }

    pub fn get(&self, type_name: &str) -> Option<&Arc<dyn Handler>> {
        self.types.get(type_name)
    }

    pub fn types(&self) -> impl Iterator<Item = &str> {
        self.types.keys().map(String::as_str)
    }
}

pub(crate) fn unknown_type(kind: &str) -> Error {
    Error::UnknownType(kind.to_owned())
}
