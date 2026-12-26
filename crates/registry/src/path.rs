//! The only paths a sandbox may request. Rebuilding each one from checked parts
//! means nothing else reaches the registry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Metadata,
    Archive,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Request {
    pub kind: Kind,
    pub path: String,
}

/// npm names are URL-safe. Old packages may contain capitals. The registry's
/// own services live below `/-/`, so a name never starts with a hyphen here.
fn part(text: &str) -> bool {
    !text.is_empty()
        && !text.starts_with(['.', '-'])
        && text
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-~".contains(&b))
}

fn version(text: &str) -> bool {
    part(&text.replace('+', "-"))
}

impl Request {
    /// `/name`, `/name/version` or `/name/-/file.tgz`, each optionally scoped.
    pub fn parse(path: &str) -> Option<Self> {
        if path.len() > 512 {
            return None;
        }
        let path = path
            .strip_prefix('/')?
            .replace("%40", "@")
            .replace("%2f", "/")
            .replace("%2F", "/");
        let mut parts = path.split('/').peekable();
        let first = parts.next()?;
        let (name, short) = match first.strip_prefix('@') {
            Some(scope) if part(scope) => {
                let short = parts.next().filter(|s| part(s))?;
                (format!("{first}/{short}"), short)
            }
            None if part(first) => (first.to_owned(), first),
            _ => return None,
        };
        if name.len() > 214 {
            return None;
        }
        let rest: Vec<_> = parts.collect();
        let (kind, path) = match rest[..] {
            [] => (Kind::Metadata, name.replace('/', "%2f")),
            [tag] if version(tag) => (
                Kind::Metadata,
                format!("{}/{tag}", name.replace('/', "%2f")),
            ),
            // Archives are named after the package they belong to.
            ["-", file]
                if file
                    .strip_suffix(".tgz")
                    .and_then(|s| s.strip_prefix(short)?.strip_prefix('-'))
                    .is_some_and(version) =>
            {
                (Kind::Archive, format!("{name}/-/{file}"))
            }
            _ => return None,
        };
        Some(Self { kind, path })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_package_reads_have_a_path() {
        for (path, kind, sent) in [
            ("/react", Kind::Metadata, "react"),
            ("/react/18.3.1", Kind::Metadata, "react/18.3.1"),
            ("/@types%2fnode", Kind::Metadata, "@types%2fnode"),
            ("/%40types%2Fnode", Kind::Metadata, "@types%2fnode"),
            (
                "/@types/node/latest",
                Kind::Metadata,
                "@types%2fnode/latest",
            ),
            ("/JSONStream", Kind::Metadata, "JSONStream"),
            (
                "/react/-/react-18.3.1.tgz",
                Kind::Archive,
                "react/-/react-18.3.1.tgz",
            ),
            (
                "/@types/node/-/node-22.1.0.tgz",
                Kind::Archive,
                "@types/node/-/node-22.1.0.tgz",
            ),
            (
                "/x/-/x-1.0.0-rc.1+b.2.tgz",
                Kind::Archive,
                "x/-/x-1.0.0-rc.1+b.2.tgz",
            ),
        ] {
            let request = Request::parse(path).unwrap_or_else(|| panic!("{path}"));
            assert_eq!(
                (request.kind, request.path.as_str()),
                (kind, sent),
                "{path}"
            );
        }
        for path in [
            "/",
            "",
            "react",
            "/-/ping",
            "/-/v1/search",
            "/-/npm/v1/security/audits",
            "/-/user/org.couchdb.user:x",
            "/../etc/passwd",
            "/react/../secret",
            "/react/-/other-1.0.0.tgz",
            "/react/-/react-1.0.0.tar",
            "/react/-/react-1/../../x.tgz",
            "/react/-/react-.tgz",
            "/@types",
            "/@/x",
            "/@a/b/-/a-1.0.0.tgz",
            "/a%00b",
            "/a%252fb",
            "/a b",
            "/a?b",
            "/http://example.com",
        ] {
            assert_eq!(Request::parse(path), None, "{path}");
        }
        assert_eq!(Request::parse(&format!("/{}", "a".repeat(215))), None);
    }
}
