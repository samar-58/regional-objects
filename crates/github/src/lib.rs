//! Repository-scoped GitHub tools for the regional worker.

use base64::{engine::general_purpose::STANDARD, Engine};
use reqwest::{
    blocking::Client,
    header::{HeaderMap, HeaderValue, ACCEPT, AUTHORIZATION, USER_AGENT},
    redirect::Policy,
    Method, StatusCode, Url,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{io::Read, time::Duration};

const RESPONSE_LIMIT: usize = 1024 * 1024;
const RESULT_LIMIT: usize = 4096;
const CONTENT_LIMIT: usize = 64 * 1024;

pub struct Github {
    client: Client,
    origin: Url,
    owner: String,
    repo: String,
    base: String,
}

enum RequestError {
    Status(StatusCode),
    Response(&'static str),
}

impl From<RequestError> for String {
    fn from(error: RequestError) -> Self {
        match error {
            RequestError::Status(status) => format!("GitHub returned HTTP {}", status.as_u16()),
            RequestError::Response(message) => message.into(),
        }
    }
}

impl Github {
    pub fn target(&self) -> String {
        format!(
            "{}/{}@{}",
            self.owner.to_ascii_lowercase(),
            self.repo.to_ascii_lowercase(),
            self.base
        )
    }

    #[cfg(feature = "loopback-test")]
    pub fn loopback(addr: std::net::SocketAddr) -> Result<Self, String> {
        if !addr.ip().is_loopback() {
            return Err("fixture requires loopback".into());
        }
        let origin = Url::parse(&format!("http://{addr}")).map_err(|_| "invalid loopback URL")?;
        Self::with_origin("owner", "repo", "fixture-token".into(), "main", origin)
    }

    pub fn new(owner: &str, repo: &str, token: String, base: &str) -> Result<Self, String> {
        let origin = Url::parse("https://api.github.com").expect("fixed GitHub API origin");
        Self::with_origin(owner, repo, token, base, origin)
    }

    // Private seam for loopback tests. Tool calls cannot supply an API origin.
    fn with_origin(
        owner: &str,
        repo: &str,
        token: String,
        base: &str,
        origin: Url,
    ) -> Result<Self, String> {
        if !repo_segment(owner) || !repo_segment(repo) || !valid_base(base) {
            return Err("invalid GitHub repository or base branch".into());
        }
        if token.is_empty() || !token.bytes().all(|byte| byte.is_ascii_graphic()) {
            return Err("invalid GitHub token".into());
        }
        let mut authorization = HeaderValue::from_str(&format!("Bearer {token}"))
            .map_err(|_| "invalid GitHub token")?;
        authorization.set_sensitive(true);
        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, authorization);
        headers.insert(
            ACCEPT,
            HeaderValue::from_static("application/vnd.github+json"),
        );
        headers.insert(USER_AGENT, HeaderValue::from_static("regional-objects"));
        headers.insert(
            "x-github-api-version",
            HeaderValue::from_static("2022-11-28"),
        );
        let client = Client::builder()
            .default_headers(headers)
            .redirect(Policy::none())
            .retry(reqwest::retry::never())
            .no_proxy()
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(10))
            .build()
            .map_err(|_| "could not initialize GitHub HTTP client")?;
        Ok(Self {
            client,
            origin,
            owner: owner.into(),
            repo: repo.into(),
            base: base.into(),
        })
    }

    pub fn execute(
        &self,
        key: &str,
        run_id: &str,
        _call_id: &str,
        tool: &Value,
    ) -> Result<Value, String> {
        let branch = self.branch(key, run_id)?;
        let result = match field(tool, "op", 32)? {
            "github_read_file" => self.read_file(field(tool, "path", 1024)?)?,
            "github_checks" => self.checks(field(tool, "sha", 40)?)?,
            "github_create_branch" => self.create_branch(&branch)?,
            "github_write_file" => self.write_file(
                &branch,
                field(tool, "path", 1024)?,
                field(tool, "content", CONTENT_LIMIT)?,
                field(tool, "message", 1024)?,
            )?,
            "github_open_pr" => self.open_pr(
                &branch,
                field(tool, "title", 256)?,
                field(tool, "body", 16 * 1024)?,
            )?,
            _ => return Err("unknown GitHub tool".into()),
        };
        bounded_result(result)
    }

    pub fn lookup_pr(&self, key: &str, run_id: &str) -> Result<Option<Value>, String> {
        self.find_pr(&self.branch(key, run_id)?)
    }

    fn branch(&self, key: &str, run_id: &str) -> Result<String, String> {
        if key.is_empty() || run_id.is_empty() {
            return Err("GitHub tools require an object key and run ID".into());
        }
        let mut hash = Sha256::new();
        for part in [key, run_id] {
            hash.update((part.len() as u64).to_be_bytes());
            hash.update(part.as_bytes());
        }
        let branch = format!("regional-objects/{:x}", hash.finalize());
        if branch == self.base {
            return Err("GitHub run branch equals the configured base".into());
        }
        Ok(branch)
    }

    fn url(&self, path: &[&str]) -> Url {
        let mut url = self.origin.clone();
        url.path_segments_mut()
            .expect("GitHub API uses hierarchical URLs")
            .clear()
            .extend(["repos", self.owner.as_str(), self.repo.as_str()])
            .extend(path.iter().copied());
        url
    }

    fn request(
        &self,
        method: Method,
        url: Url,
        body: Option<Value>,
    ) -> Result<Value, RequestError> {
        let mut request = self.client.request(method, url);
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = request
            .send()
            .map_err(|_| RequestError::Response("GitHub request failed"))?;
        if !response.status().is_success() {
            return Err(RequestError::Status(response.status()));
        }
        let mut bytes = Vec::new();
        response
            .take((RESPONSE_LIMIT + 1) as u64)
            .read_to_end(&mut bytes)
            .map_err(|_| RequestError::Response("GitHub response was interrupted"))?;
        if bytes.len() > RESPONSE_LIMIT {
            return Err(RequestError::Response("GitHub response exceeds 1 MiB"));
        }
        serde_json::from_slice(&bytes)
            .map_err(|_| RequestError::Response("invalid GitHub JSON response"))
    }

    fn contents_url(&self, path: &str) -> Url {
        let mut url = self.url(&["contents"]);
        url.path_segments_mut().unwrap().extend(path.split('/'));
        url
    }

    fn read_file(&self, path: &str) -> Result<Value, String> {
        valid_path(path, false)?;
        let mut url = self.contents_url(path);
        url.query_pairs_mut().append_pair("ref", &self.base);
        let file = self.request(Method::GET, url, None)?;
        if file["type"] != "file" || file["encoding"] != "base64" {
            return Err("GitHub path did not return a base64 file".into());
        }
        let encoded = field(&file, "content", RESPONSE_LIMIT)?;
        let encoded: Vec<_> = encoded
            .bytes()
            .filter(|byte| !byte.is_ascii_whitespace())
            .collect();
        let bytes = STANDARD
            .decode(encoded)
            .map_err(|_| "invalid GitHub file encoding")?;
        let content = String::from_utf8(bytes).map_err(|_| "GitHub file is not UTF-8")?;
        let sha = response_sha(&file["sha"])?;
        let result = json!({"path": path, "sha": sha, "content": content});
        if result.to_string().len() < RESULT_LIMIT {
            return Ok(result);
        }
        Err("GitHub file exceeds the 4 KiB tool result limit".into())
    }

    fn checks(&self, sha: &str) -> Result<Value, String> {
        validate_sha(sha)?;
        let mut url = self.url(&["commits", sha, "check-runs"]);
        url.query_pairs_mut().append_pair("per_page", "10");
        let result = self.request(Method::GET, url, None)?;
        let total_count = result["total_count"]
            .as_u64()
            .ok_or("invalid GitHub check count")?;
        let checks = result["check_runs"]
            .as_array()
            .ok_or("invalid GitHub check list")?;
        let mut check_runs = Vec::new();
        for check in checks.iter().take(10) {
            check_runs.push(json!({
                "name": short_text(&check["name"], 96),
                "status": short_text(&check["status"], 24),
                "conclusion": short_text(&check["conclusion"], 24),
            }));
        }
        while json!({"total_count": total_count, "check_runs": check_runs})
            .to_string()
            .len()
            >= RESULT_LIMIT
        {
            check_runs.pop();
        }
        Ok(json!({"total_count": total_count, "check_runs": check_runs}))
    }

    fn branch_head(&self, branch: &str) -> Result<Option<Value>, String> {
        let path: Vec<_> = ["git", "ref", "heads"]
            .into_iter()
            .chain(branch.split('/'))
            .collect();
        match self.request(Method::GET, self.url(&path), None) {
            Ok(reference) if reference["ref"] == format!("refs/heads/{branch}") => {
                Ok(Some(reference))
            }
            Ok(_) => Err("unexpected GitHub branch reference".into()),
            Err(RequestError::Status(StatusCode::NOT_FOUND)) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    fn create_branch(&self, branch: &str) -> Result<Value, String> {
        if let Some(reference) = self.branch_head(branch)? {
            return Ok(
                json!({"branch": branch, "sha": response_sha(&reference["object"]["sha"])?}),
            );
        }
        let base = self
            .branch_head(&self.base)?
            .ok_or("GitHub base branch was not found")?;
        let sha = response_sha(&base["object"]["sha"])?;
        let body = json!({"ref": format!("refs/heads/{branch}"), "sha": sha});
        let reference = match self.request(Method::POST, self.url(&["git", "refs"]), Some(body)) {
            Ok(reference) if reference["ref"] == format!("refs/heads/{branch}") => reference,
            Ok(_) => return Err("unexpected GitHub branch reference".into()),
            Err(error) => self
                .branch_head(branch)?
                .ok_or_else(|| String::from(error))?,
        };
        Ok(json!({"branch": branch, "sha": response_sha(&reference["object"]["sha"])?}))
    }

    fn write_file(
        &self,
        branch: &str,
        path: &str,
        content: &str,
        message: &str,
    ) -> Result<Value, String> {
        valid_path(path, true)?;
        if message.trim().is_empty() {
            return Err("GitHub commit message is required".into());
        }
        let url = self.contents_url(path);
        let mut read_url = url.clone();
        read_url.query_pairs_mut().append_pair("ref", branch);
        let mut body =
            json!({"branch": branch, "content": STANDARD.encode(content), "message": message});
        match self.request(Method::GET, read_url, None) {
            Ok(file) if file["type"] == "file" => body["sha"] = json!(response_sha(&file["sha"])?),
            Ok(_) => return Err("GitHub path is not a file".into()),
            Err(RequestError::Status(StatusCode::NOT_FOUND)) => {}
            Err(error) => return Err(error.into()),
        }
        let result = self.request(Method::PUT, url, Some(body))?;
        Ok(json!({"branch": branch, "path": path, "sha": response_sha(&result["commit"]["sha"])?}))
    }

    fn matches_pr(&self, pr: &Value, branch: &str) -> bool {
        let repo = format!("{}/{}", self.owner, self.repo);
        pr["head"]["ref"] == branch
            && pr["base"]["ref"] == self.base
            && [
                &pr["head"]["repo"]["full_name"],
                &pr["base"]["repo"]["full_name"],
            ]
            .iter()
            .all(|name| {
                name.as_str()
                    .is_some_and(|name| name.eq_ignore_ascii_case(&repo))
            })
    }

    fn find_pr(&self, branch: &str) -> Result<Option<Value>, String> {
        for page in ["1", "2", "3", "4"] {
            let mut url = self.url(&["pulls"]);
            url.query_pairs_mut()
                .append_pair("head", &format!("{}:{branch}", self.owner))
                .append_pair("base", &self.base)
                .append_pair("state", "all")
                .append_pair("per_page", "30")
                .append_pair("page", page);
            let list = self.request(Method::GET, url, None)?;
            let pulls = list.as_array().ok_or("invalid GitHub pull request list")?;
            if let Some(pr) = pulls.iter().find(|pr| self.matches_pr(pr, branch)) {
                return self.pr_result(pr, branch).map(Some);
            }
            if pulls.len() < 30 {
                return Ok(None);
            }
        }
        Err("GitHub pull request lookup exceeded the page limit".into())
    }

    fn open_pr(&self, branch: &str, title: &str, body: &str) -> Result<Value, String> {
        if title.trim().is_empty() {
            return Err("GitHub pull request title is required".into());
        }
        if let Some(pr) = self.find_pr(branch)? {
            return Ok(pr);
        }
        let payload = json!({"head": branch, "base": self.base, "title": title, "body": body});
        let failure = match self.request(Method::POST, self.url(&["pulls"]), Some(payload)) {
            Ok(pr) if self.matches_pr(&pr, branch) => match self.pr_result(&pr, branch) {
                Ok(pr) => return Ok(pr),
                Err(error) => error,
            },
            Ok(_) => "unexpected GitHub pull request response".into(),
            Err(RequestError::Status(status))
                if status.is_client_error()
                    && status != StatusCode::UNPROCESSABLE_ENTITY
                    && status != StatusCode::REQUEST_TIMEOUT =>
            {
                return Err(RequestError::Status(status).into());
            }
            Err(error) => error.into(),
        };
        self.find_pr(branch)?.ok_or(failure)
    }

    fn pr_result(&self, pr: &Value, branch: &str) -> Result<Value, String> {
        let number = pr["number"]
            .as_u64()
            .filter(|n| *n > 0)
            .ok_or("invalid GitHub PR number")?;
        let state = match pr["state"].as_str() {
            Some(state @ ("open" | "closed")) => state,
            _ => return Err("invalid GitHub PR state".into()),
        };
        bounded_result(json!({
            "number": number,
            "url": format!("https://github.com/{}/{}/pull/{number}", self.owner, self.repo),
            "state": state,
            "branch": branch,
            "base": self.base,
        }))
    }
}

fn repo_segment(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 100
        && !matches!(value, "." | "..")
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
}

fn valid_base(base: &str) -> bool {
    !base.is_empty()
        && base.len() <= 255
        && base != "@"
        && !base.starts_with('-')
        && !base.ends_with('.')
        && !base.contains("..")
        && !base.contains("@{")
        && !base
            .bytes()
            .any(|byte| byte.is_ascii_control() || b" ~^:?*[\\%".contains(&byte))
        && base
            .split('/')
            .all(|part| !part.is_empty() && !part.starts_with('.') && !part.ends_with(".lock"))
}

fn valid_path(path: &str, write: bool) -> Result<(), String> {
    if path.split('/').any(|part| {
        part.is_empty()
            || matches!(part, "." | "..")
            || part.eq_ignore_ascii_case(".git")
            || part
                .bytes()
                .any(|byte| byte.is_ascii_control() || b"\\%".contains(&byte))
    }) {
        return Err("invalid GitHub file path".into());
    }
    let mut parts = path.split('/');
    if write
        && parts
            .next()
            .is_some_and(|part| part.eq_ignore_ascii_case(".github"))
        && parts
            .next()
            .is_some_and(|part| part.eq_ignore_ascii_case("workflows"))
    {
        return Err("GitHub workflow writes are unavailable".into());
    }
    Ok(())
}

fn field<'a>(value: &'a Value, name: &str, max: usize) -> Result<&'a str, String> {
    value[name]
        .as_str()
        .filter(|text| text.len() <= max)
        .ok_or_else(|| format!("invalid GitHub field: {name}"))
}

fn validate_sha(sha: &str) -> Result<(), String> {
    if sha.len() != 40 || !sha.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err("invalid GitHub commit or blob SHA".into());
    }
    Ok(())
}

fn response_sha(value: &Value) -> Result<&str, String> {
    let sha = value.as_str().ok_or("missing GitHub SHA")?;
    validate_sha(sha)?;
    Ok(sha)
}

fn short_text(value: &Value, max: usize) -> Option<String> {
    value.as_str().map(|text| text.chars().take(max).collect())
}

fn bounded_result(result: Value) -> Result<Value, String> {
    if result.to_string().len() < RESULT_LIMIT {
        Ok(result)
    } else {
        Err("GitHub tool result exceeds the 4 KiB limit".into())
    }
}

#[cfg(test)]
mod tests;
