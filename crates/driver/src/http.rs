//! OpenAI-compatible chat completion endpoint with JSON response mode.
use super::*;
use reqwest::{Client, Url};

pub struct ChatModel {
    endpoint: Url,
    token: String,
    model: String,
    max_tokens: u32,
    client: Client,
    sandbox_tools: bool,
    github_tools: bool,
}

impl ChatModel {
    pub fn with_sandbox_tools(mut self, enabled: bool) -> Self {
        self.sandbox_tools = enabled;
        self
    }
    pub fn with_github_tools(mut self, enabled: bool) -> Self {
        self.github_tools = enabled;
        self
    }
    pub fn new(endpoint: &str, token: String, model: String, max_tokens: u32) -> Result<Self> {
        let endpoint = Url::parse(endpoint).map_err(|_| "invalid endpoint")?;
        if endpoint.scheme() != "https"
            || endpoint.host_str().is_none()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
            || token.trim().is_empty()
            || model.trim().is_empty()
            || !(1..=4096).contains(&max_tokens)
        {
            return Err(
                "expected a plain HTTPS endpoint, token, model and token cap of 1..=4096".into(),
            );
        }
        let client = Client::builder()
            .no_proxy()
            .pool_max_idle_per_host(0)
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .build()
            .map_err(|_| "HTTP client initialization failed")?;
        Ok(Self {
            endpoint,
            token,
            model,
            max_tokens,
            client,
            sandbox_tools: false,
            github_tools: false,
        })
    }
}
impl Model for ChatModel {
    fn complete(&mut self, transcript: &Value, stop: &mut dyn FnMut() -> bool) -> Result<Reply> {
        let history = serde_json::to_string(transcript).map_err(|_| "invalid transcript")?;
        if history.len() > 65536 {
            return Err("input exceeds 64 KiB".into());
        }
        let mut instruction = String::from(
            "Continue the supplied conversation transcript. Return a JSON object with text (string) and tools (array). \
             Finish with an empty array. Encode each tool as an object with op and named arguments. \
             Supported workspace tools: list_files(), read_file(path), write_file(path,content), \
             edit_file(path,old_text,new_text), delete_file(path). list_files returns sorted full workspace-relative paths in paths. \
             For edit_file, old_text must be a nonempty literal occurring exactly once in the file. \
             new_text replaces that match and may be empty. Each text and the resulting file are limited to 4096 UTF-8 bytes. \
             To pause for a human decision, put request_approval(prompt) last in tools; the transcript then records a tool result with approved true or false.",
        );
        if self.sandbox_tools {
            instruction.push_str(" You may also request exec(command) in the isolated sandbox.")
        }
        if self.github_tools {
            instruction.push_str(" You may also request github_read_file(path), github_checks(sha), github_create_branch(), github_write_file(path,content,message), and github_open_pr(title,body).");
        }
        let body = json!({"model":self.model,"max_tokens":self.max_tokens,"response_format":{"type":"json_object"},"messages":[
            {"role":"system","content":instruction},
            {"role":"user","content":history}]});
        let work = async {
            let mut r = self
                .client
                .post(self.endpoint.clone())
                .bearer_auth(&self.token)
                .json(&body)
                .send()
                .await
                .map_err(|_| "request failed")?
                .error_for_status()
                .map_err(|_| "provider rejected request")?;
            let mut bytes = Vec::new();
            while let Some(chunk) = r.chunk().await.map_err(|_| "response interrupted")? {
                if chunk.len() > 65536 - bytes.len() {
                    return Err("provider response exceeds 64 KiB".into());
                }
                bytes.extend_from_slice(&chunk);
            }
            let v: Value = serde_json::from_slice(&bytes).map_err(|_| "invalid response")?;
            let content = v["choices"][0]["message"]["content"]
                .as_str()
                .ok_or("missing completion")?;
            let out: Value = serde_json::from_str(content).map_err(|_| "invalid reply JSON")?;
            let text = out["text"].as_str().ok_or("missing text")?;
            let tools = out["tools"].as_array().ok_or("missing tools")?;
            if text.len() > 4096 || tools.len() > 8 {
                return Err("reply exceeds agent limits".into());
            }
            Ok(Reply {
                text: text.into(),
                tools: tools.clone(),
            })
        };
        // A synchronous worker thread owns the driver and its cancellation callback.
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|_| "cannot start provider runtime")?;
        let mut work = Box::pin(work);
        loop {
            if stop() {
                return Err("stopped".into());
            }
            if let Ok(result) = rt.block_on(async {
                tokio::time::timeout(Duration::from_millis(100), work.as_mut()).await
            }) {
                return result;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::ChatModel;

    #[test]
    fn rejects_credential_bearing_or_ambiguous_endpoint_configuration() {
        for endpoint in [
            "http://example.test/chat",
            "https://user@example.test/chat",
            "https://user:pass@example.test/chat",
            "https://example.test/chat?tenant=other",
            "https://example.test/chat#fragment",
        ] {
            assert!(ChatModel::new(endpoint, "fixture".into(), "test".into(), 10).is_err());
        }
        let endpoint = "https://example.test/chat";
        assert!(ChatModel::new(endpoint, " ".into(), "test".into(), 10).is_err());
        assert!(ChatModel::new(endpoint, "fixture".into(), " ".into(), 10).is_err());
        assert!(ChatModel::new(endpoint, "fixture".into(), "test".into(), 10).is_ok());
    }
}
