import assert from "node:assert/strict";
import test from "node:test";
import { once } from "node:events";
import { messagesRelay } from "./relay.mjs";

test("live relay replaces guest credentials and streams only bounded Messages calls", async () => {
  const upstream = [];
  const {server, statuses} = messagesRelay("fixture-host-key", "fixture-guest-token", async (url, request) => {
    upstream.push({url, request});
    return new Response("event: message_stop\n\n", {headers:{"content-type":"text/event-stream"}});
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const url = `http://127.0.0.1:${server.address().port}`;
  const post = (path, tokens, key = "fixture-guest-token") => fetch(url + path, {
    method:"POST", headers:{"x-api-key":key, "authorization":"ignored", "anthropic-beta":"fixture"},
    body:JSON.stringify({max_tokens:tokens}),
  });
  try {
    assert.equal((await post("/v1/messages", 1, "wrong")).status, 403);
    assert.equal((await post("/other", 1)).status, 404);
    assert.equal((await post("/v1/messages", 4097)).status, 400);
    assert.equal(upstream.length, 0);
    const response = await post("/v1/messages?beta=true", 2048);
    assert.equal(await response.text(), "event: message_stop\n\n");
    assert.deepEqual(statuses, [200]);
    assert.equal(upstream[0].url, "https://api.anthropic.com/v1/messages?beta=true");
    assert.deepEqual(upstream[0].request.headers, {"content-type":"application/json","anthropic-version":"2023-06-01","x-api-key":"fixture-host-key","anthropic-beta":"fixture"});
    assert.equal(upstream[0].request.redirect,"error");
    for (let i = 1; i < 6; ++i) assert.equal((await post("/v1/messages", 1)).status, 200);
    assert.equal((await post("/v1/messages", 1)).status, 429);
  } finally {
    server.closeAllConnections();
    await new Promise(resolve => server.close(resolve));
  }
});
