(() => {
  const { core } = Deno;
  function web(module, ...names) {
    const api = core.loadExtScript("ext:deno_web/" + module + ".js");
    for (const name of names) globalThis[name] = api[name];
  }
  web("01_dom_exception", "DOMException");
  web("02_event", "Event", "EventTarget");
  web("02_timers", "setTimeout", "clearTimeout", "setInterval", "clearInterval");
  globalThis.setImmediate = core.loadExtScript("ext:deno_web/02_timers.js").defer;
  web("03_abort_signal", "AbortSignal", "AbortController");
  web("06_streams", "ReadableStream", "WritableStream", "TransformStream");
  web("08_text_encoding", "TextDecoder", "TextEncoder");
  web("15_performance", "performance");
  core.loadExtScript("ext:deno_web/15_performance.js").setTimeOrigin();
  web("00_url", "URL", "URLSearchParams");
  web("05_base64", "atob", "btoa");
  globalThis.crypto = {
    getRandomValues(bytes) {
      if (!core.ops.op_entropy(bytes)) throw new Error("entropy unavailable");
      return bytes;
    },
  };
  if (typeof queueMicrotask !== "function") globalThis.queueMicrotask = core.queueMicrotask;
})();
