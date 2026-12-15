// Each child initializes its own clocks and entropy source after isolation.
(() => {
  const { core } = Deno;
  core.loadExtScript("ext:deno_web/15_performance.js").setTimeOrigin();
  globalThis.crypto = {
    getRandomValues(bytes) {
      if (!core.ops.op_entropy(bytes)) throw new Error("entropy unavailable");
      return bytes;
    },
  };
  if (typeof queueMicrotask !== "function") globalThis.queueMicrotask = core.queueMicrotask;
})();
