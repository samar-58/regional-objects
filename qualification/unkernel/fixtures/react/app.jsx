import { TraceMap, originalPositionFor } from "@jridgewell/trace-mapping";
import resolve from "@jridgewell/resolve-uri";

export function App() {
  const map = new TraceMap({ version: 3, names: [], sources: ["app.jsx"], mappings: "AAAA" });
  const { source } = originalPositionFor(map, { line: 1, column: 0 });
  return <a href={resolve(source, "https://example.org/src/")}>View source</a>;
}
