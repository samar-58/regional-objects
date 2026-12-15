import { TraceMap, originalPositionFor } from "@jridgewell/trace-mapping";
import resolve from "@jridgewell/resolve-uri";
import { useState } from "react";

export const TASKS = [
  { id: "lock", title: "Review lockfile", owner: "Platform", area: "Dependencies", done: true },
  { id: "cache", title: "Import npm archives", owner: "Platform", area: "Dependencies", done: true },
  { id: "tests", title: "Run component tests", owner: "Web", area: "Quality", done: true },
  { id: "bundle", title: "Bundle for browsers", owner: "Web", area: "Build", done: false },
  { id: "mobile", title: "Check mobile layout", owner: "Design", area: "Quality", done: false },
  { id: "notes", title: "Write release notes", owner: "Docs", area: "Release", done: false },
];
export const FILTERS = ["all", "open", "done"];

export function visible(tasks, filter) {
  return filter === "all" ? tasks : tasks.filter((t) => t.done === (filter === "done"));
}

export function summarize(tasks) {
  const areas = {};
  for (const t of tasks) areas[t.area] = (areas[t.area] || 0) + (t.done ? 0 : 1);
  return { total: tasks.length, done: tasks.filter((t) => t.done).length, areas };
}

export function toggle(tasks, id) {
  return tasks.map((t) => (t.id === id ? { ...t, done: !t.done } : t));
}

export function sourceUrl() {
  const map = new TraceMap({ version: 3, names: [], sources: ["app.jsx"], mappings: "AAAA" });
  const { source } = originalPositionFor(map, { line: 1, column: 0 });
  return resolve(source, "https://example.org/src/");
}

export function App({ initial = TASKS, initialFilter = "all" }) {
  const [tasks, setTasks] = useState(initial);
  const [filter, setFilter] = useState(initialFilter);
  const { total, done, areas } = summarize(tasks);
  return (
    <>
      <title>{`Release checklist - ${done} of ${total} done`}</title>
      <header>
        <h1>Release checklist</h1>
        <p>{done} of {total} steps complete</p>
        <progress max={total} value={done} />
      </header>
      <main>
        <section aria-label="Tasks">
          <nav>
            {FILTERS.map((f) => (
              <button key={f} type="button" aria-pressed={f === filter} onClick={() => setFilter(f)}>
                {f[0].toUpperCase() + f.slice(1)}
              </button>
            ))}
          </nav>
          <ul>
            {visible(tasks, filter).map((t) => (
              <li key={t.id} data-task={t.id} className={t.done ? "done" : undefined}>
                <input type="checkbox" aria-label={t.title} checked={t.done}
                       onChange={() => setTasks((current) => toggle(current, t.id))} />
                <div>
                  <strong>{t.title}</strong>
                  <span>{t.owner} - {t.area}</span>
                </div>
              </li>
            ))}
          </ul>
        </section>
        <aside>
          <h2>Open by area</h2>
          <dl>
            {Object.entries(areas).map(([area, open]) => (
              <div key={area} style={{ display: "contents" }}>
                <dt>{area}</dt>
                <dd>{open}</dd>
              </div>
            ))}
          </dl>
          <a href={sourceUrl()}>View source</a>
        </aside>
      </main>
    </>
  );
}
