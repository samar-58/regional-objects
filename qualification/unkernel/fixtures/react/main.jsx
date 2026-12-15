import { flushSync } from "react-dom";
import { createRoot } from "react-dom/client";
import { App, TASKS } from "./app.jsx";

// Commit synchronously so the page is complete before the load event.
const root = createRoot(document.getElementById("root"));
flushSync(() => root.render(<App />));
const rendered = document.querySelectorAll("[data-task]").length;
if (rendered !== TASKS.length) console.error(`rendered ${rendered} of ${TASKS.length} tasks`);
