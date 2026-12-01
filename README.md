# Regional Objects

Architecture and delivery plan for a self-hostable durable object runtime written in Rust. A named object can receive a message, commit a decision, sleep for days, and resume in its home region. The first two applications are an approval object and an agent session. Only the agent that requests shell execution needs a sandbox.

Start with the [architecture decision](docs/architecture.md). The [beta plan](docs/beta.md) defines the first implementation slice, failure drills and release criteria. The [research notes](docs/research.md) explain where existing platforms already cover the product hypothesis.

Status is design. Performance figures in the plan are proposed qualification targets. No runtime or measurements ship in this revision.
