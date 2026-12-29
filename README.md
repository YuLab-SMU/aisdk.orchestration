# aisdk.orchestration

Multi-agent orchestration for the
[aisdk](https://github.com/YuLab-SMU/aisdk) toolkit, built on the core
single-agent execution engine.

- **Flow** — delegation with tracing, guardrails, depth limits, and result
  caching (`create_flow()`, `create_orchestration()`).
- **AgentTeam** — Manager-Worker coordination with a synthesized manager agent
  (`create_team()`).
- **Mission** — a global leadership layer: LLM auto-planning, DAG dependencies,
  concurrent scheduling, retries with error-history injection, stall policies,
  and checkpointing (`create_mission()`, `create_step()`,
  `create_mission_orchestrator()`, `create_mission_hooks()`).

Core stays a focused single-agent engine (`generate_text`, agents, tools,
sessions); this package adds the multi-agent coordination layer on top, so you
install it only when you need Flow/Team/Mission.

## Installation

```r
# install.packages("remotes")
remotes::install_github("YuLab-SMU/aisdk")                 # core engine
remotes::install_github("YuLab-SMU/aisdk.orchestration")   # this package
```

## Running a mission

```r
library(aisdk.orchestration)

mission <- create_mission("Combine two results", steps = list(
  create_step("a", "First input", function(...) "17", parallel = TRUE),
  create_step("b", "Second input", function(...) "25", parallel = TRUE),
  create_step("sum", "Add", function(task, session, context) {
    as.numeric(session$get_memory("step_a_result")) +
      as.numeric(session$get_memory("step_b_result"))
  }, depends_on = c("a", "b"))
))
mission$run()
stopifnot(mission$status == "succeeded", mission$steps[[3]]$result == "42")
```

The scheduler checks the graph before dispatch. A failed prerequisite
blocks its dependents by default. An explicit `on_max_retries = "skip"`
policy supplies a skip marker as the step result. Only declared inputs are added to agent task messages
(up to 4096 characters per dependency). Local agents still share a session.
Parallel steps must be independent. Only their returned values are committed
by the parent. Use one MCP connection per process. Timeout checks are
cooperative and cannot undo side effects. For functions with non-idempotent
effects set `max_retries = 0`. Restore a trusted checkpoint with `$resume(path)`.
Verify effects before opting into `retry_failed = TRUE`.

## Combining local agents and MCP workers

Start a separate stdio server per client. The
[WestlakeHPC example](inst/examples/westlake-team.R) uses a local Magpie
gateway on port 3425 and matching builds of all three packages. It exposes
three workers through one MCP tool. Only the summary worker has a tool,
a bounded numeric calculation. Check its echoed input for extraction errors.
The review and planning workers can only return text. The gateway forwards
submitted tasks to the configured model provider.

```r
run_review <- function(manager_model) {
  script <- system.file("examples", "westlake-team.R", package = "aisdk.orchestration")
  client <- aisdk.mcp::create_mcp_client(file.path(R.home("bin"), "Rscript"),
    c("--vanilla", script), env = c(R_LIBS = paste(.libPaths(), collapse = .Platform$path.sep)),
    timeout = 75)
  on.exit(client$close())
  review <- aisdk.mcp::mcp_delegate_tool(client, "review", "Review an R function")
  team <- create_team(model = manager_model, manager_tools = list(review))
  team$register_agent("writer", "Propose simple R functions")
  team$run("Ask writer for an empty-safe sequence function, then request a review.",
           required_tools = c("delegate_task", "delegate_to_review"))
}
```

Manager tools must be granted explicitly. Only enable `diagnostics = TRUE` on
a trusted local team or flow that needs R execution and session inspection.
Check `result$task_state$status` before consuming an answer. Failed delegations
and missing required tools block completion. Verify factual correctness
separately. The remote MCP receipt reports remote usage separately from
local runtime accounting.

The [integration benchmark](benchmarks/westlake-mcp.R) sends synthetic
requests through the local gateway to WestlakeHPC. Run it with
`Rscript --vanilla benchmarks/westlake-mcp.R --run`. Add `--legacy` to
exercise a dated initialize handshake. Add `--rewrite` to compare with a
second model turn after lookup. Inspect the CSV even if the command exits
with an error because a model added prose to an exact numeric answer.

## Check outputs before handoff

Use `create_step(..., validate = function(text) ...)` when a worker must
satisfy an independent check. Compare the result with trusted inputs and
read the actual deliverable. Keep the function read-only and return a single
logical TRUE to accept. A failed check blocks downstream work, even with
a skip policy. Validators run in the mission process after workers return.
Keep generated code in an isolated environment.

Reattach validators by step ID before calling `resume()`. Checkpoints store
the requirement without the function. If the evidence has changed and a
check now fails, the mission clears that output and dependent results from
session memory. Review side effects before rerunning any work.

The [Westlake MCP example](inst/examples/westlake-team.R) accepts one JSON
array of numbers for its summary worker. It compares the echoed inputs
with the task and recomputes every statistic before releasing the text.
The planning and review workers provide unchecked advice.
