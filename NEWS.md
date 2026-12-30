# aisdk.orchestration (development version)

* `MissionStep$review_budget` records review timing and call counts even
  when an isolated answer is withheld. Saved missions retain those
  diagnostics without saving the review policy or granting more calls.
* A mission can require a live delivery review in `isolated`. The parent
  reconfirms evidence before publishing or restoring a result. Interrupted
  steps can run a tool-free report pass with `resume(report_only = TRUE)`.
* On macOS, after `run_async()` launches a background worker, synchronous
  batches and step groups in the calling R process use one core to avoid
  unreaped child processes. Background missions still run concurrently.
* `run_all()` retains failed batch workers under their original mission
  IDs. Unconfirmed steps are blocked. An interrupted dispatch leaves later
  batches queued and records a `batch_failure` event for each lost result.
* `create_step(validate = ...)` can require independent evidence before
  publishing a result. A stale checkpoint now invalidates dependent results
  when a required check fails. Supply the same validators on resume.
* Team and Flow managers now require `diagnostics = TRUE` to grant their
  built-in R execution and inspection tools. Explicit tools remain available.
  Teams honor worker models, support pinned manager tools and check required
  delegation outcomes. Flow records failed delegations and restores its stack.
* Missions validate the full dependency graph, propagate blocked steps and
  consume declared inputs. Parallel retries now use the same hooks as serial
  retries. Timeouts and unconfirmed agent work are not automatically replayed.
* Checkpoints restore completed inputs. Explicitly request `retry_failed = TRUE`
  after checking side effects. Background missions retain serializable
  executors and report process failures through the orchestrator.

# aisdk.orchestration 0.1.0

* First release. Adds a multi-agent orchestration layer for the `aisdk`
  toolkit: Flow (delegation tracing, guardrails, depth limits), AgentTeam
  (Manager-Worker coordination) and the Mission system (planning, DAG
  dependencies, concurrent scheduling, retries and checkpointing).
