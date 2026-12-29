# Source packages must be installed together. No real project data or keys.
# --serve exposes the three read-only workers to a stdio MCP host.
# --run [--legacy] [--rewrite] exercises delegation and prints CSV to stdout.
# --rewrite includes a second model turn. Exact-match failures remain failures.
args <- commandArgs(trailingOnly = TRUE)
if (!any(args %in% c("--serve", "--run"))) stop("Specify --run or --serve")
rewrite <- "--rewrite" %in% args
ids <- c(qwen = "Qwen3.8-27B", glm = "glm-5.3-flash", ds = "deepseek-v4.1-flash")
provider <- aisdk::create_custom_provider("magpie", "http://127.0.0.1:3425/v1",
                                          supports_native_tools = TRUE)
model <- function(key) provider$language_model(paste0("westlakehpc/", ids[[key]]))

serve <- function() {
  lookup <- aisdk::tool("lookup", "Get the verified value for a sample key.",
    aisdk::z_object(key = aisdk::z_string("Sample key")),
    function(key) if (identical(tolower(trimws(key)), "iris")) "7519" else "no record",
    meta = list(delegatable = TRUE, validate_arguments = TRUE))
  workers <- lapply(names(ids), function(key) {
    aisdk::create_agent(key, "Look up verified sample values",
      model = model(key), tools = list(lookup),
      system_prompt = paste("Always use lookup once. Return only the verified numeric",
                            "value for the key in the task."))
  })
  names(workers) <- names(ids)
  allowed <- lapply(workers, function(a) "lookup")
  server <- aisdk.mcp::mcp_team_server(workers, allowed,
                                       max_turns = 3L, max_tool_calls = 1L,
                                       direct_tools = if (rewrite) list() else allowed)
  server$listen()
}

exercise <- function() {
  file_arg <- grep("^--file=", commandArgs(FALSE), value = TRUE)[[1L]]
  script <- normalizePath(sub("^--file=", "", file_arg))
  protocol <- if ("--legacy" %in% args) "2025-06-18" else "auto"
  client <- aisdk.mcp::create_mcp_client(
    file.path(R.home("bin"), "Rscript"),
    c("--vanilla", script, "--serve", if (rewrite) "--rewrite"),
    env = c(R_LIBS = paste(.libPaths(), collapse = .Platform$path.sep)),
    protocol_version = protocol, timeout = 75)
  on.exit(client$close())
  tools <- client$list_tools()
  stopifnot(length(tools) == 1L, identical(tools[[1L]]$name, "delegate_task"),
            setequal(names(tools[[1L]]$inputSchema$properties), c("agent", "task", "request_id")))
  rows <- list()
  record <- function(key, scenario, elapsed, ok, calls = NA, tokens = NA) {
    data.frame(protocol = client$protocol_version, model = ids[[key]], scenario,
               seconds = round(as.numeric(elapsed), 3L), ok, calls, tokens)
  }
  for (key in names(ids)) {
    job <- list(agent = key, task = "Find the value for key iris", request_id = paste0("lookup_", key))
    t <- system.time(res <- client$call_tool("delegate_task", job))
    data <- res$structuredContent
    ok <- identical(trimws(data$text), "7519") && identical(data$status, "completed") &&
      data$tool_calls == 1 && (rewrite || data$model_calls == 1)
    rows[[length(rows) + 1L]] <- record(key, "lookup", t["elapsed"], ok,
                                         data$model_calls, data$total_tokens)
    t <- system.time(replay <- client$call_tool("delegate_task", job))
    rows[[length(rows) + 1L]] <- record(key, "repeat", t["elapsed"],
                                         identical(data, replay$structuredContent), 0, 0)
    job$task <- "different task"
    conflict <- client$call_tool("delegate_task", job, error_on_failure = FALSE)
    forbidden <- client$call_tool("delegate_task", c(job, list(model = "other")), error_on_failure = FALSE)
    stopifnot(isTRUE(conflict$isError), isTRUE(forbidden$isError))
  }
  # Remote work has its own receipt. This row counts the local manager and
  # the local arithmetic worker only, excluding usage on the other process.
  for (key in names(ids)) {
    remote <- aisdk.mcp::mcp_delegate_tool(client, "ds",
      "Look up one sample by key, returns the verified value")
    team <- aisdk.orchestration::create_team(model = model(key), manager_tools = list(remote))
    team$register_agent("arith", "Add integers", model = model("qwen"),
      system_prompt = "Return just the sum of the integers supplied to you as digits.")
    prompt <- paste0("First call delegate_to_ds to look up the value for key iris, ",
                     "using request_id mixed_", key, ". Then use delegate_task to have ",
                     "arith add 23 to that verified value. Return only the final sum as digits.")
    t <- system.time(res <- team$run(prompt, required_tools = c("delegate_to_ds", "delegate_task")))
    ok <- identical(res$task_state$status, "completed") && identical(trimws(res$text), "7542")
    rows[[length(rows) + 1L]] <- record(key, "mixed_team_local", t["elapsed"], ok,
                                         res$usage_coverage$model_calls, res$usage$total_tokens)
  }
  worker <- function(key) aisdk::create_agent(key, "Arithmetic", model = model(key),
    system_prompt = "Calculate the exact requested integer. Return only digits.")
  step <- aisdk.orchestration::create_step
  mission <- aisdk.orchestration::create_mission("Combine two independent results",
    model = model("glm"), steps = list(
      step("join", "Sum both dependency values", worker("glm"), depends_on = c("a", "b")),
      step("a", "Compute 16 plus 1", worker("qwen"), parallel = TRUE),
      step("b", "Compute 5 times 5", worker("ds"), parallel = TRUE)
    ))
  t <- system.time(mission$run())
  ok <- identical(mission$status, "succeeded") && identical(trimws(mission$steps[[1]]$result), "42")
  rows[[length(rows) + 1L]] <- record("glm", "parallel_join", t["elapsed"], ok)
  report <- do.call(rbind, rows)
  utils::write.csv(report, row.names = FALSE)
  if (!all(report$ok)) stop("One or more scenarios failed")
}

if ("--serve" %in% args) serve() else exercise()
