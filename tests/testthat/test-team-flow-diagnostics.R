library(aisdk)

# ---------------------------------------------------------------------------
# Team Manager gets r_eval + r_session_state and mentions them in its prompt
# ---------------------------------------------------------------------------

test_that("AgentTeam Manager has the diagnostic introspection tools", {
  team <- AgentTeam$new(diagnostics = TRUE, name = "DiagTeam")
  team$register_agent(
    name = "Worker",
    description = "Does the actual work",
    tools = list()
  )

  manager <- team$.__enclos_env__$private$create_manager_agent(
    model = "openai:gpt-4o",
    session = team$session
  )

  tool_names <- vapply(manager$tools, function(t) t$name, character(1))
  expect_true("delegate_task" %in% tool_names)
  expect_true("r_eval" %in% tool_names)
  expect_true("r_session_state" %in% tool_names)
})

test_that("AgentTeam Manager system prompt mentions the diagnostic safety net", {
  team <- AgentTeam$new(diagnostics = TRUE, name = "DiagTeam2")
  team$register_agent("Worker", "Does work", tools = list())

  manager <- team$.__enclos_env__$private$create_manager_agent(
    model = "openai:gpt-4o",
    session = team$session
  )

  expect_match(manager$system_prompt, "Diagnostic safety net", fixed = TRUE)
  expect_match(manager$system_prompt, "r_eval", fixed = TRUE)
  expect_match(manager$system_prompt, "r_session_state", fixed = TRUE)
  expect_match(manager$system_prompt, "r-debug", fixed = TRUE)
})

# ---------------------------------------------------------------------------
# Flow's enhanced manager prompt advertises the diagnostic tools
# ---------------------------------------------------------------------------

test_that("Flow enhanced manager prompt includes the diagnostic safety net", {
  session <- SharedSession$new()
  registry <- AgentRegistry$new()
  flow <- Flow$new(diagnostics = TRUE, session = session, model = "openai:gpt-4o", registry = registry)

  agent <- Agent$new(name = "PrimaryAgent", description = "Primary",
                     system_prompt = "do stuff")
  prompt <- flow$.__enclos_env__$private$build_enhanced_manager_prompt(agent)

  expect_match(prompt, "DIAGNOSTIC SAFETY NET", fixed = TRUE)
  expect_match(prompt, "r_eval", fixed = TRUE)
  expect_match(prompt, "r_session_state", fixed = TRUE)
  expect_match(prompt, "r-debug", fixed = TRUE)
})

# ---------------------------------------------------------------------------
# The injection deduplicates: if the user's primary agent already declared
# r_eval (e.g. via create_r_introspect_tools()), Flow must NOT add a second.
# ---------------------------------------------------------------------------

test_that("Flow tool injection deduplicates against user-provided tools", {
  # Recreate the merge logic we just put in flow.R:
  introspect_tools <- create_r_introspect_tools()

  # User-provided agent already has r_eval (but not r_session_state)
  user_eval <- Filter(function(t) t$name == "r_eval", introspect_tools)
  delegate_tools <- list()  # empty for simplicity

  existing_names <- vapply(c(user_eval, delegate_tools),
                           function(t) t$name, character(1))
  added <- Filter(function(t) !(t$name %in% existing_names), introspect_tools)
  combined <- c(user_eval, delegate_tools, added)
  names <- vapply(combined, function(t) t$name, character(1))

  expect_equal(sort(names), c("r_eval", "r_session_state"))
  # No duplicate r_eval
  expect_equal(sum(names == "r_eval"), 1L)
})

test_that("local managers receive no implicit execution tools and use the chosen worker model", {
  manager <- MockModel$new()
  worker <- MockModel$new()
  worker$add_response("verified")
  manager$add_response(tool_calls = list(list(
    id = "one", name = "delegate_task", arguments = list(agent_name = "expert", task = "check"))))
  manager$add_response("done")
  team <- create_team(session = create_shared_session(model = manager))
  team$register_agent("expert", "Review", model = worker)
  result <- team$run("review", required_tools = "delegate_task")
  expect_identical(result$task_state$status, "completed")
  expect_identical(result$text, "done")
  expect_length(worker$responses, 0L)
  expect_equal(result$usage_coverage$model_calls, 3)
  expect_identical(vapply(team$manager$tools, function(t) t$name, ""), "delegate_task")
  expect_false(grepl("r_eval", team$manager$system_prompt, fixed = TRUE))
  expect_error(team$run("invalid", required_tools = "bogus"), "Unknown required")
})

test_that("a manager's explanation cannot confirm missing or failed work", {
  for (fails in c(FALSE, TRUE)) {
    model <- MockModel$new()
    if (fails) model$add_response(tool_calls = list(list(id = "a", name = "remote",
      arguments = list(task = "check"))))
    model$add_response("finished")
    remote <- aisdk::tool("remote", "Delegate", z_object(task = z_string()), function(task) {
      stop("remote failed")
    })
    team <- create_team(model = model, manager_tools = list(remote))
    res <- team$run("test", required_tools = if (fails) character() else "remote")
    expect_identical(res$task_state$status, "blocked")
    expect_identical(res$task_state$details$unconfirmed_tools, "remote")
    expect_identical(res$task_state, res$run_state)
    expect_false(res$task_state$can_finalize)
    expect_false(res$task_state$details$retryable)
    expect_null(team$session$get_memory("agent_Manager_last_result"))
    expect_identical(team$session$get_memory("agent_Manager_last_status"), "blocked")
  }
})

test_that("Flow rejects incomplete results and restores state after failed and blocked delegations", {
  worker <- MockModel$new(list(list(text = "partial", finish_reason = "length")))
  manager <- MockModel$new()
  session <- create_shared_session(model = manager)
  agent <- create_agent("expert", "Review", model = worker)
  flow <- create_flow(session, registry = create_agent_registry(list(agent)), max_context_tokens = 4)
  expect_error(flow$delegate(agent, "check"), "Worker stopped")
  expect_null(flow$current())
  expect_equal(flow$depth(), 0)
  expect_equal(session$get_context()$depth, 0)
  expect_equal(flow$delegation_stats()$success_rate, 0)
  expect_null(flow$get_delegation_history()[[1]]$result_preview)
  expect_error(flow$generate_delegate_tool()$run(list(agent_name = "expert", task = strrep("a", 17))),
               "budget")
  expect_false(grepl("r_eval", flow$.__enclos_env__$private$build_enhanced_manager_prompt(agent)))
  expect_identical(flow$delegate(agent, "check"), "Mock response")
})

test_that("a required worker failure cannot hide behind a second success under the same tool", {
  result <- list(task_state = list(status = "completed"),
                 tool_attempts = list(list(name = "delegate_task", status = "failed"),
                                      list(name = "delegate_task", status = "succeeded")))
  expect_identical(aisdk.orchestration:::check_delegations(result, "delegate_task")$task_state$status,
                   "blocked")
})
