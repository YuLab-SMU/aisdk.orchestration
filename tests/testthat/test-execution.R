library(aisdk)

make_mission <- function(steps, ...) {
  create_mission("test", steps, model = "test:model", auto_plan = FALSE,
                 stall_policy = list(on_max_retries = "abort"), ...)
}

test_that("graphs fail validation before any side effects", {
  state <- new.env()
  state$n <- 0L
  job <- function(...) { state$n <- state$n + 1L; "ok" }
  a <- create_step("a", "A", job)
  for (bad in list(
    list(create_step("a", "repeat", job)),
    list(create_step("x", "unknown", job, depends_on = "none")),
    list(create_step("x", "x", job, depends_on = "y"), create_step("y", "y", job, depends_on = "x")),
    list(create_step("x", "self", job, depends_on = "x")))) {
    m <- make_mission(c(list(a), bad))
    expect_error(m$run(), "Duplicate|cycle|Unknown")
    expect_identical(m$status, "failed")
    expect_identical(state$n, 0L)
  }
})

test_that("blocked downstream steps do not run or mask a partial output", {
  partial <- list(text = "looks done", task_state = list(status = "blocked",
    details = list(stop_reason = "length", retryable = TRUE),
    budget = list(tool_calls_started = 1L)))
  for (parallel in c(FALSE, TRUE)) {
    m <- make_mission(list(
      create_step("a", "A", function(...) partial, parallel = parallel),
      create_step("b", "B", function(...) "independent", parallel = parallel),
      create_step("c", "C", function(...) stop("must not run"), depends_on = "a")
    ))
    m$run()
    expect_identical(m$status, "failed")
    expect_identical(m$step_summary(), c(a = "failed", b = "done", c = "blocked"))
    expect_identical(m$steps[[1]]$retry_count, 0L)
    expect_null(m$session$get_memory("step_a_result"))
    expect_identical(m$session$get_memory("step_b_result"), "independent")
    expect_length(m$steps[[3]]$error_history, 0L)
  }
})

test_that("parallel attempts use the same retry and parent hook contract", {
  state <- new.env()
  state$events <- character()
  hooks <- create_mission_hooks(on_step_start = function(step, attempt) {
    state$events <- c(state$events, paste(step$id, attempt))
  })
  m <- make_mission(list(
    create_step("a", "retry", function(t, s, c) {
      if (is.null(c)) stop("temporary")
      if (!grepl("temporary", c)) stop("no context")
      "recovered"
    }, parallel = TRUE, max_retries = 1),
    create_step("b", "independent", function(...) "B", parallel = TRUE),
    create_step("c", "join", function(t, s, c) {
      paste(s$get_memory("step_a_result"), s$get_memory("step_b_result"))
    }, depends_on = c("a", "b"))
  ), hooks = hooks)
  m$run()
  expect_identical(m$status, "succeeded")
  expect_identical(state$events, c("a 1", "b 1", "a 2", "c 1"))
  expect_identical(m$steps[[3]]$result, "recovered B")
  expect_identical(m$steps[[1]]$retry_count, 1L)
  expect_length(Filter(function(e) e$event == "retry_success", m$audit_log), 1L)
})

test_that("time budgets execute normal steps, reject late results and leave the next step usable", {
  m <- make_mission(list(
    create_step("a", "quick", function(...) "ok", timeout_secs = 5),
    create_step("b", "late", function(...) { Sys.sleep(0.08); "too late" }, timeout_secs = 0.02),
    create_step("c", "last", function(...) "ok")
  ))
  m$run()
  expect_identical(m$step_summary(), c(a = "done", b = "failed", c = "done"))
  expect_match(m$steps[[2]]$error_history[[1]]$error, "timeout")
  expect_identical(m$steps[[2]]$retry_count, 0L)
})

test_that("resume restores completed inputs and requires opt-in to replay interrupted work", {
  path <- withr::local_tempfile()
  m <- make_mission(list(create_step("a", "A"), create_step("b", "B", depends_on = "a")))
  m$steps[[1]]$result <- "kept"
  m$steps[[1]]$status <- "done"
  m$steps[[2]]$status <- "running"
  m$model <- MockModel$new()
  m$save(path)
  expect_type(readRDS(path)$model, "character")
  next_m <- make_mission(NULL, executor = function(t, s, c) s$get_memory("step_a_result"))
  next_m$resume(path)
  next_m$run()
  expect_identical(next_m$step_summary(), c(a = "done", b = "blocked"))
  next_m$resume(path, retry_failed = TRUE)
  next_m$run()
  expect_identical(next_m$status, "succeeded")
  expect_identical(next_m$steps[[2]]$result, "kept")
})

test_that("auto-plans enforce the graph including forward references and terminal status", {
  plan <- '[{"id":"b","description":"second","depends_on":["a"]},{"id":"a","description":"first"}]'
  for (reason in c("stop", "length")) {
    model <- MockModel$new(list(list(text = plan, finish_reason = reason)))
    m <- create_mission("plan", model = model, executor = function(t, s, c) {
      if (t == "second") return(s$get_memory("step_a_result"))
      "first"
    })
    if (reason == "length") {
      expect_error(m$run(), "Worker stopped")
      expect_identical(m$status, "failed")
    } else {
      m$run()
      expect_identical(m$steps[[1]]$result, "first")
    }
  }
})

test_that("async workers retain executors and a child failure cannot vanish", {
  skip_if_not_installed("aisdk.orchestration")
  orch <- create_mission_orchestrator(max_concurrent = 1L)
  for (valid in c(TRUE, FALSE)) {
    m <- make_mission(list(create_step("a", "A", if (valid) function(...) "from child")))
    h <- orch$run_async(m)
    on.exit(if (h$handle$is_alive()) h$handle$kill(), add = TRUE)
    expect_identical(h$mission_id, m$id)
    h$handle$wait(timeout = 30000)
    res <- orch$poll_async()
    expect_equal(res$still_running, 0L)
    expect_length(res$completed, 1L)
    expect_identical(m$status, if (valid) "succeeded" else "failed")
    if (valid) expect_identical(m$steps[[1]]$result, "from child")
    if (!valid) expect_true(any(vapply(m$audit_log, function(e) e$event == "async_failure", TRUE)))
    expect_false(file.exists(h$checkpoint_path))
    expect_false(file.exists(h$result_path))
  }
  expect_equal(length(orch$completed), 2L)
  if (identical(Sys.info()[["sysname"]], "Darwin")) {
    expect_identical(mission_cores(2L), 1L)
  }
})

test_that("the no-fork fallback covers both step groups and separate orchestrators", {
  previous <- .mission_process$no_fork_pid
  on.exit(.mission_process$no_fork_pid <- previous, add = TRUE)
  .mission_process$no_fork_pid <- Sys.getpid()
  pid <- as.character(Sys.getpid())
  steps <- function() lapply(c("a", "b"), function(id) {
    create_step(id, "pid", function(...) as.character(Sys.getpid()), parallel = TRUE)
  })
  orch <- create_mission_orchestrator(max_concurrent = 2L)
  orch$submit(make_mission(steps()))
  orch$submit(make_mission(steps()))
  done <- orch$run_all()
  expect_identical(orch$status()$status, rep("succeeded", 2))
  for (job in done) {
    expect_identical(vapply(job$steps, function(s) s$result, ""), rep(pid, 2L))
  }
})

test_that("mission identifiers leave the statistical RNG alone", {
  set.seed(17)
  state <- .Random.seed
  first <- make_mission(NULL)
  second <- make_mission(NULL)
  expect_false(identical(first$id, second$id))
  expect_identical(state, .Random.seed)
})

test_that("lost batch workers cannot disappear or borrow another mission's result", {
  good <- make_mission(list(create_step("ok", "OK", function(...) "value")))
  good$run()
  for (raw in list(NULL, structure("internal detail", class = "try-error"), good)) {
    lost <- make_mission(list(create_step("once", "once", function(...) "unexpected")))
    result <- collect_mission_batch(list(lost, good), list(raw, good))
    expect_identical(result, list(lost, good))
    expect_identical(lost$status, "failed")
    expect_identical(lost$steps[[1]]$status, "blocked")
    expect_identical(lost$audit_log[[1]]$event, "batch_failure")
    expect_false(grepl("internal detail", lost$audit_log[[1]]$error_message))
    expect_identical(good$status, "succeeded")
  }
})

test_that("an interrupted batch stays observable and does not replay or lose queued work", {
  orch <- create_mission_orchestrator(max_concurrent = 1L)
  state <- new.env()
  state$calls <- 0L
  first <- make_mission(list(create_step("a", "first", function(...) {
    state$calls <- state$calls + 1L
    state$visible <- orch$status()$id
    state$duplicate <- tryCatch(orch$submit(first), error = conditionMessage)
    signalCondition(structure(list(message = "dispatch interrupted"),
                              class = c("test_interrupt", "interrupt", "condition")))
    "unexpected"
  })))
  next_job <- make_mission(list(create_step("b", "next", function(...) "ok")))
  orch$submit(first)$submit(next_job)
  interrupted <- tryCatch(orch$run_all(), test_interrupt = function(e) TRUE)
  expect_true(interrupted)
  expect_setequal(state$visible, c(first$id, next_job$id))
  expect_match(state$duplicate, "already queued")
  expect_length(orch$running, 0L)
  expect_identical(orch$pending_queue, list(next_job))
  expect_identical(orch$completed, list(first))
  expect_identical(first$status, "failed")
  expect_identical(first$steps[[1]]$status, "blocked")
  orch$run_all()
  expect_identical(orch$status()$status, c("failed", "succeeded"))
  expect_identical(state$calls, 1L)
})

test_that("manual function pipelines run without a model and use the default executor", {
  m <- create_mission("local", steps = list(create_step("a", "A")),
                      executor = function(...) "done locally")
  orch <- create_mission_orchestrator()
  orch$submit(m)
  orch$run_all()
  expect_identical(m$status, "succeeded")
  expect_identical(m$steps[[1]]$result, "done locally")
  expect_null(m$model)
})

test_that("reused sessions expose only committed results for this mission's keys", {
  session <- create_shared_session()
  session$set_memory("unrelated", "keep")
  for (policy in c("abort", "skip")) {
    session$set_memory("step_a_result", "stale")
    session$set_memory("step_b_result", "stale")
    m <- create_mission("reuse", session = session, steps = list(
      create_step("a", "A", function(t, s, c) {
        if (!is.null(s$get_memory("step_a_result"))) return("stale")
        stop("unavailable")
      }, max_retries = 0L),
      create_step("b", "B", function(t, s, c) s$get_memory("step_a_result"), depends_on = "a")
    ), stall_policy = list(on_max_retries = policy))
    m$run()
    if (policy == "abort") {
      expect_identical(m$step_summary(), c(a = "failed", b = "blocked"))
      expect_null(session$get_memory("step_a_result"))
      expect_null(session$get_memory("step_b_result"))
    } else {
      expect_identical(m$step_summary(), c(a = "done", b = "done"))
      expect_match(session$get_memory("step_b_result"), "SKIPPED")
    }
    expect_identical(session$get_memory("unrelated"), "keep")
  }
})

test_that("auto-planners must supply literal JSON and unambiguous step fields", {
  file <- withr::local_tempfile()
  writeLines('[{"id":"a","description":"first"}]', file)
  for (plan in c(file, '[{"id":"a","id":"b","description":"first"}]',
                 '[{"identifier":"a","description":"first"}]')) {
    model <- MockModel$new(list(list(text = plan, finish_reason = "stop")))
    m <- create_mission("plan", model = model, executor = function(...) "unexpected")
    expect_error(m$run(), "Mission planning failed")
    expect_identical(m$status, "failed")
  }
})

test_that("a pending mission cannot also start in another slot", {
  orch <- create_mission_orchestrator(max_concurrent = 2L)
  m <- create_mission("once", steps = list(create_step("a", "A", function(...) "ok")))
  orch$submit(m)
  expect_error(orch$submit(m), "already queued")
  expect_error(orch$run_async(m), "already queued")
  expect_length(orch$pending_queue, 1L)
  expect_length(orch$async_handles, 0L)
  orch$run_all()
  expect_length(orch$completed, 1L)
})

test_that("only accepted outputs reach downstream steps, even with a skip policy", {
  expect_error(create_step("bad", "invalid", validate = "yes"), "function")
  for (check in list(function(x) stop("private evidence"), function(x) FALSE,
                     function(x) 1, function(x) NA, function(x) c(TRUE, FALSE))) {
    state <- new.env()
    state$n <- 0L
    m <- create_mission("validate", steps = list(
      create_step("read", "read", function(...) {
        state$n <- state$n + 1L
        "partial output"
      }, validate = check),
      create_step("write", "write", function(...) "written", depends_on = "read")
    ), stall_policy = list(on_max_retries = "skip"))
    m$run()
    expect_identical(state$n, 1L)
    expect_identical(m$step_summary(), c(read = "failed", write = "blocked"))
    expect_identical(m$status, "failed")
    expect_null(m$session$get_memory("step_read_result"))
    expect_false(any(grepl("private evidence|partial output", capture.output(str(m$audit_log)))))
    expect_match(m$steps[[1]]$error_history[[1]]$error, "validation failed")
  }
})

test_that("parallel outputs are checked in the mission process before publication", {
  parent <- Sys.getpid()
  record <- new.env()
  record$checks <- 0L
  check <- function(x) {
    record$checks <- record$checks + 1L
    identical(Sys.getpid(), parent) && identical(x, "good")
  }
  m <- create_mission("publish", steps = list(
    create_step("a", "A", function(...) "good", parallel = TRUE, validate = check),
    create_step("b", "B", function(...) "bad", parallel = TRUE, validate = check)
  ))
  m$run()
  expect_identical(record$checks, 2L)
  expect_identical(m$step_summary(), c(a = "done", b = "failed"))
  expect_null(m$session$get_memory("step_b_result"))
})

test_that("changed evidence invalidates downstream memory without replaying the executor", {
  artifact <- withr::local_tempfile()
  path <- withr::local_tempfile()
  state <- new.env()
  state$n <- 0L
  build <- function() create_mission("handoff", steps = list(
    create_step("source", "read", function(...) {
      state$n <- state$n + 1L
      readLines(artifact)
    }, validate = function(x) identical(readLines(artifact), x)),
    create_step("report", "write", function(...) "report", depends_on = "summary"),
    create_step("summary", "summarize", function(...) "summary", depends_on = "source"),
    create_step("independent", "keep", function(...) "keep")
  ))
  writeLines("original", artifact)
  m <- build()
  m$run()
  expect_identical(m$status, "succeeded")
  m$save(path)
  expect_true(readRDS(path)$steps[[1]]$requires_validation)
  expect_false("validate" %in% names(readRDS(path)$steps[[1]]))
  new <- create_mission("empty")
  expect_error(new$resume(path), "Missing validator")
  expect_identical(new$goal, "empty")
  other <- build()
  other$resume(path)
  expect_identical(other$session$get_memory("step_report_result"), "report")
  writeLines("revised", artifact)
  other$run()
  m$resume(path, retry_failed = TRUE)
  for (obj in list(other, m)) {
    expect_identical(obj$status, "failed")
    expect_identical(obj$step_summary(),
                     c(source = "failed", report = "blocked", summary = "blocked", independent = "done"))
    for (id in c("source", "report", "summary")) {
      expect_null(obj$session$get_memory(paste0("step_", id, "_result")))
    }
    expect_identical(obj$session$get_memory("step_independent_result"), "keep")
  }
  expect_identical(state$n, 1L)
})

test_that("isolated steps correct candidates without replaying the whole step", {
  skip_if_not("verify" %in% names(formals(aisdk::Agent$public_methods$run_isolated)))
  state <- new.env(parent = emptyenv())
  state$text <- character()
  verify <- function(text) {
    state$text <- c(state$text, text)
    identical(text, "confirmed")
  }
  m <- MockModel$new(list(list(text = "old", finish_reason = "stop"),
                          list(text = "confirmed", finish_reason = "stop")))
  secret <- aisdk::tool("hidden", "Secret", aisdk::z_empty_object(), function() "secret")
  a <- aisdk::create_agent("read", "Read", model = m, tools = list(secret))
  upstream <- paste0(strrep("x", 5000), "last-record")
  first <- create_step("first", "Collect", function(...) upstream)
  next_step <- create_step("second", "Review", a, depends_on = "first",
                           validate = verify,
                           isolated = list(max_turns = 2L, repair_hint = "Recheck the source."))
  mission <- make_mission(list(first, next_step))
  mission$session$set_memory("other", "private")
  mission$run()
  expect_identical(mission$status, "succeeded")
  expect_equal(next_step$retry_count, 0)
  expect_identical(state$text, c("old", "confirmed", "confirmed"))
  expect_identical(mission$session$get_memory("step_second_result"), "confirmed")
  expect_length(m$last_params$tools, 0)
  wire <- as.character(jsonlite::toJSON(m$last_params$messages, auto_unbox = TRUE))
  expect_match(wire, "last-record")
  expect_match(wire, "Recheck the source")
  expect_false(grepl("private|hidden", wire))

  path <- tempfile()
  on.exit(unlink(path), add = TRUE)
  mission$save(path)
  saved <- readRDS(path)$steps[[2L]]
  expect_true(saved$requires_isolation)
  expect_null(saved$isolated)
  unguarded <- make_mission(list(create_step("second", "Review", a, validate = verify)))
  expect_error(unguarded$resume(path), "Missing isolation")
  mission$resume(path)
  expect_equal(mission$steps[[2L]]$isolated$max_turns, 2L)
  expect_identical(tail(state$text, 1L), "confirmed")
})

test_that("isolated steps reject unknown options and incomplete dependencies", {
  expect_error(create_step("x", "Read", identity, isolated = list()), "Agent")
  expect_error(create_step("x", "Read", isolated = list(task = "override")), "named")
  expect_error(create_step("x", "Read", isolated = list(repair_hint = "again")), "validate")
  skip_if_not(is.function(aisdk::Agent$public_methods$run_isolated))
  m <- MockModel$new()
  a <- aisdk::create_agent("read", "Read", model = m)
  step <- create_step("y", "Review", a, depends_on = "x", isolated = list())
  session <- create_shared_session()
  expect_error(step$run(session, m), "dependency")
  session$set_memory("step_x_result", strrep("a", 8193L))
  expect_error(step$run(session, m), "oversized")
  expect_null(m$last_params)
})

test_that("a failed isolated correction blocks publication, retries and downstream work", {
  skip_if_not("verify" %in% names(formals(aisdk::Agent$public_methods$run_isolated)))
  m <- MockModel$new(rep(list(list(text = "unsupported", finish_reason = "stop")), 3L))
  a <- aisdk::create_agent("read", "Read", model = m)
  step <- create_step("x", "Review", a, validate = function(text) FALSE,
                      isolated = list(max_turns = 3L, repair_hint = "Check again."))
  next_step <- create_step("y", "Publish", function(...) stop("should not run"), depends_on = "x")
  mission <- make_mission(list(step, next_step))
  mission$run()
  expect_identical(mission$status, "failed")
  expect_identical(step$status, "failed")
  expect_identical(next_step$status, "blocked")
  expect_length(m$responses, 1L)
  expect_null(mission$session$get_memory("step_x_result"))
})

test_that("report-only resumption never restarts tool work or persists evidence", {
  skip_if_not("checkpoint" %in% names(formals(aisdk::Agent$public_methods$run_isolated)))
  state <- new.env(parent = emptyenv())
  state$n <- 0L
  state$evidence <- "private saved facts"
  tool <- aisdk::tool("save", "Save", aisdk::z_empty_object(), function() {
    state$n <- state$n + 1L
    "done"
  }, meta = list(delegatable = TRUE))
  m <- MockModel$new(list(list(text = "verified", finish_reason = "stop")))
  a <- aisdk::create_agent("read", "Read", model = m, tools = list(tool))
  options <- list(checkpoint = function() state$evidence, allowed_tools = "save", recover = TRUE)
  valid <- function(value) identical(value, "verified")
  step <- create_step("work", "Work", a, validate = valid, isolated = options)
  task <- make_mission(list(step))
  step$status <- "running"
  path <- withr::local_tempfile()
  task$save(path)
  expect_error(task$resume(path, report_only = TRUE, retry_failed = TRUE), "either")
  empty <- make_mission(list(create_step("work", "Work", a, validate = valid, isolated = list())))
  expect_error(empty$resume(path), "checkpoint")
  task$resume(path, report_only = TRUE)
  task$run()
  expect_identical(task$status, "succeeded")
  expect_length(m$last_params$tools, 0L)
  expect_identical(state$n, 0L)
  task$save(path)
  saved <- readRDS(path)$steps[[1]]
  expect_true(saved$report_only)
  expect_true(saved$requires_checkpoint)
  expect_true(nchar(saved$evidence_id) == 64L)
  expect_false(grepl("private saved facts", paste(capture.output(str(saved)), collapse = "")))
  task$resume(path)
  expect_identical(task$session$get_memory("step_work_result"), "verified")
  state$evidence <- "changed"
  task$resume(path)
  expect_identical(task$status, "failed")
  expect_null(task$session$get_memory("step_work_result"))
  expect_identical(state$n, 0L)
})

test_that("failed report recovery with no evidence cannot do new work", {
  skip_if_not("checkpoint" %in% names(formals(aisdk::Agent$public_methods$run_isolated)))
  expect_error(create_step("work", "Work", isolated = list(checkpoint = identity)), "validate")
  expect_error(create_step("work", "Work", isolated = list(recover = NA)), "recover")
  model <- MockModel$new(list(list(text = "never", finish_reason = "stop")))
  a <- aisdk::create_agent("read", "Read", model = model)
  x <- create_step("a", "A", a, isolated = list(checkpoint = function() NULL),
                   validate = function(value) TRUE)
  x$status <- "failed"
  task <- make_mission(list(x))
  path <- withr::local_tempfile()
  task$save(path)
  task$resume(path, report_only = TRUE)
  task$run()
  expect_identical(task$status, "failed")
  expect_null(model$last_params)
  expect_equal(task$steps[[1L]]$retry_count, 0)
})

test_that("isolated inference recovery cannot multiply mission retry budgets", {
  skip_if_not("recover" %in% names(formals(aisdk::Agent$public_methods$run_isolated)))
  model <- MockModel$new(list(function(p) stop("timeout"), function(p) stop("timeout"),
                              list(text = "unreachable", finish_reason = "stop")))
  a <- aisdk::create_agent("read", "Read", model = model)
  x <- create_step("a", "A", a, isolated = list(recover = TRUE), max_retries = 3)
  task <- make_mission(list(x))
  suppressMessages(task$run())
  expect_identical(task$status, "failed")
  expect_length(model$responses, 1L)
  expect_equal(x$retry_count, 0L)
})

test_that("a pending diagnostic is never persisted as evidence on report-only recovery", {
  skip_if_not("checkpoint" %in% names(formals(aisdk::Agent$public_methods$run_isolated)))
  model <- MockModel$new(list(list(text = "unreachable", finish_reason = "stop")))
  a <- aisdk::create_agent("read", "Read", model = model)
  step <- create_step("work", "Work", a, validate = function(value) TRUE,
                      isolated = list(checkpoint = function() list(feedback = "host note")))
  step$status <- "running"
  task <- make_mission(list(step))
  path <- withr::local_tempfile()
  task$save(path)
  task$resume(path, report_only = TRUE)
  task$run()
  expect_identical(task$status, "failed")
  expect_null(model$last_params)
  expect_null(task$steps[[1L]]$evidence_id)
  task$save(path)
  expect_false(grepl("host note", paste(capture.output(str(readRDS(path))), collapse = "")))
})

test_that("individual checks survive correction, publication and resume", {
  skip_if_not("verify_claims" %in% getNamespaceExports("aisdk"))
  verify <- getExportedValue("aisdk", "verify_claims")
  bad <- "[gain] Gain 4.\n[limit] Training caused it."
  good <- "[gain] Gain 4.\n[limit] Uncontrolled."
  valid <- function(value) verify(value, c(gain = "Gain 4.", limit = "Uncontrolled."))
  m <- MockModel$new(list(list(text = bad, finish_reason = "stop"),
                          list(text = good, finish_reason = "stop")))
  a <- aisdk::create_agent("review", "Review", model = m)
  settings <- list(require_claims = TRUE, compact_report = TRUE,
                   checkpoint = function() "Gain 4 in an uncontrolled comparison.",
                   repair_hint = "Use the evidence.")
  expect_error(create_step("x", "X", a, isolated = list(require_claims = TRUE)), "validate")
  expect_error(create_step("x", "X", a, isolated = list(compact_report = TRUE)), "checkpoint")
  expect_error(create_step("x", "X", a, isolated = list(require_claims = NA)), "require_claims")
  build <- function(check, opts = settings)
    make_mission(list(create_step("x", "X", a, validate = check, isolated = opts)))
  task <- build(valid)
  task$run()
  expect_identical(task$status, "succeeded")
  expect_identical(task$session$get_memory("step_x_result"), good)
  expect_length(m$responses, 0L)
  path <- withr::local_tempfile()
  task$save(path)
  expect_true(readRDS(path)$steps[[1]]$requires_claims)
  weak <- settings
  weak$require_claims <- FALSE
  expect_error(build(valid, weak)$resume(path), "claim verification")
  for (check in list(function(x) TRUE, function(x) verify(x, c(gain = "Gain 4.")))) {
    other <- build(check)
    other$resume(path)
    expect_identical(other$status, "failed")
    expect_null(other$session$get_memory("step_x_result"))
  }
  restored <- build(valid)
  restored$resume(path)
  expect_identical(restored$session$get_memory("step_x_result"), good)
})

test_that("a generic TRUE cannot publish a claim-required isolated step", {
  skip_if_not("verify_claims" %in% getNamespaceExports("aisdk"))
  m <- MockModel$new(list(list(text = "unchecked", finish_reason = "stop")))
  a <- aisdk::create_agent("review", "Review", model = m)
  task <- make_mission(list(create_step("x", "X", a, validate = function(x) TRUE,
                                       isolated = list(require_claims = TRUE))))
  task$run()
  expect_identical(task$status, "failed")
  expect_null(task$session$get_memory("step_x_result"))
})

test_that("reviewed missions keep policies local and reject stale approvals on resume", {
  skip_if_not("delivery_review" %in% getNamespaceExports("aisdk"))
  policy <- getExportedValue("aisdk", "delivery_review")
  prose <- getExportedValue("aisdk", "verify_prose")
  revision <- "private source version"
  approve <- function(text) {
    if (!identical(text, "Result.")) return(FALSE)
    prose(text, function(spans) c(s1 = "supported", coverage = "supported"))
  }
  check <- policy(function(ask) revision, function(text, ask) approve(text), approve)
  m <- MockModel$new(list(list(text = "Result.", finish_reason = "stop")))
  a <- aisdk::create_agent("analyst", "Review", model = m)
  opts <- list(review = check, max_turns = 3L)
  build <- function(options = opts) {
    make_mission(list(create_step("x", "X", a, isolated = options, parallel = TRUE),
                      create_step("y", "Y", function(...) "Observed", parallel = TRUE)))
  }
  expect_error(build(list(review = FALSE)), "delivery review")
  expect_error(build(c(opts, list(require_claims = FALSE))), "Competing")
  job <- build()
  job$run()
  expect_identical(job$status, "succeeded")
  path <- withr::local_tempfile()
  job$save(path)
  state <- readRDS(path)
  expect_true(state$steps[[1]]$requires_review)
  expect_false(grepl("private source", paste(capture.output(str(state)), collapse = "")))
  expect_error(build(list())$resume(path), "Missing delivery review")
  restored <- build()
  restored$resume(path)
  expect_identical(restored$session$get_memory("step_x_result"), "Result.")
  revision <- "new revision"
  restored$resume(path)
  expect_identical(restored$status, "failed")
  expect_null(restored$session$get_memory("step_x_result"))
  expect_length(m$responses, 0L)
})

test_that("interrupted reviews can recheck existing work with tools disabled", {
  skip_if_not("delivery_review" %in% getNamespaceExports("aisdk"))
  policy <- getExportedValue("aisdk", "delivery_review")
  prose <- getExportedValue("aisdk", "verify_prose")
  approve <- function(text) prose(text, function(x) c(s1 = "supported", coverage = "supported"))
  check <- policy(function(ask) "current result", function(text, ask) approve(text), approve)
  m <- MockModel$new(list(list(text = "Report.", finish_reason = "stop")))
  a <- aisdk::create_agent("analyst", "Report", model = m)
  build <- function() make_mission(list(create_step("x", "X", a,
    isolated = list(review = check, allowed_tools = "not-available", max_turns = 3L))))
  path <- withr::local_tempfile()
  job <- build()
  job$steps[[1L]]$status <- "running"
  job$save(path)
  job <- build()
  job$resume(path, report_only = TRUE)
  expect_true(job$steps[[1L]]$report_only)
  job$run()
  expect_length(m$last_params$tools, 0L)
  expect_identical(job$status, "succeeded")
})

test_that("review budgets survive a blocked isolated step and checkpoint", {
  skip_if_not("delivery_review" %in% getNamespaceExports("aisdk"))
  review <- getExportedValue("aisdk", "delivery_review")
  skip_if_not("checkpoint_calls" %in% names(formals(review)))
  prose <- getExportedValue("aisdk", "verify_prose")
  reader <- MockModel$new(rep(list(list(text = "no", finish_reason = "stop")), 2L))
  p <- review(function(ask) "secret evidence", function(text, ask) {
    ask(reader, list(list(role = "user", content = "private check")), 90L)
    prose(text, function(spans) c(s1 = "unsupported", coverage = "supported"))
  }, function(text) FALSE, checkpoint_calls = function() 0L)
  m <- MockModel$new(rep(list(list(text = "No.", finish_reason = "stop")), 2L))
  a <- aisdk::create_agent("writer", "Report", model = m)
  build <- function() make_mission(list(create_step("x", "X", a,
    isolated = list(review = p, max_turns = 4L))))
  job <- build()
  job$run()
  expect_identical(job$status, "failed")
  counts <- job$steps[[1L]]$review_budget
  expect_equal(counts$model_calls, 4L)
  expect_equal(counts$review_calls, 2L)
  expect_equal(counts$first_review_call, 2L)
  expect_equal(counts$draft_call, 1L)
  expect_equal(counts$report_reserve, 4L)
  path <- withr::local_tempfile()
  job$save(path)
  restored <- build()
  restored$resume(path)
  expect_identical(restored$steps[[1L]]$review_budget, counts)
  expect_false(grepl("secret|private", paste(capture.output(str(readRDS(path))), collapse = "")))
})

test_that("reviewed report recovery preserves the original cap and binds the same snapshot", {
  skip_if_not("delivery_review" %in% getNamespaceExports("aisdk"))
  review <- getExportedValue("aisdk", "delivery_review")
  prose <- getExportedValue("aisdk", "verify_prose")
  path <- withr::local_tempfile()
  build <- function(m, evidence = "prior", turns = 3L) {
    approve <- function(text) prose(text, function(x) c(s1 = "supported", coverage = "supported"))
    p <- review(function(ask) evidence, function(text, ask) approve(text), approve, reserve = 0L)
    a <- aisdk::create_agent("writer", "Report", model = m)
    make_mission(list(create_step("x", "X", a, isolated = list(review = p, max_turns = turns))))
  }
  stop_reply <- list(text = "", finish_reason = "content_filter")
  ok <- list(text = "Reviewed.", finish_reason = "stop")
  job <- build(MockModel$new(list(stop_reply)), turns = 2L)
  job$run()
  expect_identical(job$status, "failed")
  job$save(path)
  stale <- MockModel$new(list(ok))
  job <- build(stale, "different")
  job$resume(path, report_only = TRUE)
  job$run()
  expect_identical(job$status, "failed")
  expect_length(stale$responses, 1L)

  job <- build(MockModel$new(list(ok)))
  job$resume(path, report_only = TRUE)
  job$run()
  expect_identical(job$status, "succeeded")
  counts <- job$steps[[1L]]$review_budget
  expect_equal(counts$prior_calls, 1L)
  expect_equal(counts$model_limit, 2L)
  expect_equal(counts$model_calls, 1L)

  job <- build(MockModel$new(list(stop_reply)))
  job$resume(path, report_only = TRUE)
  job$run()
  job$save(path)
  last <- MockModel$new(list(ok))
  job <- build(last, turns = 10L)
  job$resume(path, report_only = TRUE)
  job$run()
  expect_identical(job$status, "failed")
  expect_length(last$responses, 1L)
  expect_equal(job$steps[[1L]]$review_budget$prior_calls, 1L)
})
