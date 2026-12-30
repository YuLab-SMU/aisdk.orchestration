# Avoid consuming the caller's statistical random stream to label work.
.orchestration_ids <- new.env(parent = emptyenv())
.orchestration_ids$n <- 0
orchestration_id <- function(prefix) {
  .orchestration_ids$n <- .orchestration_ids$n + 1
  paste0(prefix, digest::digest(list(Sys.getpid(), Sys.time(), .orchestration_ids$n),
                                algo = "xxhash64"))
}

single_text <- function(x) {
  is.character(x) && length(x) == 1L && !is.na(x) && nzchar(trimws(x))
}

model_label <- function(model) {
  if (is.null(model) || is.character(model)) return(model)
  paste0(model$provider, ":", model$model_id)
}

session_model <- function(session) {
  id <- session$get_model_id()
  if (is.null(id)) return(NULL)
  tryCatch(session$get_model(), error = function(e) id)
}

# A response cursor belongs to a single run, even for local shared-memory teams.
worker_model <- function(model) {
  if (!inherits(model, "OpenAIResponsesLanguageModel")) return(model)
  copy <- model$clone(deep = FALSE)
  copy$reset()
  copy
}

# Accept older executors returning just text. If a state is supplied, the
# state is authoritative even when the provider returns convincing prose.
worker_text <- function(result) {
  state <- result$task_state %||% result$run_state
  if (!is.null(state) && !identical(state$status, "completed")) {
    retry <- isTRUE(state$details$retryable) &&
      !isTRUE(state$details$request_retried) && !isTRUE(state$details$checkpoint_used) &&
      identical(state$status, "blocked") && isTRUE(state$budget$tool_calls_started == 0)
    rlang::abort(paste("Worker stopped:", state$status, state$details$stop_reason %||% ""),
                 class = "mission_worker_stopped", retryable = retry)
  }
  if (!single_text(result$text)) {
    rlang::abort("Worker returned no usable answer.", class = "mission_worker_stopped",
                 retryable = FALSE)
  }
  result$text
}

# The manager can finish explaining an error even if the work never ran.
# Never let a required, unconfirmed tool turn into mission success.
check_delegations <- function(result, delegate_names, required = character()) {
  attempts <- result$tool_attempts
  attempted <- vapply(attempts, function(a) a$name, "")
  ok <- vapply(attempts, function(a) identical(a$status, "succeeded"), TRUE)
  missing <- union(setdiff(required, attempted[ok]), intersect(delegate_names, attempted[!ok]))
  state <- result$task_state
  if (!length(missing) || !identical(state$status, "completed")) return(result)
  state$status <- state$phase <- "blocked"
  state$can_finalize <- FALSE
  state$blocker <- paste("Unconfirmed delegation:", paste(missing, collapse = ", "))
  state$details$retryable <- FALSE
  state$details$stop_reason <- "unconfirmed_delegation"
  state$details$unconfirmed_tools <- missing
  decision <- result$decision
  decision$decision <- "blocked"
  decision$reason <- state$details$stop_reason
  state$decision <- result$decision <- decision
  result$task_state <- result$run_state <- state
  result
}

# Predefined R functions can run locally without a provider or a dummy model.
mission_needs_model <- function(mission) {
  if (!length(mission$steps)) return(isTRUE(mission$auto_plan))
  any(vapply(mission$steps, function(step) {
    step$status != "done" && !is.function(step$executor %||% mission$default_executor)
  }, TRUE))
}

# Never forward arbitrary run options or use a regular shared session as a
# fallback. Recheck the live executor, including defaults assigned on resume.
# Preserve typed feedback for the worker. A generic pass cannot silently
# replace claim checks at the parent boundary or after resumption.
validate_step_claims <- function(validate, value) {
  verdict <- validate(value)
  audit <- attr(verdict, "claim_audit", exact = TRUE)
  if (!inherits(verdict, "aisdk_claim_verdict") || !is.data.frame(audit) ||
      !nrow(audit) || length(audit$status) != nrow(audit) ||
      (isTRUE(verdict) && !isTRUE(all(audit$status == "supported")))) {
    stop("Expected a claim verdict from the step validator")
  }
  verdict
}

check_isolated_step <- function(options, executor, validate) {
  if (is.null(options)) return(invisible(NULL))
  allowed <- c("allowed_tools", "max_turns", "max_tool_calls", "max_tokens",
               "timeout", "reserve_final_turn", "repair_hint", "checkpoint", "recover",
               "compact_report", "require_claims", "review")
  if (!is.list(options) || (length(options) &&
      (is.null(names(options)) || anyDuplicated(names(options)) ||
       !all(names(options) %in% allowed)))) {
    stop("Expected unique, named isolated worker options")
  }
  if (!is.null(options[["review"]])) {
    if (!inherits(options[["review"]], "aisdk_delivery_review") ||
        !"delivery_review" %in% getNamespaceExports("aisdk")) {
      stop("review requires an aisdk delivery review")
    }
    if (any(c("repair_hint", "checkpoint", "compact_report", "require_claims") %in% names(options))) {
      stop("Competing delivery settings for reviewed step")
    }
  }
  if (!is.null(options[["repair_hint"]]) &&
      (!single_text(options[["repair_hint"]]) || !is.function(validate))) {
    stop("repair_hint requires a non-empty instruction and validate")
  }
  if (!is.null(options[["checkpoint"]]) &&
      (!is.function(options[["checkpoint"]]) || !is.function(validate))) {
    stop("checkpoint requires a function and validate")
  }
  if (!is.null(options[["recover"]]) &&
      !isTRUE(options[["recover"]]) && !isFALSE(options[["recover"]])) {
    stop("recover must be TRUE or FALSE")
  }
  for (flag in c("compact_report", "require_claims")) {
    if (flag %in% names(options) && !isTRUE(options[[flag]]) && !isFALSE(options[[flag]])) {
      stop(flag, " must be TRUE or FALSE")
    }
  }
  if (isTRUE(options[["compact_report"]]) && !is.function(options[["checkpoint"]])) {
    stop("compact_report requires checkpoint")
  }
  strict <- isTRUE(options[["require_claims"]])
  if (strict && (!is.function(validate) || !"verify_claims" %in% getNamespaceExports("aisdk"))) {
    stop("require_claims requires validate and aisdk with verify_claims")
  }
  if (!is.null(executor)) {
    if (!inherits(executor, "Agent") || !is.function(executor$run_isolated)) {
      stop("Isolated steps require an Agent with run_isolated()")
    }
    fields <- names(formals(executor$run_isolated))
    if (!all(setdiff(names(options), "require_claims") %in% fields) ||
        ((strict || !is.null(options[["repair_hint"]])) && !"verify" %in% fields)) {
      stop("Installed aisdk lacks the requested isolated worker options")
    }
  }
}

validate_mission_steps <- function(steps) {
  if (!length(steps)) stop("Mission has no steps. Provide steps or enable auto_plan.")
  for (s in steps) {
    if (!inherits(s, "MissionStep") || !single_text(s$id) || !single_text(s$description)) {
      stop("Every step needs a non-empty ID and description.")
    }
    if (length(s$depends_on) && (!is.character(s$depends_on) || anyNA(s$depends_on) ||
        any(!nzchar(trimws(s$depends_on))) || anyDuplicated(s$depends_on))) {
      stop("Invalid dependencies for step ", s$id)
    }
    check_isolated_step(s$isolated, s$executor, s$validate)
    n <- s$max_retries
    if (!is.numeric(n) || length(n) != 1L || !is.finite(n) || n < 0 || n != floor(n)) {
      stop("Invalid retry limit for step ", s$id)
    }
    t <- s$timeout_secs
    if (!is.null(t) && (!is.numeric(t) || length(t) != 1L || !is.finite(t) || t <= 0)) {
      stop("Invalid timeout for step ", s$id)
    }
    if (s$status == "done" && !length(s$result)) stop("Missing checkpoint result for ", s$id)
    if (s$status != "done" && is.null(s$executor)) stop("Missing executor for step ", s$id)
  }
  ids <- vapply(steps, function(s) s$id, "")
  if (anyDuplicated(ids)) stop("Duplicate step ID: ", ids[anyDuplicated(ids)])
  deps <- lapply(steps, function(s) s$depends_on)
  missing <- setdiff(unlist(deps, use.names = FALSE), ids)
  if (length(missing)) stop("Unknown dependencies: ", paste(missing, collapse = ", "))
  remaining <- seq_along(ids)
  while (length(remaining)) {
    pending <- ids[remaining]
    blocked <- vapply(deps[remaining], function(d) any(d %in% pending), TRUE)
    if (all(blocked)) stop("Dependency cycle involving: ", paste(pending, collapse = ", "))
    remaining <- remaining[blocked]
  }
  invisible(TRUE)
}

# Evaluate one attempt without mutating the parent's scheduler. R's elapsed
# time limit is cooperative. Also check at return for non-interruptible calls.
mission_attempt <- function(step, session, model) {
  started <- proc.time()[["elapsed"]]
  context <- NULL
  if (length(step$error_history)) {
    history <- utils::tail(step$error_history, 2L)
    context <- paste(c("PREVIOUS ATTEMPT(S) FAILED. Please approach this differently.",
      vapply(history, function(h) paste0("Attempt ", h$attempt, ": ", h$error), "")),
      collapse = "\n")
  }
  timeout <- step$timeout_secs
  tryCatch({
    if (!is.null(timeout)) {
      setTimeLimit(elapsed = timeout, transient = TRUE)
      on.exit(setTimeLimit(cpu = Inf, elapsed = Inf, transient = TRUE))
    }
    value <- step$run(session, model, context)
    if (!is.null(timeout) && proc.time()[["elapsed"]] - started >= timeout) {
      stop("Step timeout after ", timeout, "s")
    }
    list(result = value, evidence_id = step$evidence_id)
  }, error = function(e) {
    msg <- conditionMessage(e)
    late <- !is.null(timeout) && (proc.time()[["elapsed"]] - started >= timeout ||
                                  grepl("elapsed time limit", msg, fixed = TRUE))
    if (late) msg <- paste0("Step timeout after ", timeout, "s")
    # Only a retryable worker state or a plain function's error may be retried.
    # A timeout or a lost worker gives no evidence that its effects are safe to repeat.
    retry <- if (inherits(e, "mission_worker_stopped")) isTRUE(e$retryable) else is.function(step$executor)
    list(error = msg, retryable = !late && retry && is.null(step$isolated[["review"]]))
  })
}

# On macOS a fork / callr / fork sequence can leave the last children
# unreaped until R exits. The process launching callr shares this restriction
# across orchestrators. Independent R processes can still run concurrently.
.mission_process <- new.env(parent = emptyenv())

mission_cores <- function(n) {
  if (identical(.mission_process$no_fork_pid, Sys.getpid())) return(1L)
  cores <- parallel::detectCores(logical = FALSE)
  if (!length(cores) || is.na(cores)) cores <- 1L
  max(1L, min(n, cores))
}
