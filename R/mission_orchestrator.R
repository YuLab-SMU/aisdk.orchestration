#' @title Mission Orchestrator: Concurrent Mission Scheduling
#' @description
#' MissionOrchestrator R6 class for managing multiple concurrent Missions.
#' Implements the Coordinator layer from Symphony's architecture:
#' poll loop, concurrency slots, stall detection, and result aggregation.
#'
#' Concurrency model:
#' \itemize{
#'   \item Synchronous batch: run_all() executes up to max_concurrent missions
#'     simultaneously using parallel::mclapply (fork-based on Unix, sequential on Windows).
#'     On macOS, after launching a background mission, the calling R process
#'     runs subsequent synchronous batches and step groups sequentially to
#'     avoid leaving forked children unreaped.
#'   \item Async per-mission: run_async() launches a mission in a callr background process
#'     and returns a handle for polling.
#' }
#' @name mission_orchestrator
NULL

#' @title MissionOrchestrator Class
#' @description
#' R6 class that manages a queue of Missions and executes them within
#' a concurrency limit. Provides full observability via status summaries
#' and stall detection through reconcile().
#' @export
MissionOrchestrator <- R6::R6Class(
  "MissionOrchestrator",
  lock_objects = FALSE,
  public = list(
    #' @field pending_queue List of `Mission` objects waiting to run.
    pending_queue = NULL,
    #' @field running List of `Mission` objects currently executing.
    running = NULL,
    #' @field completed List of `Mission` objects that have finished.
    completed = NULL,
    #' @field max_concurrent Maximum simultaneous missions. Default 3.
    max_concurrent = 3,
    #' @field global_session Optional SharedSession shared across all missions.
    global_session = NULL,
    #' @field global_model Default model ID for missions that don't specify one.
    global_model = NULL,
    #' @field async_handles list of callr::r_bg handles (for run_async).
    async_handles = NULL,

    #' @description Initialize a new MissionOrchestrator.
    #' @param max_concurrent Maximum simultaneous missions. Default 3.
    #' @param model Optional default model for all missions.
    #' @param session Optional shared SharedSession.
    initialize = function(max_concurrent = 3,
                          model = NULL,
                          session = NULL) {
      if (!is.numeric(max_concurrent) || length(max_concurrent) != 1L ||
          !is.finite(max_concurrent) || max_concurrent < 1 || max_concurrent != floor(max_concurrent)) {
        rlang::abort("max_concurrent must be a positive integer.")
      }
      self$max_concurrent  <- max_concurrent
      self$global_model    <- model
      self$global_session  <- session
      self$pending_queue   <- list()
      self$running         <- list()
      self$completed       <- list()
      self$async_handles   <- list()
    },

    #' @description Submit a Mission to the orchestrator queue.
    #' @param mission A Mission object.
    #' @return Invisible self for chaining.
    submit = function(mission) {
      if (!inherits(mission, "Mission")) {
        rlang::abort("submit() requires a Mission object.")
      }
      private$check_available(mission$id)

      # Inject global model/session if mission doesn't have them
      if (is.null(mission$model) && !is.null(self$global_model)) {
        mission$model <- self$global_model
      }
      if (is.null(mission$session) || is.null(mission$session$get_model_id())) {
        if (!is.null(self$global_session)) {
          mission$session <- self$global_session
        }
      }

      self$pending_queue <- c(self$pending_queue, list(mission))
      invisible(self)
    },

    #' @description Run all submitted missions respecting the concurrency limit.
    #' @details
    #' Missions are executed in batches of max_concurrent. Within each batch,
    #' missions run in parallel (via parallel::mclapply on Unix, sequentially
    #' on Windows). The completed list includes failed missions. A worker
    #' that exits without returning its mission is recorded as failed with a
    #' batch_failure audit event. Inspect each status before using results.
    #' @param model Optional model override for all missions in this run.
    #' @return Invisibly returns the list of completed `Mission` objects.
    run_all = function(model = NULL) {
      effective_model <- model %||% self$global_model
      if (length(self$running)) rlang::abort("A batch is already running.")

      if (length(self$pending_queue) == 0) {
        message("[MissionOrchestrator] No missions in queue.")
        return(invisible(self$completed))
      }

      all_missions <- self$pending_queue

      # Ensure each mission has a model
      for (m in all_missions) {
        if (is.null(m$model) && !is.null(effective_model)) {
          m$model <- effective_model
        }
        if (is.null(m$model) && mission_needs_model(m)) {
          rlang::abort(paste0(
            "Mission '", m$id, "' has no model. ",
            "Provide model to Orchestrator or each Mission."
          ))
        }
      }

      self$poll_async()
      slots <- self$max_concurrent - length(self$async_handles)
      if (slots < 1) rlang::abort("No available mission slots. Poll running missions first.")
      batches <- private$split_into_batches(all_missions, slots)
      # A dispatch error or interrupt leaves future batches queued. Never
      # automatically repeat a batch whose side effects are unknown.
      on.exit({
        if (length(self$running)) {
          self$completed <- c(self$completed, collect_mission_batch(self$running, list()))
          self$running <- list()
        }
      }, add = TRUE)
      for (batch in batches) {
        self$running <- batch
        self$pending_queue <- self$pending_queue[-seq_along(batch)]
        results <- private$run_batch(batch, model)
        self$completed <- c(self$completed, collect_mission_batch(batch, results))
        self$running <- list()
      }

      invisible(self$completed)
    },

    #' @description Run a single Mission asynchronously in a background process.
    #' @details
    #' Uses callr::r_bg to launch the mission in a separate R process.
    #' Supply serializable executors with explicit inputs and qualified package
    #' calls. Live connections cannot be passed between processes. Call
    #' $poll_async() to collect completion or failure and release temporary files.
    #' On macOS this process will execute subsequent synchronous batches and
    #' step groups sequentially. Background missions can still run concurrently.
    #' @param mission A Mission object.
    #' @param model Optional model override.
    #' @return A list with $handle (callr process), $mission_id, $checkpoint_path.
    run_async = function(mission, model = NULL) {
      if (!inherits(mission, "Mission")) rlang::abort("Expected a Mission.")
      self$poll_async()
      if (length(self$running) || length(self$async_handles) >= self$max_concurrent) {
        rlang::abort("No available mission slots. Poll running missions first.")
      }
      private$check_available(mission$id)

      effective_model <- model %||% mission$model %||% self$global_model
      if (is.null(effective_model) && mission_needs_model(mission)) {
        rlang::abort("No model specified for async mission.")
      }
      mission$model <- effective_model

      checkpoint_path <- tempfile(pattern = "mission_", fileext = ".rds")
      result_path <- paste0(checkpoint_path, "_result.rds")
      launched <- FALSE
      on.exit(if (!launched) unlink(c(checkpoint_path, result_path)))
      mission$save(checkpoint_path)
      # Checkpoints intentionally omit executable closures. Transport the trusted
      # runtime object separately so per-step executors survive process startup.
      handle <- callr::r_bg(
        func = function(m, path) {
          loadNamespace("aisdk.orchestration")
          m$run()
          m$save(path)
          m$status
        },
        args = list(m = mission, path = result_path),
        user_profile = FALSE, system_profile = FALSE, supervise = TRUE,
        stdout = NULL, stderr = NULL
      )
      launched <- TRUE
      if (identical(Sys.info()[["sysname"]], "Darwin")) {
        .mission_process$no_fork_pid <- Sys.getpid()
      }
      mission$status <- "running"
      async_entry <- list(
        handle          = handle,
        mission_id      = mission$id,
        mission         = mission,
        checkpoint_path = checkpoint_path,
        result_path     = result_path,
        started_at      = Sys.time()
      )

      self$async_handles <- c(self$async_handles, list(async_entry))
      invisible(async_entry)
    },

    #' @description Poll all async handles and collect completed missions.
    #' @return Named list with `completed` (list of `Mission` objects) and
    #'   `still_running` (integer count).
    poll_async = function() {
      completed_now <- list()
      still_running <- list()

      for (entry in self$async_handles) {
        if (entry$handle$is_alive()) {
          still_running <- c(still_running, list(entry))
        } else {
          m <- entry$mission
          tryCatch({
            entry$handle$get_result()
            m$resume(entry$result_path)
          }, error = function(e) {
            m$status <- "failed"
            m$audit_log <- c(m$audit_log, list(list(
              event = "async_failure", timestamp = Sys.time(),
              error_message = conditionMessage(e)
            )))
          })
          self$completed <- c(self$completed, list(m))
          completed_now <- c(completed_now, list(m))
          unlink(c(entry$checkpoint_path, entry$result_path))
        }
      }

      self$async_handles <- still_running

      list(
        completed     = completed_now,
        still_running = length(still_running)
      )
    },

    #' @description Stall detection: check for missions that appear stuck.
    #' @param stall_threshold_secs Missions running longer than this are flagged.
    #'   Default 600 (10 minutes).
    #' @return list of stalled mission IDs.
    reconcile = function(stall_threshold_secs = 600) {
      stalled_ids <- character(0)

      for (entry in self$async_handles) {
        elapsed <- as.numeric(difftime(Sys.time(), entry$started_at, units = "secs"))
        if (elapsed > stall_threshold_secs && entry$handle$is_alive()) {
          stalled_ids <- c(stalled_ids, entry$mission$id)
          warning(sprintf(
            "[MissionOrchestrator] Mission '%s' has been running for %.0f seconds (threshold: %.0f).",
            entry$mission$id, elapsed, stall_threshold_secs
          ))
        }
      }

      stalled_ids
    },

    #' @description Get a status summary of all missions.
    #' @return A data.frame with id, goal, status, n_steps columns.
    status = function() {
      all_missions <- c(
        self$pending_queue,
        self$running,
        self$completed,
        lapply(self$async_handles, function(e) e$mission)
      )

      if (length(all_missions) == 0) {
        return(data.frame(
          id     = character(0),
          goal   = character(0),
          status = character(0),
          n_steps = integer(0),
          stringsAsFactors = FALSE
        ))
      }

      data.frame(
        id      = sapply(all_missions, function(m) m$id),
        goal    = sapply(all_missions, function(m) substr(m$goal, 1, 50)),
        status  = sapply(all_missions, function(m) m$status),
        n_steps = sapply(all_missions, function(m) length(m$steps %||% list())),
        stringsAsFactors = FALSE
      )
    },

    #' @description Print method.
    print = function() {
      cat("<MissionOrchestrator>\n")
      cat("  Max concurrent: ", self$max_concurrent, "\n")
      cat("  Pending:        ", length(self$pending_queue), "\n")
      cat("  Async running:  ", length(self$async_handles), "\n")
      cat("  Completed:      ", length(self$completed), "\n")
      if (length(self$completed) > 0) {
        cat("  Results:\n")
        for (m in self$completed) {
          cat(sprintf("    [%s] %s: %s\n", m$status, m$id, substr(m$goal, 1, 40)))
        }
      }
      invisible(self)
    }
  ),

  private = list(
    check_available = function(id) {
      if (any(vapply(self$pending_queue, function(m) identical(m$id, id), TRUE)) ||
          any(vapply(self$running, function(m) identical(m$id, id), TRUE)) ||
          any(vapply(self$async_handles, function(e) identical(e$mission_id, id), TRUE))) {
        rlang::abort("Mission is already queued or running.")
      }
    },

    # Split mission list into batches
    split_into_batches = function(missions, batch_size) {
      n <- length(missions)
      if (n == 0) return(list())
      starts <- seq(1, n, by = batch_size)
      lapply(starts, function(s) {
        e <- min(s + batch_size - 1, n)
        missions[s:e]
      })
    },

    # Run a batch of missions with fork-based parallelism
    run_batch = function(missions, model) {
      if (length(missions) == 0) return(list())

      # Windows: sequential fallback
      if (.Platform$OS.type == "windows" || length(missions) == 1) {
        results <- lapply(missions, function(m) {
          tryCatch(
            {
              m$run(model = model)
              m
            },
            error = function(e) {
              m$status <- "failed"
              m
            }
          )
        })
        return(results)
      }

      # Unix: parallel fork via parallel::mclapply
      n_cores <- mission_cores(length(missions))

      parallel::mclapply(missions, function(m) {
        tryCatch(
          {
            m$run(model = model)
            m
          },
          error = function(e) {
            m$status <- "failed"
            m
          }
        )
      }, mc.cores = n_cores, mc.preschedule = FALSE)
    }
  )
)

# mclapply may return NULL or a try-error for a lost process. Keep the
# submitted identity in the same slot so failures remain visible in status().
collect_mission_batch <- function(batch, results) {
  lapply(seq_along(batch), function(i) {
    original <- batch[[i]]
    result <- if (i <= length(results)) results[[i]]
    if (inherits(result, "Mission") && identical(result$id, original$id) &&
        (identical(result$status, "succeeded") || identical(result$status, "failed"))) {
      return(result)
    }
    original$status <- "failed"
    for (step in original$steps) {
      if (step$status %in% c("pending", "running", "retrying")) {
        step$status <- "blocked"
      }
    }
    original$audit_log <- c(original$audit_log, list(list(
      event = "batch_failure", timestamp = Sys.time(),
      error_message = "Batch worker returned no confirmed mission result."
    )))
    original
  })
}

#' @title Create a Mission Orchestrator
#' @description
#' Factory function to create a MissionOrchestrator.
#' @param max_concurrent Maximum simultaneous missions. Default 3.
#' @param model Optional default model for all missions.
#' @param session Optional shared SharedSession.
#' @return A MissionOrchestrator object.
#' @export
#' @examples
#' \donttest{
#' if (interactive()) {
#'   orchestrator <- create_mission_orchestrator(max_concurrent = 5, model = "openai:gpt-4o")
#'
#'   orchestrator$submit(create_mission("Task A", executor = agent_a))
#'   orchestrator$submit(create_mission("Task B", executor = agent_b))
#'   orchestrator$submit(create_mission("Task C", executor = agent_c))
#'
#'   results <- orchestrator$run_all()
#'   print(orchestrator$status())
#' }
#' }
create_mission_orchestrator <- function(max_concurrent = 3,
                                        model = NULL,
                                        session = NULL) {
  MissionOrchestrator$new(
    max_concurrent = max_concurrent,
    model          = model,
    session        = session
  )
}

# Null-coalescing operator (if not already defined)
if (!exists("%||%")) {
  `%||%` <- function(x, y) if (is.null(x)) y else x
}
