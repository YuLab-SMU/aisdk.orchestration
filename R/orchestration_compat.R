#' @title Create Orchestration Flow (Compatibility Wrapper)
#' @description
#' Creates an orchestration flow using [create_flow()]. Provided for backward
#' compatibility with the earlier `create_orchestration()` API.
#' @param session A session object.
#' @param model The default model ID.
#' @param registry Optional AgentRegistry.
#' @param max_depth Maximum delegation depth. Default 5.
#' @param max_steps_per_agent Maximum ReAct steps per agent. Default 10.
#' @param ... Additional arguments passed to [create_flow()].
#' @return A Flow object.
#' @export
create_orchestration <- function(session,
                                 model,
                                 registry = NULL,
                                 max_depth = 5,
                                 max_steps_per_agent = 10,
                                 ...) {
  create_flow(
    session = session,
    model = model,
    registry = registry,
    max_depth = max_depth,
    max_steps_per_agent = max_steps_per_agent,
    enable_guardrails = TRUE,
    ...
  )
}
