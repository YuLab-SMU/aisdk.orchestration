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

## Usage

```r
library(aisdk)
library(aisdk.orchestration)

mission <- create_mission(goal = "Analyze the dataset and write a report")
# mission$run() ...
```
