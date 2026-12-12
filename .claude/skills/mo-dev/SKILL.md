---
name: mo-dev
description: Develop and validate MatrixOne kernel changes. Use for design and performance review, correctness and lifecycle fixes, UT/BVT design, flaky tests and hangs, planner regressions, CGo or GPU builds, pipeline changes and index plugins.
metadata:
  project: matrixone
  repository: matrixorigin/matrixone
  language: go
  cgo: true
---

# MatrixOne development

Read and follow the repository's [shared mo-dev instructions](../../../.agents/skills/mo-dev/SKILL.md).
Open the linked file directly and resolve its references from that directory.
Run repository commands from the MatrixOne root. Load only the domain guides
triggered by the task.

For `/mo-dev`, keep the user's scope, base and validation constraints. A
diagnosis request ends with the evidence and cause. For implementation, use
the shared change map through [pre-push review](../mo-self-review/SKILL.md).
