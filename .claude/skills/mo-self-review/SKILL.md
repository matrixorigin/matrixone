---
name: mo-self-review
description: Review MatrixOne changes before push or PR updates. Check the full diff, unhappy paths, ownership, concurrency, test quality and flakiness. Use for self-review and follow-up reviews of fixes.
metadata:
  project: matrixone
  repository: matrixorigin/matrixone
  language: go
---

# MatrixOne review

Read and follow the [shared mo-self-review instructions](../../../.agents/skills/mo-self-review/SKILL.md).
Open the file directly and resolve its references from that directory.
Use its target resolution, self-review and external review modes, evidence
rules and decision criteria. For `docs` or `help`, describe the workflow only.

When the user explicitly invokes `/mo-self-review [target]` or this skill
through the Skill tool, pass through the target, focus and exclusions. If
available and allowed, run the code-review workflow at high depth for
discovery on that same range. Do not launch it from background guidance.
If unavailable, perform the review directly.

Verify candidates against the source, including any group of findings
dismissed on the same assumption. Return one decision using the shared
change map. Submit a GitHub review only when authorized.
