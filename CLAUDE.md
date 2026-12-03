# Project instructions

## Git attribution

When I ask you to commit, push to GitHub, or open a pull request, use the repository's existing Git identity. Never add Claude, Claude Code, or Anthropic as an author or co-author. Never add a Claude Co-Authored-By trailer or generated-by attribution to commits or pull requests. Preserve legitimate human attribution. Before pushing, check the outgoing commits for Claude attribution. If an existing commit has it, tell me which commit and ask before rewriting history.

## Project conventions

- The behavioral contract is `docs/broker-contract.md`. Implementation and tests must follow it. Do not replace or silently reinterpret it.
- Terminology follows the contract's glossary. "Acknowledged" and "complete" are broker terms: they mean a queue copy's completion is durably recorded. A worker finishing its own work (for example, the demo export handler writing a CSV) is **not** an acknowledgement. Name that event for what it is (for example "export written") in logs, types and UI.
- Business data (the `report.requested` fixture and its `jobId`) stays independent of broker message IDs, delivery IDs, routing, and connection state.
- Package manager: pnpm workspaces, one root lockfile. Scripts must work in Windows PowerShell and on Linux.
- Do not add dependencies, classes or SDK methods ahead of the milestone that needs them.
