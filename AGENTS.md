# Agent Guidance

Before changing this repository, read [docs/agent-descriptor.md](docs/agent-descriptor.md). It contains the repository map, required supporting guidance, and the expected validation workflow.

The following documents are mandatory when their subject is in scope:

- [docs/coding-guide.md](docs/coding-guide.md) for every code change.
- [docs/logging-guidance.md](docs/logging-guidance.md) when adding or changing logging, error handling, REST operations, storage operations, or background processing.
- [docs/security.md](docs/security.md) when changing authentication, authorization, sessions, cryptography, REST or console endpoints, configuration, persistence paths, or user-controlled input.

Keep changes focused, preserve public API and on-disk compatibility unless the task explicitly changes them, and never modify unrelated user work merely to make a diff cleaner.
