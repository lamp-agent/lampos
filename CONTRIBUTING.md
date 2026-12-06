# Contributing

Describe the user-visible change and its acceptance criteria in the pull request. Read AGENTS.md before changing package dependencies or storage invariants. Keep API and migration changes reviewable together. Include regression coverage for changed behavior and record incompatible architecture decisions in docs/adr.

With Go 1.24+ and a C compiler available, run `go fmt ./...`, `go mod tidy`, `make build`, `make test` and `make lint`. For database changes, apply and roll back the numbered migrations on a disposable PostgreSQL 17 instance with pgvector. For UI work run the commands in web/README.md. Contributions use the repository's Apache License 2.0.
