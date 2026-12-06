## Summary
Briefly describe what this PR changes and why.

## Changes
- 

## Verification
- [ ] `go vet ./...`
- [ ] `go test -race ./internal/archtest`
- [ ] Relevant unit / integration tests pass
- [ ] Web `npm run typecheck && npm run build` (if `web/` touched)
- [ ] Docs / migrations updated (if applicable)

## Architecture & Security Notes
- Does this change introduce new cross-package imports (`docs/ARCHITECTURE_PACKAGE_GRAPH.md`)?
- Does this touch tenant isolation, IFC tainting, sandbox egress, or credential handling?
