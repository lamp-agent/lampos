# Security policy

Report suspected tenant isolation, credential exposure or sandbox boundary issues privately. Use the repository's Security tab and private vulnerability reporting once maintainers enable it. If unavailable, request a private reporting channel from a maintainer without including sensitive details in a public issue. Include the affected revision, deployment mode, impact and minimal sanitized evidence.

Maintainers triage privately, coordinate a fix and publish an advisory with affected and patched versions. Model credentials and OAuth wrapping keys belong strictly to server-side environment variables or secret management (KMS/Vault), and all stream/sandbox tokens must remain tenant-scoped and short-lived.
