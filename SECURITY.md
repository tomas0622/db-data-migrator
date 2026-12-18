# Security Policy

## Reporting a Vulnerability

If you discover a security vulnerability in `db-data-migrator` (especially related to credential handling, SQL injection, or API exposure), please **do not** open a public GitHub Issue.

Instead, report it privately via **GitHub Security Advisories** (*Security* → *Advisories* → *Report a vulnerability* on this repository) so it can be reviewed and patched before public disclosure.

## Credential Handling Design

- Database credentials are kept exclusively in volatile memory (`pydantic.SecretStr`) and masked (`***`) in logs and SSE streams.
- When reporting bugs, always redact any real hostnames, database names, usernames, or connection strings.
