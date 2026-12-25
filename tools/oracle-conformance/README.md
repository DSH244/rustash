# Oracle Conformance Harness

Runs `rustash` side-by-side against the official Upstash QStash local development Go binary
(`@upstash/qstash-cli dev`) using the same credentials and a shared local HTTP sink.

## Prerequisites

- Built `rustash` binary (`cargo build --release --locked`), or set `RUSTASH_BIN`.
- Official QStash CLI dev binary fetched via `npx -y @upstash/qstash-cli --version`, or set `QSTASH_BIN`.

## Usage

```sh
node tools/oracle-conformance/run.mjs
```

Exit codes:
- `0`: all strict conformance checks passed.
- `1`: one or more strict conformance checks diverged from the Oracle.
- `2`: harness error (missing binary or startup failure).

## Scope

The script verifies 20 endpoint/protocol families directly against the running Oracle and
prints a transparent list of intentional supersets (legacy `/v1/*`, unauthenticated `/v2/health`,
blocking URL credentials, `Idempotency-Key` alias, plural `headers` redact alias, bare-integer
`Upstash-Delay`, additive DLQ fields) and known `qstash-cli 2.44.2` dev-mode quirks (`lag: -2`,
`notify.workflowRunId`).
