# Phase 0 — Source and baseline audit

## Objective
Establish a reproducible C reference build and freeze the exact upstream source revision before implementing storage or SQL semantics.

## Tasks
- [ ] Clone the official SQLite source mirror into `upstream/sqlite`.
- [ ] Record the exact commit in `upstream/UPSTREAM_REVISION`.
- [ ] Build the upstream library and CLI with a documented configuration.
- [ ] Run upstream tests available in the checkout; record skipped suites and dependencies.
- [ ] Inventory canonical source files versus generated files.
- [ ] Build include/call/dependency maps for target modules.
- [ ] Capture baseline SQL outputs, errors, transactions, and database-file fixtures.
- [ ] Record compiler, OS, architecture, flags, and build versions.

## Acceptance gate
Phase 0 is complete only when the upstream revision is pinned, the C reference engine builds, baseline tests have a recorded result, and fixture provenance is documented. No Rust subsystem migration begins before this gate.

## Environment blocker observed
The current execution container has GCC and Git but no `rustc` or `cargo`; outbound DNS/network access is unavailable, so the upstream clone could not be completed. Do not mark build/test tasks complete until rerun in a toolchain-enabled environment.
