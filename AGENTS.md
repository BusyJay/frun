# Contributing to frun

## Language

Write documentation, code comments, and commit messages in English.

## Project priorities

Memory safety, soundness, and correctness are mandatory. Within those
constraints, optimize for performance first. Use repeatable benchmarks to
support design decisions and performance claims. Document and validate
the invariants of unsafe code, including how callers uphold them.

Build on standard Rust `async`/`.await`, `Future`, and `Waker`. The multi-threaded
scheduler must support work stealing. Preserve portability across operating
systems and CPU architectures by isolating platform-specific optimizations.

## Feature design

Discuss each feature with the maintainer and record the agreed design in
`rfcs/` before implementation. Routine bug fixes can proceed without an RFC.

Use the [RFC template](rfcs/0000-template.md) and the next available four-digit
number in `NNNN-short-title.md`. Keep each RFC focused on one decision.
Briefly explain any inapplicable sections. Merging an RFC into `main` accepts
it. Do not maintain a separate status field.

## Rust toolchains

The default build and tests must pass on the latest stable Rust. Keep nightly
experiments and optimizations opt-in. Test each optional path with its
intended toolchain.

## Tests and benchmarks

- Cover each change with focused tests. Reuse existing tests when they catch
  the regression. For bug fixes, demonstrate the failure before applying the
  fix whenever feasible.
- Verify the build and run relevant tests on the latest stable Rust. List
  checks and explain omissions in the PR description or commit body. Edits
  that leave behavior unchanged, such as typo fixes, need no new tests.
- Benchmark performance changes against the base revision on the same
  hardware and workload. Keep release settings and the toolchain identical
  unless one of them is the variable under study. Repeat measurements to
  distinguish regressions from noise.
- Record commands, environment, workload, and before/after results in the
  PR description or commit body. Review any measured regression with the
  maintainer before merging. Identify affected workloads and explain the
  benefit that warrants the cost.

## Fix the root cause

Reproduce and diagnose failures. Keep failing tests and checks in place
during investigation. If the cause remains unclear, share reproduction
steps, evidence, and hypotheses with the maintainer and agree on the next
step before applying a fix.

## Commits and merges

Sign off and cryptographically sign every commit, including the final
squash commit. Use `git commit -s -S` with a signing key registered on
GitHub. The lowercase flag adds a `Signed-off-by` trailer. The uppercase
flag signs the commit. Include a single-line `Signed-off-by` trailer
matching the committer's name and email exactly. For verified GitHub
web commits, use the author's name and email. Keep other contributors'
sign-offs as additional trailers.

Unless the maintainer explicitly specifies otherwise, squash each pull
request into one commit on `main`. Check the final message for the
appropriate sign-offs before merging. When merging locally, use
`git merge --squash <branch>` followed by `git commit -s -S`.

## Commit messages

Follow [Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0/)
and the [Linux kernel patch guidelines](https://docs.kernel.org/process/submitting-patches.html#the-canonical-patch-format).

- Keep each commit focused on one logical change. Use an imperative subject
  of at most 75 characters, including the type and optional scope.
- Wrap the body at 75 columns. Explain the change, motivation, and any
  user-visible effects or trade-offs.
- Keep trailers such as `Fixes:` on a single line. Mark breaking changes
  with `!` or a `BREAKING CHANGE:` footer and describe the migration.
