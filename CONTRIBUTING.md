# Contributing to Supabase ETL

Bug fixes are welcome from everyone, including first-time contributors.
Follow the [Supabase Code of Conduct](https://github.com/supabase/.github/blob/main/CODE_OF_CONDUCT.md).

## Choose what to work on

- **Open a PR directly for a focused fix.** Examples include a fix for a
  reproducible bug, a regression test, or a correction to misleading
  documentation or a broken example. An issue is optional. Search
  [open issues](https://github.com/supabase/etl/issues) and
  [PRs](https://github.com/supabase/etl/pulls) for existing work first.
- **Agree on non-trivial changes before implementing them.** Get explicit
  maintainer agreement on scope and approach for non-trivial changes, including
  new features or extensions, new destinations, and substantial design changes.
  The same applies to fixes that change a public API, configuration contract, or
  replication guarantee, or that require a broad refactor. Use an existing issue or
  [open a change proposal](https://github.com/supabase/etl/issues/new?template=change-proposal.yml).
  Link the maintainer's agreement in the PR, including for drafts. The team
  prioritizes this work against its roadmap.
- **Start with a report if you have a problem to share.** Use
  [the bug report form](https://github.com/supabase/etl/issues/new?template=bug-report.yml)
  for non-sensitive bugs. Follow the [security policy](SECURITY.md) for suspected
  vulnerabilities.

## Prepare your PR

Keep each PR focused on one problem and review the entire diff. Explain what
causes the problem, how your change addresses it, and which checks you ran and
what they showed. For fixes to runtime behavior, include a focused regression
test. See the [development guide](DEVELOPMENT.md) for setup and checks.

You are responsible for understanding and testing everything you submit,
regardless of the tools you use. Be ready to explain your choices, respond to
review feedback, and help with follow-up questions about your change after
merge.

## How we triage PRs

Maintainers close PRs that disregard these guidelines with a link to this
guide. We may ask for clarification on an otherwise in-scope PR. If the
author cannot explain the change or show how they verified it, we close the PR.

Contributions are licensed under the repository's [Apache 2.0 license](LICENSE).
