# Contributing to Supabase ETL

Focused fixes are welcome from everyone, including first-time contributors.
Follow the [Supabase Code of Conduct](https://github.com/supabase/.github/blob/main/CODE_OF_CONDUCT.md).

## Choose what to work on

- **Open a PR directly for a small fix.** Examples include a localized fix
  for a reproducible bug, a regression test for a known bug, or a correction to
  misleading documentation or a broken example. An issue is optional. Search
  [open issues](https://github.com/supabase/etl/issues) and
  [PRs](https://github.com/supabase/etl/pulls) for existing work first.
- **Agree on larger work before implementing it.** New features or destinations,
  public API or config changes, changes to replication or durability semantics,
  broad refactors, rewrites, and speculative optimizations need explicit
  maintainer agreement on the scope and approach. Use the existing issue or
  [open a change proposal](https://github.com/supabase/etl/issues/new?template=change-proposal.yml).
  Link the maintainer's agreement in the PR, including for drafts. The team
  prioritizes this work against its roadmap.
- **Start with a report if you have a problem to share.** Use
  [the bug report form](https://github.com/supabase/etl/issues/new?template=bug-report.yml)
  for non-sensitive bugs. Follow the [security policy](SECURITY.md) for suspected
  vulnerabilities.

Keep each PR focused on one problem. Keep unrelated cleanup out of the diff.
See the [development guide](DEVELOPMENT.md) for setup and checks. For fixes to
runtime behavior, include a focused regression test. In the PR, explain the
problem, why the change addresses it, and which checks you ran and their results.
Call out any relevant checks you could not run.

## AI assistance

You are responsible for every change and claim you submit. Review the entire
diff, verify any generated output yourself, and be ready to explain how the
change works. Write a concise PR description that reflects your own
understanding and report only checks you actually ran.

Disclose substantial AI assistance in the PR description. Name the tool and
say what it helped with, such as code, tests, documentation, or drafting the PR
description. Routine autocomplete, spelling fixes, and translation are exempt.
Unreviewed AI output and unattended submissions are grounds for closing a PR.

## How we triage PRs

Maintainers may close unsolicited large changes without a code review and
point the author to the proposal process. For an in-scope PR, maintainers can
ask for missing reproduction or verification details before reviewing the
code. Maintainers may close submissions that lack evidence of verification
or whose authors cannot explain the change. These standards apply regardless
of which tools the author used.

Contributions are licensed under the repository's [Apache 2.0 license](LICENSE).
