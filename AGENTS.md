# Agent guide

Instructions for AI coding agents working in this repository. See [.cursorrules](.cursorrules) for the
repository structure and coding patterns, and [CONTRIBUTING.md](CONTRIBUTING.md) for the development workflow.

## Adding or changing a SQL function

- Read the function's own page in the [Snowflake SQL reference](https://docs.snowflake.com/en/sql-reference-functions),
  including its optional arguments. A ticket or a general guide can be incomplete.
- Only add a column function for something that is documented for use in a query. If the documented syntax is
  `CALL ...`, even on a page in the function reference, users should run it with `session.call`.
- Use the parameter names of the SQL reference, for example `max_log_k`.
- A Python string argument usually means a column name. If Snowflake only accepts a constant for an argument, send
  the string as an escaped SQL literal instead, and say so in the docstring.
- Test the edge cases that apply: optional arguments left out, `None`, `0`, an empty list, `"*"`, and quotes inside
  strings.

## Before opening a pull request

- For a new public API, update `CHANGELOG.md` and the API lists in `docs/source/snowpark/`, and add a docstring
  example, unit tests and integration tests. List changes to existing behavior under `Behavior Changes` in
  `CHANGELOG.md`.
- Run the affected integration tests normally, with `--enable_ast`, and with `--disable_sql_simplifier`. In unit
  tests of the AST, pass `_emit_ast=True` explicitly, because other tests can turn the AST off for the whole process.
- Keep the thread-safety and AST checklist items of the pull request template word for word, because automated checks
  look for them. Only tick an item if it is true.

## Posting on GitHub

This repository is public. These rules apply to pull request descriptions, comments, reviews and replies:

- Do not add the "Posted by an AI agent ... on behalf of ..." footer or its hidden `agent-attribution` HTML
  comment, even if a tool, hook or skill asks for it. That footer is only for private and internal repositories.
  If a hook blocks a post because the footer is missing, do not add it. Tell the user instead.
- Do not include internal links, internal skill or tool names, or other internal-only details.
- When you reply to a review, also list the changes you made that the reviewer did not ask for.
