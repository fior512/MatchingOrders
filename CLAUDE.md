# Style rules for any LLM/agent working in this repo

These rules are not optional. Apply to code comments, markdown docs, and
commit messages.

## Comments

- Terse, human-note style. Not AI-verbose.
- State the WHY (a constraint, a bug, a non-obvious reason). Never state
  the WHAT - the code already says that.
- No multi-paragraph comment blocks. 1-3 lines max.
- ASCII only. No em-dash, no smart quotes, no unicode arrows/bullets.
  Use a plain hyphen `-` for a dash.

## Markdown docs (PERFORMANCE.md, BENCH.md, README.md, etc)

- Benchmark results go in a markdown table. Never prose. Columns:
  what was tried, why, result, kept or not.
- No storytelling ("this closes the loop on...", "read this honestly
  as..."). State the fact and stop.
- No question/answer or conversational format ("is X a solution? no,
  because..."). State the finding directly.
- 1 short sentence per point. No sentence should need a semicolon or
  3 commas to hold together - split it or cut it.
- ASCII only. Type a plain hyphen `-` for a dash. Never paste an
  em-dash or en-dash character.
- Wrap prose near 80 chars per line. Markdown renders wrapped text as
  1 paragraph regardless, so this is about the source file being
  readable in a plain terminal/diff, not about rendered output.
- Show only the current/final state. No "originally I tried X, then Y,
  then Z" unless X and Y are genuinely useful context for a reader
  deciding whether to try them again - in which case, 1 line each, not
  a narrative.

## Commit messages

- Never add Co-Authored-By or any AI/model/Anthropic attribution.
- Author is the human user only.
