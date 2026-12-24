# AGENTS.md

Repository-wide conventions for F1 Telemetry Intelligence Platform. Follow these rules when writing or editing Python code, comments, docstrings, CLI help text, configuration files, tests, README files, technical documentation, commit messages, and pull request descriptions.

If a future task asks for a different style, follow that explicit instruction for that task while keeping the rest of these conventions.

## Writing Style

Write like a developer who built, ran, and understands the project. Keep text direct, clear, and technically accurate.

Avoid:
- Marketing language and filler adjectives (`powerful`, `robust`, `seamless`, `cutting-edge`, `portfolio-grade`, `production-ready` unless verified).
- Generic openings (such as "In today's data-driven world").
- Repeating the same explanation in multiple sections.
- Excessive headings or deeply nested bullet lists.
- Decorative separator lines made from repeated characters.
- Unnecessary em dashes and overly stylized punctuation. Use plain commas, colons, or separate sentences instead.
- Generic closing summaries that restate what was already written.

## README Conventions

Cover what a maintainer or user actually needs:
- What the project does and why it exists.
- How the current implementation works (add diagrams or examples only when they clarify something).
- Dependencies and tools actually used right now.
- Executable, verified setup and run commands.
- How to reproduce outputs.
- Known limitations and planned work, kept clearly separate.

Do not describe planned features as if they are implemented. Do not add empty or padded sections.

## Code Comments and Docstrings

Keep comments minimal and focused on why, not what.

Good:
```python
# OpenF1 returns HTTP 404 when a time window contains no rows.
# Keep the raw payload untouched so schema normalization can happen later.
```

Avoid:
```python
# Import pandas
import pandas as pd

# Iterate through rows
for row in rows:
```

Do not add decorative banners or section divider comments.

Use short docstrings on public functions, classes, and non-obvious behavior. Keep CLI help text concise and factual.

## Technical Documentation

- Explain real engineering decisions and trade-offs (for example, why Parquet is used and what trade-off embedding metadata introduces).
- Separate implemented behavior, current limitations, and planned work.
- Use real command output and verified schemas rather than invented examples.
- Do not include local machine paths, personal email addresses, tokens, or account-specific details in public docs or package metadata.

## Git Commit Conventions

Write short, natural, specific commit titles describing the actual change. Generally keep titles under 70 characters.

Good:
- `Add OpenF1 ingestion client`
- `Normalize telemetry timestamps`
- `Handle empty OpenF1 time windows`
- `Add Parquet storage tests`
- `Document project writing conventions`

Avoid:
- Prefixes like `feat:`, `fix:`, or `chore:` unless the repo later adopts them intentionally.
- Vague titles such as `Updated project`, `Major improvements`, or `Implement milestone`.
- Long AI-style bulleted descriptions of minor edits.
- Claiming changes that are not in the diff.
- Amending or rewriting commits that have already been pushed.

## Scope Discipline

- Do not modify working application logic or generated datasets during documentation-only tasks.
- Do not create empty or purely cosmetic commits.
