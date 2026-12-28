# 0006: Quarantine bulletins that can't be read; never guess

## Context
ZamStats' PDF layout changes over the years (table numbers, title wording, dashes, tables
split over two pages). A parser that guesses would load wrong numbers silently.

## Decision
- The parser checks every table before loading it: all 13 groups present, weights add up to
  1000, every rate believable. Anything else raises `ParseError`.
- Failures are recorded in `raw.document_parses` with the reason and the parser version, and
  the other bulletins still load.
- Failures are retried only when `PARSER_VERSION` changes (or with `parse --retry-failed`).
  Retrying them every run cost 77 seconds a day for nothing.

## Consequences
- 58 of 65 real bulletins load (October 2021 to October 2026 tables); 7 older ones wait in
  quarantine with a clear reason. Better a known gap than unknown wrong numbers.
