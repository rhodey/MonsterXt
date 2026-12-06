# MonsterXt

These notes guide review of the Node.js sources in `src/`, grouped by source file.
Each function of moderate complexity has a brief summary of what it does and a
findings section for open, deferred, or accepted limitations.

Trivial helpers and export-only modules are omitted. Nested callbacks are covered
by their enclosing function; declarations are covered with their implementation.
