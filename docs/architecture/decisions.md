# Publication boundary
One date is one complete replacement snapshot in Malaysia local time. Each source version has a content address. A run binds those addresses to a date and attempt ID. Keep history outside the active marts. Publish facts and exceptions together in one DuckDB transaction under a single writer lock. Readers see the last committed result after failure. This trades intra-day latency for simple correction semantics. Never use the event high-water mark alone to exclude corrections.

Use integer sen throughout. Compare cardinality and sums independently per payment before rolling up. Distinct payout references for one payment survive deduplication. A replay of identical source bytes reuses storage while still creating audit evidence.
