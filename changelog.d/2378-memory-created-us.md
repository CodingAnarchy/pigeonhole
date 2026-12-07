### Added
- `pigeonhole-memory`: `Memory::created_us(us)` sets a memory's creation time instead of the wall clock at the write, so an import or a migration keeps each memory's age for recall's recency, `max_age` forgetting and consolidation (ICR 0151, #2378). A merge into an existing memory keeps that memory's time.
