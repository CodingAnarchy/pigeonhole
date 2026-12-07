### Added
- A replica can hold its primary's external prepares, and a promote turns them into real in-doubt prepares (D335 PR 4a, D338, #2149). This is hidden library API (`__unstable-replicated-prepares`) for `phdb serve`'s replicas, so their spanning transactions can be covered.
  - A feed opted in delivers each in-doubt share and each abort to a replica's follower.
  - The replica keeps each share as an inert row until it's decided or aborted.
  - A promote converts the rows that are left; a crash part way is finished at the next writable open.
  - A replica file left mid-promote needs a 1.4.0 or later build to finish.
