# Changelog

## 0.2.0

Rewritten keys now get new versions, and replicas that stop syncing are reported.

- The version was the entry count, so a rewritten key kept its version and was never synced again.
- `sync_lag` now counts writes since the last sync.
- A stale value is `Lagging`, not `Diverged`.
- `repair` also drops keys the primary does not have.
- An unknown replica index no longer panics.
- Licence is MIT, matching the LICENSE file.
