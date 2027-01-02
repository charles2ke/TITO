# Changelog

This project follows [Semantic Versioning](https://semver.org/). The public API
is what `tito/__init__.py` exports, with its public attributes and methods.
Error message wording, `repr()` output and names starting with `_` are not part
of it. While the version is `0.x`, a minor release may contain breaking changes
(listed under **Changed**); patch releases never do. From `1.0.0`, breaking
changes require a major release.

## 0.2.0 - unreleased

First version prepared for PyPI, as the distribution `tito-queue` (the name
`tito` belongs to an unrelated project). The import is still `tito`.

### Added

- `AsyncTitoQueue`.
- Bounded capacity (`maxsize`, `max_members`) with reject, block and timeout
  admission.
- Per-group `ttl` with `on_expire` and `expire()`.
- `close()` with optional draining.
- `priority` with `aging_interval`.
- Opt-in k-of-n `quorum`.
- `on_event` hook and `metrics()`.
- `snapshot()` and `restore()`.
- Generic type parameters: `TitoQueue[MemberT, GroupIdT]`.

### Changed

- The distribution was renamed from `tito` to `tito-queue`. Uninstall an
  earlier GitHub install first: `pip uninstall tito`.

## 0.1.0

- Initial version, installable from GitHub.
