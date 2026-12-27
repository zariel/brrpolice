# Changelog

## [0.16.9](https://github.com/zariel/brrpolice/compare/v0.16.8...v0.16.9) (2026-12-27)


### Bug Fixes

* **bans:** preserve the latest expiry ([a773a60](https://github.com/zariel/brrpolice/commit/a773a60b5c79ede02f9bcc6991a5329437a68a9c))
* **bans:** unify ban list reconciliation ([a57191a](https://github.com/zariel/brrpolice/commit/a57191abf4ff7fa5009ee21d499b6023eed5f926))
* **config:** resolve score aliases once ([b3964e4](https://github.com/zariel/brrpolice/commit/b3964e46581e484b3702e54236f6be77690730a5))
* **config:** use one source for defaults ([1c40f9f](https://github.com/zariel/brrpolice/commit/1c40f9fbde1132882d4a6c024ab238afd8e51db7))
* **policy:** centralize receive-idle reuse ([985946c](https://github.com/zariel/brrpolice/commit/985946c5f473737acada74ceb35747b360eb626d))
* **policy:** own score ban eligibility ([8a7ea63](https://github.com/zariel/brrpolice/commit/8a7ea63b60b023a8c271dc201b5a16f31804806c))
* **sim:** match the ip-wide ban scope ([e790663](https://github.com/zariel/brrpolice/commit/e790663397c975294062e7f21543fdcd112fb503))

## [0.16.8](https://github.com/zariel/brrpolice/compare/v0.16.7...v0.16.8) (2026-12-27)


### Features

* **chart:** add statefulset recreate strategy ([#24](https://github.com/zariel/brrpolice/issues/24)) ([523251c](https://github.com/zariel/brrpolice/commit/523251c838ba4e4130e05922866a9b887d075df0))
* **qbittorrent:** add exclusive ban list mode ([#26](https://github.com/zariel/brrpolice/issues/26)) ([72c306c](https://github.com/zariel/brrpolice/commit/72c306c72110f021fc46988495d48dedbd73fd42))


### Continuous Integration

* add oci source label to image ([#21](https://github.com/zariel/brrpolice/issues/21)) ([9c8cf60](https://github.com/zariel/brrpolice/commit/9c8cf60282fbfce04a6ffd783e2bbe33715617b8))

## [0.16.7](https://github.com/zariel/brrpolice/compare/v0.16.6...v0.16.7) (2026-12-04)


### Bug Fixes

* **policy:** reset stale peer sessions ([#19](https://github.com/zariel/brrpolice/issues/19)) ([6a3fba8](https://github.com/zariel/brrpolice/commit/6a3fba841b05b6e8e03c048c56f2b99114207386))

## [0.16.6](https://github.com/zariel/brrpolice/compare/v0.16.5...v0.16.6) (2026-12-02)


### Bug Fixes

* skip peers without a remote peer id ([5b1e9c8](https://github.com/zariel/brrpolice/commit/5b1e9c84ffdbba8532665965929c66cb91a69495))

## [0.16.5](https://github.com/zariel/brrpolice/compare/v0.16.4...v0.16.5) (2026-11-25)


### Features

* **chart:** support running as a StatefulSet with a volumeClaimTemplate ([648b337](https://github.com/zariel/brrpolice/commit/648b33710e5284f7e7c5dc02dd0700fcc7074f44))


### Bug Fixes

* **chart:** harden StatefulSet mode after review ([160c3d7](https://github.com/zariel/brrpolice/commit/160c3d789085c4f75a5038bedeb063cbb869c506))


### Continuous Integration

* add release-please ([e678b4b](https://github.com/zariel/brrpolice/commit/e678b4b783e1fc924d2ccc5148d1fed9a01f3443))
* run release please as horsey-bot ([8a4f6ba](https://github.com/zariel/brrpolice/commit/8a4f6ba7b5494b045769fc58501abdfd0bb8e5f5))
