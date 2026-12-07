# Releasing

Camus ships one image, `ghcr.io/nidheesh-m-vakharia/camus`, on three channels.
Every tag is a manifest list for `linux/amd64` and `linux/arm64`, each built
on a native runner by `.github/workflows/image.yml`.

| Channel | Tag | When | From |
| --- | --- | --- | --- |
| Nightly | `:nightly`, `:nightly-YYYYMMDD` | Each night, once the ecosystem suite passes | `dev` |
| Beta | `:beta`, `:X.Y.Z-beta.N` | A `vX.Y.Z-beta.N` tag is pushed | The tagged commit |
| Release | `:latest`, `:X.Y.Z`, `:X.Y` | A `vX.Y.Z` tag is pushed | The tagged commit |

A failed night publishes nothing, so `:nightly` stays at the last build that
passed. Every push to `main` also publishes `:main` and `:<commit sha>`, but
`:latest` only ever moves with a release.

## Cutting a beta or a release

1. Set `version` in `crates/broker/Cargo.toml` to `X.Y.Z` and merge it.
2. Tag the commit and push the tag:

   ```sh
   git tag v0.2.0-beta.1   # or v0.2.0 for a release
   git push origin v0.2.0-beta.1
   ```

`release.yml` checks that the tag matches the crate version, builds and pushes
the image, and creates the GitHub release with generated notes. A beta is
marked as a pre-release. A tag that isn't `vX.Y.Z` or `vX.Y.Z-beta.N`, or
doesn't match the crate version, fails before anything is published.

## Which channel to deploy

Production runs `:latest`. Staging or a canary can run `:beta`, and `:nightly`
is for trying what is on `dev`. Pin `:X.Y.Z` when a deploy must not move on
its own.
