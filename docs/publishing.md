# Publishing (maintainers)

The version is written only in `Cargo.toml`. Pushing a `v*` tag builds four
platforms and publishes a GitHub Release; crates.io and npm are gated by
repository variables, so a tag cannot go red while the account-side setup is
still missing.

| Job | Output | Repository variable |
|---|---|---|
| `build` | GitHub Release: 4 tarballs + sha256 | — |
| `crates` | `buslet` on crates.io | `CRATES_PUBLISH=true` |
| `npm` | `@wusende/buslet` on npm (one package, 4 bundled binaries) | `NPM_PUBLISH=true` |

Platforms: Linux x86_64 (glibc 2.35+), Linux arm64 (glibc 2.39+), macOS x86_64
and macOS arm64. Windows and musl are not supported; the npm launcher tells the
user to `cargo install buslet` instead.

## install.sh

The one-line installer at the repository root downloads the release tarball and
its `.sha256` for the host platform, verifies the checksum and runs the binary
before replacing an existing install; it then runs `bus init` and
`bus skill install`. It is fetched from `main`
(`https://raw.githubusercontent.com/wusende/buslet/main/install.sh`), so land
installer changes on `main` before pointing users at them. `BUSLET_RELEASE_BASE`
selects a mirror for it as well.

## One-time setup (account holder only)

### crates.io

1. Create/log in to a crates.io account and verify the email.
2. Create an API token for the first upload, then publish manually:

   ```bash
   cargo login <token>          # once per machine
   cargo publish --locked       # first publish only
   ```

3. Open the crate's **Settings → Trusted Publishing → Add** and enter:

   | Field | Value |
   |---|---|
   | Repository owner | `wusende` |
   | Repository name | `buslet` |
   | Workflow filename | `release.yml` |
   | Environment | *(leave empty)* |

4. Repository **Settings → Variables → Actions** → add `CRATES_PUBLISH = true`.

Trusted Publishing only works for an existing crate, which is why the first
upload is manual. The workflow checks the tag against `Cargo.toml`, skips a
version already on crates.io, and exchanges an OIDC token for a short-lived
publish token — no long-lived `CARGO_REGISTRY_TOKEN` is stored in GitHub.

### npm

1. Create/log in to an npm account, verify the email and enable 2FA.
2. Build/stage the package (the first time, from the GitHub Release assets):

   ```bash
   bash scripts/npm-pack.sh
   bash scripts/npm-publish.sh --dry-run
   bash scripts/npm-publish.sh --otp 123456
   ```

   The package is scoped because the registry rejects unscoped `buslet` as too
   similar to the existing `buble` package. If `github.com` is unreachable, add
   a mirror prefix: `BUSLET_RELEASE_BASE=https://gh-proxy.com bash scripts/npm-pack.sh`.

   A brand-new npm account may put the package into a `0.0.0-stage` review
   state; approve it on npmjs.com (Staged Packages) before continuing.

3. On npmjs.com → `@wusende/buslet` → **Settings → Trusted publishing → Add**:

   | Field | Value |
   |---|---|
   | Provider | GitHub Actions |
   | Organization or user | `wusende` |
   | Repository | `buslet` |
   | Workflow filename | `release.yml` |

   Then set Publishing access to “Require two-factor authentication and
   disallow tokens”.

4. Repository **Settings → Variables → Actions** → add `NPM_PUBLISH = true`.

### GitHub

- Repository **Settings → Actions → General → Workflow permissions**: allow
  `contents: write` (the release job creates the GitHub Release).
- The workflow itself declares `contents: write` and `id-token: write`; if
  branch/tag protection blocks the token, the release job will fail before
  anything is published.

## Every release

```bash
# 1. bump Cargo.toml, npm/buslet/package.json, add a CHANGELOG section
#    (the CI check fails if the npm manifest disagrees with Cargo.toml)
# 2. commit and push
git tag vX.Y.Z
git push origin vX.Y.Z
```

The tag build creates the GitHub Release with the CHANGELOG section as its
body. When both variables are enabled, the same tag publishes crates.io and
npm. Re-running a failed job is safe: already-published crates and npm
versions are skipped.

The first release after enabling this workflow should be a **new** tag (for
example `v0.5.2`); `v0.5.1` predates the release workflow and has no assets.
For that first tag, keep the variables unset, let the build create the assets,
then run the two manual publishes above and enable the variables for the next
tag.
