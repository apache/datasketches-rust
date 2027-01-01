<!--
    Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.
-->

# Release Process for Rust Components

Apache Trusted Releases (ATR) stages the source archive for the DataSketches PMC vote and publishes the approved revision to the Apache distribution repository. GitHub Actions builds and signs the source ZIP for ATR via [release-compose.yml](.github/workflows/release-compose.yml) and publishes crates.io pre-releases and final packages via [release.yml](.github/workflows/release.yml) using crates.io Trusted Publishing. Both signing and crates.io publication require manual approval in the `release` GitHub environment.

## Release terminology and variables

The release process uses:

- `release_version`: the final version proposed for release (`X.Y.Z`).
- `previous_release_version`: the final version superseded by this release (`A.B.C`).
- `rc_version`: the release candidate and voting round suffix, such as `rc.1`.
- `release_candidate_version`: the immutable Git tag for the voting round, formed as `${release_version}-${rc_version}`.
- `artifact_name`: the final-version source ZIP name (`apache-datasketches-rust-${release_version}-src.zip`). Each new RC for the same version produces a new ATR draft revision.

Set the release-specific values once in the shell used for the release. Replace every placeholder before continuing:

```bash
set -euo pipefail

release_version="X.Y.Z"
previous_release_version="A.B.C"
rc_version="rc.N"
signing_key_fingerprint="2F972250FC0A6118418834C1E255DED084E7F910"

if [[ ! "$release_version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  echo "invalid release_version: $release_version" >&2
  exit 1
fi
if [[ ! "$previous_release_version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  echo "invalid previous_release_version: $previous_release_version" >&2
  exit 1
fi
if [[ ! "$rc_version" =~ ^rc\.[1-9][0-9]*$ ]]; then
  echo "invalid rc_version: $rc_version" >&2
  exit 1
fi
if [[ "$release_version" == "$previous_release_version" ]]; then
  echo "release and previous release versions must differ" >&2
  exit 1
fi

rc_number="${rc_version#rc.}"
release_candidate_version="${release_version}-${rc_version}"
archive_root="apache-datasketches-rust-${release_version}-src"
artifact_name="${archive_root}.zip"
candidate_url="https://releases.apache.org/download/path/datasketches-rust/${release_version}"
dist_release_base_url="https://dist.apache.org/repos/dist/release/datasketches/rust"
```

Run this block again if a later step starts in another shell. Increment `rc_version` and recompute the derived values when preparing another candidate.

## What CI validates

Pull requests targeting `main` run CI checks for:

- Tests on Linux, macOS, and Windows with both the MSRV and stable Rust.
- Linting, formatting, documentation, spelling, and license headers through `cargo x lint`.
- All targets under each individual feature and with all features through `cargo x check`.
- Serialization compatibility tests after preparing the pinned TCK data.
- A locked `Cargo.lock`.

Push the RC tag only after the release-preparation pull request passes CI. [release-compose.yml](.github/workflows/release-compose.yml) also exercises source ZIP packaging on pull requests that modify release configuration, and [release.yml](.github/workflows/release.yml) verifies crates.io dry-run packaging on pull requests that modify it.

## Prerequisites

- An ASF-linked GitHub account with permission to push release tags and start ATR uploads as a DataSketches PMC member or designated release manager.
- A personal OpenPGP code-signing key (listed in the [DataSketches KEYS file](https://downloads.apache.org/datasketches/KEYS)) if signing Git tags, plus Git, GPG, `unzip`, and the tools required by `cargo x lint`.
- A clean checkout of `main`.

### One-time setup for automated signing and publishing

1. **Automated GPG signing key (`INFRA-28751`)**: ASF Infrastructure provisions the project release signing key (`Apache Datasketches Automated Release Signing <private@datasketches.apache.org>`, primary fingerprint `2F972250FC0A6118418834C1E255DED084E7F910`) and populates `GPG_SECRET_KEY` and `SOURCE_SIGNING_FINGERPRINT` (plus `GPG_PASSPHRASE` if applicable) in the `release` GitHub environment. Import the public key into the committee's `KEYS` file (`dist/release/datasketches/KEYS`) and ATR. See [ASF automated release signing](https://infra.apache.org/release-signing.html#automated-release-signing).
2. **ATR Trusted Publishing**: [.asf.yaml](.asf.yaml) synchronizes the ATR project configuration, vote and announcement email templates, `release` GitHub environment, and `release-tags` tag ruleset. In ATR, a PMC member also enables GitHub Actions uploads for the DataSketches committee and confirms the [datasketches-rust project](https://releases.apache.org/projects/datasketches-rust) settings match `.asf.yaml`. See [ATR Trusted Publishing](https://releases.apache.org/docs/trusted-publishing).
3. **crates.io Trusted Publishing**: Configure `datasketches` on crates.io to trust repository `apache/datasketches-rust`, workflow `release.yml`, and environment `release`. See [crates.io Trusted Publishing](https://crates.io/docs/trusted-publishing).

## Step 1: Prepare the release on `main`

Create a release-preparation pull request that:

1. Changes the `datasketches` package version in `datasketches/Cargo.toml` and `Cargo.lock` to the value of `release_version`.
2. Adds a `v${release_version}` section without a date immediately below `Unreleased` in `CHANGELOG.md` and finalizes its user-facing entries.
3. Passes the complete local release checks:

```bash
cargo x prepare-testdata
cargo x lint
cargo x check
cargo x test
package_files="$(cargo package --list -p datasketches)"
printf '%s\n' "$package_files"
grep -Fx LICENSE <<<"$package_files"
grep -Fx NOTICE <<<"$package_files"
cargo publish --dry-run --locked -p datasketches
```

After the pull request is merged, update the local checkout and record the exact commit:

```bash
git switch main
git pull --ff-only origin main
test -z "$(git status --porcelain)"
release_commit="$(git rev-parse HEAD)"
printf 'release_commit=%s\n' "$release_commit"
```

Do not add release changes after creating the release candidate. Fixes require a new candidate.

## Step 2: Tag the release candidate and stage artifacts

Confirm that the release version and changelog are present in the candidate commit, then create and push an annotated (or signed) RC tag:

```bash
grep -F -x "version = \"${release_version}\"" datasketches/Cargo.toml
grep -F -x "## v${release_version}" CHANGELOG.md
cargo metadata --locked --no-deps --format-version 1 >/dev/null
test -z "$(git status --porcelain)"

release_commit="$(git rev-parse HEAD)"
git tag -s "$release_candidate_version" "$release_commit" \
  -m "Release candidate $rc_number for $release_version"
git push origin "$release_candidate_version"
```

Never move or reuse a release candidate tag after it has been pushed. A later commit on `main` does not invalidate an existing candidate by itself.

Pushing the RC tag triggers two workflows:

1. **Compose source release** ([release-compose.yml](.github/workflows/release-compose.yml)): builds the reproducible source ZIP and SHA-512 checksum. Review the tag, commit, and checksum in the workflow summary, then approve the `release` environment deployment to sign the ZIP with the automated project key and upload `apache-datasketches-rust-${release_version}-src.zip`, `.asc`, and `.sha512` to the `datasketches-rust` draft in ATR.
2. **Release** ([release.yml](.github/workflows/release.yml)): validates the tag and dry-run packaging for `datasketches@${release_candidate_version}`. Approve its `release` environment deployment to publish the `datasketches@${release_candidate_version}` convenience pre-release to crates.io. The crates.io pre-release is for community testing only and is not the source artifact submitted for the ASF release vote.

Open [the project in ATR](https://releases.apache.org/projects/datasketches-rust), confirm the draft contains those exact three files and the expected source commit, and record the workflow runs, RC tag, commit, ATR revision, and SHA-512 in the release tracking issue.

## Step 3: Independently reproduce and verify the staged candidate

For every revision proposed for a vote, the release manager must rebuild the source ZIP on trusted hardware under their direct control before calling the vote, as required by [ASF automated release signing](https://infra.apache.org/release-signing.html#automated-release-signing). Other voters are encouraged to run the same independent rebuild and byte-for-byte comparison as an optional verification step. Storing ZIP entries without compression (`-0`) avoids differences between zlib implementations across platforms.

Set `atr_commit` to the full source commit shown for the staged revision in ATR:

```bash
verify_dir="$(mktemp -d)"
verify_gnupg_home="${verify_dir}/gnupg"
verify_cargo_target_dir="${verify_dir}/cargo-target"
atr_commit="<full Git commit recorded in ATR>"
mkdir -m 700 "$verify_gnupg_home"

git clone https://github.com/apache/datasketches-rust.git "$verify_dir/repo"
(
  cd "$verify_dir/repo"
  test "$(git cat-file -t "refs/tags/$release_candidate_version")" = tag
  candidate_commit="$(git rev-parse "refs/tags/${release_candidate_version}^{commit}")"
  test "$candidate_commit" = "$atr_commit"
  TZ=UTC GIT_ATTR_NOSYSTEM=1 git -c core.attributesFile=/dev/null -c core.autocrlf=false -c core.eol=lf \
    archive --format=zip -0 --prefix="$archive_root/" --output="$verify_dir/rebuilt.zip" "$candidate_commit"
)

(
  cd "$verify_dir"
  for file in "$artifact_name" "$artifact_name.asc" "$artifact_name.sha512"; do
    curl --fail --location --remote-name "$candidate_url/$file"
  done
  cmp rebuilt.zip "$artifact_name"
  shasum -a 512 --check "$artifact_name.sha512"
  curl --fail --location --remote-name https://downloads.apache.org/datasketches/KEYS
  gpg --homedir "$verify_gnupg_home" --batch --import KEYS
  gpg --homedir "$verify_gnupg_home" --batch --status-fd 1 --verify "$artifact_name.asc" "$artifact_name" |
    awk -v key="$signing_key_fingerprint" '$2 == "VALIDSIG" && ($3 == key || $NF == key) { valid = 1 } END { exit !valid }'

  unzip -q "$artifact_name"
  cd "$archive_root"
  export CARGO_TARGET_DIR="$verify_cargo_target_dir"

  cargo package --list -p datasketches
  cargo publish --dry-run --locked -p datasketches
  cargo x prepare-testdata
  cargo x lint
  cargo x check
  cargo x test
)
```

Also inspect the extracted archive for `LICENSE`, `NOTICE`, unexpected binary files, and the expected package version, and confirm ATR's automated checks have no unresolved blockers.

## Step 4: Vote and resolve in ATR

1. Open the staged `${release_version}` draft in ATR and start the PMC vote in email mode (`dev@datasketches.apache.org`, minimum 72 hours).
2. Review the vote email rendered from the templates in [.asf.yaml](.asf.yaml), verify the commit, ATR revision, checksums, and signing key fingerprint, and submit the vote. Record the `lists.apache.org` vote thread permalink and ATR vote page in the tracking issue.
3. Cast your own explicit vote with the verification checks performed. A release manager has no implicit `+1`.
4. After at least 72 hours, confirm at least three binding PMC `+1` votes and more binding `+1` than binding `-1` votes. Compare ATR's tally against the mailing-list thread, resolve the vote as `Passed` in ATR, and record the `[RESULT][VOTE]` thread permalink.

If a vote is canceled or fails, record the reason, return the release to Compose in ATR, fix the issue via pull request, increment `rc_version`, and repeat from Step 2 with a new immutable RC tag. Yank a broken crates.io pre-release if leaving it selectable would harm testers.

## Step 5: Publish an approved release

1. **Publish the source distribution through ATR**: In ATR's Finish phase, confirm the destination is `dist/release/datasketches/rust/${release_version}/` and publish the approved revision (or verify automatic publication if enabled). Record the SVN revision and verify that the published ZIP, signature, and checksum match the approved candidate byte for byte:

   ```bash
   for file in "$artifact_name" "$artifact_name.asc" "$artifact_name.sha512"; do
     curl --fail --location "$dist_release_base_url/$release_version/$file" | cmp "$verify_dir/$file" -
   done
   ```

2. **Tag the final release and publish to crates.io**: Create and push the final tag pointing to the exact approved RC commit:

   ```bash
   candidate_commit="$(git rev-parse "${release_candidate_version}^{commit}")"
   git switch --detach "$candidate_commit"
   test -z "$(git status --porcelain)"

   git tag -s "$release_version" "$candidate_commit" \
     -m "Release version $release_version"
   git push origin "$release_version"
   ```

   Approve the `release` environment deployment in **Release** ([release.yml](.github/workflows/release.yml)) to publish `datasketches@${release_version}` to crates.io, then verify `cargo info "datasketches@${release_version}"` and docs.rs.

## Step 6: Update downloads and announce

1. Confirm that the new source archive is live on `downloads.apache.org`:

   ```bash
   curl --fail --head \
     "https://downloads.apache.org/datasketches/rust/${release_version}/${artifact_name}"
   ```

2. Archive the superseded Rust release in ATR if ATR manages it. For an older release published directly to SVN, confirm it is available on `archive.apache.org` before removing its directory from `dist/release`:

   ```bash
   curl --fail --head "https://archive.apache.org/dist/datasketches/rust/${previous_release_version}/"
   svn ls "$dist_release_base_url"
   svn rm "${dist_release_base_url}/${previous_release_version}" \
     -m "Archive old release datasketches-rust $previous_release_version"
   ```

3. Regenerate the website download table only after removing the old release, because the generator includes every Rust version still present in `dist/release`:

   ```bash
   cd /path/to/datasketches-dist-scripts
   ./createDownloadsInclude.sh /absolute/path/to/datasketches-website
   ```

4. Review the generated `_includes/downloadsInclude.txt`, submit the website change, and verify the live download, signature, checksum, and `KEYS` links.
5. Wait at least one hour after the archive appears on `downloads.apache.org`, then use ATR's **Announce** action to send the announcement to `dev@datasketches.apache.org` and `announce@apache.org`. Record the mailing-list thread permalinks.
6. Submit and merge a post-release pull request adding the actual UTC release date to the `v${release_version}` heading in `CHANGELOG.md`, then close the release tracking issue.

## Troubleshooting

### Yank a broken pre-release

```bash
cargo yank --vers "$release_candidate_version" datasketches
```

Do not yank a final release merely because a newer version exists; publish a corrective release instead.

### Signing or ATR upload failures

Check the `release` environment approval, the `GPG_SECRET_KEY` and `SOURCE_SIGNING_FINGERPRINT` secrets provisioned by ASF Infrastructure, and that the public key is imported into both `KEYS` and ATR. For an OIDC refusal, check the triggering user's ASF/GitHub link, PMC or release manager status, the `release-tags` ruleset, and ATR's Trusted Publishing configuration. Inspect ATR before retrying an upload so you do not create unexpected duplicate revisions.

### crates.io publish failures

Confirm that crates.io Trusted Publishing matches repository `apache/datasketches-rust`, workflow `release.yml`, and environment `release`, and check whether that version already exists before retrying. Inspect `cargo package --list -p datasketches` if dry-run packaging fails.
