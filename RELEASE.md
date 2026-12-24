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

Apache Trusted Releases (ATR) stages the source ZIP for the DataSketches PMC vote and publishes the approved revision to the Apache distribution repository. The release manager publishes the crates.io packages from the corresponding Git commits.

## Release terminology and variables

The release process uses:

- `release_version`: the final version proposed for release.
- `previous_release_version`: the final version superseded by this release.
- `rc_version`: the release candidate and voting round suffix, such as `rc.1`.
- `release_candidate_version` is the Git tag for the voting round, formed as `${release_version}-${rc_version}`.
- `artifact_name` is the final-version source ZIP name. Each new RC for the same version produces a new ATR draft revision.

Set the release-specific values once in the shell used for the release. Replace every placeholder before continuing:

```bash
set -euo pipefail

release_version="X.Y.Z"
previous_release_version="A.B.C"
rc_version="rc.N"
signing_key_fingerprint="<uppercase primary fingerprint of the DataSketches automated release signing key>"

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
if [[ ! "$signing_key_fingerprint" =~ ^([0-9A-F]{40}|[0-9A-F]{64})$ ]]; then
  echo "invalid signing key fingerprint" >&2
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

Push the RC tag after the release-preparation pull request passes CI. The [compose workflow](.github/workflows/release-compose.yml) also exercises source packaging on pull requests that change the release configuration.

## Prerequisites

- Use an ASF-linked GitHub account with permission to push the RC tag and start ATR uploads as a DataSketches PMC member or designated release manager.
- Run `cargo login` with an account authorized to publish `datasketches`. Install Git, GPG, `unzip`, and the tools required by `cargo x lint`. Start with a clean checkout of `main`.
- Obtain the automated signing key's primary fingerprint from the PMC and check it against the [DataSketches KEYS file](https://downloads.apache.org/datasketches/KEYS).

### One-time setup for automated signing

Submit the compose workflow and the independent rebuild in Step 5 to ASF Security for review before first use. Ask ASF Infrastructure to provision a signing-only project key with UID `DataSketches Automated Release Signing <private@datasketches.apache.org>`. In the `release` GitHub environment, Infrastructure sets `GPG_SECRET_KEY` (armored private key), `SOURCE_SIGNING_FINGERPRINT` (uppercase primary fingerprint), and `GPG_PASSPHRASE` if the key is passphrase-protected. The public key belongs in the committee's `KEYS` file and must be imported into ATR. See [ASF automated release signing](https://infra.apache.org/release-signing.html#automated-release-signing).

The [repository configuration](.asf.yaml) sets up the GitHub environment, RC tag rules and ATR project metadata. In ATR, a PMC member must also allow GitHub Actions uploads on the DataSketches committee page. Under Advanced settings for the [Rust project](https://releases.apache.org/projects/datasketches-rust), restrict uploads to `.github/workflows/release-compose.yml` and tags matching `*.*.*-rc.*`. See [ATR uploads from GitHub Actions](https://releases.apache.org/docs/github-actions-uploads).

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

## Step 2: Create the release candidate tag

Confirm that the release version and changelog are present in the candidate commit:

```bash
grep -F -x "version = \"${release_version}\"" datasketches/Cargo.toml
grep -F -x "## v${release_version}" CHANGELOG.md
cargo metadata --locked --no-deps --format-version 1 >/dev/null
test -z "$(git status --porcelain)"

release_commit="$(git rev-parse HEAD)"
git tag -a "$release_candidate_version" "$release_commit" \
  -m "Release candidate $rc_number for $release_version"
git push origin "$release_candidate_version"
```

Never move or reuse a release candidate tag after it has been pushed. A later commit on `main` does not invalidate an existing candidate by itself.

## Step 3: Publish the release candidate to crates.io

The crates.io pre-release is a convenience package for community testing. It is not the source artifact submitted for the ASF release vote.

Temporarily change the package version in `datasketches/Cargo.toml` from the value of `release_version` to the value of `release_candidate_version`, then let Cargo update the workspace lockfile:

```bash
cargo check -p datasketches
git diff -- datasketches/Cargo.toml Cargo.lock
cargo package --list --allow-dirty -p datasketches
cargo publish --dry-run --locked --allow-dirty -p datasketches
cargo publish --locked --allow-dirty -p datasketches
```

Only the package version and its `Cargo.lock` entry should differ from the release candidate tag. Restore both files immediately after publishing:

```bash
git restore datasketches/Cargo.toml Cargo.lock
test -z "$(git status --porcelain)"
cargo info "datasketches@$release_candidate_version"
```

## Step 4: Stage the source distribution in ATR

The RC tag starts **Compose source release**. Check the tag and commit in the workflow summary, then approve the `release` environment job. It signs the source ZIP with the project key and uploads the ZIP, detached `.asc` signature and `.sha512` checksum to the `datasketches-rust` draft for `release_version`.

Open [the project in ATR](https://releases.apache.org/projects/datasketches-rust). Confirm the draft contains exactly those three files and the expected source commit. Record the workflow run, RC tag, commit, ATR revision and SHA-512 in the release tracking issue.

If an upload fails, check the current ATR revision and files first. After fixing the cause, start a fresh workflow run on the same immutable tag with `gh workflow run release-compose.yml --repo apache/datasketches-rust --ref "$release_candidate_version"`. ATR requires a first-attempt run. A source change requires a new RC tag.

## Step 5: Independently reproduce and verify the staged candidate

For every revision proposed for a vote, the release manager must rebuild the ZIP on trusted hardware under their direct control before calling the vote. Other voters are also encouraged to run the same independent rebuild and byte-for-byte comparison as an optional verification step. Set `atr_commit` to the full source commit shown for that revision. Git uses the commit for file contents and timestamps. Storing ZIP entries without compression avoids differences between zlib implementations.

```bash
verify_dir="$(mktemp -d)"
verify_gnupg_home="${verify_dir}/gnupg"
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
  export CARGO_TARGET_DIR="$verify_dir/cargo-target"
  cargo package --list -p datasketches
  cargo publish --dry-run --locked -p datasketches
  cargo x prepare-testdata
  cargo x lint
  cargo x check
  cargo x test
)
```

Inspect `LICENSE`, `NOTICE`, the source version and any unexpected binaries. Record the byte comparison, verified signing fingerprint and SHA-512 against the ATR revision in the tracking issue and vote. Stop on any mismatch and repeat verification if the draft revision changes.

## Step 6: Start and resolve the PMC vote

Review ATR's checks, resolve blockers, and start the email vote on `dev@datasketches.apache.org` for at least 72 hours. Include the RC number, tag, commit, ATR candidate and manifest links, revision, SHA-512, signing fingerprint, changelog and trusted-hardware rebuild result, and keep the optional Step 5 rebuild instructions from the ATR release checklist so other voters can independently verify the staged ZIP. Record the mailing-list thread in the tracking issue.

After the voting period, check the tally against the thread. A release requires at least three explicit binding `+1` votes from PMC members and more binding `+1` than binding `-1` votes. The release manager has no implicit vote. Review the result email, resolve the vote in ATR, and record the result thread.

For a failed or cancelled vote, record the reason and return the release to Compose in ATR. Fix source problems through a pull request, increment `rc_version`, and repeat from Step 2 with a new immutable tag. Yank a broken crates.io pre-release if leaving it selectable would harm testers.

## Step 7: Publish an approved release

In ATR's Finish phase, confirm the publish location is `dist/release/datasketches/rust/${release_version}/`. If publication did not run automatically after the vote, select **Publish to ASF Distribution Area**. Record the SVN revision and verify that the published ZIP, signature and checksum match the approved files:

```bash
for file in "$artifact_name" "$artifact_name.asc" "$artifact_name.sha512"; do
  curl --fail --location "$dist_release_base_url/$release_version/$file" | cmp "$verify_dir/$file" -
done
```

Create the final tag from the approved RC commit:

```bash
candidate_commit="$(git rev-parse "${release_candidate_version}^{commit}")"
git switch --detach "$candidate_commit"
test -z "$(git status --porcelain)"

git tag -a "$release_version" "$candidate_commit" \
  -m "Release version $release_version"
git push origin "$release_version"
```

Publish the final crate from that clean tag:

```bash
test -z "$(git status --porcelain)"
cargo publish --dry-run --locked -p datasketches
cargo publish --locked -p datasketches
cargo info "datasketches@$release_version"
```

## Step 8: Update downloads and announce

1. Confirm that the new source archive is available:

   ```bash
   curl --fail --head \
     "https://downloads.apache.org/datasketches/rust/${release_version}/${artifact_name}"
   ```

2. Archive the superseded Rust release in ATR if ATR manages it. For an older release published directly to SVN, confirm the exact version and remove its directory after verifying that it is available on `archive.apache.org`:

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

4. Review the generated `_includes/downloadsInclude.txt`, submit the website change, and verify the download, signature, checksum, and `KEYS` links after it is published.
5. Wait at least one hour after the release first appears on `downloads.apache.org` before announcing it.
6. In ATR, review the announcement for `dev@datasketches.apache.org` and `announce@apache.org`. Include a short project description and links to the project download page, changelog, crates.io and docs.rs. Send the announcement and record the mailing-list thread URLs.
7. Submit a post-release pull request that adds the actual release date to the `v${release_version}` changelog heading, then close the release tracking issue.

## Troubleshooting

### Yank a broken pre-release

```bash
cargo yank --vers "$release_candidate_version" datasketches
```

Do not yank a final release merely because a newer version exists; publish a corrective release instead.

### Signing or upload failures

Check the `release` environment approval, the fingerprint provisioned by Infrastructure, and the public key imported into ATR. For an OIDC refusal, check the triggering user's ASF/GitHub link, PMC or release manager status, the repository and tag restrictions, and that this is a new workflow run.

### crates.io publish failures

- Confirm that the package version is not already published.
- Confirm that `cargo login` is current.
- Inspect `cargo package --list -p datasketches`.
- Run final publish commands from a clean checkout of the approved tag.
