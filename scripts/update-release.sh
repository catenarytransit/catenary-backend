#!/usr/bin/env bash
# Install the latest successful release at the normal target/release paths,
# normally fast-forwarding main to the published commit, without rebuilding.
set -euo pipefail
repo=catenarytransit/catenary-backend
archive=catenary-backend-linux-x86_64.tar.gz
die() { printf 'Error: %s\n' "$*" >&2; exit 1; }

warn() { printf 'Warning: %s\n' "$*" >&2; }

check_only=false
force=false
binaries_only=false
while [[ $# -gt 0 ]]; do
  case "$1" in
    --check) check_only=true ;;
    --force) force=true ;;
    --binaries-only) binaries_only=true ;;
    -h|--help)
      cat <<'HELP'
Usage: bash scripts/update-release.sh [--check] [--force] [--binaries-only]
Install the latest published build at target/release/; normally fast-forward main.
  --check          Verify history and show the planned update without installing.
  --force          Re-download even if already installed; allow an older or
                   divergent installed build. If local HEAD cannot fast-forward
                   to the release, automatically leave the checkout unchanged.
  --binaries-only  Install binaries without modifying HEAD, index or working tree.
                   Allows a mismatched checkout, including dirty or other branches.
Use --force --binaries-only to reinstall even across a binary downgrade.
Release identity, main ancestry, checksum and runtime checks are always required.
HELP
      exit 0 ;;
    *) die "Unknown argument: $1" ;;
  esac
  shift
done
for cmd in git curl jq flock sha256sum tar ldd; do
  command -v "$cmd" >/dev/null || die "Missing command: $cmd"
done
[[ "$(uname -s)" == Linux && "$(uname -m)" == x86_64 ]] ||
  die "Published binaries require Linux x86_64"
root="$(git rev-parse --show-toplevel)" || die "Run inside the backend Git checkout"
cd "$root"
origin="$(git config --get remote.origin.url)" || die "Missing origin remote"
case "${origin,,}" in
  https://github.com/catenarytransit/catenary-backend|https://github.com/catenarytransit/catenary-backend.git|git@github.com:catenarytransit/catenary-backend|git@github.com:catenarytransit/catenary-backend.git|ssh://git@github.com/catenarytransit/catenary-backend|ssh://git@github.com/catenarytransit/catenary-backend.git) ;;
  *) die "Unexpected origin: $origin" ;;
esac
dest="$root/target/release"
store="$dest/.catenary-releases"
current="$dest/.catenary-current"
lock="$(git rev-parse --git-path catenary-release-update.lock)"
exec 9>"$lock"
flock -n 9 || die "Another release update is running"

check_checkout() {
  [[ "$(git symbolic-ref --quiet --short HEAD || true)" == main ]] ||
    die "Switch to the local main branch first"
  [[ -z "$(git status --porcelain --untracked-files=no --ignore-submodules=dirty)" ]] ||
    die "Tracked files are modified; commit or restore them first"
  for state in MERGE_HEAD CHERRY_PICK_HEAD REVERT_HEAD rebase-merge rebase-apply sequencer; do
    [[ ! -e "$(git rev-parse --git-path "$state")" ]] ||
      die "Finish the in-progress Git operation ($state) first"
  done
}
local_sha="$(git rev-parse HEAD)"
installed_sha=''
if [[ -e "$current" || -L "$current" ]]; then
  [[ -L "$current" && -f "$current/BUILD-INFO.txt" ]] ||
    die "Missing installed release metadata: $current"
  [[ "$(readlink "$current")" =~ ^\.catenary-releases/[0-9a-f]{40}\.[A-Za-z0-9]+$ ]] ||
    die "Unexpected managed release symlink"
  installed_sha="$(sed -n 's/^commit=//p' "$current/BUILD-INFO.txt")"
  [[ "$installed_sha" =~ ^[0-9a-f]{40}$ ]] || die "Invalid installed commit metadata"
fi

curl_get() { curl --fail --silent --show-error --location --retry 3 --connect-timeout 20 "$@"; }

# Resolve latest once, then pin both downloads to that commit's release tag.
tag="$(curl_get "https://api.github.com/repos/$repo/releases/latest" |
  jq -er 'select(.draft == false and .prerelease == false) | .tag_name')" ||
  die "No published stable release found"
[[ "$tag" =~ ^main-([0-9a-f]{40})$ ]] || die "Unexpected release tag: $tag"
release_sha="${BASH_REMATCH[1]}"

# Shallow history is insufficient for an ancestry proof.
fetch_args=(--no-tags)
if [[ "$(git rev-parse --is-shallow-repository)" == true ]]; then
  fetch_args+=(--unshallow)
fi
git fetch "${fetch_args[@]}" origin '+refs/heads/main:refs/remotes/origin/main'
remote_sha="$(git rev-parse refs/remotes/origin/main)"
# Check the actual remote tag object, not merely its name or a local tag.
git fetch --no-tags origin "refs/tags/$tag"
[[ "$(git rev-parse 'FETCH_HEAD^{commit}')" == "$release_sha" ]] ||
  die "Remote tag does not match release commit"

require_forward() {
  local from="$1" to="$2" label="$3"
  git cat-file -e "$from^{commit}" 2>/dev/null || die "Cannot verify $label commit $from"
  if git merge-base --is-ancestor "$from" "$to"; then return 0; fi
  if git merge-base --is-ancestor "$to" "$from"; then
    die "$label is newer than target $to; refusing downgrade"
  fi
  die "$label and target $to diverge (or history is incomplete); refusing update"
}
require_forward "$release_sha" "$remote_sha" "Published release"
if ! $binaries_only; then
  if $force && ! git merge-base --is-ancestor "$local_sha" "$release_sha"; then
    warn 'Local checkout cannot fast-forward to the release; switching to binaries-only mode.'
    binaries_only=true
  else
    check_checkout
    require_forward "$local_sha" "$release_sha" "Local checkout"
  fi
fi
if $binaries_only && [[ "$local_sha" != "$release_sha" ]]; then
  warn 'Installed binaries will not match the local source checkout.'
fi
if [[ -n "$installed_sha" ]]; then
  if $force; then
    if ! git merge-base --is-ancestor "$installed_sha" "$release_sha" 2>/dev/null; then
      warn "Forcing replacement of installed build $installed_sha with $release_sha (downgrade, divergence or unknown history)."
    fi
  else
    require_forward "$installed_sha" "$release_sha" "Installed release"
  fi
fi

printf '\nLocal checkout: %s\nPublished build: %s\nGitHub main: %s\n' "$local_sha" "$release_sha" "$remote_sha"
printf 'Installed build: %s\n' "${installed_sha:-not yet managed}"
echo 'Incoming Git commits:'
git --no-pager log --topo-order --format='%h %s' "$local_sha..$release_sha"
if [[ "$remote_sha" != "$release_sha" ]]; then
  echo 'GitHub main is ahead of the release; installing only the published commit.'
fi
if [[ -n "$installed_sha" && "$installed_sha" != "$local_sha" ]] &&
   git cat-file -e "$installed_sha^{commit}" 2>/dev/null; then
  echo 'Commits since installed binaries:'
  git --no-pager log --topo-order --format='%h %s' "$installed_sha..$release_sha"
fi
if $binaries_only; then
  echo 'Mode: binaries-only (local checkout will remain unchanged).'
else
  echo 'Mode: fast-forward checkout and install binaries.'
fi
if $force; then echo 'Force enabled: re-download and reinstall even if already current.'; fi
if $check_only; then echo 'History checks completed for selected mode; no checkout or binaries changed.'; exit 0; fi

[[ ! -L "$dest/lib" ]] || die "target/release/lib is a symlink; move it aside first"
[[ ! -e "$dest/lib" || -d "$dest/lib" ]] || die "target/release/lib is not a directory"
[[ ! -d "$dest/lib/libcatenary_osr_bridge.so" ]] || die "OSR library path is a directory"

# Check managed contents and entry points before declaring a no-op. Cargo
# may have replaced one of the public executables since the last update.
if ! $force && [[ "$installed_sha" == "$release_sha" ]] &&
   { $binaries_only || [[ "$local_sha" == "$release_sha" ]]; }; then
  intact=true
  if ! (cd "$current" && sha256sum --check --quiet .SHA256SUMS); then intact=false; fi
  if [[ "$(readlink "$dest/lib/libcatenary_osr_bridge.so" || true)" != ../.catenary-current/lib/libcatenary_osr_bridge.so ]]; then intact=false; fi
  for bin in "$current/"*; do
    [[ -f "$bin" && -x "$bin" ]] || continue
    name="$(basename "$bin")"
    if [[ "$(readlink "$dest/$name" || true)" != ".catenary-current/$name" ]]; then intact=false; fi
  done
  if $intact; then echo 'Binaries are already at the latest release.'; exit 0; fi
  echo 'Repairing modified or missing installation files.'
fi

mkdir -p "$store" "$dest/lib"
work="$(mktemp -d "$dest/.catenary-update.XXXXXXXX")"
stage=''
retain=false
cleanup() {
  rm -rf -- "$work"
  if ! $retain && [[ -n "$stage" ]]; then rm -rf -- "$stage"; fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

url="https://github.com/$repo/releases/download/$tag"
curl_get "$url/$archive" -o "$work/$archive"
curl_get "$url/$archive.sha256" -o "$work/$archive.sha256"
read -r digest filename extra < "$work/$archive.sha256" || die "Missing checksum"
[[ "$digest" =~ ^[0-9a-f]{64}$ && "$filename" == "$archive" && -z "$extra" ]] ||
  die "Malformed release checksum"
printf '%s  %s\n' "$digest" "$archive" > "$work/expected.sha256"
(cd "$work" && sha256sum --check --strict expected.sha256)

stage="$(mktemp -d "$store/$release_sha.XXXXXXXX")"
tar --extract --gzip --file "$work/$archive" --directory "$stage" --no-same-owner --no-same-permissions
[[ "$(sed -n 's/^commit=//p' "$stage/BUILD-INFO.txt")" == "$release_sha" ]] ||
  die "Archive build commit does not match verified release"
for bin in gentian edelweiss maple osr_worker osm_manager osr-extract; do
  [[ -f "$stage/$bin" && -x "$stage/$bin" ]] || die "Missing executable: $bin"
done
[[ -f "$stage/lib/libcatenary_osr_bridge.so" ]] || die "Missing OSR bridge"

bins=()
for bin in "$stage/"*; do
  [[ -f "$bin" && -x "$bin" ]] || continue
  name="$(basename "$bin")"
  [[ "$name" =~ ^[A-Za-z0-9][A-Za-z0-9_-]*$ && "$name" != lib ]] || die "Unexpected executable: $name"
  [[ ! -d "$dest/$name" ]] || die "Cannot replace directory: $dest/$name"
  bins+=("$name")
  linkage="$(env -u LD_LIBRARY_PATH ldd "$bin" 2>&1)" || die "Cannot load $bin: $linkage"
  if grep -Fq 'not found' <<< "$linkage"; then die "Missing runtime dependency for $bin: $linkage"; fi
  if [[ "$name" == gentian ]]; then
    bridge="$(awk '$1 == "libcatenary_osr_bridge.so" && $2 == "=>" { print $3 }' <<< "$linkage")"
    [[ -n "$bridge" && "$(realpath "$bridge")" == "$(realpath "$stage/lib/libcatenary_osr_bridge.so")" ]] ||
      die "Gentian does not resolve the bundled OSR bridge"
  fi
  ln -s ".catenary-current/$name" "$work/link-$name"
done
env -u LD_LIBRARY_PATH "$stage/gentian" --help >/dev/null
env -u LD_LIBRARY_PATH "$stage/osr_worker" --help >/dev/null
(cd "$stage" && sha256sum -- "${bins[@]}" lib/libcatenary_osr_bridge.so BUILD-INFO.txt > .SHA256SUMS)
ln -s ".catenary-releases/$(basename "$stage")" "$work/current"
ln -s ../.catenary-current/lib/libcatenary_osr_bridge.so "$work/bridge"

# Recheck published history in every mode. Never reset, rebase or force-pull.
git fetch --no-tags origin '+refs/heads/main:refs/remotes/origin/main'
require_forward "$release_sha" "$(git rev-parse refs/remotes/origin/main)" "Published release"
if ! $binaries_only; then
  check_checkout
  [[ "$(git rev-parse HEAD)" == "$local_sha" ]] || die "Local HEAD changed during download"
  git -c submodule.recurse=false merge --ff-only --no-autostash --no-overwrite-ignore "$release_sha"
  [[ "$(git rev-parse HEAD)" == "$release_sha" ]] || die "Unexpected checkout commit"
fi

# Normal paths remain unchanged. Subsequent managed updates switch all
# existing entry points together. First-install entry points are replaced
# individually by atomic rename. Never write into Cargo's dependency cache.
retain=true
mv -Tf -- "$work/current" "$current"
mv -Tf -- "$work/bridge" "$dest/lib/libcatenary_osr_bridge.so"
for bin in "${bins[@]}"; do mv -Tf -- "$work/link-$bin" "$dest/$bin"; done

printf '\nInstalled build %s\nBinaries: %s\n' "$release_sha" "$dest"
if $binaries_only; then
  printf 'Local checkout unchanged by updater: %s\n' "$(git rev-parse HEAD)"
fi
echo 'Restart services explicitly when ready; no database migrations were run.'
echo 'Old bundles remain in target/release/.catenary-releases; remove only after their processes stop.'
echo 'Use CARGO_TARGET_DIR=target/local-build for local builds to avoid overwriting release binaries.'
