#!/usr/bin/env bash
# Real Git graph and ELF binaries; mock only the GitHub HTTP downloads.
set -euo pipefail
updater="$(realpath "$(dirname "$0")/../scripts/update-release.sh")"
tmp="$(mktemp -d)"
trap 'rm -rf -- "$tmp"' EXIT
export GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null
export GIT_AUTHOR_NAME=test GIT_AUTHOR_EMAIL=test@example.invalid
export GIT_COMMITTER_NAME=test GIT_COMMITTER_EMAIL=test@example.invalid

git init -q -b main "$tmp/upstream"
cd "$tmp/upstream"
printf 'target/\n' > .gitignore
echo A > tracked
git add .
git commit -qm initial
a="$(git rev-parse HEAD)"
echo B > tracked; git commit -qam 'second release'; b="$(git rev-parse HEAD)"
echo C > tracked; git commit -qam 'third release'; c="$(git rev-parse HEAD)"
for sha in "$a" "$b" "$c"; do git tag "main-$sha" "$sha"; done
git clone -q "$tmp/upstream" "$tmp/local"
cd "$tmp/local"
git reset -q --hard "$a"
git remote set-url origin https://github.com/catenarytransit/catenary-backend.git
git config "url.file://$tmp/upstream.insteadOf" https://github.com/catenarytransit/catenary-backend.git

export FIXTURE="$tmp/fixture"
mkdir -p "$FIXTURE" "$tmp/mock" "$tmp/bundle/lib"
cat > "$tmp/mock/curl" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
url='' out=''
while (($#)); do
  case "$1" in
    https://*) url="$1"; shift ;;
    -o) out="$2"; shift 2 ;;
    --retry|--connect-timeout) shift 2 ;;
    *) shift ;;
  esac
done
case "$url" in
  */releases/latest) cat "$FIXTURE/latest.json" ;;
  */releases/download/*)
    tag="$(jq -r .tag_name "$FIXTURE/latest.json")"
    [[ "$url" == */"$tag"/* ]]
    cp "$FIXTURE/${url##*/}" "$out" ;;
  *) exit 1 ;;
esac
EOF
chmod +x "$tmp/mock/curl"
export PATH="$tmp/mock:$PATH"
printf 'int bridge(void) { return 0; }\n' > "$tmp/bridge.c"
printf 'int bridge(void); int main(void) { return bridge(); }\n' > "$tmp/main.c"
gcc -shared -fPIC -Wl,-soname,libcatenary_osr_bridge.so -o "$tmp/bundle/lib/libcatenary_osr_bridge.so" "$tmp/bridge.c"
gcc -o "$tmp/bundle/gentian" "$tmp/main.c" -L"$tmp/bundle/lib" -lcatenary_osr_bridge -Wl,-rpath,'$ORIGIN/lib'
for bin in edelweiss maple osr_worker osm_manager osr-extract; do cp "$tmp/bundle/gentian" "$tmp/bundle/$bin"; done
archive=catenary-backend-linux-x86_64.tar.gz
fixture() {
  local sha="$1"
  printf '{"tag_name":"main-%s","draft":false,"prerelease":false}\n' "$sha" > "$FIXTURE/latest.json"
  printf 'commit=%s\n' "$sha" > "$tmp/bundle/BUILD-INFO.txt"
  tar -C "$tmp/bundle" -czf "$FIXTURE/$archive" .
  (cd "$FIXTURE" && sha256sum "$archive" > "$archive.sha256")
}
run() { bash "$updater" "$@"; }
reject() {
  local expected="$1"; shift
  if run "$@" > "$tmp/error" 2>&1; then cat "$tmp/error"; echo 'Expected refusal' >&2; exit 1; fi
  grep -F "$expected" "$tmp/error"
}
mkdir -p target/release/build
echo 'preserve Cargo cache' > target/release/build/cache
cp "$tmp/bundle/gentian" target/release/gentian
fixture "$b"
run --check > "$tmp/check"
grep -F 'second release' "$tmp/check"
[[ "$(git rev-parse HEAD)" == "$a" && ! -L target/release/gentian ]]
run
[[ "$(git rev-parse HEAD)" == "$b" ]]
[[ -L target/release/gentian && -L target/release/lib/libcatenary_osr_bridge.so ]]
target/release/gentian --help
target/release/osr_worker --help
grep -F 'preserve Cargo cache' target/release/build/cache
old="$(readlink target/release/.catenary-current)"
run
[[ "$(readlink target/release/.catenary-current)" == "$old" ]]
fixture "$a"
reject 'refusing downgrade'
[[ "$(git rev-parse HEAD)" == "$b" && "$(readlink target/release/.catenary-current)" == "$old" ]]
git reset -q --hard "$a"
reject 'Installed release is newer'
git reset -q --hard "$b"
echo D > tracked; git commit -qam divergent
fixture "$c"
reject 'diverge'
git reset -q --hard "$b"
echo dirty > tracked
reject 'Tracked files are modified'
git restore tracked
printf 'corruption' >> "$FIXTURE/$archive"
reject 'FAILED'
[[ "$(git rev-parse HEAD)" == "$b" && "$(readlink target/release/.catenary-current)" == "$old" ]]
fixture "$c"
run
[[ "$(git rev-parse HEAD)" == "$c" ]]
[[ "$(readlink target/release/.catenary-current)" != "$old" ]]
[[ -x "target/release/$old/gentian" ]]
target/release/gentian --help
rm target/release/gentian
cp "$tmp/bundle/gentian" target/release/gentian
run
[[ -L target/release/gentian ]]
target/release/gentian --help
echo 'Release update integration tests passed.'
