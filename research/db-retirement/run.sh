#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
db=${1:-/home/chuck/.codex/worktrees/jolt-0834-20261214/db}
db=$(realpath "$db")
case "$(git -C "$db" rev-parse HEAD)" in
  4ec8c712408cb7c6f8052ee816490c6b8289f7de) mode=control ;;
  13a6cd7c13d97c591691bf59eb12c5e8f2719711) mode=review ;;
  *) echo "Unknown DB revision" >&2; exit 1 ;;
esac
test -z "$(git -C "$db" status --porcelain -- clj deps.edn)"
native=47fda2aedd19d7b214e0d3b3d7600d249047aaa7
runtime=(/home/chuck/ai-src/tools/jolt-with-chez-10.4.1 /home/chuck/ai-src/artifacts/jolt-0834-compat-20261214/runtime/jolt-v0.8.34-x86_64-linux/jolt)
"${runtime[@]}" --version
project=$(mktemp -d)
echo "Probe project $project"
mkdir -p "$project/clj/jdbc/duckdb"
for ns in native posix; do
  git show "$native:clj/jdbc/duckdb/$ns.clj" > "$project/clj/jdbc/duckdb/$ns.clj"
done
patch -s -d "$project" -p1 < stock-jolt.patch
ln -s "$db" "$project/db"
cp probe.clj "$project/clj/"
cd "$project"
cat > deps.edn <<'EDN'
{:paths ["clj"]
 :jolt/min-version "0.8.0"
 :jolt/native [{:name "libc" :process true}]
 :deps {io.github.jolt-lang/db {:local/root "db"}}}
EDN
classpath=$("${runtime[@]}" -Srepro -Spath)
echo "$classpath"
if [[ "$classpath" == *casselc* ]]; then exit 1; fi
"${runtime[@]}" -Srepro -m probe "$mode"
unlink db
for entry in .jolt/cpcache/*.edn; do unlink "$entry"; done
rmdir .jolt/cpcache .jolt
unlink deps.edn
unlink clj/probe.clj
unlink clj/jdbc/duckdb/native.clj
unlink clj/jdbc/duckdb/posix.clj
rmdir clj/jdbc/duckdb clj/jdbc clj
cd /
rmdir "$project"
