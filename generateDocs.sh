#!/bin/bash
# Generates the ScalaDoc of the connector, driver and test-support modules of each given version and puts
# it in ApiDocs/<version> of the gh-pages branch. See "Publishing ScalaDocs" in doc/developers.md.
#
# Usage: ./generateDocs.sh <version>[=<ref>] ...
#   <version>        a release, built from its tag v<version>, for example 3.5.1
#   <version>=<ref>  a version built from a branch, tag or commit, for example 4.3.0=b4.3 before 4.3.0 is tagged
#
# Each version is built in a temporary git worktree, so the current checkout is not touched until the end,
# when gh-pages is checked out in it. Each version is built with its own sbt launcher (./sbt/sbt) when it
# has one, otherwise with the sbt on PATH (releases up to 3.5.x).
#
# Environment:
#   JAVA_HOME    the JDK sbt runs on. It must suit every version given: JDK 17 for 4.x, JDK 8 or 11 for 3.x.
#   DOCS_REMOTE  the remote whose gh-pages branch is checked out when there is no local gh-pages branch
#                (default: apache)
SCC_HOME="$( cd "$( dirname "${BASH_SOURCE[0]}" )" >/dev/null 2>&1 && pwd )"
DOCS_REMOTE="${DOCS_REMOTE:-apache}"

if [ "$#" -lt 1 ]; then
    echo "At least one version parameter is required, e.g. 3.0.1 (no leading 'v'), or 4.3.0=b4.3."
    exit 1
fi

cd "$SCC_HOME" || exit 1
if ! git diff --quiet HEAD; then
    echo "The checkout has uncommitted changes, and gh-pages is checked out at the end. Commit or stash them first."
    exit 1
fi

# Where `sbt doc` wrote the ScalaDoc of a module. It depends on the release: up to 3.5.x sbt 1 wrote
# <module>/target/scala-<default Scala version, 2.12>/api, from 4.3.0 sbt 2 writes
# target/out/jvm/scala-2.13.x/<artifact>/api. The most recently written directory is the one just generated.
api_dir() {
    local home=$1 module=$2 artifact=spark-cassandra-connector
    [ "$module" != connector ] && artifact=$artifact-$module
    ls -td "$home/$module"/target/scala-*/api "$home"/target/out/jvm/scala-*/"$artifact"/api 2>/dev/null | head -1
}

TMP_ROOT="${TMPDIR:-/tmp}"
OUTPUT="$(mktemp -d "${TMP_ROOT%/}/scc-docs.XXXXXX")"
WORKTREE="$OUTPUT/worktree"
cleanup() {
    git -C "$SCC_HOME" worktree remove --force "$WORKTREE" 2>/dev/null
    rm -rf "$OUTPUT"
}
trap cleanup EXIT

echo "SPARK CASSANDRA CONNECTOR HOME IS $SCC_HOME"
GENERATED=()
for SPEC in "$@"; do
    VERSION="${SPEC%%=*}"
    REF="v$VERSION"
    [[ "$SPEC" == *=* ]] && REF="${SPEC#*=}"
    echo "Making docs for $VERSION from $REF"
    if ! git worktree add --detach "$WORKTREE" "$REF"; then
        echo "Unable to check out $REF, skipping $VERSION"
        continue
    fi
    (
        cd "$WORKTREE" || exit 1
        SBT=sbt
        [ -x ./sbt/sbt ] && SBT=./sbt/sbt
        if ! command -v "$SBT" >/dev/null; then
            echo "$REF has no ./sbt/sbt launcher and there is no sbt on PATH"
            exit 1
        fi
        PUBLISH_VERSION="$VERSION" "$SBT" clean doc || exit 1
        # sbt 2 keeps a server running after the command
        if grep -q '^sbt.version *= *2' project/build.properties; then "$SBT" shutdown; fi
    ) || { echo "sbt doc failed for $VERSION, skipping"; git worktree remove --force "$WORKTREE"; continue; }

    mkdir "$OUTPUT/$VERSION"
    for MODULE in connector driver test-support; do
        API=$(api_dir "$WORKTREE" $MODULE)
        if [ -z "$API" ]; then
            echo "No ScalaDoc found for $MODULE of $VERSION, skipping"
            continue
        fi
        echo "COPYING $API to $OUTPUT/$VERSION/$MODULE"
        cp -r "$API" "$OUTPUT/$VERSION/$MODULE"
    done
    GENERATED+=("$VERSION")
    git worktree remove --force "$WORKTREE"
done

if [ ${#GENERATED[@]} -eq 0 ]; then
    echo "No docs were generated"
    exit 1
fi

if git show-ref --verify --quiet refs/heads/gh-pages; then
    git checkout gh-pages || exit 1
else
    git checkout -b gh-pages --track "$DOCS_REMOTE/gh-pages" || exit 1
fi
for VERSION in "${GENERATED[@]}"; do
    # Replace, not merge: pages of classes removed since the last run must go too
    rm -rf "$SCC_HOME/ApiDocs/$VERSION"
    cp -r "$OUTPUT/$VERSION" "$SCC_HOME/ApiDocs/$VERSION"
    echo "Docs for $VERSION are in ApiDocs/$VERSION"
done
