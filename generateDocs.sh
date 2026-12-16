#!/bin/bash
SCC_HOME="$( cd "$( dirname "${BASH_SOURCE[0]}" )" >/dev/null 2>&1 && pwd )"
OUTPUT="/tmp/SCC_DOC_TEMP"

if [ "$#" -lt 1 ]; then
    echo "At least one version parameter is required, e.g. 3.0.1 (no leading 'v')."
    exit 1
fi


# Where `sbt doc` wrote the ScalaDoc of a module. It depends on the release: up to 3.5.x sbt 1 wrote
# <module>/target/scala-<default Scala version, 2.12>/api, from 4.3.0 sbt 2 writes
# target/out/jvm/scala-2.13.x/<artifact>/api. The most recently written directory is the one just generated.
api_dir() {
    local module=$1 artifact=spark-cassandra-connector
    [ "$module" != connector ] && artifact=$artifact-$module
    ls -td "$SCC_HOME/$module"/target/scala-*/api "$SCC_HOME"/target/out/jvm/scala-*/"$artifact"/api 2>/dev/null | head -1
}

rm -r $OUTPUT
mkdir -p $OUTPUT
echo "SPARK CASSANDRA CONNECTOR HOME IS $SCC_HOME"
for VERSION in $@ ;do
    echo "Making docs for $VERSION"
    git checkout "v$VERSION"
    if [ $? -ne 0 ]; then
        echo "Unable to checkout version $VERSION, skipping"
        continue
    fi
    sbt clean
    sbt doc
    mkdir $OUTPUT/$VERSION

    for MODULE in connector driver test-support; do
        API=$(api_dir $MODULE)
        if [ -z "$API" ]; then
            echo "No ScalaDoc found for $MODULE of $VERSION, skipping"
            continue
        fi
        echo "COPYING $API to $OUTPUT/$VERSION/$MODULE"
        cp -vr "$API" $OUTPUT/$VERSION/$MODULE
    done
done
git checkout gh-pages
cp -r $OUTPUT/* $SCC_HOME/ApiDocs
