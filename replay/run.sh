#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
cpfile=$(mktemp)
trap 'rm -f "$cpfile"' EXIT
mvn -q -f ../pom.xml -Dflink=2.4.0 org.apache.maven.plugins:maven-dependency-plugin:3.9.0:build-classpath -Dmdep.outputFile="$cpfile" >&2
java -Xmx1200m -cp "$(cat "$cpfile")" groovy.ui.GroovyMain Replay.groovy
