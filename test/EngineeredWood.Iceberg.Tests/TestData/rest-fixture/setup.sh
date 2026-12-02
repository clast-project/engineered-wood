#!/usr/bin/env bash
# Copyright (c) clast-project. All rights reserved.
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.
#
# Builds the Iceberg REST fixture into <dir>: the jars pom.xml lists (Iceberg Java 1.12.0's RESTCatalogServer and its
# dependencies) in <dir>/jars, and LocalFileIO compiled into <dir>/classes. Then point the tests at it:
#   EW_ICEBERG_REST_FIXTURE_DIR=<dir>   (EW_REQUIRE_ICEBERG_REST_INTEROP=1 to fail rather than skip without it)
# Needs JDK 17 or later (javac) and Maven.
set -euo pipefail
dir="${1:?usage: setup.sh <fixture-dir>}"
here="$(cd "$(dirname "$0")" && pwd)"
mkdir -p "$dir/jars" "$dir/classes"
mvn -q -B -f "$here/pom.xml" dependency:copy-dependencies -DoutputDirectory="$dir/jars"
javac -nowarn -encoding UTF-8 -d "$dir/classes" -cp "$dir/jars/*" "$here/LocalFileIO.java"
echo "REST fixture ready in $dir ($(ls "$dir/jars" | wc -l) jars)"
