#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd -P)
cd "${1:?Provide the repository root}"
shift
work=$(mktemp -d "${TMPDIR:-/tmp}/model-p0.XXXXXXXX")
echo "Probe workspace $work"
mkdir -p "$work/service" "$work/core/src" "$work/streamcraft-dist"
cp pom.xml "$work/"
cp -R streamcraft-dist/pom.xml streamcraft-dist/src "$work/streamcraft-dist/"
cp -R service/pom.xml service/src "$work/service/"
cp -R core/src/shared "$work/core/src/"
cd "$work"
unset P0_API_KEY P0_MODEL P0_BASE_URL
mvn -B -ntp "$@" -f service/pom.xml dependency:tree -DoutputFile="$PWD/baseline.tree"
python3 - <<'PY'
from pathlib import Path
import xml.etree.ElementTree as ET
pom = Path('service/pom.xml').read_text()
marker = '</dependencies>'
deps = ET.fromstring(pom).findall('{*}dependencies/{*}dependency')
existing = [(d.findtext('{*}artifactId'), d.findtext('{*}version')) for d in deps
            if d.findtext('{*}groupId') == 'dev.langchain4j']
if existing == [('langchain4j-open-ai', '1.25.1')]:
    print('Reusing Service dependency, both trees describe the current build')
    raise SystemExit(0)
if pom.count(marker) != 1 or 'dev.langchain4j' in pom:
    raise SystemExit('Review Service dependencies before running this probe')
Path('service/pom.xml').write_text(pom.replace(marker, '''    <dependency>
            <groupId>dev.langchain4j</groupId>
            <artifactId>langchain4j-open-ai</artifactId>
            <version>1.25.1</version>
        </dependency>
    </dependencies>'''))
PY
mvn -B -ntp "$@" -f service/pom.xml dependency:tree -DoutputFile="$PWD/candidate.tree"
mvn -B -ntp "$@" -f service/pom.xml clean package -Dtest=DistributionPackageContractTest,NoHaModeContractTest
jars=(service/target/streamcraft-service-*.jar)
[[ ${#jars[@]} == 1 && -f "${jars[0]}" ]]
classpath="${jars[0]}:service/target/libs/*"
javac -encoding UTF-8 --release 17 -cp "$classpath" -d service/target/probe "$here"/*.java
java -cp "service/target/probe:$classpath" p0.MockContracts
