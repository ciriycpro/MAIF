#!/usr/bin/env sh
# Сборка kjar правил МАИФ для KIE Server (без Maven): javac + jar.
# Результат: maif-rules-1.0.0.jar → $HOME/.m2/repository/com/ciriycpro/maif/maif-rules/1.0.0/
set -e
cd "$(dirname "$0")"
rm -rf out && mkdir -p out/META-INF/maven/com.ciriycpro.maif/maif-rules
javac --release 11 -d out src/com/ciriycpro/maif/Fact.java
cp -r resources/* out/
cp pom.xml out/META-INF/maven/com.ciriycpro.maif/maif-rules/pom.xml
printf 'groupId=com.ciriycpro.maif\nartifactId=maif-rules\nversion=1.0.0\n' > out/META-INF/maven/com.ciriycpro.maif/maif-rules/pom.properties
jar cf maif-rules-1.0.0.jar -C out .
M="${M2_REPO:-$HOME/.m2/repository}/com/ciriycpro/maif/maif-rules/1.0.0"
mkdir -p "$M" && cp maif-rules-1.0.0.jar "$M/" && cp pom.xml "$M/maif-rules-1.0.0.pom"
echo "kjar installed to $M"
