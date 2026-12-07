#!/usr/bin/env bash
# Baixa do Maven Central os JARs que o Spark usa (pasta ./spark-jars, ~285 MB).
# Os JARs não ficam no Git: o aws-java-sdk-bundle passa do limite de 100 MB do GitHub.
#
# Uso (na pasta odh-data-integration):   bash baixar-jars.sh
# Idempotente: arquivos já baixados e com SHA-1 correto são mantidos.
set -euo pipefail

DEST="$(cd "$(dirname "$0")" && pwd)/spark-jars"
MAVEN="https://repo1.maven.org/maven2"
mkdir -p "$DEST"

# caminho no Maven Central                                                  SHA-1 esperado
JARS=(
  "org/postgresql/postgresql/42.5.4/postgresql-42.5.4.jar                     015015a54f15e340a9a8a6a2c5457429cb1176b8"
  "org/checkerframework/checker-qual/3.5.0/checker-qual-3.5.0.jar             2f50520c8abea66fbd8d26e481d3aef5c673b510"
  "com/clickhouse/clickhouse-jdbc/0.6.4/clickhouse-jdbc-0.6.4.jar             7900262a249b1056ad6270071c28771488597354"
  "org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar                    a65839fbf1869f81a1632e09f415e586922e4f80"
  "org/wildfly/openssl/wildfly-openssl/1.0.7.Final/wildfly-openssl-1.0.7.Final.jar  0c7a868fd8fc7434e22ba53bac0309bee716a244"
  "com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar 02deec3a0ad83d13d032b1812421b23d7a961eea"
)

sha1() {
  if command -v sha1sum >/dev/null 2>&1; then sha1sum "$1" | cut -d' ' -f1
  else shasum -a 1 "$1" | cut -d' ' -f1; fi
}

for item in "${JARS[@]}"; do
  read -r path expected <<<"$item"
  file="$DEST/$(basename "$path")"
  if [[ -f "$file" && "$(sha1 "$file")" == "$expected" ]]; then
    echo "ok        $(basename "$file")"
    continue
  fi
  echo "baixando  $(basename "$file")"
  curl -fL --retry 3 --progress-bar -o "$file.part" "$MAVEN/$path"
  got="$(sha1 "$file.part")"
  if [[ "$got" != "$expected" ]]; then
    rm -f "$file.part"
    echo "ERRO: SHA-1 diferente para $(basename "$file") (esperado $expected, veio $got)" >&2
    exit 1
  fi
  mv "$file.part" "$file"
done

echo "Pronto: JARs em $DEST"
