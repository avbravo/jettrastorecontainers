#!/usr/bin/env bash
# Genera la imagen y la sube a Docker Hub usando la versión de pom.xml y selección interactiva
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
POM_FILE="${PROJECT_ROOT}/pom.xml"

echo ":::::::::::::::::::::::::::::::::::::::::::::::::::::::"
echo ""
echo ""
echo " Generar la imagen de JettraStoreExplorer y subirla a Docker Hub (avbravo/jettrastoreexplorer)"
echo ""
echo ""
echo ":::::::::::::::::::::::::::::::::::::::::::::::::::::::"

if [ ! -f "$POM_FILE" ]; then
  echo "Error: No se encontro pom.xml en $POM_FILE" >&2
  exit 1
fi

# Leer versión desde pom.xml (prioriza mvn help:evaluate y hace fallback con awk)
VERSION="$(mvn -f "$POM_FILE" help:evaluate -Dexpression=project.version -q -DforceStdout 2>/dev/null | tr -d '[:space:]')"
if [ -z "$VERSION" ]; then
  VERSION="$(awk -F'[<>]' '/<version>/{print $3; exit}' "$POM_FILE" | tr -d '[:space:]')"
fi

if [ -z "$VERSION" ]; then
  echo "Error: No se pudo obtener la version desde $POM_FILE" >&2
  exit 1
fi

echo ""
echo "Versiones a Generar y subir a Docker hub"
echo "1. Solo ${VERSION}"
echo "2. ${VERSION} && latest"
echo "3. Solo latest"
echo ""
read -r -p "Seleccione una opcion [1-3]: " OPCION_VERSION

BUILD_VERSION=false
BUILD_LATEST=false

case "$OPCION_VERSION" in
  1)
    BUILD_VERSION=true
    ;;
  2)
    BUILD_VERSION=true
    BUILD_LATEST=true
    ;;
  3)
    BUILD_LATEST=true
    ;;
  *)
    echo "Error: Opcion invalida ('$OPCION_VERSION'). Debe elegir 1, 2 o 3." >&2
    exit 1
    ;;
esac

echo ""
echo "Ejecucion de pruebas en Maven"
echo "1. mvn clean -Dmaven.test.skip=true package"
echo "2. mvn clean package"
echo ""
read -r -p "Seleccione una opcion [1-2]: " OPCION_TESTS

MVN_ARGS=()
RUN_TESTS=false

case "$OPCION_TESTS" in
  1)
    MVN_ARGS=(clean -Dmaven.test.skip=true package)
    RUN_TESTS=false
    echo "Validacion: se omitiran los tests de JettraStoreExplorer (-Dmaven.test.skip=true)."
    ;;
  2)
    MVN_ARGS=(clean package)
    RUN_TESTS=true
    echo "Validacion: se ejecutaran los tests de JettraStoreExplorer (JettraTestRunner)."
    ;;
  *)
    echo "Error: Opcion invalida ('$OPCION_TESTS'). Debe elegir 1 o 2." >&2
    exit 1
    ;;
esac

# Construir argumentos de etiquetas (-t) para docker build y listas de tags a publicar
BUILD_ARGS=()
LOCAL_TAGS=()
HUB_TAGS=()

if [ "$BUILD_VERSION" = true ]; then
  BUILD_ARGS+=(-t "jettrastoreexplorer:${VERSION}")
  LOCAL_TAGS+=("jettrastoreexplorer:${VERSION}")
  HUB_TAGS+=("avbravo/jettrastoreexplorer:${VERSION}")
fi

if [ "$BUILD_LATEST" = true ]; then
  BUILD_ARGS+=(-t "jettrastoreexplorer:latest")
  LOCAL_TAGS+=("jettrastoreexplorer:latest")
  HUB_TAGS+=("avbravo/jettrastoreexplorer:latest")
fi

# 1. Compilar y empaquetar el Uber JAR según validación de tests
cd "$PROJECT_ROOT"
if [ "$RUN_TESTS" = true ]; then
  echo "Ejecutando Maven con pruebas habilitadas..."
else
  echo "Ejecutando Maven omitiendo pruebas..."
fi
mvn "${MVN_ARGS[@]}"

# 2. Construir la imagen Docker en el directorio del proyecto
docker build "${BUILD_ARGS[@]}" .

# 3. Verificar las imágenes locales
docker images "jettrastoreexplorer"

# 4. Autenticarse en Docker Hub
docker login -u avbravo

# 5. Etiquetar la imagen local base hacia Docker Hub
BASE_LOCAL_TAG="${LOCAL_TAGS[0]}"
for hub_tag in "${HUB_TAGS[@]}"; do
  docker tag "$BASE_LOCAL_TAG" "$hub_tag"
done

# 6. Publicar en Docker Hub
for hub_tag in "${HUB_TAGS[@]}"; do
  docker push "$hub_tag"
done

echo ""
echo "======================================================="
echo " Versiones subidas correctamente a Docker Hub:"
for hub_tag in "${HUB_TAGS[@]}"; do
  echo "  - ${hub_tag}"
done
echo "======================================================="