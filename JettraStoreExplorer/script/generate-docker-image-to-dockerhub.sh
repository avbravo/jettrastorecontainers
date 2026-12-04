#!/usr/bin/env bash
# Genera la imagen y la sube a Docker Hub usando la versión de pom.xml y selección interactiva (RF-78)
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
POM_FILE="${PROJECT_ROOT}/pom.xml"
SOURCE_DOCKERFILE="${PROJECT_ROOT}/Dockerfile"
TEMP_DOCKERFILE="${SCRIPT_DIR}/Dockerfile"

cleanup_temp_dockerfile() {
  if [ -f "$TEMP_DOCKERFILE" ]; then
    rm -f "$TEMP_DOCKERFILE"
  fi
}
trap cleanup_temp_dockerfile EXIT INT TERM

resolve_heap_profile() {
  local opt="$1"
  case "$opt" in
    0)
      HEAP_LABEL="512m"
      SELECTED_JAVA_OPTS="-Xms128m -Xmx512m -XX:MaxMetaspaceSize=256m -XX:MaxDirectMemorySize=256m -XX:+UseG1GC -XX:+UseStringDeduplication -XX:CICompilerCount=2"
      ;;
    1)
      HEAP_LABEL="1GB"
      SELECTED_JAVA_OPTS="-Xms256m -Xmx1g -XX:MaxMetaspaceSize=256m -XX:MaxDirectMemorySize=384m -XX:+UseG1GC -XX:+UseStringDeduplication -XX:CICompilerCount=2"
      ;;
    2)
      HEAP_LABEL="2GB"
      SELECTED_JAVA_OPTS="-Xms512m -Xmx2g -XX:MaxMetaspaceSize=384m -XX:MaxDirectMemorySize=512m -XX:+UseZGC -XX:+UseCompactObjectHeaders"
      ;;
    3)
      HEAP_LABEL="3GB"
      SELECTED_JAVA_OPTS="-Xms768m -Xmx3g -XX:MaxMetaspaceSize=384m -XX:MaxDirectMemorySize=768m -XX:+UseZGC -XX:+UseCompactObjectHeaders"
      ;;
    4)
      HEAP_LABEL="4GB"
      SELECTED_JAVA_OPTS="-Xms1g -Xmx4g -XX:MaxMetaspaceSize=512m -XX:MaxDirectMemorySize=1g -XX:+UseZGC -XX:+UseCompactObjectHeaders"
      ;;
    5)
      HEAP_LABEL="5GB"
      SELECTED_JAVA_OPTS="-Xms1280m -Xmx5g -XX:MaxMetaspaceSize=512m -XX:MaxDirectMemorySize=1280m -XX:+UseZGC -XX:+UseCompactObjectHeaders"
      ;;
    6)
      HEAP_LABEL="6GB"
      SELECTED_JAVA_OPTS="-Xms1536m -Xmx6g -XX:MaxMetaspaceSize=512m -XX:MaxDirectMemorySize=1536m -XX:+UseZGC -XX:+UseCompactObjectHeaders"
      ;;
    7)
      HEAP_LABEL="7GB"
      SELECTED_JAVA_OPTS="-Xms1792m -Xmx7g -XX:MaxMetaspaceSize=640m -XX:MaxDirectMemorySize=1792m -XX:+UseZGC -XX:+UseCompactObjectHeaders"
      ;;
    8)
      HEAP_LABEL="8GB"
      SELECTED_JAVA_OPTS="-Xms2g -Xmx8g -XX:MaxMetaspaceSize=768m -XX:MaxDirectMemorySize=2g -XX:+UseZGC -XX:+UseCompactObjectHeaders"
      ;;
    *)
      return 1
      ;;
  esac
  return 0
}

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

if [ ! -f "$SOURCE_DOCKERFILE" ]; then
  echo "Error: No se encontro Dockerfile en $SOURCE_DOCKERFILE" >&2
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

# Menú de Memoria Asignada al Heap (JVM)
OPCION_HEAP="${JETTRA_HEAP_OPTION:-}"
if [ -n "$OPCION_HEAP" ]; then
  if ! [[ "$OPCION_HEAP" =~ ^[0-8]$ ]]; then
    echo "Error: Opcion de memoria Heap invalida ('$OPCION_HEAP'). Debe ser un numero entre 0 y 8." >&2
    exit 1
  fi
else
  echo ""
  echo "============================================================================="
  echo "               Memoria Asignada al Heap (JVM)                                "
  echo "============================================================================="
  echo "0. 512m  (-Xms128m  -Xmx512m | G1GC | Metaspace 256m | Direct 256m)"
  echo "1. 1GB   (-Xms256m  -Xmx1g   | G1GC | Metaspace 256m | Direct 384m)"
  echo "2. 2GB   (-Xms512m  -Xmx2g   | ZGC  | Metaspace 384m | Direct 512m) [Por defecto]"
  echo "3. 3GB   (-Xms768m  -Xmx3g   | ZGC  | Metaspace 384m | Direct 768m)"
  echo "4. 4GB   (-Xms1g    -Xmx4g   | ZGC  | Metaspace 512m | Direct 1g)"
  echo "5. 5GB   (-Xms1280m -Xmx5g   | ZGC  | Metaspace 512m | Direct 1280m)"
  echo "6. 6GB   (-Xms1536m -Xmx6g   | ZGC  | Metaspace 512m | Direct 1536m)"
  echo "7. 7GB   (-Xms1792m -Xmx7g   | ZGC  | Metaspace 640m | Direct 1792m)"
  echo "8. 8GB   (-Xms2g    -Xmx8g   | ZGC  | Metaspace 768m | Direct 2g)"
  echo "-----------------------------------------------------------------------------"
  attempt=0
  while true; do
    if ! read -r -p "Seleccione memoria Heap JVM (0-8) [2]: " heap_input; then
      if [ "$attempt" -eq 0 ]; then
        OPCION_HEAP="2"
        break
      fi
      echo "Error: Entrada finalizada sin seleccionar una opcion valida (0-8)." >&2
      exit 1
    fi
    attempt=$((attempt + 1))
    heap_input="${heap_input:-2}"
    if [[ "$heap_input" =~ ^[0-8]$ ]]; then
      OPCION_HEAP="$heap_input"
      break
    fi
    echo "Error: Opcion invalida ('$heap_input'). Debe elegir un numero entre 0 y 8." >&2
  done
fi

resolve_heap_profile "$OPCION_HEAP"
echo "Perfil Heap JVM seleccionado: ${OPCION_HEAP} (${HEAP_LABEL}) -> JAVA_OPTS=\"${SELECTED_JAVA_OPTS}\""

# Copiar Dockerfile original a ubicación temporal en SCRIPT_DIR y actualizar JAVA_OPTS sin alterar el original
cp "$SOURCE_DOCKERFILE" "$TEMP_DOCKERFILE"
NEW_JAVA_TOOL_LINE='    JAVA_TOOL_OPTIONS="-XX:+UseContainerSupport -XX:+UnlockExperimentalVMOptions -XX:+UseCompactObjectHeaders -XX:MaxRAMPercentage=70.0 --enable-preview --enable-native-access=ALL-UNNAMED" \' \
NEW_JAVA_OPTS_LINE="    JAVA_OPTS=\"${SELECTED_JAVA_OPTS}\"" \
awk '{
  if ($0 ~ /^[[:space:]]*JAVA_TOOL_OPTIONS=/) {
    print ENVIRON["NEW_JAVA_TOOL_LINE"]
  } else if ($0 ~ /^[[:space:]]*JAVA_OPTS=/) {
    print ENVIRON["NEW_JAVA_OPTS_LINE"]
  } else {
    print $0
  }
}' "$TEMP_DOCKERFILE" > "${TEMP_DOCKERFILE}.tmp" && mv "${TEMP_DOCKERFILE}.tmp" "$TEMP_DOCKERFILE"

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

# 2. Construir la imagen Docker usando el Dockerfile temporal en script/ sobre el contexto del proyecto
docker build -f "$TEMP_DOCKERFILE" "${BUILD_ARGS[@]}" .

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

# 7. Eliminar Dockerfile temporal al finalizar
cleanup_temp_dockerfile

echo ""
echo "======================================================="
echo " Versiones subidas correctamente a Docker Hub:"
for hub_tag in "${HUB_TAGS[@]}"; do
  echo "  - ${hub_tag}"
done
echo "======================================================="
