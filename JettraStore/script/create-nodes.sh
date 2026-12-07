#!/bin/bash
# Crea N nodos para prueba y operacion local de JettraStore (Java 25+)
# Soporta modo interactivo y no interactivo via argumentos o variables de entorno:
#   JETTRA_NUM_NODES, JETTRA_PORT_MODE (1|2), JETTRA_IP_MODE (1|2),
#   JETTRA_HEAP_OPTION (0..8), JETTRA_PATH_MODE (1|2)
#   o posicionales: ./create-nodes.sh [num_nodes] [port_mode] [ip_mode] [heap_option] [path_mode]
#   o flags: --nodes N --port-mode 1|2 --ip-mode 1|2 --heap 0..8 --path-mode 1|2

echo ":::::::::::::::::::::::::::::::::::::::::::::::::::::::"
echo " "
echo " "
echo " Creacion de nodos"
echo " "
echo " "
echo ":::::::::::::::::::::::::::::::::::::::::::::::::::::::"

# Obtener la ruta absoluta del directorio del proyecto (padre de la carpeta script)
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"

# -----------------------------------------------------------------------------
# FUNCIÓN 1: Actualiza o inserta una propiedad/variable en un archivo
# Parámetros: 1) Ruta del archivo, 2) Clave, 3) Valor, 4) Separador opcional
# -----------------------------------------------------------------------------
update_property() {
    local file="$1"
    local key="$2"
    local value="$3"
    local sep="${4:-=}"
    local escaped_value
    local regex_key="${key//./\\.}"

    escaped_value=$(printf '%s\n' "$value" | sed 's/[&/\]/\\&/g')

    if [ -f "$file" ]; then
        if grep -qE "^[[:space:]]*${regex_key}[[:space:]]*=" "$file"; then
            sed -i -E "s|^[[:space:]]*${regex_key}[[:space:]]*=.*|${key}${sep}${escaped_value}|" "$file"
        else
            printf '%s%s%s\n' "$key" "$sep" "$value" >> "$file"
        fi
    else
        echo "Advertencia: El archivo $file no existe."
    fi
}

read_property_from_file() {
    local file="$1"
    local key="$2"
    local default_val="$3"
    if [ -f "$file" ]; then
        local found
        found=$(grep -E "^[[:space:]]*${key}[[:space:]]*=" "$file" | tail -n 1 | cut -d'=' -f2- | xargs 2>/dev/null || true)
        if [ -n "$found" ]; then
            echo "$found"
            return
        fi
    fi
    echo "$default_val"
}

expand_home_path() {
    local p="$1"
    local user_home="${HOME:-}"
    if [ -z "${user_home}" ]; then
        user_home="$(getent passwd "$(id -u)" 2>/dev/null | cut -d: -f6 || true)"
    fi
    p="${p//\$\{HOME\}/${user_home}}"
    p="${p//\$HOME/${user_home}}"
    case "$p" in
        "~") echo "${user_home}" ;;
        "~/"*) echo "${user_home}/${p:2}" ;;
        *) echo "$p" ;;
    esac
}

increment_storage_path_for_node() {
    local base_path="$1"
    local suffix="$2"
    local trimmed="${base_path%/}"
    if [[ "$trimmed" == */data ]]; then
        local parent="${trimmed%/data}"
        parent=$(printf '%s' "$parent" | sed -E 's/-[0-9]+$//')
        echo "${parent}-${suffix}/data"
    else
        trimmed=$(printf '%s' "$trimmed" | sed -E 's/-[0-9]+$//')
        echo "${trimmed}-${suffix}"
    fi
}

increment_clusterstate_path_for_node() {
    local base_path="$1"
    local suffix="$2"
    local had_trailing_slash=false
    if [[ "$base_path" == */ ]]; then
        had_trailing_slash=true
    fi
    local trimmed="${base_path%/}"
    local result
    if [[ "$trimmed" == */jettra-cluster-state ]]; then
        local parent="${trimmed%/jettra-cluster-state}"
        parent=$(printf '%s' "$parent" | sed -E 's/-[0-9]+$//')
        result="${parent}-${suffix}/jettra-cluster-state"
    elif [[ "$trimmed" == */jettra-cluster/state ]]; then
        local parent="${trimmed%/jettra-cluster/state}"
        parent=$(printf '%s' "$parent" | sed -E 's/-[0-9]+$//')
        result="${parent}-${suffix}/jettra-cluster/state"
    else
        trimmed=$(printf '%s' "$trimmed" | sed -E 's/-[0-9]+$//')
        result="${trimmed}-${suffix}"
    fi
    if [ "$had_trailing_slash" = true ]; then
        echo "${result}/"
    else
        echo "${result}"
    fi
}

# -----------------------------------------------------------------------------
# PERFILES DE MEMORIA JVM (0..8) PARA JAVA 25+
# Establece: HEAP_LABEL, SELECTED_JVM_FLAGS, PER_NODE_EST_MB
# -----------------------------------------------------------------------------
resolve_heap_profile() {
    local opt="$1"
    case "$opt" in
        0)
            HEAP_LABEL="512m (entornos minimos / pruebas ligeras)"
            SELECTED_JVM_FLAGS="-Xms128m -Xmx512m -XX:MaxMetaspaceSize=256m -XX:MaxDirectMemorySize=256m -XX:+UseG1GC -XX:+UseStringDeduplication -XX:CICompilerCount=2"
            PER_NODE_EST_MB=1280
            ;;
        1)
            HEAP_LABEL="1GB (nodos pequenos / desarrollo local liviano)"
            SELECTED_JVM_FLAGS="-Xms256m -Xmx1g -XX:MaxMetaspaceSize=256m -XX:MaxDirectMemorySize=384m -XX:+UseG1GC -XX:+UseStringDeduplication -XX:CICompilerCount=2"
            PER_NODE_EST_MB=1920
            ;;
        2)
            HEAP_LABEL="2GB (nodos estandar de desarrollo y pruebas funcionales)"
            SELECTED_JVM_FLAGS="-Xms512m -Xmx2g -XX:MaxMetaspaceSize=384m -XX:MaxDirectMemorySize=512m -XX:+UseZGC -XX:+UseCompactObjectHeaders"
            PER_NODE_EST_MB=3200
            ;;
        3)
            HEAP_LABEL="3GB (carga moderada y buffers off-heap adicionales)"
            SELECTED_JVM_FLAGS="-Xms768m -Xmx3g -XX:MaxMetaspaceSize=384m -XX:MaxDirectMemorySize=768m -XX:+UseZGC -XX:+UseCompactObjectHeaders"
            PER_NODE_EST_MB=4544
            ;;
        4)
            HEAP_LABEL="4GB (trabajo intermedio / replicacion y consultas)"
            SELECTED_JVM_FLAGS="-Xms1g -Xmx4g -XX:MaxMetaspaceSize=512m -XX:MaxDirectMemorySize=1g -XX:+UseZGC -XX:+UseCompactObjectHeaders"
            PER_NODE_EST_MB=5952
            ;;
        5)
            HEAP_LABEL="5GB (mayor volumen de datos en memoria y off-heap)"
            SELECTED_JVM_FLAGS="-Xms1280m -Xmx5g -XX:MaxMetaspaceSize=512m -XX:MaxDirectMemorySize=1280m -XX:+UseZGC -XX:+UseCompactObjectHeaders"
            PER_NODE_EST_MB=7296
            ;;
        6)
            HEAP_LABEL="6GB (alto rendimiento en maquinas con 16 GB+ de RAM)"
            SELECTED_JVM_FLAGS="-Xms1536m -Xmx6g -XX:MaxMetaspaceSize=512m -XX:MaxDirectMemorySize=1536m -XX:+UseZGC -XX:+UseCompactObjectHeaders"
            PER_NODE_EST_MB=8576
            ;;
        7)
            HEAP_LABEL="7GB (nodos intensivos para MemorySegment y caches)"
            SELECTED_JVM_FLAGS="-Xms1792m -Xmx7g -XX:MaxMetaspaceSize=640m -XX:MaxDirectMemorySize=1792m -XX:+UseZGC -XX:+UseCompactObjectHeaders"
            PER_NODE_EST_MB=9984
            ;;
        8)
            HEAP_LABEL="8GB (perfil maximo recomendado en equipos de 16 GB de RAM)"
            SELECTED_JVM_FLAGS="-Xms2g -Xmx8g -XX:MaxMetaspaceSize=768m -XX:MaxDirectMemorySize=2g -XX:+UseZGC -XX:+UseCompactObjectHeaders"
            PER_NODE_EST_MB=11520
            ;;
        *)
            return 1
            ;;
    esac
    return 0
}

detect_host_ram_mb() {
    local mem_kb=""
    if [ -r /proc/meminfo ]; then
        mem_kb=$(awk '/^MemTotal:/ {print $2; exit}' /proc/meminfo 2>/dev/null || true)
    fi
    if [[ "$mem_kb" =~ ^[0-9]+$ ]] && [ "$mem_kb" -gt 0 ]; then
        echo $((mem_kb / 1024))
        return
    fi
    if command -v free >/dev/null 2>&1; then
        local mem_mb
        mem_mb=$(free -m 2>/dev/null | awk '/^Mem:/ {print $2; exit}' || true)
        if [[ "$mem_mb" =~ ^[0-9]+$ ]] && [ "$mem_mb" -gt 0 ]; then
            echo "$mem_mb"
            return
        fi
    fi
    echo "0"
}

check_host_memory_budget() {
    local nodes_count="$1"
    local per_node_mb="$2"
    local total_est_mb=$((nodes_count * per_node_mb))
    local host_ram_mb
    host_ram_mb=$(detect_host_ram_mb)

    echo ""
    echo "-----------------------------------------------------------------------------"
    echo "Verificacion de Memoria del Host:"
    echo "  Perfil JVM elegido      : ${HEAP_LABEL}"
    echo "  JETTRA_JAVA_OPTS        : \"\${JAVA_OPTS:-${SELECTED_JVM_FLAGS}}\""
    echo "  Estimado total por nodo : ~${per_node_mb} MB (Heap + Metaspace + DirectMemory + overhead JVM)"
    echo "  Nodos a generar         : ${nodes_count} -> Consumo maximo estimado: ~${total_est_mb} MB"

    if [ "$host_ram_mb" -gt 0 ]; then
        local safe_limit_mb=$((host_ram_mb * 85 / 100))
        echo "  RAM total del host      : ${host_ram_mb} MB (umbral recomendado <= ${safe_limit_mb} MB)"
        if [ "$total_est_mb" -gt "$host_ram_mb" ]; then
            echo "  [ADVERTENCIA CRITICA] La memoria total estimada (${total_est_mb} MB) supera la RAM fisica"
            echo "  del equipo (${host_ram_mb} MB). Ejecutar los ${nodes_count} nodos simultaneamente en este host"
            echo "  puede provocar swapping severo o terminacion por el OOM Killer del kernel."
        elif [ "$total_est_mb" -gt "$safe_limit_mb" ]; then
            echo "  [ADVERTENCIA] La memoria estimada (${total_est_mb} MB) supera el 85% de la RAM fisica"
            echo "  (${host_ram_mb} MB), dejando poco margen para el sistema operativo y otros procesos."
        else
            echo "  [OK] La capacidad de memoria del host es suficiente para este despliegue."
        fi
    else
        echo "  [AVISO] No se pudo consultar la RAM total del host (/proc/meminfo o free -m)."
    fi
    echo "-----------------------------------------------------------------------------"
}

# -----------------------------------------------------------------------------
# FUNCIÓN 2: Crea el directorio, copia los archivos y configura el nodo
# Parámetros: 1) Número de nodo, 2) Rol del nodo (ej: PRIMARY, SECONDARY),
#             3) Modo puertos (1 o 2), 4) IP del nodo (opcional),
#             5) Opción de memoria Heap JVM (0..8), 6) Modo paths (1 o 2)
# -----------------------------------------------------------------------------
setup_node() {
    local node_num="$1"
    local node_role="$2"
    local port_mode="${3:-1}"
    local override_ip="${4:-}"
    local heap_opt="${5:-2}"
    local path_mode="${6:-2}"
    local node_suffix="${node_num#node-}"
    local node_dir="$HOME/jettra-$node_num"
    local mp_source="$PROJECT_ROOT/src/main/resources/META-INF/microprofile-config.properties"
    local base_storage_prop
    local base_clusterstate_prop
    base_storage_prop=$(read_property_from_file "$mp_source" 'jettra\.storage\.path' "\$HOME/jettra-storage/data")
    base_clusterstate_prop=$(read_property_from_file "$mp_source" 'jettra\.clusterstate\.path' "\$HOME/jettra-storage/jettra-cluster-state")

    local storage_prop_path
    local clusterstate_prop_path
    if [ "$path_mode" = "1" ]; then
        storage_prop_path="$base_storage_prop"
        clusterstate_prop_path="$base_clusterstate_prop"
    else
        storage_prop_path=$(increment_storage_path_for_node "$base_storage_prop" "$node_suffix")
        clusterstate_prop_path=$(increment_clusterstate_path_for_node "$base_clusterstate_prop" "$node_suffix")
    fi

    local storage_fs_path
    local clusterstate_fs_path
    storage_fs_path=$(expand_home_path "$storage_prop_path")
    clusterstate_fs_path=$(expand_home_path "$clusterstate_prop_path")

    # Nota: microprofile-config.properties se copia dentro de config/, por lo que la ruta relativa interna es config/microprofile-config.properties
    local config_file="$node_dir/config/microprofile-config.properties"
    local start_node_file="$node_dir/start-node.sh"

    echo "------------------------------------------------"
    echo "Configurando Nodo $node_num (Rol: $node_role)"

    # 1. Crear directorios del nodo, almacenamiento y estado persistente del clúster (RF-92: nunca crea ~/jettra-cluster-state)
    mkdir -p "$node_dir/config"
    mkdir -p "$storage_fs_path"
    mkdir -p "$clusterstate_fs_path"

    # 2. Copiar archivos base de configuración desde src/main/resources (cluster.config solo para PRIMARY)
    if [ "$node_role" = "PRIMARY" ]; then
        cp "$PROJECT_ROOT/src/main/resources/cluster.config" "$node_dir/config/"
    fi
    cp "$PROJECT_ROOT/src/main/resources/META-INF/microprofile-config.properties" "$node_dir/config/"

    # 3. Copiar archivo start-node.sh desde la carpeta script/ y ajustar ruta del jar + JETTRA_JAVA_OPTS
    cp "$PROJECT_ROOT/script/start-node.sh" "$node_dir/"
    if [ -f "$start_node_file" ]; then
        sed -i 's|-jar target/|-jar |g' "$start_node_file"
        NEW_JETTRA_LINE=" JETTRA_JAVA_OPTS=\"\${JAVA_OPTS:-${SELECTED_JVM_FLAGS}}\"" \
        awk '{
            if ($0 ~ /^[[:space:]]*JETTRA_JAVA_OPTS=/) {
                print ENVIRON["NEW_JETTRA_LINE"]
            } else {
                print $0
            }
        }' "$start_node_file" > "${start_node_file}.tmp" && mv "${start_node_file}.tmp" "$start_node_file"
    fi

    # 3b. Copiar docker-compose.yml a cada nodo sin modificar el archivo original
    #     En PRIMARY se conserva intacto (salvo que se elija un perfil de heap distinto al base 2GB);
    #     en nodos SECONDARY se sustituye node-01 -> node-# y PRIMARY -> SECONDARY
    local source_compose="$PROJECT_ROOT/docker-compose.yml"
    local node_compose="$node_dir/docker-compose.yml"
    if [ -f "$source_compose" ]; then
        cp "$source_compose" "$node_compose"
        if [ "$node_role" != "PRIMARY" ]; then
            sed -i -E \
                -e "/^[[:space:]]*#/! s~([[:space:]:=-])node-01([^0-9]|$)~\\1${node_num}\\2~g" \
                -e "/^[[:space:]]*#/! s~(:|=|:-)PRIMARY([^A-Z_\"']|$)~\\1${node_role}\\2~g" \
                "$node_compose"
        fi
        if [ "$heap_opt" != "2" ]; then
            NEW_COMPOSE_LINE="      - JAVA_OPTS=\${JAVA_OPTS:-${SELECTED_JVM_FLAGS}}" \
            NEW_MEM_LIMIT="    mem_limit: ${PER_NODE_EST_MB}m" \
            awk '{
                if ($0 ~ /^[[:space:]]*-[[:space:]]*JAVA_OPTS=/) {
                    print ENVIRON["NEW_COMPOSE_LINE"]
                } else if ($0 ~ /^[[:space:]]*mem_limit:/) {
                    print ENVIRON["NEW_MEM_LIMIT"]
                } else {
                    print $0
                }
            }' "$node_compose" > "${node_compose}.tmp" && mv "${node_compose}.tmp" "$node_compose"
        fi
    fi

    # 4. Copiar el archivo uber jar desde la carpeta target/
    cp "$PROJECT_ROOT/target/JettraStore-1.0-SNAPSHOT-uber.jar" "$node_dir/"

    # 5. Actualizar propiedades en microprofile-config.properties dentro del nodo
    local node_idx_num=$((10#$node_suffix))
    local mp_source="$PROJECT_ROOT/src/main/resources/META-INF/microprofile-config.properties"
    local base_grpc_port
    local base_rest_port
    base_grpc_port=$(read_property_from_file "$mp_source" 'cluster\.node\.grpc\.port' "50001")
    base_rest_port=$(read_property_from_file "$mp_source" 'cluster\.node\.rest\.port' "60001")
    local grpc_port
    local rest_port
# cambia aristides
    if [ "$port_mode" = "1" ]; then
        grpc_port="$base_grpc_port"
        rest_port="$base_rest_port"
    else
        grpc_port=$((base_grpc_port + node_idx_num - 1))
        rest_port=$((base_rest_port + node_idx_num - 1))
    fi
    local base_ip
    base_ip=$(read_property_from_file "$mp_source" 'cluster\.node\.ip' "127.0.0.1")
    local effective_ip="${override_ip:-$base_ip}"
    update_property "$config_file" "cluster.node.id" "$node_num" "="
    update_property "$config_file" "cluster.node.role" "$node_role" "="
    update_property "$config_file" "cluster.node.ip" "$effective_ip" " = "
    update_property "$config_file" "cluster.node.grpc.port" "$grpc_port" " = "
    update_property "$config_file" "cluster.node.rest.port" "$rest_port" " = "
    update_property "$config_file" "jettra.storage.path" "$storage_prop_path" " = "
    update_property "$config_file" "jettra.clusterstate.path" "$clusterstate_prop_path" " = "

    # 6. Dar permisos de ejecución al script start-node.sh del nodo (lee todo desde microprofile-config.properties)
    chmod +x "$start_node_file"

    echo "... Directorio de trabajo [$node_dir]"
    echo "... IP Nodo  [$effective_ip] | Puertos [gRPC: $grpc_port | REST: $rest_port]"
    echo "... Memoria JVM [Perfil $heap_opt: $HEAP_LABEL]"
    echo "... Ruta de almacenamiento [$storage_prop_path]"
    echo "... Estado del cluster [$clusterstate_prop_path]"
}

# -----------------------------------------------------------------------------
# FUNCIÓN 3: Sincroniza config/cluster.config del nodo PRIMARY (RF-70)
#   ACCION-1: Si port_mode=1 (mismos puertos), asigna los puertos base de microprofile-config.properties
#             a cluster.node.<N>.grpc.port y rest.port de PRIMARY y SECONDARY en cluster.config.
#             Si port_mode=2 (incrementar), mantiene/asigna puertos base en PRIMARY e incrementa en SECONDARY.
#   ACCION-2: Si ip_mode=2 (IP computador actual), actualiza cluster.node.<N>.ip
#             Si ip_mode=1 (conservar IP), NO modifica las IPs en cluster.config
# -----------------------------------------------------------------------------
sync_primary_cluster_config() {
    local primary_cluster_cfg="$HOME/jettra-node-01/config/cluster.config"
    local nodes_count="$1"
    local p_mode="$2"
    local i_mode="$3"
    local detected_ip="${4:-}"
    local mp_source="$PROJECT_ROOT/src/main/resources/META-INF/microprofile-config.properties"

    if [ ! -f "$primary_cluster_cfg" ]; then
        return 0
    fi

    local base_grpc_port
    local base_rest_port
    base_grpc_port=$(read_property_from_file "$mp_source" 'cluster\.node\.grpc\.port' "50001")
    base_rest_port=$(read_property_from_file "$mp_source" 'cluster\.node\.rest\.port' "60001")

    # Determinar el máximo índice de nodo presente en cluster.config vs nodes_count
    local max_cfg_idx
    max_cfg_idx=$(grep -oE '^[[:space:]]*cluster\.node\.[0-9]+\.' "$primary_cluster_cfg" 2>/dev/null \
        | sed -E 's/^[[:space:]]*cluster\.node\.([0-9]+)\..*/\1/' \
        | sort -n | tail -n 1 || true)
    max_cfg_idx="${max_cfg_idx:-0}"
    local limit_idx="$nodes_count"
    if [ "$max_cfg_idx" -gt "$limit_idx" ]; then
        limit_idx="$max_cfg_idx"
    fi

    for (( k=1; k<=limit_idx; k++ )); do
        if [ "$k" -gt "$max_cfg_idx" ]; then
            printf -v k_node_id "node-%02d" "$k"
            local k_role="SECONDARY"
            [ "$k" -eq 1 ] && k_role="PRIMARY"
            local k_default_ip
            k_default_ip=$(read_property_from_file "$mp_source" 'cluster\.node\.ip' "127.0.0.1")
            update_property "$primary_cluster_cfg" "cluster.node.${k}.id" "$k_node_id" " = "
            update_property "$primary_cluster_cfg" "cluster.node.${k}.role" "$k_role" " = "
            update_property "$primary_cluster_cfg" "cluster.node.${k}.ip" "$k_default_ip" " = "
        fi

        # ACCION-1: sincroniza puertos de PRIMARY y SECONDARY segun port_mode (1=mismos, 2=incrementales)
        local k_grpc
        local k_rest
        if [ "$p_mode" = "1" ]; then
            k_grpc="$base_grpc_port"
            k_rest="$base_rest_port"
        else
            k_grpc=$((base_grpc_port + k - 1))
            k_rest=$((base_rest_port + k - 1))
        fi
        update_property "$primary_cluster_cfg" "cluster.node.${k}.grpc.port" "$k_grpc" " = "
        update_property "$primary_cluster_cfg" "cluster.node.${k}.rest.port" "$k_rest" " = "

        # ACCION-2: solo actualiza IPs si ip_mode=2 (IP del computador actual)
        if [ "$i_mode" = "2" ] && [ -n "$detected_ip" ]; then
            update_property "$primary_cluster_cfg" "cluster.node.${k}.ip" "$detected_ip" " = "
        fi
    done

    echo "------------------------------------------------"
    echo "Actualizado config/cluster.config en nodo PRIMARY [$primary_cluster_cfg]:"
    if [ "$p_mode" = "1" ]; then
        echo "  - ACCION-1: Mismos puertos ($base_grpc_port/$base_rest_port) aplicados a PRIMARY y SECONDARY"
    else
        echo "  - ACCION-1: Puertos incrementales aplicados desde $base_grpc_port/$base_rest_port"
    fi
    [ "$i_mode" = "2" ] && [ -n "$detected_ip" ] && echo "  - ACCION-2: IP del host aplicada a cada nodo (cluster.node.<N>.ip = $detected_ip)"
}

# -----------------------------------------------------------------------------
# PARSEO DE ARGUMENTOS NO INTERACTIVOS / VARIABLES DE ENTORNO
# -----------------------------------------------------------------------------
ARG_NODES=""
ARG_PORT_MODE=""
ARG_IP_MODE=""
ARG_HEAP_OPT=""
ARG_PATH_MODE=""

while [ $# -gt 0 ]; do
    case "$1" in
        --nodes|-n)
            ARG_NODES="$2"; shift 2 ;;
        --port-mode|-p)
            ARG_PORT_MODE="$2"; shift 2 ;;
        --ip-mode|-i)
            ARG_IP_MODE="$2"; shift 2 ;;
        --heap|--heap-option|-m)
            ARG_HEAP_OPT="$2"; shift 2 ;;
        --path-mode|-d)
            ARG_PATH_MODE="$2"; shift 2 ;;
        --help|-h)
            echo "Uso: $0 [num_nodes] [port_mode:1|2] [ip_mode:1|2] [heap_option:0..8] [path_mode:1|2]"
            echo "  O flags: --nodes N --port-mode 1|2 --ip-mode 1|2 --heap 0..8 --path-mode 1|2"
            echo "  O env:   JETTRA_NUM_NODES, JETTRA_PORT_MODE, JETTRA_IP_MODE, JETTRA_HEAP_OPTION, JETTRA_PATH_MODE"
            exit 0 ;;
        *)
            if [ -z "$ARG_NODES" ]; then
                ARG_NODES="$1"
            elif [ -z "$ARG_PORT_MODE" ]; then
                ARG_PORT_MODE="$1"
            elif [ -z "$ARG_IP_MODE" ]; then
                ARG_IP_MODE="$1"
            elif [ -z "$ARG_HEAP_OPT" ]; then
                ARG_HEAP_OPT="$1"
            elif [ -z "$ARG_PATH_MODE" ]; then
                ARG_PATH_MODE="$1"
            else
                echo "Error: Argumento no reconocido '$1'."
                exit 1
            fi
            shift ;;
    esac
done

# -----------------------------------------------------------------------------
# EJECUCIÓN PRINCIPAL: Solicita cantidad de nodos, puertos, IP y Heap JVM
# -----------------------------------------------------------------------------
num_nodes="${ARG_NODES:-${JETTRA_NUM_NODES:-}}"
if [ -z "$num_nodes" ]; then
    read -r -p "Ingrese la cantidad de nodos a crear (por defecto 3): " num_nodes || num_nodes=""
    num_nodes="${num_nodes:-3}"
fi

if ! [[ "$num_nodes" =~ ^[0-9]+$ ]] || [ "$num_nodes" -lt 1 ]; then
    echo "Error: Debe ingresar un numero entero mayor o igual a 1."
    exit 1
fi

port_mode="${ARG_PORT_MODE:-${JETTRA_PORT_MODE:-}}"
if [ -z "$port_mode" ]; then
    echo ""
echo ""
echo ""
   echo "============================================================================="
    echo "|   Configurar Puertos grpc/rest de (microprofile-config.properties)"
   echo "============================================================================="
    echo "| "
    echo "|     1. Usar los mismos puertos para todos los nodos"
    echo "|     2. Incrementar automaticamente los puertos con cada nodo"
  
    read -r -p "  Ingrese 1 o 2: " port_mode || port_mode=""
    port_mode="${port_mode:-1}"
fi

if [ "$port_mode" != "1" ] && [ "$port_mode" != "2" ]; then
    echo "Error: Opcion invalida '$port_mode'. Debe ingresar 1 o 2."
    exit 1
fi

ip_mode="${ARG_IP_MODE:-${JETTRA_IP_MODE:-}}"
if [ -z "$ip_mode" ]; then
   echo "============================================================================="
    echo "|"
    echo "|   Modificar cluster.node.ip de microprofile-config.properties"
   echo "============================================================================="
    echo "|     1. Conservar el establecido en cluster.node.ip"
    echo "|     2. Reemplazarlo por el IP del computador actual"
    read -r -p "Seleccione 1 o 2.: " ip_mode || ip_mode=""
    ip_mode="${ip_mode:-1}"
fi

if [ "$ip_mode" != "1" ] && [ "$ip_mode" != "2" ]; then
    echo "Error: Opcion invalida '$ip_mode'. Debe ingresar 1 o 2."
    exit 1
fi

heap_option="${ARG_HEAP_OPT:-${JETTRA_HEAP_OPTION:-}}"
if [ -n "$heap_option" ]; then
    if ! [[ "$heap_option" =~ ^[0-8]$ ]]; then
        echo "Error: Opcion de memoria JVM invalida '$heap_option'. Debe ser un numero entre 0 y 8."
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
                heap_option="2"
                break
            fi
            echo "Error: Entrada finalizada sin seleccionar una opcion valida (0-8)."
            exit 1
        fi
        attempt=$((attempt + 1))
        heap_input="${heap_input:-2}"
        if [[ "$heap_input" =~ ^[0-8]$ ]]; then
            heap_option="$heap_input"
            break
        fi
        echo "Opcion invalida '$heap_input'. Por favor ingrese un numero entre 0 y 8."
    done
fi

resolve_heap_profile "$heap_option"
check_host_memory_budget "$num_nodes" "$PER_NODE_EST_MB"

path_mode="${ARG_PATH_MODE:-${JETTRA_PATH_MODE:-}}"
if [ -n "$path_mode" ]; then
    if [ "$path_mode" != "1" ] && [ "$path_mode" != "2" ]; then
        echo "Error: Opcion de ajuste de path invalida '$path_mode'. Debe ser 1 o 2."
        exit 1
    fi
else
    echo ""
echo ""
echo ""
   echo "============================================================================="
    echo "  Ajustes del path en microprofile-config.properties"
    echo "      (jettra.storage.path)"
    echo "      (jettra.clusterstate.path)"
    echo "     1. Mantener el mismo en todos los nodos"
    echo "     2. Incrementar con el numero de nodo"
   echo "============================================================================="
    path_attempt=0
    while true; do
        if ! read -r -p "    Seleccione 1 o 2 [2]: " path_input; then
            if [ "$path_attempt" -eq 0 ]; then
                path_mode="2"
                break
            fi
            echo "Error: Entrada finalizada sin seleccionar una opcion valida (1 o 2)."
            exit 1
        fi
        path_attempt=$((path_attempt + 1))
        path_input="${path_input:-2}"
        if [ "$path_input" = "1" ] || [ "$path_input" = "2" ]; then
            path_mode="$path_input"
            break
        fi
        echo "Opcion invalida '$path_input'. Por favor ingrese 1 o 2."
    done
fi

node_ip_override=""
if [ "$ip_mode" = "2" ]; then
    node_ip_override=$(ip route get 1.1.1.1 2>/dev/null | awk '{for(i=1;i<=NF;i++) if($i=="src") {print $(i+1); exit}}' || true)
    if [ -z "$node_ip_override" ]; then
        node_ip_override=$(hostname -I 2>/dev/null | awk '{print $1}' || true)
    fi
    if [ -z "$node_ip_override" ]; then
        echo "Advertencia: No se pudo detectar una IP de red activa; se conservara cluster.node.ip de microprofile-config.properties."
    else
        echo "... IP detectada del computador actual: $node_ip_override"
    fi
fi

for (( i=1; i<=num_nodes; i++ )); do
    printf -v node_id "node-%02d" "$i"
    if [ "$i" -eq 1 ]; then
        role="PRIMARY"
    else
        role="SECONDARY"
    fi
    setup_node "$node_id" "$role" "$port_mode" "$node_ip_override" "$heap_option" "$path_mode"
done

sync_primary_cluster_config "$num_nodes" "$port_mode" "$ip_mode" "$node_ip_override"

echo ""
echo "_____________________________________________________________________________"
echo "......      PROCESO FINALIZADO      ......"
echo "......   Ingrese a cada directorio"
echo "......  Verifique el archivo config/cluster.config"
echo "......   Ejecute ./start-node.sh"
echo "_____________________________________________________________________________"
