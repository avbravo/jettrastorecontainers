#!/bin/bash
# Crea N nodos para prueba de la aplicacion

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

    escaped_value=$(printf '%s\n' "$value" | sed 's/[&/\]/\\&/g')

    if [ -f "$file" ]; then
        if grep -qE "^[[:space:]]*${key}[[:space:]]*=" "$file"; then
            sed -i -E "s|^[[:space:]]*${key}[[:space:]]*=.*|${key}${sep}${escaped_value}|" "$file"
        else
            printf '%s%s%s\n' "$key" "$sep" "$value" >> "$file"
        fi
    else
        echo "Advertencia: El archivo $file no existe."
    fi
}

# -----------------------------------------------------------------------------
# FUNCIÓN 2: Crea el directorio, copia los archivos y configura el nodo
# Parámetros: 1) Número de nodo, 2) Rol del nodo (ej: PRIMARY, SECONDARY)
# -----------------------------------------------------------------------------
setup_node() {
    local node_num="$1"
    local node_role="$2"
    local node_suffix="${node_num#node-}"
    local node_dir="$HOME/jettra-$node_num"
    local storage_fs_path="$HOME/jettra-storage-${node_suffix}/data"
    local storage_prop_path="~/jettra-storage-${node_suffix}/data"
    local state_fs_path="$HOME/jettra-storage-${node_suffix}/statedir"
    local state_prop_path="~/jettra-storage-${node_suffix}/statedir"
    # Nota: microprofile-config.properties se copia dentro de config/, por lo que la ruta relativa interna es config/microprofile-config.properties
    local config_file="$node_dir/config/microprofile-config.properties"
    local start_node_file="$node_dir/start-node.sh"

    echo "------------------------------------------------"
    echo "Configurando Nodo $node_num (Rol: $node_role)"

    # 1. Crear directorios del nodo, almacenamiento y estado persistente del clúster
    mkdir -p "$node_dir/config"
    mkdir -p "$storage_fs_path"
    mkdir -p "$state_fs_path"

    # 2. Copiar archivos base de configuración desde src/main/resources (cluster.config solo para PRIMARY)
    if [ "$node_role" = "PRIMARY" ]; then
        cp "$PROJECT_ROOT/src/main/resources/cluster.config" "$node_dir/config/"
    fi
    cp "$PROJECT_ROOT/src/main/resources/META-INF/microprofile-config.properties" "$node_dir/config/"

    # 3. Copiar archivo start-node.sh desde la carpeta script/ y ajustar la ruta del jar
    cp "$PROJECT_ROOT/script/start-node.sh" "$node_dir/"
    if [ -f "$start_node_file" ]; then
        sed -i 's|-jar target/|-jar |g' "$start_node_file"
    fi

    # 3b. Copiar docker-compose.yml a cada nodo sin modificar el archivo original
    #     En PRIMARY se conserva intacto; en nodos SECONDARY se sustituye node-01 -> node-# y PRIMARY -> SECONDARY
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
    fi

    # 4. Copiar el archivo uber jar desde la carpeta target/
    cp "$PROJECT_ROOT/target/JettraStore-1.0-SNAPSHOT-uber.jar" "$node_dir/"

    # 5. Actualizar propiedades en microprofile-config.properties dentro del nodo
    local node_idx_num=$((10#$node_suffix))
    local grpc_port=$((50000 + node_idx_num))
    local rest_port=$((60000 + node_idx_num))
    update_property "$config_file" "cluster.node.id" "$node_num" "="
    update_property "$config_file" "cluster.node.role" "$node_role" "="
    update_property "$config_file" "cluster.node.ip" "127.0.0.1" " = "
    update_property "$config_file" "cluster.node.grpc.port" "$grpc_port" " = "
    update_property "$config_file" "cluster.node.rest.port" "$rest_port" " = "
    update_property "$config_file" "jettra.storage.path" "$storage_prop_path" " = "
    update_property "$config_file" "jettra.cluster_state_config_dir" "$state_prop_path" "="

    # 6. Dar permisos de ejecución al script start-node.sh del nodo (lee todo desde microprofile-config.properties)
    chmod +x "$start_node_file"

    echo "... Directorio de trabajo [$node_dir]"
    echo "... Ruta de almacenamiento [$storage_prop_path]"
}

# -----------------------------------------------------------------------------
# EJECUCIÓN PRINCIPAL: Solicita cantidad de nodos y genera PRIMARY + SECONDARY
# -----------------------------------------------------------------------------
read -r -p "Ingrese la cantidad de nodos a crear (por defecto 3): " num_nodes
num_nodes="${num_nodes:-3}"

if ! [[ "$num_nodes" =~ ^[0-9]+$ ]] || [ "$num_nodes" -lt 1 ]; then
    echo "Error: Debe ingresar un numero entero mayor o igual a 1."
    exit 1
fi

for (( i=1; i<=num_nodes; i++ )); do
    printf -v node_id "node-%02d" "$i"
    if [ "$i" -eq 1 ]; then
        role="PRIMARY"
    else
        role="SECONDARY"
    fi
    setup_node "$node_id" "$role"
done

echo ""
echo "_____________________________________________________________________________"
echo "......      PROCESO FINALIZADO      ......"
echo "......   Ingrese a cada directorio"
echo "......  Verifique el archivo config/cluster.config"
echo "......   Ejecute ./start-node.sh"
echo "_____________________________________________________________________________"