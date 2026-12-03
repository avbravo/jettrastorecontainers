# Guia de Instalacion



## Mediante Java -jar
Para generar los nodos ejecute
./script/create-nodes.sh

Se le solicita la cantidad de nodos a crear.

Genera las carpetas jettra-node-# (numero de nodo)

Dentro de cada nodo se crea la siguiente estructura

![](images/00-folder.png)


En el directorio config  encontraras los archivos cluster.congif

![](images/01-cluster.png)

Este contiene la informacion del cluster de los nodos, sera usado por el nodo PRIMARY al ejecutarse 
y replicara informacion a otros nodos.

El archivo /config/microprofile-config.properties tiene la configuracion del nodo a ejecutar

![](images/02-microprofile.png)


**microprofile-config.properties**
Utiliza los parametros
* jettra.storage.path: Ruta para almacenar las bases de datos y objetos.
* jettra.cluster_state_config_dir: Directorio donde se almacena el archivo de informacion del cluster que se distribuye
                                   de manera automatica a todos los nodos del cluster.
* cluster.node.id: El identificador del nodo, debe ser unico en el cluster.
* cluster.node.role : Indica si el nodo es PRIMARY o SECONDARY
* cluster.node.ip: IP del servidor donde va a correr el nodo
* cluster.node.grpc.port: Puerto gprc ( )
* cluster.node.rest.port: Puerto rest ( )

Por ejemplo nodo PRIMARY

``` 
# Perfil activo de configuraciÃ³n MicroProfile
mp.config.profile=production
jettra.storage.path = ~/jettra-storage-02/data
# Configuracion para almacenamiento permanente del estado persistente del clÃºster (cluster-state.config)
jettra.cluster_state_config_dir=~/jettra-storage-02/statedir

# Identificador y Rol del Nodo Local en el ClÃºster (enlaza con cluster.config)
cluster.node.id=node-01
cluster.node.role=PRIMARY
cluster.node.ip = 127.0.0.1
cluster.node.grpc.port = 50001
cluster.node.rest.port = 60001
``` 

Nota: Es recomendable especificar el ip del servidor cuando se usa en un cluster con maquinas con diversos ip.

Lo recomendable es que en **cluster.node.ip** utilice la ip de su equipo y no **127.0.0.1** para evitar que no localice el nodo.


Ejecute el nodo

``` 
./start-node.sh
``` 

Verifica en start-node.sh las configuraciones de la memoria RAM para el JETTRA_JAVA_OPTS

**Ajustes parametros de la maquina Virtual**


JETTRA_JAVA_OPTS="${JAVA_OPTS:--Xms512m -Xmx2g -XX:MaxMetaspaceSize=384m -XX:MaxDirectMemorySize=512m -XX:+UseZGC -XX:+UseCompactObjectHeaders}"


Desglose de cada parámetro para una configuración con menos requerimientos:

${JAVA_OPTS:-...}: Sintaxis de shell que aplica el valor por defecto solo cuando JAVA_OPTS no está definida o está vacía.

-Xms96m: Tamaño inicial del heap de Java fijado en 96 MB. Evita que la JVM tenga que redimensionar el heap repetidamente al arrancar.

-Xmx384m: Tamaño máximo del heap de Java fijado en 384 MB, donde viven los objetos de tu aplicación. Si se supera, se produce OutOfMemoryError: Java heap space.

-XX:MaxMetaspaceSize=192m: Límite máximo para la memoria Metaspace (fuera del heap), usada para metadatos de clases cargadas. Evita que la carga dinámica de clases o classloaders consuman toda la RAM del host.

-XX:MaxDirectMemorySize=192m: Límite máximo para la memoria directa (off-heap, como ByteBuffer.allocateDirect()), habitual en E/S de red, buffers y frameworks reactivos o servidores HTTP.





Se muestra la salida en consola

![](images/03-start.png)


### Ejecutar segundo nodo

Ingrese al directorio del segundo nodo y revise el archivo microprofile-config.properties

![](images/04-node2.png)

Si es necesario algun cambio ajuste los parametros del nodo-02, en el archico microprofile-config.properties.

Lo recomendable es que en **cluster.node.ip** utilice la ip de su equipo y no **127.0.0.1** para evitar que no localice el nodo.


``` 
./start-node.sh
``` 


### Añadir un nodo nuevo al clustar

Para añádir un nodo que no estaba definido en el cluster inicial en /config/cluster.config
del nodo primario. 
Se debe ajustar el archivo config/microprofile-config.properties si hay algun cambio.

Lo recomendable es que en **cluster.node.ip** utilice la ip de su equipo y no **127.0.0.1** para evitar que no localice el nodo.

![](images/05-cluster-nuevo.png)



```  
# Perfil activo de configuraciÃ³n MicroProfile
mp.config.profile=production
jettra.storage.path = ~/jettra-storage-04/data
# Configuracion para almacenamiento permanente del estado persistente del clÃºster (cluster-state.config)
jettra.cluster_state_config_dir=~/jettra-storage-04/statedir

# Identificador y Rol del Nodo Local en el ClÃºster (enlaza con cluster.config)
cluster.node.id=node-04
cluster.node.role=SECONDARY
cluster.node.ip = 127.0.0.1
cluster.node.grpc.port = 50004
cluster.node.rest.port = 60004


``` 
### Reconocer el nodo en el cluster

Los nodos nuevos que no fueron añadidos incialmente al archivo /config/cluster.config del nodo PRIMARY, 
se deben añadir de forma manual mediante JettraStoreShell con el comando add node , o mediante JettraStoreExplorer.

#### Añadir nodo con JettraStoreExplorer

Desde el formulario Cluster añada la informacion del nodo, este se integrara al cluster y se actualizara con la base 
de datos y objetos del nodo PRIMARY.

Observe en el archivo /config/microprofile-config.properties los parametros

```
cluster.node.ip = 127.0.0.1
cluster.node.grpc.port = 50004
```
Ejecute JettraStoreExplorer ingrese al navegador a la direccion [http://0.0.0.0:8085/login](http://0.0.0.0:8085/login)
realice la autentificación.

Se muestra el cluster y los nodos en ejecucion

![](images/06-panel.png)

En la seccion **Registrar Nuevo Nodo en el Clúster**

Ingrese el ip, nombre, puertos para ese nodo y presione el botón **Agregar Nodo**

![](images/07-nodesadd.png)

Se muestra el nodo agregado al cluster

![](images/08-agregado.png)


**Configurar cluster-state.config**

En el menu se puede seleccionar la configuración del cluster de clic en el botón **cluster-state.config**

![](images/09-config.png)



Alli puede modificar la configuracion de puertos e IP

![](images/10-configuracion.png)

Si realiza cambios presione el botón **Guardar y replicar cluster-state.config**  esto replicara a todos los nodos.


Si presiona el botón **SINCRONIZAR TODOS LOS NODOS** se realiza la sincronización de todos los nodos.


**Nota:** 
       Es recomandable usar los ips de cada nodo en lugar de **127.0.0.1**.
        


#### Añadir nodo con JettraStoreShell

Ahora deseamos añadir un nodo desde la consola JettraStoreShell.

Trabajaremos con el nodo-09



Pasos:

1. En el nodo de ejemplo jettra-node-09, revise la configuración del archivo microprofile-config.properties

``` 
# Perfil activo de configuraciÃ³n MicroProfile
mp.config.profile=production
jettra.storage.path = ~/jettra-storage-09/data
# Configuracion para almacenamiento permanente del estado persistente del clÃºster (cluster-state.config)
jettra.cluster_state_config_dir=~/jettra-storage-09/statedir

# Identificador y Rol del Nodo Local en el ClÃºster (enlaza con cluster.config)
cluster.node.id=node-09
cluster.node.role=SECONDARY
cluster.node.ip = 127.0.0.1
cluster.node.grpc.port = 50009
cluster.node.rest.port = 60009

```

Iniciar el nodo-09
```
cd ~/jettra-node-09

./start-node.sh

```


2. Ejecute JettraStoreShell

 Conectarse al cluster

 seleccionar de la lista de conexiones,

 Luego ejecute

```bash
  login admin <password>
```

Ahora ejecute

```bash
 show nodes

```

![](images/12-shownodes.png)

Ahora para añadir el nuevo nodo ejecute el comando add node
cuya sintazis es la siguiente: **add node <id> <host> <port> [ROLE] [REST]**

Ejecute

```bash
add node node-09 127.0.0.1 50009
```

![](images/13-add.png)

Para ver el estado del cluster ejecute nuevamente

```bash
 show nodes

```

![](images/14-shownodes.png)
    

---
## Mediante Docker-compose



Genere la imagen y subala al repositorio de DockerHub mediante
```bash
./script/generate-docker-image-to-dockerhub.sh  

```
![](images/15-docker.png)

el sistema solicita que se indique las versiones a generar:

Versiones a Generar y subir a Docker hub
1. Solo 1.0-SNAPSHOT
2. 1.0-SNAPSHOT && latest
3. Solo latest

Luego indique si desea o no ejecutar los test Maven

Ejecucion de pruebas en Maven
1. mvn clean -Dmaven.test.skip=true package
2. mvn clean package


Despues de la fase de compilación, se solicitara las credenciales de DockerHub
para subir las imagenes al repositorio central.



![](images/16-dockerh.png)

Una vez finalizado puede consultar en DockerHub 
[https://hub.docker.com/repository/docker/avbravo/jettrastore/general](https://hub.docker.com/repository/docker/avbravo/jettrastore/general)

![](images/17-dockerhubrepository.png)


## Defina el nodo PRIMARY

Usaremos docker-compose.yml, el ip se detecta automaticamente del computador actual.

Atributos para indicar el id del nodo por ejemplo **node-01**

* CLUSTER_NODE_ID
* JETTRA_NODE_ID
* NODE_ID_VAL

Definir el rol

* CLUSTER_NODE_ROLE
* JETTRA_NODE_ROLE
* ROLE_UPPER






Archivo docker-compose.yml del nodo PRIMARY

```
services:
  jettrastore:
    image: ${JETTRA_DOCKER_IMAGE:-avbravo/jettrastore:1.0-SNAPSHOT}
    pull_policy: ${JETTRA_PULL_POLICY:-if_not_present}
    container_name: ${JETTRA_CONTAINER_NAME:-jettrastore}
    network_mode: host
    restart: unless-stopped
    stop_grace_period: 30s
    expose:
      - "${JETTRA_CONTAINER_GRPC_PORT:-50001}"
      - "${JETTRA_CONTAINER_REST_PORT:-60001}"
    environment:
      - CLUSTER_NODE_ID=${CLUSTER_NODE_ID:-${JETTRA_NODE_ID:-node-01}}
      - CLUSTER_NODE_ROLE=${CLUSTER_NODE_ROLE:-${JETTRA_NODE_ROLE:-PRIMARY}}
      # AUTO detecta automáticamente la IP LAN del host mediante hostname -I / ip route
      - CLUSTER_NODE_IP=${CLUSTER_NODE_IP:-${JETTRA_NODE_IP:-AUTO}}
      - CLUSTER_NODE_GRPC_PORT=${CLUSTER_NODE_GRPC_PORT:-${JETTRA_HOST_GRPC_PORT:-${JETTRA_CONTAINER_GRPC_PORT:-50001}}}
      - CLUSTER_NODE_REST_PORT=${CLUSTER_NODE_REST_PORT:-${JETTRA_HOST_REST_PORT:-${JETTRA_CONTAINER_REST_PORT:-60001}}}
      - JETTRA_NODE_ID=${CLUSTER_NODE_ID:-${JETTRA_NODE_ID:-node-01}}
      - JETTRA_NODE_ROLE=${CLUSTER_NODE_ROLE:-${JETTRA_NODE_ROLE:-PRIMARY}}
      - JETTRA_NODE_IP=${CLUSTER_NODE_IP:-${JETTRA_NODE_IP:-AUTO}}
      - JETTRA_STORAGE_PATH=/jettra/data
      - JETTRA_INDEX_STORAGE_PATH=/jettra/data/indexes
      - JETTRA_CLUSTER_STATE_CONFIG_DIR=/jettra/cluster-state
      - JETTRA_STORAGE_MODE=${JETTRA_STORAGE_MODE:-OFF_HEAP}
      - JETTRA_MULTINODE_ACTIVE=${JETTRA_MULTINODE_ACTIVE:-on}
      - JETTRA_CLUSTER_MULTINODE_ACTIVE=${JETTRA_MULTINODE_ACTIVE:-on}
      - JETTRA_CLUSTER_PEERS=${JETTRA_CLUSTER_PEERS:-}
      # Opcional y efectivo únicamente cuando CLUSTER_NODE_ROLE=PRIMARY (los SECONDARY ignoran cluster.conf)
      - JETTRA_CLUSTER_CONFIG_PATH=${JETTRA_CLUSTER_CONFIG_PATH:-}
      - JETTRA_GRPC_PORT=${CLUSTER_NODE_GRPC_PORT:-${JETTRA_HOST_GRPC_PORT:-${JETTRA_CONTAINER_GRPC_PORT:-50001}}}
      - JETTRA_REST_PORT=${CLUSTER_NODE_REST_PORT:-${JETTRA_HOST_REST_PORT:-${JETTRA_CONTAINER_REST_PORT:-60001}}}
      - JETTRA_ADMIN_USERNAME=${JETTRA_ADMIN_USERNAME:-admin}
      - JETTRA_ADMIN_PASSWORD=${JETTRA_ADMIN_PASSWORD:-admin-jettra}
      - JETTRA_SAMPLES_AUTOLOAD=${JETTRA_SAMPLES_AUTOLOAD:-false}
      - JAVA_OPTS=${JAVA_OPTS:--Xms512m -Xmx2g -XX:MaxMetaspaceSize=256m -XX:MaxDirectMemorySize=512m -XX:+UseZGC -XX:+UseCompactObjectHeaders}
      #- JAVA_OPTS=${JAVA_OPTS:--Xms96m -Xmx384m -XX:MaxMetaspaceSize=192m -XX:MaxDirectMemorySize=192m}
    entrypoint:
      - sh
      - -c
      - |
        STATE_DIR="$${JETTRA_CLUSTER_STATE_CONFIG_DIR:-/jettra/cluster-state}"
        mkdir -p "$$STATE_DIR" "$${JETTRA_STORAGE_PATH:-/jettra/data}"
        NODE_ID_VAL="$${CLUSTER_NODE_ID:-$${JETTRA_NODE_ID:-node-01}}"
        ROLE_UPPER=$$(printf '%s' "$${CLUSTER_NODE_ROLE:-$${JETTRA_NODE_ROLE:-PRIMARY}}" | tr '[:lower:]' '[:upper:]')
        NODE_IP_VAL="$${CLUSTER_NODE_IP:-$${JETTRA_NODE_IP:-AUTO}}"
        if [ "$$NODE_IP_VAL" = "AUTO" ] || [ "$$NODE_IP_VAL" = "auto" ] || [ -z "$$NODE_IP_VAL" ]; then
          NODE_IP_VAL=$$(hostname -I 2>/dev/null | awk '{print $$1}')
          if [ -z "$$NODE_IP_VAL" ]; then
            NODE_IP_VAL=$$(ip -4 route get 1.1.1.1 2>/dev/null | awk '{for(i=1;i<=NF;i++) if($$i=="src") {print $$(i+1); exit}}')
          fi
          if [ -z "$$NODE_IP_VAL" ]; then NODE_IP_VAL=127.0.0.1; fi
        fi
        export CLUSTER_NODE_IP="$$NODE_IP_VAL"
        export JETTRA_NODE_IP="$$NODE_IP_VAL"
        GRPC_PORT_VAL="$${CLUSTER_NODE_GRPC_PORT:-$${JETTRA_GRPC_PORT:-50001}}"
        REST_PORT_VAL="$${CLUSTER_NODE_REST_PORT:-$${JETTRA_REST_PORT:-60001}}"
        echo "[JettraStore] Nodo $$NODE_ID_VAL ($$ROLE_UPPER) anunciando IP local detectada: $$NODE_IP_VAL (gRPC: $$GRPC_PORT_VAL, REST: $$REST_PORT_VAL)"
        CLUSTER_ARG=""
        if [ "$$ROLE_UPPER" = "PRIMARY" ]; then
          if [ -n "$${JETTRA_CLUSTER_CONFIG_PATH:-}" ]; then
            CLUSTER_ARG="-Dcluster.config.path=$${JETTRA_CLUSTER_CONFIG_PATH}"
          elif [ -f "/jettra/config/cluster.conf" ] && [ ! -f "$$STATE_DIR/cluster-state.config" ]; then
            CLUSTER_ARG="-Dcluster.config.path=/jettra/config/cluster.conf"
          elif [ -f "/jettra/config/cluster.config" ] && [ ! -f "$$STATE_DIR/cluster-state.config" ]; then
            CLUSTER_ARG="-Dcluster.config.path=/jettra/config/cluster.config"
          fi
        fi
        exec java $$JAVA_OPTS \
          -Dcluster.node.id=$$NODE_ID_VAL \
          -Dcluster.node.role=$$ROLE_UPPER \
          -Dcluster.node.ip=$$NODE_IP_VAL \
          -Dcluster.node.grpc.port=$$GRPC_PORT_VAL \
          -Dcluster.node.rest.port=$$REST_PORT_VAL \
          -Djettra.storage.path=$${JETTRA_STORAGE_PATH:-/jettra/data} \
          -Djettra.cluster_state_config_dir=$$STATE_DIR \
          -Djettra.storage.mode=$${JETTRA_STORAGE_MODE:-OFF_HEAP} \
          -Dcluster.multinode.active=$${JETTRA_MULTINODE_ACTIVE:-on} \
          -Djettra.samples.autoload=$${JETTRA_SAMPLES_AUTOLOAD:-false} \
          -Dmicroprofile.config.file=/app/config/microprofile-config.properties \
          $$CLUSTER_ARG \
          -jar /app/JettraStore.jar
    mem_limit: 640m
    mem_reservation: 128m
    cpus: 1.0
    volumes:
      # Persistencia permanente en disco (sobrevive a `docker compose down` y `docker rmi`):
      - ${JETTRA_DATA_VOLUME:-jettrastore_hub_data}:/jettra/data
      - ${JETTRA_CHECKPOINT_VOLUME:-jettrastore_hub_checkpoint}:/jettra/checkpoint
      - ${JETTRA_STATE_VOLUME:-jettrastore_hub_state}:/jettra/cluster-state
    healthcheck:
      test: ["CMD-SHELL", "curl -fsS http://127.0.0.1:${CLUSTER_NODE_REST_PORT:-${JETTRA_CONTAINER_REST_PORT:-60001}}/api/v1/health || exit 1"]
      interval: 10s
      timeout: 5s
      retries: 3
      start_period: 8s

volumes:
  jettrastore_hub_data:
    name: ${JETTRA_DATA_VOLUME_NAME:-jettrastore_hub_data}
    driver: local
  jettrastore_hub_checkpoint:
    name: ${JETTRA_CHECKPOINT_VOLUME_NAME:-jettrastore_hub_checkpoint}
    driver: local
  jettrastore_hub_state:
    name: ${JETTRA_STATE_VOLUME_NAME:-jettrastore_hub_state}
    driver: local


```

Ejecute el comando

```bash
docker compose up -d

```



## Definir nodo SECONDARY

Copie el archivo docker-compose al equipo o directorio que sera el node-02, utilice un editor
y reemplace
node-01
por 
node-02

![](images/18-replace.png)


Modifique PRIMARY por SECONDARY

PRIMARY

por
SECONDARY


archivo docker-compose.yml del nodo-02

``` 
services:
  jettrastore:
    image: ${JETTRA_DOCKER_IMAGE:-avbravo/jettrastore:1.0-SNAPSHOT}
    pull_policy: ${JETTRA_PULL_POLICY:-if_not_present}
    container_name: ${JETTRA_CONTAINER_NAME:-jettrastore}
    network_mode: host
    restart: unless-stopped
    stop_grace_period: 30s
    expose:
      - "${JETTRA_CONTAINER_GRPC_PORT:-50001}"
      - "${JETTRA_CONTAINER_REST_PORT:-60001}"
    environment:
      - CLUSTER_NODE_ID=${CLUSTER_NODE_ID:-${JETTRA_NODE_ID:-node-02}}
      - CLUSTER_NODE_ROLE=${CLUSTER_NODE_ROLE:-${JETTRA_NODE_ROLE:-SECONDARY}}
      # AUTO detecta automáticamente la IP LAN del host mediante hostname -I / ip route
      - CLUSTER_NODE_IP=${CLUSTER_NODE_IP:-${JETTRA_NODE_IP:-AUTO}}
      - CLUSTER_NODE_GRPC_PORT=${CLUSTER_NODE_GRPC_PORT:-${JETTRA_HOST_GRPC_PORT:-${JETTRA_CONTAINER_GRPC_PORT:-50001}}}
      - CLUSTER_NODE_REST_PORT=${CLUSTER_NODE_REST_PORT:-${JETTRA_HOST_REST_PORT:-${JETTRA_CONTAINER_REST_PORT:-60001}}}
      - JETTRA_NODE_ID=${CLUSTER_NODE_ID:-${JETTRA_NODE_ID:-node-02}}
      - JETTRA_NODE_ROLE=${CLUSTER_NODE_ROLE:-${JETTRA_NODE_ROLE:-SECONDARY}}
      - JETTRA_NODE_IP=${CLUSTER_NODE_IP:-${JETTRA_NODE_IP:-AUTO}}
      - JETTRA_STORAGE_PATH=/jettra/data
      - JETTRA_INDEX_STORAGE_PATH=/jettra/data/indexes
      - JETTRA_CLUSTER_STATE_CONFIG_DIR=/jettra/cluster-state
      - JETTRA_STORAGE_MODE=${JETTRA_STORAGE_MODE:-OFF_HEAP}
      - JETTRA_MULTINODE_ACTIVE=${JETTRA_MULTINODE_ACTIVE:-on}
      - JETTRA_CLUSTER_MULTINODE_ACTIVE=${JETTRA_MULTINODE_ACTIVE:-on}
      - JETTRA_CLUSTER_PEERS=${JETTRA_CLUSTER_PEERS:-}
      # Opcional y efectivo únicamente cuando CLUSTER_NODE_ROLE=SECONDARY (los SECONDARY ignoran cluster.conf)
      - JETTRA_CLUSTER_CONFIG_PATH=${JETTRA_CLUSTER_CONFIG_PATH:-}
      - JETTRA_GRPC_PORT=${CLUSTER_NODE_GRPC_PORT:-${JETTRA_HOST_GRPC_PORT:-${JETTRA_CONTAINER_GRPC_PORT:-50001}}}
      - JETTRA_REST_PORT=${CLUSTER_NODE_REST_PORT:-${JETTRA_HOST_REST_PORT:-${JETTRA_CONTAINER_REST_PORT:-60001}}}
      - JETTRA_ADMIN_USERNAME=${JETTRA_ADMIN_USERNAME:-admin}
      - JETTRA_ADMIN_PASSWORD=${JETTRA_ADMIN_PASSWORD:-admin-jettra}
      - JETTRA_SAMPLES_AUTOLOAD=${JETTRA_SAMPLES_AUTOLOAD:-false}
      - JAVA_OPTS=${JAVA_OPTS:--Xms512m -Xmx2g -XX:MaxMetaspaceSize=256m -XX:MaxDirectMemorySize=512m -XX:+UseZGC -XX:+UseCompactObjectHeaders}
      #- JAVA_OPTS=${JAVA_OPTS:--Xms96m -Xmx384m -XX:MaxMetaspaceSize=192m -XX:MaxDirectMemorySize=192m}
    entrypoint:
      - sh
      - -c
      - |
        STATE_DIR="$${JETTRA_CLUSTER_STATE_CONFIG_DIR:-/jettra/cluster-state}"
        mkdir -p "$$STATE_DIR" "$${JETTRA_STORAGE_PATH:-/jettra/data}"
        NODE_ID_VAL="$${CLUSTER_NODE_ID:-$${JETTRA_NODE_ID:-node-02}}"
        ROLE_UPPER=$$(printf '%s' "$${CLUSTER_NODE_ROLE:-$${JETTRA_NODE_ROLE:-SECONDARY}}" | tr '[:lower:]' '[:upper:]')
        NODE_IP_VAL="$${CLUSTER_NODE_IP:-$${JETTRA_NODE_IP:-AUTO}}"
        if [ "$$NODE_IP_VAL" = "AUTO" ] || [ "$$NODE_IP_VAL" = "auto" ] || [ -z "$$NODE_IP_VAL" ]; then
          NODE_IP_VAL=$$(hostname -I 2>/dev/null | awk '{print $$1}')
          if [ -z "$$NODE_IP_VAL" ]; then
            NODE_IP_VAL=$$(ip -4 route get 1.1.1.1 2>/dev/null | awk '{for(i=1;i<=NF;i++) if($$i=="src") {print $$(i+1); exit}}')
          fi
          if [ -z "$$NODE_IP_VAL" ]; then NODE_IP_VAL=127.0.0.1; fi
        fi
        export CLUSTER_NODE_IP="$$NODE_IP_VAL"
        export JETTRA_NODE_IP="$$NODE_IP_VAL"
        GRPC_PORT_VAL="$${CLUSTER_NODE_GRPC_PORT:-$${JETTRA_GRPC_PORT:-50001}}"
        REST_PORT_VAL="$${CLUSTER_NODE_REST_PORT:-$${JETTRA_REST_PORT:-60001}}"
        echo "[JettraStore] Nodo $$NODE_ID_VAL ($$ROLE_UPPER) anunciando IP local detectada: $$NODE_IP_VAL (gRPC: $$GRPC_PORT_VAL, REST: $$REST_PORT_VAL)"
        CLUSTER_ARG=""
        if [ "$$ROLE_UPPER" = "SECONDARY" ]; then
          if [ -n "$${JETTRA_CLUSTER_CONFIG_PATH:-}" ]; then
            CLUSTER_ARG="-Dcluster.config.path=$${JETTRA_CLUSTER_CONFIG_PATH}"
          elif [ -f "/jettra/config/cluster.conf" ] && [ ! -f "$$STATE_DIR/cluster-state.config" ]; then
            CLUSTER_ARG="-Dcluster.config.path=/jettra/config/cluster.conf"
          elif [ -f "/jettra/config/cluster.config" ] && [ ! -f "$$STATE_DIR/cluster-state.config" ]; then
            CLUSTER_ARG="-Dcluster.config.path=/jettra/config/cluster.config"
          fi
        fi
        exec java $$JAVA_OPTS \
          -Dcluster.node.id=$$NODE_ID_VAL \
          -Dcluster.node.role=$$ROLE_UPPER \
          -Dcluster.node.ip=$$NODE_IP_VAL \
          -Dcluster.node.grpc.port=$$GRPC_PORT_VAL \
          -Dcluster.node.rest.port=$$REST_PORT_VAL \
          -Djettra.storage.path=$${JETTRA_STORAGE_PATH:-/jettra/data} \
          -Djettra.cluster_state_config_dir=$$STATE_DIR \
          -Djettra.storage.mode=$${JETTRA_STORAGE_MODE:-OFF_HEAP} \
          -Dcluster.multinode.active=$${JETTRA_MULTINODE_ACTIVE:-on} \
          -Djettra.samples.autoload=$${JETTRA_SAMPLES_AUTOLOAD:-false} \
          -Dmicroprofile.config.file=/app/config/microprofile-config.properties \
          $$CLUSTER_ARG \
          -jar /app/JettraStore.jar
    mem_limit: 640m
    mem_reservation: 128m
    cpus: 1.0
    volumes:
      # Persistencia permanente en disco (sobrevive a `docker compose down` y `docker rmi`):
      - ${JETTRA_DATA_VOLUME:-jettrastore_hub_data}:/jettra/data
      - ${JETTRA_CHECKPOINT_VOLUME:-jettrastore_hub_checkpoint}:/jettra/checkpoint
      - ${JETTRA_STATE_VOLUME:-jettrastore_hub_state}:/jettra/cluster-state
    healthcheck:
      test: ["CMD-SHELL", "curl -fsS http://127.0.0.1:${CLUSTER_NODE_REST_PORT:-${JETTRA_CONTAINER_REST_PORT:-60001}}/api/v1/health || exit 1"]
      interval: 10s
      timeout: 5s
      retries: 3
      start_period: 8s

volumes:
  jettrastore_hub_data:
    name: ${JETTRA_DATA_VOLUME_NAME:-jettrastore_hub_data}
    driver: local
  jettrastore_hub_checkpoint:
    name: ${JETTRA_CHECKPOINT_VOLUME_NAME:-jettrastore_hub_checkpoint}
    driver: local
  jettrastore_hub_state:
    name: ${JETTRA_STATE_VOLUME_NAME:-jettrastore_hub_state}
    driver: local



```




ejecute
```bash
docker compose up -d
```

![](images/19-run.png)


Ejecute JettraStoreExplorer

y añada el nodo ![](image/20-add.png)

Es importante que los nodos usen en lugar de 127.0.0.1 el IP del servidor donde se ejecutan

si aparece 127.0.0.1 proceda a editarlo desde 

![](images/21-es.png)

Ajuste al IP del servidor del nodo

![](images/22-ip.png)

y presione el boton Guardar y Replicar cluster_state.config

se muestra el nodo actualizado

![](images/23-nodoupdate.png)




## Comandos Docker Compose

Ejecute

docker compose start

Iniciar un nodo

docker compose stop


## Ver la base de datos en la imagen de Docker

Ejecute el comando

```bash
docker ps -a
```

Ahora ingrese en la imagen

```bash
docker exec -it <id-imagen> sh

```

Ingrese al directorio /jettra

```bash
cd \
cd jettra\data
ls

```





## Copiar directorios mediante ssh

```
scp -r ~/jettra-node-02 desarrollador@192.168.60.246:/home/desarrollador/jettra-node-02
```