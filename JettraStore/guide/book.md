# JettraStore: Arquitectura Definitiva del Ecosistema de Base de Datos Multimodelo Distribuida en Java 25+

**Manual Maestro de Arquitectura, Persistencia Off-Heap, Consenso Raft, Anillo por Saturación de Memoria y Operaciones**
*Versión de Plataforma: Java 25 LTS / Jettra Core 1.0*

---

## Tabla de Contenidos
1. [Introducción y Arquitectura General](#1-introducción-y-arquitectura-general)
   - [1.1 Visión General y Filosofía de JettraStore](#11-visión-general-y-filosofía-de-jettrastore)
   - [1.2 Arquitectura de Almacenamiento y Formato de Archivo `.jettra`](#12-arquitectura-de-almacenamiento-y-formato-de-archivo-jettra)
   - [1.3 Optimizaciones Extremas de la JVM (Java 25+)](#13-optimizaciones-extremas-de-la-jvm-java-25)
   - [1.4 Integración Nativa del Motor Off-Heap `JettraMemory` y `JettraStore-OffHeap`](#14-integración-nativa-del-motor-off-heap-jettramemory-y-jettrastore-offheap)
   - [1.5 Mecanismo Dinámico de Anillo Distribuido por Saturación de Memoria](#15-mecanismo-dinámico-de-anillo-distribuido-por-saturación-de-memoria)
   - [1.6 Arquitectura e Implementación de `JettraId` (Clave Primaria Interna por Defecto)](#16-arquitectura-e-implementación-de-jettraid-clave-primaria-interna-por-defecto)
2. [Modelo de Datos, Buckets, Índices y Consultas (LQL / JettraSQL)](#2-modelo-de-datos-buckets-índices-y-consultas-lql--jettrasql)
   - [2.1 Soporte Multimodelo y Referencias Cruzadas (Intra e Inter-Engine)](#21-soporte-multimodelo-y-referencias-cruzadas-intra-e-inter-engine)
   - [2.2 Buckets Ilimitados (`NONE` vs `DEFINED`) e Índices por Bucket (`JettraBucketSchema` / `JettraIndexManager`)](#22-buckets-ilimitados-none-vs-defined-e-índices-por-bucket-jettrabucketschema--jettraindexmanager)
   - [2.3 Lenguajes de Consulta: JettraQueryLanguage (LQL) y JettraSQL](#23-lenguajes-de-consulta-jettraquerylanguage-lql-y-jettrasql)
   - [2.4 Motor Cuantitativo y Analítico: Agregaciones, Matemáticas, Finanzas, Estadística y Álgebra Vectorial](#24-motor-cuantitativo-y-analítico-agregaciones-matemáticas-finanzas-estadística-y-álgebra-vectorial)
   - [2.5 Caso de Estudio Masivo: Base de Datos de Facturación (3,000,000 Objetos)](#25-caso-de-estudio-masivo-base-de-datos-de-facturación-3000000-objetos)
   - [2.6 Guía Práctica de Operaciones: Bases de Datos, Buckets, Registros e Índices (`NUMERIC` y `AUTO_INCREMENT`)](#26-guía-práctica-de-operaciones-bases-de-datos-buckets-registros-e-índices-numeric-y-autoincrement)
   - [2.7 Administración Avanzada de Buckets e Índices desde `JettraStoreShell` (RF-09)](#27-administración-avanzada-de-buckets-e-índices-desde-jettrastoreshell-rf-09)
3. [Seguridad, Supervisión (`JettraPolice`), Backup y Resiliencia](#3-seguridad-supervisión-jettrapolice-backup-y-resiliencia)
   - [3.1 Seguridad Estricta: Autenticación, Superusuario y `JettraJWT`](#31-seguridad-estricta-autenticación-superusuario-y-jettrajwt)
   - [3.2 Componente de Supervisión Preventiva: `JettraPolice`](#32-componente-de-supervisión-preventiva-jettrapolice)
   - [3.3 Capacidades Nativas de Backup y Restore](#33-capacidades-nativas-de-backup-y-restore)
   - [3.4 Métricas de Rendimiento y Microbenchmarking con JMH](#34-métricas-de-rendimiento-y-microbenchmarking-con-jmh)
   - [3.5 Ecosistema de Herramientas Avanzadas y Resiliencia de Plataforma (`JettraStoreMeter`, `JettraStorePoliceFX`, `JettraStoreFX`, `JettraGarbageCollector`)](#35-ecosistema-de-herramientas-avanzadas-y-resiliencia-de-plataforma-jettrastoremeter-jettrastorepolicefx-jettrastorefx-jettragarbagecollector)
4. [Clúster Raft, Replicación y Distribución de Nodos](#4-clúster-raft-replicación-y-distribución-de-nodos)
   - [4.1 Topología de Clúster de 3 Nodos y Consenso Raft](#41-topología-de-clúster-de-3-nodos-y-consenso-raft)
   - [4.2 Mecanismo de Distribución y Migración Integral de Bases de Datos (`Cluster-Distributed`)](#42-mecanismo-de-distribución-y-migración-integral-de-bases-de-datos-cluster-distributed)
   - [4.3 Persistencia Garantizada en `jettra.storage.path`, Sincronización de `cluster.config` y Arranque Limpio](#43-persistencia-garantizada-en-jettrastoragepath-sincronización-de-clusterconfig-y-arranque-limpio)
   - [4.4 Sincronización de Nuevos Nodos y Consistencia Zero-Downtime](#44-sincronización-de-nuevos-nodos-y-consistencia-zero-downtime)
   - [4.5 Gestión del Ciclo de Vida de Nodos y Verificación en Vivo desde `JettraStoreShell`](#45-gestión-del-ciclo-de-vida-de-nodos-y-verificación-en-vivo-desde-jettrastoreshell)
5. [Configuración del Sistema y Optimización de Recursos](#5-configuración-del-sistema-y-optimización-de-recursos)
   - [5.1 Archivo `microprofile-config.properties` (Identidad del Nodo, Red, Estado Persistente y Parámetros del Motor)](#51-archivo-microprofile-configproperties-identidad-del-nodo-red-estado-persistente-y-parámetros-del-motor)
   - [5.2 Archivo `cluster.config`, Validación Cruzada en Arranque y Generación Automática](#52-archivo-clusterconfig-validación-cruzada-en-arranque-y-generación-automática)
   - [5.3 Optimización del Consumo de Recursos, Memoria RAM y Perfiles JVM (`G1GC` / `JAVA_OPTS`)](#53-optimización-del-consumo-de-recursos-memoria-ram-y-perfiles-jvm-g1gc--javaopts)
6. [Despliegue en Docker, Docker Hub y Clúster en Producción](#6-despliegue-en-docker-docker-hub-y-clúster-en-producción)
   - [6.1 Arquitectura de Contenedores y `Dockerfile` Oficial (Java 25+ Alpaquita/musl)](#61-arquitectura-de-contenedores-y-dockerfile-oficial-java-25-alpaquitamusl)
   - [6.2 Gestión Permanente del Estado (`cluster-state.config`) y Regla `PRIMARY` vs `SECONDARY`](#62-gestión-permanente-del-estado-cluster-stateconfig-y-regla-primary-vs-secondary)
   - [6.3 Despliegue con Docker Compose (`docker-compose.yml` y `docker-compose-test-cluster-nodes.yml`)](#63-despliegue-con-docker-compose-docker-composeyml-y-docker-compose-test-cluster-nodesyml)
   - [6.4 Clúster en Máquinas con IPs Distintas (`192.168.60.243` `PRIMARY` y `192.168.60.246` `SECONDARY`) con `docker-compose.yml`](#64-clúster-en-máquinas-con-ips-distintas-19216860243-primary-y-19216860246-secondary-con-docker-composeyml)
   - [6.5 Tutorial Práctico Paso a Paso: Despliegue en 2 Máquinas Físicas y Administración Visual con JettraStoreExplorer](#65-tutorial-práctico-paso-a-paso-despliegue-en-2-máquinas-físicas-y-administración-visual-con-jettrastoreexplorer)
   - [6.6 Script `script/generate-docker-image-to-dockerhub.sh` y Guía Visual de Publicación en Docker Hub (`avbravo/jettrastore`)](#66-script-scriptgenerate-docker-image-to-dockerhubsh-y-guía-visual-de-publicación-en-docker-hub-avbravojettrastore)
   - [6.7 Despliegue Bare-Metal (`java -jar`), Scripts Operativos y Resolución de Conflictos de Puerto](#67-despliegue-bare-metal-java--jar-scripts-operativos-y-resolución-de-conflictos-de-puerto)
7. [Integración con Clientes, Herramientas, Migrador y Pruebas (`JettraTest`)](#7-integración-con-clientes-herramientas-migrador-y-pruebas-jettratest)
   - [7.1 Cliente `JettraStoreDriver` y Proyecto de Referencia `JettraStoreExampleSE`](#71-cliente-jettrastoredriver-y-proyecto-de-referencia-jettrastoreexamplese)
   - [7.2 Consola Interactiva `JettraStoreShell` y Verificación Real de Nodos (`show nodes`)](#72-consola-interactiva-jettrastoreshell-y-verificación-real-de-nodos-show-nodes)
   - [7.3 Consola Web `JettraStoreExplorer` y Migrador PostgreSQL a JettraStore (RF-17)](#73-consola-web-jettrastoreexplorer-y-migrador-postgresql-a-jettrastore-rf-17)
   - [7.4 Pruebas Automatizadas Exclusivas con `JettraTest`](#74-pruebas-automatizadas-exclusivas-con-jettratest)
   - [7.5 Consolidación Operativa en Contenedores, Script `start-node.sh` y Cierre Limpio en Pruebas (RF-36)](#75-consolidación-operativa-en-contenedores-script-start-nodesh-y-cierre-limpio-en-pruebas-rf-36)
   - [7.6 Arranque por Endpoints en `microprofile-config.properties`, Eventos `PRIMARY`/`SECONDARY` y Diagnóstico Interactivo (RF-37)](#76-arranque-por-endpoints-en-microprofile-configproperties-eventos-primarysecondary-y-diagnóstico-interactivo-rf-37)
   - [7.11 Ajuste de Memoria JVM (`2 GB` Heap) en Docker Compose para `JettraStoreShell` y `JettraStoreExplorer` (RF-61)](#711-ajuste-de-memoria-jvm-2-gb-heap-en-docker-compose-para-jettrastoreshell-y-jettrastoreexplorer-rf-61)
   - [7.12 Parámetros `2 GB` en `microprofile-config.properties`, Dimensionamiento de `MemTable` y Precedencia (`java -jar` vs `start-node.sh`)](#712-parámetros-2-gb-en-microprofile-configproperties-dimensionamiento-de-memtable-y-precedencia-java--jar-vs-start-nodesh)
   - [7.13 Despliegue de `docker-compose.yml` por Nodo con `create-nodes.sh` (RF-63)](#713-despliegue-de-docker-composeyml-por-nodo-con-create-nodessh-rf-63)
   - [7.14 Selección Interactiva de Puertos gRPC/REST en `create-nodes.sh` (RF-64)](#714-selección-interactiva-de-puertos-grpcrest-en-create-nodessh-rf-64)
   - [7.15 Configuración Interactiva de `cluster.node.ip` en `create-nodes.sh` (RF-65)](#715-configuración-interactiva-de-clusternodeip-en-create-nodessh-rf-65)
   - [7.16 Menú "Memoria Asignada al Heap (JVM)" (`0`–`8`), Verificación de RAM del Host y Perfiles Java 25+ en `create-nodes.sh`](#716-menú-memoria-asignada-al-heap-jvm-08-verificación-de-ram-del-host-y-perfiles-java-25-en-create-nodessh)
   - [7.17 Ajuste Interactivo de `jettra.storage.path` y `jettra.clusterstate.path` en `create-nodes.sh` (RF-68 / RF-92)](#717-ajuste-interactivo-de-jettrastoragepath-y-jettraclusterstatepath-en-create-nodessh-rf-68--rf-92)
   - [7.18 Selección de Memoria Heap JVM (`0`–`8`) en `generate-docker-image-to-dockerhub.sh` (RF-69)](#718-selección-de-memoria-heap-jvm-08-en-generate-docker-image-to-dockerhubsh-rf-69)
   - [7.19 Sincronización de `cluster.config` en el Nodo `PRIMARY` con `create-nodes.sh` (RF-70)](#719-sincronización-de-clusterconfig-en-el-nodo-primary-con-create-nodessh-rf-70)
   - [7.20 Resolución Automática de Rol `PRIMARY`/`SECONDARY` y Respaldos Secuenciales de `cluster-state.config` (RF-82)](#720-resolución-automática-de-rol-primarysecondary-y-respaldos-secuenciales-de-cluster-stateconfig-rf-82)
   - [7.21 Garantía de Liderazgo `PRIMARY` Continuo y Consenso Sin Nodos Huérfanos en `SECONDARY` (RF-83)](#721-garantía-de-liderazgo-primary-continuo-y-consenso-sin-nodos-huérfanos-en-secondary-rf-83)
   - [7.22 Sincronización Integral de Estado, Datos, Índices y Usuarios Asignados (RF-84)](#722-sincronización-integral-de-estado-datos-índices-y-usuarios-asignados-rf-84)
   - [7.23 Creación Automática de Directorios desde `microprofile-config.properties` al Iniciar (RF-86)](#723-creación-automática-de-directorios-desde-microprofile-configproperties-al-iniciar-rf-86)
   - [7.24 Resolución Prioritaria de `/conf/microprofile-config.properties` por Instancia (RF-88)](#724-resolución-prioritaria-de-confmicroprofile-configproperties-por-instancia-rf-88)
   - [7.25 Soporte de `$HOME` como Sinónimo de `~`, Propiedad `jettra.clusterstate.path` y `create-nodes.sh` (RF-92)](#725-soporte-de-home-como-sinónimo-de--propiedad-jettraclusterstatepath-y-create-nodessh-rf-92)
   - [7.26 Adaptación de Imágenes Docker, `Dockerfile` y `docker-compose.yml` a `jettra.clusterstate.path` y `HOME=/jettra` (RF-96)](#726-adaptación-de-imágenes-docker-dockerfile-y-docker-composeyml-a-jettraclusterstatepath-y-homejettra-rf-96)

---

## 1. Introducción y Arquitectura General

### 1.1 Visión General y Filosofía de JettraStore

**`JettraStore`** es una plataforma de base de datos multimodelo NoSQL de siguiente generación construida desde cero en **Java 25 LTS**, concebida para romper las barreras tradicionales de latencia, consumo de memoria y sobrecarga de recolección de basura presentes en los motores de base de datos JVM convencionales.

#### Pilares Fundamentales
1. **Rendimiento Nativo sin Salir de Java:** Mediante el uso del **Project Panama (Foreign Function & Memory API - JEP 454)**, `JettraStore` asigna, manipula y descarga buffers de memoria nativa fuera del montículo (*off-heap*) con el mismo nivel de rendimiento y control que motores escritos en C++ o Rust, eliminando de raíz las pausas por Garbage Collection.
2. **Arquitectura Multimodelo Cohesiva:** En lugar de operar como un conjunto de bases de datos aisladas, los 8 motores de almacenamiento de `JettraStore` comparten un bus de persistencia unificado basado en el formato de archivo **`.jettra`**, permitiendo **referencias cruzadas directas intra e inter-motor** con carga perezosa (*lazy load*) o ansiosa (*eager load*).
3. **Resiliencia Predictiva y Desbordamiento en Anillo:** `JettraStore` supervisa proactivamente la densidad de RAM de cada nodo. Si el nodo primario se aproxima a su límite de saturación, el motor muta automáticamente a una topología de **anillo distribuido**, particionando y transfiriendo bloques de datos *off-heap* a los nodos secundarios en tiempo real mediante `jettraGRPC`, erradicando situaciones de Out-Of-Memory (OOM).
4. **Seguridad Absoluta Criptográfica:** Toda la comunicación interna (clúster Raft, migración en anillo) y externa (Drivers, Shell CLI, consolas FX y herramientas de benchmarking) se encuentra estrictamente protegida por **`JettraJWT`**.


### 1.2 Arquitectura de Almacenamiento y Formato de Archivo `.jettra`

#### 1.2.1 Persistencia Inmutable LSM y MemTable Off-Heap

El núcleo de persistencia de `JettraStore` se basa en un diseño **Log-Structured Merge-tree (LSM-Tree)** con separación estricta entre memoria volátil nativa y almacenamiento inmutable en disco:

```
[ Cliente / Driver ] 
         │ (Escritura mediante jettraGRPC + JettraJWT)
         ▼
[ Write-Ahead Log (WAL) .jettra ] ──(fsync secuencial off-heap)──▶ [ Disco Físico ]
         │
         ▼
[ Active MemTable (Off-Heap Panama Arena) ] ── (Límite: 128 MB)
         │
         ▼ (Saturación de MemTable)
[ Immutable MemTable ]
         │
         ▼ (Flushing Thread Pool con Virtual Threads)
[ SSTables Nivel 0 (.jettra) ] ──▶ [ Compaction Service (Leveled) ] ──▶ [ SSTables L1..Ln (.jettra) ]
```

* **MemTable Nativa:** Cada MemTable se gestiona dentro de un `Arena.ofShared()` de Project Panama. El tamaño predeterminado de cada MemTable activa es de **$128\text{ MB}$**, con un límite global estricto de memoria en RAM de **$2\text{ GB}$** asignado a buffers activos.
* **Write-Ahead Log (WAL):** Las mutaciones entrantes se serializan en un archivo `.jettra` de registro secuencial directo mediante canales de E/S nativa sin copia intermedia en memoria gestionada de la JVM.

#### 1.2.2 Estructura Binaria de Archivos `.jettra`

Todos los archivos generados por `JettraStore` (segmentos WAL, SSTables de datos, índices y diccionarios de metadatos) llevan la extensión unificada **`.jettra`**. El formato está alineado a límites de 64 bits para lectura directa mediante `MemorySegment`:

| Offset (Bytes) | Longitud | Campo | Descripción |
|---|---|---|---|
| `0x00 - 0x07` | 8 bytes | `MAGIC_HEADER` | Constante binaria `0x4A45545452415354` (`"JETTRAST"`) |
| `0x08 - 0x09` | 2 bytes | `VERSION` | Versión del formato binario (ej. `0x0100` = v1.0) |
| `0x0A - 0x0B` | 2 bytes | `ENGINE_ID` | Identificador del motor (Doc, Vector, Graph, etc.) |
| `0x0C - 0x13` | 8 bytes | `BLOCK_COUNT` | Número de bloques de registros en el archivo |
| `0x14 - 0x1B` | 8 bytes | `METADATA_OFFSET` | Puntero absoluto al pie de metadatos y Bloom Filter |
| `0x1C - 0x23` | 8 bytes | `SPARSE_INDEX_PTR`| Puntero al índice disperso al final del archivo |
| `0x24 - ...` | Variable | `DATA_PAYLOAD` | Bloques comprimidos (ZSTD/Off-heap Direct Buffer) |
| `EOF - 64` | 64 bytes | `CRC64_FOOTER` | Suma de comprobación criptográfica y estado de cierre |

#### 1.2.3 Índices Secundarios Dispersos y Filtros de Bloom

1. **Filtros de Bloom de Alta Precisión:** Embebidos directamente en la cabecera de cada archivo `.jettra`, calculados con funciones hash murmur3-128 con una tasa de falsos positivos configurada al $0.01\%$. Permiten descartar lecturas en disco sin necesidad de consultar el índice físico.
2. **Índices Secundarios Dispersos (*Sparse Indexes*):** Mapeados a la memoria virtual de la JVM a través de `MemorySegment.map(FileChannel.MapMode.READ_ONLY, ...)`. Los índices dispersos almacenan un puntero por cada bloque de $4\text{ KB}$ de registros ordenados, reduciendo el consumo de memoria del índice en un $92\%$ comparado con índices densos tradicionales.


### 1.3 Optimizaciones Extremas de la JVM (Java 25+)

#### 1.3.1 Project Panama: Foreign Function & Memory (FFM) API

`JettraStore` prescinde completamente de `sun.misc.Unsafe` y `ByteBuffer` indirectos, utilizando el estándar **JEP 454 (Foreign Function & Memory API)** disponible de forma permanente en las especificaciones modernas de Java:

```java
package io.jettra.store.engine.memory;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;

public final class NativeMemTableSegment implements AutoCloseable {
    private final Arena arena;
    private final MemorySegment nativeBuffer;
    private long writeOffset = 0;

    public NativeMemTableSegment(long capacityBytes) {
        // Asignación de memoria nativa fuera del Heap de la JVM
        this.arena = Arena.ofShared();
        this.nativeBuffer = arena.allocate(capacityBytes, 8); // 8-byte alignment
    }

    public synchronized void appendEntry(byte engineId, byte[] key, byte[] payload) {
        long entrySize = 1 + 4 + key.length + 4 + payload.length;
        if (writeOffset + entrySize > nativeBuffer.byteSize()) {
            throw new IllegalStateException("Segment capacity exceeded");
        }
        
        nativeBuffer.set(ValueLayout.JAVA_BYTE, writeOffset++, engineId);
        nativeBuffer.set(ValueLayout.JAVA_INT, writeOffset, key.length);
        writeOffset += 4;
        MemorySegment.copy(MemorySegment.ofArray(key), 0, nativeBuffer, writeOffset, key.length);
        writeOffset += key.length;

        nativeBuffer.set(ValueLayout.JAVA_INT, writeOffset, payload.length);
        writeOffset += 4;
        MemorySegment.copy(MemorySegment.ofArray(payload), 0, nativeBuffer, writeOffset, payload.length);
        writeOffset += payload.length;
    }

    @Override
    public void close() {
        // Liberación determinística e inmediata de memoria física sin esperar al GC
        arena.close();
    }
}
```

#### 1.3.2 Compact Object Headers (JEP 450)

En Java 25+, las cabeceras de objetos en el montículo se reducen de 128 o 96 bits a solo **64 bits** (8 bytes) mediante la bandera `-XX:+UseCompactObjectHeaders`.
* **Impacto en JettraStore:** Los millones de objetos en memoria asociados con referencias de punteros, metadatos y descriptores de consultas experimentan una reducción del $25\%$ al $35\%$ en la huella de memoria total, lo que maximiza la densidad de registros procesables en un único nodo antes de activar la migración en anillo.

#### 1.3.3 Recolección de Basura ZGC de Latencia Sub-Milisegundo

`JettraStore` está afinado específicamente para **Generational ZGC**:
* La recolección concurrente maneja montículos de decenas o cientos de gigabytes con tiempos de pausa menores a **$1\text{ ms}$**.
* Dado que el $90\%$ de los datos en caliente residen fuera del Heap mediante Panama FFM, el montículo de la JVM se dedica exclusivamente a transacciones de Virtual Threads, compilación JIT y objetos de vida ultra-corta.

#### 1.3.4 CRaC y CRIU para Arranque Instantáneo

**Coordinated Restore at Checkpoint (CRaC)** es una iniciativa del proyecto OpenJDK diseñada para erradicar por completo los tiempos de calentamiento (*warm-up*) de la JVM mediante la tecnología del kernel Linux **CRIU (Checkpoint/Restore in Userspace)**.

En un motor de base de datos distribuida de alto rendimiento como `JettraStore`, el arranque convencional involucra:
1. Validación de configuraciones y topología Raft.
2. Inicialización de los gestores de memoria nativa Off-Heap (`JettraMemory` y `OffHeapPageManager`).
3. Mapeo de índices dispersos y tablas hash abiertas en memoria virtual.
4. Precalentamiento de estructuras y optimizaciones del compilador JIT (C2/Graal).

Con **CRaC y CRIU**, todo este proceso se ejecuta una sola vez: el estado completo de la memoria, descriptores de archivos abiertos y estructuras nativas se congela en un conjunto de archivos de imagen en disco (*checkpoint*). Posteriormente, la base de datos se restaura de forma **instantánea en frío en menos de $18\text{ milisegundos}$**.

---

##### 1. Requisitos Previos del Sistema Operativo y JVM

* **Sistema Operativo:** Linux (kernel $\ge 5.9$) con soporte para CRIU (`CONFIG_CHECKPOINT_RESTORE=y`).
* **Privilegios:** Permisos para operar CRIU (`sudo`, capacidades `CAP_CHECKPOINT_RESTORE`, `CAP_SYS_ADMIN` o `SYS_PTRACE`).
* **JVM con soporte CRaC:** Distribuciones como **BellSoft Liberica JDK with CRaC** (ej. Liberica 25 / 21) o **Azul Zulu with CRaC**.

---

##### 2. Guía de Ejecución Paso a Paso desde Consola (Host Linux)

###### Paso 1: Crear el Directorio para los Archivos de Checkpoint
```bash
mkdir -p /opt/jettra/crac-checkpoint
chmod 777 /opt/jettra/crac-checkpoint
```

###### Paso 2: Iniciar JettraStore en Modo Preparación de Checkpoint
Se ejecuta JettraStore con todas las banderas de optimización de Java 25 (Lilliput, ZGC, Panama FFM y el modo de almacenamiento deseado) agregando la bandera `-XX:CRaCCheckpointTo`:

```bash
java --enable-preview \
     --enable-native-access=ALL-UNNAMED \
     -XX:+UnlockExperimentalVMOptions \
     -XX:+UseCompactObjectHeaders \
     -XX:+UseZGC \
     -Xms2g -Xmx4g \
     -Djettra.storage.mode=OFF_HEAP \
     -XX:CRaCCheckpointTo=/opt/jettra/crac-checkpoint \
     -jar target/JettraStore-1.0-SNAPSHOT.jar
```

El servidor iniciará normalmente, precargará las bases de datos de muestra (`example_factura_db`), inicializará los puertos gRPC (50001) y REST (60001), y quedará a la espera del comando de congelamiento.

###### Paso 3: Disparar el Checkpoint con `jcmd`
Desde otra consola o terminal, una vez verificado que el nodo está listo y caliente:

```bash
# Opción A: Mediante el nombre del artefacto JAR
jcmd target/JettraStore-1.0-SNAPSHOT.jar JDK.checkpoint

# Opción B: Mediante búsqueda del PID del proceso JettraStore
jcmd $(pgrep -f JettraStore) JDK.checkpoint
```

*Efecto:* La JVM detiene los hilos de ejecución de manera coordinada, vuelca la imagen completa del proceso a `/opt/jettra/crac-checkpoint` y finaliza.

###### Paso 4: Restaurar Instantáneamente desde el Checkpoint (`-XX:CRaCRestoreFrom`)
Para reiniciar JettraStore en cualquier momento posterior (o en nuevos pods/nodos):

```bash
java -XX:CRaCRestoreFrom=/opt/jettra/crac-checkpoint
```

*Resultado:* El servidor JettraStore queda completamente operativo en **~18 ms**, con todos los índices, buffers de páginas Off-Heap y conexiones REST inmediatamente listos sin penalización de arranque ni pausas de JIT.

---

##### 1.3. Integración en `Dockerfile`

El `Dockerfile` de `JettraStore` está configurado para admitir tanto la ejecución estándar como la restauración instantánea mediante la variable de entorno `JETTRA_CRAC_RESTORE`:

```dockerfile
# Directorio dedicado para persistencia del snapshot CRIU
RUN mkdir -p /jettra/checkpoint && chown -R 1000:1000 /jettra/checkpoint
VOLUME ["/jettra/data", "/jettra/checkpoint"]

ENV JETTRA_CRAC_CHECKPOINT_PATH=/jettra/checkpoint \
    JETTRA_CRAC_RESTORE=false

# Si JETTRA_CRAC_RESTORE=true y existen checkpoints, arranca en ~18 ms
ENTRYPOINT ["sh", "-c", "if [ \"$JETTRA_CRAC_RESTORE\" = \"true\" ] && [ -d \"$JETTRA_CRAC_CHECKPOINT_PATH\" ] && [ \"$(ls -A $JETTRA_CRAC_CHECKPOINT_PATH 2>/dev/null)\" ]; then \
        echo '[CRaC] Restaurando JettraStore instantáneamente desde checkpoint CRIU en '$JETTRA_CRAC_CHECKPOINT_PATH'...'; \
        exec java -XX:CRaCRestoreFrom=$JETTRA_CRAC_CHECKPOINT_PATH; \
    else \
        exec java $JAVA_OPTS -Djettra.storage.mode=${JETTRA_STORAGE_MODE:-OFF_HEAP} -jar /app/JettraStore.jar; \
    fi"]
```

---

##### 4. Integración en `docker-compose.yml`

Para que el contenedor tenga permisos de congelar y restaurar la memoria con CRIU en el kernel de Linux, `docker-compose.yml` incluye las capacidades `cap_add` y el volumen montado para los checkpoints:

```yaml
services:
  jettra-node-01:
    image: jettrastore:1.0
    container_name: jettra-node-01
    cap_add:
      - CHECKPOINT_RESTORE   # Permite invocar CRIU restore en Linux kernel
      - SYS_PTRACE           # Permite inspección y reanudación de descriptores
    security_opt:
      - seccomp:unconfined   # Permite llamadas de sistema CRIU sin restricciones
    environment:
      - JETTRA_STORAGE_MODE=OFF_HEAP
      - JETTRA_CRAC_RESTORE=${JETTRA_CRAC_RESTORE:-false}
      - JETTRA_CRAC_CHECKPOINT_PATH=/jettra/checkpoint
      - JAVA_OPTS=--enable-preview --enable-native-access=ALL-UNNAMED -XX:+UnlockExperimentalVMOptions -XX:+UseCompactObjectHeaders -XX:+UseZGC -Xms2g -Xmx4g -Djettra.storage.mode=OFF_HEAP
    volumes:
      - jettra_data_node01:/jettra/data
      - jettra_checkpoint_node01:/jettra/checkpoint
```

###### Generar el Checkpoint dentro del Contenedor Docker:
```bash
# 1. Iniciar el clúster normalmente
docker compose up -d

# 2. Conectarse al contenedor y ejecutar el checkpoint
docker exec -it jettra-node-01 jcmd /app/JettraStore.jar JDK.checkpoint
```

###### Reiniciar el Clúster Instantáneamente con CRaC:
```bash
JETTRA_CRAC_RESTORE=true docker compose up -d
```
En los logs de Docker (`docker compose logs -f jettra-node-01`) se observará la reanudación ultra-rápida:
```text
[CRaC] Restaurando JettraStore instantáneamente desde checkpoint CRIU en /jettra/checkpoint...
Restored in 18.42 ms.
REST Service running with Virtual Threads on http://0.0.0.0:60001/
```

#### 1.3.5 Manipulación de Colecciones con `JettraCollection` y Prevención Rigurosa de `OutOfMemoryError`

El ecosistema estipula el **uso obligatorio y exclusivo de `JettraCollection`** (`io.jettra.collections.*`) para toda la manipulación interna de datos, índices, metadatos y búferes:

1. **Uso Obligatorio de `JettraCollection`:**
   * **`UnifiedMap<K, V>` y `UnifiedSet<E>`:** Implementan mapas y conjuntos basados en direccionamiento abierto plano (*open addressing flat table*). Eliminan el 100% de los objetos nodo (`HashMap$Node` o `ConcurrentHashMap$Node`), reduciendo el overhead de contenedor de ~36-40 bytes a solo **~5.3 bytes por entrada (ahorro de más del 80% en RAM)**.
   * **Colecciones Primitivas Especializadas (`IntLongHashMap`, `LongLongHashMap`, `IntArrayList`, `LongArrayList`):** Operan sobre arreglos contiguos primitivos o punteros `MemorySegment`, eliminando el *boxing/unboxing* de tipos primitivos (`long`, `int`, `double`) y la presión sobre el Garbage Collector.

2. **Prohibición Estricta de Conversiones Masivas:**
   * Queda **terminantemente prohibido** ejecutar conversiones masivas de colecciones enteras (como `.toArray()` sobre mapas concurrentes o volcado indiscriminado de millones de registros a listas globales en el Heap) para prevenir caídas por `java.lang.OutOfMemoryError: Java heap space`.

3. **Flujos Perezosos (*Lazy Load / Streams*) y Procesamiento por Lotes (*Chunking*):**
   * Las operaciones de consulta masiva, escaneo completo y reconstrucción de índices (`findAll` o reconstrucción de árboles) deben operar estrictamente mediante **flujos perezosos (`LazyDocumentList`, `stream()`, cursores bajo demanda)**.
   * El procesamiento de grandes volúmenes debe realizarse en **lotes acotados (*chunks* de tamaño fijo, ej. 1,000 a 5,000 elementos)** utilizando estructuras de `JettraCollection` con capacidad preasignada y de ciclo de vida efímero que se liberan inmediatamente tras su indexación o persistencia física.


### 1.4 Integración Nativa del Motor Off-Heap `JettraMemory` y `JettraStore-OffHeap`

`JettraStore` integra en su núcleo la arquitectura **`JettraMemory`** (`io.jettra.memory.*`), un motor de persistencia y almacenamiento binario nativo fuera del montículo (Off-Heap) basado en **Project Panama FFM API**.

#### 1.4.1 Arquitectura Panama LSM y Segmentos Binarios
* **Almacenamiento Off-Heap Directo:** Los registros y cargas binarias no residen como instancias en el Garbage Collector. Se alojan en `MemorySegment` creados dentro de un `Arena.ofShared()` o `Arena.ofConfined()`, garantizando cero impacto en el Heap.
* **Estructura LSM en Disco:** Cada base de datos gestiona su instancia `JettraMemoryEngine` con una estructura LSM propia:
  * Segmentos activos (`active.bin`) y segmentos congelados (*immutable segments*).
  * Índices en memoria mapeados con punteros de 64 bits.
  * Write-Ahead Log (`wal.bin`) con `fsync` selectivo.

#### 1.4.2 APIs Nativas en JettraDatabase y JettraClient
Tanto `JettraDatabase` en el core como `JettraClient` en el driver exponen métodos directos:
* `getMemoryEngine()`: Obtiene el motor `JettraMemoryEngine` subyacente.
* `putOffHeapBinary(key, data)` / `putBinary(...)`: Persiste un binario directamente sin serialización intermedia en heap.
* `getOffHeapBinary(key)` / `getBinary(...)`: Recupera un binario por clave de forma $O(1)$.
* `getMemoryMetrics()`: Provee métricas detalladas de fragmentación, segmentos activos y bytes off-heap en uso.
* `compactMemory()`: Ejecuta la compactación LSM en background fusionando segmentos obsoletos.

---


#### 1.4.3 Modos Triples de Almacenamiento: `JVM-RAM`, `DISK-MEMORY` y `OFF-HEAP`
JettraStore permite operar cada base de datos bajo tres paradigmas complementarios y conmutables en tiempo real (siendo **`OFF-HEAP`** el motor predeterminado del ecosistema):

1. **Modo `JVM-RAM`:**
   * Almacenamiento y procesamiento en las áreas de memoria Stack y Heap de la Máquina Virtual de Java.
   * Utiliza colecciones optimizadas `UnifiedMap` con cabeceras compactas (Compact Object Headers de 64 bits de Project Lilliput) y Generational ZGC.
   * Ideal para cargas de trabajo de baja latencia con límites de memoria holgados.

2. **Modo `DISK-MEMORY` (Integración Nativa JettraMemory):**
   * Persistencia directa en disco mediante la arquitectura LSM de `JettraMemory` y mapeo fuera del Heap con Project Panama (`MemorySegment`).
   * Cero consumo de Heap para la carga de datos masivos, erradicando fallos por `OutOfMemoryError`.
   * Los registros se escriben a través de `JettraStoreConnector` con compatibilidad multimodelo total.
   * Conmutable en caliente por API (`db.setStorageMode(mode)`), en consola Shell (`STORAGE_MODE DISK_MEMORY`), en la interfaz gráfica `JettraStoreExplorer` o mediante `microprofile-config.properties` (`storage.mode = DISK_MEMORY`).

3. **Modo `OFF-HEAP` (Integración Nativa JettraStore-OffHeap — Predeterminado):**
   * Almacenamiento nativo de ultra-alto rendimiento en regiones contiguas de memoria virtual gestionadas por Project Panama (`Arena` y `MemorySegment`).
   * **Arquitectura Slotted-Page:** Páginas binarias de 64 KB o 256 KB con directorio de slots que crecen bidireccionalmente.
   * **Zero-Copy Deserialization:** Extracción selectiva de campos primitivos mediante VarHandles no alineados sin instanciar objetos intermedios en el Heap de la JVM.
   * **Gestión Determinista RAII:** Ciclo de vida transaccional acotado con `JettraTransactionContext` que libera instantáneamente en $O(1)$ la memoria nativa sin esperar ciclos de GC.
   * Modo predeterminado por defecto (`OFF_HEAP`) y configurable explícitamente vía `microprofile-config.properties` (`storage.mode = OFF_HEAP` o `jettra.storage.mode = OFF_HEAP`), en consola Shell (`STORAGE_MODE OFF-HEAP`) o por código Java (`config.setStorageMode(StorageMode.OFF_HEAP)`).

---

#### 1.4.4 Módulo Nativo `JettraStore-OffHeap`: Arquitectura Slotted-Page, Zero-Copy y RAII Transaccional

El módulo `JettraStore-OffHeap` (`io.jettra.store.offheap.*`) introduce las técnicas más avanzadas de sistemas de bases de datos de bajo nivel (como las empleadas en PostgreSQL, RocksDB y WiredTiger) directamente sobre el entorno de ejecución de **Java 25+**:

##### 1. Layout de la Página Ranurada (`OffHeapPageBuffer`)

Cada página se reserva en memoria nativa con alineación a 8 bytes y un tamaño estándar de 64 KB (o 256 KB para grandes registros):

```
┌────────────────────────────────────────────────────────────────────────┐
│ Page Header (32 Bytes):                                                │
│  - Magic Number: 0x4A45545452415047 ("JETTRAPG", 8B)                   │
│  - Page ID: int64 (8B)                                                 │
│  - Transaction ID: int64 (8B)                                          │
│  - Slot Count: int32 (4B)                                              │
│  - Free Space Pointer: int32 (4B, apunta al final de la página)        │
├────────────────────────────────────────────────────────────────────────┤
│ Slot Directory:                                                        │
│  - Slot 0: [Offset: int32 (4B), Length: int32 (4B)]                   │
│  - Slot 1: [Offset: int32 (4B), Length: int32 (4B)]                   │
│  - Slot N: ... (crece hacia abajo)                                     │
│                                                                        │
│                      Espacio Libre Contiguo                            │
│                                                                        │
│  - Registro 1 (Payload crudo)                                          │
│  - Registro 0 (Payload crudo) (crece hacia arriba desde el final)      │
└────────────────────────────────────────────────────────────────────────┘
```

##### 2. Deserialización Selectiva Cero-Copia (`Zero-Copy Deserialization`)

En lugar de deserializar un documento o registro completo a objetos Java en el Heap, `OffHeapPageBuffer` permite consultar campos específicos mediante *VarHandles* tipados (`ValueLayout.JAVA_INT_UNALIGNED`, `ValueLayout.JAVA_LONG_UNALIGNED`, `ValueLayout.JAVA_DOUBLE_UNALIGNED`):

```java
// Lectura directa de campos en memoria nativa sin tocar el Heap
long id = page.readLong(slot, 0);           // Offset 0: ID (int64)
int items = page.readInt(slot, 8);          // Offset 8: Cantidad (int32)
double total = page.readDouble(slot, 12);   // Offset 12: Total (float64)
String code = page.readUtf8String(slot, 20, 8); // Offset 20: Código (8B UTF-8)
```

##### 3. Gestión Determinista del Ciclo de Vida Transaccional (Patrón RAII)

Mediante `JettraTransactionContext`, las operaciones complejas o transacciones multi-registro reservan memoria confinada al hilo (`Arena.ofConfined()`):

```java
// Toda la memoria asignada a esta transacción desaparece de forma instantánea al salir del bloque
try (JettraTransactionContext tx = database.newTransactionContext(txId)) {
    OffHeapPageBuffer page = tx.createPage(1L);
    int slot = page.insertRecord(recordBytes);
    
    // Trabajo con vistas directas cero-copia
    MemorySegment slice = page.getRecordSlice(slot);
    // ...
} // -> Cierre determinista de la Arena nativa en O(1) tiempo: ¡Sin pausas de GC!
```

---

#### 1.4.5 Ventajas de Rendimiento, Latencia y Ahorro Extremo de Recursos

| Dimensión | Enfoque Tradicional JVM | Con `JettraStore-OffHeap` + Lilliput | Beneficio Cuantitativo |
|---|---|---|---|
| **Cabecera de Objeto** | 16 bytes (128 bits) | **8 bytes (64 bits)** con `-XX:+UseCompactObjectHeaders` | **-50% en overhead de cabecera** por cada metadato. |
| **Presión sobre el Heap** | Almacena datos, índices y tuplas en Heap | **100% de datos en memoria nativa** fuera del Heap | **Cero presión de Heap** para millones de registros. |
| **Pausas del Garbage Collector** | Frecuentes *Stop-The-World* pausas de 10-150 ms | **Latencia predecible < 1 ms** con Generational ZGC | **Eliminación del jitter** de latencia en transacciones. |
| **Deserialización de Lectura** | Deserializa objetos completos con GC allocation | **Lectura cero-copia vía `MemorySegment.asSlice()`** | **+300% de rendimiento** en consultas y escaneos masivos. |
| **Liberación de Memoria** | Asíncrona, dependiente de ciclos de GC | **Determinista inmediata (RAII)** al cerrar la `Arena` | **Memoria devuelta de inmediato** al sistema operativo. |

---

#### 1.4.6 Matriz de Factibilidad e Integración en los Demás Proyectos del Ecosistema

Se ha evaluado exhaustivamente la viabilidad técnica de extender `JettraStore-OffHeap` a los demás proyectos presentes en `jettrastorecontainers`:

| Proyecto | Estado de Integración | Factibilidad | Alcance y Beneficios Clave |
|---|---|---|---|
| **`JettraStore`** | **Totalmente Integrado y Probado** | **100% (Producción)** | Soporte nativo de `StorageMode.OFF_HEAP`, `KeyValueEngine` respaldado por `OffHeapSlottedMap`, `DocumentEngine` con persistencia directa a páginas, `OffHeapPageManager` con persistencia NIO contigua y `JettraTransactionContext` transaccional. |
| **`JettraStoreDriver`** | **Altamente Factible** | **100% (Recomendado)** | Los clientes pueden enviar y recibir buffers `MemorySegment` nativos directamente hacia/desde sockets de red o IPC local (memoria compartida), evitando el boxing de `byte[]` en el cliente. |
| **`JettraStoreMeter`** | **Directamente Integrable** | **100% (Inmediato)** | Permite incorporar escenarios de benchmarking comparativo (`JVM-RAM` vs `DISK-MEMORY` vs `OFF-HEAP`) midiendo throughput de inserción masiva, consumo de RSS del proceso y pausas de GC. |
| **`JettraStoreShell`** | **Directamente Integrable** | **100% (Inmediato)** | Permite añadir comandos CLI nativos: `STORAGE_MODE OFF-HEAP`, `SHOW OFFHEAP METRICS` (bytes totales asignados, páginas activas, fragmentación de slots) y pruebas de inserción Slotted-Page. |
| **`JettraMemory`** | **Complementario y Sinérgico** | **100% (Compatible)** | Mientras `JettraMemory` se enfoca en persistencia LSM con compactación continua en disco, `JettraStore-OffHeap` proporciona el motor de páginas ranuradas contiguas (Slotted Pages) en RAM/disco y contextos transaccionales RAII. |
| **`JettraStorePolice3D` & `JettraStoreExplorer`** | **Integrable para Telemetría** | **100% (Visual)** | Monitorización gráfica en 3D de la densidad de páginas off-heap, número de slots libres vs utilizados, y visualización en tiempo real de la apertura/cierre de Arenas transaccionales. |

---

#### 1.4.7 Guía Operativa de Activación de los Tres Modos: JettraStore, JettraShell y JettraDriver

JettraStore unifica tres arquitecturas de almacenamiento complementarias que pueden elegirse al crear o editar una base de datos, o alternarse en caliente globalmente (siendo **`OFF-HEAP`** el motor predeterminado):

1. **Modo `JVM-RAM`:** Memoria RAM gestionada por la JVM (Heap y Stack) potenciada por `UnifiedMap` y cabeceras compactas de 8 bytes de Project Lilliput.
2. **Modo `DISK-MEMORY` (Integración Nativa JettraMemory):** Motor directo en disco con arquitectura LSM basada en Project Panama (`MemorySegment`), diseñado para erradicar el consumo de heap en almacenamiento masivo.
3. **Modo `OFF-HEAP` (Integración Nativa JettraStore-OffHeap — Predeterminado):** Motor de páginas ranuradas nativas contiguas (Slotted-Page de 64 KB / 256 KB) con Project Panama (`Arena` y `MemorySegment`), deserialización selectiva cero-copia y liberación transaccional determinista RAII.

A continuación se detalla la activación de cada modo en los componentes fundamentales del ecosistema:

---

##### 1. Activación al Ejecutar el Servidor `JettraStore`

El motor de `JettraStore` evalúa el modo de almacenamiento en el arranque siguiendo una jerarquía estricta: Propiedades del Sistema (`-D`) $\to$ Variables de Entorno $\to$ Archivo `microprofile-config.properties` $\to$ Valor por defecto (**`OFF_HEAP`**).

###### A. Mediante archivo de configuración `microprofile-config.properties`:
En el archivo `microprofile-config.properties` ubicado en la raíz del proyecto o en el directorio de configuración (`config/microprofile-config.properties`):

```properties
# ==============================================================================
# CONFIGURACIÓN DEL MODO DE ALMACENAMIENTO DE JETTRASTORE
# ==============================================================================
# Opciones disponibles:
#   JVM_RAM     -> Modo memoria RAM estándar de la JVM (Heap & Stack).
#   DISK_MEMORY -> Motor de disco directo Off-Heap LSM (JettraMemory).
#   OFF_HEAP    -> Motor de páginas ranuradas nativas Slotted-Page (JettraStore-OffHeap) [Predeterminado].
# ==============================================================================

# 1. Para activar el Modo JVM-RAM:
# jettra.storage.mode = JVM_RAM

# 2. Para activar el Modo DISK-MEMORY (JettraMemory LSM):
# jettra.storage.mode = DISK_MEMORY

# 3. Modo predeterminado recomendado: OFF-HEAP (JettraStore-OffHeap Slotted-Page):
jettra.storage.mode = OFF_HEAP
```

###### B. Mediante variable de entorno del sistema operativo:
Útil en despliegues con Docker, Kubernetes o scripts de arranque continuo:

```bash
# Activar Modo JVM-RAM:
export JETTRA_STORAGE_MODE=JVM_RAM

# Activar Modo DISK-MEMORY:
export JETTRA_STORAGE_MODE=DISK_MEMORY

# Activar Modo OFF-HEAP:
export JETTRA_STORAGE_MODE=OFF_HEAP
```

###### C. Mediante parámetro en la línea de comandos de Java (`-D`):
```bash
# Ejemplo activando Modo OFF-HEAP:
java -Djettra.storage.mode=OFF_HEAP -jar JettraStore.jar
```

###### D. Comando de Ejecución Completo con Banderas JVM Mandatorias (Java 25+):
Para garantizar la compactación de cabeceras de objetos a 8 bytes y el acceso a memoria nativa sin restricciones de seguridad:

```bash
java --enable-preview \
     --enable-native-access=ALL-UNNAMED \
     -XX:+UnlockExperimentalVMOptions \
     -XX:+UseCompactObjectHeaders \
     -XX:+UseZGC \
     -Xms2g -Xmx4g \
     -Djettra.storage.mode=OFF_HEAP \
     -jar target/JettraStore-1.0-SNAPSHOT.jar
```

###### E. Despliegue en Docker y Docker Compose con Ajustes de `storage.mode`:
Tanto el `Dockerfile` como el `docker-compose.yml` de JettraStore vienen configurados de fábrica con estos flags y variables de entorno parametrizables:

```yaml
# En docker-compose.yml:
environment:
  - JETTRA_STORAGE_MODE=${JETTRA_STORAGE_MODE:-OFF_HEAP}
  - JAVA_OPTS=--enable-preview --enable-native-access=ALL-UNNAMED -XX:+UnlockExperimentalVMOptions -XX:+UseCompactObjectHeaders -XX:+UseZGC -Xms2g -Xmx4g -Djettra.storage.mode=${JETTRA_STORAGE_MODE:-OFF_HEAP}
```

Para arrancar el clúster en el modo deseado:
```bash
# Modo OFF_HEAP (Predeterminado)
JETTRA_STORAGE_MODE=OFF_HEAP docker compose up -d

# Modo DISK_MEMORY (Direct Disk LSM)
JETTRA_STORAGE_MODE=DISK_MEMORY docker compose up -d

# Modo JVM_RAM (Heap estándar)
JETTRA_STORAGE_MODE=JVM_RAM docker compose up -d
```

---

##### 2. Activación e Interacción desde `JettraStoreShell`

La consola interactiva CLI de `JettraStoreShell` permite consultar y conmutar el modo de almacenamiento en caliente tanto para la base de datos seleccionada como a nivel global, sin necesidad de reiniciar el servidor.

###### A. Consultar el Modo Actual:
```text
JettraStore (admin@127.0.0.1:50001/facturacion_db)> STORAGE_MODE
```
O con el comando equivalente:
```text
JettraStore (admin@127.0.0.1:50001/facturacion_db)> SHOW STORAGE_MODE
```

*Salida en pantalla:*
```text
==============================================================================================
                MODO DE ALMACENAMIENTO ACTIVO PARA 'facturacion_db'                           
==============================================================================================
  Modo Actual      : OFF_HEAP (OFF-HEAP)
  Descripción      : Motor de páginas nativas Slotted-Page Off-Heap FFM (JettraStore-OffHeap)
  Motor Off-Heap   : JettraMemory (LSM Panama FFM) / JettraStore-OffHeap (Slotted-Page RAII)
  Comando para conmutar: STORAGE_MODE <JVM_RAM | DISK_MEMORY | OFF_HEAP>
==============================================================================================
```

###### B. Conmutar a Modo `JVM-RAM` (Heap Estándar):
```text
JettraStore (admin@127.0.0.1:50001/facturacion_db)> STORAGE_MODE JVM-RAM
```
*Respuesta:*
```text
[STORAGE_MODE] Modo de almacenamiento para 'facturacion_db' configurado a: JVM-RAM (Memoria RAM estándar de la JVM (Heap & Stack))
```

###### C. Conmutar a Modo `DISK-MEMORY` (JettraMemory LSM en Disco):
```text
JettraStore (admin@127.0.0.1:50001/facturacion_db)> STORAGE_MODE DISK-MEMORY
```
*Respuesta:*
```text
[STORAGE_MODE] Modo de almacenamiento para 'facturacion_db' configurado a: DISK-MEMORY (Motor de disco directo Off-Heap LSM (JettraMemory))
```

###### D. Conmutar a Modo `OFF-HEAP` (JettraStore-OffHeap Slotted-Page):
```text
JettraStore (admin@127.0.0.1:50001/facturacion_db)> STORAGE_MODE OFF-HEAP
```
*Respuesta:*
```text
[STORAGE_MODE] Modo de almacenamiento para 'facturacion_db' configurado a: OFF-HEAP (Motor de páginas nativas Slotted-Page Off-Heap FFM (JettraStore-OffHeap))
```

*(Nota: También se admite la sintaxis con el prefijo `SET`, por ejemplo: `SET STORAGE_MODE OFF-HEAP`).*

---

##### 3. Activación y Programación desde `JettraStoreDriver`

El driver Java `JettraStoreDriver` proporciona control programático fluido y tipado para configurar el modo de almacenamiento predeterminado de nuevas bases de datos, conmutar bases de datos existentes en caliente y acceder a las funciones Cero-Copia de `JettraStore-OffHeap`.

###### A. Configuración Inicial en el Builder del Cliente:
Al instanciar el cliente con `JettraClientConfig.builder()`, se define el modo predeterminado para todas las bases de datos creadas por el cliente:

```java
import io.jettra.driver.JettraClient;
import io.jettra.driver.config.JettraClientConfig;
import io.jettra.store.core.StorageMode;

// 1. Configurar cliente para operar nativamente en modo OFF-HEAP
JettraClientConfig config = JettraClientConfig.builder()
    .addClusterNode("127.0.0.1", 50001)
    .credentials("admin", "admin-jettra")
    .storageMode(StorageMode.OFF_HEAP) // Opciones: StorageMode.JVM_RAM, StorageMode.DISK_MEMORY, StorageMode.OFF_HEAP
    .enableVirtualThreads(true)
    .build();

JettraClient client = JettraClient.connect(config);
```

###### B. Conmutación en Caliente por Base de Datos:
```java
// Conmutar una base de datos específica a modo OFF-HEAP
client.setStorageMode("telemetria_db", StorageMode.OFF_HEAP);

// Conmutar otra base de datos a DISK-MEMORY
client.setStorageMode("historico_db", StorageMode.DISK_MEMORY);

// Conmutar a JVM-RAM
client.setStorageMode("cache_db", StorageMode.JVM_RAM);
```

###### C. Conmutación Global para Todas las Bases de Datos:
```java
client.setGlobalStorageMode(StorageMode.OFF_HEAP);
```

###### D. Consulta del Modo Activo:
```java
StorageMode mode = client.getStorageMode("telemetria_db");
if (mode.isOffHeap()) {
    System.out.println("La base de datos opera con páginas ranuradas nativas Off-Heap (Cero GC).");
}
```

###### E. Aprovechamiento de Lecturas Cero-Copia (`MemorySegment`) en Modo Off-Heap:
Cuando una base de datos opera en `StorageMode.OFF_HEAP`, el motor `KeyValueEngine` almacena registros en páginas `OffHeapPageBuffer` y permite lecturas directas tipo *Slice* sin instanciar arreglos intermedios en el Heap:

```java
import io.jettra.store.core.JettraDatabase;
import io.jettra.store.engine.models.KeyValueEngine;
import java.lang.foreign.MemorySegment;
import java.nio.charset.StandardCharsets;

JettraDatabase db = client.getDatabase("telemetria_db");
KeyValueEngine kv = db.getKeyValueEngine("sensores");

// Inserción off-heap directa
byte[] metricPayload = "{\"device\":\"SENSOR-99\",\"temp\":24.8}".getBytes(StandardCharsets.UTF_8);
kv.put("sensor:99", metricPayload);

// Lectura Cero-Copia sin impacto en el Garbage Collector:
MemorySegment slice = kv.getSlice("sensor:99");
System.out.printf("Registro nativo en offset 0x%x (%d bytes)%n", slice.address(), slice.byteSize());
```

###### F. Transacciones con Liberación Determinista RAII:
```java
import io.jettra.store.offheap.JettraTransactionContext;
import io.jettra.store.offheap.OffHeapPageBuffer;

// Bloque RAII: Toda la memoria nativa se devuelve al sistema operativo en O(1) al cerrar
try (JettraTransactionContext tx = db.newTransactionContext(8888L)) {
    OffHeapPageBuffer page = tx.createPage(1L);
    int slot = page.insertRecord("Transacción Crítica".getBytes(StandardCharsets.UTF_8));
    
    // Operaciones sobre la página en la Arena confinada...
    MemorySegment rec = page.getRecordSlice(slot);
} // -> tx.close() automático: Cero objetos pendientes para el GC
```


### 1.5 Mecanismo Dinámico de Anillo Distribuido por Saturación de Memoria

#### 1.5.1 Detección Preventiva de Umbrales de RAM

Cada nodo de `JettraStore` ejecuta un monitor de recursos en tiempo real que calcula la tasa de utilización de memoria:

$$\text{Tasa de Ocupación} = \frac{\text{RAM Off-Heap Asignada} + \text{Heap Activo}}{\text{Límite Máximo Configurado en } microprofile-config.properties}$$

* **Umbral Seguro ($< 70\%$):** Modo local estándar; las lecturas y escrituras se atienden en el nodo local con replicación Raft normal.
* **Umbral de Alerta Preventiva ($70\% - 85\%$):** `JettraPolice` emite notificaciones de advertencia y prepara las tablas de partición del anillo.
* **Umbral Crítico de Saturación ($\ge 85\%$):** Activación inmediata del **Motor de Anillo Distribuido**.

#### 1.5.2 Transición Automática a Motor de Anillo

Al superar el umbral crítico, el nodo principal no bloquea la admisión de datos ni arroja errores de Out-Of-Memory. En su lugar:

```
[ Nodo Principal (Líder) ] ---(Saturación >= 85% RAM)---▶ [ Disparo de Transición de Anillo ]
          │                                                               │
          ├─────────────────────────┬─────────────────────────────────────┤
          ▼                         ▼                                     ▼
 [ Stream Off-Heap ]       [ Stream Off-Heap ]                   [ Descompresión Local ]
          │                         │                                     │
          ▼                         ▼                                     ▼
[ Nodo Secundario 1 ]     [ Nodo Secundario 2 ]                 [ RAM Nodo Principal Cae a < 45% ]
(Recibe 50% partición)    (Recibe 50% partición)                (Continúa coordinando clúster)
```

1. **Topología de Anillo Dinámico:** El clúster pasa de un modelo cliente-servidor tradicional a un anillo virtual distribuido consistente (Consistent Hash Ring).
2. **Transferencia Directa de Bloques Off-Heap:** El nodo saturado toma las *Immutable MemTables* más antiguas y las transmite bit a bit mediante `jettraGRPC` a los nodos secundarios sin deserializar a objetos Java.
3. **Equilibrio de Recursos:** Los nodos secundarios integran los bloques en sus respectivas áreas de almacenamiento `.jettra` y memoria disponible, absorbiendo la carga de forma balanceada. El consumo de RAM en el nodo principal desciende por debajo del $45\%$ en segundos.


### 1.6 Arquitectura e Implementación de `JettraId` (Clave Primaria Interna por Defecto)

**`JettraId`** (`io.jettra.store.core.JettraId`) es el identificador único interno y clave primaria por defecto de **JettraStore**. Posee una longitud fija de **16 bytes** (representación canónica hexadecimal en minúsculas de **32 caracteres**) codificada en orden **big-endian**:

| Desplazamiento | Tamaño | Campo | Descripción |
| :--- | :---: | :--- | :--- |
| Bytes `0..3` | **4 bytes** | **Timestamp Unix** | Segundos desde `1970-01-01T00:00:00Z`. Permite ordenación aproximada por creación y extracción con `createdAt()`. |
| Bytes `4..8` | **5 bytes** | **ID de Proceso / Máquina** | Valor aleatorio de 40 bits generado una vez al arrancar la JVM mediante `SecureRandom`, evitando colisiones entre nodos o procesos concurrentes. |
| Bytes `9..12` | **4 bytes** | **Código de Base de Datos y Bucket** | Hash determinista FNV-1a de 32 bits calculado sobre `databaseName + ":" + bucketName` para aislar el espacio de claves de cada base de datos y bucket. |
| Bytes `13..15` | **3 bytes** | **Contador Incremental de Proceso** | Contador atómico de 24 bits (`AtomicInteger` enmascarado con `0xFFFFFF`, inicializado con semilla aleatoria) que garantiza unicidad en inserciones simultáneas dentro del mismo segundo con Virtual Threads. |

#### Uso de `JettraId` en Java 25+ (`JettraStore`)
```java
import io.jettra.store.core.JettraId;
import io.jettra.store.core.JettraDatabase;
import java.util.Map;

// 1. Generación explícita e inspección de metadatos
JettraId id = JettraId.generate("ventas_db", "Facturas");
String hex = id.toHexString();            // 32 caracteres hexadecimales en minúsculas
byte[] raw = id.toBytes();                // 16 bytes big-endian
JettraId parsed = JettraId.fromHex(hex);  // Parseo y validación
var created = parsed.createdAt();         // Instant extraído de los primeros 4 bytes
int scopeHash = parsed.databaseBucketHash();
int seq = parsed.counter();

// 2. Inserción automática sin ID (JettraStore genera JettraId, lo guarda en _id y lo retorna)
String assignedId = db.insertBucketRecord("DOCUMENT", "Facturas", null, Map.of("cliente", "ACME", "total", 1500.0));

// 3. Inserción con ID personalizado y protección contra duplicados de clave primaria
String customId = db.insertBucketRecord("DOCUMENT", "Facturas", "FAC-2026-001", Map.of("cliente", "Beta"));
// Un segundo insertBucketRecord con "FAC-2026-001" lanza IllegalStateException ([PRIMARY KEY VIOLATION])
```


---

## 2. Modelo de Datos, Buckets, Índices y Consultas (LQL / JettraSQL)

### 2.1 Soporte Multimodelo y Referencias Cruzadas (Intra e Inter-Engine)

#### 2.1.1 Los 8 Motores Nativos Integrados

| Motor | Tipo de Datos | Caso de Uso Óptimo | Formato en Archivo `.jettra` |
|---|---|---|---|
| **Document** | Documentos JSON / BSON | Esquemas flexibles, catálogos NoSQL | BSON nativo comprimido |
| **KeyValue** | Clave binaria $\rightarrow$ Valor | Caché de ultra-baja latencia, contadores | Bloques Hash contiguos |
| **Columnar** | Columnas y proyecciones | Analítica OLAP, agregaciones masivas | Run-Length Encoding columnar |
| **TimeSeries** | Marcas de tiempo + Telemetría | Métricas IoT, monitorización de logs | Delta-of-Delta + Gorilla |
| **Geospatial** | Coordenadas 2D/3D, Polígonos | Servicios GIS, cálculo de proximidad | R-Tree espacial con Haversine |
| **Pure Object / Records**| Clases y Java 25 Records | Persistencia directa de entidades Java | Serialización tipada zero-copy |
| **Graph** | Vértices, Aristas y Propiedades | Redes sociales, detección de fraude | Lista de Adyacencia CSR |
| **Vector** | Embeddings de coma flotante | Búsqueda semántica IA, similitud coseno | HNSW + Product Quantization |

#### 2.1.2 Referencias Cruzadas Multimodelo

`JettraStore` permite enlazar entidades entre el mismo motor (**intra-engine**) o a través de diferentes motores (**inter-engine**).

**Ejemplo de Referencia Inter-Engine:**
Un documento en el motor de Documentos (`users`) que referencia un vector en el motor Vectorial (`biometrics`) y un vértice en el motor de Grafos (`social_graph`):

```json
{
  "_id": "usr_99812",
  "name": "Carlos Mendoza",
  "email": "carlos@jettra.io",
  "_ref_vector": "vector::biometrics#emb_99812",
  "_ref_graph": "graph::social_graph#vertex_usr_99812"
}
```

#### 2.1.3 Estrategias de Carga: Lazy Load vs Eager Load

* **Lazy Load (Carga Perezosa - Predeterminada):** La referencia se almacena como un descriptor ligero `JettraRef<T>`. El registro referenciado no se lee del disco ni se transmite por la red hasta que la aplicación invoca explícitamente `.resolve()` o accede al campo correspondiente. Esto minimiza el consumo de RAM y el tráfico de red en consultas masivas.
* **Eager Load (Carga Ansiosa):** La consulta resuelve y ensambla inmediatamente todas las entidades referenciadas en un único paso de ejecución, optimizando los casos donde el cliente requiere el árbol completo del objeto de negocio.


### 2.2 Buckets Ilimitados (`NONE` vs `DEFINED`) e Índices por Bucket (`JettraBucketSchema` / `JettraIndexManager`)

#### 2.2.1 Arquitectura de Buckets Ilimitados por Engine (`JettraBucketSchema`)
Cada base de datos de **JettraStore** permite crear una cantidad **ilimitada de buckets** dentro de cada uno de sus motores (`DOCUMENT`, `JAVA_RECORD`, `KEY_VALUE`, `VECTOR`, `GRAPH`, `TIMESERIES`, `COLUMNAR`, `GEOSPATIAL`, `RELATIONAL`). Los metadatos del catálogo de buckets se persisten de forma atómica en `<jettra.storage.path>/<db>_buckets.json`.

Cada bucket opera bajo uno de dos modos de estructura:

1. **`NONE` (Esquema libre / flexible):** Permite insertar documentos o registros con cualquier conjunto de atributos sin validación rígida.
   - *Ejemplo:* Base `pruebadb`, engine `DOCUMENT`, bucket `Persona`, estructura `NONE`:
     - Registro 1: `{"id": 1, "name": "aristides"}`
     - Registro 2: `{"apellido": "Perez", "pais": "Panama"}`
2. **`DEFINED` (Estructura definida y validada):** Almacena una especificación de atributos y reglas de negocio que todo registro debe cumplir antes de ser persistido:
   - *Ejemplo:* Base `pruebadb`, engine `JAVA_RECORD`, bucket `Pais`, estructura `DEFINED`:
     ```json
     [
       { "atribute_name": "name", "type_atribute": "String", "jettra_rules": "NOT_NULL", "description": "nombre" },
       { "atribute_name": "siglas", "type_atribute": "String", "jettra_rules": "NOT_NULL", "description": "siglas" }
     ]
     ```
   - **Tipos soportados (`type_atribute`):** `String`, `Integer`/`Int`, `Long`, `Double`/`Float`/`Decimal`, `Boolean`, `List`/`Array`, `Map`/`JSON`, `Date`/`Object`.
   - **Reglas soportadas (`jettra_rules`, separables por coma):** `NOT_NULL`, `REQUIRED`, `NOT_EMPTY`, `NOT_BLANK`, `POSITIVE`, `NON_NEGATIVE`, `EMAIL`, `UNIQUE`, `MIN:<n>`, `MAX:<n>`, `MIN_LENGTH:<n>`, `MAX_LENGTH:<n>`, `REGEX:<patrón>`.

#### 2.2.2 Índices por Bucket (`JettraIndexManager`)
Cada bucket puede mantener múltiples índices secundarios (`BTREE`, `HASH`, `SPARSE`, `VECTOR_HNSW`, `SPATIAL_R_TREE`, únicos o no únicos). Las operaciones `upsertBucketRecord` y `deleteBucketRecord` en `JettraDatabase` actualizan automáticamente el índice invertido en memoria (`onDocumentUpsert` / `onDocumentDelete`) y propagan la creación o eliminación de índices en el clúster Raft.


### 2.3 Lenguajes de Consulta: JettraQueryLanguage (LQL) y JettraSQL

JettraStore proporciona dos motores de consulta nativos y complementarios: **JettraQueryLanguage (LQL)** para desarrollo idiomático y fuertemente tipado en Java 25+ mediante APIs fluidas orientadas a colecciones y flujos (*Streams*), y **JettraSQL**, un dialecto ANSI SQL de alto rendimiento optimizado para consultas analíticas directas sobre las páginas y MemTables sin costo de deserialización previa.

#### 2.3.1 JettraQueryLanguage (LQL) - Estilo Fluent Streams y Tipado Fuerte

Diseñado para desarrolladores Java modernos, `LQL` replica la elegancia compositiva de la Stream API con compilación directa a filtros nativos zero-copy:

##### Ejemplo 1: Consulta Tipada con Modelo Java 25 `record`
```java
public record Factura(String _id, String cliente, double total, String estado, Instant fecha) {}

// Consulta tipada en LQL sobre el bucket "facturas" en modo LAZY
JettraResults<Factura> resultados = db.from("facturas", Factura.class)
    .filter(f -> f.estado().equals("TIMBRADA") && f.total() >= 1000.0)
    .sortedBy(Factura::total, SortOrder.DESC)
    .limit(25)
    .fetchMode(FetchMode.LAZY)
    .execute();

for (Factura fac : resultados) {
    System.out.printf("Factura ID: %s | Cliente: %s | Total: $%.2f%n", fac._id(), fac.cliente(), fac.total());
}
```

##### Ejemplo 2: Paginación Reactiva y Proyección Dinámica
```java
// Consulta paginada con selección selectiva de atributos (sin instanciar todo el documento)
var pagina = db.from("clientes")
    .select("nombre", "email", "saldo")
    .where("saldo").greaterThan(500.0)
    .and("pais").equalsTo("Panama")
    .page(2)        // Página 2
    .pageSize(50)   // 50 registros por página
    .execute();

System.out.println("Total registros coincidentes: " + pagina.totalCount());
```

##### Ejemplo 3: Búsqueda Híbrida Semántica (Atributos + Similitud Vectorial)
```java
// Búsqueda vectorial con filtrado previo de atributos (inter-engine lookup)
float[] queryEmbedding = aiService.generateEmbedding("consultoría tecnológica especializada");

JettraResults<Document> matches = db.from("proveedores")
    .filter(p -> p.getString("categoria").equals("SERVICIOS_TI"))
    .withSimilarity("proveedor_embeddings", queryEmbedding, 0.82) // Similaridad coseno >= 0.82
    .limit(10)
    .execute();
```

---

#### 2.3.2 JettraSQL - Dialecto SQL de Alto Rendimiento

`JettraSQL` permite a analistas, consolas CLI y servicios externos ejecutar sentencias SQL estándar optimizadas sobre índices `BTREE`, `HASH` y `NUMERIC`:

##### Ejemplo 1: Consultas Condicionales con Rangos y Filtros
```sql
SELECT _id, cliente, total, fecha, estado
FROM facturas
WHERE total BETWEEN 500.0 AND 5000.0
  AND estado IN ('EMITIDA', 'PAGADA')
  AND cliente LIKE 'CORP-%'
ORDER BY total DESC
LIMIT 50;
```

##### Ejemplo 2: Agrupamientos Analíticos y Agregaciones
```sql
SELECT 
    categoria, 
    COUNT(*) AS total_facturas, 
    SUM(total) AS monto_acumulado, 
    AVG(total) AS ticket_promedio,
    MEDIAN(total) AS mediana_ventas
FROM facturas 
WHERE estado = 'PAGADA'
GROUP BY categoria
HAVING SUM(total) > 50000.0
ORDER BY monto_acumulado DESC;
```

##### Ejemplo 3: Búsqueda Semántica Vectorial con Funciones Nativas
```sql
SELECT 
    u._id, 
    u.name, 
    u.email, 
    VECTOR_SIMILARITY(u._ref_vector, '[0.12, -0.45, 0.89, 0.05]') AS score
FROM users AS u
WHERE u.status = 'ACTIVE' 
  AND u.balance > 1500.0
  AND VECTOR_SIMILARITY(u._ref_vector, '[0.12, -0.45, 0.89, 0.05]') >= 0.85
ORDER BY score DESC
LIMIT 20;
```

##### Ejemplo 4: Ejecución Programática desde `JettraStoreDriver`
```java
String sql = """
    SELECT f.cliente, SUM(f.total) as total_ventas 
    FROM facturas f 
    WHERE f.total > ? 
    GROUP BY f.cliente
    """;

try (JettraPreparedStatement ps = client.prepareStatement("facturacion_db", sql)) {
    ps.setDouble(1, 100.0);
    try (JettraResultSet rs = ps.executeQuery()) {
        while (rs.next()) {
            System.out.printf("Cliente: %s -> Ventas: $%.2f%n", rs.getString("cliente"), rs.getDouble("total_ventas"));
        }
    }
}
```


### 2.4 Motor Cuantitativo y Analítico: Agregaciones, Matemáticas, Finanzas, Estadística y Álgebra Vectorial

JettraStore incorpora en su núcleo arquitectónico un motor analítico y cuantitativo de alto rendimiento (`io.jettra.store.calc`), diseñado para ejecutar operaciones matemáticas, estadísticas, financieras, vectoriales y agregaciones multidimensionales con latencia sub-milisegundo sin requerir procesamiento externo ni bibliotecas pesadas de terceros.

#### 2.4.1 Motor de Agregaciones y Agrupamiento Multidimensional (`JettraAggregation`)

El motor `JettraAggregation` implementa algoritmos de agregación basados en particionamiento hash y streaming perezoso con control anti-saturación de memoria coordinado con `JettraPolice`:

* **Funciones de Agregación Nativas Soportadas:**
  * `COUNT`: Conteo de registros totales o valores no nulos.
  * `SUM`: Sumatoria acumulativa de alta precisión.
  * `AVG` / `MEAN`: Media aritmética del grupo.
  * `MIN` / `MAX`: Valores mínimo y máximo locales del grupo.
  * `MEDIAN` / `MED`: Mediana muestral exacta calculada sobre buckets ordenados.
  * `MODE`: Moda (valor más frecuente).
  * `RANGE`: Rango o amplitud (Max - Min).
  * `IQR`: Rango intercuartílico (P75 - P25).
  * `STDDEV` / `STD`: Desviación estándar muestral (N-1).
  * `VARIANCE` / `VAR`: Varianza muestral.
  * `SKEWNESS` / `SKEW`: Coeficiente de asimetría muestral de Fisher-Pearson.
  * `KURTOSIS` / `KURT`: Curtosis de exceso.
  * `P50`, `P90`, `P95`, `P99` / `P<n>`: Percentiles exactos sobre la distribución del grupo.
  * `FIRST` / `LAST`: Primer y último valor registrado en el bucket.

* **Sintaxis SQL Estándar:**
  ```sql
  SELECT categoria, SUM(monto) AS total_ventas, AVG(monto) AS promedio, MEDIAN(monto) AS mediana
  FROM facturas 
  WHERE estado = 'TIMBRADA'
  GROUP BY categoria;
  ```

* **Comando Directo Shell / CLI:**
  ```bash
  AGGREGATE facturas GROUP BY estado SUM total AVG total MEDIAN total COUNT
  ```

* **API Fluente en `JettraClient` y `JettraDriver`:**
  ```java
  var res = client.aggregateSum("main_db", "facturas", "total", "categoria");
  var custom = client.aggregate("main_db", "ventas", List.of("region", "vendedor"), 
      List.of(
          new AggregateSpec("SUM", "monto", "total_ventas"),
          new AggregateSpec("MEDIAN", "monto", "mediana_ventas"),
          new AggregateSpec("COUNT", "*", "total_pedidos")
      )
  );
  ```

---

#### 2.4.2 Motor Matemático Cuantitativo y Evaluador de Expresiones (`JettraMath`)

`JettraMath` provee rutinas aritméticas escalares de precisión IEEE-754 y un evaluador de expresiones matemáticas integrado (`JettraMath.eval(...)`):

* **Operaciones Aritméticas y Raíces:** `sqrt(x)`, `cbrt(x)`, `pow(base, exp)`, `mod(x, y)`, `abs(x)`, `sign(x)`, `round(x, decimals)`, `ceil(x)`, `floor(x)`, `clamp(val, min, max)`.
* **Combinatoria y Teoría de Números:**
  * `factorial(int n)`: Cálculo exacto de permutaciones ($n!$).
  * `gcd(long a, long b)`: Máximo Común Divisor mediante algoritmo euclidiano acelerado.
  * `lcm(long a, long b)`: Mínimo Común Múltiplo.
* **Geometría y Trigonometría:** `hypot(x, y)`, `sin`, `cos`, `tan`, `asin`, `acos`, `atan`, `atan2`, `toDegrees`, `toRadians`.
* **Evaluador de Expresiones Matemáticas:**
  ```java
  double valor = JettraMath.eval("cbrt(64) + sqrt(144) * 2 - hypot(3, 4) + fact(5)");
  // valor = 4.0 + 24.0 - 5.0 + 120.0 = 143.0
  ```
* **Comando Shell:**
  ```bash
  MATH cbrt(1000) + pow(2, 10) * sqrt(25)
  ```

---

#### 2.4.3 Motor Financiero Cuantitativo (`JettraFinance`)

Módulo diseñado para sistemas contables, entidades bancarias, software de facturación electrónica y análisis cuantitativo de inversiones:

* **Préstamos y Amortizaciones:**
  * `pmt(rate, nper, pv)`: Cuota mensual fija en sistema francés.
  * `amortizationSchedule(principal, annualRate, periods)`: Genera el cronograma detallado con desglose de cuota, capital amortizado, interés devengado y saldo insoluto para cada período.
  * `loanAffordability(monthlyPayment, annualRate, years)`: Capacidad máxima de endeudamiento a partir de la cuota mensual admisible.
* **Valor del Dinero en el Tiempo e Inversiones:**
  * `pv(rate, nper, pmt, fv)`: Valor presente de anualidades o flujos futuros.
  * `fv(rate, nper, pmt, pv)`: Valor futuro acumulado.
  * `npv(rate, cashFlows...)`: Valor Presente Neto (VAN).
  * `irr(cashFlows...)`: Tasa Interna de Retorno (TIR) aproximada por Newton-Raphson de convergencia rápida.
  * `mirr(financeRate, reinvestRate, cashFlows...)`: TIR modificada considerando tasas asimétricas de financiamiento y reinversión.
  * `cagr(beginningValue, endingValue, periods)`: Tasa de Crecimiento Anual Compuesto.
  * `roi(gain, cost)`: Retorno sobre la inversión en porcentaje.
  * `paybackPeriod(initialInvestment, annualInflows...)`: Período exacto de recuperación de la inversión en años.
* **Interés y Depreciaciones:**
  * `compoundInterest(principal, annualRate, compoundsPerYear, years)`: Interés compuesto $A = P(1 + r/n)^{nt}$.
  * `simpleInterest(principal, annualRate, years)`: Interés simple $A = P(1 + rt)$.
  * `effectiveRate(nominalRate, periodsPerYear)`: Tasa efectiva anual (EAR).
  * `depreciationStraightLine(cost, salvageValue, lifeYears)`: Depreciación lineal anual.
  * `depreciationDoubleDeclining(cost, salvageValue, lifeYears, period)`: Depreciación por saldo doble decreciente.

---

#### 2.4.4 Motor Estadístico Descriptivo e Inferencial (`JettraStatistics`)

* **Tendencia Central:** `mean(data)`, `median(data)`, `mode(data)`, `weightedMean(data, weights)`, `geometricMean(data)`, `harmonicMean(data)`.
* **Dispersión y Forma:**
  * `variance(data, sample)` y `stddev(data, sample)`.
  * `iqr(data)`: Rango intercuartílico.
  * `standardError(data)`: Error estándar de la media ($\sigma / \sqrt{n}$).
  * `skewness(data)`: Asimetría de la distribución.
  * `kurtosis(data)`: Curtosis de colas pesadas.
  * `percentile(data, p)`: Percentil $p$ de interpolación lineal continua.
* **Análisis Bivariado y Machine Learning:**
  * `covariance(x, y, sample)`: Covarianza muestral.
  * `correlation(x, y)`: Coeficiente de correlación lineal de Pearson $r \in [-1.0, 1.0]$.
  * `linearRegression(x, y)`: Ajuste por mínimos cuadrados ordinarios ($y = mx + b$) con coeficiente de determinación $R^2$.
  * `zscore(value, mean, stddev)`: Normalización estadística estándar ($Z$).
* **Resumen Integral `summary(data)`:** Genera el objeto inmutable `StatsSummary` con métricas precomputadas en un único recorrido de datos con tiempo $O(N \log N)$.

---

#### 2.4.5 Motor de Álgebra Vectorial y Búsqueda Multidimensional (`JettraVectorMath`)

Diseñado para optimizar las operaciones de embeddings, modelos de lenguaje (LLM), visión artificial y análisis espacial:

* **Métricas de Similaridad y Distancia Vectorial:**
  * `dotProduct(v1, v2)`: Producto escalar multidimensional.
  * `norm(v)`: Norma euclidiana ($L_2$).
  * `l1Norm(v)`: Norma Manhattan ($L_1$).
  * `cosineSimilarity(v1, v2)`: Similaridad coseno normalizada en $[-1.0, 1.0]$.
  * `euclideanDistance(v1, v2)`: Distancia euclidiana $L_2$.
  * `manhattanDistance(v1, v2)`: Distancia Manhattan $L_1$.
  * `chebyshevDistance(v1, v2)`: Distancia de Chebyshev ($L_\infty$).
  * `minkowskiDistance(v1, v2, p)`: Distancia de Minkowski generalizada para cualquier parámetro $p \ge 1$.
* **Operaciones de Álgebra Lineal y Geometría 3D:**
  * `normalize(v)`: Normalización a vector unitario de longitud 1.0.
  * `add(v1, v2)` y `subtract(v1, v2)`: Suma y resta vectorial.
  * `multiplyScalar(v, scalar)`: Escalamiento uniforme.
  * `multiply(v1, v2)` y `divide(v1, v2)`: Multiplicación y división elemento a elemento (Producto de Hadamard).
  * `angle(v1, v2)` y `vectorAngleDegrees(v1, v2)`: Ángulo entre vectores en radianes y grados sexagesimales.
  * `crossProduct(v1, v2)`: Producto cruz tridimensional $\vec{v}_1 \times \vec{v}_2$.
  * `projection(v, onto)` y `rejection(v, from)`: Descomposición ortogonal y proyecciones.
  * `centroid(vectors)`: Baricentro o centroide de una nube de vectores en $K$ dimensiones.


### 2.5 Caso de Estudio Masivo: Base de Datos de Facturación (3,000,000 Objetos)

Para validar el ecosistema bajo condiciones extremas de concurrencia y volumen de datos, `JettraStore` integra la base de datos de pruebas maestras **`example_factura_db`**:

#### 2.5.1 Estructura Multimodelo Interconectada (9 Buckets Especializados)
* **[DOCUMENT] `facturas`:** 1,000,000 de facturas electrónicas timbradas con referencias cruzadas `_ref_detalle`, `_ref_cliente`, `_ref_vector`, `_ref_folio`.
* **[DOCUMENT] `detalles_factura`:** 1,000,000 de renglones e items con precios, cantidades y subtotales.
* **[DOCUMENT] `clientes`:** 200,000 clientes corporativos con RFC/RUC y límites de crédito.
* **[KEYVALUE] `cache_folios`:** 300,000 folios fiscales persistidos para verificación O(1).
* **[VECTOR] `factura_embeddings`:** 200,000 vectores 3D indexados para análisis semántico por IA.
* **[GRAPH] `red_comercial`:** 200,000 vértices y aristas que conectan clientes con sus facturas.
* **[TIMESERIES] `volumen_facturacion`:** 50,000 métricas históricas de facturación temporal.
* **[GEOSPATIAL] `sucursales_fiscales`:** 25,000 puntos espaciales de coordenadas GIS.
* **[COLUMNAR] `analitica_fiscal`:** 25,000 filas de cálculo analítico de IVA y totales.

#### 2.5.2 Métricas de Rendimiento Verificadas
* **Tiempo Total de Inserción y Timbrado:** ~5,200 ms (utilizando hilos virtuales de Java 25).
* **Índices Secundarios:** `idx_fac_cliente` (HASH) y `idx_cli_rfc` (BTREE) construidos con almacenamiento compacto Singleton (Zero-Set), eliminando más de 200,000 colecciones intermedias.
* **Consultas SQL Paginadas y Shell Interactivo:** `SELECT * FROM clientes` responde en **0 ms** con acotamiento de seguridad anti-OOM gestionado por `JettraPolice`.
* **Navegación Interactiva de Páginas en JettraStoreShell:**
  * Comandos de desplazamiento: `FIRST` / `PRIMERO`, `PREV` / `ANTERIOR`, `NEXT` / `SIGUIENTE`, `LAST` / `ULTIMO`, `PAGE <n>`.
  * Configuración dinámica de registros por página: `PAGE_SIZE <n>` (e.g. `PAGE_SIZE 25`).
  * Barra de estado interactiva en consola que muestra el rango de registros visibles, página actual y comandos disponibles.
* **Interfaces Visuales de Alta Fidelidad:**
  * **`JettraStoreFX`:** Incorpora barra de consultas rápidas SQL/JQL, selector de tamaño de página desplegable (`10, 25, 50, 100, 250`), salto directo de página y tarjetas de telemetría de `JettraPolice` y `JettraMemory`.
  * **`JettraStorePoliceFX`:** Visualizador 3D inmersivo con plano cartesiano optimizado, cuadrantes marcados en alto contraste, radar de pulso dinámico en tiempo real y panel de eventos (HUD) con actualización automática cada segundo.


### 2.6 Guía Práctica de Operaciones: Bases de Datos, Buckets, Registros e Índices (`NUMERIC` y `AUTO_INCREMENT`)

Esta guía presenta flujos completos y ejecutables desde **JettraStoreShell**, **JettraStoreDriver (Java 25+)** y **JettraStoreExplorer**.

---

#### 2.6.1 Creación y Administración de Bases de Datos

##### Desde `JettraStoreShell`
```sql
-- Crear una base de datos y seleccionarla como activa
CREATE DATABASE comercial_db
USE comercial_db

-- Listar todas las bases de datos almacenadas en el nodo PRIMARY
SHOW DATABASES

-- Eliminar una base de datos
DROP DATABASE comercial_db
```

##### Desde `JettraStoreDriver` (Java 25+)
```java
JettraClientConfig cfg = JettraClientConfig.builder()
        .addClusterNode("127.0.0.1", 50001)
        .credentials("admin", "admin-jettra")
        .role("admin")
        .defaultDatabase("comercial_db")
        .build();

try (JettraClient client = JettraClient.connect(cfg)) {
    client.createDatabase("comercial_db");
    List<String> dbs = client.listDatabases();
}
```

---

#### 2.6.2 Administración de Buckets con Estructura (`DEFINED`) y Sin Estructura (`NONE`)

Cada engine (`DOCUMENT`, `JAVA_RECORD`, `KEY_VALUE`, `VECTOR`, `GRAPH`, `TIMESERIES`, `COLUMNAR`, `GEOSPATIAL`, `RELATIONAL`) soporta **buckets ilimitados**:

##### A. Bucket sin estructura fija (`NONE`)
```sql
CREATE BUCKET Persona ENGINE DOCUMENT STRUCTURE NONE
DESCRIBE BUCKET Persona
```
```java
client.createBucket("comercial_db", "DOCUMENT", "Persona", "NONE", "[]");
```

##### B. Bucket con estructura definida (`DEFINED`)
```sql
CREATE BUCKET Pais ENGINE JAVA_RECORD STRUCTURE DEFINED [{"atribute_name":"codigo","type_atribute":"Long","jettra_rules":"AUTO_INCREMENT","description":"Código autoincremental"},{"atribute_name":"name","type_atribute":"String","jettra_rules":"NOT_NULL","description":"Nombre del país"},{"atribute_name":"siglas","type_atribute":"String","jettra_rules":"NOT_NULL,MIN_LENGTH:2,MAX_LENGTH:3","description":"Siglas ISO"}]
DESCRIBE BUCKET Pais
```
```java
String paisSchema = """
    [
      { "atribute_name": "codigo", "type_atribute": "Long", "jettra_rules": "AUTO_INCREMENT", "description": "Código autoincremental" },
      { "atribute_name": "name", "type_atribute": "String", "jettra_rules": "NOT_NULL", "description": "Nombre del país" },
      { "atribute_name": "siglas", "type_atribute": "String", "jettra_rules": "NOT_NULL,MIN_LENGTH:2,MAX_LENGTH:3", "description": "Siglas ISO" }
    ]
    """;
client.createBucket("comercial_db", "JAVA_RECORD", "Pais", "DEFINED", paisSchema);
```

---

#### 2.6.3 Administración de Registros (Inserción, Consulta, Actualización, Eliminación y Autoincremento)

##### Inserción en bucket `NONE` (esquema libre)
```sql
INSERT BUCKET Persona {"id": 1, "name": "aristides"}
INSERT BUCKET Persona {"apellido": "Perez", "pais": "Panama"}
```

##### Inserción con validación `DEFINED` y campo `AUTO_INCREMENT`
```sql
-- Al omitir 'codigo', el motor autogenera secuencialmente 1, 2, 3...
INSERT BUCKET Pais {"name": "Panama", "siglas": "PA"}
INSERT BUCKET Pais {"name": "Costa Rica", "siglas": "CR"}

-- Si falta un atributo obligatorio NOT_NULL, el motor rechaza la escritura con [VALIDATION ALERT]
INSERT BUCKET Pais {"name": "Colombia"}
```

##### CRUD completo desde `JettraStoreDriver`
```java
// Insertar (autogenera 'codigo' si existe índice AUTO_INCREMENT)
String id = client.upsertBucketRecord("comercial_db", "JAVA_RECORD", "Pais", "pa-1",
        new LinkedHashMap<>(Map.of("name", "Panama", "siglas", "PA")));

// Actualizar
client.upsertBucketRecord("comercial_db", "JAVA_RECORD", "Pais", "pa-1",
        new LinkedHashMap<>(Map.of("codigo", 1L, "name", "República de Panamá", "siglas", "PA")));

// Eliminar (actualiza automáticamente los índices del bucket)
client.deleteBucketRecord("comercial_db", "JAVA_RECORD", "Pais", "pa-1");
```

---

#### 2.6.4 Administración de Índices (Estándar, Numéricos y Autoincrementables)

JettraStore soporta índices `BTREE`, `HASH`, `SPARSE`, **`NUMERIC`** (enteros/decimales con consultas exactas y por rango $O(\log N)$) y **`AUTO_INCREMENT`** (secuencia atómica persistida en `<db>_sequences.json` y `<db>_indexes.json`, inmune a reinicios y failover).

##### Desde `JettraStoreShell`
```sql
-- Crear índice autoincrementable (único automáticamente)
CREATE BUCKET INDEX idx_pais_codigo ON Pais (codigo) TYPE AUTO_INCREMENT

-- Crear índice numérico para búsquedas exactas y por rango
CREATE BUCKET INDEX idx_prod_precio ON productos (precio) TYPE NUMERIC

-- Listar índices del bucket (incluye secuencia actual seq=N para AUTO_INCREMENT)
SHOW BUCKET INDEXES Pais
SHOW BUCKET INDEXES productos

-- Consultar por rango numérico inclusivo [min, max]
FIND NUMERIC productos precio 10.0 50.0

-- Eliminar índice
DROP BUCKET INDEX idx_prod_precio
```

##### Desde `JettraStoreDriver`
```java
client.createAutoIncrementIndex("comercial_db", "Pais", "idx_pais_codigo", "codigo");
client.createNumericIndex("comercial_db", "productos", "idx_prod_precio", "precio", false);

Set<String> idsEnRango = client.findIdsByNumericRange("comercial_db", "productos", "precio", 10.0, 50.0);
long secuenciaActual = client.getAutoIncrementCurrentValue("comercial_db", "Pais", "codigo");
client.dropBucketIndex("comercial_db", "idx_prod_precio");
```


### 2.7 Administración Avanzada de Buckets e Índices desde `JettraStoreShell` (RF-09)

Desde la consola interactiva **JettraStoreShell** es posible administrar el ciclo de vida completo de **Buckets** (tanto con estructura `DEFINED` como sin estructura `NONE`) y de **Índices** asociados a cada Bucket (incluyendo índices numéricos `NUMERIC` y autoincrementables `AUTO_INCREMENT`).

#### 1. Comandos de Buckets en `JettraStoreShell`

| Operación | Sintaxis | Descripción |
| :--- | :--- | :--- |
| **Crear Bucket** | `CREATE BUCKET <nombre> [ENGINE <engine>] [STRUCTURE NONE\|DEFINED <json_atributos>]` | Crea un bucket dentro del Engine (`DOCUMENT`, `JAVA_RECORD`, `KEY_VALUE`, `VECTOR`, `GRAPH`, `TIMESERIES`, `COLUMNAR`, `GEOSPATIAL`) con esquema libre (`NONE`) o estricto (`DEFINED`). |
| **Listar Buckets** | `SHOW BUCKETS` | Lista todos los buckets creados en la base de datos activa. |
| **Inspeccionar Estructura** | `DESCRIBE BUCKET <nombre>` / `SHOW BUCKET SCHEMA <nombre>` | Muestra el Engine, modo (`NONE`/`DEFINED`), atributos/reglas e índices del bucket. |
| **Insertar Registro** | `INSERT BUCKET <nombre> [ID <customId>] <json>` | Inserta y valida el registro contra la estructura del bucket (autogenerando `JettraId` si se omite `ID`). |
| **Eliminar Bucket** | `DROP BUCKET <nombre> [ENGINE <engine>]` | Elimina el bucket y sus metadatos de la base de datos activa. |

#### 2. Comandos de Índices sobre Buckets en `JettraStoreShell`

| Operación | Sintaxis | Descripción |
| :--- | :--- | :--- |
| **Crear Índice** | `CREATE BUCKET INDEX <nombre> ON <bucket> (<campo>) [TYPE BTREE\|HASH\|NUMERIC\|AUTO_INCREMENT\|SPARSE] [UNIQUE]` | Crea un índice sobre un bucket concreto. `AUTO_INCREMENT` fuerza unicidad y mantiene secuencia automática. |
| **Listar Índices** | `SHOW BUCKET INDEXES <bucket>` | Lista los índices asociados al bucket indicando campo, tipo, unicidad y entradas. |
| **Eliminar Índice** | `DROP BUCKET INDEX <nombre>` | Elimina el índice especificado de la base de datos activa. |

#### 3. Ejemplos Prácticos Paso a Paso

##### Escenario A: Bucket con estructura `DEFINED`, índices `AUTO_INCREMENT` y `NUMERIC`
```sql
CREATE DATABASE comercio_db
USE comercio_db

-- 1. Crear Bucket con estructura DEFINED en el Engine DOCUMENT
CREATE BUCKET Productos ENGINE DOCUMENT STRUCTURE DEFINED [{"atribute_name":"codigo","type_atribute":"Long","jettra_rules":"AUTO_INCREMENT","description":"Código secuencial"},{"atribute_name":"nombre","type_atribute":"String","jettra_rules":"NOT_NULL","description":"Nombre"},{"atribute_name":"precio","type_atribute":"Double","jettra_rules":"POSITIVE","description":"Precio unitario"}]
-- Salida esperada:
-- [SUCCESS] Bucket 'Productos' creado en DB 'comercio_db' | Engine: DOCUMENT | Estructura: DEFINED (3 atributo(s)).

-- 2. Crear índice autoincrementable y numérico sobre el Bucket Productos
CREATE BUCKET INDEX idx_prod_codigo ON Productos (codigo) TYPE AUTO_INCREMENT UNIQUE
CREATE BUCKET INDEX idx_prod_precio ON Productos (precio) TYPE NUMERIC

-- 3. Inspeccionar esquema e índices del Bucket
DESCRIBE BUCKET Productos
SHOW BUCKET INDEXES Productos

-- 4. Insertar registro válido (omite codigo para autogeneración secuencial y genera JettraId)
INSERT BUCKET Productos {"nombre":"Teclado Mecánico","precio":89.50}
-- Salida esperada:
-- [SUCCESS] Registro con JettraId '<32-hex>' insertado y validado en bucket 'Productos' (DOCUMENT).

-- 5. Intentar insertar registro inválido (precio negativo viola POSITIVE)
INSERT BUCKET Productos {"nombre":"Mouse","precio":-10.0}
-- Salida esperada:
-- [VALIDATION ALERT] Registro rechazado por estructura del bucket 'Productos': ...
```

##### Escenario B: Bucket sin estructura (`NONE`) y limpieza
```sql
-- 1. Crear Bucket flexible sin esquema fijo
CREATE BUCKET NotasLibres ENGINE DOCUMENT STRUCTURE NONE
-- Salida esperada:
-- [SUCCESS] Bucket 'NotasLibres' creado en DB 'comercio_db' | Engine: DOCUMENT | Estructura: NONE (0 atributo(s)).

-- 2. Insertar cualquier JSON libre (con o sin ID manual)
INSERT BUCKET NotasLibres {"titulo":"Recordatorio","prioridad":1,"tags":["urgente","ops"]}
INSERT BUCKET NotasLibres ID NOTA-01 {"contenido":"Nota con ID manual"}

-- 3. Eliminar índice o bucket cuando ya no se requieran
DROP BUCKET INDEX idx_prod_precio
DROP BUCKET NotasLibres ENGINE DOCUMENT
```


---

## 3. Seguridad, Supervisión (`JettraPolice`), Backup y Resiliencia

### 3.1 Seguridad Estricta: Autenticación, Superusuario y `JettraJWT`

#### 3.1.1 Superusuario Administrativo por Defecto (`admin` / `admin-jettra`)

Al inicializar una instancia o clúster de `JettraStore` por primera vez, el sistema provisiona de manera obligatoria la cuenta del superusuario con las siguientes credenciales exactas:
* **Username:** `admin`
* **Password:** `admin-jettra`
* **Rol:** `SUPER_ADMIN`
* **Privilegios:** Control total absoluto e irrestricto sobre bases de datos, engines, cluster management, backup/restore y seguridad.

> [!CAUTION]
> **Recomendación de Seguridad Crítica:**
> Por motivos de seguridad operativa, se recomienda enfáticamente modificar la contraseña predeterminada tras el primer inicio de sesión mediante el comando `ALTER USER admin IDENTIFIED BY '<nueva-clave-segura>'` en `JettraStoreShell` o a través del panel de seguridad en `JettraStoreFX`.

#### 3.1.2 Inviolabilidad y Jerarquía Máxima del Superusuario

1. El usuario `admin` posee la máxima prioridad en el sistema.
2. Ningún otro usuario, independientemente de sus privilegios asignados (`DB_ADMIN`, `OPERATOR`, `DEVELOPER`), tiene autorización para modificar, revocar, degradar roles o eliminar la cuenta `admin`.
3. Cualquier intento de ejecutar un comando de alteración sobre `admin` por parte de una sesión secundaria genera una excepción de seguridad inmediata `JettraSecurityException("Security violation: Superuser privileges cannot be altered by secondary users")` y emite una alerta crítica a través de `JettraPolice`.

#### 3.1.3 Arquitectura de Tokens `JettraJWT`

Toda solicitud entrante debe acompañarse de un token de cabecera `Authorization: JettraJWT <token>`.
* **Firma Criptográfica:** Algoritmo Ed25519 con claves rotadas periódicamente en memoria o HMAC-SHA512.
* **Estructura del Payload:**
```json
{
  "sub": "admin",
  "role": "SUPER_ADMIN",
  "cluster_id": "jettra-cluster-01",
  "permissions": ["*"],
  "iat": 1759140000,
  "exp": 1759226400,
  "jti": "d3b07384-d113-4f9e-bc22-e0f3e2b260d8"
}
```


### 3.2 Componente de Supervisión Preventiva: `JettraPolice`

#### 3.2.1 Ciclo de Vida del Daemon Autónomo

`JettraPolice` es un componente de supervisión preventiva que opera como un hilo demonio (*daemon thread*) de muy baja prioridad y bajo consumo computacional ($< 0.5\%$ de CPU):
* **Frecuencia de Muestreo:** Cada $500\text{ ms}$ sondea el estado de los descriptores de archivos `.jettra`, el avance de los punteros WAL, los buffers de memoria Panama y la latencia de red de los canales Raft.
* **Detección de Anomalías:** Emplea el motor `jettraRules` para evaluar condiciones de riesgo antes de que se manifiesten en fallos.

#### 3.2.2 Reglas Preventivas y Acciones Mitigadoras

1. **Prevención de Agotamiento de Espacio en Disco:** Si el directorio físico de almacenamiento configurado supera el $90\%$ de capacidad, `JettraPolice` activa automáticamente la compactación forzada de niveles SSTable y depuración de registros marcados con *tombstones*.
2. **Mitigación de Saturación de RAM:** Si la memoria del nodo alcanza el $75\%$, `JettraPolice` alerta a los subsistemas de clúster para pre-calentar los sockets de transferencia de anillo. Al alcanzar el $85\%$, ordena formalmente el desbordamiento de las MemTables hacia los nodos secundarios.
3. **Control de Intrusiones:** Detecta intentos reiterados de autenticación fallida o intentos ilegales de alteración del usuario `admin`, bloqueando las direcciones IP a nivel de socket de red.

#### 3.2.3 Activación y Configuración (`jettrapolice.active`)

El componente se controla de forma transparente en `microprofile-config.properties`:
```properties
# Habilitación del agente supervisor JettraPolice
jettrapolice.active = true
jettrapolice.interval.ms = 500
jettrapolice.ram.warning.threshold = 75
jettrapolice.ram.critical.threshold = 85
jettrapolice.auto.pagination.enabled = true
jettrapolice.max.safe.batch.size = 100
```

#### 3.2.4 Supervisión Predictiva de Heap y Prevención Autónoma Anti-OOM

Para evitar que una consulta masiva (e.g. `SELECT * FROM clientes` con 200,000 filas o escaneos de 1,000,000 de facturas) desborde el montículo de la JVM (`OutOfMemoryError: Java heap space`), `JettraPolice` incorpora el método predictivo **`evaluateHeapSafety(...)`**:

1. **Auditoría Predictiva de Memoria:**
   * Mide en tiempo real la memoria Heap disponible ($\text{maxMemory} - (\text{totalMemory} - \text{freeMemory})$).
   * Calcula el porcentaje de saturación actual del Heap y proyecta los bytes necesarios según los registros solicitados:
     $$\text{estimatedBytes} = \text{recordsToLoad} \times \max(\text{avgRecordSizeBytes}, 384\text{ bytes})$$
2. **Acción Forzosa `AUTO_PAGINATE_LAZY`:**
   * Si la consulta no tiene límite o los bytes estimados superan el $20\%$ de la memoria disponible, o la saturación del Heap supera el $75\%$, JettraPolice interviene y **fuerza paginación automática**:
   * Calcula un tamaño de página seguro adaptativo asignando a lo sumo el $2\%$ de la memoria disponible restante.
   * Emite la alerta `HEAP_EXHAUSTION_PREVENTED` hacia el clúster y la interfaz 3D.
3. **Distribución de Carga con `LazyPagedCursor`:**
   * Permite iterar colecciones gigantescas bloque por bloque, posibilitando que el recolector de basura (ZGC) limpie cada bloque procesado con complejidad de memoria $O(1)$.


El componente se controla de forma transparente en `microprofile-config.properties`:
```properties
# Habilitación del agente supervisor JettraPolice
jettrapolice.active = true

# Intervalo de sondeo en milisegundos
jettrapolice.interval.ms = 500

# Umbral de advertencia de memoria RAM (porcentaje)
jettrapolice.ram.warning.threshold = 75
```

#### 3.2.5 Protocolo de Streaming por Chunks y Metadatos de Notificación (Sentinel)

Para evitar la saturación de memoria (*Heap Space*) cuando clientes o interfaces gráficas ejecutan operaciones masivas sobre colecciones de gran tamaño (e.g., `findAll()`, consultas JQL no restringidas o sentencias `SELECT *` sin cláusula `LIMIT`), `JettraStore` implementa un protocolo de comunicación basado en **Streaming por Chunks + Metadatos de Notificación de Sentinel**.

##### 3.2.5.1 Estructura de Metadatos: `JettraPoliceNotification`
Cuando el algoritmo predictivo de `JettraPolice` determina que una lectura masiva amenaza la estabilidad del Heap, genera un registro inmutable `JettraPoliceNotification` con los detalles diagnósticos de la intervención:
* `operation`: Identificador de la consulta en ejecución (ej. `SQL_SELECT`, `DOCUMENT_STREAM_ALL`).
* `targetBucket`: Nombre del bucket evaluado.
* `estimatedTotalRecords`: Cantidad total de registros presentes en el bucket.
* `safeBatchSize`: Tamaño de lote seguro calculado adaptativamente (ej. 100 registros por lote).
* `heapUsagePercent`: Porcentaje de saturación del Heap JVM al momento de la intervención.
* `availableMemoryMb`: Memoria disponible restante en Megabytes.
* `warningMessage`: Razón explícita y advertencia técnica del Sentinel.
* `timestamp`: Marca temporal instantánea de la activación.
* `forcedLazyPagination`: Bandera booleana que confirma que la paginación defensiva fue forzada de forma autónoma.

##### 3.2.5.2 Flujo Continuo: `StreamResponse<T>`
En el núcleo del motor (`DocumentEngine.streamAll()`, `JettraDatabase.streamBucket()`), los datos se leen y transmiten mediante `StreamResponse<T>`:
1. **Partición en Bloques Seguros:** La consulta se fragmenta en lotes de tamaño seguro (por defecto 100 registros).
2. **Liberación Iterativa para Garbage Collector (GC):** Cada chunk procesado es vaciado y dereferenciado de inmediato al iterar (`forEachChunk()`), permitiendo al recolector de basura (ZGC Generational en Java 25) recuperar memoria entre lote y lote sin retener la totalidad de los datos en el Heap.
3. **Entrega Transparente:** Provee adaptadores para iteración por lotes (`forEachChunk()`), iteración elemento a elemento (`forEachRecord()`), acumulación segura (`collectAll()`) y Streams de Java 25 (`stream()`).

```java
// Ejemplo de consumo en servidor o extensiones internas
try (StreamResponse<Map<String, Object>> stream = database.streamBucket("clientes", 10000)) {
    if (stream.isSentinelActivated()) {
        System.out.println("Sentinel activo: Lote seguro de " + stream.getSafeBatchSize() + " registros.");
    }
    stream.forEachChunk(chunk -> {
        // Procesa el lote de registros de forma aislada
        procesarLote(chunk);
        // Al terminar la lambda, el chunk queda libre para recolección inmediata por el GC
    });
}
```

##### 3.2.5.3 Sistema Desacoplado de Eventos: `JettraPoliceEventListener`
Para permitir que cualquier cliente gráfico (`JettraStoreFX`), consola de comandos (`JettraStoreShell`) o aplicación de negocio reciba notificaciones inmediatas del Sentinel sin alterar las firmas existentes de sus llamadas (`findAll()`, `sql()`, `jql()`), el driver (`JettraStoreDriver`) expone una interfaz funcional desacoplada:

```java
package io.jettra.driver.listener;

import io.jettra.store.police.JettraPoliceNotification;

@FunctionalInterface
public interface JettraPoliceEventListener {
    void onSentinelActivated(JettraPoliceNotification notification);
}
```

##### 3.2.5.4 Ejemplo Completo de Referencia en `JettraStoreExample`

El proyecto de ejemplos oficial `JettraStoreExample` incluye una demostración integral implementada en la clase **`io.jettra.examples.store.police.AntiOomStreamingSentinelExample`**, accesible mediante `JettraStoreExampleApp`:

```java
package io.jettra.examples.store.police;

import io.jettra.driver.listener.JettraPoliceEventListener;
import io.jettra.examples.store.driver.JettraDriver;
import io.jettra.examples.store.util.ConsoleColor;
import io.jettra.store.core.StorageMode;
import io.jettra.store.core.StreamResponse;
import io.jettra.store.engine.models.DocumentEngine;
import io.jettra.store.engine.query.JettraSQLProcessor;
import io.jettra.store.police.JettraPoliceNotification;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class AntiOomStreamingSentinelExample {

    public static void run(JettraDriver driver) {
        ConsoleColor.printHeader("13. PROTECCIÓN ANTI-OOM: SENTINEL, STREAMING POR CHUNKS Y LISTENERS");

        String dbName = "streaming_sentinel_db";
        driver.getDatabase(dbName, StorageMode.JVM_RAM);

        // 1. Registro del Listener Desacoplado
        AtomicBoolean sentinelNotified = new AtomicBoolean(false);
        AtomicReference<JettraPoliceNotification> lastNotifRef = new AtomicReference<>();

        JettraPoliceEventListener listener = notification -> {
            sentinelNotified.set(true);
            lastNotifRef.set(notification);
            System.out.printf("🛡️ [SENTINEL ACTIVADO] Operación: %s | Bucket: %s%n",
                notification.operation(), notification.targetBucket());
            System.out.printf("   Lote seguro forzado: %d | Heap: %.1f%% | RAM libre: %d MB%n",
                notification.safeBatchSize(), notification.heapUsagePercent(), notification.availableMemoryMb());
        };

        driver.addPoliceEventListener(listener);

        // 2. Poblado de colección masiva de prueba (500 documentos)
        DocumentEngine catalog = driver.getDocumentEngine(dbName, "catalogo_masivo");
        for (int i = 1; i <= 500; i++) {
            catalog.insert("item_" + i, Map.of(
                "sku", "SKU-2026-" + i,
                "nombre", "Sensor Industrial Modelo #" + i,
                "precio", 49.99 + (i * 0.5),
                "stock", i * 10
            ));
        }

        // 3. Streaming por Chunks Seguro (StreamResponse<T>)
        try (StreamResponse<Map<String, Object>> stream = driver.streamFindAll(dbName, "catalogo_masivo")) {
            System.out.printf("Batch Seguro: %d | Sentinel Activo: %b%n",
                stream.getSafeBatchSize(), stream.isSentinelActivated());

            AtomicInteger chunkNum = new AtomicInteger(1);
            // forEachChunk libera explícitamente cada lote para el Garbage Collector
            stream.forEachChunk(chunk -> {
                System.out.printf("  • Chunk #%02d recibido con %d registros.%n",
                    chunkNum.getAndIncrement(), chunk.size());
            });
        }

        // 4. Consumo Transparente mediante findAll() sin alterar firmas
        List<Map<String, Object>> all = driver.findAll(dbName, "catalogo_masivo");
        System.out.println("driver.findAll() recuperó: " + all.size() + " registros.");

        // 5. Activación Automática de Sentinel en Consultas SQL no acotadas
        JettraSQLProcessor.QueryResult sqlRes = driver.sql(dbName, "SELECT * FROM catalogo_masivo");
        System.out.println("SQL Diagnóstico: " + sqlRes.message());
        System.out.println("Intervención Sentinel Confirmada: " + sentinelNotified.get());

        // Limpieza del listener
        driver.removePoliceEventListener(listener);
    }
}
```

##### 3.2.5.5 Impacto en la Arquitectura de Clientes UX
* **En `JettraStoreShell` (CLI):** Al detectar la notificación de Sentinel, imprime un marco de alerta con el porcentaje de saturación del Heap y la memoria restante, y renderiza los datos progresivamente por bloques para evitar saturar el búfer de la terminal.
* **En `JettraStoreFX` (GUI):** Captura el evento desacoplado para desplegar un Toast flotante animado (`FadeTransition`), actualiza la barra de estado en ámbar y alimenta la `TableView` por bloques de 50 registros para mantener la interfaz a 60 fps sin microcongelamientos.


### 3.3 Capacidades Nativas de Backup y Restore

#### 3.3.1 Procedimiento de Respaldo Hot-Snapshot

`JettraStore` permite realizar copias de seguridad consistentes en caliente sin detener el motor:
1. **Flushing Inmediato:** Se fuerza la congelación de la MemTable activa hacia un archivo SSTable inmutable `.jettra`.
2. **Creación de Hard-Links / Copia Directa:** Se genera un snapshot atómico en la ruta indicada mediante transferencias directas de bloques off-heap.
3. **Copia de Metadatos:** Se genera un archivo de manifiesto criptográfico `backup_manifest.jettra` con los hashes SHA-256 de todas las tablas e índices.

**Ejemplo mediante Shell CLI:**
```text
JettraStore> BACKUP DATABASE corporate_db TO '/backup/corporate_db_20261015.jettra_bak';
[SUCCESS] Snapshot created in 42ms. 14 SSTables and WAL flushed safely.
```

#### 3.3.2 Procedimiento de Restauración Consistente

El proceso de restauración valida la integridad de cada archivo `.jettra` antes de reabrir el motor:
1. Verificación de suma de comprobación `CRC64_FOOTER` de cada segmento.
2. Comprobación de consistencia del log Raft.
3. Reindexación automática de índices secundarios dispersos.

**Ejemplo mediante Shell CLI:**
```text
JettraStore> RESTORE DATABASE corporate_db FROM '/backup/corporate_db_20261015.jettra_bak';
[SUCCESS] Database 'corporate_db' restored successfully. Ready for transactions.
```


### 3.4 Métricas de Rendimiento y Microbenchmarking con JMH

#### 3.4.1 Integración de Java Microbenchmark Harness (JMH)

`JettraStore` incorpora clases de microbenchmark integradas con **JMH** para auditar el rendimiento en tiempo real y validar que no existan regresiones de rendimiento:
* Medición de latencia de escritura en `NativeMemTableSegment` (en nanosegundos).
* Rendimiento de lectura con Bloom Filter en archivos `.jettra`.
* Costo de resolución de referencias cruzadas Lazy vs Eager.
* Deserialización de vectores con operaciones SIMD de la Vector API de Java.

#### 3.4.2 Activación y Control (`jmh.metrics.active`)

Las métricas internas de microbenchmarking se activan o desactivan en tiempo de ejecución o compilación mediante la propiedad:
```properties
# Activa el recolector de métricas de precisión nanométrica JMH
jmh.metrics.active = true
```
Cuando se desactiva (`false`), el compilador JIT elimina los puntos de control de medición mediante *dead-code elimination*, asegurando cero impacto de sobrecarga (*zero runtime overhead*).


### 3.5 Ecosistema de Herramientas Avanzadas y Resiliencia de Plataforma (`JettraStoreMeter`, `JettraStorePoliceFX`, `JettraStoreFX`, `JettraGarbageCollector`)

#### 3.5.1 `JettraStoreMeter`: Pruebas de Estrés Concurrente Automatizadas con Maven

El módulo [`JettraStoreMeter`](file:///home/avbravo/NetBeansProjects/jettrastack_local/jettrastoreworkspace/JettraStoreMeter) proporciona un motor de pruebas de carga y estrés integrado directamente en el ciclo de vida de Maven (`mvn test -pl JettraStoreMeter`):

* **Escenarios Masivos Concurrente de Usuarios Virtuales:**
  * **25 Usuarios Simultáneos:** Carga base continua de consultas y validaciones sobre la base `example_factura_db`.
  * **50 Usuarios Simultáneos:** Carga media con mezcla de lecturas por clave primaria y consultas por índices secundarios.
  * **100 Usuarios Simultáneos:** Alta saturación transaccional con escrituras concurrentes e indexación HASH/BTREE.
  * **500 Usuarios Simultáneos:** Prueba extrema de saturación impulsada por **Virtual Threads de Java 25**, logrando tasas superiores a **420,000 operaciones por segundo** con $0\%$ de tasa de error.
* **Integración CI/CD:** Ejecutable desde la línea de comandos sin dependencias externas:
  ```bash
  mvn test -pl JettraStoreMeter -Dtest=JettraStoreMeterTest
  ```

---

#### 3.5.2 `JettraStorePoliceFX`: Plano Cartesiano en Primer Plano y Malla de Entidades Autónomas 3D

[`JettraStorePoliceFX`](file:///home/avbravo/NetBeansProjects/jettrastack_local/jettrastoreworkspace/JettraStorePoliceFX) es la consola de visualización dimensional y supervisión en tiempo real del motor `JettraPolice`:

* **Plano Cartesiano en Primer Plano (*Foreground Cartesian Plane*):** La cuadrícula espacial $XYZ$ se renderiza con prioridad visual frontal, destacando los 4 cuadrantes principales mediante colores de alto contraste cian, magenta y ámbar.
* **Malla de Entidades Autónomas (`AutonomousEntityMesh`):** Las entidades tridimensionales que representan bases de datos, buckets y particiones se mueven de manera autónoma y continua a través de fórmulas cinemáticas tridimensionales:
  * Curvas armónicas de Lissajous en el espacio 3D.
  * Órbitas elípticas con precesión giroscópica.
  * Barredores axiales de saturación de memoria.
  * Lemniscatas tridimensionales de sincronización Raft.
* **Radar Dinámico 3D y Panel HUD:** Haz de radar giratorio continuo que rastrea coordenadas $(X, Y, Z)$ en vivo e informa instantáneamente de posibles desviaciones o anomalías detectadas por `JettraPolice`.

---

#### 3.5.3 `JettraStoreFX`: Visualización 3D Cibernética, Replicación Raft y Tarjetas Holográficas

[`JettraStoreFX`](file:///home/avbravo/NetBeansProjects/jettrastack_local/jettrastoreworkspace/JettraStoreFX) provee la consola de administración visual de `JettraStore`:

* **Estética 3D Cyberpunk / Glassmorphism:**
  * Navegación 3D orbital con control interactivo mediante ratón (giro con arrastre y zoom con rueda).
  * Nodos de clúster renderizados como prismas holográficos 3D iluminados según su estado de salud (verde esmeralda = activo, ámbar = sincronizando, rojo = degradado).
  * Anillos holográficos de energía pulsantes alrededor de los nodos líderes y seguidores.
  * Sistema de partículas tridimensional continuo a 60 FPS que simula en tiempo real el tráfico de replicación Raft entre el nodo principal y los nodos secundarios.
* **Controles HUD 3D Reactivos:** Botones con relieve táctil 3D, sombras dinámicas y tarjetas de información translúcidas (*glassmorphism*) para telemetría de memoria Panama y estado del clúster.

---

#### 3.5.4 Recolector de Basura Autónomo (`JettraGarbageCollector`) y Cierre Limpio de Recursos (`AutoCloseable`)

* **Prevención del Error `NoClassDefFoundError: StorageMetrics`:** En entornos de ejecución Maven (como `exec-maven-plugin`), cuando el proceso principal concluye, el ClassLoader de Maven se destruye mientras que los Virtual Threads de fondo pueden intentar resolver clases tardíamente. Para prevenir fallos en `Jettra-Autonomous-GC`:
  1. Se implementó la precarga forzada de `StorageMetrics.class` durante la inicialización estática del recolector.
  2. Se vincula explícitamente el `ContextClassLoader` del hilo virtual al cargador de clases principal de `JettraStore`.
  3. Se encapsulan las rutinas de recolección en un bloque `catch (Throwable)` que detecta la descarga del ClassLoader y finaliza el hilo de manera limpia y silenciosa.
* **Patrón `AutoCloseable` en Cadena:** La clase maestra `JettraDatabase` implementa formalmente `AutoCloseable`:
  * Al cerrarse la base de datos o desconectarse el cliente `JettraClient`, se cierra en cascada el motor `JettraMemoryEngine`, liberando de forma segura los `Arena` y `MemorySegment` de Panama FFM.
  * Se detienen los Virtual Threads demonio de recolección de memoria (`stopBackgroundCollector()`) y se sincronizan los segmentos WAL pendientes con `fsync` inmediato en disco.


---

## 4. Clúster Raft, Replicación y Distribución de Nodos

### 4.1 Topología de Clúster de 3 Nodos y Consenso Raft

#### 4.1.1 Configuración de Nodos (Líder y Secundarios)

`JettraStore` opera de forma estándar sobre un clúster de tres nodos identificados de forma única:
* **Nodo 1 (Líder Primario):** Coordina transacciones distribuidas, lidera el quórum Raft y atiende escrituras prioritarias.
* **Nodo 2 (Secundario / Seguidor 1):** Mantiene réplica activa del log Raft, listo para asumir el liderazgo en $< 150\text{ ms}$ en caso de desconexión del líder.
* **Nodo 3 (Secundario / Seguidor 2):** Garantiza la formación de quórum de mayoría simple ($N/2 + 1 = 2$) y provee capacidad elástica para el desbordamiento en anillo.

#### 4.1.2 Canales Raft Sin Bloqueo con Virtual Threads y `jettraGRPC`

* **Virtual Threads por Conexión:** Cada flujo de replicación y latido Raft (*Heartbeat*) se procesa en un Virtual Thread independiente de la JVM, permitiendo millones de transacciones por segundo sin saturar el pool de hilos de la plataforma del sistema operativo.
* **Protocolo `jettraGRPC`:** Implementación gRPC de alto rendimiento optimizada para serialización binaria directa sobre archivos `.jettra`. Todas las tramas están firmadas criptográficamente con tokens de sesión **`JettraJWT`**.

#### 4.1.3 Replicación y Distribución Continua de Registros

En una arquitectura de datos distribuida, replicar únicamente la creación o metadatos de la base de datos es insuficiente: los nodos secundarios (`SECONDARY`) deben mantener una copia exacta en tiempo real tanto del estado histórico como del flujo continuo de operaciones de escritura.

`JettraStore` implementa un canal de sincronización dual:

1. **Distribución Inicial y Snapshots (`clusterDistributed`):**
   * Cuando se invoca `clusterDistributed(dbName)` o `clusterDistributedAll()`, el nodo primario serializa en disco y emite una trama binaria `TYPE_DATABASE_SNAPSHOT` (0x03) hacia cada nodo secundario configurado.
   * El nodo secundario recibe la carga de la base de datos, inicializa los subdirectorios locales de almacenamiento (e.g. `/jettra/node-2/dbName/`) e invoca `loadFromDisk()` mediante los métodos de aplicación de réplica (`applyReplicatedPut`, `applyReplicatedClear`), garantizando que los datos existentes se carguen en memoria sin violar el estado de solo lectura del seguidor.

2. **Replicación Continua de Mutaciones en Tiempo Real:**
   * Cualquier inserción, actualización o eliminación en `JettraDatabase` (tanto en `DocumentEngine` mediante `onDocumentInsert`/`onDocumentDelete`, como en `KeyValueEngine` mediante `onKeyValuePut`/`onKeyValueDelete`) genera inmediatamente una trama binaria Raft:
     * `TYPE_PUT_RECORD` (`0x10`): Contiene `dbName`, `engineType`, `key`, `value` y `metadata`.
     * `TYPE_DELETE_RECORD` (`0x11`): Contiene `dbName`, `engineType` y `key`.
   * El cliente de transporte `JettraClusterReplicationClient` emite de forma asíncrona no bloqueante (mediante Virtual Threads) estas tramas a todos los nodos secundarios activos.
   * Al ser procesadas en el nodo secundario por `JettraClusterTransportServer`, este actualiza la memoria del motor correspondiente y sus índices de búsqueda sin requerir recargar desde el disco.

#### 4.1.4 Protocolo de Failover y Elección Automática de Primario

La alta disponibilidad de `JettraStore` se basa en la autodetección de fallos y un protocolo de sucesión determinista:

1. **Detección Inmediata de Parada Limpia (`Graceful Shutdown`):**
   * Al invocarse `server.stop()`, el nodo emite una trama de control `TYPE_NODE_STOPPING` (`0x12`) a través del transporte del clúster y publica un evento `NODE_STOPPED` en el bus de eventos en vivo.
   * Si el nodo que se detiene era el `PRIMARY`, este mensaje desencadena de inmediato el procedimiento de failover en los nodos secundarios restantes sin esperar la expiración de temporizadores.

2. **Detección por Temporizador de Latidos (`Heartbeat Watchdog`):**
   * El nodo primario transmite latidos periódicos (`TYPE_HEARTBEAT` / `0x01`) cada **500 ms** hacia los secundarios.
   * Cada nodo secundario ejecuta un hilo centinela (*Failover Watchdog*) con un umbral de inactividad configurable de **1,500 ms** (`raft.heartbeat.timeout.ms`).
   * Si transcurre dicho lapso sin recibir latidos del nodo primario, el nodo secundario asume que el líder se encuentra caído o inaccesible e inicia la elección de liderazgo.

3. **Elección y Promoción Determinista:**
   * Los nodos secundarios activos evalúan la lista ordenada de identificadores de nodo (`nodeId`).
   * El nodo activo con el identificador menor elegible (por ejemplo, `node-02` en ausencia de `node-01`) se autoproclama de inmediato como el nuevo `PRIMARY`.
   * El nodo promovido cambia su rol a `ClusterNode.Role.PRIMARY`, asume el estado Raft `LEADER`, habilita el modo de escritura en sus bases de datos y notifica a la topología completa emitiendo una trama `TYPE_NEW_LEADER_PROMOTED` (`0x14`).
   * Todos los nodos secundarios supervivientes actualizan sus tablas de enrutamiento asignando al nuevo primario como destino de las operaciones de escritura.

4. **Notificación a Clientes y Servicios Periféricos:**
   * El nuevo primario propaga el evento `LEADER_PROMOTED` a todos los clientes conectados (`JettraStoreDriver`, `JettraStoreShell`, `JettraStorePolice3D`) a través del canal de eventos en tiempo real.
   * `JettraClient` adapta automáticamente su anillo de enrutamiento (*Dynamic Ring Engine*), redirigiendo las llamadas subsiguientes al nuevo líder sin interrupción del servicio para las aplicaciones consumidoras.

#### 4.1.5 Canal de Eventos en Tiempo Real y Streaming `cluster live`

Para proporcionar observabilidad integral del clúster en tiempo de ejecución, `JettraStore` integra el bus de eventos desacoplado **`JettraClusterEventBus`**:

* **Estructura del Evento (`ClusterLiveEvent`):**
  * `timestamp`: Milisegundos de época de alta resolución.
  * `type`: Tipo de evento (`NODE_ONLINE`, `NODE_OFFLINE`, `NODE_STOPPED`, `LEADER_ELECTION`, `LEADER_PROMOTED`, `DATABASE_DISTRIBUTED`, `RECORD_REPLICATED`, `DOCUMENT_REPLICATED`, `DOCUMENT_DELETED`).
  * `sourceNodeId` / `targetNodeId`: Nodos emisor y receptor involucrados en la acción.
  * `message`: Descripción legible de la operación en curso (e.g. *"Replicando documento doc_881 de facturas a node-02"*).
  * `details`: Metadatos auxiliares o serialización de claves afectadas.

* **Canal Server-Sent Events (SSE) y REST en HTTP:**
  * `GET /api/v1/cluster/events?limit=50`: Devuelve los últimos eventos registrados en el búfer circular en formato JSON estructurado.
  * `GET /api/v1/cluster/live`: Abre un flujo continuo en tiempo real (Content-Type: `text/event-stream`) permitiendo que cualquier cliente consuma instantáneamente los eventos a medida que ocurren.


### 4.2 Mecanismo de Distribución y Migración Integral de Bases de Datos (`Cluster-Distributed`)

JettraStore implementa un protocolo integral de distribución y migración de datos que garantiza una réplica exacta y consistente de todas las bases de datos y sus registros internos entre los nodos del clúster (Primario y Secundarios).

#### 4.2.1 Arquitectura del Proceso de Migración

Cuando se crea o distribuye una base de datos en el nodo `PRIMARY`:
1. **Generación del Snapshot Completo:** El servidor primario (`JettraStoreServer.getDatabaseSnapshotBytes(dbName)`) consolida tanto la configuración del esquema (`_meta.json`) como todas las colecciones y registros almacenados en memoria y disco.
2. **Difusión por Transporte Binario / Raft (`TYPE_DISTRIBUTE_DATABASE = 0x11`):** A través de `JettraClusterReplicationClient`, la trama binaria que contiene el nombre de la base de datos y el payload serializado es emitida hacia todos los nodos pares (`SECONDARY`).
3. **Persistencia y Recarga Atómica en Nodos Secundarios:** Al recibir la trama `0x11` o `0x01` (`TYPE_CREATE_DATABASE`), el nodo receptor (`JettraClusterTransportServer`):
   - Almacena atómicamente el payload binario en el archivo `<storagePath>/<dbName>/_meta.json`.
   - Inicializa la instancia `JettraDatabase` en modo seguidor.
   - Invoca `db.loadFromDisk()` / `db.loadUsingPanamaOffHeap()` para volcar todas las colecciones, documentos y registros a la memoria nativa Off-Heap mediante Project Panama FFM.
   - Reconstruye los índices B-Tree, Hash y geoespaciales en `JettraIndexManager`.

#### 4.2.2 Protección de Solo Lectura y Bypass de Ingesta Replicada

Los nodos secundarios operan con la política de **solo lectura (`assertWritable` bloquea mutaciones externas)**:
- Consultas externas (`INSERT`, `UPDATE`, `DELETE`) ejecutadas directamente por clientes contra un nodo secundario arrojan `UnsupportedOperationException("El nodo actual es secundario y opera en modo de solo lectura...")`.
- **Carga de Replicación Interna:** Para permitir que los nodos secundarios carguen los registros del snapshot sin violar la protección de solo lectura, `DocumentEngine` implementa los métodos internos `applyReplicatedClear()` y `applyReplicatedBatch(Map<String, Map<String, Object>> batch)`, permitiendo la inserción transparente de registros transferidos desde el primario.

#### 4.2.3 Protocolo de Transporte y Endpoints REST

| Endpoint / Operación | Método | Parámetros | Descripción |
| :--- | :--- | :--- | :--- |
| `/api/v1/cluster/distribute` | `POST` | `all=true` | Distribuye todas las bases de datos y sus registros hacia todos los nodos secundarios del clúster. |
| `/api/v1/cluster/distribute` | `POST` | `db=<nombre>` | Distribuye una base de datos específica con todos sus registros internos hacia los nodos secundarios. |
| `/api/v1/cluster/distribution-info` | `GET` | N/A | Retorna el reporte de topología en formato JSON (`ClusterNodeDistributionInfo`) con la lista y recuento de bases de datos por nodo. |
| Trama Binaria Raft | Frame `0x11` | `dbName` + `payload` | Difusión binaria de baja latencia vía TCP entre puertos de transporte gRPC/Raft del clúster. |

#### 4.2.4 Formato del Modelo `ClusterNodeDistributionInfo`

```json
[
  {
    "nodeId": "node-01",
    "ip": "192.168.60.243",
    "port": 50001,
    "role": "PRIMARY",
    "status": "ONLINE",
    "databaseCount": 3,
    "databases": ["example_factura_db", "samples_hospital_db", "samples_ambiental_db"]
  },
  {
    "nodeId": "node-02",
    "ip": "192.168.60.246",
    "port": 50001,
    "role": "SECONDARY",
    "status": "ONLINE",
    "databaseCount": 3,
    "databases": ["example_factura_db", "samples_hospital_db", "samples_ambiental_db"]
  }
]
```


### 4.3 Persistencia Garantizada en `jettra.storage.path`, Sincronización de `cluster.config` y Arranque Limpio

#### 4.3.1 Persistencia Directa en `jettra.storage.path` por Nodo
Cada nodo de `JettraStore` define su propia ruta de almacenamiento en `microprofile-config.properties` mediante `jettra.storage.path` (o mediante `JETTRA_STORAGE_PATH` / `-Djettra.storage.path` en contenedores Docker y Docker Compose):

```properties
jettra.storage.path = ~/jettra-storage-01/data
```

* Las propiedades `cluster.node.<N>.storage.path` fueron eliminadas de `cluster.config` para evitar colisiones entre nodos.
* Al crear una base de datos, un motor/bucket, un documento, un registro o un índice (ya sea vía API Java, REST, `JettraStoreShell` o `JettraStoreExplorer`), el nodo `PRIMARY` ejecuta inmediatamente `flushMemTable()` y `saveToDisk()` en su `jettra.storage.path` y replica la operación vía Raft hacia todos los nodos `SECONDARY`, que persisten los datos en su propio `jettra.storage.path`.

#### 4.3.2 Arranque Limpio sin Bases de Datos de Ejemplo Precargadas
Por defecto, `JettraStore` inicia **sin instalar automáticamente** bases de datos de muestra (`sample_*`, `samples_*`, `example_factura_db`). Las bases de ejemplo pueden instalarse o eliminarse bajo demanda desde el formulario `/examples` de **JettraStoreExplorer**, o activando explícitamente `-Djettra.samples.autoload=true` si se requiere en un entorno de demostración.

#### 4.3.3 Replicación Dinámica de `cluster-state.config` (Trama Raft `0x17`)
Cuando se añade o se expulsa un nodo desde **JettraStoreExplorer** o **JettraStoreShell**:
1. Se actualiza la topología consultando y sincronizando el estado del nodo `PRIMARY` (`cluster-state.config`).
2. Se transmite el nuevo archivo `cluster-state.config` mediante la trama binaria Raft `TYPE_SYNC_CLUSTER_CONFIG` (`0x17`) al nodo `PRIMARY` y a los nodos `SECONDARY`.
3. Cada nodo actualiza su `cluster-state.config` local dentro de `jettra.clusterstate.path`, refresca los *peers* en `DynamicRingEngine` y publica un evento en `JettraClusterEventBus` visible en tiempo real en `/map`.


### 4.4 Sincronización de Nuevos Nodos y Consistencia Zero-Downtime

#### 4.4.1 Mecanismo Técnico de Sincronización de Nuevos Nodos

Para garantizar convergencia automática sin detener nodos `SECONDARY` activos:

- **Conciliación de rol, idempotencia y anti-eco (`JettraClusterTransportServer`):**
  - **Anti Split-Brain:** Si un nodo recibe un `cluster.config` canónico donde otro nodo es `PRIMARY` y él mismo figura como `SECONDARY`, se concilia automáticamente a `SECONDARY` y refresca el latido del líder.
  - **Idempotencia estricta:** Si `writeClusterConfigAtomically(...)` detecta que el archivo ya es idéntico byte a byte y no hay peers nuevos, responde `ACK` de inmediato sin re-difundir ni re-sincronizar.
  - **Anti-Eco entre nodos:** El `PRIMARY` solo re-difunde `TYPE_SYNC_CLUSTER_CONFIG` cuando la orden proviene de un cliente de administración (`JettraStoreExplorer` / `JettraStoreShell`), nunca cuando el remitente es otro nodo miembro del clúster.
- **Coalescencia de sincronizaciones (`JettraStoreServer`):**
  - El método `triggerAsyncSynchronizeFromPrimary()` está protegido con `AtomicBoolean secondarySyncInProgress` para evitar apilar hilos de sincronización en los `SECONDARY`.
  - Deduplicación por peer (`activePeerDistributions`) en `distributeAllDatabasesToPeer(...)` para evitar múltiples replicaciones simultáneas hacia el mismo nodo nuevo.
  - Refresco de `lastLeaderHeartbeatTime` dentro de `applySyncedPeersToRuntime(...)` para evitar falsos timeouts de failover durante la reconfiguración del clúster.
- **Sincronización segura de disco (`JettraDatabase`):**
  - `loadFromDisk(Path)` es `synchronized`, evitando colisiones concurrentes (`Already closed`) al aplicar instantáneas de replicación.

**Aplicación en despliegues locales:**
1. Detén los nodos locales que estén ejecutándose si vas a sustituir el JAR (`node-01`, etc.).
2. Ejecuta `./script/create-nodes.sh` (o copia `JettraStore/target/JettraStore-1.0-SNAPSHOT-uber.jar` a cada directorio `~/jettra-node-01..04/`).
3. Inicia los nodos e incorpora `node-04` desde `JettraStoreExplorer` o `JettraStoreShell`: `cluster.config` y las bases de datos se sincronizarán sin detener ningún `SECONDARY`.

#### 4.4.2 Cambios de Membresía Zero-Downtime y Reconciliación sin Paradas
Al incorporar un nuevo nodo o remover un nodo detenido mediante `TYPE_SYNC_CLUSTER_CONFIG`:
- **Conciliación de rol (Anti Split-Brain):** Si un nodo recién incorporado inició aislado como `PRIMARY`, al recibir el `cluster.config` canónico donde figura como `SECONDARY` se degrada automáticamente a `SECONDARY` sin detenerse.
- **Idempotencia estricta y Anti-Eco:** Si el archivo `cluster.config` no presenta diferencias respecto al ya persistido, no se re-difunden tramas ni se relanzan sincronizaciones; el `PRIMARY` nunca rebota actualizaciones originadas en otro nodo miembro.
- **Coalescencia de sincronización:** Los nodos `SECONDARY` utilizan `triggerAsyncSynchronizeFromPrimary()` y `loadFromDisk` sincronizado para converger bases de datos y metadatos sin detener ningún nodo activo del clúster.


### 4.5 Gestión del Ciclo de Vida de Nodos y Verificación en Vivo desde `JettraStoreShell`

```sql
-- Ver topología real en vivo (invariante de líder único: nunca duplica PRIMARY/LEADER)
SHOW NODES

-- Añadir un nuevo nodo al clúster en caliente (zero-downtime, solo rol admin)
ADD NODE node-04 127.0.0.1 50004 SECONDARY 60004

-- Detener un nodo limpiamente (envía trama Raft LIFECYCLE_SHUTDOWN + fallback REST)
STOP NODE node-04

-- Reiniciar un nodo detenido (lanza ~/jettra-node-04/start-node.sh y sincroniza estado)
START NODE node-04

-- Remover un nodo (regla estricta: primero STOP NODE; luego REMOVE NODE)
STOP NODE node-04
REMOVE NODE node-04
```


---

## 5. Configuración del Sistema y Optimización de Recursos

### 5.1 Archivo `microprofile-config.properties` (Identidad del Nodo, Red, Estado Persistente y Parámetros del Motor)

JettraStore implementa una arquitectura de configuración limpia, moderna y libre de duplicidad alineada con **Eclipse MicroProfile Config 3.1** y **Jakarta EE**, separando con precisión:
1. **`microprofile-config.properties`:** Identifica el nodo local (`cluster.node.id`, `cluster.node.role`) y sus endpoints locales (`cluster.node.ip`, `cluster.node.grpc.port`, `cluster.node.rest.port`), define su ruta propia de almacenamiento físico (`jettra.storage.path`) y su directorio de estado de clúster (`jettra.clusterstate.path`), y configura todos los parámetros internos del motor (memoria Off-Heap Panama FFM, modo de almacenamiento por defecto `OFF_HEAP`, `JettraPolice`, índices, consultas, seguridad `JettraJWT` y arranque limpio sin bases de muestra).
2. **`cluster-state.config` (en `jettra.clusterstate.path`):** Fuente autoritativa y persistente de la topología viva del clúster (`PRIMARY`/`SECONDARY`, IPs, puertos gRPC/REST, estado `RUNNING`/`STOPPED`/`STANDBY` y `cluster.state.version`), replicada atómicamente desde el `PRIMARY` a todos los nodos `SECONDARY`.
3. **`cluster.config` / `cluster.conf` (opcional, exclusivo del `PRIMARY`):** Semilla estática de solo lectura que **únicamente el nodo `PRIMARY`** puede cargar de forma opcional al arrancar por primera vez (cuando aún no existe `cluster-state.config`) hacia `jettra.clusterstate.path`. Los nodos **`SECONDARY`** no utilizan ni requieren `cluster.config`: arrancan con sus propios `cluster.node.ip`, `cluster.node.grpc.port` y `cluster.node.rest.port` en modo `STANDBY` y reciben `cluster-state.config` directamente desde el `PRIMARY`.

El archivo estándar `microprofile-config.properties` reside en `META-INF/microprofile-config.properties` (o en la raíz del classpath), en la carpeta `config/` de cada nodo (`config/microprofile-config.properties`) o en el directorio de trabajo donde se ejecute el JAR.

##### 5.1.1 Identidad Local (`cluster.node.*`), Estado Persistente (`jettra.clusterstate.path`) y Comportamiento `PRIMARY` vs `SECONDARY`
* **Identidad y Endpoints Locales del Nodo:**
  ```properties
  cluster.node.id=node-01
  cluster.node.role=PRIMARY
  cluster.node.ip=127.0.0.1
  cluster.node.grpc.port=50001
  cluster.node.rest.port=60001
  jettra.storage.path=~/jettra-storage-01/data
  jettra.clusterstate.path=~/jettra-cluster-state/
  ```
* **Nodo `PRIMARY`:** Puede especificar o no `cluster.config`/`cluster.conf` (validando coherencia si se suministra) para inicializar `cluster-state.config` en `jettra.clusterstate.path`. Una vez creado `cluster-state.config`, éste prevalece en reinicios sucesivos.
* **Nodo `SECONDARY`:** Ignora `cluster.config`/`cluster.conf`, inicia con `cluster.node.ip`, `cluster.node.grpc.port` y `cluster.node.rest.port` en modo `STANDBY` (escuchando en red), y al ser detectado por el `PRIMARY` o añadido mediante `JettraStoreDriver`, `JettraStoreShell` o `JettraStoreExplorer`, recibe y almacena atómicamente `cluster-state.config` dentro de su `jettra.clusterstate.path`.
* **Scripts operativos bare-metal (`script/create-nodes.sh` y `script/start-node.sh`):** Generan e inician automáticamente nodos `PRIMARY` y `SECONDARY` inyectando `cluster.node.*`, `jettra.storage.path` y `jettra.clusterstate.path`, omitiendo `cluster.config` en nodos `SECONDARY`.
* **Persistencia real por modo y respaldo de pruebas:** Los tres modos de almacenamiento (`OFF_HEAP` por defecto, `DISK_MEMORY` y `JVM_RAM`) persisten los datos en `jettra.storage.path`, y durante pruebas automatizadas `JettraClusterStateBackupManager` (RF-34) respalda y restaura `cluster-state.config-backup` para no contaminar el estado de producción.

##### 5.1.2 Prioridad de Resolución
El orden de resolución de parámetros en tiempo de ejecución cumple la especificación MicroProfile Config:
1. **Propiedades del sistema JVM** pasadas como argumentos `-D` (ej. `-Dcluster.node.id=node-01`, `-Dcluster.node.role=PRIMARY`, `-Dcluster.node.ip=192.168.10.11`, `-Dcluster.node.grpc.port=50001`, `-Dcluster.node.rest.port=60001`, `-Djettra.clusterstate.path=...`). Tienen la **máxima prioridad**.
2. **Variables de entorno del sistema** (ej. `CLUSTER_NODE_ID`, `CLUSTER_NODE_ROLE`, `CLUSTER_NODE_IP`, `CLUSTER_NODE_GRPC_PORT`, `CLUSTER_NODE_REST_PORT`, `JETTRA_CLUSTERSTATE_PATH`, `JETTRA_STORAGE_PATH`), ideales para Docker y Kubernetes.
3. **Archivo de configuración externa** especificado mediante `-Dmicroprofile.config.file=...` o variable `MP_CONFIG_FILE`.
4. **Archivo de configuración del nodo en disco (`microprofile-config.properties`)** localizado en `config/microprofile-config.properties` o `./microprofile-config.properties`.
5. **Estado persistente `cluster-state.config`** en `jettra.clusterstate.path` (o semilla opcional `cluster.config` únicamente en `PRIMARY`).
6. **Valores predeterminados embebidos** en el classpath (`META-INF/microprofile-config.properties`).

##### 5.1.3 Parámetro `cluster.multinode.active` (Activación del Algoritmo de Consenso Distribuido)

La propiedad `cluster.multinode.active` define si JettraStore opera en modo distribuido con algoritmo de consenso o en modo servidor único local (*standalone*):

* **Valor `on` (Predeterminado):**
  Activa el sistema de distribución de datos mediante el algoritmo de consenso Raft y el motor de anillo dinámico (*Dynamic Ring*):
  - Registra y mantiene sincronizados los nodos pares (*peers*) en `cluster-state.config`, sin límite en la cantidad de nodos `SECONDARY` que pueden incorporarse.
  - Al saturarse la memoria RAM al umbral configurado (`85%`), activa las descargas y transferencias dinámicas hacia nodos secundarios.
  - Garantiza replicación, failover automático (`PRIMARY` → `SECONDARY`) y consistencia distribuida.

* **Valor `off`:**
  Desactiva la distribución de datos y el tráfico inter-nodo (modo *standalone* local), ideal para desarrollo local, microservicios embebidos o despliegues en un único servidor.

##### 5.1.4 Referencia Completa de Todos los Parámetros de `microprofile-config.properties`

| Categoría | Parámetro | Valor por Defecto | Descripción |
| :--- | :--- | :--- | :--- |
| **Perfil** | `mp.config.profile` | `production` | Perfil activo de Eclipse MicroProfile Config 3.1. |
| **Almacenamiento** | `jettra.storage.path` | `~/jettra-storage-01/data` | Directorio físico exclusivo del nodo para archivos `.jettra` e índices (`<path>/indexes`). |
| **Estado Clúster** | `jettra.clusterstate.path` | `~/jettra-cluster-state/` | Directorio persistente donde cada nodo almacena `cluster-state.config` (creado automáticamente si no existe). |
| **Identidad y Red** | `cluster.node.id` | `node-01` | Identificador único del nodo en el clúster. |
| **Identidad y Red** | `cluster.node.role` | `PRIMARY` | Rol inicial del nodo (`PRIMARY` o `SECONDARY`). Solo `PRIMARY` admite semilla opcional `cluster.conf`/`cluster.config`. |
| **Identidad y Red** | `cluster.node.ip` | `127.0.0.1` | Dirección IP o hostname anunciado por el nodo en la red. |
| **Identidad y Red** | `cluster.node.grpc.port` | `50001` | Puerto TCP binario de replicación Raft y protocolo `JettraStoreDriver`. |
| **Identidad y Red** | `cluster.node.rest.port` | `60001` | Puerto HTTP de API REST y endpoint `/api/v1/health`. |
| **Topología** | `cluster.multinode.active` | `on` | Activa (`on`) o desactiva (`off`) el clúster multinodo y consenso Raft. |
| **Motor Storage** | `jettra.storage.mode` / `storage.mode` | `OFF_HEAP` | Modo de almacenamiento: `OFF_HEAP` (Panama FFM, predeterminado), `DISK_MEMORY` o `JVM_RAM`. |
| **Motor Storage** | `jettra.storage.file.extension` | `.jettra` | Extensión de los archivos de persistencia de bases de datos. |
| **HTTP / Loom** | `contextpath` / `server.contextpath` | `/` | Context path base del servidor REST embebido. |
| **HTTP / Loom** | `jettra.network.virtualthreads.enabled` / `server.virtual-threads` | `true` | Habilita Project Loom (Virtual Threads de Java 25+) para peticiones concurrentes. |
| **MemTable / FFM** | `jettra.storage.memtable.size.mb` | `16` | Tamaño en MB de la MemTable antes del volcado a disco. |
| **MemTable / FFM** | `jettra.storage.ram.global.limit.mb` | `512` | Límite global de RAM en MB para el motor (optimizado para bajo consumo). |
| **MemTable / FFM** | `jettra.storage.offheap.direct` | `true` | Activa asignación directa de memoria nativa off-heap vía Panama FFM. |
| **MemTable / FFM** | `storage.offheap.page-size` | `65536` | Tamaño de página ranurada (*Slotted-Page*) off-heap en bytes (64 KiB). |
| **Dynamic Ring** | `jettra.ring.saturation.threshold.percent` | `85` | Porcentaje de saturación de memoria que dispara redistribución en el anillo. |
| **Dynamic Ring** | `jettra.ring.release.target.percent` | `45` | Porcentaje objetivo tras liberar memoria mediante redistribución. |
| **JettraPolice** | `jettrapolice.active` | `true` | Habilita el supervisor autónomo anti-OOM `JettraPolice`. |
| **JettraPolice** | `jettrapolice.interval.ms` | `2000` | Intervalo de muestreo en milisegundos de `JettraPolice`. |
| **JettraPolice** | `jettrapolice.ram.warning.threshold` | `75` | Umbral (%) de alerta preventiva de uso de RAM. |
| **JettraPolice** | `jettrapolice.disk.warning.threshold` | `90` | Umbral (%) de alerta preventiva de uso de disco. |
| **JettraPolice** | `jettrapolice.ram.critical.threshold` | `85` | Umbral crítico (%) de RAM para acciones correctivas/auto-paginación. |
| **JettraPolice** | `jettrapolice.auto.pagination.enabled` | `true` | Activa paginación automática en consultas grandes bajo presión de memoria. |
| **JettraPolice** | `jettrapolice.max.safe.batch.size` | `100` | Tamaño máximo seguro de lote para operaciones masivas. |
| **Índices/Query** | `jettra.index.initial.capacity` | `256` | Capacidad inicial de tablas de índices por Bucket (bajo consumo inicial). |
| **Índices/Query** | `jettra.index.max.inmemory.keys` | `50000` | Límite máximo de claves de índice mantenidas simultáneamente en memoria. |
| **Índices/Query** | `jettra.index.compact.storage` | `true` | Habilita almacenamiento compacto para índices en disco. |
| **Índices/Query** | `jettra.storage.autoflush.batch.size` | `50000` | Cantidad de operaciones por lote para auto-flush de persistencia. |
| **Índices/Query** | `jettra.query.default.limit` | `50` | Límite predeterminado de registros retornados por consulta. |
| **Índices/Query** | `jettra.query.max.limit` | `5000` | Límite máximo permitido por consulta individual. |
| **Índices/Query** | `jettra.query.pagesize` | `50` | Tamaño de página por defecto para paginación de resultados. |
| **Seguridad JWT** | `jettra.security.jwt.algorithm` | `Ed25519` | Algoritmo criptográfico de firma de tokens `JettraJWT`. |
| **Seguridad JWT** | `jettra.security.jwt.expiration.seconds` | `86400` | Vigencia del token JWT en segundos (24 horas). |
| **Seguridad JWT** | `jettra.security.jwt.issuer` | `jettra-store-authority` | Emisor (*issuer*) criptográfico del token JWT. |
| **Seguridad JWT** | `jwt.secret` | `jettra_store_super_secure_jwt_key_2026` | Clave secreta compartida para firma/validación de tokens. |
| **Seguridad JWT** | `jwt.expiration-millis` | `86400000` | Vigencia del token JWT en milisegundos (24 horas). |
| **Superusuario** | `jettra.security.default.admin.username` | `admin` | Usuario administrador inicial con privilegios globales inmutables. |
| **Superusuario** | `jettra.security.default.admin.password` | `admin-jettra` | Contraseña inicial del superusuario (sobreescribible por `JETTRA_ADMIN_PASSWORD`). |
| **Métricas / MP** | `jmh.metrics.active` | `false` | Activa/desactiva recolección de microbenchmarks JMH en ejecución. |
| **Métricas / MP** | `mp.health.default.readiness.empty.response` | `UP` | Respuesta por defecto de MicroProfile Health readiness. |
| **Métricas / MP** | `mp.metrics.appName` | `JettraStore` | Nombre de aplicación expuesto en MicroProfile Metrics. |
| **Métricas / MP** | `mp.metrics.tags` | `platform=JettraStore,runtime=Java25,engine=PanamaFFM` | Etiquetas globales de telemetría. |
| **Métricas / MP** | `cors.enabled` | `true` | Habilita cabeceras CORS en los endpoints REST. |
| **Muestras** | `jettra.samples.autoload` / `jettra.samples.enabled` | `false` | Deshabilita la precarga automática de bases de datos de ejemplo para garantizar un arranque limpio. |

##### 5.1.5 Plantilla Completa Vigente de `microprofile-config.properties`
```properties
# ==============================================================================
# ECLIPSE MICROPROFILE CONFIGURATION (MicroProfile Config 3.1)
# JettraStore Multi-Model Distributed Database (Java 25+ & Project Loom)
# ==============================================================================

# Perfil activo de configuración MicroProfile
mp.config.profile=production
jettra.storage.path = ~/jettra-storage-01/data
# Configuración para almacenamiento permanente del estado persistente del clúster (cluster-state.config)
jettra.clusterstate.path=~/jettra-cluster-state/

# Identificador, Rol y Endpoints del Nodo Local en el Clúster
cluster.node.id=node-01
cluster.node.role=PRIMARY
cluster.node.ip = 127.0.0.1
cluster.node.grpc.port = 50001
cluster.node.rest.port = 60001

# Topología Multinodo y Consenso
cluster.multinode.active=on

# Modo de Almacenamiento (OFF_HEAP, DISK_MEMORY, JVM_RAM)
jettra.storage.mode=OFF_HEAP
storage.mode=OFF_HEAP
jettra.storage.file.extension=.jettra

# Red y Virtual Threads (cluster.node.ip/grpc.port/rest.port definen los endpoints locales;
# PRIMARY los valida opcionalmente contra cluster.config y almacenamiento en jettra.storage.path)
contextpath=/
server.contextpath=/
jettra.network.virtualthreads.enabled=true
server.virtual-threads=true

# MemTable y Memoria Off-Heap (Panama FFM)
jettra.storage.memtable.size.mb=16
jettra.storage.ram.global.limit.mb=512
jettra.storage.offheap.direct=true
storage.offheap.page-size=65536

# Umbrales del Motor de Anillo Distribuido
jettra.ring.saturation.threshold.percent=85
jettra.ring.release.target.percent=45

# JettraPolice (Supervisión Preventiva Anti-OOM)
jettrapolice.active=true
jettrapolice.interval.ms=2000
jettrapolice.ram.warning.threshold=75
jettrapolice.disk.warning.threshold=90
jettrapolice.ram.critical.threshold=85
jettrapolice.auto.pagination.enabled=true
jettrapolice.max.safe.batch.size=100

# Índices y Optimización de Consultas
jettra.index.initial.capacity=256
jettra.index.max.inmemory.keys=50000
jettra.index.compact.storage=true
jettra.storage.autoflush.batch.size=50000
jettra.query.default.limit=50
jettra.query.max.limit=5000
jettra.query.pagesize=50

# Seguridad Criptográfica y JWT
jettra.security.jwt.algorithm=Ed25519
jettra.security.jwt.expiration.seconds=86400
jettra.security.jwt.issuer=jettra-store-authority
jwt.secret=jettra_store_super_secure_jwt_key_2026
jwt.expiration-millis=86400000

# Superusuario por Defecto
jettra.security.default.admin.username=admin
jettra.security.default.admin.password=admin-jettra

# Métricas y MicroProfile
jmh.metrics.active=false
mp.health.default.readiness.empty.response=UP
mp.metrics.appName=JettraStore
mp.metrics.tags=platform=JettraStore,runtime=Java25,engine=PanamaFFM
cors.enabled=true

# Bases de datos de muestra (deshabilitadas por defecto para una imagen y entorno limpios)
jettra.samples.autoload=false
jettra.samples.enabled=false
```


### 5.2 Archivo `cluster.config`, Validación Cruzada en Arranque y Generación Automática

#### 5.2.2 Archivo `cluster.config` (Topología de Clúster Raft, Red y Nodos Dinámicos)

El archivo `cluster.config` establece la topología completa del clúster de consenso Raft y coordinación del anillo dinámico. Define para cada nodo su identidad (`id`), rol (`role`), dirección IP (`ip`), puerto inter-nodo (`grpc.port`) y puerto HTTP (`rest.port`). La ruta de almacenamiento físico ya no se incluye en `cluster.config`, sino de manera independiente en el archivo `microprofile-config.properties` de cada nodo mediante `jettra.storage.path`.

##### 5.2.2.1 Plantilla de Topología Centralizada (`cluster.config`)
```properties
################################################################################
# JettraStore Cluster Topology Configuration (cluster.config)
# Topología de Clúster Centralizada (Raft Consensus & Dynamic Ring)
################################################################################

cluster.name = jettra-production-cluster
cluster.consensus.protocol = RAFT
cluster.ring.enabled = true
cluster.heartbeat.interval.ms = 150
cluster.election.timeout.ms = 300

# ==============================================================================
# NODO 1: NODO PRINCIPAL / LÍDER (Primary)
# ==============================================================================
cluster.node.1.id = node-01
cluster.node.1.role = PRIMARY
cluster.node.1.ip = 192.168.60.243
cluster.node.1.grpc.port = 50001
cluster.node.1.rest.port = 60001

# ==============================================================================
# NODO 2: NODO SECUNDARIO / SEGUIDOR 1 (Secondary)
# ==============================================================================
cluster.node.2.id = node-02
cluster.node.2.role = SECONDARY
cluster.node.2.ip = 192.168.60.243
cluster.node.2.grpc.port = 50002
cluster.node.2.rest.port = 60002

# ==============================================================================
# NODO 3: NODO SECUNDARIO / SEGUIDOR 2 (Secondary)
# ==============================================================================
cluster.node.3.id = node-03
cluster.node.3.role = SECONDARY
cluster.node.3.ip = 192.168.60.243
cluster.node.3.grpc.port = 50003
cluster.node.3.rest.port = 60003

# Asignación de Capacidad de Índices y Buffers en Clúster
cluster.index.initial.capacity = 65536
cluster.index.max.inmemory.keys = 100000
```

##### 5.2.2.2 Registro Dinámico de Nuevos Nodos en `cluster.config`
El clúster permite incorporar nodos adicionales en tiempo de ejecución más allá de los nodos iniciales. Cuando se agrega dinámicamente un nodo al anillo mediante `DynamicRingEngine.registerDynamicPeer(...)` o `JettraConfigValidator.registerDynamicNodeInClusterConfig(...)`, el motor persiste automáticamente su bloque `cluster.node.<N>.*` en el archivo `cluster.config`:

```java
// Ejemplo: Agregar dinámicamente un cuarto nodo (node-04) al clúster y persistirlo en cluster.config
JettraConfigValidator.ClusterNodeInfo nuevoNodo = JettraConfigValidator.registerDynamicNodeInClusterConfig(
    "node-04",
    "SECONDARY",
    "192.168.60.244",
    50004,
    60004,
    "~/jettra/data"
);
```

---

#### 5.2.3 Validación Cruzada y Reglas de Integridad en el Arranque (`java -jar`)

Al iniciar JettraStore mediante `java -jar JettraStore.jar`, el motor invoca `JettraConfigValidator.validateAndBootstrapOrHalt()` para auditar la correspondencia entre `microprofile-config.properties` y `cluster.config`.

Las reglas principales de resolución y validación son:

| Regla | Parámetro en `microprofile-config.properties` | Resolución / Validación frente a `cluster.config` | Comportamiento |
| :--- | :--- | :--- | :--- |
| **Regla 1** | `cluster.node.id` | Busca el nodo en `cluster.config` por coincidencia exacta de `id` (ej. `node-01`) o por número de nodo (ej. `01` $\rightarrow$ `cluster.node.1.*`). | **Obligatorio:** Si el `cluster.node.id` no existe en `cluster.config`, emite una **advertencia y error crítico** y **no permite ejecutar `JettraStore`**. |
| **Regla 2** | `cluster.node.role` | Identifica el rol esperado del nodo y lo sincroniza con `cluster.node.<N>.role` en `cluster.config`. | `PRIMARY` o `SECONDARY`. |
| **Regla 3** | *(Resuelto de `cluster.config`)* | `cluster.node.<N>.ip`, `cluster.node.<N>.grpc.port` y `cluster.node.<N>.rest.port`. | Asigna automáticamente la IP y los puertos gRPC y REST del nodo sin duplicarlos en `microprofile-config.properties`. |
| **Regla 4** | `jettra.storage.path` | *(Independiente por nodo, no está en `cluster.config`)* | Asigna la ruta base de datos (`jettra.storage.path` en `microprofile-config.properties` o `JETTRA_STORAGE_PATH` en Docker), deriva automáticamente `<jettra.storage.path>/indexes` y **verifica al arrancar si el directorio existe; si no existe, lo crea automáticamente** para almacenar las bases de datos y sus objetos. |
| **Regla 5** | `cluster.multinode.active` | Determina si se activa la distribución por consenso (`on`) o servidor único local (`off`). | `on` u `off`. |

##### Acción Preventiva ante Nodo Inexistente
1. Si el valor de `cluster.node.id` especificado en `microprofile-config.properties` **no existe** entre los nodos registrados en `cluster.config`, `JettraConfigValidator` envía de inmediato un mensaje de advertencia por consola (`ADVERTENCIA: El identificador de nodo '...' indicado en 'cluster.node.id' no existe en el archivo cluster.config...`) y bloquea la ejecución de `JettraStore` mediante `System.exit(1)` (o lanza `JettraConfigurationException`).
2. Esto garantiza que ningún nodo pueda iniciar con una identidad huérfana o fuera de la topología conocida del clúster.

---

#### 5.2.4 Generación Automática de Archivos de Configuración Faltantes

Si al ejecutar JettraStore mediante `java -jar` no existen los archivos `config/microprofile-config.properties` o `config/cluster.config` en el sistema de archivos:

1. **Creación Automática de Directorios:** El sistema crea la carpeta `config/` si no está presente.
2. **Generación de `microprofile-config.properties`:** Se crea un archivo limpio con `jettra.storage.path=~/jettra-storage-01/data`, `cluster.node.id=node-01`, `cluster.node.role=PRIMARY` y `cluster.multinode.active=on`, sin duplicar puertos.
3. **Generación de `cluster.config`:** Se crea la topología del clúster (`node-01`, `node-02`, `node-03`) con sus respectivos roles, IPs y puertos `grpc.port` y `rest.port` (sin propiedades `storage.path`).
4. **Coherencia Inmediata:** Ambos archivos autogenerados quedan inmediatamente enlazados a través de `cluster.node.id`, permitiendo poner en marcha el sistema sin configuración manual previa.

---

#### 5.2.5 Despliegue en Entornos Contenedorizados con Docker y Docker Compose

Cuando JettraStore se despliega en contenedores (por ejemplo, mediante `docker compose up`):

* **Detección Automática del Entorno:** El sistema reconoce automáticamente la ejecución en contenedor mediante:
  * Variable de entorno `JETTRA_DOCKER_COMPOSE=true` o `JETTRA_DOCKER=true`.
  * Presencia del archivo de señalización del kernel `/.dockerenv`.
  * Verificación de grupos de control en `/proc/1/cgroup` (`docker`, `containerd`, `kubepods`).
  * Inyección de variables de orquestación de Docker Compose (`JETTRA_CLUSTER_PEERS` junto con volumen `/jettra/data`).
* **Gobernanza por `docker-compose.yml`:** En contenedores, cada nodo corre en un espacio de nombres y sistema de archivos aislado con volúmenes montados (ej. `jettra_data_node01:/jettra/data`). Por ende:
  * El motor **omite la detención preventiva por discrepancias de rutas locales del host**.
  * Los parámetros son provistos directamente por el bloque `environment:` de `docker-compose.yml` (`JETTRA_NODE_ID`, `JETTRA_NODE_ROLE`, `JETTRA_STORAGE_PATH=/jettra/data`, `JETTRA_REST_PORT=60001`, `JETTRA_GRPC_PORT=50001`).
  * JettraStore emite un mensaje informativo de confirmación:
    ```text
    [JettraStore] INFO: Entorno Docker detectado. La configuración está gestionada mediante docker-compose / variables de entorno.
    ```


### 5.3 Optimización del Consumo de Recursos, Memoria RAM y Perfiles JVM (`G1GC` / `JAVA_OPTS`)

El ecosistema **JettraStore** (compuesto por los nodos de base de datos `JettraStore`, la consola web `JettraStoreExplorer` y la consola interactiva `JettraStoreShell`) ha sido diseñado para ejecutarse de forma eficiente tanto en equipos de desarrollo con memoria acotada (por ejemplo, estaciones Linux/macOS/Windows con 8–16 GB de RAM corriendo un clúster multinodo completo) como en servidores de producción de alta densidad.

En Java 25 con **Project Panama (FFM)**, el consumo real de memoria residente (RSS) de un proceso JVM no depende únicamente del *Heap*, sino de la suma de cuatro regiones:

$$\text{RAM Total (RSS)} \approx \text{Heap JVM} + \text{Metaspace} + \text{Direct / Off-Heap Native (Panama FFM)} + \text{CodeCache \& Threads}$$

A continuación se documentan las optimizaciones arquitectónicas, de configuración y de JVM aplicadas de forma transversal en todo el ecosistema.

---

#### 5.3.1 Optimizaciones en el Motor `JettraStore` (Servidor)

##### 1. Asignación Perezosa (*Lazy Off-Heap Allocation*) en `NativeMemTable`
Anteriormente, cada instancia de `JettraDatabase` reservaba inmediatamente un segmento nativo contiguo de `128 MB` mediante `Arena.ofShared().allocate(...)` en el constructor de `NativeMemTable`, incluso cuando la base de datos estaba vacía o se encontraba en modo lectura. En un clúster de 3 nodos con 5 bases de datos, esto consumía casi **2 GB de RAM nativa** antes de insertar un solo registro.

* **Solución implementada:** `NativeMemTable` retrasa la creación del `Arena` y la reserva del `MemorySegment` hasta el primer `append(...)` (consumo inicial de **0 bytes nativos**).
* Adicionalmente, `flushToJettraFile(...)` utiliza un `ByteBuffer` temporal de 8 bytes para escribir la cabecera `.jettra` en lugar de asignar memoria adicional dentro del `Arena` nativo en cada volcado a disco, eliminando fugas progresivas de memoria nativa.

##### 2. Inicialización Perezosa de Motores Auxiliares en `JettraDatabase`
Cada base de datos soporta múltiples modos de almacenamiento (`OFF_HEAP`, `DISK_MEMORY`, `JVM_RAM`). Anteriormente, el constructor de `JettraDatabase` instanciaba simultáneamente los tres motores auxiliares (`JettraMemoryEngine` con su hilo de GC en segundo plano, `OffHeapSlottedMap` con su `Arena` y `OffHeapPageManager` con su `FileChannel`), aunque solo uno estuviera activo.

* **Solución implementada:** Los tres motores se inicializan bajo demanda mediante getters sincronizados con *double-checked locking* (`getMemoryEngine()`, `getOffHeapDatabaseStore()`, `getOffHeapPageManager()`).
* El método `close()` libera únicamente los motores que fueron efectivamente inicializados, reduciendo tanto la huella de RAM como la cantidad de descriptores de archivo e hilos activos.

##### 3. Dimensionamiento Proporcional en Índices Secundarios (`JettraIndexManager`)
Al reconstruir o crear un índice secundario, `JettraIndexManager` pre-asignaba un `UnifiedMap` con capacidad inicial de `65,536` entradas incluso para colecciones vacías o con pocos registros.

* **Solución implementada:** El mapa invertido ahora se dimensiona proporcionalmente a la cardinalidad real de la colección (`16–64` entradas para índices vacíos y crecimiento orgánico bajo demanda hasta el límite configurado).

##### 4. Valores por Defecto Eficientes en `JettraStoreConfig` y `microprofile-config.properties`
Se ajustaron los parámetros predeterminados para equilibrar rendimiento y consumo de RAM:

| Propiedad | Valor Anterior | Valor Optimizado | Impacto |
| :--- | :---: | :---: | :--- |
| `jettra.storage.memtable.size.mb` | `128` | `16` | Reduce 8× la reserva nativa por MemTable activa |
| `jettra.storage.ram.global.limit.mb` | `2048` | `512` | Acota la cuota global de RAM por nodo |
| `jettra.index.initial.capacity` | `65536` | `256` | Evita tablas hash sobredimensionadas en heap |
| `jettra.index.max.inmemory.keys` | `100000` | `50000` | Controla la retención de claves invertidas en RAM |
| `jettrapolice.interval.ms` | `500` | `2000` | Reduce 4× los ciclos de sondeo preventivo en reposo |

---

#### 5.3.2 Optimizaciones en `JettraStoreExplorer` y `JettraStoreShell`

##### 1. `JettraStoreShell` (Consola Interactiva CLI)
* **Reutilización de `HttpClient` compartido:** En el comando `show nodes`, anteriormente se instanciaba un nuevo `HttpClient.newBuilder().build()` por cada nodo consultado, creando hilos internos (`SelectorManager`) y pools de sockets que permanecían residentes. Ahora se reutiliza una única instancia compartida `sharedHealthHttpClient` configurada con `HTTP/1.1` y *timeout* acotado.
* **Acotamiento de JVM:** Se sustituyó `-XX:+UseZGC -Xmx1g` por `G1GC` con `-Xms64m -Xmx256m -XX:MaxMetaspaceSize=192m -XX:MaxDirectMemorySize=128m -XX:+UseStringDeduplication -XX:CICompilerCount=2`.

##### 2. `JettraStoreExplorer` (Consola Web JettraFlux)
* **Eliminación de ZGC sin límite de Heap:** Anteriormente `start.sh` ejecutaba `-XX:+UseZGC` sin `-Xmx` explícito, provocando que la JVM reservara hasta el 25% de la RAM del host (4 GB en equipos de 16 GB) más el *overhead* de mapeo virtual de ZGC. Ahora opera con `G1GC`, `-Xms128m -Xmx512m`, `-XX:MaxMetaspaceSize=256m`, `-XX:MaxDirectMemorySize=192m`, `-XX:+UseStringDeduplication` y `-XX:CICompilerCount=2`.
* **Optimización del monitor de latidos (*Heartbeat*):** `JettraStorePlugin` utiliza `HTTP/1.1` en `healthHttpClient` (evitando buffers HTTP/2 innecesarios para sondeos locales) y eleva el intervalo de sondeo pasivo de `1000 ms` a `3000 ms` (configurable vía `-Djettra.explorer.heartbeat.interval.ms`), reduciendo 3× la creación de objetos temporales en reposo sin afectar la actualización inmediata bajo demanda en `/cluster`.

---

#### 5.3.3 Perfil de Flags JVM y Contenedores Docker

El uso de **G1GC** combinado con **Compact Object Headers** (Java 25 Lilliput), **String Deduplication** y límites explícitos de `Metaspace`, `DirectMemory` y compiladores JIT (`CICompilerCount=2`) ofrece una reducción drástica de RSS frente a ZGC en despliegues con múltiples procesos en un mismo host:

| Componente | Configuración Anterior | Configuración Optimizada (Por Defecto) | Límite Docker (`mem_limit`) |
| :--- | :--- | :--- | :---: |
| **JettraStore** (por nodo) | `-XX:+UseZGC -Xms2g -Xmx6g` (local) / `-Xms512m -Xmx2g` (Docker) | `-Xms128m -Xmx512m -XX:MaxMetaspaceSize=256m -XX:MaxDirectMemorySize=256m -XX:+UseG1GC -XX:+UseStringDeduplication -XX:CICompilerCount=2` | `1g` (`mem_reservation: 192m`) |
| **JettraStoreExplorer** | `-XX:+UseZGC` (sin `-Xmx` local) / `-Xms256m -Xmx1g` (Docker) | `-Xms128m -Xmx512m -XX:MaxMetaspaceSize=256m -XX:MaxDirectMemorySize=192m -XX:+UseG1GC -XX:+UseStringDeduplication -XX:CICompilerCount=2` | `768m` (`mem_reservation: 160m`) |
| **JettraStoreShell** | `-Xms128m -Xmx1g -XX:+UseZGC` (Maven) / `-Xmx512m` (Docker) | `-Xms64m -Xmx256m -XX:MaxMetaspaceSize=192m -XX:MaxDirectMemorySize=128m -XX:+UseG1GC -XX:+UseStringDeduplication -XX:CICompilerCount=2` | `384m` (`mem_reservation: 64m`) |
| **Clúster Completo (3 Nodos + Explorer + Shell)** | **~8 – 20 GB** comprometidos | **~0.7 – 1.5 GB en reposo** (máx. ~2.3 GB heap combinado) | **~4.1 GB** máx. total |

---

#### 5.3.4 Optimización de Compilación con Maven

En equipos con 16 GB de RAM, compilar todo el reactor multi-módulo (`jettrastorecontainers`) podía saturar la memoria al ejecutar el compilador `javac` y múltiples pruebas dentro del mismo proceso Maven. Para evitarlo:

1. **`.mvn/jvm.config`** en la raíz del reactor acota la JVM de Maven (`-Xms128m -Xmx768m -XX:MaxMetaspaceSize=256m -XX:+UseG1GC -XX:CICompilerCount=2`).
2. **`exec-maven-plugin` (`jettra-test`)** ejecuta `JettraTestRunner` en un proceso aislado con `-Xms64m -Xmx512m -XX:MaxMetaspaceSize=256m -XX:MaxDirectMemorySize=256m -XX:+UseG1GC -XX:CICompilerCount=2`, liberando toda la memoria al terminar cada módulo.
3. **`maven-surefire-plugin`** permanece desactivado (`<skipTests>true</skipTests>`) en los módulos que usan `JettraTestRunner` para evitar ejecuciones duplicadas.

---

#### 5.3.5 Escalado Personalizado en Producción (`JAVA_OPTS`)

Todos los scripts de arranque (`start-node.sh`, `JettraStoreExplorer/start.sh`, `JettraStoreShell/start.sh`) y contenedores Docker respetan la variable de entorno `JAVA_OPTS`. Si despliega `JettraStore` en un servidor dedicado de alta capacidad (por ejemplo, 32–128 GB de RAM) y desea priorizar latencia sub-milisegundo sobre huella de memoria, puede sobrescribir los parámetros sin modificar los scripts:

```bash
# Ejemplo para servidor dedicado de alta capacidad con ZGC Generacional
JAVA_OPTS="-Xms2g -Xmx8g -XX:+UseZGC -XX:+UseCompactObjectHeaders -XX:MaxDirectMemorySize=2g" \
  ./start-node.sh node-01 PRIMARY
```

De igual manera, tras actualizar y recompilar el proyecto, recuerde ejecutar `./script/create-nodes.sh` si desea propagar los nuevos scripts `start-node.sh`, `microprofile-config.properties` y el uber-JAR optimizado hacia los directorios locales `~/jettra-node-*`.


---

## 6. Despliegue en Docker, Docker Hub y Clúster en Producción

Este capítulo reúne la referencia oficial y actualizada de contenerización de **JettraStore** sobre **Java 25 LTS (BellSoft Liberica JRE 25 Alpaquita/musl)**, incluyendo el `Dockerfile` real del proyecto, los cuatro archivos Docker Compose vigentes (`docker/local/` y `docker/hub/`), el despliegue multi-servidor en máquinas con IPs distintas (`192.168.60.243` y `192.168.60.246`) y el procedimiento visual completo de publicación en Docker Hub (`avbravo/jettrastore`).

---

### 6.1 Arquitectura de Contenedores y `Dockerfile` Oficial (Java 25+ Alpaquita/musl)

La imagen oficial de **JettraStore** utiliza una construcción multi-etapa sobre `bellsoft/liberica-runtime-container:jre-25-stream-musl` optimizada para bajo consumo de RAM/CPU (~128 MB reservado, 640 MB límite), ejecutándose como usuario no-root (`UID 1000:1000`) con tres volúmenes persistentes independientes:
* `/jettra/data`: archivos `.jettra` e índices (`<storage>/indexes`).
* `/jettra/checkpoint`: checkpoints opcionales de CRaC/CRIU.
* `/jettra/cluster-state`: directorio permanente configurado por `jettra.clusterstate.path` donde cada nodo almacena `cluster-state.config`.

#### Referencia de Variables de Entorno (`microprofile-config.properties` ↔ Docker `ENV`)

| Propiedad MicroProfile | Variable de Entorno (`ENV` / `environment:`) | Valor por Defecto | Propósito |
| :--- | :--- | :--- | :--- |
| `cluster.node.id` | `CLUSTER_NODE_ID` *(fallback `JETTRA_NODE_ID`)* | `node-01` | Identificador único del nodo en el clúster Raft. |
| `cluster.node.role` | `CLUSTER_NODE_ROLE` *(fallback `JETTRA_NODE_ROLE`)* | `PRIMARY` | Rol inicial (`PRIMARY` o `SECONDARY`). Solo `PRIMARY` admite `cluster.conf`/`cluster.config`. |
| `cluster.node.ip` | `CLUSTER_NODE_IP` *(fallback `JETTRA_NODE_IP`)* | `0.0.0.0` | Dirección IP o hostname anunciado por el nodo en la red. |
| `cluster.node.grpc.port` | `CLUSTER_NODE_GRPC_PORT` *(fallback `JETTRA_GRPC_PORT`)* | `50001` | Puerto TCP de replicación Raft y protocolo `JettraStoreDriver`. |
| `cluster.node.rest.port` | `CLUSTER_NODE_REST_PORT` *(fallback `JETTRA_REST_PORT`)* | `60001` | Puerto HTTP de API REST y endpoint `/api/v1/health`. |
| `jettra.clusterstate.path` | `JETTRA_CLUSTERSTATE_PATH` | `/jettra/cluster-state` | Directorio persistente donde cada nodo almacena `cluster-state.config`. |
| `cluster.config.path` *(solo `PRIMARY`)* | `JETTRA_CLUSTER_CONFIG_PATH` | *(opcional)* | Ruta opcional al archivo semilla `cluster.conf` / `cluster.config` únicamente en `PRIMARY`. |
| `cluster.multinode.active` | `JETTRA_MULTINODE_ACTIVE` | `on` | Activa (`on`) o desactiva (`off`) el transporte Raft y replicación multinodo. |
| `jettra.storage.mode` | `JETTRA_STORAGE_MODE` | `OFF_HEAP` | Motor de almacenamiento (`OFF_HEAP`, `DISK_MEMORY`, `JVM_RAM`). |

#### Contenido Oficial de `JettraStore/Dockerfile`

```dockerfile
# ==============================================================================
# JettraStore Distributed Multi-Model Database (Java 25+ Panama FFM & Raft)
# Multi-stage Alpaquita/musl build optimizado para bajo consumo de RAM y CPU
# ==============================================================================
FROM bellsoft/liberica-runtime-container:jre-25-stream-musl AS packager
WORKDIR /staging
COPY target/JettraStore-*.jar /staging/
COPY src/main/resources/META-INF/microprofile-config.properties /staging/config/microprofile-config.properties
COPY src/main/resources/cluster.config /staging/config/cluster.config
RUN rm -f /staging/original-JettraStore-*.jar && \
    if [ -f /staging/JettraStore-*-uber.jar ]; then \
        mv /staging/JettraStore-*-uber.jar /staging/JettraStore.jar && rm -f /staging/JettraStore-*.jar; \
    elif [ -f /staging/JettraStore-*.jar ]; then \
        mv /staging/JettraStore-*.jar /staging/JettraStore.jar; \
    fi && \
    cp /staging/config/cluster.config /staging/config/jettra.config

FROM bellsoft/liberica-runtime-container:jre-25-stream-musl
LABEL maintainer="Jettra Ecosystem <dev@jettra.io>"
LABEL description="JettraStore - Motor de Base de Datos Multimodelo Distribuido en Java 25+ (Bajo Consumo RAM/CPU)"

RUN if command -v apk > /dev/null; then \
        apk add --no-cache curl ca-certificates tzdata && rm -rf /var/cache/apk/* /tmp/*; \
    elif command -v apt-get > /dev/null; then \
        apt-get update && apt-get install -y --no-install-recommends curl ca-certificates tzdata && rm -rf /var/lib/apt/lists/* /tmp/*; \
    fi

WORKDIR /app

RUN mkdir -p /jettra/data /jettra/config /jettra/checkpoint /jettra/cluster-state /app/config && \
    chown -R 1000:1000 /jettra /app

COPY --from=packager --chown=1000:1000 /staging/JettraStore.jar /app/JettraStore.jar
COPY --from=packager --chown=1000:1000 /staging/config/ /app/config/

# Flags Java 25+ y propiedades MicroProfile Config (cluster.node.*) optimizadas para contenedores
ENV HOME=/jettra \
    CLUSTER_NODE_ID=node-01 \
    CLUSTER_NODE_ROLE=PRIMARY \
    CLUSTER_NODE_IP=0.0.0.0 \
    CLUSTER_NODE_GRPC_PORT=50001 \
    CLUSTER_NODE_REST_PORT=60001 \
    JETTRA_NODE_ID=node-01 \
    JETTRA_NODE_ROLE=PRIMARY \
    JETTRA_NODE_IP=0.0.0.0 \
    JETTRA_STORAGE_PATH=/jettra/data \
    JETTRA_CLUSTERSTATE_PATH=/jettra/data/jettra-cluster-state \
    JETTRA_STORAGE_MODE=OFF_HEAP \
    JETTRA_MULTINODE_ACTIVE=on \
    JETTRA_CRAC_CHECKPOINT_PATH=/jettra/checkpoint \
    JETTRA_CRAC_RESTORE=false \
    JETTRA_GRPC_PORT=50001 \
    JETTRA_REST_PORT=60001 \
    JETTRA_ADMIN_USERNAME=admin \
    JETTRA_ADMIN_PASSWORD=admin-jettra \
    JETTRA_SAMPLES_AUTOLOAD=false \
    JAVA_TOOL_OPTIONS="-XX:+UseContainerSupport -XX:+UseG1GC -XX:+UseStringDeduplication -XX:CICompilerCount=2 -XX:+UnlockExperimentalVMOptions -XX:+UseCompactObjectHeaders -XX:MaxRAMPercentage=70.0 --enable-preview --enable-native-access=ALL-UNNAMED" \
    JAVA_OPTS="-Xms96m -Xmx384m -XX:MaxMetaspaceSize=192m -XX:MaxDirectMemorySize=192m"

EXPOSE 60001 50001

VOLUME ["/jettra/data", "/jettra/checkpoint"]

HEALTHCHECK --interval=10s --timeout=5s --start-period=8s --retries=3 \
    CMD curl -fsS http://localhost:${CLUSTER_NODE_REST_PORT:-${JETTRA_REST_PORT:-60001}}/api/v1/health || exit 1

USER 1000:1000

ENTRYPOINT ["sh", "-c", "if [ \"$JETTRA_CRAC_RESTORE\" = \"true\" ] && [ -d \"$JETTRA_CRAC_CHECKPOINT_PATH\" ] && [ \"$(ls -A $JETTRA_CRAC_CHECKPOINT_PATH 2>/dev/null)\" ]; then \
        echo '[CRaC] Restaurando JettraStore desde checkpoint CRIU en '$JETTRA_CRAC_CHECKPOINT_PATH'...'; \
        exec java -XX:CRaCRestoreFrom=$JETTRA_CRAC_CHECKPOINT_PATH; \
    else \
        HOME=\"${HOME:-/jettra}\"; \
        if [ \"$HOME\" = \"/\" ]; then HOME=\"/jettra\"; fi; \
        export HOME; \
        STORAGE_DIR=\"${JETTRA_STORAGE_PATH:-/jettra/data}\"; \
        STATE_DIR=\"${JETTRA_CLUSTERSTATE_PATH:-${STORAGE_DIR}/jettra-cluster-state}\"; \
        mkdir -p \"$STORAGE_DIR\" \"$STATE_DIR\"; \
        NODE_ID_VAL=\"${CLUSTER_NODE_ID:-${JETTRA_NODE_ID:-node-01}}\"; \
        ROLE_UPPER=$(printf '%s' \"${CLUSTER_NODE_ROLE:-${JETTRA_NODE_ROLE:-PRIMARY}}\" | tr '[:lower:]' '[:upper:]'); \
        NODE_IP_VAL=\"${CLUSTER_NODE_IP:-${JETTRA_NODE_IP:-0.0.0.0}}\"; \
        if [ \"$NODE_IP_VAL\" = \"AUTO\" ] || [ \"$NODE_IP_VAL\" = \"auto\" ]; then \
            NODE_IP_VAL=$(hostname -I 2>/dev/null | awk '{print $1}'); \
            if [ -z \"$NODE_IP_VAL\" ]; then \
                NODE_IP_VAL=$(ip -4 route get 1.1.1.1 2>/dev/null | awk '{for(i=1;i<=NF;i++) if($i==\"src\") {print $(i+1); exit}}'); \
            fi; \
            if [ -z \"$NODE_IP_VAL\" ]; then NODE_IP_VAL=127.0.0.1; fi; \
        fi; \
        GRPC_PORT_VAL=\"${CLUSTER_NODE_GRPC_PORT:-${JETTRA_GRPC_PORT:-50001}}\"; \
        REST_PORT_VAL=\"${CLUSTER_NODE_REST_PORT:-${JETTRA_REST_PORT:-60001}}\"; \
        CLUSTER_ARG=\"\"; \
        if [ \"$ROLE_UPPER\" = \"PRIMARY\" ]; then \
            if [ -n \"${JETTRA_CLUSTER_CONFIG_PATH:-}\" ]; then \
                CLUSTER_ARG=\"-Dcluster.config.path=${JETTRA_CLUSTER_CONFIG_PATH}\"; \
            elif [ -f \"/jettra/config/cluster.conf\" ] && [ ! -f \"$STATE_DIR/cluster-state.config\" ]; then \
                CLUSTER_ARG=\"-Dcluster.config.path=/jettra/config/cluster.conf\"; \
            elif [ -f \"/jettra/config/cluster.config\" ] && [ ! -f \"$STATE_DIR/cluster-state.config\" ]; then \
                CLUSTER_ARG=\"-Dcluster.config.path=/jettra/config/cluster.config\"; \
            elif [ -f \"/app/config/cluster.config\" ] && [ ! -f \"$STATE_DIR/cluster-state.config\" ]; then \
                CLUSTER_ARG=\"-Dcluster.config.path=/app/config/cluster.config\"; \
            fi; \
        fi; \
        exec java $JAVA_OPTS \
            -Dcluster.node.id=${NODE_ID_VAL} \
            -Dcluster.node.role=${ROLE_UPPER} \
            -Dcluster.node.ip=${NODE_IP_VAL} \
            -Dcluster.node.grpc.port=${GRPC_PORT_VAL} \
            -Dcluster.node.rest.port=${REST_PORT_VAL} \
            -Djettra.storage.path=${JETTRA_STORAGE_PATH:-/jettra/data} \
            -Djettra.clusterstate.path=${STATE_DIR} \
            -Djettra.storage.mode=${JETTRA_STORAGE_MODE:-OFF_HEAP} \
            -Dcluster.multinode.active=${JETTRA_MULTINODE_ACTIVE:-on} \
            -Djettra.samples.autoload=${JETTRA_SAMPLES_AUTOLOAD:-false} \
            -Dmicroprofile.config.file=/app/config/microprofile-config.properties \
            ${CLUSTER_ARG} \
            -jar /app/JettraStore.jar; \
    fi"]
```

#### Cómo Generar la Imagen Docker a partir del `Dockerfile` (`docker build`)

Antes de construir la imagen Docker, el `Dockerfile` copia el Uber JAR compilado desde `target/JettraStore-*.jar`, por lo que siempre debe ejecutarse primero el empaquetado Maven en la raíz del proyecto `JettraStore/`:

```bash
# 1. Posicionarse en la raíz del proyecto JettraStore
cd JettraStore

# 2. Compilar y generar el Uber JAR (Java 25+ / JettraTestRunner)
mvn clean package

# 3. Construir la imagen local a partir del Dockerfile del directorio actual (.)
#    -t asigna uno o más nombres/etiquetas a la imagen resultante
docker build -t jettrastore:1.0 -t jettrastore:1.0-SNAPSHOT -t jettrastore:latest .

# (Opcional) Reconstrucción limpia sin caché de capas previas
docker build --no-cache -t jettrastore:1.0 -t jettrastore:1.0-SNAPSHOT .

# 4. Verificar que la imagen fue creada correctamente y consultar su tamaño
docker images | grep jettrastore
```

> **Nota sobre conflictos de puerto (`address already in use`):** Si al ejecutar `docker compose -f docker-compose-test-cluster-nodes.yml up -d` o `docker compose -f docker-compose.yml up -d` aparece un conflicto en los puertos `50001`/`60001`, significa que otro proceso local de Java (`JettraStore`) o un contenedor previo ya está escuchando en esos puertos. Puede identificarlo y liberarlo con:
> ```bash
> # Ver qué proceso o contenedor ocupa los puertos 50001 / 60001
> ss -tlnp | grep -E "50001|60001"
> docker ps -a
>
> # Si es un proceso Java local (reemplazar <PID> por el valor mostrado por ss):
> kill <PID>
>
> # O bien lanzar docker-compose-test-cluster-nodes.yml en puertos alternativos del host sin detener el otro proceso:
> JETTRA_NODE1_GRPC_PORT=50011 JETTRA_NODE1_REST_PORT=60011 \
> JETTRA_NODE2_GRPC_PORT=50012 JETTRA_NODE2_REST_PORT=60012 \
> JETTRA_NODE3_GRPC_PORT=50013 JETTRA_NODE3_REST_PORT=60013 \
> docker compose -f docker-compose-test-cluster-nodes.yml up -d
> ```

---

### 6.2 Gestión Permanente del Estado (`cluster-state.config`) y Regla `PRIMARY` vs `SECONDARY`

Para permitir un escalado **sin límite de nodos** y evitar inconsistencias de archivos estáticos entre servidores:

| Rol de Arranque | ¿Usa `cluster.config` / `cluster.conf`? | Comportamiento al Iniciar | Persistencia de `cluster-state.config` |
| :--- | :---: | :--- | :--- |
| **`PRIMARY`** | **Opcional (exclusivo del `PRIMARY`)** | Si no existe `cluster-state.config`, puede sembrar la topología inicial desde `cluster.config`/`cluster.conf` o desde `JETTRA_CLUSTER_PEERS`. Una vez creado `cluster-state.config`, éste prevalece siempre en reinicios posteriores. | Persiste atómicamente (`.tmp` + `fsync` + `ATOMIC_MOVE`) en `<jettra.clusterstate.path>/cluster-state.config`. |
| **`SECONDARY`** | **No (nunca requiere ni monta `cluster.config`)** | Arranca escuchando en `cluster.node.ip`, `cluster.node.grpc.port` y `cluster.node.rest.port` en modo **`STANDBY`**, esperando ser detectado por el `PRIMARY` (si figura en sus pares) o añadido dinámicamente mediante `JettraStoreDriver`, `JettraStoreShell` o `JettraStoreExplorer`. | En cuanto es detectado o incorporado, recibe automáticamente `cluster-state.config` vía Raft (`TYPE_SYNC_CLUSTER_CONFIG`), lo persiste en su volumen local `jettra.clusterstate.path` y pasa a `RUNNING`. |

---

### 6.3 Despliegue con Docker Compose (`docker-compose.yml` y `docker-compose-test-cluster-nodes.yml`)

Los manifiestos Docker Compose de **JettraStore** se consolidaron en dos archivos oficiales ubicados en la raíz de `JettraStore/` (al mismo nivel que `Dockerfile`) (se eliminaron las variantes locales separadas; ambos utilizan la imagen publicada en Docker Hub `avbravo/jettrastore:1.0-SNAPSHOT` — o cualquier etiqueta configurada vía `JETTRA_DOCKER_IMAGE` — generada y publicada mediante `script/generate-docker-image-to-dockerhub.sh`):

| Archivo | Propósito | Topología |
| :--- | :--- | :--- |
| `docker-compose.yml` | Despliegue de **un nodo por servidor** (`PRIMARY` o `SECONDARY`) con auto-detección de IP LAN (`CLUSTER_NODE_IP=AUTO`) o IP explícita. | 1 nodo por máquina (`network_mode: host`) |
| `docker-compose-test-cluster-nodes.yml` | Despliegue de un **clúster completo de 3 nodos Raft** (`1 PRIMARY + 2 SECONDARY`) en una misma máquina con arranque ordenado (`node-01 -> node-02 -> node-03`). | 3 nodos en host (`50001-50003` / `60001-60003`) |

#### 6.3.1 Un Solo Nodo (`docker-compose.yml`)

Ideal para desarrollo, pruebas rápidas o para desplegar **un nodo por servidor físico/VM** parametrizando IP y rol mediante variables de entorno o archivo `.env` (ver Sección **6.4**).

**Comandos de ejecución:**
```bash
# Desde la raíz del proyecto JettraStore/ (al mismo nivel que Dockerfile)
cd JettraStore/docker
docker compose up -d

# O desde la raíz del proyecto JettraStore/
docker compose -f docker-compose.yml up -d

# Verificar salud del nodo
curl -s http://127.0.0.1:60001/api/v1/health && echo

# Detener el contenedor conservando volúmenes persistentes
docker compose -f docker-compose.yml down
```

**Contenido actual de `docker-compose.yml`:**
```yaml
# ==============================================================================
# JettraStore - Docker Compose Single-Node desde Docker Hub (Auto-detección de IP LAN)
# Archivo: docker-compose.yml
#
# Utiliza network_mode: host y resuelve automáticamente la IP real de la máquina
# mediante $(hostname -I | awk '{print $1}') (con fallback ip -4 route en Alpaquita/BusyBox)
# cuando CLUSTER_NODE_IP=AUTO (valor por defecto).
# Persiste cluster-state.config en jettra.clusterstate.path (/jettra/cluster-state).
# Solo el nodo PRIMARY puede recibir opcionalmente cluster.config vía JETTRA_CLUSTER_CONFIG_PATH.
#
# ------------------------------------------------------------------------------
# EJEMPLO 1: Nodo PRIMARY en Máquina 1 (ej. IP 192.168.60.243 — detecta IP automática)
# ------------------------------------------------------------------------------
#   CLUSTER_NODE_ID=node-01 CLUSTER_NODE_ROLE=PRIMARY \
#   JETTRA_MULTINODE_ACTIVE=on \
#   JETTRA_CLUSTER_PEERS=node-02:192.168.60.246:50001:SECONDARY \
#   docker compose up -d
#
#   (O con archivo .env en Máquina 1):
#     JETTRA_CONTAINER_NAME=jettra-node-01
#     CLUSTER_NODE_ID=node-01
#     CLUSTER_NODE_ROLE=PRIMARY
#     CLUSTER_NODE_IP=AUTO
#     JETTRA_MULTINODE_ACTIVE=on
#     JETTRA_CLUSTER_PEERS=node-02:192.168.60.246:50001:SECONDARY
#   -> docker compose --env-file .env up -d
#
# ------------------------------------------------------------------------------
# EJEMPLO 2: Nodo SECONDARY en Máquina 2 (ej. IP 192.168.60.246 — sin cluster.config)
# ------------------------------------------------------------------------------
#   JETTRA_CONTAINER_NAME=jettra-node-02 \
#   CLUSTER_NODE_ID=node-02 CLUSTER_NODE_ROLE=SECONDARY \
#   JETTRA_MULTINODE_ACTIVE=on \
#   docker compose up -d
#
#   (O con archivo .env en Máquina 2):
#     JETTRA_CONTAINER_NAME=jettra-node-02
#     CLUSTER_NODE_ID=node-02
#     CLUSTER_NODE_ROLE=SECONDARY
#     CLUSTER_NODE_IP=AUTO
#     JETTRA_MULTINODE_ACTIVE=on
#   -> docker compose --env-file .env up -d
#
# ------------------------------------------------------------------------------
# EJEMPLO 3: Nodo PRIMARY en Máquina 1 pasando la dirección IP directamente
# ------------------------------------------------------------------------------
#   JETTRA_CONTAINER_NAME=jettra-node-01 \
#   CLUSTER_NODE_ID=node-01 CLUSTER_NODE_ROLE=PRIMARY \
#   CLUSTER_NODE_IP=192.168.60.243 \
#   JETTRA_MULTINODE_ACTIVE=on \
#   JETTRA_CLUSTER_PEERS=node-02:192.168.60.246:50001:SECONDARY \
#   docker compose up -d
#
#   (O con archivo .env indicando la IP fija):
#     JETTRA_CONTAINER_NAME=jettra-node-01
#     CLUSTER_NODE_ID=node-01
#     CLUSTER_NODE_ROLE=PRIMARY
#     CLUSTER_NODE_IP=192.168.60.243
#     JETTRA_MULTINODE_ACTIVE=on
#     JETTRA_CLUSTER_PEERS=node-02:192.168.60.246:50001:SECONDARY
#   -> docker compose --env-file .env up -d
#
# ------------------------------------------------------------------------------
# EJEMPLO 4: Nodo SECONDARY en Máquina 2 pasando la dirección IP directamente
# ------------------------------------------------------------------------------
#   JETTRA_CONTAINER_NAME=jettra-node-02 \
#   CLUSTER_NODE_ID=node-02 CLUSTER_NODE_ROLE=SECONDARY \
#   CLUSTER_NODE_IP=192.168.60.246 \
#   JETTRA_MULTINODE_ACTIVE=on \
#   docker compose up -d
#
#   (O con archivo .env indicando la IP fija):
#     JETTRA_CONTAINER_NAME=jettra-node-02
#     CLUSTER_NODE_ID=node-02
#     CLUSTER_NODE_ROLE=SECONDARY
#     CLUSTER_NODE_IP=192.168.60.246
#     JETTRA_MULTINODE_ACTIVE=on
#   -> docker compose --env-file .env up -d
# ==============================================================================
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
      - JETTRA_CLUSTERSTATE_PATH=/jettra/cluster-state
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
      - JAVA_OPTS=${JAVA_OPTS:--Xms96m -Xmx384m -XX:MaxMetaspaceSize=192m -XX:MaxDirectMemorySize=192m}
    entrypoint:
      - sh
      - -c
      - |
        STATE_DIR="$${JETTRA_CLUSTERSTATE_PATH:-/jettra/cluster-state}"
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
          -Djettra.clusterstate.path=$$STATE_DIR \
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

#### 6.3.2 Clúster Completo de 3 Nodos (`docker-compose-test-cluster-nodes.yml`)

Levanta un clúster Raft completo de 3 nodos (`node-01` `PRIMARY` + `node-02` `SECONDARY` + `node-03` `SECONDARY`) usando `network_mode: host` con `127.0.0.1` (configurable vía `NODE1_IP..NODE3_IP`) y arranque secuencial (`jettra-node-01` -> `jettra-node-02` -> `jettra-node-03`), garantizando que los 3 nodos sean 100% resolubles y visibles como `ONLINE` desde `JettraStoreExplorer`, `JettraStoreShell` y `JettraStoreDriver` en el host.

**Comandos de ejecución:**
```bash
# Desde la raíz del proyecto JettraStore/ (al mismo nivel que Dockerfile)
cd JettraStore
docker compose -f docker-compose-test-cluster-nodes.yml up -d

# O desde la raíz del proyecto JettraStore/
docker compose -f docker-compose-test-cluster-nodes.yml up -d

# Verificar el estado saludable de los 3 nodos
docker compose -f docker-compose-test-cluster-nodes.yml ps
curl -s http://127.0.0.1:60001/api/v1/health && echo
curl -s http://127.0.0.1:60002/api/v1/health && echo
curl -s http://127.0.0.1:60003/api/v1/health && echo

# Detener el clúster conservando los volúmenes persistentes
docker compose -f docker-compose-test-cluster-nodes.yml down
```

**Contenido actual de `docker-compose-test-cluster-nodes.yml`:**
```yaml
# ==============================================================================
# JettraStore - Clúster de 3 Nodos Raft desde Docker Hub (avbravo/jettrastore:1.0-SNAPSHOT)
# Archivo: docker-compose-test-cluster-nodes.yml
#
# Utiliza network_mode: host con IP 127.0.0.1 (configurable vía NODE1_IP..NODE3_IP)
# para que los 3 nodos se comuniquen entre sí y sean 100% resolubles y accesibles
# como ONLINE desde JettraStoreExplorer, JettraStoreShell y JettraStoreDriver
# ejecutándose en el host (evitando hostnames internos Docker no resolubles).
#
# Topología:
#   - jettra-node-01 (PRIMARY): único nodo que admite opcionalmente cluster.config
#     (PRIMARY_CLUSTER_CONFIG_PATH) y persiste cluster-state.config en
#     jettra_hub_state_node01:/jettra/cluster-state
#   - jettra-node-02 (SECONDARY): sin cluster.config; recibe cluster-state.config
#     desde el PRIMARY y lo persiste en jettra_hub_state_node02:/jettra/cluster-state
#   - jettra-node-03 (SECONDARY): sin cluster.config; recibe cluster-state.config
#     desde el PRIMARY y lo persiste en jettra_hub_state_node03:/jettra/cluster-state
#
# Uso:
#   docker compose -f docker-compose-test-cluster-nodes.yml up -d
# ==============================================================================

services:
  # ============================================================================
  # NODO 01: PRIMARY (Líder Raft — único nodo con cluster.config opcional)
  # ============================================================================
  jettra-node-01:
    image: ${JETTRA_DOCKER_IMAGE:-avbravo/jettrastore:1.0-SNAPSHOT}
    pull_policy: ${JETTRA_PULL_POLICY:-if_not_present}
    container_name: jettra-hub-node-01
    network_mode: host
    restart: unless-stopped
    stop_grace_period: 30s
    environment:
      - CLUSTER_NODE_ID=node-01
      - CLUSTER_NODE_ROLE=PRIMARY
      - CLUSTER_NODE_IP=${NODE1_IP:-127.0.0.1}
      - CLUSTER_NODE_GRPC_PORT=${JETTRA_NODE1_GRPC_PORT:-50001}
      - CLUSTER_NODE_REST_PORT=${JETTRA_NODE1_REST_PORT:-60001}
      - JETTRA_NODE_ID=node-01
      - JETTRA_NODE_ROLE=PRIMARY
      - JETTRA_NODE_IP=${NODE1_IP:-127.0.0.1}
      - JETTRA_GRPC_PORT=${JETTRA_NODE1_GRPC_PORT:-50001}
      - JETTRA_REST_PORT=${JETTRA_NODE1_REST_PORT:-60001}
      - JETTRA_STORAGE_PATH=/jettra/data
      - JETTRA_INDEX_STORAGE_PATH=/jettra/data/indexes
      - JETTRA_CLUSTERSTATE_PATH=/jettra/cluster-state
      - JETTRA_STORAGE_MODE=${JETTRA_STORAGE_MODE:-OFF_HEAP}
      - JETTRA_MULTINODE_ACTIVE=on
      - JETTRA_CLUSTER_MULTINODE_ACTIVE=on
      - JETTRA_CLUSTER_CONFIG_PATH=${PRIMARY_CLUSTER_CONFIG_PATH:-}
      - JETTRA_CLUSTER_PEERS=node-02:${NODE2_IP:-127.0.0.1}:${JETTRA_NODE2_GRPC_PORT:-50002}:SECONDARY,node-03:${NODE3_IP:-127.0.0.1}:${JETTRA_NODE3_GRPC_PORT:-50003}:SECONDARY
      - JETTRA_ADMIN_USERNAME=${JETTRA_ADMIN_USERNAME:-admin}
      - JETTRA_ADMIN_PASSWORD=${JETTRA_ADMIN_PASSWORD:-admin-jettra}
      - JETTRA_SAMPLES_AUTOLOAD=${JETTRA_SAMPLES_AUTOLOAD:-false}
      - JAVA_OPTS=${JAVA_OPTS:--Xms96m -Xmx384m -XX:MaxMetaspaceSize=192m -XX:MaxDirectMemorySize=192m}
    mem_limit: ${JETTRA_MEM_LIMIT:-640m}
    mem_reservation: 128m
    cpus: ${JETTRA_CPUS:-1.0}
    volumes:
      - jettra_hub_data_node01:/jettra/data
      - jettra_hub_checkpoint_node01:/jettra/checkpoint
      - jettra_hub_state_node01:/jettra/cluster-state
    healthcheck:
      test: ["CMD-SHELL", "curl -fsS http://127.0.0.1:${JETTRA_NODE1_REST_PORT:-60001}/api/v1/health || exit 1"]
      interval: 10s
      timeout: 5s
      retries: 3
      start_period: 8s

  # ============================================================================
  # NODO 02: SECONDARY (Réplica Raft 1 — sin cluster.config, sincroniza del PRIMARY)
  # ============================================================================
  jettra-node-02:
    image: ${JETTRA_DOCKER_IMAGE:-avbravo/jettrastore:1.0-SNAPSHOT}
    pull_policy: ${JETTRA_PULL_POLICY:-if_not_present}
    container_name: jettra-hub-node-02
    network_mode: host
    restart: unless-stopped
    stop_grace_period: 30s
    depends_on:
      jettra-node-01:
        condition: service_healthy
    environment:
      - CLUSTER_NODE_ID=node-02
      - CLUSTER_NODE_ROLE=SECONDARY
      - CLUSTER_NODE_IP=${NODE2_IP:-127.0.0.1}
      - CLUSTER_NODE_GRPC_PORT=${JETTRA_NODE2_GRPC_PORT:-50002}
      - CLUSTER_NODE_REST_PORT=${JETTRA_NODE2_REST_PORT:-60002}
      - JETTRA_NODE_ID=node-02
      - JETTRA_NODE_ROLE=SECONDARY
      - JETTRA_NODE_IP=${NODE2_IP:-127.0.0.1}
      - JETTRA_GRPC_PORT=${JETTRA_NODE2_GRPC_PORT:-50002}
      - JETTRA_REST_PORT=${JETTRA_NODE2_REST_PORT:-60002}
      - JETTRA_STORAGE_PATH=/jettra/data
      - JETTRA_INDEX_STORAGE_PATH=/jettra/data/indexes
      - JETTRA_CLUSTERSTATE_PATH=/jettra/cluster-state
      - JETTRA_STORAGE_MODE=${JETTRA_STORAGE_MODE:-OFF_HEAP}
      - JETTRA_MULTINODE_ACTIVE=on
      - JETTRA_CLUSTER_MULTINODE_ACTIVE=on
      - JETTRA_ADMIN_USERNAME=${JETTRA_ADMIN_USERNAME:-admin}
      - JETTRA_ADMIN_PASSWORD=${JETTRA_ADMIN_PASSWORD:-admin-jettra}
      - JETTRA_SAMPLES_AUTOLOAD=${JETTRA_SAMPLES_AUTOLOAD:-false}
      - JAVA_OPTS=${JAVA_OPTS:--Xms96m -Xmx384m -XX:MaxMetaspaceSize=192m -XX:MaxDirectMemorySize=192m}
    mem_limit: ${JETTRA_MEM_LIMIT:-640m}
    mem_reservation: 128m
    cpus: ${JETTRA_CPUS:-1.0}
    volumes:
      - jettra_hub_data_node02:/jettra/data
      - jettra_hub_checkpoint_node02:/jettra/checkpoint
      - jettra_hub_state_node02:/jettra/cluster-state
    healthcheck:
      test: ["CMD-SHELL", "curl -fsS http://127.0.0.1:${JETTRA_NODE2_REST_PORT:-60002}/api/v1/health || exit 1"]
      interval: 10s
      timeout: 5s
      retries: 3
      start_period: 8s

  # ============================================================================
  # NODO 03: SECONDARY (Réplica Raft 2 — sin cluster.config, sincroniza del PRIMARY)
  # ============================================================================
  jettra-node-03:
    image: ${JETTRA_DOCKER_IMAGE:-avbravo/jettrastore:1.0-SNAPSHOT}
    pull_policy: ${JETTRA_PULL_POLICY:-if_not_present}
    container_name: jettra-hub-node-03
    network_mode: host
    restart: unless-stopped
    stop_grace_period: 30s
    depends_on:
      jettra-node-01:
        condition: service_healthy
      jettra-node-02:
        condition: service_healthy
    environment:
      - CLUSTER_NODE_ID=node-03
      - CLUSTER_NODE_ROLE=SECONDARY
      - CLUSTER_NODE_IP=${NODE3_IP:-127.0.0.1}
      - CLUSTER_NODE_GRPC_PORT=${JETTRA_NODE3_GRPC_PORT:-50003}
      - CLUSTER_NODE_REST_PORT=${JETTRA_NODE3_REST_PORT:-60003}
      - JETTRA_NODE_ID=node-03
      - JETTRA_NODE_ROLE=SECONDARY
      - JETTRA_NODE_IP=${NODE3_IP:-127.0.0.1}
      - JETTRA_GRPC_PORT=${JETTRA_NODE3_GRPC_PORT:-50003}
      - JETTRA_REST_PORT=${JETTRA_NODE3_REST_PORT:-60003}
      - JETTRA_STORAGE_PATH=/jettra/data
      - JETTRA_INDEX_STORAGE_PATH=/jettra/data/indexes
      - JETTRA_CLUSTERSTATE_PATH=/jettra/cluster-state
      - JETTRA_STORAGE_MODE=${JETTRA_STORAGE_MODE:-OFF_HEAP}
      - JETTRA_MULTINODE_ACTIVE=on
      - JETTRA_CLUSTER_MULTINODE_ACTIVE=on
      - JETTRA_ADMIN_USERNAME=${JETTRA_ADMIN_USERNAME:-admin}
      - JETTRA_ADMIN_PASSWORD=${JETTRA_ADMIN_PASSWORD:-admin-jettra}
      - JETTRA_SAMPLES_AUTOLOAD=${JETTRA_SAMPLES_AUTOLOAD:-false}
      - JAVA_OPTS=${JAVA_OPTS:--Xms96m -Xmx384m -XX:MaxMetaspaceSize=192m -XX:MaxDirectMemorySize=192m}
    mem_limit: ${JETTRA_MEM_LIMIT:-640m}
    mem_reservation: 128m
    cpus: ${JETTRA_CPUS:-1.0}
    volumes:
      - jettra_hub_data_node03:/jettra/data
      - jettra_hub_checkpoint_node03:/jettra/checkpoint
      - jettra_hub_state_node03:/jettra/cluster-state
    healthcheck:
      test: ["CMD-SHELL", "curl -fsS http://127.0.0.1:${JETTRA_NODE3_REST_PORT:-60003}/api/v1/health || exit 1"]
      interval: 10s
      timeout: 5s
      retries: 3
      start_period: 8s

volumes:
  jettra_hub_data_node01:
    name: jettra_hub_data_node01
    driver: local
  jettra_hub_data_node02:
    name: jettra_hub_data_node02
    driver: local
  jettra_hub_data_node03:
    name: jettra_hub_data_node03
    driver: local
  jettra_hub_checkpoint_node01:
    name: jettra_hub_checkpoint_node01
    driver: local
  jettra_hub_checkpoint_node02:
    name: jettra_hub_checkpoint_node02
    driver: local
  jettra_hub_checkpoint_node03:
    name: jettra_hub_checkpoint_node03
    driver: local
  jettra_hub_state_node01:
    name: jettra_hub_state_node01
    driver: local
  jettra_hub_state_node02:
    name: jettra_hub_state_node02
    driver: local
  jettra_hub_state_node03:
    name: jettra_hub_state_node03
    driver: local
```

---

### 6.4 Clúster en Máquinas con IPs Distintas (`192.168.60.243` `PRIMARY` y `192.168.60.246` `SECONDARY`) con `docker-compose.yml`

#### ¿El contenedor detecta automáticamente la IP de la máquina o debo configurarla?

> **¡Sí! Ya la detecta automáticamente.**  
> `docker-compose.yml` está configurado con **`network_mode: host`** y `CLUSTER_NODE_IP=${CLUSTER_NODE_IP:-AUTO}`. Al arrancar el contenedor, el `entrypoint` ejecuta `$(hostname -I | awk '{print $1}')` (con fallback automático a `ip -4 route get 1.1.1.1` para BusyBox/Alpaquita) sobre las interfaces reales del servidor y obtiene directamente la IP LAN física (`192.168.60.243` en la Máquina 1 y `192.168.60.246` en la Máquina 2) sin necesidad de editar el archivo YAML ni escribir manualmente la IP local.  
> Si alguna máquina tiene múltiples tarjetas de red y desea forzar una IP específica, basta con definir `CLUSTER_NODE_IP=<ip>` por línea de comandos o en `.env`.

#### Requisitos de Red / Firewall en Ambas Máquinas

Abrir los puertos TCP `50001` (Raft/gRPC) y `60001` (REST/Health) en ambos servidores:
```bash
sudo ufw allow from 192.168.60.0/24 to any port 50001 proto tcp
sudo ufw allow from 192.168.60.0/24 to any port 60001 proto tcp
sudo ufw reload
```

#### Configuración en Máquina 1 — Nodo `PRIMARY` (`192.168.60.243`)

1. **Opción A — Comando directo (auto-detección de IP `192.168.60.243`):**
   ```bash
   CLUSTER_NODE_ID=node-01 CLUSTER_NODE_ROLE=PRIMARY \
   JETTRA_MULTINODE_ACTIVE=on \
   JETTRA_CLUSTER_PEERS=node-02:192.168.60.246:50001:SECONDARY \
   docker compose up -d
   ```

2. **Opción B — Con archivo `.env` en Máquina 1:**
   ```dotenv
   JETTRA_CONTAINER_NAME=jettra-node-01
   CLUSTER_NODE_ID=node-01
   CLUSTER_NODE_ROLE=PRIMARY
   CLUSTER_NODE_IP=AUTO
   CLUSTER_NODE_GRPC_PORT=50001
   CLUSTER_NODE_REST_PORT=60001
   JETTRA_MULTINODE_ACTIVE=on
   JETTRA_CLUSTER_PEERS=node-02:192.168.60.246:50001:SECONDARY
   ```
   ```bash
   docker compose --env-file .env up -d
   ```

#### Configuración en Máquina 2 — Nodo `SECONDARY` (`192.168.60.246`)

Copie el **mismo** archivo `docker-compose.yml` sin editarlo y **sin copiar `cluster.config`** a la Máquina 2 (`192.168.60.246`). Con `CLUSTER_NODE_IP=AUTO`, el contenedor detecta automáticamente `192.168.60.246`:

1. **Opción A — Comando directo (auto-detección de IP `192.168.60.246`):**
   ```bash
   JETTRA_CONTAINER_NAME=jettra-node-02 \
   CLUSTER_NODE_ID=node-02 CLUSTER_NODE_ROLE=SECONDARY \
   JETTRA_MULTINODE_ACTIVE=on \
   docker compose up -d
   ```

2. **Opción B — Con archivo `.env` en Máquina 2:**
   ```dotenv
   JETTRA_CONTAINER_NAME=jettra-node-02
   CLUSTER_NODE_ID=node-02
   CLUSTER_NODE_ROLE=SECONDARY
   CLUSTER_NODE_IP=AUTO
   CLUSTER_NODE_GRPC_PORT=50001
   CLUSTER_NODE_REST_PORT=60001
   JETTRA_MULTINODE_ACTIVE=on
   ```
   ```bash
   docker compose --env-file .env up -d
   ```

#### Ejecución Pasando la Dirección IP Directamente (`CLUSTER_NODE_IP`)

Si el servidor tiene múltiples interfaces de red o prefiere indicar explícitamente la IP fija en lugar de `AUTO`:

* **Máquina 1 — `PRIMARY` (`192.168.60.243`):**
  ```bash
  JETTRA_CONTAINER_NAME=jettra-node-01 \
  CLUSTER_NODE_ID=node-01 CLUSTER_NODE_ROLE=PRIMARY \
  CLUSTER_NODE_IP=192.168.60.243 \
  JETTRA_MULTINODE_ACTIVE=on \
  JETTRA_CLUSTER_PEERS=node-02:192.168.60.246:50001:SECONDARY \
  docker compose up -d
  ```

* **Máquina 2 — `SECONDARY` (`192.168.60.246`, sin `cluster.config`):**
  ```bash
  JETTRA_CONTAINER_NAME=jettra-node-02 \
  CLUSTER_NODE_ID=node-02 CLUSTER_NODE_ROLE=SECONDARY \
  CLUSTER_NODE_IP=192.168.60.246 \
  JETTRA_MULTINODE_ACTIVE=on \
  docker compose up -d
  ```

#### Sincronización Automática o Incorporación Dinámica

* **Si declaró `JETTRA_CLUSTER_PEERS=node-02:192.168.60.246:50001:SECONDARY` en el `PRIMARY`:** En cuanto la Máquina 2 inicia, el `PRIMARY` (`192.168.60.243`) la detecta por latido Raft, le transfiere automáticamente `cluster-state.config` (almacenado en `/jettra/cluster-state/cluster-state.config` de la Máquina 2) y replica todas las bases de datos.
* **Si NO declaró `JETTRA_CLUSTER_PEERS` en el `PRIMARY`:** La Máquina 2 arranca en modo `STANDBY` y puede añadirse en caliente desde **`JettraStoreShell`**, **`JettraStoreExplorer`** (`/cluster`) o **`JettraStoreDriver`**:
  ```sql
  -- Desde JettraStoreShell conectado al PRIMARY (192.168.60.243:50001)
  ADD NODE node-02 192.168.60.246 50001 SECONDARY
  SHOW NODES
  ```
* **Verificación rápida desde cualquiera de las dos máquinas:**
  ```bash
  curl -s http://192.168.60.243:60001/api/v1/health && echo
  curl -s http://192.168.60.246:60001/api/v1/health && echo
  curl -s http://192.168.60.243:60001/api/v1/cluster/state.config && echo
  ```
* **Para conectar clientes (`JettraStoreExplorer` / `JettraStoreShell` / `JettraStoreDriver`):**
  ```properties
  cluster.ip.nodes=192.168.60.243:50001,192.168.60.246:50001
  ```

---

### 6.5 Tutorial Práctico Paso a Paso: Despliegue en 2 Máquinas Físicas y Administración Visual con JettraStoreExplorer

En este escenario práctico demostramos la interconexión en red de dos servidores físicos o máquinas virtuales independientes utilizando Docker y la imagen oficial `avbravo/jettrastore:1.0-SNAPSHOT`, administrando el clúster visualmente a través de la consola web **JettraStoreExplorer**.

#### 6.5.1 Topología y Arquitectura del Entorno de Red

El clúster está conformado por dos nodos distribuidos en la misma subred local (`192.168.60.0/24`):

![Topología de Clúster de 2 Nodos en Red](images/07-mapa.png)

| Parámetro | Máquina 1 (Servidor Principal) | Máquina 2 (Servidor Secundario) |
| :--- | :--- | :--- |
| **Rol en el Clúster** | **`PRIMARY`** (Líder Raft) | **`SECONDARY`** (Réplica Raft) |
| **Identificador del Nodo** | `node-01` | `node-05` *(o `node-02`)* |
| **Nombre del Contenedor** | `jettra-node-01` | `jettra-node-05` |
| **Dirección IP LAN** | `192.168.60.243` | `192.168.60.246` |
| **Puerto gRPC (Raft/Driver)** | `50001` | `50001` |
| **Puerto REST (Health/API)** | `60001` | `60001` |
| **Modo de Red Docker** | `network_mode: host` | `network_mode: host` |
| **Semilla `cluster.config`** | Opcional (solo en PRIMARY) | **Ninguna** (prohibido montarla en SECONDARY) |
| **Estado Persistente** | `/jettra/cluster-state/cluster-state.config` | `/jettra/cluster-state/cluster-state.config` |

> [!IMPORTANT]
> **Ventaja de `network_mode: host` y Auto-Detección:**  
> Ambos servidores ejecutan exactamente el mismo archivo `docker-compose.yml` sin necesidad de modificarlo. Gracias a `network_mode: host` y `CLUSTER_NODE_IP=AUTO`, el contenedor detecta de forma nativa la IP LAN física del host (`192.168.60.243` en la Máquina 1 y `192.168.60.246` en la Máquina 2). La personalización de cada máquina se efectúa exclusivamente mediante un archivo `.env` local.

---

#### 6.5.2 Paso 1: Configurar y Levantar el Nodo PRIMARY (Máquina 1: `192.168.60.243`)

1. **Crear el directorio y copiar el archivo oficial `docker-compose.yml`:**
   ```bash
   mkdir -p ~/jettrastore-primary && cd ~/jettrastore-primary
   cp /ruta/a/JettraStore/docker-compose.yml .
   ```

2. **Crear el archivo `.env` para la Máquina 1:**
   ```dotenv
   # Configuración de Entorno para Máquina 1 (PRIMARY)
   JETTRA_CONTAINER_NAME=jettra-node-01
   CLUSTER_NODE_ID=node-01
   CLUSTER_NODE_ROLE=PRIMARY
   CLUSTER_NODE_IP=AUTO
   CLUSTER_NODE_GRPC_PORT=50001
   CLUSTER_NODE_REST_PORT=60001
   JETTRA_MULTINODE_ACTIVE=on
   JETTRA_STORAGE_MODE=OFF_HEAP
   JETTRA_ADMIN_USERNAME=admin
   JETTRA_ADMIN_PASSWORD=admin-jettra
   ```

3. **Iniciar el contenedor:**
   ```bash
   docker compose --env-file .env up -d
   ```

4. **Verificar el estado de salud del nodo:**
   ```bash
   curl -s http://127.0.0.1:60001/api/v1/health | jq .
   ```
   *Respuesta esperada:*
   ```json
   {
     "status": "UP",
     "node_id": "node-01",
     "role": "PRIMARY",
     "storage_mode": "OFF_HEAP",
     "active_databases": 0
   }
   ```

---

#### 6.5.3 Paso 2: Configurar y Levantar el Nodo SECONDARY (Máquina 2: `192.168.60.246`)

1. **Crear el directorio y copiar el mismo archivo `docker-compose.yml`:**
   ```bash
   mkdir -p ~/jettrastore-secondary && cd ~/jettrastore-secondary
   # Copiar el docker-compose.yml idéntico desde el repositorio o la Máquina 1
   scp usuario@192.168.60.243:~/jettrastore-primary/docker-compose.yml .
   ```

2. **Crear el archivo `.env` para la Máquina 2:**
   ```dotenv
   # Configuración de Entorno para Máquina 2 (SECONDARY)
   # Nota: NO requiere cluster.config; sincroniza el estado automáticamente desde el PRIMARY.
   JETTRA_CONTAINER_NAME=jettra-node-05
   CLUSTER_NODE_ID=node-05
   CLUSTER_NODE_ROLE=SECONDARY
   CLUSTER_NODE_IP=AUTO
   CLUSTER_NODE_GRPC_PORT=50001
   CLUSTER_NODE_REST_PORT=60001
   JETTRA_MULTINODE_ACTIVE=on
   JETTRA_STORAGE_MODE=OFF_HEAP
   JETTRA_ADMIN_USERNAME=admin
   JETTRA_ADMIN_PASSWORD=admin-jettra
   ```

3. **Iniciar el contenedor:**
   ```bash
   docker compose --env-file .env up -d
   ```

4. **Verificar que el nodo secundario responde en su puerto REST:**
   ```bash
   curl -s http://127.0.0.1:60001/api/v1/health | jq .
   ```
   *Respuesta esperada:*
   ```json
   {
     "status": "UP",
     "node_id": "node-05",
     "role": "SECONDARY",
     "storage_mode": "OFF_HEAP"
   }
   ```

---

#### 6.5.4 Paso 3: Gestión e Incorporación Visual con `JettraStoreExplorer`

La consola gráfica **JettraStoreExplorer** permite supervisar la topología del clúster, registrar nuevos nodos en caliente con cero tiempo de inactividad (*zero-downtime*) y auditar la persistencia de datos.

##### 1. Iniciar JettraStoreExplorer
Desde la máquina del administrador (o cualquiera de los servidores):
```bash
# Mediante Docker Compose de JettraStoreExplorer
cd JettraStoreExplorer
docker compose up -d

# O ejecutando el ejecutable JAR con Java 25+
java -jar target/JettraStoreExplorer-1.0-SNAPSHOT-uber.jar
```

##### 2. Conexión y Navegación al Módulo de Clúster
Abra el navegador en `http://localhost:8085/` (o la IP del servidor en el puerto `8085`), autentíquese con las credenciales de superusuario (`admin` / `admin-jettra`) y seleccione en el menú superior la pestaña **Clúster**:

![Vista Inicial del Clúster en JettraStoreExplorer](images/08-cluster1.png)

En la pantalla se observará el nodo `PRIMARY` (`node-01`) reportando su dirección física detectada `192.168.60.243` con los puertos gRPC `50001` y REST `60001` en estado `RUNNING`:

```properties
# ==============================================================================
# NODO 1: node-01 (PRIMARY)
# ==============================================================================
cluster.node.1.id = node-01
cluster.node.1.role = PRIMARY
cluster.node.1.ip = 192.168.60.243
cluster.node.1.grpc.port = 50001
cluster.node.1.rest.port = 60001
cluster.node.1.status = RUNNING
```

##### 3. Registrar el Nodo Secundario (`node-05`)
Haga clic en el botón superior **➕ Registrar Nuevo Nodo en el Clúster**. En la ventana modal interactiva complete los parámetros del nodo secundario:

![Formulario de Registro de Nuevo Nodo](images/09-nodos.png)

* **ID del Nodo:** `node-05`
* **Rol:** `SECONDARY`
* **Dirección IP:** `192.168.60.246`
* **Puerto gRPC:** `50001`
* **Puerto REST:** `60001`

Haga clic en **Guardar y Sincronizar**. El nodo `PRIMARY` enviará la trama Raft `TYPE_SYNC_CLUSTER_CONFIG` (`0x17`) hacia `192.168.60.246:50001`. El nodo `node-05` aceptará la configuración, la persistirá en su volumen `/jettra/cluster-state/cluster-state.config` y pasará de `STANDBY` a `ONLINE`.

##### 4. Verificación de Nodos Activos y Sincronizados
La tabla general del clúster reflejará inmediatamente a ambos nodos en estado verde operativo:

![Nodos Activos y Sincronizados en JettraStoreExplorer](images/10-nodes.png)

Ambos nodos participan ahora del consenso distribuido Raft. Cualquier base de datos creada en el `PRIMARY` (o vía REST / Shell) se replicará de inmediato al `SECONDARY`.

---

#### 6.5.5 Paso 4: Incorporación Dinámica de un Tercer Nodo (`node-03`)

Para ampliar el clúster a un quórum impar de 3 nodos (garantizando tolerancia a fallos ante la caída de un nodo), puede añadirse un tercer nodo en cualquiera de los servidores o en una tercera máquina:

1. **Crear y arrancar el nodo `node-03` con los scripts del sistema:**
   ```bash
   # Generar estructuras y scripts aislados
   ./script/create-nodes.sh

   # Navegar al directorio del nodo 3
   cd ~/jettra-node-03

   # Verificar la configuración local en config/microprofile-config.properties:
   # cluster.node.id=node-03
   # cluster.node.role=SECONDARY
   # cluster.node.ip=127.0.0.1  (o la IP física de la tercera máquina)
   # cluster.node.grpc.port=50003
   # cluster.node.rest.port=60003

   # Iniciar el nodo secundario en modo STANDBY
   ./start-node.sh
   ```

2. **Añadir el nodo al clúster:**
   - **Opción A (Visual):** Desde **JettraStoreExplorer** (`/cluster`), clic en **➕ Registrar Nuevo Nodo** indicando `node-03`, rol `SECONDARY`, puerto gRPC `50003` y REST `60003`.
   - **Opción B (CLI):** Desde **JettraStoreShell** conectado al `PRIMARY`:
     ```sql
     ADD NODE node-03 127.0.0.1 50003 SECONDARY 60003
     SHOW NODES
     ```

---

#### 6.5.6 Diagnóstico de Problemas Comunes en Producción

| Síntoma | Causa Frecuente | Solución Inmediata |
| :--- | :--- | :--- |
| **`Connection refused` en gRPC (`50001`)** | El firewall bloquea el puerto TCP entre máquinas. | Ejecutar `sudo ufw allow from 192.168.60.0/24 to any port 50001 proto tcp` en ambas máquinas. |
| **`address already in use` al arrancar** | Otro proceso Java o contenedor ocupa el puerto `50001` o `60001`. | Identificar el PID con `ss -tlnp \| grep -E "50001\|60001"` y detenerlo con `kill <PID>` o `docker stop`. |
| **El nodo SECONDARY no se conecta** | Se intentó montar `cluster.config` en el `SECONDARY`. | **Eliminar `cluster.config` del SECONDARY**. Los nodos secundarios inician en `STANDBY` y reciben el estado vía Raft. |
| **IP errónea anunciada en `SHOW NODES`** | La máquina tiene múltiples interfaces y `AUTO` tomó la interfaz equivocada. | Configurar explícitamente en el archivo `.env`: `CLUSTER_NODE_IP=192.168.60.243`. |
| **Pérdida de datos tras recrear el contenedor** | Se borraron los volúmenes de Docker (`docker compose down -v`). | Nunca usar la bandera `-v` al detener contenedores para preservar `jettrastore_hub_data` y `jettrastore_hub_state`. |

---

### 6.6 Script `script/generate-docker-image-to-dockerhub.sh` y Guía Visual de Publicación en Docker Hub (`avbravo/jettrastore`)

#### Automatización Completa con `script/generate-docker-image-to-dockerhub.sh`

Dentro del directorio `JettraStore/script/` se incluye el script **`generate-docker-image-to-dockerhub.sh`**, el cual automatiza todo el flujo de generación y publicación:
1. Detecta automáticamente la versión actual desde `pom.xml` (por ejemplo, `1.0-SNAPSHOT`).
2. Compila y empaqueta el proyecto con `mvn clean package`.
3. Construye la imagen Docker local (`jettrastore:<VERSION>` y `jettrastore:latest`) usando `JettraStore/Dockerfile`.
4. Inicia sesión en Docker Hub (`docker login -u avbravo`).
5. Etiqueta (`docker tag`) y publica (`docker push`) las imágenes `avbravo/jettrastore:<VERSION>` y `avbravo/jettrastore:latest` en Docker Hub.

**Ejecución del script:**
```bash
cd JettraStore
chmod +x script/generate-docker-image-to-dockerhub.sh
./script/generate-docker-image-to-dockerhub.sh
```

**Contenido actual de `script/generate-docker-image-to-dockerhub.sh`:**
```bash
#!/usr/bin/env bash
# Genera la imagen y la sube a Docker Hub usando la versión de pom.xml
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
POM_FILE="${PROJECT_ROOT}/pom.xml"

echo ":::::::::::::::::::::::::::::::::::::::::::::::::::::::"
echo ""
echo ""
echo " Generar la imagen y la sube a docker-hub"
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

echo "Version detectada desde pom.xml: ${VERSION}"

# 1. Compilar y empaquetar el Uber JAR (Java 25+ / JettraTestRunner)
cd "$PROJECT_ROOT"
mvn clean package

# 2. Construir la imagen Docker en el directorio del proyecto
docker build -t "jettrastore:${VERSION}" -t "jettrastore:latest" .

# 3. Verificar las imágenes locales
docker images "jettrastore"

# 4. Autenticarse en Docker Hub
docker login -u avbravo

# 5. Etiquetar la imagen local hacia Docker Hub
docker tag "jettrastore:${VERSION}" "avbravo/jettrastore:${VERSION}"
docker tag "jettrastore:${VERSION}" "avbravo/jettrastore:latest"

# 6. Publicar en Docker Hub
docker push "avbravo/jettrastore:${VERSION}"
docker push "avbravo/jettrastore:latest"
```

#### Paso 1: Crear el Repositorio en Docker Hub
1. Ingresar a `https://hub.docker.com/repositories/avbravo` y dar clic en **Create Repository**:

   ![Crear repositorio en Docker Hub](images/00-createrepository.png)

2. Indicar el nombre del repositorio (`jettrastore`) y su descripción:

   ![Datos del repositorio](images/01-datosrepository.png)

3. Confirmar los datos generales y el comando sugerido `docker push avbravo/jettrastore:tagname`:

   ![Datos generales del repositorio](images/02-datosgenerales.png)

#### Paso 2: Compilar el JAR y Construir la Imagen Local (`docker build`)
*(Automatizado por `script/generate-docker-image-to-dockerhub.sh`; también puede ejecutarse manualmente paso a paso):*
```bash
# 1. Compilar y empaquetar el Uber JAR (Java 25+ / JettraTestRunner)
cd JettraStore
mvn clean package

# 2. Construir la imagen Docker en el directorio actual
docker build -t jettrastore:1.0-SNAPSHOT -t jettrastore:latest .

# 3. Verificar las imágenes locales
docker images jettrastore
```

![Imágenes Docker locales](images/03-images.png)

#### Paso 3: Iniciar Sesión, Etiquetar (`docker tag`) y Publicar (`docker push`)
```bash
# 1. Autenticarse en Docker Hub
docker login -u avbravo
```

En la interfaz web de Docker Hub, abrir la pestaña **Tags** para gestionar las etiquetas publicadas:

![Pestaña Tags en Docker Hub](images/04-creartag.png)

```bash
# 2. Etiquetar la imagen local hacia Docker Hub
docker tag jettrastore:1.0-SNAPSHOT avbravo/jettrastore:1.0-SNAPSHOT
docker tag jettrastore:1.0-SNAPSHOT avbravo/jettrastore:latest

# 3. Publicar en Docker Hub
docker push avbravo/jettrastore:1.0-SNAPSHOT
docker push avbravo/jettrastore:latest
```

![Etiqueta publicada en Docker Hub](images/05-tag.png)

#### Paso 4: Descargar (`docker pull`), Crear Volúmenes y Ejecutar Contenedor
```bash
# Descargar la imagen desde Docker Hub
docker pull avbravo/jettrastore:1.0-SNAPSHOT
```

![Descarga de imagen con docker pull](images/06-pull.png)

```bash
# Crear volúmenes persistentes para datos y estado del clúster
docker volume create jettradata
docker volume create jettrastate

# Ejecutar un nodo PRIMARY pasando variables cluster.node.* y persistencia
docker run -d \
  --name jettrastore \
  -p 50001:50001 -p 60001:60001 \
  -e CLUSTER_NODE_ID=node-01 \
  -e CLUSTER_NODE_ROLE=PRIMARY \
  -e CLUSTER_NODE_IP=127.0.0.1 \
  -e CLUSTER_NODE_GRPC_PORT=50001 \
  -e CLUSTER_NODE_REST_PORT=60001 \
  -e JETTRA_CLUSTERSTATE_PATH=/jettra/cluster-state \
  -v jettradata:/jettra/data \
  -v jettrastate:/jettra/cluster-state \
  avbravo/jettrastore:1.0-SNAPSHOT
```

---

### 6.7 Despliegue Bare-Metal (`java -jar`), Scripts Operativos y Resolución de Conflictos de Puerto

#### Arranque con Scripts del Proyecto (`script/create-nodes.sh`, `script/start-node.sh` y `script/generate-docker-image-to-dockerhub.sh`)
```bash
# Compilar proyecto, crear imagen Docker y publicarla en Docker Hub
./script/generate-docker-image-to-dockerhub.sh

# Generar estructura aislada de nodos locales
./script/create-nodes.sh

# Iniciar un nodo PRIMARY o SECONDARY inyectando cluster.node.* y jettra.clusterstate.path
./script/start-node.sh --id node-01 --role PRIMARY --ip 192.168.60.243 --grpc 50001 --rest 60001
./script/start-node.sh --id node-02 --role SECONDARY --ip 192.168.60.246 --grpc 50001 --rest 60001
```

#### Arranque Directo con `java -jar` (Java 25+)
```bash
# Nodo PRIMARY en 192.168.60.243 (con semilla opcional cluster.config)
java --enable-preview --enable-native-access=ALL-UNNAMED -Xms128m -Xmx512m \
  -Dcluster.node.id=node-01 -Dcluster.node.role=PRIMARY -Dcluster.node.ip=192.168.60.243 \
  -Dcluster.node.grpc.port=50001 -Dcluster.node.rest.port=60001 \
  -Djettra.storage.path=/var/lib/jettrastore/data \
  -Djettra.clusterstate.path=/var/lib/jettrastore/cluster-state \
  -Dcluster.config.path=/opt/jettrastore/config/cluster.config \
  -Dcluster.multinode.active=on \
  -jar target/JettraStore-1.0-SNAPSHOT-uber.jar

# Nodo SECONDARY en 192.168.60.246 (sin cluster.config — arranca en STANDBY y sincroniza del PRIMARY)
java --enable-preview --enable-native-access=ALL-UNNAMED -Xms128m -Xmx512m \
  -Dcluster.node.id=node-02 -Dcluster.node.role=SECONDARY -Dcluster.node.ip=192.168.60.246 \
  -Dcluster.node.grpc.port=50001 -Dcluster.node.rest.port=60001 \
  -Djettra.storage.path=/var/lib/jettrastore/data \
  -Djettra.clusterstate.path=/var/lib/jettrastore/cluster-state \
  -Dcluster.multinode.active=on \
  -jar target/JettraStore-1.0-SNAPSHOT-uber.jar
```

#### Diagnóstico de Conflictos de Puerto en Ubuntu 26.04 (`ip_local_port_range`)
En Ubuntu 26.04 el rango efímero de puertos del kernel es `32768–60999`, por lo que `50001` o `60001` puede estar ocupado por otro contenedor o proceso Java previo. Verifique siempre antes de iniciar:
```bash
ss -tlnp | grep -E "50001|50002|50003|60001|60002|60003"
docker ps -a --format "table {{.ID}}\t{{.Names}}\t{{.Status}}\t{{.Ports}}"
cat /proc/sys/net/ipv4/ip_local_port_range
```

---

## 7. Integración con Clientes, Herramientas, Migrador y Pruebas (`JettraTest`)

### 7.1 Cliente `JettraStoreDriver` y Proyecto de Referencia `JettraStoreExampleSE`

El cliente oficial **`JettraStoreDriver`** (`io.jettra.driver.*`) es la pasarela de conexión en Java 25+ para interactuar de forma reactiva y distribuida con instancias de `JettraStore`, soportando balanceo de carga entre nodos, *failover* transparente con re-enrutamiento al líder Raft, compresión de tramas, serialización cero-copia y Virtual Threads.

El proyecto de referencia **`JettraStoreExampleSE`** (`JettraStoreExampleSE/guide/book.md`) actúa como arquitectura de ejemplo ejecutable de nivel empresarial que demuestra cómo integrar `JettraStoreDriver`, `JettraRules`, modelos inmutables Java `record`, el Patrón Repository, la base `examplesedb` (buckets `DEFINED` y `NONE`), índices `NUMERIC` y `AUTO_INCREMENT`, y pruebas automatizadas de resiliencia ante parada, reinicio y remoción de nodos con `JettraTest`.

#### 7.1.1 Configuración del Cliente y Conexión al Clúster

```java
import io.jettra.driver.JettraClient;
import io.jettra.driver.config.JettraClientConfig;
import io.jettra.store.core.StorageMode;

// Configuración con múltiples nodos Raft para alta disponibilidad y conmutación por error
JettraClientConfig config = JettraClientConfig.builder()
    .addClusterNode("192.168.60.243", 50001) // Nodo 1 (PRIMARY)
    .addClusterNode("192.168.60.246", 50001) // Nodo 2 (SECONDARY)
    .credentials("admin", "admin-jettra")
    .defaultDatabase("ventas_db")
    .storageMode(StorageMode.OFF_HEAP)
    .enableVirtualThreads(true)
    .heartbeatIntervalMs(3000)
    .connectionTimeoutSeconds(10)
    .build();

try (JettraClient client = JettraClient.connect(config)) {
    System.out.println("Conectado exitosamente a JettraStore en modo: " + client.getStorageMode("ventas_db"));
}
```

#### 7.1.2 Implementación del Patrón Repository con Java 25 `record`

```java
import java.util.Map;
import java.util.Optional;

// Modelo inmutable de dominio
public record Producto(String id, String nombre, double precio, int stock) {}

// Repositorio tipado desacoplado
public class ProductoRepository {
    private final JettraClient client;
    private final String database;
    private final String bucket = "productos";

    public ProductoRepository(JettraClient client, String database) {
        this.client = client;
        this.database = database;
    }

    public void guardar(Producto p) {
        Map<String, Object> data = Map.of(
            "nombre", p.nombre(),
            "precio", p.precio(),
            "stock", p.stock()
        );
        client.upsertBucketRecord(database, "JAVA_RECORD", bucket, p.id(), data);
    }

    public Optional<Producto> buscarPorId(String id) {
        Map<String, Object> doc = client.findRecordById(database, bucket, id);
        if (doc == null || doc.isEmpty()) return Optional.empty();
        return Optional.of(new Producto(
            id,
            (String) doc.get("nombre"),
            ((Number) doc.get("precio")).doubleValue(),
            ((Number) doc.get("stock")).intValue()
        ));
    }
}
```

---

### 7.2 Consola Interactiva `JettraStoreShell` y Verificación Real de Nodos (`show nodes`)

**JettraStoreShell** proporciona una consola interactiva basada en JLine con autocompletado, historial persistente, formateo tabular de respuestas y administración integral de bases de datos, buckets, índices y clúster Raft.

#### 7.2.1 Sesión Típica de Operación Interactiva CLI

```sql
-- 1. Conexión a la instancia o clúster
connect --host 127.0.0.1 --port 50001 --user admin --password admin-jettra

-- 2. Seleccionar o crear base de datos activa
CREATE DATABASE logistica_db
USE logistica_db

-- 3. Crear Bucket con esquema validado DEFINED
CREATE BUCKET Envios ENGINE DOCUMENT STRUCTURE DEFINED [{"atribute_name":"guia","type_atribute":"String","jettra_rules":"NOT_NULL,UNIQUE"},{"atribute_name":"pesoKg","type_atribute":"Double","jettra_rules":"POSITIVE"}]

-- 4. Crear índices sobre el bucket
CREATE BUCKET INDEX idx_envios_guia ON Envios (guia) TYPE HASH UNIQUE
CREATE BUCKET INDEX idx_envios_peso ON Envios (pesoKg) TYPE NUMERIC

-- 5. Insertar y consultar
INSERT BUCKET Envios {"guia":"GUIA-9901","pesoKg":12.5,"destino":"Chiriquí"}
SELECT * FROM Envios WHERE pesoKg > 10.0

-- 6. Paginación en consola interactiva
PAGE_SIZE 25
NEXT
SHOW NODES
```

#### 7.2.1 Verificación Real de Salud e Identidad en `show nodes` (Sin Falsos Positivos)
El comando `show nodes` (en coordinación con `JettraClient.probeJettraNode` en **JettraStoreDriver**) verifica en tiempo real tanto la salud como la identidad del nodo antes de marcarlo como activo:

1. Descarta direcciones comodín inválidas (`0.0.0.0`, `::`, `*`) para sondeos de cliente.
2. Consulta el endpoint REST `/api/v1/health` esperando código `HTTP 200` con JSON válido de JettraStore (`"status":"UP"` y campo `"node_id"`) coincidente con el nodo configurado.
3. Si REST no está expuesto, ejecuta un *handshake* binario Raft (`TYPE_HEARTBEAT` → `TYPE_HEARTBEAT_ACK`) sobre el puerto gRPC.
4. Si ningún nodo responde o si el puerto está ocupado por otro servicio distinto a JettraStore, el nodo se reporta de manera coherente como **Estado `STOPPED`**, **Estado Raft `DISCONNECTED`**, **Rol `UNKNOWN`** y **Offload Bytes `N/A`** (nunca como `RUNNING`, `LEADER` o `FOLLOWER`).
5. Cuando existen `0` nodos activos, `JettraStoreShell` bloquea de forma consistente los comandos operativos de base de datos manteniendo activos los comandos locales y de diagnóstico (`help`, `status`, `show nodes`, `connect`, `start node`, `exit`).


### 7.3 Consola Web `JettraStoreExplorer` y Migrador PostgreSQL a JettraStore (RF-17)

El ecosistema JettraStore integra capacidades de migración fluida desde motores relacionales **PostgreSQL**, permitiendo a las organizaciones modernizar sus esquemas hacia la arquitectura multimodelo de **JettraStore** (Buckets `DEFINED` o `NONE` con índices `BTREE`, `NUMERIC` y `AUTO_INCREMENT`) y generar automáticamente una arquitectura backend limpia en **Java 25+** con `JettraServer`, `JettraRules`, `JettraJWT` y `JettraStoreDriver`.

#### 1. Disponibilidad en Herramientas
- **Web UI (`JettraStoreExplorer`):** Ruta interactiva `/migrator` con formulario de conexión, carga de script `.sql` con análisis/creación directa en `JettraStore`, inspección detallada de tablas/columnas, métricas en vivo y descarga directa del `.zip` del proyecto backend.
- **CLI (`JettraStoreShell`):** Comandos interactivos **`migrate`** (conexión directa a PostgreSQL con banderas `--host`, `--port`, `--db`, `--target-db`, `--target-engine`, `--dry-run`, etc.) e **`import sql <ruta.sql> [DB <nombre>] [ENGINE <DOCUMENT|JAVA_RECORD>] [--dry-run]`** para importar scripts `.sql` con resumen de buckets/registros y reporte de advertencias (RF-52). Asimismo, `STATS`, `SHOW BUCKETS` y `SHOW RECORDS` sincronizan automáticamente el snapshot desde `PRIMARY`/`SECONDARY` mostrando **`Buckets Totales`**, conteos por bucket y uso real de `MemTable`.

#### 2. Preservación Crítica de Tipos
- **Decimales de Alta Precisión:** Las columnas `NUMERIC` y `DECIMAL` se leen y transfieren mediante `BigDecimal` sin conversión a tipos de punto flotante primitivos, preservando escala y precisión absoluta.
- **Fechas y Marcas de Tiempo:**
  - `TIMESTAMPTZ` / `TIMESTAMP` se representan en formato estándar ISO-8601 (`YYYY-MM-DDTHH:mm:ss.SSSSSSZ`).
  - `DATE` se conserva como `LocalDate` (`YYYY-MM-DD`).
- **Identificadores `JettraId`:** Cada registro transferido conserva o recibe un `JettraId` canónico hexadecimal de 32 caracteres vinculado al contexto de la base de datos y Bucket destino.


### 7.4 Pruebas Automatizadas Exclusivas con `JettraTest`

Todo el ecosistema (`JettraStore`, `JettraStoreDriver`, `JettraStoreShell`, `JettraStoreExplorer`, `JettraStoreMeter`) utiliza **exclusivamente `JettraTest`** (`io.jettra.test.*`) como framework nativo de pruebas automatizadas en **Java 25+**, sin dependencias de Helidon ni de JUnit.

#### 7.4.1 Anotaciones y Ejecución en Maven
- **Anotaciones principales:** `@Test`, `@BeforeAll`, `@AfterAll`, `@BeforeEach`, `@AfterEach`, `@DisplayName` y aserciones mediante `JettraAssert`.
- **Ejecución aislada:** Cada módulo invoca `io.jettra.test.JettraTestRunner` mediante `exec-maven-plugin` (`mvn test` / `mvn clean verify`), manteniendo `<skipTests>true</skipTests>` en `maven-surefire-plugin` para evitar ejecuciones duplicadas.

```bash
# Compilar y verificar todo el ecosistema jettrastorecontainers con cierre garantizado de instancias y puertos
mvn clean verify

# Verificar módulo servidor JettraStore (Java 25+ con Panama FFM)
cd JettraStore && mvn test

# Instalar Driver y ejecutar pruebas de JettraStoreShell (incluyendo show nodes y validación de nodos activos)
cd ../JettraStoreDriver && mvn install
cd ../JettraStoreShell && mvn test
```

### 7.5 Consolidación Operativa en Contenedores, Script `start-node.sh` y Cierre Limpio en Pruebas (RF-36)

1. **Cierre garantizado de instancias y procesos de prueba (`mvn clean verify`):**
   - `JettraStoreServer`, `JettraClusterTransportServer` y `App` (`JettraStoreExplorer`) mantienen un registro central de instancias iniciadas en la JVM junto con `stopAllActiveServers()` / `stopAllActiveTransports()` / `stopAllApplications()` y *Shutdown Hooks* automáticos.
   - Al concluir cada método de prueba (`finally`), cada suite (`@AfterAll`) y al finalizar `mvn clean verify`, se detienen todas las instancias de prueba, se cierran los subprocesos hijos lanzados por el test (sin afectar nunca procesos externos ajenos a la ejecución de prueba) y se verifica mediante `awaitTcpPortAvailable(...)` que todos los puertos TCP/gRPC/REST queden liberados.
   - `JettraClusterStateBackupManager` respalda automáticamente cualquier `cluster-state.config` preexistente en `jettra.clusterstate.path` como `cluster-state.config-backup` y lo restaura al finalizar la suite.

2. **`Dockerfile` y manifiestos `docker-compose` bajo modelo `PRIMARY` / `SECONDARY`:**
   - **Nodo `PRIMARY` (`jettra-node-01`):** Único servicio que monta o utiliza `cluster.config` (`JETTRA_CLUSTER_CONFIG_PATH=/jettra/config/cluster.config`) como semilla inicial cuando aún no existe `cluster-state.config` en `/jettra/cluster-state`.
   - **Nodos `SECONDARY` (`jettra-node-02`, `jettra-node-03`, ...):** En `docker-compose.yml`, `JettraStore/docker/docker-compose.yml`, `JettraStore/docker/hub/docker-compose-hub.yml` (`avbravo/jettrastore:1.0-SNAPSHOT`), `JettraStore/docker/ip/docker-compose-node-servers.yml` y `docker-compose-only-node-servers.yml`, arrancan **sin exigir `cluster.config`**, persisten `/jettra/cluster-state` (`JETTRA_CLUSTERSTATE_PATH=/jettra/cluster-state`) en su volumen dedicado y esperan detección por el `PRIMARY` o incorporación dinámica para recibir `cluster-state.config`.
   - **Shell y Explorer:** `JettraStoreShell/Dockerfile`, `JettraStoreExplorer/Dockerfile` y sus `docker-compose.yml` no requieren `cluster.config`; persisten `connection.config` en `/app/config` (`JETTRA_CONNECTION_CONFIG_DIR=/app/config`), se conectan mediante `CLUSTER_IP_NODES` (`cluster.ip.nodes`) y persisten su caché de estado en `/app/cluster-state` (`JETTRA_CLUSTERSTATE_PATH=/app/cluster-state`).

3. **Arranque por rol en `script/start-node.sh`:**
   ```bash
   # Nodo PRIMARY (resuelve cluster.config y jettra.clusterstate.path)
   ./script/start-node.sh node-01 PRIMARY

   # Nodo SECONDARY (arranca sin exigir cluster.config; persiste cluster-state.config al sincronizar)
   ./script/start-node.sh node-02 SECONDARY
   ```
   - `script/start-node.sh` detecta el rol (`PRIMARY` vs `SECONDARY`), resuelve y crea `jettra.clusterstate.path`, aplica `-Dcluster.config.path` automáticamente solo al rol `PRIMARY` (o cuando se indica explícitamente), y permite el arranque limpio de nodos `SECONDARY` en espera de detección/sincronización.

---

### 7.6 Arranque por Endpoints en `microprofile-config.properties`, Eventos `PRIMARY`/`SECONDARY` y Diagnóstico Interactivo (RF-37)

Cada nodo de **JettraStore** declara su identidad y endpoints locales directamente en `microprofile-config.properties`:

```properties
cluster.node.id=node-01
cluster.node.role=PRIMARY
cluster.node.ip=127.0.0.1
cluster.node.grpc.port=50001
cluster.node.rest.port=60001
jettra.clusterstate.path=~/jettra-cluster-state/
```

#### 1. Evento 1 — Ejecución como nodo `PRIMARY`
1. Lee `cluster.node.id`, `cluster.node.role`, `cluster.node.ip`, `cluster.node.grpc.port`, `cluster.node.rest.port` y `jettra.clusterstate.path` desde `microprofile-config.properties` (o propiedades/variables equivalentes).
2. Si aún no existe `cluster-state.config` en `jettra.clusterstate.path`, localiza `cluster.config`, verifica que exista la entrada `cluster.node.<n>.id` coincidente con `cluster.node.id` y que su rol sea `PRIMARY`.
3. Valida de forma estricta **antes de publicar el estado** que `cluster.node.ip`, `cluster.node.grpc.port` y `cluster.node.rest.port` coincidan exactamente con `cluster.node.<n>.ip`, `cluster.node.<n>.grpc.port` y `cluster.node.<n>.rest.port` en `cluster.config`; ante cualquier discrepancia o ausencia, detiene el arranque de forma explícita sin crear `cluster-state.config`.
4. Superada la validación, inicializa o conserva `cluster-state.config` en `jettra.clusterstate.path` (sin sobrescribir nunca un `cluster-state.config` existente, replicándolo a los nodos incorporados y consultándolo en caso de failover).

#### 2. Evento 2 — Ejecución como nodo `SECONDARY`
1. **Sin lectura de `cluster.config`:** Todo nodo con `cluster.node.role=SECONDARY` (por ejemplo, `node-02`, `cluster.node.ip=127.0.0.1`, `cluster.node.grpc.port=50002`, `cluster.node.rest.port=60002`) **no lee ni exige** `cluster.config`.
2. Inicia escuchando en su IP y puertos declarados en `microprofile-config.properties` en estado `STANDBY`, esperando detección automática del `PRIMARY` o incorporación dinámica mediante **JettraStoreDriver**, **JettraStoreShell** (`ADD NODE`) o **JettraStoreExplorer** (`/cluster`).
3. Al detectarse o incorporarse, el `PRIMARY` actualiza `cluster-state.config` y replica la copia al nodo `SECONDARY`, que la almacena atómicamente dentro de `jettra.clusterstate.path`.

#### 3. Simplificación de `script/start-node.sh` y variables Docker (`RF-37`)
* `./script/start-node.sh` lee directamente `cluster.node.id`, `cluster.node.role`, `cluster.node.ip`, `cluster.node.grpc.port`, `cluster.node.rest.port` y `jettra.clusterstate.path` desde `microprofile-config.properties`, pasando `-Dcluster.config.path` únicamente cuando el rol es `PRIMARY`.
* En `JettraStore/Dockerfile` y los manifiestos `docker-compose` (`docker-compose.yml`, `docker-compose-single-node.yml`, `JettraStore/docker/docker-compose.yml`, `JettraStore/docker/hub/docker-compose-hub.yml` para `avbravo/jettrastore:1.0-SNAPSHOT` y `JettraStore/docker/ip/docker-compose-*.yml`), se inyectan `CLUSTER_NODE_IP`, `CLUSTER_NODE_GRPC_PORT`, `CLUSTER_NODE_REST_PORT` y `JETTRA_CLUSTERSTATE_PATH`, montando `cluster.config` únicamente en `PRIMARY`.

#### 4. Diagnóstico Diferenciado y Menú Interactivo ante Incompatibilidad en `PRIMARY`
* Si el conflicto en el arranque del `PRIMARY` ocurre contra `cluster.config` (arranque inicial sin `cluster-state.config`), el banner señala explícitamente `cluster.config`.
* Si `cluster-state.config` ya existe en `jettra.clusterstate.path` y presenta diferencias de IP o puertos respecto a `microprofile-config.properties`, el banner identifica **`cluster-state.config`** y presenta el menú de recuperación para asegurar el arranque del nodo `PRIMARY`:
  ```text
  Acciones:
  1. Modifique cluster-state.config con microprofile-config.properties
  2. Modifique microprofile-config.properties con cluster-state.config
  3. Salir
  ```
  * **Opción `1`:** Actualiza atómicamente IP y puertos en `cluster-state.config` usando los valores de `microprofile-config.properties` y continúa el arranque.
  * **Opción `2`:** Actualiza `microprofile-config.properties` (conservando comentarios y propiedades existentes) con la IP y puertos de `cluster-state.config` y continúa el arranque.
  * **Opción `3`:** Detiene el inicio de forma segura (`exit 1`).
* Los nodos **`SECONDARY`** no requieren `cluster.config` para validar el inicio y arrancan directamente con `microprofile-config.properties`.


---
### 7.7 Almacenamiento dentro de contenedor
Las imagenes almacenan dentro del contenedor la base de datos
Ver el Id del contenedor
docker ps

CONTAINER ID   IMAGE                              COMMAND                   CREATED       STATUS                   PORTS     NAMES
c6c316166dd1   avbravo/jettrastore:1.0-SNAPSHOT   "sh -c 'STATE_DIR=\"$…"   7 hours ago   Up 8 minutes (healthy)             jettrastore

docker 
Ingrese a la imagen

 docker exec -it c6c316166dd1  sh


Ingrese al directorio donde se almacenan la base de datos
cd /jettra/data

---

### 7.8 Resolución de `Bucket`s, Recuperación en Disco y Trama `TYPE_DROP_ENGINE` (RF-56)

* **Resolución segura sin creación de `Bucket`s fantasma:** `JettraDatabase.resolveDocumentBucketName(...)` y `getDocumentEngineIfPresent(...)` resuelven el `Bucket` existente sin distinguir mayúsculas/minúsculas tanto en el catálogo `bucketSchemas` como en `documentEngines`. `JettraSQLProcessor` (`SELECT`, `AGGREGATE`, `UPDATE`, `DELETE`) y `streamBucket(...)` utilizan esta ruta de solo lectura para reflejar con exactitud los registros existentes.
* **Recuperación de `<dbDir>/buckets/*.json`:** Si una base de datos persistida en disco carece de `<db>_meta.json` (o si sus registros residen en los respaldos individuales por `Bucket` en `buckets/*.json` y `buckets/*_kv.json`), `JettraDatabase.loadBucketRecordsFromDiskIfNeeded()` restaura los documentos y pares clave-valor automáticamente al cargar la base.
* **Protección de esquemas `DEFINED` y eliminación replicada (`TYPE_DROP_ENGINE`):**
  * `JettraClusterTransportServer` valida que una trama `TYPE_CREATE_ENGINE` sin payload no sobrescriba una definición `BucketMetadata` (`DEFINED`) previamente registrada.
  * La trama `JettraRaftFrame.TYPE_DROP_ENGINE` (`0x1C`) elimina el `Bucket` del catálogo y motores en el servidor `PRIMARY` y propaga la operación a los nodos `SECONDARY`.


---

### 7.9 Almacenamiento por Directorios de `Bucket`, Páginas `.jettra` e Índices Persistidos (RF-59)

Para garantizar persistencia binaria consistente y trazable por cada `Bucket` e índice:

1. **Directorios de `Bucket` y páginas binarias `.jettra` (`JettraBucketPageStore`):**
   - En los modos persistentes **`OFF-HEAP`** y **`DISK-MEMORY`**, cada `Bucket` se persiste dentro de `<jettra.storage.path>/<db>/buckets/<bucket>/` como un directorio propio con páginas numeradas **`page_000001.jettra`**, **`page_000002.jettra`**, etc.
   - Cada página `.jettra` incluye encabezado binario (`magic=JTRP`, versión de formato, número de página, tipo de motor, nombre del bucket, conteo de registros, tamaño de payload) y verificación de integridad **CRC32** al leer.
   - En modo **`JVM-RAM`**, todas las operaciones de `Bucket`s, registros e índices permanecen estrictamente en memoria sin escribir archivos ni directorios en disco.
2. **Persistencia y sincronización de índices (`.idx.jettra`):**
   - `JettraIndexManager` persiste los índices secundarios (`BTREE`, `HASH`, `SPARSE`, `NUMERIC`, `AUTO_INCREMENT`) y sus secuencias tanto en `<storagePath>/<db>_indexes.json` / `_sequences.json` como por bucket en `<dbDir>/buckets/<bucket>/<bucket>.idx.jettra` (con checksum CRC32), manteniendo actualizado el conteo vivo `entriesCount` en cada inserción/eliminación.
   - Al abrir o recuperar una base de datos (`JettraDatabase.loadBucketRecordsFromDiskIfNeeded()` + `synchronizeLoadedIndexesWithEngines()`), `JettraStore` recupera los registros desde las páginas `.jettra` verificadas y reconstruye/sincroniza las estructuras de índice en memoria y las secuencias `AUTO_INCREMENT`.
3. **Verificación automatizada (`JettraTestRunner`):**
   - `BucketDirectoryPageAndIndexTest` valida creación de directorios de bucket, particionamiento en múltiples páginas `.jettra`, detección de corrupción CRC32, recuperación completa tras reinicio sin JSON heredados y ausencia de escritura en disco bajo `JVM-RAM`.


---

### 7.10 Sincronización Total Multi-Nodo, Catch-Up y Telemetría en Tiempo Real `/api/v1/cluster/metrics` (RF-60)

1. **Replicación integral y persistencia en `SECONDARY` (`JettraClusterTransportServer`):**
   - Toda creación/eliminación de bases de datos, creación/eliminación de buckets (creando su directorio en disco en modos persistentes `OFF-HEAP`/`DISK-MEMORY`), operaciones CRUD de registros (`PUT`/`DELETE` KV y Documentos) e índices invoca `db.flushPersistentStorage()` en cada réplica `SECONDARY` y emite eventos `ClusterLiveEvent.TYPE_DATA_TRANSFER` junto con procesos vivos de replicación (`Replicating Bucket`, `Transferring .jettra page`, `Replicating Index`).
2. **Catch-up automático y estado de sincronización (`JettraStoreServer`):**
   - Al incorporarse o reconectarse un nodo `SECONDARY`, marca su estado como `SYNCING`, solicita el catálogo e instantáneas completas al `PRIMARY`, registra `Catch-up completed` y vuelve a `ONLINE`.
3. **Endpoint de telemetría por nodo (`GET /api/v1/cluster/metrics`):**
   - Expone en tiempo real el rol, estado (`ONLINE`/`SYNCING`/`DEGRADED`), inventario local completo (`databaseCount`, `totalBuckets`, `totalRecords`, `totalBytes`, detalle por base de datos y bucket), procesos activos (`activeProcesses`) y eventos recientes (`recentEvents`).
4. **Cobertura `JettraTestRunner`:** `RealTimeSyncAndMetricsTest` verifica replicación completa en un clúster de 3 nodos (`PRIMARY` + 2 `SECONDARY`), paridad de conteos en `/api/v1/cluster/metrics` y catch-up automático tras caída y reconexión de `node-03`.


---

### 7.11 Ajuste de Memoria JVM (`2 GB` Heap) en Docker Compose para `JettraStoreShell` y `JettraStoreExplorer` (RF-61)

Para soportar instantáneas remotas extensas (`TYPE_SYNC_DATA_RESP`), importación y análisis de scripts `.sql` de PostgreSQL (`/migrator` e `import`), consultas analíticas y exploración web/CLI de buckets con alto volumen de páginas `.jettra` sin riesgo de `OutOfMemoryError`, **RF-61** eleva la reserva máxima de Heap a **`2 GB` (`-Xmx2g`)** en los descriptores Docker Compose de **`JettraStoreShell`** y **`JettraStoreExplorer`**, ajustando proporcionalmente Metaspace, memoria directa (*Off-Heap* / Project Panama FFM) y los límites cgroup del contenedor.

#### 1. Configuración Anterior vs. Nueva Configuración (`JAVA_OPTS` y Límites de Contenedor)

| Servicio / Archivo | Configuración Anterior (Comentada) | Nueva Configuración JVM (`JAVA_OPTS`) | Límite de Contenedor (`mem_limit` / `mem_reservation`) | Flags Java 25+ / TTY |
| :--- | :--- | :--- | :---: | :--- |
| **`jettra-shell`** (`JettraStoreShell/docker-compose.yml`) | `# - JAVA_OPTS=${JAVA_OPTS:--Xms48m -Xmx192m -XX:MaxMetaspaceSize=128m -XX:MaxDirectMemorySize=96m}` | `-Xms512m -Xmx2g -XX:MaxMetaspaceSize=256m -XX:MaxDirectMemorySize=512m -XX:+UseZGC -XX:+UseCompactObjectHeaders` | `3200m` / `512m` | `stdin_open: true`, `tty: true`, Generational ZGC + Compact Object Headers |
| **`jettrastore-explorer`** (`JettraStoreExplorer/docker-compose.yml`) | `# - JAVA_OPTS=${JAVA_OPTS:--Xms96m -Xmx384m -XX:MaxMetaspaceSize=192m -XX:MaxDirectMemorySize=128m}` | `-Xms512m -Xmx2g -XX:MaxMetaspaceSize=384m -XX:MaxDirectMemorySize=512m -XX:+UseZGC -XX:+UseCompactObjectHeaders` | `3584m` / `512m` | `restart: unless-stopped`, Generational ZGC + Compact Object Headers |
| **Compose raíz (`docker-compose.yml`, `docker-compose-single-node.yml`)** | `-Xms48m/-Xmx192m` (Shell) y `-Xms96m/-Xmx384m` (Explorer) | Mismos perfiles de `2g` heap (sobrescribibles mediante `JETTRA_SHELL_JAVA_OPTS` y `JETTRA_EXPLORER_JAVA_OPTS`) + flags `-D` de red del clúster | `3200m` (Shell) / `3584m` (Explorer) | Preserva red interna del clúster y modo interactivo en Shell |

#### 2. Presupuesto Total de Memoria del Contenedor (Evitando OOM Kill)

En contenedores Linux con `mem_limit`, Docker cuenta la **memoria total del proceso** (no solo el Heap `-Xmx`), por lo que el límite del servicio debe cubrir la suma de todas las regiones de la JVM 25+:

$$\text{Memoria Contenedor} \ge \text{Heap } (-Xmx) + \text{Metaspace} + \text{DirectMemory} + \text{Overhead Nativo (CodeCache, Stacks, ZGC, musl)}$$

* **JettraStoreShell (`mem_limit: 3200m`):** `2048 MB` (Heap máx.) + `256 MB` (Metaspace) + `512 MB` (Direct Memory FFM/gRPC) + `~384 MB` (CodeCache/Threads/ZGC) = **`3200 MB`**. Con `-Xms512m`, el arranque en modo interactivo (`stdin_open: true`, `tty: true`) sigue siendo inmediato y solo expande memoria según demanda.
* **JettraStoreExplorer (`mem_limit: 3584m`):** `2048 MB` (Heap máx.) + `384 MB` (Metaspace para CDI/Weld, JettraFlux, Jackson y migrador) + `512 MB` (Direct Memory) + `~640 MB` (CodeCache/Virtual Threads/buffers HTTP/ZGC) = **`3584 MB`**.
* **Nota técnica Java 25+:** En JDK 25 (`bellsoft/liberica-runtime-container:jre-25-stream-musl`), **`-XX:+UseZGC`** activa **Generational ZGC** de forma predeterminada (la opción `-XX:+ZGenerational` fue retirada en JDK 24 y emite advertencia si se especifica), operando junto a `-XX:+UseCompactObjectHeaders` (y `--enable-preview --enable-native-access=ALL-UNNAMED` heredados vía `JAVA_TOOL_OPTIONS` del `Dockerfile`).

#### 3. Fragmentos de Configuración Aplicados

**`JettraStoreShell/docker-compose.yml`:**
```yaml
    stdin_open: true
    tty: true
    restart: "no"
    # mem_limit: ${JETTRA_SHELL_MEM_LIMIT:-320m}
    # mem_reservation: 48m
    mem_limit: ${JETTRA_SHELL_MEM_LIMIT:-3200m}
    mem_reservation: 512m
    cpus: ${JETTRA_SHELL_CPUS:-1.0}
    environment:
      ...
      # - JAVA_OPTS=${JAVA_OPTS:--Xms48m -Xmx192m -XX:MaxMetaspaceSize=128m -XX:MaxDirectMemorySize=96m}
      - JAVA_OPTS=${JAVA_OPTS:--Xms512m -Xmx2g -XX:MaxMetaspaceSize=256m -XX:MaxDirectMemorySize=512m -XX:+UseZGC -XX:+UseCompactObjectHeaders}
```

**`JettraStoreExplorer/docker-compose.yml`:**
```yaml
    environment:
      ...
      # - JAVA_OPTS=${JAVA_OPTS:--Xms96m -Xmx384m -XX:MaxMetaspaceSize=192m -XX:MaxDirectMemorySize=128m}
      - JAVA_OPTS=${JAVA_OPTS:--Xms512m -Xmx2g -XX:MaxMetaspaceSize=384m -XX:MaxDirectMemorySize=512m -XX:+UseZGC -XX:+UseCompactObjectHeaders}
    # mem_limit: ${JETTRA_EXPLORER_MEM_LIMIT:-512m}
    # mem_reservation: 128m
    mem_limit: ${JETTRA_EXPLORER_MEM_LIMIT:-3584m}
    mem_reservation: 512m
    cpus: ${JETTRA_EXPLORER_CPUS:-1.5}
```

#### 4. Criterios de Validación Operativa

1. **Validación sintáctica y resolución de variables:** Ejecutar `docker compose config` (o validador YAML equivalente) en `JettraStoreShell/`, `JettraStoreExplorer/` y la raíz del repositorio antes de levantar servicios.
2. **Inspección en tiempo de ejecución:** Verificar que los contenedores reciben el heap y el GC esperados (`docker exec <contenedor> jcmd 1 VM.flags` o logs de inicio).
3. **Respeto de presupuesto del host:** Asegurar que en despliegues combinados en el mismo host (`3 nodos JettraStore + Explorer + Shell`) la suma de `mem_limit` no supere la RAM física disponible, pudiendo acotar temporalmente mediante variables `JETTRA_SHELL_MEM_LIMIT`, `JETTRA_EXPLORER_MEM_LIMIT`, `JETTRA_SHELL_JAVA_OPTS` o `JETTRA_EXPLORER_JAVA_OPTS`.


---

### 7.12 Parámetros `2 GB` en `microprofile-config.properties`, Dimensionamiento de `MemTable` y Precedencia (`java -jar` vs `start-node.sh`)

#### 1. Actualización de `microprofile-config.properties` a 2 GB y Evaluación de `MemTable`

En [`JettraStore/src/main/resources/META-INF/microprofile-config.properties`](../src/main/resources/META-INF/microprofile-config.properties) se actualizaron los parámetros de memoria del motor:

```properties
# MemTable y Memoria Off-Heap (Panama FFM)
# Configuración anterior: jettra.storage.memtable.size.mb=16 / jettra.storage.ram.global.limit.mb=512
jettra.storage.memtable.size.mb=128
jettra.storage.ram.global.limit.mb=2048
```

* **¿Es adecuado el tamaño de `MemTable` (`16 MB` vs `128 MB`) para un límite global de `2 GB` (`2048 MB`)?**
  * **`16 MB` quedaba subdimensionado (`0.78%` de 2 GB):** `NativeMemTable` reserva memoria nativa fuera del heap (`Arena.ofShared()`) **por cada base de datos abierta** al recibir la primera escritura. Con `16 MB`, lotes de ingesta o migraciones SQL saturan la MemTable prematuramente provocando *flushes* frecuentes hacia `.jettra`.
  * **`128 MB` es el tamaño recomendado (`6.25%` de 2 GB):** Coincide con la plantilla interna de `JettraConfigValidator`, multiplica por `8x` el búfer por base de datos para absorber picos de escritura y, al asignarse de forma perezosa (*lazy*) al primer `append(...)`, permite mantener múltiples bases activas simultáneamente dentro del presupuesto de `2048 MB` sin saturar la memoria Off-Heap ni competir con el heap de `2 GB` (`-Xmx2g`).
  * Además, `JettraStoreConfig` admite sobrescritura por `-Djettra.storage.memtable.size.mb`, `-Djettra.storage.ram.global.limit.mb`, o variables `JETTRA_MEMTABLE_SIZE_MB` / `JETTRA_RAM_GLOBAL_LIMIT_MB`.

#### 2. Jerarquía de Privilegios: Ejecución Directa `java -jar` vs `start-node.sh`

Es fundamental distinguir **dos planos distintos** de configuración: **parámetros de la JVM** (reservados antes de arrancar Java) y **propiedades de aplicación** (leídas por `JettraStoreConfig`).

| Plano / Parámetro | Ejecución directa `java -jar JettraStore-1.0-SNAPSHOT-uber.jar` | Ejecución mediante `./start-node.sh` | ¿Quién tiene privilegio efectivo? |
| :--- | :--- | :--- | :--- |
| **Memoria JVM (`-Xms`, `-Xmx2g`, `MaxMetaspaceSize`, `MaxDirectMemorySize`, `-XX:+UseZGC`, `-XX:+UseCompactObjectHeaders`)** | `microprofile-config.properties` **NO** controla el Heap JVM. Si no pasas `-Xmx2g` ni flags GC en el comando `java` (o vía `JAVA_OPTS`/`JAVA_TOOL_OPTIONS` exportadas), la JVM usa sus valores ergonómicos por defecto. | `start-node.sh` define `JETTRA_JAVA_OPTS="${JAVA_OPTS:--Xms512m -Xmx2g -XX:MaxMetaspaceSize=384m -XX:MaxDirectMemorySize=512m -XX:+UseZGC -XX:+UseCompactObjectHeaders}"` y arranca la JVM con esos flags (`--enable-preview`, `--enable-native-access=ALL-UNNAMED`). | **`start-node.sh`** (o `JAVA_OPTS` del entorno si ya está exportada antes de ejecutar `start-node.sh`). Nunca `microprofile-config.properties`. |
| **Identidad, Red y Directorio de Estado** (`cluster.node.id`, `cluster.node.role`, `cluster.node.ip`, `cluster.node.grpc.port`, `cluster.node.rest.port`, `jettra.clusterstate.path`) | `JettraStoreConfig` aplica: **1)** `-D...` en línea de comandos, **2)** Variables de entorno (`CLUSTER_NODE_*`, `JETTRA_*`), **3)** `microprofile-config.properties`, **4)** Valores por defecto. | `start-node.sh` resuelve `arg CLI ($1/$2/$3/$4)` > `ENV` > `microprofile-config.properties` y **los inyecta como `-D...`** al ejecutar `java`. Por ello, dentro de Java prevalecen los `-D...` de `start-node.sh`. | **Flags `-D` / argumentos de `start-node.sh`** > **Variables de entorno** > **`microprofile-config.properties`**. |
| **Motor de Almacenamiento y Memoria Interna** (`jettra.storage.memtable.size.mb`, `jettra.storage.ram.global.limit.mb`, `jettra.storage.mode`, `jettra.storage.path`, `jettrapolice.*`, `jettra.index.*`) | Se leen en orden `-D...` > `ENV` (`JETTRA_*`) > `microprofile-config.properties` (`-Dmicroprofile.config.file=...` o archivo ubicado por `JettraConfigValidator`). | `start-node.sh` pasa `-Dmicroprofile.config.file="${MP_CONFIG}"` pero **no** sobrescribe con `-D` estas claves por defecto, por lo que toma directamente los valores de `microprofile-config.properties` (ej. `128` MB y `2048` MB), salvo que el operador añada `-D` o variables de entorno. | **`-D...` / `ENV` explícitos > `microprofile-config.properties`** (con `start-node.sh` respetando `microprofile-config.properties` en estas claves). |

#### 3. Resumen Operativo para Despliegue con `2 GB` de Heap

* **Con `./start-node.sh`:** Obtienes automáticamente `-Xms512m -Xmx2g`, ZGC Generacional, Compact Object Headers, `Panama FFM` habilitado, más `memtable=128 MB` y `ram.global.limit=2048 MB` desde `microprofile-config.properties`.
* **Con `java -jar` directo:** Si requieres exactamente los mismos `2 GB` de Heap y flags Java 25+, debes pasarlos explícitamente en la invocación porque `microprofile-config.properties` solo gobierna la configuración interna de JettraStore:

```bash
java --enable-preview --enable-native-access=ALL-UNNAMED \
     -Xms512m -Xmx2g -XX:MaxMetaspaceSize=384m -XX:MaxDirectMemorySize=512m \
     -XX:+UseZGC -XX:+UseCompactObjectHeaders \
     -Dmicroprofile.config.file=config/microprofile-config.properties \
     -jar JettraStore-1.0-SNAPSHOT-uber.jar
```


---

### 7.13 Despliegue de `docker-compose.yml` por Nodo con `create-nodes.sh` (RF-63)

El script [`JettraStore/script/create-nodes.sh`](../script/create-nodes.sh) copia ahora el archivo `JettraStore/docker-compose.yml` dentro de cada directorio generado (`~/jettra-node-01`, `~/jettra-node-02`, `~/jettra-node-03`, ...) sin alterar nunca el archivo `docker-compose.yml` original del repositorio:

* **Nodo `PRIMARY` (`node-01`):** Conserva una copia intacta de `JettraStore/docker-compose.yml`.
* **Nodos `SECONDARY` (`node-02`, `node-03`, ...):** Reemplaza únicamente en la copia local del nodo las referencias de identidad y rol por defecto (`node-01` → `node-<NN>` y `PRIMARY` → `SECONDARY` en `CLUSTER_NODE_ID`, `CLUSTER_NODE_ROLE`, `JETTRA_NODE_ID`, `JETTRA_NODE_ROLE`, `NODE_ID_VAL` y `ROLE_UPPER`), manteniendo intactos el `docker-compose.yml` origen y la lógica condicional de arranque.


---

### 7.14 Selección Interactiva de Puertos gRPC/REST en `create-nodes.sh` (RF-64)

Al ejecutar [`JettraStore/script/create-nodes.sh`](../script/create-nodes.sh), tras indicar la cantidad de nodos, el script presenta un menú interactivo para configurar `cluster.node.grpc.port` y `cluster.node.rest.port` dentro del archivo `config/microprofile-config.properties` de cada nodo:

```text
   Configurar Puertos grpc/rest de microprofile-config.properties
1. Incrementar automaticamente los puertos con cada nodo
2. Usar los mismos puertos para todos los nodos
Ingrese 1 o 2?
```

* **Opción `1` (por defecto al presionar Enter):** Incrementa automáticamente ambos puertos a partir de los valores base leídos de `microprofile-config.properties` (ej. `node-01`: `50001`/`60001`, `node-02`: `50002`/`60002`, `node-03`: `50003`/`60003`) para ejecutar varios nodos en una misma máquina.
* **Opción `2`:** Conserva idénticos `cluster.node.grpc.port` y `cluster.node.rest.port` (`50001`/`60001` o los definidos en el `microprofile-config.properties` origen) en el nodo `PRIMARY` y en todos los nodos `SECONDARY` (útil cuando cada nodo se despliega en hosts o contenedores separados con distinta IP).


---

### 7.15 Configuración Interactiva de `cluster.node.ip` en `create-nodes.sh` (RF-65)

Adicionalmente al selector de puertos (**RF-64**), [`JettraStore/script/create-nodes.sh`](../script/create-nodes.sh) solicita al operador cómo asignar el parámetro `cluster.node.ip` en el `config/microprofile-config.properties` de cada nodo generado:

```text
Modificar cluster.node.ip de microprofile-config.properties
1. Conservar el establecido en cluster.node.ip
2. Reemplazarlo por el IP del computador actual
Seleccione 1 o 2.
```

* **Opción `1` (por defecto al presionar Enter):** Conserva el valor configurado en `cluster.node.ip` dentro de `src/main/resources/META-INF/microprofile-config.properties` (por defecto `127.0.0.1`).
* **Opción `2`:** Detecta automáticamente la IP de red activa del equipo actual mediante `ip route get 1.1.1.1 | awk '{for(i=1;i<=NF;i++) if($i=="src") {print $(i+1); exit}}'` (con respaldo `hostname -I`) y la escribe en `cluster.node.ip` de cada nodo creado.


---

### 7.16 Optimización de Replicación `PRIMARY` a `SECONDARY` (RF-66)

El subsistema de replicación de `JettraStore` implementa un pipeline binario de alto rendimiento y cero pérdida de datos entre el nodo `PRIMARY` y todos los nodos `SECONDARY`, aprovechando **Java 25 Virtual Threads**, **Project Panama (`Arena` / `MemorySegment`)**, **compresión selectiva**, **integridad CRC32**, **autenticación HMAC-SHA256 / TLS-mTLS**, **ordenamiento estricto con fencing de término**, **resincronización incremental (*catch-up*)** y **observabilidad detallada por peer**.

#### 1. Arquitectura y Protocolo Binario v2 (`JettraClusterProtocol`)

Para mantener compatibilidad total con clientes existentes (`JettraStoreDriver`, `JettraStoreShell`, `JettraStoreExplorer`), `JettraClusterProtocol` negocia de forma transparente dos versiones de trama:

* **Protocolo v1 (`MAGIC = 0x4A54 'JT'`):** Compatible con clientes heredados que envían tramas individuales.
* **Protocolo v2 (`MAGIC_V2 = 0x4A55 'JU'`):** Usado por defecto en la replicación `PRIMARY` ↔ `SECONDARY`:
  * `[2B Magic: 0x4A55]` + `[1B Flags]` (`bit 0 = COMPRESSED`, `bit 1 = AUTHENTICATED`, `bit 2 = OFFHEAP_ENCODED`) + `[4B BodyLength]`.
  * `[Body Bytes]`: Codificado en una `Arena.ofConfined()` off-heap con `MemorySegment` para minimizar copias y presión sobre `ZGC` junto con `-XX:+UseCompactObjectHeaders`.
  * **Compresión selectiva:** Si el cuerpo supera `jettra.replication.compression.threshold.bytes`, se aplica `Deflate (BEST_SPEED)` únicamente cuando reduce efectivamente el tamaño en red.
  * `[4B CRC32]`: Suma de verificación calculada sobre cabecera + cuerpo y validada **antes** de aplicar cualquier operación al motor `.jettra`; cualquier alteración produce `NACK("CORRUPT_FRAME:...")` y cierra la conexión sin corromper páginas activas.
  * `[32B HMAC-SHA256 opcional]`: Cuando `jettra.replication.auth.secret` está configurado, toda trama se firma y verifica en tiempo constante (`MessageDigest.isEqual`). Además, el canal TCP admite cifrado **TLSv1.3 / mTLS** mediante `jettra.replication.tls.enabled=true`.

#### 2. Batching, Pipelining, Backpressure y Circuit Breaker (`PeerReplicationWorker`)

Cada nodo `SECONDARY` cuenta con un worker dedicado en un **Virtual Thread** (`jettra-repl-worker-<peerId>`) sobre conexión TCP/TLS persistente (`keep-alive`):

* **Micro-batching y Pipelining:** Las mutaciones encoladas mediante `enqueuePutDocument`, `enqueueDeleteDocument`, `enqueuePutRecord`, `enqueueDeleteRecord` o `broadcastBatch` se agrupan por tamaño (`batch.max.size`), volumen (`batch.max.bytes`) o ventana temporal (`batch.flush.ms`) en tramas `TYPE_REPLICATION_BATCH (0x1D)`, despachando hasta `max.inflight.batches` lotes en *pipeline* antes de drenar las confirmaciones en orden FIFO.
* **Backpressure acotado:** Cada worker utiliza una cola acotada (`queue.capacity`). Si un `SECONDARY` está lento o saturado, el `PRIMARY` aplica espera acotada y registra `backpressureWaits` sin agotar memoria ni degradar el servicio del `PRIMARY`.
* **Reintentos y Circuit Breaker:** Ante errores transitorios se aplica *backoff* exponencial con *jitter* (`±25%`). Al alcanzar `circuit.failure.threshold` fallos consecutivos, el circuito pasa a `OPEN` durante `circuit.open.ms`, aislando el nodo caído hasta su recuperación (`HALF_OPEN` → `CLOSED`).

#### 3. Consistencia, Durabilidad, Catch-Up y Fencing en Failover

* **Secuencia monotónica estricta (`ReplicationLog`):** Cada mutación en el `PRIMARY` recibe un `logIndex` estrictamente creciente y se almacena en la ventana acotada `ReplicationLog` (`log.window.size`). El `SECONDARY` valida orden estricto:
  * **Duplicados (`seq <= lastAppliedSeq`):** Ignorados de forma idempotente (`ACK("DUPLICATE_IGNORED")`).
  * **Huecos (`seq > lastAppliedSeq + 1`):** Rechazados con `NACK("OUT_OF_ORDER:expected=...")` disparando resincronización incremental.
* **Política de durabilidad y Checkpoints (`ReplicationDurabilityMode`):**
  * `LOCAL_PERSIST` *(por defecto)*: El `SECONDARY` sincroniza el lote en el almacenamiento `.jettra` y persiste atómicamente `replication_checkpoint.properties` (`term`, `lastAppliedSeq`) **antes** de devolver `TYPE_CHECKPOINT_ACK (0x20)`. Evita falsos ACKs.
  * `MEMORY_ACK`: Aplica en memoria/Off-Heap, responde ACK inmediato para mínima latencia y ejecuta *checkpoints* asíncronos cada `checkpoint.interval` operaciones.
* **Catch-up incremental y fallback a Snapshot:** Al reconectarse tras una caída o pausa, el `SECONDARY` carga su último `lastAppliedSeq` desde `replication_checkpoint.properties` y solicita `TYPE_CATCHUP_REQ (0x1E)`. Si las operaciones faltantes están en `ReplicationLog`, se aplican incrementalmente; si el rezago supera la ventana disponible, el `PRIMARY` responde `SNAPSHOT_REQUIRED` y el `SECONDARY` ejecuta una transferencia de *snapshot* consistente (`synchronizeFromPrimary()`).
* **Semántica de Failover y Split-Brain Fencing:** Al promover un `SECONDARY` a `PRIMARY`, el término Raft (`term`) se incrementa y la secuencia continúa desde `lastAppliedSeq` sin pérdidas. Toda escritura tardía proveniente de un antiguo `PRIMARY` con `term < activeTerm` es rechazada inmediatamente con `NACK("STALE_TERM:...")`, impidiendo sobrescribir estados más recientes.

#### 4. Parámetros de Configuración (`microprofile-config.properties` / ENV)

| Propiedad | Variable de Entorno | Defecto | Descripción |
| :--- | :--- | :--- | :--- |
| `jettra.replication.batch.max.size` | `JETTRA_REPLICATION_BATCH_MAX_SIZE` | `64` | Máximo de operaciones por lote `TYPE_REPLICATION_BATCH`. |
| `jettra.replication.batch.max.bytes` | `JETTRA_REPLICATION_BATCH_MAX_BYTES` | `524288` | Límite de bytes (512 KB) por lote antes de despachar. |
| `jettra.replication.batch.flush.ms` | `JETTRA_REPLICATION_BATCH_FLUSH_MS` | `10` | Ventana máxima (ms) para agrupar escrituras concurrentes. |
| `jettra.replication.max.inflight.batches` | `JETTRA_REPLICATION_MAX_INFLIGHT_BATCHES` | `8` | Ventana de *pipelining* (lotes en vuelo simultáneos por peer). |
| `jettra.replication.queue.capacity` | `JETTRA_REPLICATION_QUEUE_CAPACITY` | `4096` | Capacidad de cola acotada por `SECONDARY` (*backpressure*). |
| `jettra.replication.compression.enabled` | `JETTRA_REPLICATION_COMPRESSION_ENABLED` | `true` | Habilita compresión selectiva rápida (`Deflate BEST_SPEED`). |
| `jettra.replication.compression.threshold.bytes` | `JETTRA_REPLICATION_COMPRESSION_THRESHOLD_BYTES` | `4096` | Umbral mínimo en bytes para evaluar compresión de trama. |
| `jettra.replication.durability.mode` | `JETTRA_REPLICATION_DURABILITY_MODE` | `LOCAL_PERSIST` | Política de ACK: `LOCAL_PERSIST` (disco + checkpoint) o `MEMORY_ACK`. |
| `jettra.replication.log.window.size` | `JETTRA_REPLICATION_LOG_WINDOW_SIZE` | `10000` | Entradas retenidas en `ReplicationLog` para *catch-up* incremental. |
| `jettra.replication.checkpoint.interval` | `JETTRA_REPLICATION_CHECKPOINT_INTERVAL` | `100` | Operaciones entre *checkpoints* asíncronos en modo `MEMORY_ACK`. |
| `jettra.replication.auth.secret` | `JETTRA_REPLICATION_AUTH_SECRET` | *(vacío)* | Secreto compartido para firma/validación HMAC-SHA256 por trama. |
| `jettra.replication.tls.enabled` | `JETTRA_REPLICATION_TLS_ENABLED` | `false` | Activa transporte cifrado TLSv1.3 en el canal inter-nodo. |
| `jettra.replication.tls.client.auth` | `JETTRA_REPLICATION_TLS_CLIENT_AUTH` | `false` | Exige autenticación mutua mTLS (`needClientAuth`) en el servidor. |
| `jettra.replication.backoff.initial.ms` | `JETTRA_REPLICATION_BACKOFF_INITIAL_MS` | `50` | Espera inicial (ms) para reintentos con *backoff* exponencial + *jitter*. |
| `jettra.replication.backoff.max.ms` | `JETTRA_REPLICATION_BACKOFF_MAX_MS` | `5000` | Límite superior (ms) del *backoff* entre reintentos. |
| `jettra.replication.circuit.failure.threshold` | `JETTRA_REPLICATION_CIRCUIT_FAILURE_THRESHOLD` | `5` | Fallos consecutivos para abrir el *circuit breaker* de un peer. |
| `jettra.replication.circuit.open.ms` | `JETTRA_REPLICATION_CIRCUIT_OPEN_MS` | `3000` | Duración (ms) de aislamiento en estado `OPEN` antes de probar `HALF_OPEN`. |

#### 5. Métricas y Observabilidad (`/api/v1/cluster/metrics`)

El endpoint REST `GET /api/v1/cluster/metrics` expone dos bloques adicionales:

* **`replication`** *(en el `PRIMARY`)*: término actual, `primarySeq`, ocupación de `ReplicationLog`, modo de durabilidad, flags de seguridad (`tlsEnabled`, `hmacAuthEnabled`) y un arreglo `peers[]` con métricas por cada `SECONDARY`: `syncState`, `circuitState`, `ackSeq`, `lagOps`, `lagMs`, `opsPerSec`, `mbPerSec`, `avgAckLatencyMs`, `p95AckLatencyMs`, `totalOps`, `totalBatches`, `compressedBatches`, `compressionRatio`, `retries`, `connectionDrops`, `backpressureWaits`, `incrementalCatchUps` y `snapshotFallbacks`.
* **`replicationReceiver`** *(en cada `SECONDARY`)*: `term`, `lastAppliedSeq`, `durabilityMode`, `totalAppliedOps`, `totalAppliedBatches`, `corruptFramesRejected`, `authFailuresRejected`, `staleWritesRejected`, `outOfOrderFramesRejected` y `duplicateFramesIgnored`.



---

### 7.16 Menú "Memoria Asignada al Heap (JVM)" (`0`–`8`), Verificación de RAM del Host y Perfiles Java 25+ en `create-nodes.sh`

El script [`JettraStore/script/create-nodes.sh`](../script/create-nodes.sh) incorpora la selección guiada de memoria JVM para cada nodo generado, verificando automáticamente la memoria física disponible en el host y propagando la configuración `JETTRA_JAVA_OPTS` hacia el script `start-node.sh` (y hacia `docker-compose.yml` cuando se selecciona un perfil distinto al base `2GB`) sin romper la sobrescritura externa mediante `JAVA_OPTS`.

#### 1. Flujo de Ejecución de `create-nodes.sh` (Interactivo y No Interactivo)

##### Modo Interactivo
Al ejecutar `./script/create-nodes.sh` en Ubuntu 26.04 (u otra distribución Linux):
1. **Cantidad de nodos (`1..N`):** define `node-01` (`PRIMARY`) y `node-02..node-N` (`SECONDARY`).
2. **Modo de puertos gRPC/REST (RF-64):** incrementa por nodo (`1`) o conserva los mismos puertos base (`2`).
3. **Resolución de `cluster.node.ip` (RF-65):** conserva el valor de `microprofile-config.properties` (`1`) o detecta la IP del computador actual (`2`).
4. **Menú "Memoria Asignada al Heap (JVM)" (`0` a `8`, por defecto `2`):** solicita el perfil JVM. Si el usuario introduce una opción fuera del rango `0..8` o caracteres no numéricos, el script informa el error y vuelve a preguntar hasta recibir un valor válido.
5. **Verificación de RAM del host:** consulta `/proc/meminfo` (o `free -m` como respaldo), calcula `estimado_por_nodo × cantidad_de_nodos` y emite una advertencia clara si el total compromete el `85%` o supera el `100%` de la RAM física.
6. **Creación y propagación por nodo:** escribe la línea `JETTRA_JAVA_OPTS="${JAVA_OPTS:-...}"` en `$HOME/jettra-node-XX/start-node.sh` (y en `$HOME/jettra-node-XX/docker-compose.yml` si la opción elegida difiere de `2`), manteniendo compatibilidad con `./start-node.sh`.

##### Modo No Interactivo (CI / Scripts / Automatización)
Puede omitir todas las preguntas interactivas pasando **argumentos posicionales**, **flags** o **variables de entorno**:

```bash
# 1. Mediante flags explícitos
./script/create-nodes.sh --nodes 3 --port-mode 1 --ip-mode 2 --heap 2

# 2. Mediante argumentos posicionales: [num_nodes] [port_mode] [ip_mode] [heap_option]
./script/create-nodes.sh 3 1 1 4

# 3. Mediante variables de entorno
JETTRA_NUM_NODES=3 JETTRA_PORT_MODE=1 JETTRA_IP_MODE=1 JETTRA_HEAP_OPTION=2 \
  ./script/create-nodes.sh
```

En modo no interactivo, un valor fuera de `0..8` aborta inmediatamente con código de salida `1`.

---

#### 2. Tabla de Referencia Completa de Perfiles JVM (`0` a `8`)

| Opción | Capacidad `-Xmx` | `-Xms` | `MaxMetaspaceSize` | `MaxDirectMemorySize` | GC y Optimización Java 25+ | Consumo Est. / Nodo | Línea exacta `JETTRA_JAVA_OPTS` generada |
| :---: | :---: | :---: | :---: | :---: | :--- | :---: | :--- |
| **`0`** | `512m` | `128m` | `256m` | `256m` | `G1GC`, `UseStringDeduplication`, `CICompilerCount=2` | ~`1,280 MB` | `JETTRA_JAVA_OPTS="${JAVA_OPTS:--Xms128m -Xmx512m -XX:MaxMetaspaceSize=256m -XX:MaxDirectMemorySize=256m -XX:+UseG1GC -XX:+UseStringDeduplication -XX:CICompilerCount=2}"` |
| **`1`** | `1GB` | `256m` | `256m` | `384m` | `G1GC`, `UseStringDeduplication`, `CICompilerCount=2` | ~`1,920 MB` | `JETTRA_JAVA_OPTS="${JAVA_OPTS:--Xms256m -Xmx1g -XX:MaxMetaspaceSize=256m -XX:MaxDirectMemorySize=384m -XX:+UseG1GC -XX:+UseStringDeduplication -XX:CICompilerCount=2}"` |
| **`2`** | `2GB` | `512m` | `384m` | `512m` | `ZGC` Generacional, `UseCompactObjectHeaders` | ~`3,200 MB` | `JETTRA_JAVA_OPTS="${JAVA_OPTS:--Xms512m -Xmx2g -XX:MaxMetaspaceSize=384m -XX:MaxDirectMemorySize=512m -XX:+UseZGC -XX:+UseCompactObjectHeaders}"` |
| **`3`** | `3GB` | `768m` | `384m` | `768m` | `ZGC` Generacional, `UseCompactObjectHeaders` | ~`4,544 MB` | `JETTRA_JAVA_OPTS="${JAVA_OPTS:--Xms768m -Xmx3g -XX:MaxMetaspaceSize=384m -XX:MaxDirectMemorySize=768m -XX:+UseZGC -XX:+UseCompactObjectHeaders}"` |
| **`4`** | `4GB` | `1g` | `512m` | `1g` | `ZGC` Generacional, `UseCompactObjectHeaders` | ~`5,952 MB` | `JETTRA_JAVA_OPTS="${JAVA_OPTS:--Xms1g -Xmx4g -XX:MaxMetaspaceSize=512m -XX:MaxDirectMemorySize=1g -XX:+UseZGC -XX:+UseCompactObjectHeaders}"` |
| **`5`** | `5GB` | `1280m` | `512m` | `1280m` | `ZGC` Generacional, `UseCompactObjectHeaders` | ~`7,296 MB` | `JETTRA_JAVA_OPTS="${JAVA_OPTS:--Xms1280m -Xmx5g -XX:MaxMetaspaceSize=512m -XX:MaxDirectMemorySize=1280m -XX:+UseZGC -XX:+UseCompactObjectHeaders}"` |
| **`6`** | `6GB` | `1536m` | `512m` | `1536m` | `ZGC` Generacional, `UseCompactObjectHeaders` | ~`8,576 MB` | `JETTRA_JAVA_OPTS="${JAVA_OPTS:--Xms1536m -Xmx6g -XX:MaxMetaspaceSize=512m -XX:MaxDirectMemorySize=1536m -XX:+UseZGC -XX:+UseCompactObjectHeaders}"` |
| **`7`** | `7GB` | `1792m` | `640m` | `1792m` | `ZGC` Generacional, `UseCompactObjectHeaders` | ~`9,984 MB` | `JETTRA_JAVA_OPTS="${JAVA_OPTS:--Xms1792m -Xmx7g -XX:MaxMetaspaceSize=640m -XX:MaxDirectMemorySize=1792m -XX:+UseZGC -XX:+UseCompactObjectHeaders}"` |
| **`8`** | `8GB` | `2g` | `768m` | `2g` | `ZGC` Generacional, `UseCompactObjectHeaders` | ~`11,520 MB` | `JETTRA_JAVA_OPTS="${JAVA_OPTS:--Xms2g -Xmx8g -XX:MaxMetaspaceSize=768m -XX:MaxDirectMemorySize=2g -XX:+UseZGC -XX:+UseCompactObjectHeaders}"` |

---

#### 3. Justificación Técnica de los Perfiles JVM (Java 25+)

1. **Perfiles de bajo consumo (`0` y `1`, `512m`–`1GB`) con `G1GC`:**
   * Utilizan `-XX:+UseG1GC` porque G1 mantiene una huella nativa de estructuras de metadatos menor que ZGC cuando el heap es pequeño (`<= 1 GB`), evitando desperdicio proporcional de regiones.
   * `-XX:+UseStringDeduplication` reduce la duplicación de cadenas repetidas (claves de buckets, IDs y metadatos JSON) dentro del heap acotado.
   * `-XX:CICompilerCount=2` limita los hilos de compilación JIT C1/C2, reduciendo la memoria nativa temporal del compilador y los picos de CPU al levantar múltiples nodos en una misma máquina.
2. **Perfiles medios y altos (`2` a `8`, `2GB`–`8GB`) con `ZGC` Generacional y `UseCompactObjectHeaders`:**
   * En Java 25+, `-XX:+UseZGC` activa por defecto **Generational ZGC** (sin requerir `-XX:+ZGenerational`, flag retirado desde JDK 24), ofreciendo pausas sub-milisegundo prácticamente independientes del tamaño del heap (`2 GB` a `8 GB`) durante picos de replicación Raft o consultas concurrentes.
   * `-XX:+UseCompactObjectHeaders` reduce el encabezado de objeto Java de 12–16 bytes a 8 bytes, incrementando la densidad de caché L1/L2 y disminuyendo la presión de asignación para colecciones e índices en memoria.
   * El incremento escalonado de `-XX:MaxDirectMemorySize` (`512m` hasta `2g`) garantiza búferes suficientes para canales NIO/gRPC y convivencia estable con segmentos nativos **`MemorySegment`** (`Panama FFM`) en modo `OFF-HEAP`.

---

#### 4. Dimensionamiento y Presupuesto Total de Memoria por Nodo

El consumo real en RAM del sistema operativo por cada proceso Java **no equivale únicamente a `-Xmx`**, sino a:

$$\text{RAM Real por Nodo} \approx \text{Heap } (-Xmx) + \text{MaxMetaspaceSize} + \text{MaxDirectMemorySize} + \text{Overhead JVM/Threads/CodeCache/Panama}$$

##### Ejemplos Prácticos en un Equipo de 16 GB de RAM (`~16,384 MB`)

| Escenario | Nodos en el mismo host | Perfil elegido | Estimado por nodo | Estimado total clúster | Margen libre para SO / Explorer / Shell | Recomendación |
| :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| Pruebas locales livianas | `3` | `0` (`512m`) | ~`1,280 MB` | ~`3,840 MB` (`3.75 GB`) | ~`12.2 GB` | Ideal para laptop/PC de desarrollo compartiendo RAM con IDE y navegador. |
| Desarrollo funcional 3 nodos | `3` | `1` (`1GB`) | ~`1,920 MB` | ~`5,760 MB` (`5.6 GB`) | ~`10.4 GB` | Excelente balance en 16 GB para clúster completo + Explorer + Shell. |
| Clúster de 3 nodos exigente | `3` | `2` (`2GB`) | ~`3,200 MB` | ~`9,600 MB` (`9.4 GB`) | ~`6.4 GB` | Seguro en 16 GB siempre que no se saturen `MemTable` masivas simultáneamente. |
| Carga pesada multi-host | `1` local (+ `2` en otros hosts) | `8` (`8GB`) | ~`11,520 MB` | ~`11,520 MB` (`11.25 GB`) | ~`4.5 GB` | Recomendado cuando cada nodo vive en su propio servidor/VM de 16 GB+. |
| Error de sobredimensionado | `3` | `4` (`4GB`) o `8` (`8GB`) | ~`5,952`–`11,520 MB` | ~`17.8`–`34.5 GB` | Negativo | `create-nodes.sh` emitirá **`[ADVERTENCIA CRITICA]`**; evitar ejecutar todos juntos en 16 GB. |

##### Sobrescritura en Tiempo de Arranque con `JAVA_OPTS`
Como `JETTRA_JAVA_OPTS` utiliza la sintaxis `${JAVA_OPTS:-...}`, cualquier nodo puede ajustarse temporalmente al arrancar sin editar `start-node.sh`:

```bash
cd ~/jettra-node-01
JAVA_OPTS="-Xms1g -Xmx4g -XX:MaxMetaspaceSize=512m -XX:MaxDirectMemorySize=1g -XX:+UseZGC -XX:+UseCompactObjectHeaders" \
  ./start-node.sh
```

---

#### 5. Ejemplo de Salida en Consola y Verificación del Nodo Creado

```text
$ ./script/create-nodes.sh
:::::::::::::::::::::::::::::::::::::::::::::::::::::::

 Creacion de nodos

:::::::::::::::::::::::::::::::::::::::::::::::::::::::
Ingrese la cantidad de nodos a crear (por defecto 3): 3

   Configurar Puertos grpc/rest de microprofile-config.properties
1. Incrementar automaticamente los puertos con cada nodo
2. Usar los mismos puertos para todos los nodos
Ingrese 1 o 2? 1

Modificar cluster.node.ip de microprofile-config.properties
1. Conservar el establecido en cluster.node.ip
2. Reemplazarlo por el IP del computador actual
Seleccione 1 o 2. 1

=============================================================================
               Memoria Asignada al Heap (JVM)
=============================================================================
0. 512m  (-Xms128m  -Xmx512m | G1GC | Metaspace 256m | Direct 256m)
1. 1GB   (-Xms256m  -Xmx1g   | G1GC | Metaspace 256m | Direct 384m)
2. 2GB   (-Xms512m  -Xmx2g   | ZGC  | Metaspace 384m | Direct 512m) [Por defecto]
...
8. 8GB   (-Xms2g    -Xmx8g   | ZGC  | Metaspace 768m | Direct 2g)
-----------------------------------------------------------------------------
Seleccione memoria Heap JVM (0-8) [2]: 2

-----------------------------------------------------------------------------
Verificacion de Memoria del Host:
  Perfil JVM elegido      : 2GB (nodos estandar de desarrollo y pruebas funcionales)
  JETTRA_JAVA_OPTS        : "${JAVA_OPTS:--Xms512m -Xmx2g -XX:MaxMetaspaceSize=384m -XX:MaxDirectMemorySize=512m -XX:+UseZGC -XX:+UseCompactObjectHeaders}"
  Estimado total por nodo : ~3200 MB (Heap + Metaspace + DirectMemory + overhead JVM)
  Nodos a generar         : 3 -> Consumo maximo estimado: ~9600 MB
  RAM total del host      : 16000 MB (umbral recomendado <= 13600 MB)
  [OK] La capacidad de memoria del host es suficiente para este despliegue.
-----------------------------------------------------------------------------
```

##### Verificación Posterior en el Nodo Generado
```bash
# 1. Confirmar el perfil persistido en el script de arranque del nodo
grep JETTRA_JAVA_OPTS ~/jettra-node-01/start-node.sh

# 2. Verificar los flags reales activos una vez iniciado el proceso Java
jps -l | grep JettraStore
jcmd <PID> VM.flags
```


---

### 7.17 Ajuste Interactivo de `jettra.storage.path` y `jettra.clusterstate.path` en `create-nodes.sh` (RF-68 / RF-92)

Para adaptar el despliegue tanto a clústeres multi-máquina (donde cada servidor físico usa rutas estándar idénticas) como a nodos co-ubicados en un mismo host (que requieren aislamiento estricto de datos y `cluster-state.config`), [`JettraStore/script/create-nodes.sh`](../script/create-nodes.sh) añade el menú:

```text
=============================================================================
  Ajustes del path en microprofile-config.properties
  (Ajuste jettra.storage.path y jettra.clusterstate.path)
     1. Mantener el mismo en todos los nodos
     2. Incrementar con el numero de nodo
=============================================================================
    Seleccione 1 o 2 [2]:
```

* **Opción `1` — Mantener el mismo en todos los nodos:**
  Conserva sin cambios los valores definidos en `src/main/resources/META-INF/microprofile-config.properties` para `jettra.storage.path` (ej. `~/jettra-storage/data` o `$HOME/jettra-storage/data`) y `jettra.clusterstate.path` (ej. `~/jettra-storage/jettra-cluster-state` o `$HOME/jettra-storage/jettra-cluster-state`) en el `config/microprofile-config.properties` de todos los nodos creados, sin crear `~/jettra-cluster-state`.
* **Opción `2` — Incrementar con el número de nodo (por defecto):**
  Genera rutas numeradas independientes por nodo (`jettra-node-01`, `jettra-node-02`, ...) aplicando la misma regla de incremento tanto a `jettra.storage.path` como a `jettra.clusterstate.path`, y crea los directorios correspondientes en disco (sin crear `~/jettra-cluster-state`):
  * **Nodo `node-01`:** `jettra.storage.path = ~/jettra-storage-01/data` y `jettra.clusterstate.path = ~/jettra-storage-01/jettra-cluster-state`
  * **Nodo `node-02`:** `jettra.storage.path = ~/jettra-storage-02/data` y `jettra.clusterstate.path = ~/jettra-storage-02/jettra-cluster-state`
* **Modo no interactivo:** Soporta el flag `--path-mode 1|2` (`-d 1|2`), el quinto argumento posicional o la variable `JETTRA_PATH_MODE=1|2` (por ejemplo: `./script/create-nodes.sh --nodes 3 --port-mode 2 --ip-mode 1 --heap 2 --path-mode 2`).


---

### 7.18 Selección de Memoria Heap JVM (`0`–`8`) en `generate-docker-image-to-dockerhub.sh` (RF-69)

El script [`JettraStore/script/generate-docker-image-to-dockerhub.sh`](../script/generate-docker-image-to-dockerhub.sh) incorpora el mismo menú **"Memoria Asignada al Heap (JVM)" (`0` a `8`)** que `create-nodes.sh` (con soporte opcional por variable de entorno `JETTRA_HEAP_OPTION=0..8`), permitiendo empaquetar imágenes Docker de **JettraStore** con el perfil de memoria deseado sin modificar nunca el archivo [`JettraStore/Dockerfile`](../Dockerfile) original:

1. **Copia temporal en `script/Dockerfile`:** Tras compilar la selección (`0` a `8`), el script copia `JettraStore/Dockerfile` a `JettraStore/script/Dockerfile`.
2. **Actualización limpia en la copia temporal:** Sustituye `JAVA_OPTS` en `JettraStore/script/Dockerfile` con los flags exactos del perfil elegido (`512m` a `8GB`) y ajusta `JAVA_TOOL_OPTIONS` en esa copia temporal para evitar conflictos de recolectores múltiples (`UseG1GC` vs `UseZGC`) en Java 25+.
3. **Construcción y limpieza automática:** Ejecuta `docker build -f script/Dockerfile ... .` desde la raíz de `JettraStore`, etiqueta/sube a Docker Hub (`docker login` / `docker tag` / `docker push`) y elimina automáticamente `JettraStore/script/Dockerfile` mediante `cleanup_temp_dockerfile` y `trap EXIT INT TERM`, manteniendo intacto `JettraStore/Dockerfile`.


---

### 7.19 Sincronización de `cluster.config` en el Nodo `PRIMARY` con `create-nodes.sh` (RF-70)

Para mantener coherente la semilla de topología [`config/cluster.config`](../src/main/resources/cluster.config) copiada únicamente al nodo `PRIMARY` (`~/jettra-node-01/config/cluster.config`), la función `sync_primary_cluster_config` en [`JettraStore/script/create-nodes.sh`](../script/create-nodes.sh) aplica dos reglas sin modificar nunca el archivo `src/main/resources/cluster.config` original:

* **ACCION-1 (Puertos gRPC/REST en `cluster.config` del `PRIMARY`):**
  * Si el usuario selecciona **`1. Usar los mismos puertos para todos los nodos`**: configura `cluster.node.<N>.grpc.port` y `cluster.node.<N>.rest.port` en `~/jettra-node-01/config/cluster.config` con los mismos puertos iniciales definidos en `microprofile-config.properties` tanto para el nodo `PRIMARY` (`1`) como para todos los nodos `SECONDARY` (`2..N`).
  * Si el usuario selecciona **`2. Incrementar automaticamente los puertos con cada nodo`**: mantiene en el nodo `PRIMARY` (`1`) los puertos definidos inicialmente en `microprofile-config.properties` e incrementa los puertos `cluster.node.<N>.grpc.port` y `cluster.node.<N>.rest.port` de los nodos `SECONDARY` (`2..N`) en `~/jettra-node-01/config/cluster.config`.
* **ACCION-2 (Direcciones IP en `cluster.config` del `PRIMARY`):**
  * Si el usuario selecciona **`2. Reemplazarlo por el IP del computador actual`**: actualiza `cluster.node.<N>.ip` para cada nodo (`1..N`) en `~/jettra-node-01/config/cluster.config` con la IP detectada del equipo actual.
  * Si el usuario selecciona **`1. Conservar el establecido en cluster.node.ip`**: no modifica las direcciones `cluster.node.<N>.ip` dentro de `~/jettra-node-01/config/cluster.config`.


---

### 7.20 Resolución Automática de Rol `PRIMARY`/`SECONDARY` y Respaldos Secuenciales de `cluster-state.config` (RF-82)

A partir de **RF-82**, el arranque de un nodo **JettraStore** es completamente autónomo y no bloqueante (`JettraConfigValidator` + `JettraStoreServer`):

1. **Reglas de unicidad y estabilidad de rol (`Acción-A`):**
   * **Nodo `SECONDARY` sin `PRIMARY` activo:** cuando un nodo configurado con topología de clúster inicia como `SECONDARY` y ningún nodo `PRIMARY` responde en el clúster, el nodo asume automáticamente el rol `PRIMARY`, degrada cualquier líder previo inalcanzable a `SECONDARY` (`STOPPED`) y actualiza `cluster-state.config`.
   * **Nodo `PRIMARY` cuando ya existe otro `PRIMARY` activo:** para evitar *split-brain* y preservar un único líder, si un nodo arranca como `PRIMARY` y detecta otro `PRIMARY` activo mediante la sonda de protocolo Raft/Join, conmuta automáticamente a `SECONDARY` y sincroniza su `cluster-state.config` y datos desde el `PRIMARY` activo.
   * **Modo `STANDBY` inicial:** si un nodo `SECONDARY` arranca sin `cluster-state.config` y sin `cluster.config`/peers configurados, permanece en espera (`STANDBY`) hasta ser incorporado por el `PRIMARY`.

2. **Flujos de inicialización y recuperación según existencia de `cluster-state.config`:**
   * Al iniciar, se resuelve `jettra.clusterstate.path` desde `microprofile-config.properties` (incluyendo `/config/microprofile-config.properties` en contenedores) y se garantiza la existencia del directorio y la comprobación de `cluster-state.config`.
   * **Alternativa-1 (`cluster-state.config` no existe):** genera `cluster-state.config` desde `cluster.config`, verifica la presencia de un `PRIMARY` activo en el clúster; si existe uno activo, descarga el `cluster-state.config` del `PRIMARY` y se convierte en `SECONDARY`; si no existe, consolida su rol `PRIMARY` y actualiza el estado del clúster.
   * **Alternativa-2 (`cluster-state.config` ya existe):** conecta al clúster indicado en `cluster-state.config`; si existe un `PRIMARY` activo, descarga su `cluster-state.config` e inicia como `SECONDARY`; si no hay ningún `PRIMARY` activo, asume el rol `PRIMARY` y actualiza `cluster-state.config`.

3. **Eliminación del menú interactivo (`Acción-B`):**
   * Se eliminó el método `resolvePrimaryClusterStateConflictInteractive` y el menú de consola (`Acciones: 1 / 2 / 3`) de [`JettraConfigValidator`](../src/main/java/io/jettra/store/core/JettraConfigValidator.java). Ante discrepancias con `cluster-state.config`, el arranque nunca se bloquea esperando `stdin` y delega la conciliación al protocolo de clúster en [`JettraStoreServer`](../src/main/java/io/jettra/store/JettraStoreServer.java).

4. **Respaldos secuenciales incrementales (`Acción-C`):**
   * Antes de reemplazar o actualizar un archivo `cluster-state.config` existente (tanto en sincronización de arranque como en failover o unión de nodos), [`JettraConfigValidator.backupClusterStateSequentially`](../src/main/java/io/jettra/store/core/JettraConfigValidator.java) crea copias numeradas incrementales en el mismo directorio (`cluster-state.config.1`, `cluster-state.config.2`, ...) para mantener trazabilidad completa sin sobrescribir históricos previos.


---

### 7.21 Garantía de Liderazgo `PRIMARY` Continuo y Consenso Sin Nodos Huérfanos en `SECONDARY` (RF-83)

Para eliminar de raíz la condición anómala en la que todos los nodos activos del clúster podían quedar simultáneamente en rol `SECONDARY` (sin `PRIMARY` activo), **RF-83** introduce las siguientes correcciones en [`JettraStoreServer`](../src/main/java/io/jettra/store/JettraStoreServer.java) y [`JettraClusterTransportServer`](../src/main/java/io/jettra/store/cluster/JettraClusterTransportServer.java):

1. **Causa raíz corregida:**
   * **Degradación mutua (*dual-PRIMARY demotion*):** ante promociones concurrentes o paquetes `TYPE_NEW_LEADER_PROMOTED` / `TYPE_SYNC_CLUSTER_CONFIG` con igual término o `cluster.state.version`, ambos nodos podían degradarse mutuamente a `SECONDARY` sin desempate.
   * **Nodos `SECONDARY` sin supervisor:** cuando un nodo arrancaba como `PRIMARY` y posteriormente cedía a `SECONDARY`, no activaba `startFailoverWatchdog()`.
   * **Caché obsoleta en `applySyncedPeersToRuntime`:** `DynamicRingEngine` no actualizaba el rol/endpoint de pares ya registrados, y `lastLeaderHeartbeatTime` se reiniciaba incluso si el `cluster-state.config` sincronizado carecía de `PRIMARY` activo.
   * **Diferimientos sin cierre (`initiateFailover`):** si un nodo `SECONDARY` difería la elección hacia un candidato con menor ID pero este último no asumía liderazgo a tiempo, el clúster podía estancarse sin completar la promoción, y `TYPE_LEADER_ELECTION` no tenía manejador en transporte.

2. **Invariante de liderazgo y convergencia implementada:**
   * **Desempate determinista en `resolveDualPrimaryConflict(...)`:** ante empate de término/versión (`term` o `cluster.state.version`), conserva el rol `PRIMARY` el nodo con menor identificador lexicográfico y únicamente el par de mayor ID pasa a `SECONDARY`.
   * **Supervisor continuo idempotente (`startFailoverWatchdog` + `ensureClusterHasActivePrimary`):** todo nodo no `STANDBY` mantiene activo el supervisor; cuando detecta ausencia real de `PRIMARY` activo (incluyendo el caso en que ningún par reporte rol `PRIMARY` mediante `TYPE_SYNC_CATALOG_REQ` / `queryNodeCatalogInfo`), dispara elección determinista (`TYPE_LEADER_ELECTION`) y, ante diferimientos inconclusos consecutivos, ejecuta toma de liderazgo directa para garantizar exactamente **1 `PRIMARY` activo** siempre que haya al menos un nodo sano.
   * **Sincronización coherente de topología y `cluster-state.config`:** `applySyncedPeersToRuntime` actualiza los roles vigentes en `DynamicRingEngine`, valida si existe `PRIMARY` real antes de refrescar el temporizador de latidos y garantiza coherencia continua en `jettra.clusterstate.path`.


---

### 7.22 Sincronización Integral de Estado, Datos, Índices y Usuarios Asignados (RF-84)

A partir de **RF-84**, **JettraStore** sincroniza de forma íntegra y consistente **bases de datos**, **buckets**, **registros**, **índices** y **usuarios asignados con sus roles** tanto en operación continua como durante eventos de ciclo de vida del clúster:

1. **Ámbito completo de replicación y persistencia:**
   * **Usuarios y roles (`JettraSecurityManager` + `/api/v1/cluster/users` + `TYPE_SYNC_USERS` / `TYPE_GET_USERS_REQ`):** las cuentas, *password hashes*, roles globales y permisos asignados por base de datos (`databaseRoles`) se persisten atómicamente en `<jettra.storage.path>/_cluster_users.json` y se replican secuencialmente mediante `ReplicationLog` hacia todos los nodos `SECONDARY`.
   * **Bases de datos, buckets, registros e índices (`JettraDatabase` + `JettraClusterTransportServer`):** la sincronización inicial (`synchronizeFromPrimary`), la distribución hacia pares recuperados (`distributeAllDatabasesToPeer`) y el *catch-up* incremental (`catchUpFromPrimary`) incluyen eliminación de bases obsoletas en `SECONDARY`, reconstrucción/vinculación de índices secundarios (`synchronizeLoadedIndexesWithEngines()`), replicación de `TYPE_DROP_INDEX` y aplicación de snapshot completa (`loadFromSnapshotBytes`).
2. **Ciclo de vida ante parada, reinicio y *failover*:**
   * Al detener y reiniciar un nodo `SECONDARY`, `catchUpFromPrimary()` aplica las secuencias faltantes (incluidos usuarios e índices) y reconcilia el catálogo y cuentas con el `PRIMARY` vigente; si el desfase supera la ventana de log, realiza respaldo automático a instantánea completa idempotente.
   * Ante *failover* de `PRIMARY`, el nuevo líder conserva intactos bases de datos, buckets, registros, índices y usuarios, y continúa replicando hacia los `SECONDARY` sobrevivientes o reincorporados.
3. **Telemetría en tiempo real (`/api/v1/cluster/metrics`):**
   * Expone por cada nodo `syncState`, `databaseCount`, `totalBuckets`, `totalRecords`, `totalIndexes`, `userCount`, `usersVersion`, procesos activos y eventos recientes para **JettraStoreExplorer** y **JettraStoreShell**.


---

### 7.23 Creación Automática de Directorios desde `microprofile-config.properties` al Iniciar (RF-86)

Al iniciar un nodo de **JettraStore**, [`JettraConfigValidator`](../src/main/java/io/jettra/store/core/JettraConfigValidator.java) y [`JettraStoreConfig`](../src/main/java/io/jettra/store/core/JettraStoreConfig.java) leen la configuración activa desde `/config/microprofile-config.properties` (o la ruta configurada en `microprofile.config.file` / `config/microprofile-config.properties`) para inicializar los directorios críticos de persistencia:

1. **Claves procesadas y resolución de rutas:**
   * `jettra.storage.path`: directorio de datos, bases de datos, índices y usuarios sincronizados del nodo.
   * `jettra.clusterstate.path`: directorio permanente de estado del clúster donde se almacena y respalda `cluster-state.config`.
   * Ambas claves soportan expansión de `~` y placeholders de entorno (`${HOME}`, `${VAR}`), ignorando valores vacíos o en blanco sin provocar `NullPointerException`.
2. **Creación idempotente con `Files.createDirectories(...)`:**
   * Antes de inicializar el motor de almacenamiento, la lectura o generación de `cluster-state.config` y el arranque de `JettraStoreServer`, `JettraConfigValidator.ensureDirectoryReady(...)` invoca `Files.createDirectories(...)` creando automáticamente el directorio destino y todos sus directorios padres intermedios si aún no existen.
   * Si los directorios ya existen, la verificación opera de manera idempotente conservando los datos y configuraciones previas intactas.
3. **Validación estricta de permisos y rutas inválidas:**
   * Si la ruta apunta a un archivo regular existente, contiene caracteres inválidos o carece de permisos de lectura/escritura, **JettraStore** registra un error diagnóstico claro y lanza [`JettraConfigurationException`](../src/main/java/io/jettra/store/core/JettraConfigurationException.java), impidiendo arrancar en un estado inconsistente.


---

### 7.24 Resolución Prioritaria de `/conf/microprofile-config.properties` por Instancia (RF-88)

Para garantizar que cada instancia de **JettraStore** que se ejecute resuelva de inmediato configuraciones montadas o alojadas en `/conf/microprofile-config.properties` o `conf/microprofile-config.properties`:

1. **Prioridad de búsqueda en `JettraConfigValidator`:**
   * [`JettraConfigValidator.locateMicroProfileConfigFile()`](../src/main/java/io/jettra/store/core/JettraConfigValidator.java) y `locateExternalConfMicroProfileConfig()` verifican explícitamente `/conf/microprofile-config.properties`, `conf/microprofile-config.properties` y `../conf/microprofile-config.properties` antes de `/config/` y `config/` (y el `ENTRYPOINT` de [Dockerfile](../Dockerfile) también prioriza `/conf/microprofile-config.properties` si está montado).
2. **Creación automática en cada instancia (`JettraStoreServer.start()`):**
   * Al iniciar cada instancia (`JettraConfigValidator.validateAndBootstrapOrHalt(...)`, `JettraStoreConfig.load()` y `JettraStoreServer.start()`), `ensureConfiguredDirectoriesFromConfFile(...)` lee `jettra.storage.path` y `jettra.clusterstate.path` (con compatibilidad retroactiva para `jettra.clusterstate.path`), expande `~` y `$HOME` y crea automáticamente ambos directorios con `Files.createDirectories(...)` si aún no existen.


---

### 7.25 Soporte de `$HOME` como Sinónimo de `~`, Propiedad `jettra.clusterstate.path` y `create-nodes.sh` (RF-92)

A partir de **RF-92**, **JettraStore** unifica la expansión del directorio personal del usuario y la gestión de la ruta del archivo `cluster-state.config` tanto en el motor Java como en los scripts operativos y contenedores:

1. **ACCION-0 — `$HOME` y `${HOME}` como sinónimos exactos de `~` en `microprofile-config.properties`:**
   * En [`JettraConfigValidator.expandPathPlaceholders(...)`](../src/main/java/io/jettra/store/core/JettraConfigValidator.java), [`script/create-nodes.sh`](../script/create-nodes.sh), [`script/start-node.sh`](../script/start-node.sh) y [`Dockerfile`](../Dockerfile), las expresiones `~`, `$HOME` y `${HOME}` resuelven siempre al mismo directorio del usuario actual (`/home/<usuario>` / `user.home`).
   * Por consiguiente, las siguientes definiciones en `microprofile-config.properties` representan exactamente la misma ruta en disco:
     ```properties
     jettra.storage.path =~/jettra-storage/data
     # equivalente a:
     jettra.storage.path =$HOME/jettra-storage/data

     jettra.clusterstate.path =~/jettra-storage/jettra-cluster-state
     # equivalente a:
     jettra.clusterstate.path =$HOME/jettra-storage/jettra-cluster-state
     ```

2. **ACCION-1 — `create-nodes.sh` no crea `~/jettra-cluster-state`:**
   * [`JettraStore/script/create-nodes.sh`](../script/create-nodes.sh) dejó de usar o crear la ruta heredada `~/jettra-cluster-state` y ya no escribe `jettra.clusterstate.path` en los nodos generados.
   * Cada nodo se inicializa únicamente con los directorios correspondientes a `jettra.storage.path` y `jettra.clusterstate.path`.

3. **ACCION-2 — Propiedad `jettra.clusterstate.path` y regla de incremento en `create-nodes.sh`:**
   * La propiedad `jettra.clusterstate.path` en [`src/main/resources/META-INF/microprofile-config.properties`](../src/main/resources/META-INF/microprofile-config.properties) (por ejemplo `jettra.clusterstate.path =~/jettra-storage/jettra-cluster-state`) define el directorio donde cada instancia de **JettraStore** almacena y actualiza `cluster-state.config` (`<home>/jettra-storage/jettra-cluster-state/cluster-state.config`), manteniendo respaldo automático en `<jettra.storage.path>/jettra-cluster/state` si la propiedad se omite (RF-90) y compatibilidad con la clave heredada `jettra.clusterstate.path` o la variable `JETTRA_CLUSTERSTATE_PATH`.
   * Al ejecutar [`script/create-nodes.sh`](../script/create-nodes.sh), la opción elegida en el menú **"Ajustes del path en microprofile-config.properties"** (`--path-mode 1|2`) se aplica de manera idéntica a `jettra.storage.path` y a `jettra.clusterstate.path`:

| Modo (`--path-mode`) | Valor base en `microprofile-config.properties` | Nodo `node-01` | Nodo `node-02` |
|---|---|---|---|
| `1` (Mantener igual) | `~/jettra-storage/data`<br>`~/jettra-storage/jettra-cluster-state` | `~/jettra-storage/data`<br>`~/jettra-storage/jettra-cluster-state` | `~/jettra-storage/data`<br>`~/jettra-storage/jettra-cluster-state` |
| `2` (Incrementar por nodo) | `~/jettra-storage/data`<br>`~/jettra-storage/jettra-cluster-state` | `~/jettra-storage-01/data`<br>`~/jettra-storage-01/jettra-cluster-state` | `~/jettra-storage-02/data`<br>`~/jettra-storage-02/jettra-cluster-state` |
| `2` (Con `$HOME`) | `$HOME/jettra-storage/data`<br>`$HOME/jettra-storage/jettra-cluster-state` | `$HOME/jettra-storage-01/data`<br>`$HOME/jettra-storage-01/jettra-cluster-state` | `$HOME/jettra-storage-02/data`<br>`$HOME/jettra-storage-02/jettra-cluster-state` |

   * Tanto [`script/start-node.sh`](../script/start-node.sh) como [`Dockerfile`](../Dockerfile) leen `jettra.clusterstate.path` (y `JETTRA_CLUSTERSTATE_PATH`), expanden `~` y `$HOME`, y crean automáticamente el directorio antes de arrancar el nodo.


---

### 7.26 Adaptación de Imágenes Docker, `Dockerfile` y `docker-compose.yml` a `jettra.clusterstate.path` y `HOME=/jettra` (RF-96)

Al publicar imágenes basadas en `bellsoft/liberica-runtime-container:jre-25-stream-musl` ejecutándose con usuario sin privilegios (`USER 1000:1000`), si `HOME` no está definido explícitamente en la imagen, el contenedor hereda `HOME=/` y `user.home=?`. En consecuencia, la propiedad `jettra.clusterstate.path=$HOME/jettra-storage/jettra-cluster-state` de `microprofile-config.properties` resolvía a `/jettra-storage/jettra-cluster-state`, provocando `java.nio.file.AccessDeniedException: /jettra-storage` al arrancar con `docker compose up -d`.

**RF-96** resuelve de raíz este escenario y consolida la migración completa hacia `jettra.clusterstate.path`:

1. **`JettraStore/Dockerfile` y manifiestos Docker Compose (`JettraStore/docker-compose.yml`, `JettraStore/docker-compose-test-cluster-nodes.yml`, `docker-compose.yml`, `docker-compose-single-node.yml`):**
   * Definen `HOME=/jettra` (propiedad de `1000:1000`) y `JETTRA_CLUSTERSTATE_PATH=/jettra/data/jettra-cluster-state`, pre-creando `/jettra/data/jettra-cluster-state` dentro del volumen persistente `/jettra/data`.
   * El `ENTRYPOINT` garantiza que `HOME` nunca sea `/` (`if [ "$HOME" = "/" ]; then HOME="/jettra"; fi`), crea `$STORAGE_DIR` y `$STATE_DIR` e inyecta explícitamente `-Djettra.storage.path=${STORAGE_DIR}` y `-Djettra.clusterstate.path=${STATE_DIR}`.
   * `JettraStoreShell` y `JettraStoreExplorer` (`Dockerfile`, `start.sh`, `docker-compose.yml` y `META-INF/microprofile-config.properties`) también fueron migrados a `JETTRA_CLUSTERSTATE_PATH` y `jettra.clusterstate.path`.

2. **Protección defensiva en el núcleo Java (`JettraConfigValidator`):**
   * `resolveCurrentUserHome()` evita devolver `/` cuando detecta un entorno Docker con `HOME=/` o `user.home=?`, resolviendo de forma segura hacia `/jettra` (o `/app` / `/tmp` escribible).
   * En entornos Docker, si `jettra.clusterstate.path` resolviera a una ruta no escribible bajo raíz, `resolveClusterStateConfigDirPath(...)` redirige automáticamente hacia `<jettra.storage.path>/jettra-cluster-state` (`/jettra/data/jettra-cluster-state`), eliminando cualquier posibilidad de `AccessDeniedException` incluso al ejecutar manifiestos heredados.

3. **Reconstrucción y despliegue en Docker Hub:**
   * Tras actualizar el JAR y las imágenes (`./script/generate-docker-image-to-dockerhub.sh` o `docker compose up -d --build`), los contenedores arrancan de inmediato con `/jettra/data` y `/jettra/data/jettra-cluster-state/cluster-state.config` persistentes y escribibles bajo `USER 1000:1000`.





---

## RF-05: Incremento Atómico de `_version` en Buckets y Replicación Raft

- **`JettraDatabase.insertBucketRecord` / `upsertBucketRecord`:** Asignan `_version = 1` al insertar y calculan atómicamente `Math.max(prevVersion + 1, incomingVersion)` junto con `_updatedAt` (ISO-8601) al actualizar un registro existente, garantizando la persistencia del metadato en los tres modos (`JVM_RAM`, `DISK_MEMORY` y `OFF_HEAP`).
- **`DocumentEngine.update`:** Recupera documentos persistidos en `DISK_MEMORY` u `OFF_HEAP` si no se encuentran en caché de heap y garantiza el incremento monotónico de `_version`.
- **`JettraClusterTransportServer` (`TYPE_PUT_DOCUMENT`):** El nodo `PRIMARY` calcula la versión autoritativa para escrituras provenientes de `jettra-client` o `jettra-explorer` y replica el documento con `_version` y `_updatedAt` a todos los `SECONDARY`.
- **`JettraClient` & `JettraVersionManager`:** Sincronizan `_version` con el historial inmutable en `<databaseName>_versions.json` y preservan incrementos monotónicos también en `restoreVersion`.
