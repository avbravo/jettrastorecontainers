# JettraStore Explorer — Guía Oficial de Arquitectura y Operación

**JettraStore Explorer** es la consola web de administración, monitoreo y exploración multimodelo para **JettraStore**, construida con **JettraFlux** y **JettraServer** en **Java 25+**.

---

## 1. Configuración Inicial (`microprofile-config.properties`)

La conexión inicial al clúster de **JettraStore** se configura mediante `cluster.ip.nodes` en `src/main/resources/META-INF/microprofile-config.properties` (o en `./microprofile-config.properties` / `./config/microprofile-config.properties`), consultando `cluster-state.config` desde el nodo `PRIMARY` y persistiendo cualquier edición dinámica en `conecction.config`:

```properties
# JettraStore Explorer Configuration (Eclipse MicroProfile Config 3.1)
server.host=0.0.0.0
server.port=8085
server.contextpath=/
storage.mode=OFF_HEAP
app.title=JettraStore Explorer
cluster.multinode.active=on
cluster.healthcheck.timeout.ms=1000
jettra.cluster_state_config_dir=~/jettra-cluster-state/
cluster.ip.nodes=127.0.0.1:50001
```

### Sincronización Bidireccional al Añadir o Expulsar Nodos
Cuando desde `/cluster` se agrega un nuevo nodo o se expulsa un nodo secundario:
1. **Sincronización con `conecction.config` y `cluster-state.config`:** La topología viva del clúster se consulta desde el `cluster-state.config` del nodo `PRIMARY`, y los endpoints de conexión editados manualmente se persisten en `conecction.config` sin depender de `cluster.nodes`.
2. **Actualización y replicación de `cluster-state.config`:** Se genera el archivo `cluster-state.config` actualizado (con `id`, `role`, `ip`, `grpc.port` y `rest.port`, **sin** propiedades `cluster.node.<N>.storage.path`, ya que cada nodo define su propio `jettra.storage.path` en su `microprofile-config.properties`) y se envía mediante la trama Raft `TYPE_SYNC_CLUSTER_CONFIG` (`0x17`) primero al nodo `PRIMARY` y luego a los nodos `SECONDARY`, replicándose en todo el clúster.
3. **Sincronización Automática de Datos desde el PRIMARY:**
   Cada vez que un nodo se añade al clúster o cuando fue detenido y luego se reinicia (o se restablece su enlace de red), este nodo se actualiza automáticamente con el estado del nodo PRIMARY, obteniendo la réplica completa de la base de datos y objetos desde el nodo PRIMARY para que el clúster se mantenga permanentemente actualizado.
4. **Reflejo Inmediato de Estatus en `/map` y `/cluster`:**
   Al detenerse o reiniciarse cualquier nodo, el motor de telemetría y eventos Server-Sent Events (SSE) notifica en tiempo real a las vistas web, actualizando de inmediato los indicadores visuales de disponibilidad y latencia sin requerir recargar la página.

---

## 2. Páginas y Funcionalidades Principales

| Ruta | Módulo | Descripción |
| :--- | :--- | :--- |
| `/cluster` | **Nodos del Clúster** | Monitoreo en tiempo real (`ACTIVE`/`INACTIVE`, `PRIMARY`/`SECONDARY`), encendido/apagado de nodos, alta y expulsión con sincronización automática de `cluster-state.config` y `conecction.config`. |
| `/map` | **Mapa de Transferencia** | Visualización gráfica en tiempo real de la topología del clúster, estado de nodos, enlaces de replicación con latencia en `ms`, animación de paquetes Raft/datos en tránsito y bitácora en vivo de transferencias. |
| `/databases` | **Bases de Datos y Motores** | Creación de bases de datos multimodelo (con los 9 motores nativos de JettraStore), administración de buckets/motores y gestión de índices (`BTREE`, `HASH`, `NUMBER`, `SEQUENTIAL`, `VECTOR_HNSW`, `SPATIAL_R_TREE`, etc.) con persistencia directa en el `jettra.storage.path` del nodo `PRIMARY` y replicación al clúster. |
| `/examples` | **Bases de Datos de Ejemplo** | JettraStoreExplorer inicia limpio sin bases de ejemplo precargadas. Desde `/examples` se listan las bases de muestra (`example_factura_db`, `samples_hostipal_db`, `samples_ambiental_db`, `system_metadata_db`) permitiendo instalarlas o eliminarlas individualmente o en lote. |
| `/explorer` | **Explorador CRUD** | Consulta, inserción, edición, eliminación, paginación y visualización de versiones adaptada al tipo de motor (`DOCUMENT`, `OBJECT`, `JAVA_RECORD`, `GRAPH`, `KEY_VALUE`, `GEOSPATIAL`, `VECTOR`, `TIMESERIES`, `COLUMNAR`). |
| `/query` | **Consola SQL / JQL** | Ejecución interactiva de consultas SQL/JQL y comandos administrativos. |
| `/status` | **Estatus y Telemetría** | Métricas del servidor, memoria Off-Heap Panama FFM y salud del clúster en tablas responsive. |
| `/police` | **Centinelas JettraPolice** | Alertas preventivas anti-OOM y auditoría de incidentes del clúster. |
| `/connections` | **Conexiones** | Gestión de perfiles de conexión hacia instancias de JettraStore. |
| `/users` | **Usuarios y Roles** | Administración de usuarios y permisos de acceso por base de datos. |
| `/backups` | **Respaldos y Snapshots** | Gestión y restauración de copias de seguridad. |

---

## 3. Diseño Responsivo con JettraFlux
Todas las vistas están construidas exclusivamente con componentes **JettraFlux** (`FluxView`, `Div`, `Datatable`, `Modal`, `JettraButton`, `SelectOne`, etc.), incluyendo soporte de tema claro/oscuro, diálogos superpuestos sobre el formulario origen y tablas responsive adaptadas a resoluciones móviles (ej. `360x780`).


---

## 4. Administración de Nodos con Rol `ADMIN` y Zero-Downtime (`/cluster` y `/cluster-config`)
- **Protección de rol `ADMIN`:** Añadir nodos, remover nodos, apagar nodos y editar/sincronizar `cluster.config` en `/cluster-config` requieren rol global `ADMIN`.
- **Bloqueo de remoción de nodos activos:** En la vista `/cluster`, si un nodo se encuentra `ACTIVE` (`RUNNING`), el botón **Expulsar** se muestra bloqueado (`Expulsar (Detener primero)`) e informa al operador que primero debe detener el nodo con **Apagar Nodo**. Solo los nodos en estado `INACTIVE` / `OFFLINE` pueden removerse del clúster.
- **Continuidad operativa (Zero-Downtime):** Al añadir un nuevo nodo o remover un nodo detenido, ni el nodo `PRIMARY` ni los `SECONDARY` activos se detienen; `cluster.config` y las bases de datos convergen automáticamente en segundo plano.

---

## 5. Navegación Jerárquica en Árbol (`Tree`), Buckets `NONE`/`DEFINED` e Índices por Bucket (`/explorer`)
- **Árbol jerárquico en `/explorer`:** Panel lateral construido con componentes JettraFlux que organiza la navegación en 4 niveles:
  `Base de Datos` → `Tipo de Engine` (`DOCUMENT`, `JAVA_RECORD`, `KEY_VALUE`, `VECTOR`, `GRAPH`, `TIMESERIES`, `COLUMNAR`, `GEOSPATIAL`, `RELATIONAL`) → `Bucket [NONE | DEFINED]` → `Registros`.
- **Creación de Buckets ilimitados (`+ Nuevo Bucket`):** Permite crear buckets dentro de cualquier engine eligiendo:
  - **`NONE`**: esquema flexible sin validación rígida.
  - **`DEFINED`**: esquema estructurado mediante atributos JSON (`atribute_name`, `type_atribute`, `jettra_rules`, `description`). Al insertar o editar registros, `JettraStoreExplorer` valida el contenido contra las reglas del bucket y muestra una alerta clara en caso de incumplimiento.
- **Panel de Índices por Bucket (`Accion-4`):** Debajo de la tabla de registros del bucket activo se muestra su esquema (`NONE` o tabla de atributos `DEFINED`), la tabla de índices asociados (`Nombre`, `Campo(s)`, `Tipo`, `Unicidad`, `Estado`, botón `Eliminar`) y un formulario directo para crear nuevos índices (`+ Crear Índice`).


---

## 6. Formulario Dinámico de Esquemas `DEFINED` e Índices `NUMERIC` / `AUTO_INCREMENT`
- **Diseño responsivo corregido en `/explorer`**: el árbol jerárquico (`tree`) se fija en una barra lateral dedicada (`sticky`, con scroll independiente y adaptación automática a columna única en pantallas `< 920px`) junto al explorador principal y los modales de creación/edición sin desbordamientos.
- **Carga dinámica de estructura (`DEFINED`)**: al crear o editar un registro en un bucket con estructura `DEFINED`, el formulario genera automáticamente los controles tipados para cada atributo (`number` con `step="1"` o `step="any"`, `email`, `dropdown` booleano, `required` para `NOT_NULL`, `min` para `POSITIVE`/`NON_NEGATIVE`, y etiqueta `[AUTO_INCREMENT]` para campos autogenerados), construye el JSON tipado y valida contra `JettraBucketSchema` antes de persistir.
- **Gestor de índices numéricos y autoincrementables**: tanto en `/explorer` como en `/databases`, el selector de tipos de índice incluye `NUMERIC` y `AUTO_INCREMENT`, propagando la creación al nodo `PRIMARY` vía Raft.


---

## 7. Árbol Jerárquico, Subárboles por Bucket, CRUD de Estructura e Índices Numéricos / Autoincrementables (`/explorer` y `/databases`)

### 7.1 Vista Simplificada de `/explorer` (RF-05, RF-06 y RF-07)
Al acceder a `/explorer?db=<base_de_datos>`:
- **Base de datos focalizada y navegación única en el Tree (RF-05 y RF-07):** Se muestra **únicamente la base de datos activa/seleccionada** y su jerarquía (`Base de Datos` → `Engine` → `Bucket`), sin listar las demás bases de datos y **sin una sección redundante de Engines/Buckets debajo de `🗄️ Base de Datos Activa`**. Toda la navegación entre Engines y Buckets se realiza exclusivamente desde el **Tree principal**, manteniendo el área central dedicada a la búsqueda y tabla de registros. Para cambiar de base de datos o administrar motores/buckets, se incluye un acceso directo a **`/database`**.
- **Sin botón `+ Nuevo Bucket`:** La creación, edición y eliminación de buckets, estructuras e índices está centralizada en **`/database`**.
- **Diálogo modal de consulta `📐 Estructura del Bucket`:** Al seleccionar un bucket en el árbol y hacer clic en **📐 Estructura** (`/explorer?db=<db>&bucket=<bucket>&section=schema`), se abre un **diálogo modal superpuesto** sobre `/explorer` (cerrable con **`✖ Cerrar`** o `Esc`, sin perder el contexto del árbol ni los registros) que presenta los atributos del bucket en formato **`DataTable`** (`Nombre`, `Tipo`, `Reglas`, `Descripción`), o un mensaje claro si el bucket opera en modo `NONE` (esquema libre). Este modal es exclusivamente de **consulta visual** y no incluye botones de *Ver JSON*, *Editar Estructura* ni *Eliminar Estructura*.
- **Diálogo modal de consulta `⚡ Índices del Bucket` (RF-06):** Al seleccionar un bucket en el árbol y hacer clic en **⚡ Índices** (`/explorer?db=<db>&bucket=<bucket>&section=indexes`), se abre un **diálogo modal superpuesto** con el título **`Índices del Bucket '<nombre-bucket>' (<base-de-datos> / <engine>)`** (cerrable con **`✖ Cerrar`**, **`Cerrar`** o `Esc`) que lista los índices del bucket en formato **`DataTable`** (`Nombre del índice`, `Campo(s)`, `Tipo / Estrategia`, `Unicidad`, `Estado`) o un estado vacío claro si no hay índices configurados. Es de **solo lectura** (sin botones **Reconstruir** ni **Eliminar**); las operaciones de creación, reconstrucción y eliminación se realizan desde **`/database`**.

```text
▾ 📂 ventas_db (2)
   └─ ⚙️ DOCUMENT (2 bucket(s))
       ├─ ▾ 📦 Productos [DEFINED]
       │    ├─ 📐 Estructura (4 campos)   → abre modal DataTable solo lectura sobre /explorer
       │    ├─ ⚡ Índices (2)             → abre modal DataTable solo lectura sobre /explorer
       │    └─ 📄 Registros (12)          → /explorer?db=ventas_db&bucket=Productos&section=records
       └─ ▸ 📦 NotasLibres [NONE]
```

---

### 7.2 CRUD Completo de Estructuras de Bucket (`NONE` ↔ `DEFINED`)
En el subárbol **📐 Estructura** se presentan botones explícitos según el estado actual del bucket:

| Operación CRUD | Estado del Bucket | Botón / Ruta en JettraStoreExplorer | Acción |
| :--- | :--- | :--- | :--- |
| **Create** | `NONE` | **`➕ Crear Estructura (DEFINED)`** (`?db=...&bucket=...&section=schema&action=new_schema`) | Abre el modal JettraFlux para definir el arreglo JSON de atributos y activar validación estricta. |
| **Read / View** | `DEFINED` | **`👁️ Ver JSON`** (`?db=...&bucket=...&section=schema&action=view_schema`) | Muestra el contrato JSON exacto de atributos (`atribute_name`, `type_atribute`, `jettra_rules`, `description`). |
| **Update / Edit** | `DEFINED` | **`✏️ Editar Estructura`** (`?db=...&bucket=...&section=schema&action=edit_schema`) | Permite agregar, modificar o quitar atributos y reglas de validación. |
| **Delete** | `DEFINED` | **`🗑️ Eliminar Estructura`** (`?db=...&bucket=...&section=schema&action=delete_schema`) | Elimina la estructura `DEFINED` y regresa el bucket a modo flexible `NONE` sin borrar registros existentes. |

#### Ejemplo real de estructura `DEFINED` para un bucket `Productos`
```json
[
  {
    "atribute_name": "codigo",
    "type_atribute": "Long",
    "jettra_rules": "AUTO_INCREMENT",
    "description": "Secuencia autoincrementable única del producto"
  },
  {
    "atribute_name": "sku",
    "type_atribute": "String",
    "jettra_rules": "NOT_NULL,UNIQUE,MIN_LENGTH:3",
    "description": "Código SKU único"
  },
  {
    "atribute_name": "nombre",
    "type_atribute": "String",
    "jettra_rules": "NOT_NULL,NOT_BLANK",
    "description": "Nombre comercial del producto"
  },
  {
    "atribute_name": "precio",
    "type_atribute": "BigDecimal",
    "jettra_rules": "NOT_NULL,POSITIVE",
    "description": "Precio unitario mayor a 0"
  }
]
```

#### Reglas `jettra_rules` soportadas
- `NOT_NULL`, `REQUIRED`, `NOT_EMPTY`, `NOT_BLANK`: campos obligatorios.
- `UNIQUE`: garantiza unicidad del valor frente a los registros existentes del bucket (al crear y al editar).
- `AUTO_INCREMENT` (o `SEQUENTIAL`): secuencia numérica autoincrementable; si se omite en el formulario de inserción, `JettraStoreExplorer` calcula e inyecta automáticamente el siguiente valor consecutivo (`1`, `2`, `3`, ...).
- `POSITIVE` (`> 0`), `NON_NEGATIVE` (`>= 0`), `MIN:<valor>`, `MAX:<valor>`: restricciones numéricas.
- `MIN_LENGTH:<n>`, `MAX_LENGTH:<n>`, `EMAIL`, `REGEX:<patron>`: restricciones de texto.

---

### 7.3 Validación Estricta en Registros (`DEFINED`) vs Flujo Flexible (`NONE`)
- **Bucket `DEFINED`**:
  - Al abrir **`➕ Nuevo Registro`** (`/explorer?db=ventas_db&bucket=Productos&action=new`) o **`✏️ Editar`** (`/explorer?db=ventas_db&bucket=Productos&edit_id=PROD-001`), el formulario carga dinámicamente los controles tipados (`type="number"`, `step="1"` o `step="any"`, `min`, `max`, `minlength`, `maxlength`, `pattern`, `required`, `email`, `Dropdown` booleano).
  - Antes de persistir (`POST /explorer` con `action=save_new` o `action=save_edit`), `JettraStorePlugin.validateRecordForBucket(...)` verifica tipos, obligatoriedad, rangos y unicidad (`UNIQUE`).
  - **Ejemplo rechazado** (precio negativo y `nombre` vacío):
    ```json
    { "sku": "TEC-01", "nombre": "", "precio": -15.0 }
    ```
    Resultado: se cancela la escritura y se muestra la alerta roja `⛔ Validación fallida: Atributo 'nombre' no puede estar vacío (regla NOT_NULL). | Atributo 'precio' debe ser un número positivo (> 0).`
  - **Ejemplo aceptado** (omitiendo `codigo` para autogeneración `AUTO_INCREMENT`):
    ```json
    { "sku": "TEC-01", "nombre": "Teclado Mecánico", "precio": 89.50 }
    ```
    Resultado: `JettraStoreExplorer` asigna automáticamente `"codigo": 1`, persiste el registro y lo replica al nodo `PRIMARY`.
- **Bucket `NONE`**:
  - Permite crear y editar registros usando el editor específico del motor (`DOCUMENT` JSON, `JAVA_RECORD`, `KEY_VALUE`, `GRAPH`, `VECTOR`, `TIMESERIES`, `GEOSPATIAL`, `COLUMNAR`, `RELATIONAL`) sin exigir esquema previo, manteniendo la acción directa `➕ Añadir Estructura (DEFINED)` en el árbol.

---

### 7.4 Gestor de Índices con Soporte de Campos Numéricos y Autoincrementables
Tanto en **`/explorer?db=<db>&bucket=<bucket>&section=indexes`** como en **`/databases?db=<db>&manage_indexes_db=<db>&index_bucket=<bucket>`**:

1. **Detección automática de campos numéricos y autoincrementables (`detectIndexableFields`)**:
   - Inspecciona los atributos del esquema `DEFINED`, los índices ya creados y hasta 50 registros de muestra del bucket (funcionando también en buckets `NONE`).
   - Clasifica y resalta con insignias dedicadas los campos **autoincrementables** (`🔢 codigo (Long • AUTO_INCREMENT)`) y **numéricos** (`#️⃣ precio (BigDecimal • NUMERIC)`), precargándolos en el selector de campos del formulario.
2. **Creación, Reconstrucción y Eliminación de índices**:
   - Tipos disponibles: `BTREE`, `HASH`, `NUMERIC`, `AUTO_INCREMENT`, `NUMBER`, `SEQUENTIAL`, `SPARSE`, `FULLTEXT`, `VECTOR_HNSW`, `GRAPH_ADJACENCY`, `TIMESERIES_BRIN`, `SPATIAL_R_TREE`.
   - Los índices `AUTO_INCREMENT` y `SEQUENTIAL` se crean automáticamente como `UNIQUE` y propagan la operación al nodo `PRIMARY` vía trama Raft.
   - Ejemplo real de creación vía formulario (`POST /explorer`):
     ```text
     action=create_bucket_index&db=ventas_db&bucket=Productos&indexName=idx_productos_codigo&indexFieldSelect=codigo&indexType=AUTO_INCREMENT&indexUnique=true
     action=create_bucket_index&db=ventas_db&bucket=Productos&indexName=idx_productos_precio&indexFieldSelect=precio&indexType=NUMERIC&indexUnique=false
     ```
   - Cada fila de la tabla de índices ofrece acciones directas de **`🔄 Reconstruir`** (`action=rebuild_bucket_index`) y **`🗑️ Eliminar`** (`action=delete_bucket_index`).

---

## 8. Administración de Bases de Datos (`Storage Mode`), Índices, Motores y Buckets en `/database` (`/databases`)

La página **`/database`** (alias directo de `/databases`) centraliza la creación y edición del **Storage Mode** por base de datos junto con los diálogos modales JettraFlux sobre el catálogo maestro:

### 8.0 Selección y Edición de Storage Mode (`OFF-HEAP` Predeterminado — RF-38)
Al crear una base de datos (`➕ Crear Nueva Base de Datos`, `POST /databases` con `action=create_db`) o editarla (`✏️ Editar Storage Mode`, modal `editDatabaseModal`, `action=edit_db`), el usuario selecciona el motor físico entre los tres modos soportados:
1. **`JVM-RAM`:** Memoria RAM estándar de la JVM (Heap & Stack).
2. **`DISK-MEMORY` (Integración Nativa `JettraMemory`):** Motor directo en disco con arquitectura LSM Off-Heap FFM.
3. **`OFF-HEAP` (Integración Nativa `JettraStore-OffHeap` — Predeterminado):** Motor nativo Slotted-Page FFM con Zero-Copy y gestión determinista RAII (preseleccionado por defecto).

* En la consola interactiva web **`/query`** (`JettraStoreShellExecutor`), el usuario también puede crear o modificar el Storage Mode con `CREATE DATABASE <db> [JVM-RAM|DISK-MEMORY|OFF-HEAP]`, `EDIT DATABASE <db> <JVM-RAM|DISK-MEMORY|OFF-HEAP>` y `STORAGE_MODE <OFF-HEAP|DISK-MEMORY|JVM-RAM>`.

### 8.1 Diálogo "Administración de Índices en `[nombre-base-de-datos]`"
Al hacer clic en **`⚡ Administrar Índices`** (`/database?db=ventas_db&manage_indexes_db=ventas_db`):
1. **Agrupación jerárquica `Engine` → `Bucket`**: lista los motores activos de la base de datos y, dentro de cada motor, los **Buckets** disponibles para indexar.
2. **Regla estricta de asignación**:
   - Un índice **nunca** se asigna directamente al `Engine`.
   - Toda operación de consulta, creación (`add_index`), edición (`edit_index`), reconstrucción (`rebuild_index`) o eliminación (`delete_index`) se ejecuta **exclusivamente sobre un Bucket concreto** dentro de su Engine.
3. **Coherencia con la estructura del Bucket**:
   - En buckets con estructura **`DEFINED`**, el servidor verifica que todos los campos del índice pertenezcan a los atributos declarados en el esquema (además de `id`). Si se intenta indexar un campo inexistente, la operación es rechazada con un mensaje de error claro.
   - En buckets sin estructura (**`NONE`**), los campos indexados se aceptan de forma segura y los campos numéricos existentes se detectan automáticamente desde los registros de muestra.
4. **Acciones por índice**: **`➕ Crear Índice`**, **`✏️ Editar`**, **`🔄 Reconstruir`** y **`🗑️ Eliminar`**, con soporte completo para `BTREE`, `HASH`, `NUMERIC`, `AUTO_INCREMENT`, `NUMBER`, `SEQUENTIAL`, `FULLTEXT`, `VECTOR_HNSW`, `GRAPH_ADJACENCY`, `TIMESERIES_BRIN` y `SPATIAL_R_TREE`.

### 8.2 Diálogo "Motores de Almacenamiento y Buckets en `[nombre-base-de-datos]`"
Al hacer clic en **`⚙️ Administrar Motores`** (`/database?db=ventas_db&manage_engines=true`):
1. **Listado por Engine**: muestra todos los Engines de almacenamiento (`DOCUMENT`, `KEY_VALUE`, `GRAPH`, `TIMESERIES`, `GEOSPATIAL`, `JAVA_RECORD`, `VECTOR`, `COLUMNAR`, `OBJECT`, `RELATIONAL`) y, dentro de cada uno, sus **Buckets** asociados con estado de estructura (`DEFINED` / `NONE`), conteo de objetos e índices activos.
2. **Operaciones CRUD sobre Buckets**:
   - **Añadir Bucket (`action=add_bucket`)**: dentro del Engine seleccionado, eligiendo modo `NONE` (esquema libre) o `DEFINED` (validación estricta).
   - **Editar Bucket (`action=edit_bucket`)**: permite renombrar el bucket, actualizar su descripción, conmutar entre `NONE` y `DEFINED`, y editar su tabla de estructura.
   - **Remover Bucket (`action=delete_bucket`)**: elimina el bucket con confirmación explícita limpiando sus registros e índices asociados.
3. **Tabla de Definición de Estructura (`| nombre | tipo | rules | descripcion |`)**:
   Cuando el bucket utiliza modo **`DEFINED`**, sus campos se administran mediante la tabla estructurada con botón **`➕ Añadir Fila`**:

| nombre | tipo | rules | descripcion |
| :--- | :--- | :--- | :--- |
| `codigo` | `Long` | `AUTO_INCREMENT` | Identificador secuencial único |
| `creadoEn` | `Instant` | `NOT_NULL` | Fecha y hora UTC ISO-8601 |
| `etiquetas` | `List<String>` | `NOT_NULL` | Lista ordenada de etiquetas de texto |
| `categorias` | `Set<String>` | `NOT_NULL` | Conjunto de categorías sin duplicados |
| `puntajes` | `ArrayList<Integer>` | `NOT_NULL` | Arreglo dinámico de enteros |
| `direccion` | `Direccion` | `NOT_NULL` | Objeto de dominio definido por el usuario (`{ "calle": "...", "ciudad": "..." }`) |

- **Tipos soportados en la columna `tipo`**:
  - **Estándar Java**: `String`, `Integer`/`int`, `Long`/`long`, `Double`/`double`, `Float`/`float`, `Short`, `Byte`, `BigDecimal`, `Boolean`, `Instant`, `LocalDate`, `LocalDateTime`, `UUID`.
  - **Colecciones genéricas parametrizadas**: `List<T>`, `Set<T>` (valida ausencia de duplicados) y `ArrayList<T>` (valida cada elemento contra `T`, por ejemplo `List<String>`, `Set<MiObjeto>`, `ArrayList<Integer>`).
  - **Objetos/Records de dominio del usuario**: cualquier clase o `record` personalizado (ej. `Direccion`, `MiObjeto`, `io.jettra.domain.Cliente`), validado estrictamente como estructura JSON objeto (`{ ... }`).

---

## 9. Compilación, Pruebas (`JettraTest`) y Ejecución

```bash
# Compilar y ejecutar toda la suite de pruebas JettraTest (Java 25+)
cd JettraStoreExplorer
mvn clean verify

# Ejecutar JettraStoreExplorer (puerto por defecto 8085 según microprofile-config.properties)
java -jar target/JettraStoreExplorer-1.0.0-SNAPSHOT.jar
```


---

## 10. Identificador Automático `JettraId` en `/explorer` (`➕ Crear Nuevo Registro`)

El diálogo **`➕ Crear Nuevo Registro en [ <db> / <bucket> ] • Motor: ... • Estructura: ...`** en `/explorer` integra **`JettraId`** (16 bytes / 32 caracteres hexadecimales en orden big-endian: **4 bytes** timestamp Unix + **5 bytes** ID aleatorio de proceso/máquina + **4 bytes** hash FNV-1a de `database:bucket` + **3 bytes** contador atómico de 24 bits):

1. **Prellenado automático:** Al abrir `+ Nuevo Registro (Create)`, el campo **`Identificador Único (ID / Clave Primaria)`** se prellena automáticamente con un `JettraId` generado para la base de datos y bucket activos.
2. **Edición libre y regeneración rápida:** El usuario puede sustituir el `JettraId` por cualquier identificador personalizado o pulsar **`🔄 Regenerar JettraId`** (consulta `GET /api/jettraid/generate?db=<db>&bucket=<bucket>`) para obtener un nuevo `JettraId` sin perder los demás datos del formulario.
3. **Descripción opcional:** El campo **`Descripción / Resumen Corto (Opcional)`** no es obligatorio (`required = false`), permitiendo guardar el registro aun cuando se deje vacío.
4. **Integridad y validación sin pérdida de datos:**
   - Si el usuario vacía el campo de ID antes de guardar, el servidor asigna automáticamente un `JettraId`.
   - Si el identificador ingresado ya existe en el bucket, se muestra una notificación de error clara dentro del mismo diálogo **sin cerrarlo ni perder los datos capturados**.


---

## 11. Cabecera Informativa del Bucket y Controles Expandir/Colapsar en `/explorer` (RF-09)

1. **Cabecera informativa del Bucket seleccionado antes del `DataTable`:**
   - Justo encima de la barra de búsqueda y de la tabla de registros (`ID | MOTOR | RESUMEN | VERSION | FECHA MUTACION | ACCIONES`), `/explorer` muestra una tarjeta de contexto (`data-selected-bucket-header="true"`) con el **nombre del Bucket activo**, su **Engine**, la **base de datos**, el **modo de estructura** (`DEFINED (N campos)` o `NONE (Esquema libre)`), la **cantidad de registros** y la **cantidad de índices**.
   - Si no hay ningún bucket seleccionado en la base de datos activa, muestra un estado vacío legible indicando cómo seleccionar un bucket desde el **Tree Explorador Jerárquico**.
2. **Controles `⊞ Expandir todo` y `⊟ Colapsar todo` en el Tree Explorador Jerárquico:**
   - Permiten desplegar de inmediato todos los Engines y subárboles de Buckets (`📐 Estructura`, `⚡ Índices`, `📄 Registros`) o plegarlos todos en un clic, **conservando intacta la selección actual y el registro activo** en `/explorer`.


---

## 12. Distribución Maestro-Detalle en Dos Columnas en `/explorer` (RF-10)

La vista `/explorer` utiliza un **layout maestro-detalle de dos columnas** (`data-explorer-master-detail="true"`) construido con componentes **JettraFlux** y CSS Grid responsivo debajo de la barra superior de **Base de Datos Activa**:

1. **Columna izquierda (`#explorerTreeSidebar`, `28%` con mínimo de `250px` en escritorio):**
   - Contiene el **Tree Explorador Jerárquico** (`Database -> Engine -> Bucket`) junto con sus controles **`⊞ Expandir todo`** y **`⊟ Colapsar todo`**.
   - Se fija con `position: sticky` y desplazamiento vertical independiente (`overflow-y: auto`) para navegar múltiples motores y buckets sin comprimir ni desplazar la tabla principal.
2. **Columna derecha (`#explorerMainCol`, `minmax(0, 1fr)`):**
   - Alineada en la parte superior junto al árbol, presenta de inmediato el bloque informativo **`📦 Bucket Seleccionado: [nombre-bucket]`** (Engine, base de datos, modo de estructura y conteo de registros/índices), seguido por la barra de búsqueda y el **`DataTable`** de registros (`| ID | MOTOR | RESUMEN | VERSION | FECHA MUTACION | ACCIONES |`).
   - Al seleccionar un Bucket desde el árbol izquierdo, el panel derecho se actualiza en sitio de forma inmediata y se persiste el estado expandido/colapsado y la posición de desplazamiento (`scrollTop`) del árbol en `sessionStorage`.
3. **Comportamiento responsivo:**
   - En **escritorio (`> 920px`)**, ambas columnas se muestran lado a lado alineadas superiormente.
   - En **móvil / tablet (`<= 920px`)**, el Grid cambia a una sola columna (`grid-template-columns: 1fr`), apilando el **Tree Explorador Jerárquico** encima del panel de **Bucket Seleccionado** y el **`DataTable`** para evitar cortes horizontales.


---

## 13. Catálogo de Tipos Sin Duplicados y Entrada Libre de Tipos en Buckets (`/databases`, RF-11)

En los diálogos **`➕ Añadir Nuevo Motor / Bucket en [db]`** y **`✏️ Editar Bucket [bucket] • Engine: [engine]`** de `/databases`, la columna **`tipo`** de la tabla de estructura (`| nombre | tipo | rules | descripcion |`) ofrece:

1. **Catálogo depurado sin duplicados:** El selector de tipos sugeridos (`-- Tipo sugerido --`) incluye una sola entrada por tipo estándar y colección (`String`, `Integer`, `Long`, `Double`, `BigDecimal`, `Boolean`, `Instant`, `LocalDate`, `LocalDateTime`, `UUID`, `List`, `ArrayList`, `Set`, `Map`), eliminando entradas repetidas para `List` y `ArrayList`.
2. **Entrada libre de tipos personalizados y colecciones parametrizadas:** Junto al selector sugerido se incluye un campo de texto editable (`attr_type_<i>`) que permite escribir o modificar libremente cualquier tipo Java estándar, clase/`record` propio del usuario (`Cliente`, `Direccion`, `MiRecord`) o colección parametrizada (`List<String>`, `List<MiRecord>`, `ArrayList<Producto>`, `Set<Integer>`, `Map<String, List<Detalle>>`). Al abrir **`✏️ Editar Bucket`**, el valor parametrizado actual se precarga íntegramente sin perder su declaración genérica.
3. **Validación sintáctica previa al guardado:** Al guardar un Bucket en modo `DEFINED`, se valida que ningún campo tenga el `tipo` vacío y que cumpla una sintaxis válida de identificador Java o tipo genérico parametrizado (rechazando entradas vacías, genéricos sin tipo como `List<>` o delimitadores desbalanceados).


---

## 14. Unificación a Bucket en el Motor `DOCUMENT` (RF-12)

En todo el ecosistema **JettraStore** (`JettraStore`, `JettraStoreDriver`, `JettraStoreShell` y `JettraStoreExplorer`), el motor **`DOCUMENT`** opera exclusivamente bajo el modelo unificado de **Bucket** (eliminando las abstracciones y comandos de `COLLECTION`):

- En **`/database`**, el grupo **`⚙️ DOCUMENT`** dentro de **Motores de Almacenamiento y Buckets** permite crear (`➕ Añadir Bucket en DOCUMENT`), editar (`✏️ Editar`), eliminar (`🗑️ Remover`) e indexar (`⚡ Administrar Índices`) únicamente **Buckets** (`NONE` o `DEFINED`).
- En **`/explorer`**, el **Tree Explorador Jerárquico** (`Database -> Engine -> Bucket`), la cabecera **`📦 Bucket Seleccionado`**, el modal de **`📐 Estructura del Bucket`** y el modal de **`⚡ Índices del Bucket`** operan uniformemente sobre **Buckets** para `DOCUMENT` y el resto de motores.

---

## 8. Sincronización en Vivo de `/explorer` con `examplesedb` (`JettraStoreExampleSE`) — RF-14

Cuando una aplicación cliente como **`JettraStoreExampleSE`** crea la base de datos `examplesedb` con sus **Buckets** (`Pais` en `JAVA_RECORD`, `Producto` y `NotasLibres` en `DOCUMENT`), esquemas (`DEFINED`/`NONE`), índices (`AUTO_INCREMENT`, `BTREE`, `NUMERIC`) y registros con **`JettraId`**, la vista `/explorer` de **`JettraStoreExplorer`** los carga en vivo mediante **`JettraStoreDriver`**:

1. **Flujo de consulta en `/explorer`:**
   - `RecordExplorerFluxView` invoca `plugin.syncDatabaseContentsFromDriver(currentDb)`.
   - `JettraStorePlugin` solicita a `JettraClient.syncDatabaseFromPrimary(host, port, currentDb)` la instantánea más reciente (`TYPE_SYNC_DATA_REQ` → `<dbName>_meta.json`) desde el nodo `PRIMARY` (con respaldo en disco local si se comparte directorio de almacenamiento).
   - A partir de `JettraStoreDriver`, carga:
     - **Buckets reales:** `client.listBuckets(dbName)` y `client.getDocumentEngineNames(dbName)`.
     - **Esquemas (`DEFINED`/`NONE`):** `BucketMetadata.structureType()` y `BucketMetadata.attributes()`.
     - **Índices por Bucket:** `client.listIndexes(dbName)` filtrados por nombre de Bucket.
     - **Registros y `JettraId`:** `client.findAllBucketRecords(dbName, bucketName)`, mostrando el `JettraId` en la columna `ID`, resumen de campos, versión y fecha de mutación en la `DataTable`.
2. **Diagnóstico si `JettraStoreShell` muestra datos y `/explorer` no:**
   - Verifique en `/cluster` que el nodo `PRIMARY` esté **ACTIVE** y apuntando al mismo puerto gRPC (`50001`) usado por `JettraStoreExampleSE` y `JettraStoreShell`.
   - Revise el banner flash de `/explorer` (los errores de sincronización del driver ya no se silencian y se registran en consola con prefijo `[JettraStoreExplorer]`).
   - Reinicie `JettraStoreExplorer` si se recompiló `JettraStoreDriver` o `JettraStoreExplorer`.

---

## 9. Despliegue Optimizado en Docker y Docker Compose (RF-15: Bajo Consumo RAM/CPU y Monitoreo Raft)

### 1. Dockerfile Multi-Etapa de Bajo Consumo (`JettraStoreExplorer/Dockerfile`)
- Build multi-etapa sobre `bellsoft/liberica-runtime-container:jre-25-stream-musl` con usuario no root (`1000:1000`).
- Footprint acotado: `mem_limit: 512m`, `cpus: 1.0`, `JAVA_OPTS="-Xms96m -Xmx384m -XX:MaxMetaspaceSize=192m -XX:MaxDirectMemorySize=128m"` y `JAVA_TOOL_OPTIONS` con `-XX:+UseContainerSupport -XX:+UseG1GC -XX:+UseStringDeduplication -XX:+UseCompactObjectHeaders`.
- Volúmenes persistentes `/app/memory` y configuración del clúster `/jettra/config/cluster.config`.

### 2. Despliegue 1 Nodo y 3 Nodos Raft
```bash
# 1 Nodo (JettraStore + Shell + Explorer en http://localhost:8085)
docker compose -f docker-compose-single-node.yml up -d

# 3 Nodos Raft (JettraStore x3 + Shell + Explorer en http://localhost:8085)
docker compose up -d
```

### 3. Monitoreo en Vivo de Consenso Raft y Failover en `/cluster` y `/explorer`
- Abrir `http://localhost:8085/cluster` (credenciales por defecto `admin` / `admin123`): verifica en tiempo real **1 `PRIMARY` (`LEADER`)** y **2 `SECONDARY` (`FOLLOWER`)**.
- Al detener `jettra-node-01` (`docker stop jettra-node-01`), `/cluster` y `/map` detectan la desconexión de `node-01` y reflejan automáticamente el nuevo `PRIMARY` promovido, manteniendo el acceso de lectura/escritura en `/explorer`.
- Al reiniciar `jettra-node-01` (`docker start jettra-node-01`), el nodo se reincorpora al quórum como `ACTIVE` conservando su volumen de almacenamiento persistente.

### 4. Construcción y Publicación en Docker Hub
```bash
docker build -t <usuario>/jettrastoreexplorer:1.0 -t <usuario>/jettrastoreexplorer:latest ./JettraStoreExplorer
docker login
docker push <usuario>/jettrastoreexplorer:1.0
docker push <usuario>/jettrastoreexplorer:latest
```

---

## 15. Migrador de PostgreSQL a JettraStore y Generador de Proyecto Backend (`/migrator`) — RF-17

El gestor web **JettraStore Explorer** integra en la ruta **`/migrator`** una herramienta visual completa para migrar bases de datos relacionales **PostgreSQL** hacia el ecosistema multimodelo **JettraStore**, preservando la fidelidad absoluta de tipos críticos y generando automáticamente un proyecto backend moderno en **Java 25+** empaquetado en formato `.zip`.

### 1. Organización por Pestañas, Parámetros de Conexión y Opciones en `/migrator`
La vista **`/migrator`** (accesible desde el menú lateral en el grupo **🗄️ Catálogo y Motores** y en la barra de pestañas superiores) se organiza en **dos pestañas**:
1. **📄 Migrar desde Script SQL de PostgreSQL (.sql)** *(activa de forma predeterminada)*: permite subir un archivo `.sql` o pegar contenido SQL, elegir base destino y motor (`Motor Destino JettraStore`), analizar (`🔍 Analizar Script SQL`), crear la base en JettraStore (`🚀 Analizar y Crear Base de Datos en JettraStore`) o reiniciar el flujo con **`🧹 Limpiar`**. *(La opción `Simular Script (Dry-Run)` fue retirada del flujo `.sql` para simplificar la migración directa).*
2. **🔌 Parámetros de Conexión PostgreSQL y Destino JettraStore** *(colapsada inicialmente; se despliega al hacer clic en su pestaña)*: para conectarse directamente por JDBC a un servidor PostgreSQL en vivo:
- **Servidor Host PostgreSQL:** Dirección IP o hostname del servidor PostgreSQL (por defecto `127.0.0.1`).
- **Puerto:** Puerto TCP de PostgreSQL (por defecto `5432`).
- **Base de Datos Origen:** Nombre de la base de datos PostgreSQL a introspeccionar.
- **Esquema:** Esquema relacional a procesar (por defecto `public`).
- **Usuario y Contraseña:** Credenciales de autenticación en PostgreSQL.
- **Base de Datos Destino JettraStore:** Nombre de la base de datos a crear o poblar en el clúster JettraStore (por ejemplo `migrated_db`).
- **Motor Destino JettraStore:** Catálogo completo de motores soportados por JettraStore (`DOCUMENT`, `KEY_VALUE`, `VECTOR`, `GRAPH`, `TIME_SERIES`, `GEOSPATIAL`, `COLUMNAR`, `OBJECT`, `JAVA_RECORD`), tanto para scripts `.sql` como para conexión directa PostgreSQL.
- **Paquete Java Backend:** Paquete base para el código generado (por defecto `com.example.jettra.backend`).
- **Opciones de Red, Limpieza y Artefacto:**
  - `🔒 Conexión SSL`: Activa negociación TLS/SSL con el servidor PostgreSQL.
  - `📦 Generar Proyecto Backend (.zip)`: Empaqueta la arquitectura backend completa en un archivo descargable.
  - `🧹 Limpiar`: Restablece por completo el área **Contenido SQL**, desvincula cualquier archivo `.sql` adjunto, vacía la sección **🗂️ Estructura y Mapeo de Tablas**, limpia mensajes o errores previos y deja lista la vista para cargar otro script.

### 2. Flujo de Trabajo
1. **🔌 Conectar y Listar BDs (Descubrimiento Dinámico de Bases de Datos y Esquemas):**
   - El usuario introduce las credenciales (Host, Puerto, Usuario, Contraseña) y pulsa **"🔌 Conectar y Listar BDs"**.
   - JettraStore Explorer se conecta a la instancia de PostgreSQL, consulta el catálogo del servidor (`pg_database`, `information_schema.schemata`) y obtiene la lista completa de todas las bases de datos disponibles y los esquemas del servidor.
   - La interfaz actualiza reactivamente los selectores desplegables (**Base de Datos Origen** y **Esquema**) y despliega un panel visual con distintivos interactivos de las bases de datos detectadas.
   - El usuario **selecciona la base de datos y esquema que desea migrar** directamente desde el menú desplegable interactivo. Al seleccionarla, el campo de base de datos destino en JettraStore se ajusta automáticamente con el nombre seleccionado.
2. **🔍 Analizar Esquema / Script SQL (`🗂️ Estructura y Mapeo de Tablas`):**
   - Conecta mediante JDBC oficial (`org.postgresql:postgresql`) o analiza el script `.sql` cargado (`CREATE TABLE`, `ALTER TABLE`, `CREATE INDEX`, `INSERT INTO`, `COPY ... FROM stdin`).
   - Muestra tarjetas desglosadas por tabla con columnas, tipos Java (`BigDecimal`, ISO-8601), reglas `JettraRules` e índices (`BTREE`, `NUMERIC`, `AUTO_INCREMENT`).
   - **Override de motor por tabla (`selectOne`):** Cada tarjeta de tabla incluye un selector de motor preseleccionado automáticamente con el valor de **Motor Destino JettraStore**. El usuario puede cambiar el motor de cualquier tabla individualmente (por ejemplo `cuentas -> KEY_VALUE`, `metricas -> TIME_SERIES`) sin alterar el motor por defecto de las demás.
3. **🚀 Iniciar Migración / Progreso en Vivo y Detención (`⏹️ Detener Migración`):**
   - Asegura la creación de la base de datos destino mediante `JettraClient.createDatabase(targetDb)`.
   - Crea cada **Bucket** respetando el motor seleccionado para su tabla (`DOCUMENT`, `KEY_VALUE`, `VECTOR`, `GRAPH`, `TIME_SERIES`, `GEOSPATIAL`, `COLUMNAR`, `OBJECT`, `JAVA_RECORD`) con estructura `DEFINED` y sus índices equivalentes.
   - Ejecuta la migración mostrando **progreso en tiempo real** (`/api/migrator/start` y `/api/migrator/status`: barra de porcentaje `%`, tablas migradas, registros transferidos, bucket actual, tiempo transcurrido y consola de logs) e incluye el botón **`⏹️ Detener Migración`** (`/api/migrator/stop` o `action=stop_migration`) para cancelar cooperativamente el proceso en curso de forma segura.
   - Si está habilitado, empaqueta el backend en memoria y muestra el botón `📦 Descargar Proyecto Backend (.zip)`.
4. **🧪 Simulación (Dry-Run):**
   - Ejecuta la introspección y genera el proyecto backend sin insertar registros ni mutar el almacenamiento de JettraStore.

### 3. Reglas de Mapeo y Fidelidad de Tipos Críticos
Para evitar cualquier pérdida de información o distorsión durante la migración:
- **Decimales de alta precisión (`NUMERIC`, `DECIMAL`):** Se extraen y manejan como **`java.math.BigDecimal`** usando representaciones de cadena exacta (`toPlainString()`). Queda estrictamente prohibida la conversión intermedia a `float` o `double` para evitar imprecisiones de coma flotante IEEE 754 en montos contables o financieros.
- **Fechas y Marcas de Tiempo (`TIMESTAMP`, `TIMESTAMPTZ`, `DATE`):**
  - `TIMESTAMPTZ` / `TIMESTAMP` se mapean a **`java.time.Instant`** o **`java.time.OffsetDateTime`**, serializados en formato estándar ISO-8601 con zona y microsegundos (`YYYY-MM-DDTHH:mm:ss.SSSSSSZ`).
  - `DATE` se mapea a **`java.time.LocalDate`** en formato `YYYY-MM-DD`.
  - `TIME` se mapea a **`java.time.LocalTime`** (`HH:mm:ss`).
- **Identificadores y Claves Primarias (`JettraId`):**
  - Si la fila no cuenta con un ID explícito, se asigna un **`JettraId`** canónico hexadecimal de 32 caracteres generado con el scope `database:bucket`.
- **Autoincrementables (`SERIAL`, `BIGSERIAL`, `IDENTITY`):** Se mapean a tipos `Long` y se les asocia un índice **`AUTO_INCREMENT`** en el Bucket.
- **Cadenas y Restricciones:** Se mapean a `String` y se generan anotaciones **`JettraRules`** (`@NotNull`, `@NotBlank`, `@Size(max = N)`).

### 4. Estructura del Proyecto Backend Descargable (`.zip`)
El archivo `.zip` generado (descargable desde `/api/migrator/download`) contiene un proyecto Maven completo y ejecutable:
```text
jettra-backend/
├── pom.xml                                   # Configurado para Java 25+, JettraServer, JettraStoreDriver, JettraRules, JettraJWT
├── README.md                                 # Guía de compilación, ejecución y catálogo de endpoints
├── src/main/resources/
│   └── application.properties                # Configuración de puerto (8080), host JettraStore y secreto JWT
└── src/main/java/com/example/jettra/backend/
    ├── App.java                              # Servidor JettraServer principal con Virtual Threads (Loom)
    ├── model/
    │   └── {Tabla}.java                      # Java 25 Records inmutables con anotaciones JettraRules y JettraId
    ├── repository/
    │   ├── JettraRepository.java             # Interfaz genérica CRUD
    │   └── {Tabla}Repository.java            # Repositorios con JettraClient y validación JettraRulesEngine
    ├── security/
    │   └── SecurityConfig.java               # Filtro de autenticación y validación de tokens Bearer con JettraJWT
    └── endpoint/
        └── {Tabla}Endpoint.java              # Controladores REST (/api/{tabla}, GET, POST, PUT, DELETE)
```

---

## 16. Validación Previa de Disponibilidad de Puerto al Iniciar (`RF-27`)

Antes de inicializar `JettraStorePlugin`, las rutas **JettraFlux** o el servidor HTTP **JettraServer**, `App` verifica de forma temprana si el puerto TCP configurado en la interfaz de red seleccionada se encuentra disponible.

### 1. Precedencia de Configuración del Puerto y Host
El punto de arranque (`App.resolveStartupConfig(args)`) resuelve el host y el puerto en el siguiente orden de prioridad:
1. **Argumentos de línea de comandos:** `--server.port=<puerto>`, `--port=<puerto>`, `-port=<puerto>`, `-p <puerto>`, `--port <puerto>` y `--server.host=<host>` / `--host=<host>` / `--bindAddress=<host>`.
2. **Propiedades del sistema JVM y variables de entorno:** `-Dserver.port=...` / `-Dport=...` / `PORT` y `-Dserver.host=...` / `-DbindAddress=...` / `-Dhost=...` / `SERVER_HOST` / `JETTRA_EXPLORER_HOST`.
3. **Archivo `microprofile-config.properties`:** `server.port` (por defecto `8085`) y `server.host` (por defecto `0.0.0.0`, permitiendo acceso remoto y LAN).

### 2. Mecanismo de Comprobación Segura (`ServerSocket` + `SO_REUSEADDR`)
* `App.isPortAvailable(host, port)` abre un `ServerSocket` de sonda dentro de un bloque `try-with-resources`, habilita `setReuseAddress(true)` para evitar falsos bloqueos tras reinicios rápidos y ejecuta `bind(...)` sobre la interfaz configurada (`0.0.0.0` / `*` o IP específica).
* El socket de prueba se cierra inmediatamente al salir del bloque `try-with-resources` antes de ceder el puerto a `JettraServer`.

### 3. Manejo Controlado de Conflictos de Puerto
Si el puerto ya está ocupado por otra instancia de `JettraStoreExplorer` u otro proceso del sistema:
* **En arranque CLI (`App.main`):** La aplicación aborta el inicio de manera controlada con código de salida `1` (`System.exit(1)`), evitando excepciones genéricas (`BindException`) y mostrando en consola:
  ```text
  ⚠️ Error: El puerto 8085 ya está en uso en la interfaz '127.0.0.1'. Detenga el proceso que lo ocupa o configure un puerto diferente para iniciar JettraStoreExplorer.
  ```
* **En arranque programático (`App.startApplication`):** Se lanza `App.PortAlreadyInUseException` antes de crear el servidor web o modificar sesiones activas.
* **Solución rápida:** Detener la instancia previa que ocupa el puerto o iniciar indicando un puerto libre:
  ```bash
  java -jar target/JettraStoreExplorer-1.0.0-SNAPSHOT.jar --server.port=8090
  ```

---

## 17. Gestión Permanente del Estado de Membresía (`cluster-state.config`) — RF-32

`JettraStoreExplorer` (`JettraStorePlugin` y la vista web `/cluster/config`) administra la topología viva del clúster sobre `<jettra.cluster_state_config_dir>/cluster-state.config` sin alterar nunca la semilla estática opcional `cluster.config`.

### 1. Flujo en `JettraStorePlugin` y `/cluster/config`
* **Lectura autoritativa (`fetchPrimaryClusterConfig`):** Consulta al `PRIMARY` activo por red Raft para obtener el último `cluster-state.config` (con versión y estado `RUNNING` / `STOPPED` / `STANDBY` por nodo), recurriendo localmente a `<jettra.cluster_state_config_dir>/cluster-state.config` o la semilla opcional si el primario aún no responde.
* **Guardado y propagación (`saveClusterConfigContent` / `synchronizeAllClusterConfigFiles`):** Valida integridad de IDs, IPs y puertos, persiste atómicamente (`.tmp` + `fsync` + `ATOMIC_MOVE`) en `cluster-state.config` y replica los bytes canónicos al `PRIMARY` y los `SECONDARY`.
* **Alta de nodos en `STANDBY`:** Al incorporar o activar un nodo desde la consola web, `JettraStoreExplorer` propaga la membresía actualizada para que el nodo en `STANDBY` adopte su rol y almacene su `cluster-state.config` local.

### 2. Configuración en `microprofile-config.properties`, `java -jar` y Docker
```properties
# JettraStoreExplorer/src/main/resources/META-INF/microprofile-config.properties
server.host=0.0.0.0
server.port=8085
jettra.cluster_state_config_dir=~/jettra-cluster-state/
```

```bash
# Ejecución standalone apuntando a estado persistente
java -jar target/JettraStoreExplorer-1.0.0-SNAPSHOT.jar \
  -Djettra.cluster_state_config_dir=$HOME/jettra-cluster-state \
  --server.host=0.0.0.0 --server.port=8085
```

> Verificación automatizada en `JettraStoreExplorer`: `ClusterStateExplorerTest` comprueba con `JettraTest` que `JettraStorePlugin.saveClusterConfigContent` y `fetchPrimaryClusterConfig` persisten y sincronizan `cluster-state.config` sin modificar `cluster.config`.

---

## 18. Conexión Inicial (`cluster.ip.nodes`), Persistencia en `conecction.config` y Sincronización con `cluster-state.config` del `PRIMARY` (RF-32)

### 1. Precedencia de Carga y Persistencia Atómica (`conecction.config`)
`JettraStoreExplorer` resuelve la dirección de conexión al clúster mediante `JettraConnectionConfigManager` aplicando el siguiente orden de prioridad:
1. **`conecction.config` en el directorio de ejecución / volumen Docker:** Si el archivo `conecction.config` existe (en el directorio de trabajo del proceso o en `/app/config/conecction.config` cuando se usa Docker mediante `JETTRA_CONNECTION_CONFIG_DIR=/app/config`), prevalece como fuente activa de conexión.
2. **`cluster.ip.nodes=127.0.0.1:50001` en `microprofile-config.properties`:** Si aún no existe `conecction.config`, utiliza la propiedad `cluster.ip.nodes` (con soporte para una o múltiples direcciones `host:port` separadas por coma), y crea/actualiza `conecction.config` de forma atómica (`archivo temporal` + `FileChannel.force(true)` + `StandardCopyOption.ATOMIC_MOVE`) en cuanto el usuario edita o guarda desde `/connections`.

### 2. Lectura de `cluster-state.config` del `PRIMARY` y Sincronización en Tiempo Real
* Al conectarse a cualquier nodo (`host:port`), `JettraClient.fetchPrimaryClusterStatus(...)` consulta la topología y sigue automáticamente la referencia hacia el nodo **`PRIMARY`** activo (`TYPE_GET_CLUSTER_CONFIG_REQ` o `GET /api/v1/cluster/state.config`) para obtener `cluster-state.config`.
* El monitor en segundo plano (`Virtual Thread Loom` en `JettraStorePlugin`), junto con `SSE` (`/api/cluster/events`) y polling reactivo (`/api/cluster/status`), actualiza en tiempo real `/connections`, `/cluster`, `/explorer`, `/databases` y los indicadores de nodos `ONLINE`/`OFFLINE`, roles (`PRIMARY`/`SECONDARY`) y versión de estado.

### 3. Gestión desde `/connections` y Persistencia en Docker
* **En la vista web `/connections`:** El panel superior **Conexión Principal al Clúster (`cluster.ip.nodes / conecction.config`)** muestra el origen activo, el `PRIMARY` resuelto desde `cluster-state.config`, los nodos en tiempo real y ofrece botones dedicados para **Probar / Aplicar en Vivo** y **Guardar en `conecction.config` y Aplicar**.
* **En `Dockerfile` y `docker-compose.yml`:** `JETTRA_CONNECTION_CONFIG_DIR=/app/config` almacena `conecction.config` dentro del volumen nombrado `jettra_explorer_config:/app/config` (`jettra_single_explorer_config` en modo single-node), garantizando su persistencia tras reinicios o recreación de contenedores.

> Pruebas automatizadas (`JettraTest`): `ConnectionConfigExplorerTest` verifica la precedencia `cluster.ip.nodes` → `conecction.config`, la resolución automática `SECONDARY → PRIMARY` de `cluster-state.config` y la actualización de estado al detener nodos.

---

## 19. Administración de `cluster-state.config` del `PRIMARY` y Escalado Ilimitado de Nodos `SECONDARY`

### 1. Requisito de `cluster.config` Exclusivo del `PRIMARY` y Detección de Nodos `SECONDARY`
* En el ecosistema **JettraStore**, únicamente el nodo que arranca como **`PRIMARY`** requiere el archivo `cluster.config` (como semilla inicial si aún no existe `cluster-state.config`).
* Los nodos **`SECONDARY`** arrancan sin necesidad de `cluster.config` en estado `STANDBY`, esperando a ser detectados automáticamente por el `PRIMARY` o incorporados desde **`JettraStoreExplorer`** (`/cluster` → **Agregar Nodo**), `JettraStoreShell` o `JettraStoreDriver`, sin límite en el número total de nodos.
* Al ser detectado o añadido, cada nodo `SECONDARY` recibe automáticamente una copia actualizada de **`cluster-state.config`** y la persiste en su directorio local definido en `jettra.cluster_state_config_dir`.

### 2. Página de Administración de Archivo de Estado del Clúster (`/cluster-config`)
* En **`JettraStoreExplorer`** (menú lateral **📄 Estado Clúster (`cluster-state.config`)** y pestaña **📄 `cluster-state.config`**, reservado para perfil `ADMIN`), ya **no** se administra el archivo estático `cluster.config`.
* El archivo administrado es exclusivamente **`cluster-state.config` del nodo `PRIMARY`**.
* Al editar y presionar **💾 Guardar y Replicar `cluster-state.config`** (o **🔄 SINCRONIZAR TODOS LOS NODOS**), el sistema:
  1. Valida la integridad completa de la topología (sin IDs ni puertos gRPC/REST duplicados).
  2. Persiste atómicamente el archivo en el nodo **`PRIMARY`**.
  3. **Replica automáticamente los cambios a todos los nodos del clúster** (actualizando `cluster-state.config` en el `jettra.cluster_state_config_dir` de cada `SECONDARY` activo) y actualiza la vista en vivo de `/cluster`, `/map` y `/connections`.

---

## 20. Contenedores Docker, `script/start-node.sh` y Cierre Automático de Instancias en Pruebas (RF-36)

### 1. Despliegue en `Dockerfile` y `docker-compose` sin dependencia de `cluster.config`
* En `JettraStoreExplorer/Dockerfile`, `JettraStoreExplorer/docker-compose.yml`, `docker-compose.yml` y `docker-compose-single-node.yml`:
  * **No** se monta `cluster.config` ni se pasa `-Dcluster.config.path` en `JettraStoreExplorer`.
  * `CLUSTER_IP_NODES` (`cluster.ip.nodes`) define los endpoints semilla iniciales (`jettra-node-01:50001` en Compose, `127.0.0.1:50001` por defecto).
  * `JETTRA_CONNECTION_CONFIG_DIR=/app/config` (`jettra_explorer_config:/app/config`) persiste `conecction.config`.
  * `JETTRA_CLUSTER_STATE_CONFIG_DIR=/app/cluster-state` (`jettra_explorer_state:/app/cluster-state`) persiste el estado sincronizado del clúster.
* En los servicios de **JettraStore** (`docker-compose.yml`, `JettraStore/docker/docker-compose.yml`, `JettraStore/docker/hub/docker-compose-hub.yml` con `avbravo/jettrastore:1.0-SNAPSHOT` y `JettraStore/docker/ip/docker-compose-node-servers.yml`), únicamente el nodo **`PRIMARY`** configura `cluster.config`, mientras cada nodo **`SECONDARY`** arranca sin `cluster.config` y persiste `cluster-state.config` en `/jettra/cluster-state` (`JETTRA_CLUSTER_STATE_CONFIG_DIR=/jettra/cluster-state`) tras ser detectado por el `PRIMARY` o agregado desde `/cluster`.

### 2. Integración con `JettraStore/script/start-node.sh`
```bash
# Iniciar nodos directamente leyendo cluster.node.* y jettra.cluster_state_config_dir desde microprofile-config.properties
./script/start-node.sh node-01 PRIMARY
./script/start-node.sh node-02 SECONDARY
```

### 3. Modelo de Arranque `RF-37` (`cluster.node.ip`, `cluster.node.grpc.port`, `cluster.node.rest.port`)
* **`PRIMARY` (Evento 1):** Valida `cluster.node.id`, `cluster.node.role`, `cluster.node.ip`, `cluster.node.grpc.port` y `cluster.node.rest.port` contra `cluster.config` antes de publicar `cluster-state.config` en `jettra.cluster_state_config_dir`.
* **`SECONDARY` (Evento 2):** Arranca con `cluster.node.ip`, `cluster.node.grpc.port` y `cluster.node.rest.port` desde `microprofile-config.properties` (o variables Docker `CLUSTER_NODE_*`) **sin leer ni exigir `cluster.config`**; al ser detectado por `PRIMARY` o agregado desde `/cluster` en **JettraStoreExplorer**, recibe y guarda `cluster-state.config` en su `jettra.cluster_state_config_dir`.

Una vez en ejecución el nodo `SECONDARY`, puede ser administrado en `/cluster` y `/cluster-config` dentro de **JettraStoreExplorer**.

### 3. Cierre Limpio de Instancias y Puertos en Pruebas (`mvn clean verify`)
* Al ejecutar `mvn clean verify` en `jettrastorecontainers`, `App.stopAllApplications()`, `JettraStoreServer.stopAllActiveServers()`, `NodeLifecycleManager.closeAllManagedEndpoints()` y los *Shutdown Hooks* aseguran el cierre determinista de todos los servidores HTTP/REST/gRPC y procesos hijos iniciados por las pruebas (`JettraStoreExplorerTest`, `PortAvailabilityStartupTest`, `RemoteBindConfigTest`, `ConnectionConfigExplorerTest`, `ClusterStateExplorerTest`), validando la disponibilidad posterior de todos los puertos sin intervenir procesos externos del sistema.

---

## 20. Despliegue en Docker (Local y Docker Hub) y Publicación en `avbravo/jettrastoreexplorer` (RF-43)

### 1. `Dockerfile` Oficial (Java 25+ Alpaquita/musl, ZGC Generacional y Bajo Consumo)
`JettraStoreExplorer` incluye `.dockerignore` y un `Dockerfile` multi-etapa optimizado (96–384 MB RAM, usuario no-root `1000:1000`, `-XX:+UseZGC` con Generational ZGC y `-XX:+UseCompactObjectHeaders`) con `HEALTHCHECK` en `/health`.

| Variable de Entorno | Valor por Defecto | Propósito |
| :--- | :--- | :--- |
| `SERVER_HOST` | `0.0.0.0` | Interfaz de escucha HTTP de la consola web (accesible local y remotamente). |
| `SERVER_PORT` | `8085` | Puerto HTTP de `JettraStoreExplorer`. |
| `CLUSTER_IP_NODES` | `127.0.0.1:50001` | Semilla inicial `host:port` hacia el clúster `JettraStore` (`PRIMARY` o `SECONDARY`). |
| `JETTRA_CONNECTION_CONFIG_DIR` | `/app/config` | Volumen persistente donde se almacena `conecction.config`. |
| `JETTRA_CLUSTER_STATE_CONFIG_DIR` | `/app/cluster-state` | Directorio persistente local de estado de clúster (`cluster-state.config`). |
| `STORAGE_MODE` | `OFF_HEAP` | Modo de almacenamiento interno del servidor embebido. |
| `JAVA_OPTS` | `-Xms96m -Xmx384m -XX:MaxMetaspaceSize=192m -XX:MaxDirectMemorySize=128m` | Límites de memoria JVM para bajo consumo. |

```dockerfile
# ==============================================================================
# JettraStoreExplorer Web Console (Java 25+ JettraFlux, JettraServer & Driver)
# Multi-stage Alpaquita/musl build optimizado para bajo consumo de RAM y CPU
# ==============================================================================
FROM bellsoft/liberica-runtime-container:jre-25-stream-musl AS packager
WORKDIR /staging
COPY target/JettraStoreExplorer-*.jar /staging/
COPY src/main/resources/META-INF/microprofile-config.properties /staging/config/microprofile-config.properties
COPY start.sh /staging/start.sh
RUN rm -f /staging/original-JettraStoreExplorer-*.jar && \
    if [ -f /staging/JettraStoreExplorer-*-uber.jar ]; then \
        mv /staging/JettraStoreExplorer-*-uber.jar /staging/JettraStoreExplorer.jar && rm -f /staging/JettraStoreExplorer-*.jar; \
    elif [ -f /staging/JettraStoreExplorer-*.jar ]; then \
        mv /staging/JettraStoreExplorer-*.jar /staging/JettraStoreExplorer.jar; \
    fi && \
    test -f /staging/JettraStoreExplorer.jar && \
    chmod +x /staging/start.sh

FROM bellsoft/liberica-runtime-container:jre-25-stream-musl
LABEL maintainer="Jettra Ecosystem <dev@jettra.io>"
LABEL description="JettraStoreExplorer - Consola Web Multimodelo de bajo consumo para JettraStore (Java 25+)"

RUN if command -v apk > /dev/null; then \
        apk add --no-cache curl ca-certificates tzdata && rm -rf /var/cache/apk/* /tmp/*; \
    elif command -v apt-get > /dev/null; then \
        apt-get update && apt-get install -y --no-install-recommends curl ca-certificates tzdata && rm -rf /var/lib/apt/lists/* /tmp/*; \
    fi

WORKDIR /app

RUN mkdir -p /app/config /app/memory /app/cluster-state && \
    chown -R 1000:1000 /app

COPY --from=packager --chown=1000:1000 /staging/JettraStoreExplorer.jar /app/JettraStoreExplorer.jar
COPY --from=packager --chown=1000:1000 /staging/config/microprofile-config.properties /app/config/microprofile-config.properties
COPY --from=packager --chown=1000:1000 /staging/start.sh /app/start.sh

# Flags Java 25+ (Generational ZGC por defecto en -XX:+UseZGC + Compact Object Headers)
ENV SERVER_HOST=0.0.0.0 \
    SERVER_PORT=8085 \
    STORAGE_MODE=OFF_HEAP \
    JETTRA_DOCKER_COMPOSE=true \
    MICROPROFILE_CONFIG_FILE=/app/config/microprofile-config.properties \
    JETTRA_CONNECTION_CONFIG_DIR=/app/config \
    JETTRA_CLUSTER_STATE_CONFIG_DIR=/app/cluster-state \
    CLUSTER_IP_NODES=127.0.0.1:50001 \
    JAVA_TOOL_OPTIONS="-XX:+UseContainerSupport -XX:+UseZGC -XX:+UnlockExperimentalVMOptions -XX:+UseCompactObjectHeaders -XX:CICompilerCount=2 -XX:MaxRAMPercentage=70.0 --enable-preview --enable-native-access=ALL-UNNAMED" \
    JAVA_OPTS="-Xms96m -Xmx384m -XX:MaxMetaspaceSize=192m -XX:MaxDirectMemorySize=128m"

EXPOSE 8085

VOLUME ["/app/memory", "/app/config", "/app/cluster-state"]

HEALTHCHECK --interval=10s --timeout=5s --start-period=8s --retries=3 \
    CMD curl -fsS http://localhost:${SERVER_PORT:-8085}/health || exit 1

USER 1000:1000

ENTRYPOINT ["sh", "-c", "mkdir -p \"${JETTRA_CLUSTER_STATE_CONFIG_DIR:-/app/cluster-state}\" \"${JETTRA_CONNECTION_CONFIG_DIR:-/app/config}\"; exec java $JAVA_OPTS -Dserver.host=${SERVER_HOST:-0.0.0.0} -Dserver.port=${SERVER_PORT:-8085} -Dmicroprofile.config.file=${MICROPROFILE_CONFIG_FILE} -Djettra.explorer.config.file=${MICROPROFILE_CONFIG_FILE} -Djettra.connection.config.dir=${JETTRA_CONNECTION_CONFIG_DIR:-/app/config} -Djettra.cluster_state_config_dir=${JETTRA_CLUSTER_STATE_CONFIG_DIR:-/app/cluster-state} -Dcluster.ip.nodes=${CLUSTER_IP_NODES:-127.0.0.1:50001} -jar /app/JettraStoreExplorer.jar \"$@\"", "--"]
```

### 2. Compilación y Publicación Automatizada en Docker Hub (`script/generate-docker-image-to-dockerhub.sh`)

El script **`JettraStoreExplorer/script/generate-docker-image-to-dockerhub.sh`** automatiza la detección de la versión desde `pom.xml` (`1.0.0-SNAPSHOT`), la compilación con Maven (permitiendo elegir con o sin pruebas `JettraTestRunner`), la construcción de la imagen Docker (`jettrastoreexplorer:<VERSION>` / `latest`), la autenticación en Docker Hub y la publicación en **`avbravo/jettrastoreexplorer`**:

```bash
cd JettraStoreExplorer
chmod +x script/generate-docker-image-to-dockerhub.sh
./script/generate-docker-image-to-dockerhub.sh
```

También puede ejecutarse manualmente paso a paso:
```bash
cd JettraStoreExplorer
mvn clean package
docker build -t jettrastoreexplorer:1.0.0-SNAPSHOT -t jettrastoreexplorer:latest .
docker login -u avbravo
docker tag jettrastoreexplorer:1.0.0-SNAPSHOT avbravo/jettrastoreexplorer:1.0.0-SNAPSHOT
docker tag jettrastoreexplorer:1.0.0-SNAPSHOT avbravo/jettrastoreexplorer:latest
docker push avbravo/jettrastoreexplorer:1.0.0-SNAPSHOT
docker push avbravo/jettrastoreexplorer:latest
```

### 3. Ejecución con `docker-compose.yml` (Imagen desde Docker Hub — RF-46)

El archivo raíz **`JettraStoreExplorer/docker-compose.yml`** consume directamente la imagen publicada en Docker Hub (`avbravo/jettrastoreexplorer:1.0.0-SNAPSHOT`, sin compilación local implícita) utilizando `network_mode: host` para conectarse tanto a nodos locales (`127.0.0.1:50001`) como a clústeres remotos vía `CLUSTER_IP_NODES`:

```bash
cd JettraStoreExplorer

# Clúster local en 127.0.0.1:50001 (puerto web 8085)
docker compose up -d

# Clúster distribuido en LAN y puerto web personalizado
SERVER_PORT=8085 \
CLUSTER_IP_NODES=192.168.60.243:50001,192.168.60.246:50001 \
docker compose up -d

# Verificar salud y logs
curl -s http://127.0.0.1:8085/health && echo
docker compose logs -f
```

* **Parámetros principales de conexión al clúster en `docker-compose.yml`:**
  * `CLUSTER_IP_NODES`: lista `host:grpcPort` separada por comas (p. ej. `127.0.0.1:50001` o `192.168.60.243:50001,192.168.60.246:50001`).
  * `SERVER_HOST` / `SERVER_PORT`: dirección y puerto HTTP de la consola web (`0.0.0.0` / `8085`).
  * `STORAGE_MODE`: modo de almacenamiento (`OFF_HEAP`, `DISK_MEMORY` o `JVM_RAM`).
  * `JETTRA_CONNECTION_CONFIG_DIR` (`/app/config`) y `JETTRA_CLUSTER_STATE_CONFIG_DIR` (`/app/cluster-state`): volúmenes persistentes para `conecction.config` y `cluster-state.config`.
  * `JETTRA_ADMIN_USERNAME` / `JETTRA_ADMIN_PASSWORD`: credenciales para autenticación `JettraJWT` contra `/api/v1/cluster/shutdown` y operaciones administrativas del clúster.

* **Variantes adicionales en `docker/`:**
  * Imagen local: `docker compose -f docker/local/docker-compose-local.yml up -d --build`
  * Imagen Docker Hub: `docker compose -f docker/hub/docker-compose-hub.yml up -d`

* **Imagen local (`docker/local/docker-compose-local.yml`):**
  ```bash
  # Construir y levantar contra 127.0.0.1:50001
  docker compose -f docker/local/docker-compose-local.yml up -d --build

  # Conectar a un clúster remoto en red LAN
  SERVER_PORT=8085 CLUSTER_IP_NODES=192.168.60.243:50001,192.168.60.246:50001 \
  docker compose -f docker/local/docker-compose-local.yml up -d
  ```
```yaml
# ==============================================================================
# JettraStoreExplorer - Docker Compose con Imagen Local (Bajo Consumo RAM/CPU)
# Archivo: docker/local/docker-compose-local.yml
#
# Prerrequisito: compilar el Uber JAR con `mvn clean package` en JettraStoreExplorer/
# Ejecución:
#   docker compose -f docker/local/docker-compose-local.yml up -d --build
# Conexión a un clúster remoto y puerto personalizado:
#   SERVER_PORT=8085 CLUSTER_IP_NODES=192.168.60.243:50001,192.168.60.246:50001 \
#   docker compose -f docker/local/docker-compose-local.yml up -d
# ==============================================================================
services:
  jettrastore-explorer:
    build:
      context: ../..
      dockerfile: Dockerfile
    pull_policy: build
    image: ${JETTRA_EXPLORER_LOCAL_IMAGE:-jettrastoreexplorer:1.0-SNAPSHOT}
    container_name: ${JETTRA_EXPLORER_CONTAINER_NAME:-jettrastore-explorer-local}
    network_mode: host
    restart: unless-stopped
    stop_grace_period: 20s
    environment:
      - SERVER_HOST=${SERVER_HOST:-0.0.0.0}
      - SERVER_PORT=${SERVER_PORT:-8085}
      - STORAGE_MODE=${STORAGE_MODE:-OFF_HEAP}
      - JETTRA_DOCKER_COMPOSE=true
      - MICROPROFILE_CONFIG_FILE=/app/config/microprofile-config.properties
      - JETTRA_CONNECTION_CONFIG_DIR=/app/config
      - JETTRA_CLUSTER_STATE_CONFIG_DIR=/app/cluster-state
      - CLUSTER_IP_NODES=${CLUSTER_IP_NODES:-127.0.0.1:50001}
      - JAVA_OPTS=${JAVA_OPTS:--Xms96m -Xmx384m -XX:MaxMetaspaceSize=192m -XX:MaxDirectMemorySize=128m}
    mem_limit: ${JETTRA_EXPLORER_MEM_LIMIT:-512m}
    mem_reservation: 128m
    cpus: ${JETTRA_EXPLORER_CPUS:-1.0}
    volumes:
      - jettra_explorer_local_config:/app/config
      - jettra_explorer_local_memory:/app/memory
      - jettra_explorer_local_state:/app/cluster-state
    healthcheck:
      test: ["CMD-SHELL", "curl -fsS http://127.0.0.1:${SERVER_PORT:-8085}/health || exit 1"]
      interval: 10s
      timeout: 5s
      retries: 3
      start_period: 8s

volumes:
  jettra_explorer_local_config:
    name: jettra_explorer_local_config
    driver: local
  jettra_explorer_local_memory:
    name: jettra_explorer_local_memory
    driver: local
  jettra_explorer_local_state:
    name: jettra_explorer_local_state
    driver: local
```

* **Imagen desde Docker Hub (`docker/hub/docker-compose-hub.yml`):**
  ```bash
  docker compose -f docker/hub/docker-compose-hub.yml up -d

  # Especificando versión y clúster remoto
  JETTRA_EXPLORER_IMAGE=avbravo/jettrastoreexplorer:1.0-SNAPSHOT \
  SERVER_PORT=8085 CLUSTER_IP_NODES=192.168.60.243:50001,192.168.60.246:50001 \
  docker compose -f docker/hub/docker-compose-hub.yml up -d
  ```
```yaml
# ==============================================================================
# JettraStoreExplorer - Docker Compose desde Docker Hub (avbravo/jettrastoreexplorer)
# Archivo: docker/hub/docker-compose-hub.yml
#
# Descarga y ejecuta la consola web sin compilar localmente.
# Ejecución:
#   docker compose -f docker/hub/docker-compose-hub.yml up -d
# Conexión a un clúster remoto:
#   SERVER_PORT=8085 CLUSTER_IP_NODES=192.168.60.243:50001,192.168.60.246:50001 \
#   docker compose -f docker/hub/docker-compose-hub.yml up -d
# ==============================================================================
services:
  jettrastore-explorer:
    image: ${JETTRA_EXPLORER_IMAGE:-avbravo/jettrastoreexplorer:1.0-SNAPSHOT}
    pull_policy: ${JETTRA_PULL_POLICY:-if_not_present}
    container_name: ${JETTRA_EXPLORER_CONTAINER_NAME:-jettrastore-explorer-hub}
    network_mode: host
    restart: unless-stopped
    stop_grace_period: 20s
    environment:
      - SERVER_HOST=${SERVER_HOST:-0.0.0.0}
      - SERVER_PORT=${SERVER_PORT:-8085}
      - STORAGE_MODE=${STORAGE_MODE:-OFF_HEAP}
      - JETTRA_DOCKER_COMPOSE=true
      - MICROPROFILE_CONFIG_FILE=/app/config/microprofile-config.properties
      - JETTRA_CONNECTION_CONFIG_DIR=/app/config
      - JETTRA_CLUSTER_STATE_CONFIG_DIR=/app/cluster-state
      - CLUSTER_IP_NODES=${CLUSTER_IP_NODES:-127.0.0.1:50001}
      - JAVA_OPTS=${JAVA_OPTS:--Xms96m -Xmx384m -XX:MaxMetaspaceSize=192m -XX:MaxDirectMemorySize=128m}
    mem_limit: ${JETTRA_EXPLORER_MEM_LIMIT:-512m}
    mem_reservation: 128m
    cpus: ${JETTRA_EXPLORER_CPUS:-1.0}
    volumes:
      - jettra_explorer_hub_config:/app/config
      - jettra_explorer_hub_memory:/app/memory
      - jettra_explorer_hub_state:/app/cluster-state
    healthcheck:
      test: ["CMD-SHELL", "curl -fsS http://127.0.0.1:${SERVER_PORT:-8085}/health || exit 1"]
      interval: 10s
      timeout: 5s
      retries: 3
      start_period: 8s

volumes:
  jettra_explorer_hub_config:
    name: jettra_explorer_hub_config
    driver: local
  jettra_explorer_hub_memory:
    name: jettra_explorer_hub_memory
    driver: local
  jettra_explorer_hub_state:
    name: jettra_explorer_hub_state
    driver: local
```

### 4. Verificación del Servicio Web
```bash
curl -s http://127.0.0.1:8085/health && echo
# Abrir en el navegador: http://localhost:8085/login (admin / admin123)
```

---

## Detención del Nodo `PRIMARY` y Failover Automático (Paridad con `JettraStoreDriver` y `JettraStoreShell`)

Desde la vista `/cluster` (`Apagar Nodo` -> `POST /api/cluster/nodes/shutdown` o `/cluster?action=shutdown_node&nodeId=<id>`), `JettraStoreExplorer` permite detener **cualquier nodo activo**, incluido el nodo `PRIMARY` vigente, en plena paridad con `JettraClient.stopClusterNode(...)` (`JettraStoreDriver`) y `STOP NODE <nodeId>` (`JettraStoreShell`):

1. **Detección segura de contenedor Docker en ejecución (`findRunningContainer`):**
   - Solo considera contenedores en estado `running` (nunca contenedores `Exited`/antiguos) y valida el puerto/entorno (`CLUSTER_NODE_ID`, `CLUSTER_NODE_GRPC_PORT`) en modo `network_mode: host`.
   - Cuando el nodo objetivo corresponde a un contenedor en ejecución, ejecuta `docker stop` para enviar `SIGTERM` limpio (disparando el *shutdown hook* de `JettraStoreServer` y respetando `restart: unless-stopped` sin reinicio automático) y verifica el cierre real del puerto TCP.
2. **Respaldo garantizado Raft + REST autenticado (`Paridad Driver/Shell`):**
   - Si el nodo es bare-metal, loopback local, remoto o si su puerto TCP sigue respondiendo tras el paso anterior, `NodeLifecycleManager` despacha automáticamente la trama Raft `TYPE_NODE_STOPPING` (`LIFECYCLE_SHUTDOWN:<nodeId>`) y el respaldo REST autenticado `POST /api/v1/cluster/shutdown` (con token `JettraJWT` obtenido mediante las credenciales de administrador), seguido de terminación controlada por `ProcessHandle` en host local si fuera necesario.
3. **Promoción automática de nuevo `PRIMARY` (Failover Raft) y sincronización de estado:**
   - Al detenerse el `PRIMARY`, `JettraStoreServer.stop()` difunde `TYPE_NODE_STOPPING` a los pares activos, provocando que el siguiente nodo elegible (`SECONDARY`) asuma automáticamente el rol `PRIMARY` (`LEADER`).
   - `JettraStorePlugin.shutdownNode(...)` sondea brevemente los nodos sobrevivientes para capturar el nuevo `PRIMARY` real promovido por Raft, actualiza `cluster-state.config` marcando el nodo detenido como `STOPPED`, replica el estado a los nodos activos y notifica por SSE (`/api/cluster/events`) y `/api/cluster/status` para que la UI refleje inmediatamente al ex-`PRIMARY` como `INACTIVE / OFFLINE` y al nuevo líder como `PRIMARY / LEADER`.
4. **Cobertura de pruebas (`JettraTestRunner`):**
   - `ClusterStateExplorerTest.testShutdownPrimaryNodeStopsServerAndMarksOffline`: valida apagado real del `PRIMARY` y persistencia del estado `OFFLINE / DISCONNECTED` tras `refreshAllNodeStatuses(true)`.
   - `ClusterStateExplorerTest.testShutdownPrimaryPromotesSecondaryToPrimaryAndIgnoresStaleDockerFallback`: valida el failover completo (`node-01` `PRIMARY` -> detenido -> `node-02` promovido a `PRIMARY / LEADER`) incluso en presencia de un contenedor Docker obsoleto que no cierra el puerto objetivo.

---

## Habilitación Reactiva y Protección de "Consola SQL" según Nodo `PRIMARY` (RF-58)

El acceso a la pestaña superior **"💻 Consola SQL"** (`#topbar-query-console-btn`) y al enlace lateral **"💻 Consola SQL / JQL"** (`#sidebar-query-console-link`) está gobernado estrictamente por la disponibilidad real y saludable de un nodo **`PRIMARY`** en el clúster (`JettraStorePlugin.hasActivePrimaryNode()`):

1. **Detección estricta sin falsos positivos:**
   - Un nodo solo se considera `PRIMARY` saludable cuando está activo/alcanzable (`isActive()`), su rol real reportado por el clúster (`/api/v1/health` / `cluster-state.config`) es `PRIMARY`/`LEADER` y su estado Raft no está en `DISCONNECTED`, `ELECTION`, `TRANSITIONING`, `STANDBY` o `CANDIDATE`.
   - `JettraStorePlugin.reconcilePrimaryLeadership()` y `getPrimaryNode()` no promueven en memoria a un nodo `SECONDARY` cuando el `PRIMARY` está caído o en transición sin confirmación real del clúster.
2. **Reactividad en tiempo real en la barra superior:**
   - Cuando no existe un nodo `PRIMARY` disponible, el botón **"Consola SQL"** permanece deshabilitado (`disabled`, `aria-disabled="true"`, clase `flux-tab-disabled`), con etiqueta visual **`(Sin PRIMARY)`** y `title` explicando el estado del clúster.
   - Tanto el flujo SSE (`/api/cluster/events`) como el sondeo `/api/cluster/status` (`sqlConsoleEnabled`, `primaryOnline`, `primaryStatusReason`) actualizan instantáneamente el estado del botón y del chip `[node-id]` ante failover, promoción `SECONDARY -> PRIMARY`, caída del líder o pérdida de conectividad.
3. **Protección de ruta y sesión en `/query`:**
   - Si el usuario ya se encuentra dentro de `/query` y el `PRIMARY` deja de estar disponible o entra en transición, tanto el servidor (`GET /query`, `POST /query`, `QueryConsoleFluxView`) como el cliente reactivo bloquean la ejecución de consultas SQL, deshabilitan el botón de envío y muestran la alerta `#queryPrimaryBlockedAlert` sin producir errores no controlados.


---

## Visualización de Páginas `.jettra`, Directorios de `Bucket` e Índices (RF-59)

1. **Modelo `EngineBucketInfo` y sincronización (`JettraStorePlugin`):** Cada `Bucket` sincronizado conserva el conteo de páginas `.jettra` (`pageCount`), tamaño total (`pageBytes`), listado de archivos `page_*.jettra` (`pageFiles`) y ruta del directorio físico (`bucketDirectoryPath`), actualizándose también después de operaciones CRUD e indexación.
2. **Vistas `/databases` y `/explorer`:**
   - La tabla de `Bucket`s por motor en `/databases` (`DatabasesFluxView`) muestra `<N> pág .jettra` debajo de la capacidad y conteo de objetos de cada bucket.
   - La cabecera contextual de `/explorer` (`RecordExplorerFluxView`) muestra el badge de páginas `.jettra` y el directorio físico del `Bucket` junto a su estructura, registros e índices activos.
3. **Cobertura `JettraTestRunner`:** `BucketPageAndIndexExplorerTest` valida la sincronización de `EngineBucketInfo`, la presencia de índices persistidos y el renderizado HTML de páginas `.jettra` en `DatabasesFluxView` y `RecordExplorerFluxView`.


---

## Grafo 3D del Clúster en Tiempo Real `/real` (RF-60)

1. **Nueva ruta `/real` y acceso en navegación (sin modificar `/map`):**
   - Registrada en `App.java` (`GET /real` y `GET /api/cluster/real/telemetry`) y accesible desde el menú lateral y la barra de pestañas como **🧊 Grafo 3D Tiempo Real**. La vista existente `/map` (`TransferMapFluxView`) permanece intacta.
2. **WebComponent 3D interactivo (`<jettra-cluster-graph-3d>` en `RealTimeGraph3DFluxView`):**
   - Renderiza cada nodo del clúster en 3D con código de color por rol/estado (`PRIMARY` dorado, `SECONDARY` cian, `SYNCING` ámbar, `OFFLINE`/`DEGRADED` rojo), enlaces 3D `PRIMARY -> SECONDARY` con partículas direccionales animadas durante transferencias de datos, rotación por arrastre, zoom con rueda y selección por clic.
3. **Inspector de nodo y panel de procesos en vivo:**
   - Al seleccionar un nodo en el grafo 3D se muestra su inventario local real en vivo (bases de datos, cantidad de buckets, cantidad de registros y bytes en disco).
   - El panel inferior muestra en tiempo real los procesos activos de replicación (`Syncing DB`, `Replicating Bucket`, `Transferring .jettra page`, `Catch-up completed`) alimentados por SSE (`/api/cluster/events`) y `/api/cluster/real/telemetry`.
4. **Cobertura `JettraTestRunner`:** `ClusterStateExplorerTest.testReal3DViewAndMapNonRegression` valida el renderizado del WebComponent `<jettra-cluster-graph-3d>`, los paneles de inspección/procesos y la no regresión de `/map`.


---

## Selección de Conexión al Iniciar Sesión, Gestión CRUD de Conexiones y Sincronización `cluster-state.config` en Tiempo Real (RF-71)

1. **Selección de conexión al clúster en `/login` y descarga obligatoria de `cluster-state.config`:**
   - `LoginFluxView` lista todas las conexiones configuradas en un selector `#login-connection` (`name="connectionId"`), mostrando su nombre, URL semilla (`tcp://host:port,...`) y marca `★` de predeterminada, junto con la vista previa del destino al que se conectará.
   - En cada inicio de sesión con credenciales válidas (`POST /login` -> `App.handleLoginPost`), `JettraStorePlugin.connectAndSyncClusterOnLogin(connectionId)` conecta al clúster seleccionado, descarga nuevamente `cluster-state.config` directamente desde el nodo `PRIMARY` vigente (sin reutilizar estados obsoletos), actualiza todos los nodos y sus estados (`RUNNING` -> `ACTIVE/ONLINE`, `STOPPED` -> `INACTIVE/OFFLINE`) y persiste la instantánea localmente.
2. **Edición y eliminación de conexiones en `/connections`:**
   - `ConnectionManagerFluxView` y `/connections` (`GET`/`POST`) permiten **crear**, **editar** (`/connections?edit=<id>` -> `originalId`, `id`, `name`, `url`, `username`, `password`, `isDefault`), **conectar en vivo** (`connectProfile` descargando `cluster-state.config` del `PRIMARY` de esa conexión), **fijar como predeterminada** y **eliminar** perfiles configurados (protegiendo únicamente la última conexión restante para garantizar siempre al menos una opción en `/login`).
   - Al editar la conexión activa, `JettraStorePlugin.saveOrUpdateProfile(...)` re-sincroniza inmediatamente la topología contra el nuevo destino.
3. **Actualización en tiempo real en el `PRIMARY` y en la UI:**
   - Cualquier alta (`addNode`), detención (`shutdownNode`), reactivación (`startNode`) o expulsión (`removeNode`) desde `JettraStoreExplorer` calcula `state.version` por encima de la última versión conocida tanto en disco como en el `PRIMARY` remoto (`buildClusterConfigBytesFromNodes`), propaga inmediatamente `TYPE_SYNC_CLUSTER_CONFIG` hacia el `PRIMARY` y actualiza `latestPrimaryClusterStatus`, `/api/cluster/status`, `/api/cluster/events` (SSE), `/cluster`, `/cluster-config` y el indicador de conexión de la barra superior (`#topbar-connection-name`).


---

## Aislamiento de `cluster-state.config` por Conexión (`/conecction/<id>/cluster-state.config`), Fallback Secuencial de Nodos y Sincronización Bidireccional en Tiempo Real (RF-72)

1. **Directorio dedicado por conexión (`conecction/<id>/cluster-state.config`):**
   - Cada perfil de conexión registrado en `JettraStoreExplorer` crea y mantiene su propia carpeta aislada bajo la ruta raíz configurable `jettra.explorer.connections.dir` / `JETTRA_EXPLORER_CONNECTIONS_DIR` (por defecto `conecction/`, por ejemplo `conecction/conection-01/cluster-state.config`, `conecction/conection-02/cluster-state.config`).
   - Al renombrar un perfil de conexión se migra su `cluster-state.config` al nuevo subdirectorio y al eliminar un perfil se limpia su carpeta asociada.
2. **Conexión secuencial al iniciar sesión (Evento 1 y Evento 2):**
   - Cuando el usuario inicia sesión en `/login` y selecciona una conexión (por ejemplo `connection-01`), `JettraStorePlugin.selectConnectionForLogin(...)` lee su archivo local `conecction/<id>/cluster-state.config`, ubica primero al nodo `PRIMARY` y ordena secuencialmente los demás nodos declarados en dicho archivo.
   - **Evento 1 (Failover secuencial y detección de clúster inaccesible):** si el `PRIMARY` registrado no responde, intenta conectarse secuencialmente con el siguiente nodo de `cluster-state.config` hasta encontrar uno disponible; si ninguno responde, `syncClusterStateOnLogin()` registra el error `"No hay conexión al clúster ..."` y `App.handleLoginPost` redirige a `/cluster?msg=no_cluster_connection` mostrando el banner de alerta correspondiente.
   - **Evento 2 (Descarga autoritativa desde `PRIMARY`):** al conectarse a cualquier nodo disponible del clúster, resuelve el `PRIMARY` activo, descarga su `cluster-state.config` actualizado y lo guarda atómicamente en `conecction/<id>/cluster-state.config` antes de cargar los nodos y su estado en memoria/UI.
3. **Actualización tras operaciones sobre nodos desde `JettraStoreExplorer`:**
   - Al añadir (`addNode`), detener (`shutdownNode`), reiniciar (`startNode`) o expulsar (`removeNode`) un nodo, `validateAndDistributeClusterConfigBytes` envía el cambio al clúster (`PRIMARY` primero), lee de vuelta la configuración procesada por el `PRIMARY`, actualiza atómicamente `conecction/<id>/cluster-state.config` y notifica en tiempo real a `/cluster`, `/cluster-config`, `/api/cluster/status` y `/api/cluster/events`.
4. **Eventos externos del clúster en tiempo real:**
   - Ante eventos recibidos por `JettraClusterEventBus` (`handleClusterLiveEvent`), cambios de disponibilidad detectados por el monitor de latidos (`checkNodeRealReachability`) o cambios remotos de topología/failover (`syncTopologyFromPrimaryIfChanged`), `JettraStoreExplorer` actualiza inmediatamente `conecction/<id>/cluster-state.config` y refresca la interfaz web en tiempo real.
5. **Exclusividad de nodos por conexión, barra global de conexión actual y cambio mediante combo sin cerrar sesión:**
   - Tanto al iniciar sesión en `/login` como al cambiar de perfil de conexión, `JettraStorePlugin` limpia cualquier topología previa y carga **exclusivamente** los nodos pertenecientes a la conexión activa desde su `conecction/<id>/cluster-state.config` y el `PRIMARY` de ese clúster.
   - Todas las páginas principales renderizadas con `StoreExplorerFluxTemplateView` (`/cluster`, `/databases`, `/status`, `/query`, `/connections`, `/cluster-config`, `/backups`, `/users`, `/police`, `/map`, `/real`, `/examples`, `/migrator`) muestran la conexión actual (`#active-connection-banner` y `#topbar-connection-name`) junto al combo `#global-connection-switcher` (`POST /connections/switch`), permitiendo conmutar de clúster en caliente sin cerrar la sesión.
   - Al seleccionar otra conexión en el combo `Cambiar conexión`, pulsar el botón `Conectar` o `Guardar Perfil` / `Actualizar Conexión` en `/connections` o hacer clic en los botones de navegación **`Conexiones`** (`/connections`) y **`Usuarios`** (`/users`), se activa automáticamente un overlay con barra de progreso indeterminada (`#jettra-operation-progress-overlay`, `role="progressbar"`) para indicar al usuario que la operación está en curso.
   - Cuando no existe ningún nodo activo en el clúster (`!hasAnyOnlineNode()`), las pestañas y enlaces de **`Nodos`** (`/cluster`), **`Mapa`** (`/map`), **`Grafo 3D`** (`/real`), **`Estatus`** (`/status`) y **`Backups`** (`/backups`) se deshabilitan (`flux-nav-disabled`, `flux-tab-disabled`, `disabled`, `aria-disabled="true"`), siguiendo exactamente el mismo comportamiento que `Bases de Datos`, `Ejemplos` y `Migrar PostgreSQL`, y se reactivan automáticamente al recuperar al menos un nodo en línea.

---

## Persistencia en Volumen Docker `/app/connection/<nombre-conexion>/cluster-state.config` y Sincronización al Reiniciar (RF-77)

1. **`Dockerfile`, `docker-compose.yml` y `start.sh`:**
   - `JettraStoreExplorer/Dockerfile` expone y declara el volumen permanente `/app/connection` (`VOLUME ["/app/memory", "/app/config", "/app/cluster-state", "/app/connection"]`) y configura `JETTRA_EXPLORER_CONNECTIONS_DIR=/app/connection` (`-Djettra.explorer.connections.dir=/app/connection`).
   - `JettraStoreExplorer/docker-compose.yml` (y los compose raíz `docker-compose.yml` / `docker-compose-single-node.yml`) montan el volumen nombrado `jettra_explorer_connection:/app/connection` (y `jettra_single_explorer_connection:/app/connection`).
2. **Conservación y actualización automática al detener/reiniciar el contenedor:**
   - Al iniciar o reiniciar **JettraStoreExplorer**, `loadConnections()` conserva y redescubre las carpetas existentes en `/app/connection/<nombre>/cluster-state.config` mediante `discoverPersistedConnectionProfiles()`, `initServerNodesWithoutRefresh()` precarga el estado persistido y `syncTopologyFromPrimaryIfChanged(true)` sondea al clúster activo (`PRIMARY -> SECONDARY`) para descargar y actualizar inmediatamente `/app/connection/<nombre>/cluster-state.config` desde el nodo `PRIMARY` vigente.

---

## Control Reactivo del Botón «Usuarios» según Conexión al Clúster y Nodo PRIMARY Activo (RF-80)

1. **Regla centralizada en `JettraStorePlugin` (`canManageUsers = isClusterConnected && hasActivePrimaryNode`):**
   - `JettraStorePlugin.isClusterConnected()` inicia desconectado (`connected = false`) hasta confirmar conectividad válida con el clúster (`hasAnyOnlineNode()` y sin errores en `lastConnectionSyncError`).
   - `JettraStorePlugin.canManageUsers()` evalúa simultáneamente `isClusterConnected() && hasActivePrimaryNode()`; en caso contrario `getUsersUnavailableReason()` describe si falta conexión al clúster o un nodo `PRIMARY` activo y saludable (excluyendo nodos en transición `ELECTION`/`DISCONNECTED`/`STANDBY` o clústeres con solo réplicas `SECONDARY`).
2. **Estado inicial y actualización reactiva en la barra y menú lateral (`StoreExplorerFluxTemplateView`):**
   - Tanto el botón superior `#topbar-users-btn` (`👥 Usuarios`) como el acceso lateral `#sidebar-users-btn` (`👥 Seguridad y Roles de Usuario`) se renderizan deshabilitados (`disabled`, `aria-disabled="true"`, `flux-tab-disabled` / `flux-nav-disabled`, `href="#"`) cuando `!canManageUsers()`.
   - El cliente web consume `/api/cluster/status` (sondeo) y `/api/cluster/events` (SSE), que exponen `clusterConnected`, `canManageUsers` y `usersUnavailableReason`. Ante cualquier caída de conexión, pérdida o degradación de `PRIMARY`, o recuperación/failover hacia un nuevo `PRIMARY`, `applyTopbarClusterData(...)` habilita o deshabilita ambos botones de forma inmediata.
3. **Protección de sesiones o flujos en curso en `/users` (`UserManagerFluxView` y `App`):**
   - Si se pierde la conexión o deja de haber un nodo `PRIMARY` activo mientras `/users` está abierto, `applyTopbarClusterData(...)` muestra la alerta `#users-live-unavailable-banner` y deshabilita los controles de mutación en curso (`[data-users-mutation="true"]`, formularios de `/users`).
   - En servidor, `App.handleUsersGet`, `App.handleUsersPost` (`save_user`, `update_user`, `delete_user`) y las mutaciones de permisos de usuarios en `/databases` (`add_db_user`, `remove_db_user`) validan `plugin.canManageUsers()`, bloquean la edición/mutación y redirigen con `?msg=primary_required` mostrando `#users-blocked-banner` sin alterar el catálogo de usuarios.

---

## Indicador de Progreso (`ProgressBar`) al Presionar el Botón `cluster-state.config` (RF-81)

1. **Activación inmediata del ProgressBar y ejecución asíncrona:**
   - Al hacer clic en el botón **`cluster-state.config`** de la barra superior (`#topbar-cluster-config-btn`), el acceso del menú lateral (`#sidebar-cluster-config-btn`) o los botones internos de `/cluster-config` (`#btnReloadClusterConfig`, `#btnSaveClusterConfig`, `#btnSyncClusterConfig` marcados con `data-cluster-config-action="true"`), `StoreExplorerFluxTemplateView` invoca `window.handleClusterConfigAction(...)` / `window.runClusterConfigAsyncRequest(...)` mostrando de inmediato el overlay indeterminado `#jettra-operation-progress-overlay` (`role="progressbar"`, `data-progress-active="true"`, `.is-visible`).
   - La petición se ejecuta de forma asíncrona con `fetch` nativo y `AbortController` contra el servidor HTTP con Virtual Threads (`App.handleClusterConfigGet` / `App.handleClusterConfigPost`).
2. **Prevención de duplicados y estado ocupado:**
   - Mientras la operación está en progreso (`window.__jettraClusterConfigInFlight === true`), `setClusterConfigActionBusy(true)` aplica la clase `.is-loading` y establece `disabled="disabled"`, `aria-disabled="true"` y `aria-busy="true"` sobre todos los controles `[data-cluster-config-action="true"]`, evitando disparos concurrentes.
3. **Finalización determinista (éxito, error y timeout):**
   - En el bloque `finally` de `runClusterConfigAsyncRequest(...)`, el `ProgressBar` se oculta siempre (`window.hideJettraProgressBar()`, `data-progress-active="false"`), se restauran los botones (`setClusterConfigActionBusy(false)`) y se actualiza `#jettra-cluster-config-alert` con el mensaje de confirmación o el detalle del error / timeout (`AbortError`).







---

## Sincronización Integral en Tiempo Real de Estado, Datos y Usuarios (RF-84)

1. **Actualización reactiva vía SSE (`/api/cluster/events`) y `/api/cluster/status`:**
   - **JettraStoreExplorer** consulta en paralelo las métricas reales `/api/v1/cluster/metrics` de cada nodo activo (`App.fetchLiveSyncMetricsForNodes`) e incluye por nodo `syncState`, `databaseCount`, `totalBuckets`, `totalRecords`, `totalIndexes`, `userCount` y `catalogSignature`.
   - En la vista `/cluster` (`ClusterFluxView`), cada tarjeta de nodo actualiza en vivo los indicadores `Sincronización` (`SYNCED` / `SYNCING` / `LAGGING` / `OFFLINE`) e `Inventario Nodo` (`BDs / Buckets / Registros / Índices / Usuarios`).
   - En `/databases`, `/explorer` y `/users` (`StoreExplorerFluxTemplateView`), al detectar cambios en `catalogSignature` sin edición activa de formularios ni modales abiertos, la vista se actualiza automáticamente sin recarga manual.
2. **Propagación de usuarios hacia el clúster:**
   - Las altas, ediciones, bajas y asignaciones de permisos por base de datos en `JettraStorePlugin` se sincronizan con el nodo `PRIMARY` activo (`JettraClient.syncClusterUserAction`) para su replicación hacia todos los `SECONDARY`, y `/users` refresca automáticamente las cuentas creadas desde **JettraStoreShell**.

---

## Diálogo de Confirmación al Eliminar Conexiones en `/connections` (RF-85)

1. **Modal de confirmación JettraFlux / Flowbite CSS / Vanilla JS (`ConnectionManagerFluxView`):**
   - Al hacer clic en **🗑️ Eliminar** (`.js-delete-connection-btn` o envío de `.js-connection-delete-form`) en `/connections`, Vanilla JS intercepta la acción sin usar `window.confirm` nativo y abre el diálogo modal `#deleteConnectionModal` (`role="dialog"`, `aria-modal="true"`).
   - El modal muestra el nombre/alias (`#deleteConnModalName`), el identificador (`#deleteConnModalId`), el destino host/puerto (`#deleteConnModalUrl`), una advertencia cuando la conexión está activa (`#deleteConnActiveWarning`) y el aviso de que la acción es irreversible.
2. **Cancelación, cierre seguro y manejo de errores:**
   - Presionar **Cancelar** (`#cancelDeleteConnectionBtn`), el botón de cierre (`#closeDeleteConnectionModalBtn`), hacer clic fuera de la tarjeta del modal o pulsar la tecla `Escape` cierra el diálogo sin eliminar la conexión ni modificar la lista en `/connections`.
   - Si el backend rechaza la eliminación (por ejemplo, perfil inexistente o último perfil restante), `#deleteConnModalError` muestra el error dentro del modal y restaura el botón de confirmación para no bloquear la interfaz.
3. **Eliminación reactiva y limpieza de sesión activa (`App` y `JettraStorePlugin`):**
   - Al confirmar (`#confirmDeleteConnectionBtn`), se envía `POST /api/connections/delete` de forma asíncrona mostrando el indicador global de progreso (`showJettraProgressBar` / `hideJettraProgressBar`), se cierra el modal, se refresca reactivamente `#connections-profiles-grid` junto con `#global-connection-switcher` y se muestra la notificación de éxito en `#connections-reactive-flash`.
   - Cuando la conexión eliminada era la activa, `JettraStorePlugin.deleteProfile(String)` cierra `driverClient`, limpia `activeConnection`, establece `connected = false` y emite `notifyClusterChanged()`, actualizando `/api/cluster/status` (`Sin conexión activa`, `clusterConnected=false`, `canManageUsers=false`) y deshabilitando de inmediato los controles dependientes como el botón **Usuarios**.

---

## Optimización de Rendimiento y Latencia al Cambiar de Conexión (RF-87)

1. **Eliminación de cuellos de botella en `JettraStorePlugin` y `JettraClient`:**
   - **Paso único sin duplicidad:** `JettraStorePlugin.connectProfile(String)` ejecuta un flujo unificado (`applyEndpointsInternal`) evitando el doble parseo de `cluster-state.config`, doble cierre/reapertura de cliente y doble sincronización que ocurrían anteriormente. Además, `JettraClient.connect(..., boolean clusterMultinodeActive)` evita releer `microprofile-config.properties` en cada cambio de conexión.
   - **Descubrimiento y sondeo paralelo con Virtual Threads:** `JettraClient.fetchPrimaryClusterStatus(...)` sondea las semillas del clúster (y candidatos de failover) concurrentemente mediante `Executors.newVirtualThreadPerTaskExecutor()`, retornando en cuanto responde el `PRIMARY` vigente en lugar de esperar timeouts secuenciales `O(N * timeout)`. Del mismo modo, `JettraStorePlugin` verifica la alcanzabilidad TCP de todos los nodos en paralelo y difiere la persistencia de nodos y la sincronización ligera de catálogo a un Virtual Thread en segundo plano sin bloquear el cambio de conexión.
2. **Liberación asíncrona de recursos y protección contra *race conditions*:**
   - Al cambiar o desconectar una conexión, `closeDriverClientAsync(...)` desacopla de inmediato el `JettraClient` previo (`0 ms` de bloqueo) y libera sus recursos en un Virtual Thread dedicado.
   - `JettraStorePlugin` mantiene una época monotónica (`connectionSwitchEpoch`) verificada antes y después de las fases de red y en `refreshAllNodeStatuses(...)` / `syncDatabasesFromPrimary(...)`, descartando cualquier respuesta tardía o huérfana de conexiones previas.
3. **Conmutación reactiva en la UI y trazabilidad de latencia (`App` y `StoreExplorerFluxTemplateView`):**
   - El selector `#global-connection-switcher` invoca de forma asíncrona `POST /api/connections/switch` usando `AbortController` y secuencia monotónica (`switchSequence`), abortando tanto cambios previos en curso como sondeos `/api/cluster/status` obsoletos, e ignora respuestas con `connectionSwitchEpoch` menor al vigente.
   - El backend registra `[JettraStore Explorer] ⚡ Cambio de conexión ... completado en X ms` y expone `switchLatencyMs`, `lastConnectionSwitchMs` y `connectionSwitchEpoch` en `/api/connections/switch` y `/api/cluster/status`.



---

## Sincronización Atómica de Versiones (`_version`) e Historial (RF-05)

1. **Incremento atómico en `JettraStore` (`JettraDatabase`, `DocumentEngine`, `JettraClusterTransportServer`):**
   - `JettraDatabase.insertBucketRecord` asigna `_version = 1` y `_updatedAt` al crear un documento; `upsertBucketRecord` y `DocumentEngine.update` leen el registro previo y calculan atómicamente `nextVersion = Math.max(prevVersion + 1, incomingVersion)` evitando sobrescrituras o reinicios de versión.
   - Al recibir tramas Raft `TYPE_PUT_DOCUMENT` desde `jettra-client` o `jettra-explorer`, el nodo `PRIMARY` aplica el incremento autoritativo de `_version` y replica el payload ya versionado hacia todos los nodos `SECONDARY`.
2. **Coherencia en `JettraStoreExplorer` (`EngineRecordInfo` y `JettraStorePlugin`):**
   - `JettraStorePlugin` lee `_version` con `JettraDatabase.extractDocumentVersion(doc)`, reconstruye el `summary` actualizado y sincroniza el historial real desde `JettraClient.getVersionHistory(...)` mediante `EngineRecordInfo.syncFromStore(...)`.
   - `updateRecord` y `restoreRecordVersion` estampan `_version` y `_updatedAt` en la trama Raft `TYPE_PUT_DOCUMENT` enviada al `PRIMARY`.
   - Verificado con `JettraTest` en `VersionIncrementRf05ExplorerTest`.

---

## Soporte del Formato Compacto `.jettraback` y Barras de Progreso en `/backups` (RF-33)

1. **Generación y Descarga `.jettraback` (`JettraStorePlugin`, `App`):**
   - `JettraStorePlugin.createBackup(...)` codifica todos los buckets, esquemas (`StructureType` y `AttributeRule`), índices y registros mediante `JettrabackCodec` (`io.jettra.driver.admin.JettrabackCodec`: cabecera mágica `JTBK0001` + representación tabular columnar + GZIP) con extensión **`.jettraback`** y convención `<base-de-dato><yyyyMMddHHmmss>.jettraback`.
   - `GET /backups/download?id=...` entrega el archivo con `Content-Type: application/x-jettraback`, `Content-Disposition: attachment; filename="<archivo>.jettraback"` y cabecera `X-Jettraback-Filename`.
   - `resolveUserPath(...)` delega en `JettrabackCodec.resolveUserPath(...)` soportando tanto `~` como `$HOME`.
2. **Detección, Exploración de Directorios y Restauración Interoperable:**
   - `loadSnapshotsFromDirectory(...)` y `listBackupFilesInDirectory(...)` detectan automáticamente archivos `.jettraback` (leyendo metadatos directamente desde `JettrabackCodec.decode(...)` aun sin archivo `.meta.json` sidecar) manteniendo compatibilidad con respaldos heredados (`.jbk`, `.snap`, `.jettra`, `.json`).
   - `restoreBackupFromFile(...)` y `restoreBackupFromBytes(...)` detectan la firma `JTBK0001` y restauran base de datos, modo de almacenamiento, esquemas, índices y registros tanto de archivos generados por **JettraStoreExplorer** / **JettraStoreDriver** / **JettraStoreShell** como de archivos `.jettraback` exportados por aplicaciones **JettraServer** (`saseipback`).
3. **Interfaz Web JettraFlux (`BackupFluxView`):**
   - Actualiza botones, textos, selector `FileUpload` (`accept=".jettraback,.jbk,.snap,.json,.gz,.jettra"`) y placeholders al formato `.jettraback`, incorporando barras de progreso accesibles (`role="progressbar"`, `#explorer-backup-progress` y `#explorer-restore-progress`) durante generación y restauración.
4. **Verificación (`JettraTestRunner`):**
   - `JettraStoreExplorerTest.testBackupDownloadAndRestoreFromDirectoryAndUpload` verifica la UI `/backups` (`.jettraback` y barras de progreso), descarga `application/x-jettraback` con cabecera `JTBK0001`, detección y restauración desde directorio, restauración por subida multipart `.jettraback` e interoperabilidad con archivos `.jettraback` generados sin bloque `m`.
