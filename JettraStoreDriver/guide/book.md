# JettraStoreDriver: Manual de Referencia y Arquitectura del Conector Java 25+ (`book.md`)

**Conector Cliente de Ultra-Baja Latencia con Virtual Threads, jettra collection, Seguridad JettraJWT, Backup/Restore y Soporte Multimodelo**
*Versión de Plataforma: Java 25 LTS / Jettra Driver 1.0*

---

## 1. Visión General del Conector `JettraStoreDriver`

**`JettraStoreDriver`** es el conector cliente oficial de alta fidelidad desarrollado para interactuar con clústeres distribuidos `JettraStore`. A diferencia de los drivers de bases de datos convencionales basados en pools de hilos pesados del sistema operativo y serialización genérica en el montículo, `JettraStoreDriver` aprovecha al máximo:
* **Java 25 Virtual Threads:** Cada consulta asíncrona o flujo reactivo se ejecuta sobre Virtual Threads ligeros, eliminando la sobrecarga de cambio de contexto de la CPU.
* **Integración con `jettra collection`:** Cero uso de tipos de envoltura (`Long`, `Integer`, `Double`). Los conjuntos de resultados operan sobre arrays primitivos contiguos y buffers directos, eliminando la presión de recolección de basura (*GC pressure*).
* **Transporte Nativo `jettraGRPC`:** Multiplexación de conexiones binarias sobre HTTP/2 y sockets no bloqueantes.
* **Autenticación Obligatoria con `JettraJWT`:** Negociación y renovación transparente de tokens criptográficos.

---

## 2. Configuración y Conexión Segura

### 2.1 Dependencia Maven y Módulo JPMS (Java Platform Module System)

```xml
<dependency>
    <groupId>io.jettra</groupId>
    <artifactId>JettraStoreDriver</artifactId>
    <version>1.0-SNAPSHOT</version>
</dependency>
```

#### Declaración en `module-info.java`:
```java
module com.example.application {
    requires io.jettra.driver;
}
```

### 2.2 Inicialización del Cliente con `JettraClientConfig`
```java
package io.jettra.driver.example;

import io.jettra.driver.JettraClient;
import io.jettra.driver.config.JettraClientConfig;
import java.time.Duration;

public class ConnectionExample {
    public static void main(String[] args) {
        JettraClientConfig config = JettraClientConfig.builder()
            // Clúster de 3 nodos para failover automático
            .addClusterNode("192.168.1.101", 9091)
            .addClusterNode("192.168.1.102", 9091)
            .addClusterNode("192.168.1.103", 9091)
            // Credenciales administrativas por defecto
            .credentials("admin", "admin-jettra")
            .connectionTimeout(Duration.ofMillis(500))
            .enableVirtualThreads(true)
            .build();

        try (JettraClient client = JettraClient.connect(config)) {
            System.out.println("Conectado exitosamente. Token JettraJWT activo.");
        }
    }
}
```

### 2.3 Soporte para Topología Multinodo (`cluster.multinode.active`)

`JettraStoreDriver` incluye soporte nativo para la propiedad de configuración `cluster.multinode.active` introducida en `database.properties`, permitiendo gobernar el comportamiento de replicación y distribución tanto programáticamente como mediante archivos de configuración:

* **Modo Distribuido con Consenso (`cluster.multinode.active = on`):**
  Activa el reconocimiento del anillo dinámico y consenso distribuido integrado en JettraStore. El driver registra y coordina la presencia de los nodos réplica (`node-02`, `node-03`, etc.), permitiendo la delegación y particionamiento de datos según las políticas de saturación de memoria.
* **Modo Standalone / Servidor Único (`cluster.multinode.active = off`):**
  Desactiva el comportamiento de distribución. Todas las operaciones enviadas a través de `JettraClient` se concentran y resuelven exclusivamente en el servidor local sin distribuir datos ni coordinar con nodos secundarios.

#### Ejemplo de Configuración con `JettraClientConfig`:
```java
// Configuración explícita para modo Standalone (servidor único sin distribución)
JettraClientConfig standaloneConfig = JettraClientConfig.builder()
    .addClusterNode("127.0.0.1", 9091)
    .credentials("admin", "admin-jettra")
    .clusterMultinodeActive("off") // o .clusterMultinodeActive(false)
    .build();

try (JettraClient client = JettraClient.connect(standaloneConfig)) {
    System.out.println("Modo multinodo activo: " + client.isClusterMultinodeActive()); // false
    System.out.println("Estado multinodo: " + client.getClusterMultinodeActive());     // "off"
}
```

Al utilizar `JettraClient.connect(host, port, user, pass)`, el conector consulta automáticamente la propiedad `cluster.multinode.active` definida en `database.properties` para sincronizar su comportamiento de manera transparente.

---

## 3. Optimización con `jettra collection` (Zero-Boxing)

Al recuperar conjuntos de datos numéricos o agregaciones analíticas, el driver utiliza las colecciones nativas de alto rendimiento:

```java
import io.jettra.collection.primitive.JettraLongLongHashMap;
import io.jettra.collection.primitive.JettraDoubleArrayList;

// Lectura de millones de métricas sin instanciar objetos Double ni Long
JettraDoubleArrayList prices = client.getDatabase("analytics")
    .getColumnarEngine("market_data")
    .selectDoubleColumn("closing_price");

double sum = 0.0;
for (int i = 0; i < prices.size(); i++) {
    sum += prices.get(i); // Acceso directo por índice primitivo, cero unboxing
}
```

---

## 4. Consultas con JettraSQL y JettraQueryLanguage (LQL)

### 4.1 Ejecución Fluida de JettraSQL con `JettraSqlCommand` y `JettraResultSet`
El cliente ofrece una API fluida que permite ejecutar sentencias SQL de forma síncrona o reactiva sobre Virtual Threads nativos de Java 25:

```java
String sql = """
    SELECT department, COUNT(*) AS total_employees, AVG(salary) AS avg_salary
    FROM employees
    WHERE active = true
    GROUP BY department
    HAVING avg_salary > 65000.00
    ORDER BY avg_salary DESC
    """;

// 1. Ejecución sincrónica con navegación por cursor
JettraResultSet rs = client.sql(sql)
    .onDatabase("corporate_db") // Opcional (por defecto usa la base de datos predeterminada)
    .execute();

while (rs.next()) {
    System.out.printf("Dept: %s | Total: %d | Avg: %.2f%n",
        rs.getString("department"), rs.getLong("total_employees"), rs.getDouble("avg_salary"));
}

// Métodos disponibles en JettraResultSet:
// - rs.next(), rs.previous(), rs.first(), rs.last(), rs.reset()
// - rs.getString(col), rs.getLong(col), rs.getDouble(col), rs.getInt(col), rs.getBoolean(col), rs.getObject(col)
// - rs.getCurrentRowAsMap(), rs.asMaps(), rs.size(), rs.summary()

// 2. Ejecución asíncrona no bloqueante sobre Java 25 Virtual Threads
CompletableFuture<JettraResultSet> futureRs = client.sql(sql).executeAsync();
futureRs.thenAccept(results -> {
    System.out.printf("Consulta asíncrona completada: %d filas retornadas.%n", results.size());
});
```

### 4.2 Fluent LQL con Índices Secundarios y Java 25 Records
Para consultas orientadas a entidades fuertemente tipadas y Java Records, `JettraFluentQuery` proporciona un constructor declarativo:

```java
public record Order(long customerId, String product, double amount, boolean active) {}

// Consulta tipada sincrónica
JettraResults<Order> orders = client.from("orders", Order.class)
    .useIndex("idx_customer_sparse") // Fuerza el uso del índice secundario
    .filter(o -> o.customerId() == 5421L && o.amount() > 100.0)
    .limit(50)
    .skip(0)
    .fetchMode(JettraRef.FetchMode.LAZY)
    .execute();

for (Order order : orders) {
    System.out.printf("Orden: %s | Monto: $%.2f%n", order.product(), order.amount());
}

// Consulta tipada asíncrona sobre Virtual Threads
CompletableFuture<JettraResults<Order>> futureOrders = client.from("orders", Order.class)
    .filter(o -> o.active())
    .executeAsync();
```

---

## 5. APIs Programáticas de Backup y Restore

El driver expone métodos de primer nivel para automatizar copias de seguridad y recuperaciones desde código Java:

```java
package io.jettra.driver.example;

import io.jettra.driver.JettraClient;
import io.jettra.driver.admin.BackupOptions;
import io.jettra.driver.admin.BackupResult;
import io.jettra.driver.admin.RestoreResult;

public class BackupRestoreExample {
    public static void main(String[] args) {
        try (JettraClient client = JettraClient.connect("localhost", 9091, "admin", "admin-jettra")) {
            
            // 1. Disparar Backup en Caliente (Hot Backup)
            BackupOptions options = BackupOptions.builder()
                .targetDirectory("/backup/daily_snapshots")
                .compress(true)
                .includeSecondaryIndexes(true)
                .build();

            BackupResult backupRes = client.admin().backupDatabase("corporate_db", options);
            System.out.printf("Backup completado en %d ms. Archivo: %s%n", 
                backupRes.durationMs(), backupRes.snapshotPath());

            // 2. Disparar Restauración de Base de Datos
            RestoreResult restoreRes = client.admin().restoreDatabase(
                "corporate_db", 
                backupRes.snapshotPath()
            );
            
            if (restoreRes.isSuccess()) {
                System.out.println("Base de datos restaurada y sincronizada en el clúster.");
            }
        }
    }
}
```

---

## 6. Ejemplos Completos por Motor Soportado

`JettraStore` es un motor de base de datos multimodelo nativo que ejecuta simultáneamente 8 motores especializados en memoria y disco, coordinados por consenso y protegidos por el Centinela `JettraPolice`. A través de `JettraClient`, las aplicaciones Java 25 pueden interactuar directamente con cada motor mediante APIs fluidas, tipadas y optimizadas para evitar la presión sobre el Garbage Collector.

### 6.1 Motor de Documentos (`DocumentEngine`)

El motor de documentos almacena estructuras semiestructuradas JSON basadas internamente en `UnifiedMap`, eliminando la sobrecarga de nodos internos de `HashMap`. Es ideal para catálogos de productos, perfiles de usuario, facturación y configuraciones dinámicas.

#### Operaciones Soportadas:
* **Inserción individual y en lote:** `insert(id, doc)` e `insertBatch(batchMap)`.
* **Búsqueda por clave primaria:** `findById(id)`.
* **Actualización atómica en memoria:** `update(id, doc)`.
* **Streaming protegido anti-OOM:** `streamAll()`, `streamAll(limit)` y `forEachBatch(batchSize, consumer)`.
* **Eliminación y conteo:** `delete(id)`, `count()` y `clear()`.

#### Ejemplo de Código:
```java
package io.jettra.driver.example;

import io.jettra.driver.JettraClient;
import io.jettra.store.core.JettraDatabase;
import io.jettra.store.core.StreamResponse;
import io.jettra.store.engine.models.DocumentEngine;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class DocumentEngineDemo {
    public static void main(String[] args) {
        try (JettraClient client = JettraClient.connect("127.0.0.1", 9091, "admin", "admin-jettra")) {
            JettraDatabase db = client.getDatabase("store");
            DocumentEngine catalog = db.getDocumentEngine("catalog");

            // 1. Inserción individual
            Map<String, Object> serverDoc = Map.of(
                "name", "UltraServer 25 Enterprise",
                "category", "Compute",
                "cores", 64,
                "ramGb", 256,
                "price", 8499.50,
                "active", true
            );
            catalog.insert("item_9", serverDoc);

            // 2. Inserción masiva por lotes (Batch Insert)
            Map<String, Map<String, Object>> batch = new HashMap<>();
            batch.put("item_10", Map.of("name", "Blade Server B20", "cores", 32, "price", 4200.0));
            batch.put("item_11", Map.of("name", "Storage Array SAN 40TB", "type", "NVMe", "price", 11500.0));
            catalog.insertBatch(batch);

            // 3. Búsqueda por ID (_id)
            Map<String, Object> found = catalog.findById("item_9");
            if (found != null) {
                System.out.printf("Producto: %s | Núcleos: %s | Precio: $%.2f%n",
                    found.get("name"), found.get("cores"), found.get("price"));
            }

            // 4. Actualización en memoria (con persistencia SSTable / Off-Heap)
            catalog.update("item_9", Map.of(
                "price", 7999.00,
                "stock", 8,
                "discountApplied", true
            ));

            // 5. Iteración segura por lotes (Zero GC Heap Spike)
            catalog.forEachBatch(50, chunk -> {
                System.out.printf("Procesando lote seguro de %d documentos...%n", chunk.size());
                for (Map<String, Object> doc : chunk) {
                    // Procesamiento O(1) de memoria
                }
            });

            // 6. Streaming reactivo con metadatos de Sentinel Anti-OOM
            try (StreamResponse<Map<String, Object>> stream = catalog.streamAll()) {
                stream.forEachChunk(chunk -> {
                    System.out.printf("Chunk recibido: %d registros.%n", chunk.size());
                });
            }

            // 7. Eliminación
            boolean deleted = catalog.delete("item_11");
            System.out.printf("Total documentos restantes en catálogo: %d%n", catalog.count());
        }
    }
}
```

---

### 6.2 Motor Vectorial (`VectorEngine` & Búsqueda Semántica ANN)

El motor vectorial gestiona representaciones numéricas densas (`float[]`) comúnmente generadas por modelos de Inteligencia Artificial (LLMs, CLIP, BERT). Permite búsqueda por similitud de cosenos, distancia euclidiana y álgebra vectorial de ultra-alta velocidad.

#### Operaciones Soportadas:
* **Indexación con dimensiones estrictas:** `index(id, embedding)` e `indexBatch(batch)`.
* **Búsqueda por Similitud Coseno (k-NN / ANN):** `searchCosine(queryVector, limit)`.
* **Búsqueda por Distancia Euclidiana:** `searchEuclidean(queryVector, limit)`.
* **Métricas directas inter-vectores:** `cosineSimilarity(id1, id2)`, `euclideanDistance(id1, id2)`, `dotProduct(id1, id2)`, `norm(id)`.
* **Cálculo del Centroide del espacio:** `centroid()`.

#### Ejemplo de Código:
```java
package io.jettra.driver.example;

import io.jettra.driver.JettraClient;
import io.jettra.store.core.JettraDatabase;
import io.jettra.store.engine.models.VectorEngine;
import io.jettra.store.engine.models.VectorEngine.VectorMatch;

import java.util.List;
import java.util.Map;

public class VectorEngineDemo {
    public static void main(String[] args) {
        try (JettraClient client = JettraClient.connect("127.0.0.1", 9091, "admin", "admin-jettra")) {
            JettraDatabase db = client.getDatabase("store");
            
            // Inicializar motor para embeddings de 4 dimensiones
            VectorEngine aiEngine = db.getVectorEngine("products_ai", 4);

            // 1. Indexar embeddings individuales
            aiEngine.index("server_xeon", new float[]{0.91f, 0.12f, -0.38f, 0.44f});
            aiEngine.index("server_epyc", new float[]{0.89f, 0.15f, -0.40f, 0.42f});
            aiEngine.index("gpu_accelerator", new float[]{-0.20f, 0.88f, 0.45f, -0.10f});

            // 2. Indexación en lote (Batch Indexing)
            Map<String, float[]> batchVectors = Map.of(
                "switch_cisco", new float[]{0.15f, -0.65f, 0.72f, 0.18f},
                "san_storage", new float[]{0.35f, -0.25f, 0.80f, 0.30f}
            );
            aiEngine.indexBatch(batchVectors);

            // 3. Búsqueda semántica por Similitud de Coseno (Top-2 más cercanos)
            float[] queryVector = new float[]{0.90f, 0.13f, -0.39f, 0.43f};
            List<VectorMatch> cosineResults = aiEngine.searchCosine(queryVector, 2);

            System.out.println("--- Resultados de Búsqueda Semántica (Coseno) ---");
            for (VectorMatch match : cosineResults) {
                System.out.printf("Item: %-18s | Score de Similitud: %.4f%n", match.id(), match.score());
            }

            // 4. Búsqueda por Distancia Euclidiana (menor valor = mayor proximidad)
            List<VectorMatch> euclideanResults = aiEngine.searchEuclidean(queryVector, 2);
            System.out.println("\n--- Resultados por Distancia Euclidiana ---");
            euclideanResults.forEach(m -> 
                System.out.printf("Item: %-18s | Distancia: %.4f%n", m.id(), m.score()));

            // 5. Comparación directa entre dos vectores indexados
            float similarity = aiEngine.cosineSimilarity("server_xeon", "server_epyc");
            float distance = aiEngine.euclideanDistance("server_xeon", "gpu_accelerator");
            float dot = aiEngine.dotProduct("server_xeon", "server_epyc");
            float norm = aiEngine.norm("server_xeon");

            System.out.printf("%nSimilitud (Xeon vs Epyc): %.4f%n", similarity);
            System.out.printf("Distancia (Xeon vs GPU): %.4f%n", distance);
            System.out.printf("Producto Punto: %.4f | Norma Xeon: %.4f%n", dot, norm);

            // 6. Centroide del espacio vectorial
            float[] center = aiEngine.centroid();
            System.out.printf("Centroide computado con %d dimensiones. Total vectores: %d%n", 
                center.length, aiEngine.size());
        }
    }
}
```

---

### 6.3 Motor de Grafos (`GraphEngine`)

El motor de grafos modela redes complejas, relaciones de negocio, dependencias de infraestructura y grafos de conocimiento mediante un modelo de lista de adyacencia concurrente de alto rendimiento (*Property Graph*).

#### Operaciones Soportadas:
* **Creación de vértices (nodos):** `addVertex(vertexId)`.
* **Creación de aristas dirigidas con propiedades:** `addEdge(from, to, label, properties)`.
* **Carga masiva de aristas:** `addEdgesBatch(batchMap)`.
* **Inspección de adyacencia saliente:** `getOutboundEdges(vertexId)`.
* **Navegación de relaciones:** Inspección de `targetVertex()`, `label()` y `properties()`.
* **Topología global y limpieza:** `getVertices()`, `getAllEdges()`, `size()`, `clear()`.

#### Ejemplo de Código:
```java
package io.jettra.driver.example;

import io.jettra.driver.JettraClient;
import io.jettra.store.core.JettraDatabase;
import io.jettra.store.engine.models.GraphEngine;
import io.jettra.store.engine.models.GraphEngine.Edge;

import java.util.List;
import java.util.Map;

public class GraphEngineDemo {
    public static void main(String[] args) {
        try (JettraClient client = JettraClient.connect("127.0.0.1", 9091, "admin", "admin-jettra")) {
            JettraDatabase db = client.getDatabase("store");
            GraphEngine topology = db.getGraphEngine("microservices_mesh");

            // 1. Declarar vértices de la arquitectura
            topology.addVertex("gateway_api");
            topology.addVertex("service_auth");
            topology.addVertex("service_orders");
            topology.addVertex("service_inventory");
            topology.addVertex("db_postgres_cluster");

            // 2. Establecer relaciones dirigidas con metadatos y pesos
            topology.addEdge("gateway_api", "service_auth", "ROUTES_TO", 
                Map.of("protocol", "gRPC", "timeoutMs", 150, "authRequired", false));

            topology.addEdge("gateway_api", "service_orders", "ROUTES_TO", 
                Map.of("protocol", "gRPC", "timeoutMs", 300, "rateLimit", 1000));

            topology.addEdge("service_orders", "service_inventory", "VERIFIES_STOCK", 
                Map.of("retryCount", 3, "circuitBreaker", true));

            topology.addEdge("service_orders", "db_postgres_cluster", "PERSISTS_IN", 
                Map.of("isolationLevel", "SERIALIZABLE", "readWrite", true));

            // 3. Inspeccionar llamadas salientes desde el API Gateway
            System.out.println("--- Conexiones salientes desde 'gateway_api' ---");
            List<Edge> routes = topology.getOutboundEdges("gateway_api");
            for (Edge edge : routes) {
                System.out.printf("  ↳ [%s] -> %s (Protocolo: %s, Timeout: %sms)%n",
                    edge.label(),
                    edge.targetVertex(),
                    edge.properties().get("protocol"),
                    edge.properties().get("timeoutMs"));
            }

            // 4. Navegación en profundidad: Cadena de dependencias de 'service_orders'
            System.out.println("\n--- Dependencias aguas abajo de 'service_orders' ---");
            List<Edge> orderDependencies = topology.getOutboundEdges("service_orders");
            for (Edge dep : orderDependencies) {
                System.out.printf("  ↳ Relación '%s' con nodo '%s' | Config: %s%n",
                    dep.label(), dep.targetVertex(), dep.properties());
            }

            // 5. Métricas del grafo
            System.out.printf("%nTotal de nodos en la topología: %d%n", topology.size());
            System.out.printf("Nodos registrados: %s%n", topology.getVertices());
        }
    }
}
```

---

### 6.4 Motor de Series Temporales (`TimeSeriesEngine`)

El motor de series temporales organiza métricas cronológicas de forma ordenada en memoria utilizando estructuras `ConcurrentSkipListMap`. Está diseñado para telemetría de servidores, métricas de red, sensores de Internet de las Cosas (IoT) y cotizaciones financieras.

#### Operaciones Soportadas:
* **Registro de métricas por timestamp:** `record(timestamp, value)`.
* **Inserción masiva en lote:** `recordBatch(batchMap)`.
* **Consultas por ventana temporal (Range Query):** `range(fromEpoch, toEpoch)`.
* **Cálculo de promedios instantáneos en ventana:** `average(fromEpoch, toEpoch)`.
* **Inspección completa:** `getAll()`, `size()`, `getMetricName()`.

#### Ejemplo de Código:
```java
package io.jettra.driver.example;

import io.jettra.driver.JettraClient;
import io.jettra.store.core.JettraDatabase;
import io.jettra.store.engine.models.TimeSeriesEngine;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.NavigableMap;

public class TimeSeriesEngineDemo {
    public static void main(String[] args) {
        try (JettraClient client = JettraClient.connect("127.0.0.1", 9091, "admin", "admin-jettra")) {
            JettraDatabase db = client.getDatabase("store");
            TimeSeriesEngine cpuTelemetry = db.getTimeSeriesEngine("cpu_load_percent");

            long now = System.currentTimeMillis();

            // 1. Inserción individual de lecturas cronológicas
            cpuTelemetry.record(now - 180_000, 34.2); // Hace 3 minutos
            cpuTelemetry.record(now - 120_000, 48.7); // Hace 2 minutos
            cpuTelemetry.record(now - 60_000,  76.5); // Hace 1 minuto
            cpuTelemetry.record(now,           92.1); // Actual

            // 2. Registro masivo de puntos por lote (Batch Telemetry)
            Map<Long, Double> minuteTelemetry = new LinkedHashMap<>();
            for (int sec = 1; sec <= 30; sec++) {
                long timestamp = now + (sec * 1000L);
                double simulatedLoad = 50.0 + (Math.sin(sec / 5.0) * 20.0);
                minuteTelemetry.put(timestamp, simulatedLoad);
            }
            cpuTelemetry.recordBatch(minuteTelemetry);

            // 3. Consulta de rango temporal (últimos 3 minutos)
            long windowStart = now - 180_000;
            long windowEnd = now;
            NavigableMap<Long, Double> historical = cpuTelemetry.range(windowStart, windowEnd);

            System.out.printf("--- Muestras en ventana [%d - %d] ---%n", windowStart, windowEnd);
            historical.forEach((t, val) -> {
                System.out.printf("  Timestamp: %tT | Carga CPU: %.2f%%%n", t, val);
            });

            // 4. Agregación automática: Promedio en ventana temporal
            double avgLoad = cpuTelemetry.average(windowStart, windowEnd);
            System.out.printf("%nCarga promedio en los últimos 3 minutos: %.2f%%%n", avgLoad);

            // 5. Análisis estadístico descriptivo utilizando JettraClient
            var summary = client.statsSummary(historical.values().stream().toList());
            System.out.printf("Estadísticas -> Media: %.2f%% | Desv. Estándar: %.2f | Mín: %.2f%% | Máx: %.2f%%%n",
                summary.mean(), summary.stddev(), summary.min(), summary.max());
        }
    }
}
```

---

### 6.5 Motor Clave-Valor (`KeyValueEngine`)

El motor Key-Value ofrece almacenamiento atómico de arreglos de bytes (`byte[]`) indexados por claves alfanuméricas dentro de espacios de nombres (*namespaces*). Es ideal para cachés de alta velocidad, estados de sesión HTTP, tokens de autenticación y buffers binarios.

#### Operaciones Soportadas:
* **Escritura atómica:** `put(key, bytes)` y `putBatch(batchMap)`.
* **Lectura binaria:** `get(key)`.
* **Comprobación de existencia:** `containsKey(key)`.
* **Eliminación y vaciado:** `remove(key)` y `clear()`.
* **Listado global:** `getAll()`, `size()`.

#### Ejemplo de Código:
```java
package io.jettra.driver.example;

import io.jettra.driver.JettraClient;
import io.jettra.store.core.JettraDatabase;
import io.jettra.store.engine.models.KeyValueEngine;

import java.nio.charset.StandardCharsets;
import java.util.Map;

public class KeyValueEngineDemo {
    public static void main(String[] args) {
        try (JettraClient client = JettraClient.connect("127.0.0.1", 9091, "admin", "admin-jettra")) {
            JettraDatabase db = client.getDatabase("store");
            KeyValueEngine sessionStore = db.getKeyValueEngine("user_sessions");

            // 1. Escritura de claves con datos serializados en UTF-8
            String token = "jwt_bearer_9824_xyz";
            String sessionPayload = "{\"userId\":\"usr_991\",\"role\":\"ADMIN\",\"tenantId\":\"enterprise_pa\"}";
            sessionStore.put(token, sessionPayload.getBytes(StandardCharsets.UTF_8));

            // Guardar flag binario
            sessionStore.put("system:read_only_mode", new byte[]{0});

            // 2. Inserción de lote (Batch Put)
            Map<String, byte[]> batch = Map.of(
                "rate:ip_192_168_1_10", "15".getBytes(StandardCharsets.UTF_8),
                "rate:ip_192_168_1_25", "4".getBytes(StandardCharsets.UTF_8)
            );
            sessionStore.putBatch(batch);

            // 3. Verificación de existencia rápida O(1)
            if (sessionStore.containsKey(token)) {
                System.out.println("Token de sesión activo y verificado en memoria.");
            }

            // 4. Lectura de clave
            byte[] rawData = sessionStore.get(token);
            if (rawData != null) {
                String payload = new String(rawData, StandardCharsets.UTF_8);
                System.out.println("Payload recuperado: " + payload);
            }

            // 5. Eliminación de sesión (Logout)
            boolean revoked = sessionStore.remove(token);
            System.out.printf("Sesión revocada: %s. Total claves activas: %d%n", 
                revoked, sessionStore.size());
        }
    }
}
```

---

### 6.6 Motor Geoespacial (`GeospatialEngine`)

El motor geoespacial permite registrar coordenadas de latitud y longitud y realizar búsquedas de proximidad por radio utilizando la fórmula trigonométrica de Haversine de alta precisión.

#### Operaciones Soportadas:
* **Registro de puntos espaciales:** `insertPoint(id, latitude, longitude)`.
* **Inserción masiva:** `insertBatch(batchMap)` mediante objetos `GeoPoint`.
* **Búsqueda en radio geográfico:** `findWithinRadius(centerLat, centerLon, radiusKm)` retornando `GeoDistanceResult(id, distanceKm)` ordenado por distancia.
* **Inspección de capa espacial:** `getAllPoints()`, `size()`, `getLayerName()`.

#### Ejemplo de Código:
```java
package io.jettra.driver.example;

import io.jettra.driver.JettraClient;
import io.jettra.store.core.JettraDatabase;
import io.jettra.store.engine.models.GeospatialEngine;
import io.jettra.store.engine.models.GeospatialEngine.GeoDistanceResult;
import io.jettra.store.engine.models.GeospatialEngine.GeoPoint;

import java.util.List;
import java.util.Map;

public class GeospatialEngineDemo {
    public static void main(String[] args) {
        try (JettraClient client = JettraClient.connect("127.0.0.1", 9091, "admin", "admin-jettra")) {
            JettraDatabase db = client.getDatabase("store");
            GeospatialEngine logistics = db.getGeospatialEngine("distribution_centers");

            // 1. Registro individual de almacenes (Latitud, Longitud)
            logistics.insertPoint("hub_panama_pacifico", 8.9180, -79.5980);
            logistics.insertPoint("hub_colon_free_zone", 9.3598, -79.9014);
            logistics.insertPoint("hub_tocumen_cargo",    9.0682, -79.3789);
            logistics.insertPoint("hub_david_chiriqui",   8.4274, -82.4310);
            logistics.insertPoint("hub_santiago_veraguas",8.1000, -80.9700);

            // 2. Registro masivo de puntos con GeoPoint
            Map<String, GeoPoint> regionalHubs = Map.of(
                "hub_san_jose_cr", new GeoPoint("hub_san_jose_cr", 9.9281, -84.0907),
                "hub_medellin_co", new GeoPoint("hub_medellin_co", 6.2442, -75.5812)
            );
            logistics.insertBatch(regionalHubs);

            // 3. Consulta de proximidad: Encontrar almacenes en un radio de 80 Km desde el centro de la ciudad
            double clientLat = 8.9824; // Ciudad de Panamá
            double clientLon = -79.5199;
            double radiusKm = 80.0;

            List<GeoDistanceResult> nearbyHubs = logistics.findWithinRadius(clientLat, clientLon, radiusKm);

            System.out.printf("--- Centros de Distribución a menos de %.1f Km ---%n", radiusKm);
            for (GeoDistanceResult result : nearbyHubs) {
                System.out.printf("  Almacén: %-22s | Distancia: %.2f Km%n", 
                    result.id(), result.distanceKm());
            }

            System.out.printf("%nTotal de puntos indexados en capa '%s': %d%n",
                logistics.getLayerName(), logistics.size());
        }
    }
}
```

---

### 6.7 Motor Pure Object / Java 25 Records (`RecordsEngine`)

El motor de records permite persistir y consultar entidades de dominio Java inmutables (`record`) sin necesidad de anotaciones complejas ni frameworks ORM pesados. Ofrece máxima seguridad de tipos en tiempo de compilación y compatibilidad con serialización compacta.

#### Operaciones Soportadas:
* **Persistencia tipada:** `persist(id, instance)` e `insertBatch(batchMap)`.
* **Recuperación tipada directa:** `find(id)`.
* **Listado completo y conteo:** `listAll()`, `getAll()`, `count()`.
* **Eliminación:** `remove(id)`.

#### Ejemplo de Código:
```java
package io.jettra.driver.example;

import io.jettra.driver.JettraClient;
import io.jettra.store.core.JettraDatabase;
import io.jettra.store.engine.models.RecordsEngine;

import java.util.List;
import java.util.Map;

public class RecordsEngineDemo {

    // Definición de dominio con Java Records inmutables
    public record HardwareTelemetry(
        String deviceSerial,
        String firmwareVersion,
        double batteryPercent,
        double temperatureCelsius,
        boolean isOnline,
        long timestamp
    ) implements java.lang.Record {}

    public static void main(String[] args) {
        try (JettraClient client = JettraClient.connect("127.0.0.1", 9091, "admin", "admin-jettra")) {
            JettraDatabase db = client.getDatabase("store");

            // 1. Obtener motor fuertemente tipado para HardwareTelemetry
            RecordsEngine<HardwareTelemetry> engine = db.getRecordsEngine("iot_telemetry", HardwareTelemetry.class);

            // 2. Persistir registro individual
            HardwareTelemetry node1 = new HardwareTelemetry(
                "DEV-IOT-9901", "v2.5.1", 98.4, 42.1, true, System.currentTimeMillis()
            );
            engine.persist("DEV-IOT-9901", node1);

            // 3. Persistir en lote (Batch Persist)
            Map<String, HardwareTelemetry> batch = Map.of(
                "DEV-IOT-9902", new HardwareTelemetry("DEV-IOT-9902", "v2.5.1", 64.0, 48.3, true, System.currentTimeMillis()),
                "DEV-IOT-9903", new HardwareTelemetry("DEV-IOT-9903", "v2.4.9", 12.5, 62.8, false, System.currentTimeMillis())
            );
            engine.persistBatch(batch);

            // 4. Búsqueda directa por ID tipado
            HardwareTelemetry retrieved = engine.find("DEV-IOT-9901");
            if (retrieved != null) {
                System.out.printf("Dispositivo: %s | Firmware: %s | Batería: %.1f%% | Temp: %.1f°C | Estado: %s%n",
                    retrieved.deviceSerial(),
                    retrieved.firmwareVersion(),
                    retrieved.batteryPercent(),
                    retrieved.temperatureCelsius(),
                    retrieved.isOnline() ? "ONLINE" : "OFFLINE");
            }

            // 5. Listado y filtrado funcional
            List<HardwareTelemetry> allDevices = engine.listAll();
            System.out.printf("%nTotal dispositivos registrados: %d%n", engine.count());

            long offlineCount = allDevices.stream().filter(d -> !d.isOnline()).count();
            System.out.printf("Dispositivos fuera de línea: %d%n", offlineCount);

            // 6. Eliminación de dispositivo retirado
            engine.remove("DEV-IOT-9903");
        }
    }
}
```

---

### 6.8 Motor Columnar (`ColumnarEngine`)

El motor columnar almacena los datos contiguamente por columna numérica y de texto en lugar de por filas. Es la opción predilecta para procesamiento analítico en línea (OLAP), cálculos agregados masivos (`SUM`, `AVG`), tableros de control financiero y Data Warehousing embebido.

#### Operaciones Soportadas:
* **Inserción por fila heterogénea:** `appendRow(Map<String, Object>)`.
* **Inserción masiva contigua:** `appendBatch(numericCols, textCols, count)`.
* **Lectura de vectores de columna:** `getNumericColumn(name)` y `getTextColumns()`.
* **Suma analítica O(N) sin intermediarios:** `sumColumn(name)`.
* **Conteo y estructura:** `getRowCount()`, `size()`, `getNumericColumns()`.

#### Ejemplo de Código:
```java
package io.jettra.driver.example;

import io.jettra.driver.JettraClient;
import io.jettra.store.core.JettraDatabase;
import io.jettra.store.engine.models.ColumnarEngine;

import java.util.List;
import java.util.Map;

public class ColumnarEngineDemo {
    public static void main(String[] args) {
        try (JettraClient client = JettraClient.connect("127.0.0.1", 9091, "admin", "admin-jettra")) {
            JettraDatabase db = client.getDatabase("store");
            ColumnarEngine olap = db.getColumnarEngine("financial_olap");

            // 1. Inserción individual de filas (los valores numéricos se canalizan a arrays continuos)
            olap.appendRow(Map.of(
                "region", "LATAM",
                "quarter", "Q1",
                "revenue", 185000.00,
                "cost", 74000.00,
                "tax", 18500.00
            ));

            olap.appendRow(Map.of(
                "region", "NORTH_AMERICA",
                "quarter", "Q1",
                "revenue", 340000.00,
                "cost", 132000.00,
                "tax", 34000.00
            ));

            // 2. Inserción masiva por bloques de columnas (High Throughput Batch Append)
            Map<String, List<Double>> numBatch = Map.of(
                "revenue", List.of(295000.0, 160000.0, 410000.0),
                "cost",    List.of(110000.0, 68000.0,  155000.0),
                "tax",     List.of(29500.0,  16000.0,  41000.0)
            );
            Map<String, List<String>> txtBatch = Map.of(
                "region",  List.of("EMEA", "APAC", "GLOBAL_CORP"),
                "quarter", List.of("Q1", "Q1", "Q1")
            );
            olap.appendBatch(numBatch, txtBatch, 3);

            // 3. Agregaciones aceleradas en memoria sobre columnas continuas
            double totalRevenue = olap.sumColumn("revenue");
            double totalCost = olap.sumColumn("cost");
            double totalTax = olap.sumColumn("tax");
            double grossMargin = totalRevenue - totalCost - totalTax;

            System.out.println("--- Resumen Financiero Trimestral (OLAP) ---");
            System.out.printf("Total Filas Analizadas: %d%n", olap.getRowCount());
            System.out.printf("Ingresos Brutos:        $%,12.2f%n", totalRevenue);
            System.out.printf("Costos Operativos:      $%,12.2f%n", totalCost);
            System.out.printf("Impuestos Totales:      $%,12.2f%n", totalTax);
            System.out.printf("Margen Neto Operativo:  $%,12.2f%n", grossMargin);

            // 4. Extracción de vector numérico para cálculo de promedio
            List<Double> revenues = olap.getNumericColumn("revenue");
            double avgRevenue = revenues.stream().mapToDouble(Double::doubleValue).average().orElse(0.0);
            System.out.printf("Ingreso Promedio por Región: $%,12.2f%n", avgRevenue);
        }
    }
}
```

---

### 6.9 Flujo Multimodelo Integrado (Cross-Engine Interoperability)

La ventaja distintiva de `JettraStore` radica en coordinar operaciones simultáneas entre múltiples motores sobre la misma base de datos sin necesidad de microservicios intermediarios ni brokers externos:

```java
package io.jettra.driver.example;

import io.jettra.driver.JettraClient;
import io.jettra.store.core.JettraDatabase;
import java.util.Map;

public class CrossEngineWorkflowDemo {
    public static void main(String[] args) {
        try (JettraClient client = JettraClient.connect("127.0.0.1", 9091, "admin", "admin-jettra")) {
            JettraDatabase db = client.getDatabase("unified_enterprise");

            String sku = "SERVER-AI-X9";

            // 1. Motor de Documentos: Guardar ficha técnica y precio
            db.getDocumentEngine("products").insert(sku, Map.of(
                "name", "AI Supermicro Tensor Core Server",
                "price", 18900.00,
                "category", "AI Hardware"
            ));

            // 2. Motor Vectorial: Indexar embeddings del producto para recomendador semántico
            db.getVectorEngine("products_embeddings", 4)
                .index(sku, new float[]{0.94f, -0.12f, 0.44f, 0.78f});

            // 3. Motor Geoespacial: Asociar la ubicación del almacén físico con stock
            db.getGeospatialEngine("inventory_locations")
                .insertPoint(sku + "_loc", 8.9824, -79.5199);

            // 4. Motor de Grafos: Relacionar con categorías y proveedores
            db.getGraphEngine("knowledge_graph")
                .addEdge(sku, "vendor_nvidia", "SUPPLIED_BY", Map.of("leadTimeDays", 14));

            // 5. Motor de Series Temporales: Registrar la primera métrica de demanda
            db.getTimeSeriesEngine("product_views")
                .record(System.currentTimeMillis(), 1.0);

            System.out.println("✅ Entidad multimodal registrada exitosamente a través de 5 motores!");
        }
    }
}
```

---

## 7. Paginación Segura y Streaming Lazy (`sqlPaged` y `LazyPagedCursor`)

Para prevenir de forma absoluta el desbordamiento de memoria (`OutOfMemoryError: Java heap space`) ante consultas sobre buckets con cientos de miles o millones de registros, `JettraStoreDriver` incorpora soporte nativo para **paginación acotada** y **cursores perezosos distribuidos**:

### 7.1 Consultas Paginadas con `sqlPaged`
El método `sqlPaged` reescribe y acota dinámicamente cualquier consulta SQL, aplicando `LIMIT` y `OFFSET` calculados para procesar la página solicitada:

```java
// Recuperar la página 2 con 50 registros por lote
JettraSQLProcessor.QueryResult page2 = client.sqlPaged(
    "example_factura_db", 
    "SELECT * FROM clientes", 
    2,  // page (1-based)
    50  // pageSize
);

System.out.printf("Filas recuperadas en página: %d. Resumen: %s%n", 
    page2.rows().size(), page2.message());
```

### 7.2 Procesamiento en Lotes con `LazyPagedCursor`
Cuando una aplicación por lotes (*batch*) o un microservicio de exportación necesita recorrer un bucket masivo (como 200,000 clientes o 1,000,000 facturas) sin acumular los datos en memoria:

```java
var cursor = client.cursor("example_factura_db", "clientes", 100);

int totalProcesados = 0;
while (cursor.hasNextPage()) {
    List<Map<String, Object>> pagina = cursor.fetchNextPage();
    if (pagina.isEmpty()) break;
    
    for (Map<String, Object> doc : pagina) {
        // Procesar documento de forma streaming O(1) de memoria
        totalProcesados++;
    }
    // Al salir del bucle, la página anterior queda disponible para el Garbage Collector (ZGC)
}
System.out.println("Total procesado con 0% impacto en Heap: " + totalProcesados);
```

---

## 8. Integración con el Centinela Autónomo `JettraPolice` y Streaming Anti-OOM

El driver expone métodos directos para comunicarse con el subsistema de telemetría, streaming por chunks y prevención de saturación de memoria **`JettraPolice`**:

### 8.1 Sistema Desacoplado de Eventos Sentinel (`JettraPoliceEventListener`)
Para mantener el código de negocio del cliente completamente limpio y desacoplado, cualquier aplicación cliente (como `JettraShell` o interfaces gráficas como `JettraStoreFX`) puede registrar un listener de eventos sin alterar las firmas de los métodos existentes (`findAll()`, `sql()`, `jql()`):

```java
// Registrar listener desacoplado para recibir notificaciones del Sentinel
client.addPoliceEventListener(notification -> {
    System.out.printf("🛡️ [Sentinel Activo] Operación: %s sobre %s%n", 
        notification.operation(), notification.targetBucket());
    System.out.printf("   Lote seguro forzado: %d registros | Heap: %.1f%% (%d MB libres)%n",
        notification.safeBatchSize(), notification.heapUsagePercent(), notification.availableMemoryMb());
    System.out.printf("   Diagnóstico: %s%n", notification.warningMessage());
});
```

### 8.2 Streaming por Chunks (`StreamResponse<T>`) y Consumo Transparente
Cuando el cliente invoca operaciones masivas, el driver consume el flujo continuo de bloques seguros provenientes de `JettraStore`:

```java
// Opción A: Streaming directo por chunks (vaciado y dereferenciado de memoria entre bloques)
try (StreamResponse<Map<String, Object>> stream = client.streamFindAll("example_factura_db", "clientes")) {
    if (stream.isSentinelActivated()) {
        System.out.println("Anti-OOM Sentinel activado: Lote seguro de " + stream.getSafeBatchSize());
    }
    stream.forEachChunk(chunk -> {
        System.out.printf("Procesando lote seguro de %d registros...%n", chunk.size());
        // Al terminar de procesar el lote, queda disponible de inmediato para el Garbage Collector
    });
}

// Opción B: Consumo transparente unificado (compatibilidad absoluta con findAll)
List<Map<String, Object>> allRecords = client.findAll("example_factura_db", "clientes");
System.out.printf("Recuperados %d registros de forma segura sin desbordar el Heap.%n", allRecords.size());
```

### 8.3 Evaluación Predictiva y Auditoría

```java
// 1. Evaluar si una consulta masiva agotaría el Heap antes de ejecutarla
JettraPolice.PoliceDecision decision = client.evaluateQuerySafety(
    "example_factura_db", 
    "clientes", 
    0 // 0 = sin límite explícito (SELECT * completo)
);

if (decision.interventionRequired()) {
    System.out.printf("[AVISO POLICE] %s%n", decision.rationale());
    System.out.printf("Límite forzado de seguridad: %d registros por lote.%n", 
        decision.enforcedLimit());
}

// 2. Consultar el historial de alertas preventivas registradas en el clúster
List<JettraPolice.PoliceAlert> alerts = client.getPolice().getAlerts();
for (var alert : alerts) {
    System.out.printf("[%s] %s: %s%n", alert.timestamp(), alert.code(), alert.message());
}
```

---

## 9. Integración de Almacenamiento Off-Heap con `JettraMemory` y `JettraStore-OffHeap`

`JettraStoreDriver` soporta de forma nativa los tres modos de almacenamiento del motor `JettraStore`, siendo **`OFF-HEAP`** el motor predeterminado del sistema al crear bases de datos o inicializar `JettraClientConfig`:
1. **Modo `JVM-RAM`:** Almacenamiento en Heap y Stack de la JVM optimizado con colecciones `UnifiedMap` y cabeceras compactas de 8 bytes de Project Lilliput.
2. **Modo `DISK-MEMORY` (Integración Nativa JettraMemory):** Motor directo en disco con arquitectura LSM basado en Project Panama (`MemorySegment`), eliminando el consumo de heap en grandes volúmenes.
3. **Modo `OFF-HEAP` (Integración Nativa JettraStore-OffHeap — Predeterminado):** Motor de páginas ranuradas nativas contiguas (Slotted-Page de 64 KB / 256 KB) con Project Panama (`Arena` y `MemorySegment`), deserialización selectiva cero-copia y liberación transaccional determinista RAII sin intervención del Garbage Collector.

### 9.1 Configuración Inicial del Modo de Almacenamiento con `JettraClientConfig`
Por defecto, `JettraClientConfig.builder()` asigna **`StorageMode.OFF_HEAP`**. Al construir el cliente, también puede consultarse o sobrescribirse explícitamente para todas las bases de datos:

```java
import io.jettra.driver.JettraClient;
import io.jettra.driver.config.JettraClientConfig;
import io.jettra.store.core.StorageMode;

// Configurar cliente con modo OFF-HEAP por defecto
JettraClientConfig config = JettraClientConfig.builder()
    .addClusterNode("127.0.0.1", 9091)
    .credentials("admin", "admin-jettra")
    .storageMode(StorageMode.OFF_HEAP) // Opciones: StorageMode.JVM_RAM, StorageMode.DISK_MEMORY, StorageMode.OFF_HEAP
    .enableVirtualThreads(true)
    .build();

try (JettraClient client = JettraClient.connect(config)) {
    System.out.println("Cliente conectado con modo predeterminado: " + config.getDefaultStorageMode());
}
```

### 9.2 Creación, Edición y Conmutación de Storage Mode por Base de Datos (RF-38)
El driver expone la lista de modos disponibles y permite especificar el `StorageMode` desde la creación de la base de datos o editarlo posteriormente (con persistencia en `<db>_meta.json` y sincronización en clúster):

```java
// 0. Consultar los 3 modos de almacenamiento disponibles (OFF-HEAP predeterminado)
List<StorageMode> modes = client.getAvailableStorageModes();
// [JVM_RAM, DISK_MEMORY, OFF_HEAP]

// Crear una base de datos indicando explícitamente su Storage Mode (por defecto OFF_HEAP)
client.createDatabase("facturacion_db", StorageMode.OFF_HEAP);
client.createDatabase("historico_db", StorageMode.DISK_MEMORY);
client.createDatabase("cache_db", StorageMode.JVM_RAM);

// Editar posteriormente el Storage Mode de una base de datos existente
client.updateDatabaseStorageMode("historico_db", StorageMode.OFF_HEAP);

// 1. Consultar el modo actual a nivel de cliente o base de datos específica
StorageMode currentDefaultMode = client.getStorageMode();
StorageMode currentDbMode = client.getStorageMode("facturacion_db");
System.out.println("Modo predeterminado del driver: " + currentDefaultMode.getCode());
System.out.println("Modo actual para facturacion_db: " + currentDbMode.getCode());

// 2. Conmutar a Modo OFF-HEAP (JettraStore-OffHeap Slotted-Page)
client.setStorageMode("facturacion_db", StorageMode.OFF_HEAP);
client.setStorageMode(StorageMode.OFF_HEAP); // Conmuta la base de datos predeterminada

// 3. Conmutar a Modo DISK-MEMORY (JettraMemory LSM en disco)
client.setStorageMode("historico_db", StorageMode.DISK_MEMORY);

// 4. Conmutar a Modo JVM-RAM (Memoria RAM estándar de la JVM)
client.setStorageMode("cache_db", StorageMode.JVM_RAM);

// 5. Conmutación global para todas las bases de datos abiertas
client.setGlobalStorageMode(StorageMode.OFF_HEAP);

// 6. Ejecución directa mediante comando STORAGE_MODE en JettraClient
String activeModeInfo = client.executeCommand("STORAGE_MODE");
System.out.println(activeModeInfo);

String switchResult = client.executeCommand("STORAGE_MODE OFF_HEAP");
System.out.println(switchResult);
// Opciones válidas: JVM_RAM / JVM-RAM, DISK_MEMORY / DISK-MEMORY, OFF_HEAP / OFF-HEAP
```

### 9.3 Operaciones Cero-Copia (`MemorySegment`) y Transacciones RAII en Modo Off-Heap
Al operar en `StorageMode.OFF_HEAP`, el driver interactúa directamente con los motores off-heap de `JettraStore`:

```java
import io.jettra.store.core.JettraDatabase;
import io.jettra.store.engine.models.KeyValueEngine;
import io.jettra.store.offheap.JettraTransactionContext;
import io.jettra.store.offheap.OffHeapPageBuffer;
import java.lang.foreign.MemorySegment;
import java.nio.charset.StandardCharsets;

JettraDatabase db = client.getDatabase("facturacion_db");

// A. Almacenamiento y Lectura Cero-Copia en KeyValueEngine Off-Heap
KeyValueEngine kv = db.getKeyValueEngine("sesiones");
kv.put("token:9001", "{\"role\":\"ADMIN\",\"exp\":17400000}".getBytes(StandardCharsets.UTF_8));

// Obtener vista directa MemorySegment sin crear objetos en el Heap:
MemorySegment slice = kv.getSlice("token:9001");
System.out.printf("Slice nativo en dirección 0x%x (%d bytes)%n", slice.address(), slice.byteSize());

// B. Transacciones RAII con liberación determinista instantánea
try (JettraTransactionContext tx = db.newTransactionContext(7001L)) {
    OffHeapPageBuffer page = tx.createPage(1L);
    int slot = page.insertRecord("Registro Transaccional".getBytes(StandardCharsets.UTF_8));
    MemorySegment recordSlice = page.getRecordSlice(slot);
    // Operaciones transaccionales...
} // La Arena confinada se cierra en O(1), liberando la memoria nativa sin pausas de GC
```

### 9.4 Almacenamiento y Recuperación Binaria Off-Heap con `JettraMemory`
```java
// 1. Obtener acceso al motor JettraMemoryEngine para una base de datos
JettraMemoryEngine memEngine = client.getMemoryEngine("example_factura_db");

// 2. Almacenar payload binario directamente sin serialización en Heap
byte[] binaryPayload = Files.readAllBytes(Path.of("reporte_fiscal.pdf"));
client.putBinary("example_factura_db", "factura:pdf:F-100245", binaryPayload);

// 3. Recuperar payload binario de forma instantánea
Optional<byte[]> data = client.getBinary("example_factura_db", "factura:pdf:F-100245");
if (data.isPresent()) {
    System.out.printf("Payload binario recuperado (%d bytes) sin presión en Heap.%n", data.get().length);
}

// 4. Métricas de memoria nativa y compactación en caliente
Map<String, Object> memMetrics = client.getMemoryMetrics("example_factura_db");
System.out.printf("Off-Heap en uso: %s bytes | Segmentos activos: %s%n", 
    memMetrics.get("offHeapBytesUsed"), memMetrics.get("activeSegments"));

// Ejecutar compactación fuera de banda
client.compactMemory("example_factura_db");
```


---

## 10. Directrices de Arquitectura y Buenas Prácticas

1. **Evitar Consultas Abiertas sin Límite:** Siempre use `sqlPaged` o configure un `LIMIT` razonable al consultar buckets de alta cardinalidad.
2. **Uso de Virtual Threads:** Ejecute las llamadas al driver en hilos virtuales creados con `Thread.ofVirtual().start(...)` para maximizar el throughput concurrente.
3. **Liberación de Recursos:** Siempre utilice bloques `try-with-resources` sobre `JettraClient` para garantizar la liberación de arenas nativas Off-Heap de Project Panama.
4. **Almacenamiento Híbrido Document + Off-Heap:** Use `JettraDocument` para esquemas de consulta y metadatos, y almacene adjuntos masivos (PDFs, firmas criptográficas, imágenes) a través de `client.putBinary(...)` delegando en `JettraMemory`.

---

## 11. Distribución y Replicación en Clúster (`Cluster-Distributed API`)

A partir de la versión 1.0, `JettraClient` incluye métodos nativos para orquestar la sincronización y distribución de bases de datos completas y registros a través del clúster Raft/multinodo.

### 11.1 Métodos Disponibles en `JettraClient`

```java
// 1. Distribuir una base de datos específica con todos sus registros a los nodos secundarios
boolean success = client.clusterDistributed("example_factura_db");

// 2. Distribuir todas las bases de datos registradas y sus registros a todos los nodos
Map<String, Boolean> allSuccess = client.clusterDistributedAll();

// 3. Consultar la tabla tipada de información de distribución de nodos y bases de datos
List<ClusterNodeDistributionInfo> nodes = client.getClusterDistributedInfo();

// 4. Registro y remoción dinámica de nodos en el anillo de enrutamiento (Dynamic Ring Engine)
boolean added = client.registerDynamicPeer("node-04", "192.168.1.104", 9091, "SECONDARY");
boolean removed = client.removeClusterPeer("node-04");

// 5. Replicación cluster-wide de motores multimodelo
boolean engineReplicated = client.replicateCreateEngine("facturacion_db", "telemetria", "TIMESERIES");

// 6. Diagnóstico, sincronización remota de metadatos/buckets y salud del clúster
JettraDatabase refreshedDb = client.refreshDatabaseFromCluster("example_factura_db");
boolean isHealthy = client.checkClusterHealth();
String healthJson = client.admin().getClusterHealth("192.168.1.101", 9091);
String statusJson = client.admin().getClusterStatus("192.168.1.101", 9091);
```

### 11.2 Ejemplo de Integración en Java 25

```java
package com.example;

import io.jettra.driver.JettraClient;
import io.jettra.store.cluster.ClusterNodeDistributionInfo;
import java.util.List;

public class ClusterDistributionDemo {
    public static void main(String[] args) {
        try (JettraClient client = JettraClient.connect("192.168.60.243", 9091, "admin", "admin-jettra")) {

            System.out.println("Distribuir base de datos 'example_factura_db'...");
            boolean ok = client.clusterDistributed("example_factura_db");
            System.out.println("Resultado de distribución: " + ok);

            System.out.println("\nConsultando estado de distribución en el clúster:");
            List<ClusterNodeDistributionInfo> topology = client.getClusterDistributedInfo();
            for (ClusterNodeDistributionInfo node : topology) {
                System.out.printf("- Nodo [%s] en %s:%d | Rol: %s | Estado: %s | Bases de datos: %s%n",
                        node.nodeId(),
                        node.ip(),
                        node.port(),
                        node.role(),
                        node.status(),
                        node.databases());
            }

            // Monitoreo de salud
            System.out.println("Estado de salud del clúster: " + client.checkClusterHealth());
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}
```

### 11.3 Canal de Eventos en Tiempo Real y Streaming (`cluster live`)

`JettraClient` permite a las aplicaciones consumidoras suscribirse y recibir en tiempo real todos los eventos que ocurren dentro del clúster (cambios de topología, altas/bajas de nodos, transferencias de bases de datos y replicación de registros).

#### Métodos de Eventos en Vivo:
* **`client.getClusterLiveEvents()`**: Recupera la lista completa de eventos recientes en el búfer circular del servidor.
* **`client.getRecentClusterLiveEvents(int limit)`**: Recupera los últimos `limit` eventos cronológicos.
* **`client.subscribeClusterLive(Consumer<ClusterLiveEvent> listener)`**: Registra un observador reactivo que se ejecuta asíncronamente mediante Virtual Threads ante cada nuevo evento.
* **`client.unsubscribeClusterLive(Consumer<ClusterLiveEvent> listener)`**: Desregistra el observador.

#### Ejemplo de Consumo Reactivo de Eventos:
```java
// Suscripción en tiempo real a eventos del clúster
client.subscribeClusterLive(event -> {
    System.out.printf("[%s] NODO: %s -> %s | TIPO: %s | MSG: %s%n",
        event.formattedTimestamp(),
        event.sourceNodeId(),
        event.targetNodeId(),
        event.type(),
        event.message()
    );
});
```

### 11.4 Failover Automático de Primario y Reconexión Transparente

Para evitar fallos en aplicaciones de misión crítica cuando un nodo primario cae o es detenido:
* **`client.registerAutoFailoverHandler()`**: Activa un listener interno que monitoriza eventos `LEADER_PROMOTED`.
* Cuando un nodo secundario toma el rol de líder `PRIMARY`, el driver actualiza de manera atómica su anillo de enrutamiento (*Dynamic Ring Engine*), redirigiendo todas las operaciones de escritura y consultas transaccionales hacia el nuevo primario sin requerir reiniciar la conexión ni relanzar la aplicación cliente.

---

## 12. Gestión de Índices Secundarios (`JettraIndexManager`)

`JettraStoreDriver` incluye soporte nativo y sincronizado para la administración de índices secundarios en memoria (`HASH`, `BTREE`, `SPARSE`), permitiendo acelerar consultas de búsqueda O(1), optimizar el streaming lazy y replicar la creación/eliminación de índices a nivel de clúster Raft:

### 12.1 Operaciones Soportadas:
* **Creación de Índice:** `client.createIndex(bucket, indexName, field, type, unique)`
* **Listado de Índices:** `client.listIndexes()` o `client.listIndexes(databaseName, bucket)`
* **Eliminación de Índice:** `client.dropIndex(indexName)` o `client.dropIndex(databaseName, indexName)`

### 12.2 Ejemplo en Java 25:
```java
package io.jettra.driver.example;

import io.jettra.driver.JettraClient;
import io.jettra.store.engine.index.JettraIndexManager.IndexInfo;
import java.util.List;

public class IndexManagementDemo {
    public static void main(String[] args) {
        try (JettraClient client = JettraClient.connect("127.0.0.1", 9091, "admin", "admin-jettra")) {

            // 1. Crear índice secundario Hash sobre el campo "category"
            IndexInfo index = client.createIndex(
                "products",
                "idx_product_category",
                "category",
                "HASH",
                false // no único
            );
            System.out.printf("Índice creado: %s | Bucket: %s | Campo: %s%n",
                index.name(), index.bucket(), index.field());

            // 2. Listar todos los índices secundarios activos
            List<IndexInfo> activeIndexes = client.listIndexes();
            for (IndexInfo info : activeIndexes) {
                System.out.printf(" - Índice: %s (%s) en campo '%s'%n",
                    info.name(), info.type(), info.field());
            }

            // 3. Eliminar índice secundario y propagar al clúster
            boolean dropped = client.dropIndex("idx_product_category");
            System.out.println("Índice eliminado: " + dropped);
        }
    }
}
```

---

## 13. Resumen de Referencia Rápida de Métodos de `JettraClient`

| Categoría | Método en `JettraClient` | Descripción |
| :--- | :--- | :--- |
| **Conexión & Sesión** | `connect(host, port, user, pass)` | Inicializa conexión autenticada con token JWT. |
| **SQL Fluido** | `sql(query)` | Retorna `JettraSqlCommand` para `.execute()` o `.executeAsync()`. |
| **LQL Fluido** | `from(bucket, Record.class)` | Retorna `JettraFluentQuery<T>` con filtros y tipado sobre el Bucket. |
| **Documentos** | `getDocumentEngine(bucket)` | Acceso directo a `DocumentEngine` (Bucket del engine `DOCUMENT`). |
| **Clave-Valor** | `getKeyValueEngine(bucket)` | Acceso directo a `KeyValueEngine`. |
| **Vectores** | `getVectorEngine(bucket, dims)` | Acceso directo a `VectorEngine` con similitud coseno. |
| **Grafos** | `getGraphEngine(graphName)` | Acceso directo a `GraphEngine` para nodos y aristas. |
| **Series Temporales**| `getTimeSeriesEngine(seriesName)` | Acceso directo a `TimeSeriesEngine`. |
| **Geoespacial** | `getGeospatialEngine(geoName)` | Acceso directo a `GeospatialEngine` y radio en km. |
| **Columnar** | `getColumnarEngine(colName)` | Acceso directo a `ColumnarEngine` OLAP. |
| **Registros Tipados**| `getRecordsEngine(entity, Class<T>)` | Acceso directo a `RecordsEngine<T>`. |
| **Referencias** | `createLazyRef(...)` / `createEagerRef(...)` | Creación de referencias cruzadas `JettraRef`. |
| **Índices** | `createIndex(...)`, `listIndexes()`, `dropIndex(...)` | Gestión de índices secundarios en memoria. |
| **Versiones (RF-18)** | `getVersionHistory(...)`, `getVersion(...)`, `restoreVersion(...)` | Consulta de instantáneas históricas inmutables y restauración de registros. |
| **Administración** | `admin().backupDatabase(db, options)` | Disparo de hot backups con `BackupOptions`. |
| **Restauración** | `admin().restoreDatabase(db, path)` | Restauración y sincronización en caliente. |
| **Clúster Dinámico** | `registerDynamicPeer(...)`, `removeClusterPeer(...)` | Gestión de topología sin reinicio. |
| **Distribución** | `clusterDistributed(db)`, `clusterDistributedAll()` | Sincronización Raft de bases de datos y registros. |
| **Salud del Clúster**| `checkClusterHealth()` | Diagnóstico de disponibilidad de nodos. |



---

## Capítulo 15: Administración Zero-Downtime de Nodos (Rol `admin`), Buckets `NONE`/`DEFINED` e Índices por Bucket

### 15.1 Control de Acceso por Rol `admin`
Las operaciones de administración de topología del clúster y de gestión de `cluster.config` en `JettraClient` están **restringidas exclusivamente a usuarios con rol `admin`** (o `super_admin`). Si un cliente configurado con otro rol intenta invocarlas, el driver lanza `SecurityException`.

```java
JettraClientConfig adminCfg = JettraClientConfig.builder()
        .addClusterNode("127.0.0.1", 50001)
        .credentials("admin", "admin-jettra")
        .role("admin")
        .build();

JettraClient client = JettraClient.connect(adminCfg);
```

### 15.2 Añadir y Remover Nodos sin Detener Nodos Activos (Zero-Downtime)
- **`addClusterNode(nodeId, ip, grpcPort, restPort, role)`**: Valida rol `admin` y unicidad de ID/puertos, actualiza atómicamente `cluster.config` y propaga la topología al `PRIMARY` y a los `SECONDARY` **sin detener ni reiniciar ningún nodo en ejecución**.
- **`removeStoppedClusterNode(nodeId)`**: **Regla estricta:** verifica conectividad TCP/REST antes de proceder. Si el nodo objetivo está en ejecución (`RUNNING`), rechaza la operación con `IllegalStateException` indicando que primero debe detenerse. Si está detenido, lo elimina de `cluster.config` y del anillo y converge el clúster sin afectar a los demás nodos activos.
- **`readPrimaryClusterConfig()` / `updatePrimaryClusterConfig(content, syncToCluster)`**: Lectura, validación de integridad, escritura atómica y propagación del archivo `cluster.config` del nodo `PRIMARY` (requiere rol `admin`).

```java
// Añadir nodo-04 en caliente (zero-downtime)
client.addClusterNode("node-04", "127.0.0.1", 50004, 60004, "SECONDARY");

// Remover un nodo (solo si está DETENIDO; lanza IllegalStateException si sigue RUNNING)
client.removeStoppedClusterNode("node-04");

// Leer y actualizar cluster.config del PRIMARY (solo rol admin)
String cfg = client.readPrimaryClusterConfig();
client.updatePrimaryClusterConfig(cfg, true);
```

### 15.3 Buckets Ilimitados (`NONE` vs `DEFINED`) y Validación
```java
// 1. Bucket con estructura NONE (esquema libre)
client.createBucket("pruebadb", "DOCUMENT", "Persona", "NONE", "[]");
client.upsertBucketRecord("pruebadb", "DOCUMENT", "Persona", null, Map.of("id", 1, "name", "aristides"));
client.upsertBucketRecord("pruebadb", "DOCUMENT", "Persona", null, Map.of("apellido", "Perez", "pais", "Panama"));

// 2. Bucket con estructura DEFINED (validación de tipos y jettra_rules)
String paisSchema = """
    [
      { "atribute_name": "name", "type_atribute": "String", "jettra_rules": "NOT_NULL", "description": "nombre" },
      { "atribute_name": "siglas", "type_atribute": "String", "jettra_rules": "NOT_NULL", "description": "siglas" }
    ]
    """;
client.createBucket("pruebadb", "JAVA_RECORD", "Pais", "DEFINED", paisSchema);

// Inserción válida
client.upsertBucketRecord("pruebadb", "JAVA_RECORD", "Pais", "pa-1", Map.of("name", "Panama", "siglas", "PA"));

// Inserción inválida (falta 'siglas' NOT_NULL -> lanza IllegalArgumentException descriptiva)
client.upsertBucketRecord("pruebadb", "JAVA_RECORD", "Pais", "pa-2", Map.of("name", "Costa Rica"));
```

### 15.4 Administración de Índices por Bucket (`Accion-4`)
```java
// Crear índice secundario sobre un bucket específico
client.createBucketIndex("pruebadb", "Pais", "idx_pais_siglas", "siglas", "BTREE", true);

// Listar índices del bucket y buscar por índice
var indices = client.listBucketIndexes("pruebadb", "Pais");
var ids = client.findIdsByBucketIndex("pruebadb", "Pais", "siglas", "PA");

// Eliminar índice
client.dropBucketIndex("pruebadb", "idx_pais_siglas");
```


---

## Capítulo 16: Integración con `JettraRules`, Java `record` y Patrón Repository (`JettraStoreExampleSE`)

El proyecto **`JettraStoreExampleSE`** demuestra el patrón recomendado para aplicaciones Java SE 25 con `JettraStoreDriver`:
- **Modelos de dominio** como `record` anotados con `@NotBlank`, `@Size`, `@Positive` (`JettraRules`).
- **Repositorios** (`PaisRepository`, `ProductoRepository`, `NotaLibreRepository`) que validan con `JettraRulesEngine.validate(entity)`, invocan `upsertBucketRecord` y aprovechan índices `AUTO_INCREMENT` y `NUMERIC` (`findIdsByNumericRange`).
- **Ciclo de vida y resiliencia** desde el driver con `stopClusterNode(nodeId)`, `startClusterNode(nodeId)` y `removeStoppedClusterNode(nodeId)`.


---

## Generación Automática de `JettraId` e Integridad de Clave Primaria en `JettraStoreDriver`

`JettraStoreDriver` integra **`io.jettra.store.core.JettraId`** (16 bytes / 32 caracteres hexadecimales en orden big-endian: **4 bytes** Timestamp Unix + **5 bytes** ID aleatorio de proceso/máquina + **4 bytes** hash FNV-1a de `database:bucket` + **3 bytes** contador atómico incremental de 24 bits).

### Generación en Cliente y Sobrescritura Personalizada
- Si el desarrollador omite el identificador (`null` o vacío), `JettraClient` genera automáticamente un `JettraId` en el cliente para la pareja `(databaseName, bucketName)` y lo retorna al invocador (manteniendo también compatibilidad con el fallback del servidor `JettraStore`).
- Si el desarrollador provee un ID personalizado, `JettraClient` lo respeta y el motor valida su unicidad dentro del bucket, rechazando duplicados con `IllegalStateException`.

```java
import io.jettra.driver.JettraClient;
import io.jettra.store.core.JettraId;
import java.util.Map;

// 1. Inserción sin ID -> JettraStoreDriver genera JettraId automáticamente y lo retorna
String generatedId = client.saveDocument("ventas_db", "Pedidos", Map.of("cliente", "ACME", "monto", 420.50));
assert JettraId.isValidHex(generatedId);

// 2. Inserción con ID personalizado (sobrescritura) -> se respeta y se valida unicidad
String customId = client.insertDocumentReturningId("ventas_db", "Pedidos", "PED-1001", Map.of("cliente", "Beta"));

// 3. Inserción estricta en bucket tipado / multimodelo
String bucketId = client.insertBucketRecord("ventas_db", "DOCUMENT", "Pedidos", null, Map.of("estado", "PAGADO"));
```

---

## Historial de Versiones y Restauración de Registros en `JettraStoreDriver` (RF-18)

`JettraStoreDriver` implementa control integral de historial de versiones con trazabilidad completa en el paquete `io.jettra.driver.version`. Cada mutación sobre un registro o documento genera automáticamente una instantánea inmutable numerada secuencialmente (`v1, v2, v3, ...`), permitiendo inspeccionar cualquier estado histórico y restaurar registros a versiones anteriores sin destruir el historial previo.

### 1. Modelo de Datos y Componentes (`io.jettra.driver.version`)

| Componente | Tipo | Descripción |
| :--- | :--- | :--- |
| **`VersionOperation`** | `enum` | Operaciones registradas en el historial: `CREATE`, `UPDATE`, `DELETE`, `RESTORE`. |
| **`RecordVersion`** | `record` | Instantánea inmutable con `versionNumber`, `versionId` (`<recordId>@v<n>`), `databaseName`, `bucketName`, `recordId`, `operation`, `timestamp` (ISO-8601 UTC), `author`, `note`, `restoredFromVersion` y `snapshot` (mapa inmutable; `copySnapshot()` retorna copia mutable). |
| **`JettraVersionManager`** | `class` | Gestor thread-safe con carga perezosa desde disco, escritura atómica (`<databaseName>_versions.json` vía archivo temporal `.tmp`) y purga por bucket o base de datos. |

### 2. Registro Automático de Versiones en Operaciones CRUD

Al utilizar los métodos de mutación en `JettraClient`, el versionado se dispara automáticamente:
* **`CREATE`**: `insertDocument(...)`, `insertDocumentReturningId(...)`, `saveDocument(...)`, `insertBucketRecord(...)` y `upsertBucketRecord(...)` (cuando el ID es nuevo).
* **`UPDATE`**: `updateDocument(db, bucket, id, updates)`, `insertDocument(...)` o `upsertBucketRecord(...)` sobre un ID existente.
* **`DELETE`**: `deleteDocument(db, bucket, id)` y `deleteBucketRecord(db, engineType, bucket, id)` capturan el snapshot previo a la eliminación antes de borrar el registro activo.
* **`RESTORE`**: `restoreVersion(db, bucket, id, targetVersionNumber)` restaura el contenido al almacenamiento activo, actualiza índices, persiste en disco, replica al clúster y crea una nueva versión `RESTORE` conservando `restoredFromVersion`.

### 3. API Pública en `JettraClient`

| Método | Retorno | Descripción |
| :--- | :--- | :--- |
| `updateDocument(db, bucket, id, updates)` | `Map<String, Object>` | Actualiza un documento existente, persiste/replica y registra versión `UPDATE` (retorna `null` si no existe). |
| `getVersionHistory(db, bucket, recordId)` | `List<RecordVersion>` | Lista todas las versiones del registro en orden ascendente (`v1, v2, ...`). |
| `getVersionHistory(bucket, recordId)` | `List<RecordVersion>` | Lista el historial usando la base de datos por defecto configurada en el cliente. |
| `getVersion(db, bucket, recordId, versionNumber)` | `Optional<RecordVersion>` | Obtiene el detalle completo y snapshot de una versión puntual. |
| `getVersion(bucket, recordId, versionNumber)` | `Optional<RecordVersion>` | Variante sobre la base de datos por defecto. |
| `getLatestVersion(db, bucket, recordId)` | `Optional<RecordVersion>` | Retorna la última versión registrada para el elemento. |
| `restoreVersion(db, bucket, recordId, targetVersion)` | `RecordVersion` | Restaura el registro a `targetVersion`, registrando una nueva versión `RESTORE`. Lanza `IllegalArgumentException` si el elemento o la versión no existen o si se intenta restaurar directamente una versión `DELETE`. |
| `restoreVersion(bucket, recordId, targetVersion)` | `RecordVersion` | Variante de restauración sobre la base de datos por defecto. |
| `getVersionManager()` | `JettraVersionManager` | Expone el gestor de versiones subyacente. |

### 4. Ejemplo Paso a Paso en Java 25+

```java
import io.jettra.driver.JettraClient;
import io.jettra.driver.version.RecordVersion;
import io.jettra.driver.version.VersionOperation;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

try (JettraClient client = JettraClient.connect("127.0.0.1", 50001, "admin", "admin-jettra")) {
    String db = "catalogo_db";
    String bucket = "productos";
    client.createDatabase(db);
    client.createBucket(db, bucket, "DOCUMENT");

    // 1. Inserción inicial -> registra automáticamente v1 (CREATE)
    Map<String, Object> doc = new LinkedHashMap<>();
    doc.put("nombre", "Teclado Mecánico");
    doc.put("precio", 85);
    String id = client.insertDocumentReturningId(db, bucket, "prod-01", doc);

    // 2. Actualizaciones -> registran v2 y v3 (UPDATE)
    client.updateDocument(db, bucket, id, Map.of("precio", 99));
    client.updateDocument(db, bucket, id, Map.of("nombre", "Teclado Pro", "precio", 120));

    // 3. Consultar historial completo
    List<RecordVersion> historial = client.getVersionHistory(db, bucket, id);
    for (RecordVersion v : historial) {
        System.out.printf("v%d [%s] %s - %s -> %s%n",
                v.versionNumber(), v.operation(), v.timestamp(), v.note(), v.snapshot());
    }

    // 4. Inspeccionar una versión puntual (v1)
    Optional<RecordVersion> v1 = client.getVersion(db, bucket, id, 1L);
    v1.ifPresent(v -> System.out.println("Snapshot v1: " + v.snapshot()));

    // 5. Restaurar a v1 -> mantiene v1..v3 y crea v4 (RESTORE desde v1)
    RecordVersion v4 = client.restoreVersion(db, bucket, id, 1L);
    assert v4.operation() == VersionOperation.RESTORE;
    assert v4.restoredFromVersion() == 1L;

    // 6. Eliminación (v5 DELETE) y recuperación posterior desde v3 -> crea v6 (RESTORE)
    client.deleteDocument(db, bucket, id);
    RecordVersion v6 = client.restoreVersion(db, bucket, id, 3L);
    System.out.println("Registro recuperado en v" + v6.versionNumber() + ": " + client.findBucketRecordById(db, bucket, id));

    // 7. Limpieza automática (RF-16): elimina datos, índices, secuencias y <db>_versions.json
    client.dropDatabase(db);
}
```

> **Trazabilidad y Limpieza (RF-16):** Los archivos de historial (`<databaseName>_versions.json` y sus temporales `.tmp`) se eliminan automáticamente al invocar `dropDatabase(db)` desde `JettraClient`, `JettraDatabase` o `JettraStoreServer`, garantizando cero residuos en pruebas automatizadas.

---

## Gestión Permanente del Estado de Membresía en Clúster (`cluster-state.config`) — RF-32

**JettraStoreDriver** (`JettraClient`) gestiona la topología persistente del clúster sobre `<jettra.cluster_state_config_dir>/cluster-state.config`, garantizando que el archivo estático opcional `cluster.config` permanezca inmutable y que cada cambio se replique del `PRIMARY` hacia todos los nodos `SECONDARY` (o nodos en espera `STANDBY`).

### 1. API de Estado de Clúster en `JettraClient`
| Método en `JettraClient` | Descripción |
| :--- | :--- |
| `addClusterNode(id, host, grpcPort, restPort, role)` | Registra el nodo en el `PRIMARY`, persiste atómicamente `cluster-state.config`, replica hacia todos los `SECONDARY` y envía la membresía al nodo recién añadido (sacándolo de modo `STANDBY`). |
| `stopClusterNode(nodeId)` | Envía apagado controlado, marca el nodo como `STOPPED` en `cluster-state.config` del `PRIMARY` y replica a los `SECONDARY`. |
| `startClusterNode(nodeId)` | Inicia/activa el nodo, actualiza su estado a `RUNNING` en `cluster-state.config` y replica el estado. |
| `removeStoppedClusterNode(nodeId)` | Expulsa un nodo previamente detenido (`STOPPED`) de `cluster-state.config` en `PRIMARY` y `SECONDARY`. |
| `readClusterStateConfig()` / `readClusterStateVersion()` / `readClusterNodeStatuses()` | Consulta la configuración canónica, versión (`cluster.state.version`) y mapa de estados por nodo desde el `PRIMARY` (con respaldo local en `cluster-state.config`). |
| `markNodeRunningInClusterState(nodeId)` | Registra la reconciliación a `RUNNING` al reconectar un nodo tras reinicio. |

### 2. Ejemplo Práctico en Java 25+ (`java -jar` y Contenedores Docker)
```java
JettraClientConfig config = JettraClientConfig.builder()
        .addClusterNode("127.0.0.1", 50001)
        .credentials("admin", "admin-jettra")
        .role("admin")
        .build();

try (JettraClient client = JettraClient.connect(config)) {
    // Incorporar un nodo que arrancó en STANDBY
    boolean added = client.addClusterNode("node-03", "127.0.0.1", 50003, 60003, "SECONDARY");

    // Consultar estado vivo y versión persistida
    long version = client.readClusterStateVersion();
    Map<String, String> statuses = client.readClusterNodeStatuses();
    System.out.println("Cluster state v" + version + " -> " + statuses);

    // Ciclo de vida: detener y remover sin tocar cluster.config estático
    client.stopClusterNode("node-03");
    client.removeStoppedClusterNode("node-03");
}
```

> Verificación automatizada en `JettraStoreDriver`: `ClusterStateLifecycleDriverTest` valida con `JettraTest` el arranque en `STANDBY`, alta con `addClusterNode`, replicación `PRIMARY -> SECONDARY`, detención `STOPPED`, reinicio completo del clúster, reconciliación de nodos y remoción definitiva sin alterar `cluster.config`.

---

## Arranque de Nodos `SECONDARY` sin `cluster.config` e Incorporación Ilimitada vía `JettraStoreDriver`

En el modelo de arranque desacoplado de **JettraStore**:
1. **Solo el nodo `PRIMARY` requiere `cluster.config`** (como semilla inicial cuando aún no existe `cluster-state.config`).
2. **Cualquier nodo `SECONDARY` arranca sin `cluster.config`** en modo `STANDBY` y queda a la espera de ser detectado por el `PRIMARY` (si estaba declarado en su `cluster.config`) o de ser incorporado dinámicamente desde **`JettraStoreDriver`** mediante `client.addClusterNode(...)`.
3. **Sin límite de nodos:** Puede invocar `client.addClusterNode(nodeId, ip, grpcPort, restPort, "SECONDARY")` tantas veces como nodos necesite añadir al clúster.
4. **Entrega automática de `cluster-state.config`:** Al incorporarse cada `SECONDARY`, el `PRIMARY` actualiza su `cluster-state.config` y transmite una copia actualizada al nuevo nodo y a los demás miembros; el `SECONDARY` la almacena atómicamente en su directorio local `jettra.cluster_state_config_dir` y queda sincronizado.
5. **Administración remota de `cluster-state.config`:** Los métodos `client.readPrimaryClusterConfig()` y `client.writePrimaryClusterConfig(content, true)` permiten leer, validar y replicar cambios de `cluster-state.config` del `PRIMARY` hacia todos los nodos del clúster.

---

## Sincronización Consistente de `Bucket`s y Registros desde el Driver (RF-56)

* **`refreshDatabaseFromCluster` y `syncDatabaseFromPrimary`:** Recuperan la instantánea completa de la base de datos desde el endpoint remoto activo o `PRIMARY` vía `TYPE_SYNC_DATA_REQ` (con tiempo de espera ampliado para snapshots extensos), actualizando el caché local del driver antes de consultas y estadísticas.
* **Consultas no mutantes (`findBucketRecordById`, `findAllBucketRecords`, `evaluateQuerySafety`, `sql`):** Resuelven el `Bucket` de forma insensible a mayúsculas mediante `getDocumentEngineIfPresent` sin crear `Bucket`s vacíos ante nombres inexistentes.
* **Replicación remota en servidor independiente y multinodo:** Las operaciones `createDatabase`, `dropDatabase`, `createBucket`, `dropBucket` (`TYPE_DROP_ENGINE`), `deleteDocument` y sentencias `sql(...)` con `INSERT`/`UPDATE`/`DELETE` propagan los cambios hacia los endpoints remotos configurados.



---

## Métricas de Directorios de `Bucket`, Páginas `.jettra` y Sincronización de Índices (RF-59)

* **`JettraClient.getBucketPageStats(databaseName, bucketName)` y `listBucketPageStats(databaseName)`:** Exponen desde el almacenamiento local o desde instantáneas Raft remotas (`bucketPageStats` en `JettraDatabase`) la ruta real del directorio del `Bucket`, la cantidad de páginas `.jettra`, el total de bytes persistidos, los nombres de página (`page_000001.jettra`, ...) y el estado de verificación CRC32.
* **Sincronización tras creación/eliminación de índices y reinicios:** `JettraClient.createIndex(...)` y `dropIndex(...)` persisten los metadatos y archivos `.idx.jettra` por bucket cuando el modo de almacenamiento es persistente (`OFF-HEAP` / `DISK-MEMORY`), garantizando que tras un reinicio del servidor `findIdsByBucketIndex` y `findIdsByNumericRange` operen con índices sincronizados.
* **Cobertura `JettraTestRunner`:** `BucketPageAndIndexDriverTest` verifica la persistencia de páginas `.jettra`, el reporte de `BucketPageStats` y la consulta indexada tras reinicio completo del servidor `JettraStoreServer`.


---

## Métricas de Sincronización y Suscripción de Eventos en Tiempo Real (RF-60)

* **`JettraClient.fetchNodeSyncMetricsJson(host, restPort, timeoutMs)`:** Consulta de forma no bloqueante `GET /api/v1/cluster/metrics` en cualquier nodo del clúster para obtener su inventario local en vivo (bases de datos, cantidad de buckets, cantidad de registros, tamaño en bytes y procesos activos de sincronización).
* **`JettraClient.subscribeReplicationEvents(host, restPort, onEventJson)`:** Abre una suscripción asíncrona en un **Virtual Thread** hacia el stream SSE `GET /api/v1/cluster/live?stream=true` y entrega cada evento de replicación en tiempo real sin bloquear lecturas ni escrituras, devolviendo un `AutoCloseable` para cierre limpio.

---

## Carpetas por Conexión (`/connection/<nombre-conexion>/cluster-state.config`), Fallback `PRIMARY -> SECONDARY` y Bloqueo sin Nodos Activos (RF-76)

1. **Carpeta dedicada por conexión en `JettraConnectionConfigManager`:**
   - Al conectar mediante `JettraClient.connectToConnection(connectionName, user, pass)` o `JettraClientConfig.builder().connectionName(nombre)...`, el driver crea o lee `/connection/<nombre-conexion>/cluster-state.config` (configurable vía `connectionsDirectory(...)` o `jettra.driver.connections.dir`).
2. **Sondeo secuencial `PRIMARY -> SECONDARY` y reemplazo atómico:**
   - `JettraClient.connectToConnectionProfile(...)` lee los nodos desde `/connection/<nombre-conexion>/cluster-state.config`, intenta conectarse primero al nodo `PRIMARY` y, si no hay respuesta, recorre secuencialmente los nodos `SECONDARY` hasta establecer conexión con el primer nodo activo en la red.
   - Una vez conectado, resuelve al `PRIMARY` vigente, descarga en tiempo real el archivo `cluster-state.config` del clúster y reemplaza atómicamente `/connection/<nombre-conexion>/cluster-state.config`.
3. **Notificación y bloqueo de `showNodes()` y operaciones sin nodos disponibles:**
   - Si ningún nodo del clúster está disponible (durante la conexión inicial o si todos los nodos se detienen posteriormente), `JettraClient` emite notificación de error (`getLastConnectionNotification()`, `addConnectionNotificationListener(...)`), **`showNodes()` y `executeCommand("SHOW NODES")` no muestran nodos**, y las operaciones sobre bases de datos, administración de nodos o consultas quedan bloqueadas lanzando `IllegalStateException` mientras no haya nodos activos en el clúster.

---

## Formato Compacto de Respaldo y Restauración `.jettraback` (RF-33)

1. **Códec Oficial `JettrabackCodec` (`io.jettra.driver.admin.JettrabackCodec`):**
   - **Extensión estándar:** `.jettraback` (`Content-Type: application/x-jettraback`) y convención de nombre `<base-de-dato><yyyyMMddHHmmss>.jettraback` (generada mediante `JettrabackCodec.buildFileName(databaseName)`).
   - **Estructura binaria (`JETTRABACK_V1`):**
     1. Cabecera mágica fija de 8 bytes ASCII: `JTBK0001`.
     2. Flujo comprimido **GZIP** de una tabla columnar simplificada por bucket (`{"f":"JTBK","v":1,"db":...,"ts":...,"by":...,"sm":...,"n":...,"m":[...],"b":{"<bucket>":{"k":[campos],"r":[[valores],...]}}}`), donde los nombres de campos se almacenan una sola vez por bucket (`k`) y las filas (`r`) contienen únicamente valores ordenados, omitiendo buckets vacíos y `_version`.
   - **Interoperabilidad total:** Los archivos `.jettraback` generados por `JettraStoreDriver`, `JettraStoreShell`, `JettraStoreExplorer` o aplicaciones `JettraServer` (`saseipback`) son completamente intercambiables.
   - Incluye soporte para expansión de `~` y `$HOME` (`JettrabackCodec.resolveUserPath(...)`), validación de firma (`hasValidMagic`), verificación de extensión (`isJettrabackFileName`) y codificación Base64.
2. **Operaciones Programáticas en `JettraAdminClient`:**
   - `backupDatabase(String databaseName, BackupOptions options)` y `backupDatabase(String databaseName, Path targetPath)`: generan archivos `.jettraback` incluyendo esquemas de buckets, índices secundarios (`includeSecondaryIndexes`) y registros, reportando tamaño final y porcentaje de ahorro.
   - `exportJettraback(String databaseName)` / `exportJettraback(JettraDatabase, boolean)`: exportan el respaldo binario `.jettraback` en memoria con métricas (`EncodedBackup`: `bytes`, `rawJsonBytes`, `compactJsonBytes`, `spaceSavedPercent`, `compressionRatio`).
   - `restoreDatabase(String databaseName, Path snapshotPath)` / `restoreJettraback(String databaseName, byte[] jettrabackBytes)`: validan la firma `JTBK0001`, recrean base de datos, esquemas, índices y registros en `JettraStore` (manteniendo compatibilidad de lectura con snapshots físicos heredados `JETTRAST`) y rechazan archivos inválidos.
   - `listJettrabackFiles(Path directory)`: lista archivos `.jettraback` disponibles ordenados por fecha descendente.
3. **Verificación (`JettraTestRunner`):**
   - `JettraClientTest.testDriverBackupAndRestore` y `JettraClientTest.testAdminBackupOptionsAndResults` verifican la sintaxis `<db><yyyyMMddHHmmss>.jettraback`, firma `JTBK0001`, listado del directorio, restauración completa de registros hacia una nueva base de datos destino y rechazo de archivos no-`.jettraback` inválidos.

