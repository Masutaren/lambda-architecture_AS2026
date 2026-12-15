# Reporte individual de mejora arquitectónica con apoyo de un LLM

> **Cómo se llenó:** el agente preparó un borrador a partir del código, el diff y las salidas reales de las pruebas. El estudiante revisó cada afirmación contra el repositorio y su entorno. Lo que no se pudo comprobar está marcado como `NO PROBADO`. Las evidencias citadas están en [`evidencias/`](evidencias/).

## 1. Datos de identificación y versión evaluada

| Dato | Información |
|---|---|
| Nombre de quien entrega | Abraham Lopez Moreno (35165093) |
| Grupo y equipo, si aplica | Trabajo individual |
| Repositorio o copia evaluada | <https://github.com/Masutaren/lambda-architecture_AS2026> · copia local `C:\Workspace\Arquitectura_Software\lambda-architecture_AS2026` |
| Rama | `proyecto_final_AbrahamLopezMoreno` |
| Commit inicial | `a2ca3352d23c54177fd803e36bf2fa8d7bb72abf` (2026-09-08), sobre el que se registró el avance `c7e9c92bdeb96134e20b95da7e0f7635ac825f5f` (2026-12-14 18:54) |
| Commit final | `2ab48e15edecc8b286b634479d41dd289608a48f` (2026-12-14 21:51, código de la mejora). Este reporte se agrega en el commit siguiente de la misma rama |
| Fecha de elaboración | 2026-12-14 |
| Agente/modelo y forma de acceso | Claude Opus 5.5 (Anthropic) en la aplicación de escritorio de Claude, con la carpeta del proyecto conectada |
| Sistema operativo usado | Windows NT 10.0.26300 (AMD64) · PowerShell 7.6.11 |

## 2. Resumen ejecutivo

- **Necesidad o problema observado:** la Speed Layer (`streaming/anomaly_detector.py`) procesaba ≈66 mensajes/s, mientras el sensor producía ≈91/s. El atraso crecía sin límite (≈27 min tras unos 50 min de ejecución) y la vista "en tiempo real" de Grafana y de `/unified` mostraba datos de hace media hora.
- **Mejora propuesta e implementada:** micro-lotes en la Speed Layer. El detector lee de Kafka hasta 200 mensajes por `poll()`, evalúa todas las ventanas del lote con una sola llamada a `model.predict` y guarda las filas con un solo `INSERT` múltiple y un `commit`.
- **Resultado comprobado:** en Windows, con los cinco procesos corriendo, el detector procesó **≈91 filas/s** (6,879 filas en 75.4 s) con un atraso de **0.02 s** que no creció entre mediciones. Las 9 pruebas unitarias pasan, el esquema de `cardiac_anomalies` no cambió y `/unified` y Grafana muestran datos del minuto en curso.
- **Limitación más importante:** solo se probó con un paciente simulado (`PACIENTE-100`), un tópico de una partición y en Windows. El camino de error cuando falla la escritura de un lote no se probó con una base de datos real.

## 3. Estado inicial y alcance

### 3.1 Estado del proyecto antes de intervenir

- **Commit y rama de partida:** `master` en `a2ca335`. La rama `proyecto_final_AbrahamLopezMoreno` se creó desde ahí y el avance se registró en `c7e9c92`.
- **Cambios locales previos que se conservaron:** ninguno de contenido. Los 22 archivos que `git status` marcaba como modificados diferían solo en finales de línea; se resolvió con `git config core.autocrlf true`, sin tocar los archivos. Archivos locales ignorados por Git: `.env`, `venv/`, `batch/mlflow.db`, `data/datalake/`, `data/postgres/`, más los artefactos del modelo en `C:\mlruns`.
- **Entorno donde se inspeccionó y ejecutó:** Windows NT 10.0.26300, PowerShell 7.6.11, Python 3.12.10 en el venv, Docker 29.9.2 / Compose v5.6.1, Kafka 7.4.0, PostgreSQL 15, servidor MLflow 3.18.1 y cliente 2.22.5. En el venv se usaron pandas 2.3.3, scikit-learn 1.10.0 y numpy 2.5.5. Los ajustes de versiones del venv se hicieron en la Actividad 1 y no forman parte de esta mejora.
- **Comportamiento inicial que se observó:** dos consultas a `cardiac_anomalies` separadas por 26.6 s mostraron 1,768 filas nuevas (≈66/s); el último `timestamp` avanzó solo 19.9 s y el atraso era de ≈27 min ([antes_medicion_atraso.png](evidencias/antes_medicion_atraso.png)). En el mismo periodo, el Data Lake recibía ≈91 mensajes/s. Grafana dejó de mostrar datos en "Last 5 minutes" ([antes_grafana_atraso.png](evidencias/antes_grafana_atraso.png)).

### 3.2 Alcance de la mejora

- **Problema y evidencia:** `anomaly_detector.py` hacía, por cada mensaje, `model.predict` sobre una matriz de 1×100, un `INSERT` y un `commit`. Una medición aislada ([medicion_costo_por_mensaje.png](evidencias/medicion_costo_por_mensaje.png)) mostró 6.677 ms por `predict` (81 %) y 1.564 ms por `INSERT` + `commit` (19 %), con un máximo teórico de 121 mensajes/s. Ese margen es estrecho frente a 91/s y no alcanzó cuando el procesador se compartía con los demás procesos.
- **Persona, proceso o calidad beneficiada:** quien consulta `/realtime`, `/unified` o el panel de la Speed Layer. Atributo de calidad: rendimiento (*throughput*) y latencia de la Speed Layer.
- **Qué sí incluye:** procesamiento en micro-lotes en `streaming/anomaly_detector.py`, la prueba `tests/test_speed_batching.py` y dos variables documentadas en `.env.example`.
- **Qué queda fuera:**
  - El modelo, `WINDOW_SIZE`, `train_model.py` y el esquema de `cardiac_anomalies`.
  - La política `latest`, la API, Grafana, la capa batch y el Data Lake.
  - La ubicación de los artefactos de MLflow (hallazgo B) y los límites de versiones en `requirements.txt` (hallazgo A).
  - El paralelismo con hilos o procesos.
- **Criterios de aceptación definidos antes de implementar** ([AVANCE_SABADO.md](AVANCE_SABADO.md), sección 4):
  1. Equivalencia: la prueba unitaria demuestra que el procesamiento por lotes produce las mismas filas, en el mismo orden y con el mismo `is_anomaly`, que el procesamiento de uno en uno.
  2. Rendimiento: el detector procesa al menos ~90 filas/s y el atraso no crece entre dos mediciones.
  3. Contratos: mismas columnas en `cardiac_anomalies`, `/unified` responde 200 con alertas recientes y Grafana muestra la señal en vivo.
  4. Comportamiento por defecto: el detector arranca sin definir las variables nuevas.

### 3.3 Decisión de diseño

| Alternativa considerada | Ventaja | Costo o riesgo | Decisión |
|---|---|---|---|
| A. Fijar versiones en `requirements.txt` | Cambio mínimo, con dos errores documentados | No atiende el atributo de calidad propio de la Speed Layer | Descartada; queda como hallazgo |
| B. Servir los artefactos de MLflow desde el volumen | Corrige un problema real de despliegue entre Linux y Windows | Cambia el despliegue y obliga a reiniciar el registro de MLflow | Descartada por alcance |
| C1. Agrupar solo `model.predict` | Ataca el 81 % del costo | Deja ≈1.56 ms por mensaje en la BD | Considerada |
| **C2. Agrupar `predict` e `INSERT` + `commit`** | Elimina ambos costos fijos con la misma estructura de lote | Un error de escritura afecta a un lote completo | **Elegida** |
| C3. Paralelizar con hilos o procesos | Más capacidad | Más complejidad y riesgo de desordenar las ventanas | Descartada |

**Decisión final del estudiante:**
- Se implementó C2. En un primer momento el estudiante eligió B y C juntas; después redujo el alcance solo a C para cumplir con la rúbrica, que pide una mejora pequeña.
- Se midió antes de editar para confirmar la causa: `predict` dominaba, y agrupar también la escritura no requería una estructura adicional.

**Contratos o límites que se debían preservar (confirmados):**
- El tópico `ecg_raw` con `auto_offset_reset='latest'`.
- El mensaje JSON `{patient_id, ecg_value, timestamp}`.
- Una fila en `cardiac_anomalies (patient_id, timestamp, ecg_value, is_anomaly)` por cada mensaje con ventana llena.
- La ventana de 100 muestras por paciente.
- La línea `🚨 ANOMALÍA DETECTADA | Paciente: … | Valor: …`, que `main_launcher.py` usa para contar anomalías.
- La carga del modelo desde MLflow.

## 4. Arquitectura antes y después

Las tres vistas describen la versión final en `2ab48e1`. Las vistas anteriores al cambio están en [AVANCE_SABADO.md](AVANCE_SABADO.md).

### 4.1 Vista estática: componentes y dependencias

```mermaid
flowchart LR
  SENS["data_sources/sensor_simulador.py<br/>run_sensor()"] -->|"KafkaProducer.send · JSON {patient_id, ecg_value, timestamp}"| K["Kafka · tópico ecg_raw"]
  K -->|"KafkaConsumer · earliest · group datalake-group"| LAKE["streaming/raw_to_datalake.py"]
  LAKE -->|"append JSONL"| DL[("data/datalake/AAAA-MM-DD/raw_ecg.jsonl")]
  TRAIN["batch/train_model.py"] -->|"log_model · model_ecg"| MLF["MLflow Tracking/Registry"]
  subgraph DETM["streaming/anomaly_detector.py"]
    RUN["run_anomaly_detector()<br/>consumer.poll(≤200, 500 ms)"]
    BW["build_windows()"]
    EB["evaluate_batch()<br/>model.predict(k×100)"]
    SB["DatabaseManager.save_batch()<br/>execute_values + commit"]
    RUN --> BW --> EB --> SB
  end
  MLF -->|"load_latest_model()"| RUN
  K -->|"KafkaConsumer · latest · sin group_id"| RUN
  SB -->|"INSERT múltiple · 1 commit por lote"| CA[("PostgreSQL · cardiac_anomalies")]
  TEST["tests/test_speed_batching.py"] -.->|"importa y prueba"| BW
  TEST -.-> EB
  TEST -.-> SB
  SCH["batch/scheduler.py"] -->|"subprocess.run cada 60 s"| BDP["batch/batch_daily_processor.py"]
  BDP -->|"lee"| DL
  BDP -->|"UPSERT"| VDB[("PostgreSQL · vitals_daily_batch")]
  API["serving/query_api.py"] -->|"SELECT"| CA
  API -->|"SELECT"| VDB
  GRAF["Grafana"] -->|"SQL"| CA
  GRAF -->|"SQL"| VDB
```

| Elemento del diagrama | Responsabilidad observada | Archivo, función o configuración | Cambio realizado |
|---|---|---|---|
| `run_anomaly_detector()` | Consume `ecg_raw` y coordina el lote | `streaming/anomaly_detector.py` | Sí: `for message in consumer` → `consumer.poll(timeout_ms, max_records)`; cierra el consumidor en `finally` |
| `build_windows()` | Mantiene la ventana de 100 muestras por paciente y la copia para cada mensaje evaluable | `streaming/anomaly_detector.py` | Sí: nueva función, con la lógica que antes estaba dentro del ciclo |
| `evaluate_batch()` | Clasifica las ventanas del lote con una llamada al modelo | `streaming/anomaly_detector.py` | Sí: nueva función |
| `DatabaseManager.save_batch()` | Guarda el lote en `cardiac_anomalies` | `streaming/anomaly_detector.py` | Sí: nuevo método; `save_anomaly()` se conserva |
| `tests/test_speed_batching.py` | Verifica la equivalencia y una sola llamada por lote | `tests/` | Sí: módulo nuevo |
| Sensor, Kafka, Data Lake, batch, API, Grafana, MLflow | Sin cambios | Archivos originales | No |

**Descripción y evidencia:**
- Las relaciones entre componentes son las mismas que en el avance: el detector sigue consumiendo `ecg_raw`, cargando `model_ecg` y escribiendo solo en `cardiac_anomalies`.
- El cambio queda dentro del componente: la responsabilidad que antes estaba en un ciclo se separó en tres funciones con entradas y salidas explícitas. Así se pueden probar sin infraestructura.
- Se confirmó con `git diff --stat`: solo cambian `streaming/anomaly_detector.py` (+96/−25) y `.env.example` (+6/−1), y se agrega `tests/`.

### 4.2 Vista física: despliegue y entorno de ejecución

```mermaid
flowchart TB
  subgraph HOST["Anfitrión · Windows NT 10.0.26300 AMD64 · venv Python 3.12.10"]
    SENS["sensor_simulador.py"]
    LAKE["raw_to_datalake.py"]
    DET["anomaly_detector.py<br/>micro-lotes (SPEED_BATCH_SIZE=200, SPEED_BATCH_TIMEOUT_MS=500)"]
    SCH["scheduler.py → batch_daily_processor.py"]
    API["query_api.py · uvicorn :8000"]
    TEST["tests/test_speed_batching.py<br/>(solo en pruebas, sin infraestructura)"]
    DL[("data/datalake")]
    ART[("C:/mlruns · artefactos del modelo")]
  end
  subgraph DOCKER["Docker Desktop · Compose v5.6.1"]
    ZK["zookeeper · 7.4.0"]
    K["kafka · 7.4.0 · :9092"]
    PG[("postgres:15 · :5432")]
    MLF["mlflow 3.18.1 · :5001"]
    GRAF["grafana 10.0.0 · :3000"]
  end
  SENS -->|"localhost:9092"| K
  LAKE -->|"localhost:9092"| K
  DET -->|"localhost:9092 · poll"| K
  K --- ZK
  DET -->|"localhost:5432 · 1 conexión, INSERT por lote"| PG
  SCH -->|"localhost:5432"| PG
  API -->|"localhost:5432"| PG
  GRAF -->|"postgres:5432"| PG
  DET -->|"HTTP :5001 · registro"| MLF
  DET -->|"lee archivo"| ART
  LAKE --> DL
  SCH --> DL
```

| Nodo o entorno | Elementos que ejecuta/aloja | Tecnología y versión confirmadas | Evidencia o estado |
|---|---|---|---|
| Anfitrión Windows | Procesos Python y pruebas unitarias | Windows NT 10.0.26300, Python 3.12.10, scikit-learn 1.10.0, numpy 2.5.5, kafka-python-ng 2.2.2, psycopg2-binary 2.9.13 | [detector_microlotes.png](evidencias/detector_microlotes.png), [pruebas_unitarias_windows.png](evidencias/pruebas_unitarias_windows.png) |
| Docker Desktop | Kafka, Zookeeper, PostgreSQL, MLflow, Grafana | Compose v5.6.1, cp-kafka 7.4.0, postgres:15, mlflow 3.18.1, grafana 10.0.0 | [detencion.png](evidencias/detencion.png) (6 contenedores) |
| VM Linux del agente | Solo verificación previa de la prueba unitaria y de mutantes | Linux 6.18, Python 3.13.18, scikit-learn 1.10.0 | Salida registrada en la sección 5.2; no forma parte del despliegue |

**Descripción, diferencias entre entornos y evidencia:**
- La mejora **no cambia la vista física**: son los mismos nodos, puertos, servicios y conexiones.
- Lo único nuevo es que el detector se puede configurar con dos variables de entorno opcionales. Si no se definen, usa 200 mensajes y 500 ms.
- Las pruebas unitarias corren en el anfitrión sin necesitar Docker.
- Sigue vigente el hallazgo B: los artefactos de MLflow están en `C:\mlruns`, fuera del volumen declarado. No se modificó.

### 4.3 Vista dinámica: escenario en tiempo de ejecución

**Escenario elegido:** el sensor publica muestras de `PACIENTE-100` a ≈91 mensajes/s; la Speed Layer las clasifica y la consulta `/unified/PACIENTE-100` las devuelve como alertas del día.
**Resultado esperado:** el detector procesa al menos al ritmo del sensor y las alertas llegan a PostgreSQL con un atraso de segundos, no de minutos.
**Resultado observado:**
- 6,879 filas nuevas en 75.4 s (≈91/s), con un atraso de −0.010 s y luego 0.022 s ([despues_medicion_atraso.png](evidencias/despues_medicion_atraso.png)).
- `/unified` devolvió, a las 20:27:38, alertas de las 20:26:32 ([despues_unified.png](evidencias/despues_unified.png)).
- Grafana mostró la señal continua en "Last 5 minutes" ([despues_grafana_vivo.png](evidencias/despues_grafana_vivo.png)).

```mermaid
sequenceDiagram
  participant S as "sensor_simulador.py"
  participant K as "Kafka (ecg_raw)"
  participant D as "anomaly_detector.py"
  participant M as "IsolationForest (model_ecg v1)"
  participant P as "PostgreSQL"
  participant A as "query_api.py"
  participant U as "Cliente HTTP"
  loop ~91 mensajes/s
    S->>K: send(payload)
  end
  loop mientras el detector esté activo
    D->>K: poll(timeout_ms=500, max_records=200)
    K-->>D: k mensajes disponibles (0 a 200)
    D->>D: build_windows(): actualiza deque por paciente y copia cada ventana llena
    D->>M: predict(matriz k×100) · 1 llamada
    M-->>D: k etiquetas (-1 anomalía / 1 normal)
    D->>D: imprime "🚨 ANOMALÍA DETECTADA" por cada -1
    D->>P: INSERT múltiple (execute_values) + 1 commit
  end
  U->>A: GET /unified/PACIENTE-100
  A->>P: SELECT vitals_daily_batch y anomalías de hoy
  A-->>U: 200 JSON con alertas del minuto en curso
```

**Descripción y evidencia por paso:**
- `poll()` devuelve en cuanto hay mensajes disponibles. Solo espera hasta 500 ms cuando no llega ninguno, así que esos 500 ms no se suman a la latencia mientras el sensor transmite. El atraso medido de 0.02 s lo confirma.
- Los lotes varían de tamaño según cuántos mensajes se acumularon mientras se procesaba el lote anterior. Con el sensor a 91/s y un costo de ≈0.07 ms por mensaje en lote, los lotes son pequeños.
- El tamaño real de cada lote no se registró: `NO PROBADO` como métrica.
- La parte batch y la consulta `/unified` siguen el mismo recorrido descrito en el avance.

### 4.4 Correspondencia y efecto de la mejora

| Elemento o relación modificada | Vista estática | Vista física | Vista dinámica | Evidencia en código/prueba |
|---|---|---|---|---|
| Consumo de `ecg_raw` | La relación es la misma | La misma conexión a `:9092` | Iteración por mensaje → `poll` por lote | `run_anomaly_detector()`; [detector_microlotes.png](evidencias/detector_microlotes.png) |
| Clasificación | Se agrega `evaluate_batch()` dentro del componente | Sin cambio | 1×100 por mensaje → k×100 por lote | `test_una_sola_llamada_al_modelo_por_lote`, `test_isolation_forest_lote_igual_a_individual` |
| Escritura en `cardiac_anomalies` | Se agrega `save_batch()`; misma tabla | La misma conexión a `:5432` | `INSERT` + `commit` por mensaje → 1 por lote | `test_un_insert_y_un_commit_por_lote`; [esquema_cardiac_anomalies.png](evidencias/esquema_cardiac_anomalies.png) |
| Ventana por paciente | Se agrega `build_windows()`; misma lógica | Sin cambio | El mismo orden de llegada, ahora dentro del lote | `test_resultado_independiente_del_tamano_de_lote` |
| Configuración | Dos constantes con valor por defecto | Variables opcionales en `.env` | Ninguno | `.env.example`; arranque sin variables |
| Prueba unitaria | Módulo nuevo que depende del detector | Corre en el anfitrión, sin Docker | No participa en la ejecución | [pruebas_unitarias_windows.png](evidencias/pruebas_unitarias_windows.png) |

**Coherencia entre las vistas:**
- `anomaly_detector.py` es el mismo componente lógico en las tres vistas.
- En la vista física corre como un proceso del anfitrión Windows.
- En la vista dinámica es el participante que hace `poll`, `predict` e `INSERT`.
- Los nombres de las funciones del diagrama estático son los mismos que aparecen en el diagrama de secuencia.

**Pendientes o inferencias:**
- *Inferencia:* la diferencia entre el máximo teórico de 121 msg/s y los 66 observados antes de la mejora se atribuye a la lectura de Kafka, la deserialización JSON y la competencia por CPU con los demás procesos. No se midió por separado.

## 5. Implementación y cuidado de la arquitectura

### 5.1 Cambios realizados

| Archivo | Cambio realizado | Razón | Efecto arquitectónico esperado |
|---|---|---|---|
| `streaming/anomaly_detector.py` | `consumer.poll()` con `BATCH_MAX_RECORDS` (200) y `BATCH_TIMEOUT_MS` (500), leídos de `SPEED_BATCH_SIZE` y `SPEED_BATCH_TIMEOUT_MS`; funciones `build_windows()` y `evaluate_batch()`; método `DatabaseManager.save_batch()` con `execute_values`; `consumer.close()` en `finally` | Eliminar los costos fijos por mensaje de `predict` (81 %) y de `commit` (19 %) | Cambia el flujo interno de la Speed Layer (vista dinámica). Responsabilidades e interfaces externas iguales |
| `tests/test_speed_batching.py` | 9 pruebas con `unittest` y dobles de prueba | Criterio de equivalencia | Nuevo módulo de prueba (vista estática) |
| `.env.example` | `SPEED_BATCH_SIZE=200` y `SPEED_BATCH_TIMEOUT_MS=500` en una sección nueva, con un comentario que las explica | Que otra persona encuentre la configuración | Ninguno en la ejecución |

- **Responsabilidad que se mantuvo o se reasignó:** el detector conserva su responsabilidad completa: consumir, clasificar y guardar. No se reasignó nada a otra capa.
- **Interfaces, formato y configuración que se conservaron:**
  - El tópico, el formato JSON, la política `latest` y el esquema de la tabla ([esquema_cardiac_anomalies.png](evidencias/esquema_cardiac_anomalies.png)).
  - La línea de anomalía (visible en [detector_microlotes.png](evidencias/detector_microlotes.png)).
  - Las variables existentes de `.env`.
- **Cambios descartados por quedar fuera de alcance:** las mejoras A y B. También quedaron fuera: registrar el tamaño de cada lote, reintentar un lote fallido y paralelizar.
- **Revisión del diff:** revisión crítica hecha por el agente el 2026-12-14, sobre `git diff` entre `c7e9c92` y la copia de trabajo, y aceptada por el estudiante. Hallazgos:

| # | Hallazgo | Escenario y efecto | Resolución |
|---|---|---|---|
| R1 | El plan decía que la latencia podía crecer hasta 0.5 s | `poll()` regresa en cuanto hay mensajes; los 500 ms solo se esperan cuando no llega nada | **Explicado y corregido en la documentación**; el atraso medido fue de 0.02 s |
| R2 | Si falla la escritura, se pierde un lote completo | Si PostgreSQL se cae durante un `INSERT`, se pierden hasta 200 filas (antes, 1) y la conexión se reinicia | **Aceptado como riesgo.** Es el mismo comportamiento sin reintentos que tenía el código original; la Batch Layer conserva todos los datos en el Data Lake. `NO PROBADO` con una BD real |
| R3 | Un valor no numérico en `SPEED_BATCH_SIZE` o `SPEED_BATCH_TIMEOUT_MS` | `int()` lanza `ValueError` al importar el módulo y el detector no arranca | **Aceptado:** falla de forma visible al inicio; se documentan los valores esperados en `.env.example` |
| R4 | Orden con varias particiones | Con un tópico de varias particiones, `records.values()` agrupa por partición | **Sin efecto en esta versión:** `ecg_raw` tiene una partición (`init-kafka`) y antes el orden entre particiones tampoco estaba garantizado |
| R5 | `save_anomaly()` queda sin uso | Código muerto dentro de `DatabaseManager` | **Conservado a propósito**, para no cambiar la interfaz de la clase |

### 5.2 Pruebas y comprobaciones

| Comando o paso reproducible | Entorno | Resultado esperado | Resultado observado | Evidencia/archivo | Estado |
|---|---|---|---|---|---|
| `.\venv\Scripts\python.exe ..\ProyectoLambda\medir_costo_speed.py` (raíz del repo; script temporal fuera del repo; tabla temporal en BD) | Windows, Python 3.12.10, PostgreSQL 15 y MLflow en Docker | Separar el costo de `predict` y el de `INSERT` + `commit` | 6.677 ms y 1.564 ms por mensaje (81 % / 19 %); en lote de 200: 0.034 ms y 0.032 ms | [medicion_costo_por_mensaje.png](evidencias/medicion_costo_por_mensaje.png) | PASA (diagnóstico) |
| `.\venv\Scripts\python.exe -m unittest tests.test_speed_batching -v` | Windows, Python 3.12.10, scikit-learn 1.10.0; sin Docker | 9 pruebas OK | `Ran 9 tests in 1.868s · OK` | [pruebas_unitarias_windows.png](evidencias/pruebas_unitarias_windows.png) | PASA |
| La misma prueba más dos mutantes deliberados (ventana sin copiar; buffers reiniciados en cada lote) | VM Linux del agente, Python 3.13.18 | Código correcto: OK; mutantes: FAILED | OK; mutante 1: 7 fallos; mutante 2: 4 fallos | Salida del agente (no hay captura) | PASA |
| T1–T5 iniciados en el orden de la sección 8; `.\venv\Scripts\python.exe streaming\anomaly_detector.py` sin variables nuevas en `.env` | Windows + Docker | Arranca con 200 / 500 ms | `micro-lotes de hasta 200 mensajes, espera 500 ms`, modelo v1 cargado, anomalías detectadas | [detector_microlotes.png](evidencias/detector_microlotes.png) | PASA |
| Consulta `COUNT(*)`, `MAX(timestamp)`, `NOW()` y atraso, ejecutada dos veces con `Start-Sleep -Seconds 60` | Windows + Docker, 5 procesos activos durante más de 5 min | ≥ ~90 filas/s; el atraso no crece | 293,824 → 300,703 filas en 75.4 s (≈91/s); atraso −0.010 s → 0.022 s | [despues_medicion_atraso.png](evidencias/despues_medicion_atraso.png) vs. [antes_medicion_atraso.png](evidencias/antes_medicion_atraso.png) | PASA |
| `docker compose exec postgres psql -U admin -d medical_iot -c "\d cardiac_anomalies"` | Docker, PostgreSQL 15 | Mismas 5 columnas | `id`, `patient_id`, `timestamp`, `ecg_value`, `is_anomaly` | [esquema_cardiac_anomalies.png](evidencias/esquema_cardiac_anomalies.png) | PASA |
| Swagger `GET /unified/PACIENTE-100` | Windows + Docker | 200 con alertas recientes | 200; alertas de las 20:26:32 consultadas a las 20:27:38 | [despues_unified.png](evidencias/despues_unified.png) | PASA |
| Grafana, panel Speed Layer, "Last 5 minutes", refresh de 5 s | Grafana 10.0.0 | Señal continua hasta el minuto actual | Señal de 20:45:30 a 20:50 con anomalías marcadas | [despues_grafana_vivo.png](evidencias/despues_grafana_vivo.png) | PASA |
| Varios pacientes simultáneos en integración | — | — | Solo existe un sensor (`PACIENTE-100`); dos pacientes se cubren únicamente en la prueba unitaria | — | NO PROBADO |
| Falla de PostgreSQL durante un lote | — | — | No se simuló | — | NO PROBADO |
| Ejecución de larga duración (> 15 min) después del cambio | — | — | Las mediciones se hicieron unos 5–10 min después del arranque | — | NO PROBADO |
| Ejecución mediante `main_launcher.py` (GUI) | — | — | El detector se lanzó desde terminal | — | NO PROBADO |

Las pruebas automatizadas usan dobles de prueba para Kafka y PostgreSQL. Demuestran la equivalencia lógica, no que esos servicios estuvieran disponibles. Las comprobaciones con infraestructura real son las filas que dicen "Windows + Docker".

### 5.3 Portabilidad y diferencias entre sistemas operativos

No se realizaron cambios de portabilidad: la mejora atiende rendimiento.

- **Entorno en el que sí se probó:** Windows NT 10.0.26300 con Docker Desktop. La lógica del cambio no usa funciones propias de un sistema operativo.
- **Problemas de entorno de la Actividad 1** (Python de Inkscape, pandas 3, MLflow 3 con skops y artefactos en `C:\mlruns`): se resolvieron en el venv o se documentaron, pero no forman parte de esta mejora.

| Entorno probado | Versión | Comando/caso | Resultado | Evidencia |
|---|---|---|---|---|
| Windows | NT 10.0.26300, Python 3.12.10 | Pruebas unitarias e integración completas | PASA | Sección 5.2 |
| Linux (VM del agente) | Kernel 6.18, Python 3.13.18 | Solo pruebas unitarias y mutantes | PASA | Sección 5.2 |
| macOS / Linux con Docker | — | Integración | NO PROBADO | — |

## 6. Uso del agente de LLM

| Tarea solicitada | Qué contexto/instrucción le diste | Qué generó o modificó | Qué verificaste y qué corregiste |
|---|---|---|---|
| Exploración y diagnóstico | Leer el manual del kit, las plantillas y el repositorio sin modificar nada; reglas estrictas de Git | Resumen de capas, riesgos y estado de Git (los 22 archivos eran solo CRLF) | Confirmé rama y commit con `git log` y revisé el diff ignorando CR |
| Despliegue (Actividad 1) | Comandos para PowerShell y salidas pegadas en cada paso | Diagnósticos de pandas 3, MLflow 3 con skops, credenciales de `.env` y artefactos en `C:\mlruns` | Ejecuté cada corrección; una hipótesis del agente sobre los artefactos resultó falsa y se corrigió con evidencia |
| Avance | Plantilla `AVANCE_SABADO.md` y criterios de la rúbrica | Vistas iniciales, propuesta y criterios de aceptación | Llené grupo y horas y marqué la lista de revisión |
| Diseño | Elegir la mejora y medir antes de editar | Script de medición fuera del repositorio | Lo ejecuté; el resultado (81 % `predict`) justificó el diseño |
| Código y pruebas | Aprobación explícita del plan y del diff antes de editar | `anomaly_detector.py`, `tests/test_speed_batching.py`, `.env.example` | Revisé el diff, ejecuté las pruebas en Windows y la medición de integración |
| Revisión y documentación | Revisión crítica y reporte con la plantilla | Hallazgos R1–R5 y este reporte | Revisé cada afirmación contra el código y las capturas |

- **Una sugerencia del agente que acepté:** medir por separado `predict` e `INSERT` + `commit` antes de cambiar el código, y agrupar ambos. Lo acepté porque la medición mostró que `predict` era el 81 % del costo; con agrupar solo la escritura no habría bastado.
- **Una sugerencia que adapté o rechacé:** el agente recomendó la mejora A, fijar versiones, por ser la más rápida. La rechacé porque C atiende el atributo de calidad que define a la Speed Layer y tenía una medición propia como evidencia. Después reduje mi elección inicial de B y C juntas a solo C, para respetar el alcance que pide la rúbrica.
- **Cómo comprobé que el agente trabajó sobre mi repositorio y versión:**
  - Citó líneas reales de los archivos.
  - Su `git status` coincidió con el mío.
  - Los archivos que creó aparecieron en mi carpeta, y `git diff --stat` mostró exactamente los cambios aprobados.
- **Información que no se compartió con el agente:** credenciales personales. Las únicas credenciales que vio son las de laboratorio (`admin/admin`), definidas en `docker-compose.yml`.

## 7. Reflexión individual

1. **¿Qué entendiste sobre la arquitectura que no tenías claro antes?** Antes de este proyecto, veía la arquitectura Lambda de forma más teórica, pero ahora, por ejemplo, puedo entender el papel práctico de que la Speed Layer y la Batch Layer leen el mismo tópico con políticas distintas (latest frente a earliest). Me quedó claro que esa decisión no es solo un detalle de configuración, sino lo que garantiza que la capa batch nunca pierda datos, incluso si la capa rápida se rezaga. Ver en la práctica cómo el Data Lake se mantenía completamente al día mientras la Speed Layer acumulaba 27 minutos de atraso me ayudó a valorar realmente la resiliencia de este diseño.
2. **¿Qué decisión de diseño tomaste o defendiste personalmente?** Defendí la idea de acotar la mejora exclusivamente a la Speed Layer (C) y no mezclarla con el cambio de despliegue de MLflow (B). Aunque podía ser tentador el resolver ambos frentes a la vez, consideré más sensato mantener un cambio pequeño, bien probado y aislado, sin alterar otros nodos del sistema. Además, aposté por medir el comportamiento base antes de escribir una sola línea de código; esto me permitió tomar decisiones con datos reales y no por intuición.
3. **¿Qué evidencia te permite decir que la mejora funciona?** Por el simple hecho de haber ejecutado exactamente la misma consulta antes y después del cambio, manteniendo los cinco procesos activos: el rendimiento pasó de 66 a 91 filas/s y el atraso, que crecía hasta los 27 minutos, se estabilizó en 0.02 segundos. A esto se suman las 9 pruebas unitarias, que confirman que la lógica produce exactamente el mismo resultado que el procesamiento uno a uno. Sin embargo, soy consciente del alcance de estas pruebas: con esta evidencia aún no puedo garantizar cómo respondería el sistema ante múltiples pacientes reales ni frente a una caída de la base de datos.
4. **¿Qué límite o riesgo arquitectónico revisarías en una siguiente iteración?** Si continuara desarrollando el sistema, priorizaría dos puntos críticos que quedaron abiertos. Por un lado, el riesgo de perder un lote completo si llega a fallar la escritura (R2), lo cual comprometería la confiabilidad del flujo. Por otro lado, resolvería el problema de los artefactos de MLflow almacenados fuera del volumen (hallazgo B), ya que hoy en día esa dependencia limita la portabilidad y nos impide ejecutar el detector en otra máquina sin problemas.
5. **¿Qué harías distinto al trabajar con un agente la próxima vez?** Esta experiencia me enseñó a no dar por sentadas las respuestas de un agente, por muy convincentes que parezcan. La próxima vez establecería desde el inicio la regla de que toda hipótesis se marque explícitamente como una inferencia y se valide siempre con un comando. El caso de los artefactos de MLflow fue una buena lección: la primera explicación que dio el agente resultó ser incorrecta, y solo logre detectar el error y corregirlo porque me tomé el tiempo de comprobarlo directamente.

## 8. Reproducción y archivos de entrega

1. **Prerrequisitos y versiones:** Windows con Docker Desktop, Python 3.12 oficial y el venv con `requirements.txt` más `pandas>=2.2,<3` y `mlflow>=2.10,<3` (ver Actividad 1). Datos MIT-BIH `100.dat` y `100.hea` en `data/raw/`.
2. **Preparación:** crear `.env` a partir de `.env.example` con `DB_USER=admin` y `DB_PASSWORD=admin`. Las variables `SPEED_BATCH_*` son opcionales. Crear el archivo vacío `batch/mlflow.db`, ejecutar `docker compose up -d` y luego `.\venv\Scripts\python.exe batch\train_model.py`.
3. **Comprobación principal:** desde la raíz del repositorio, en PowerShell, ejecutar `.\venv\Scripts\python.exe -m unittest tests.test_speed_batching -v`. Después, en terminales separadas y con `$env:PYTHONIOENCODING="utf-8"`, lanzar `serving\query_api.py`, `streaming\raw_to_datalake.py`, `streaming\anomaly_detector.py`, `data_sources\sensor_simulador.py` y `batch\scheduler.py`. A los 5 minutos, correr dos veces, separadas por 60 s, la consulta de atraso de la sección 5.2.
4. **Señal del resultado esperado:** `OK` en las pruebas; el detector imprime `micro-lotes de hasta 200 mensajes`; las filas crecen ≈91 por segundo y el atraso se mantiene en segundos.
5. **Cómo detener:** `Ctrl+C` en el sensor y luego en los demás procesos; después `docker compose stop`.
6. **Límites:** no se reprodujo en otros sistemas operativos, con varios sensores ni con fallas de la base de datos.

### Lista de archivos enlazados

- [Código de la mejora](../../streaming/anomaly_detector.py) y [prueba](../../tests/test_speed_batching.py)
- [Configuración documentada](../../.env.example)
- [Propuesta y vistas iniciales](AVANCE_SABADO.md)
- [Evidencias](evidencias/)
- [Contexto](CONTEXTO.md) y [acuerdos del agente](../../AGENTS.md)
- Commit final del código: `2ab48e1`

## 9. Lista de revisión antes de entregar

- [x] El reporte identifica el commit final y el entorno realmente usado.
- [x] La vista estática muestra responsabilidades y dependencias rastreables al código.
- [x] La vista física separa los nodos/entornos reales y no confunde componente con contenedor Docker.
- [x] La vista dinámica explica un escenario observable en tiempo de ejecución.
- [x] Las tres vistas describen la misma versión y usan nombres coherentes.
- [x] Cada caja y relación importante tiene evidencia o está marcada como pendiente/inferencia.
- [x] La mejora y sus exclusiones están delimitadas.
- [x] Los criterios de aceptación se relacionan con pruebas ejecutadas.
- [x] Los resultados no probados y las limitaciones se declaran claramente.
- [x] Los cambios previos del repositorio se conservaron y los cambios propios se identifican.
- [x] Revisé personalmente los diagramas, el diff, las pruebas y las conclusiones.
- [x] El reporte incluye mi análisis individual aunque la implementación sea compartida.
