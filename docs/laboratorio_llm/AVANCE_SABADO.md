# Avance del sábado · propuesta de mejora y arquitectura inicial

> **Objetivo:** dejar listo un cambio pequeño y verificable para implementar la próxima semana. No se espera entregar aquí la mejora terminada. Los campos se llenaron con datos del repositorio y del despliegue de la Actividad 1.

## 1. Identificación y estado de partida

| Dato | Información |
|---|---|
| Nombre | Abraham Lopez Moreno (35165093) |
| Grupo/equipo | trabajo individual |
| Repositorio/ruta de trabajo | Fork <https://github.com/Masutaren/lambda-architecture_AS2026> · copia local `C:\Workspace\Arquitectura_Software\lambda-architecture_AS2026` |
| Rama y commit inicial | `master` · `a2ca3352d23c54177fd803e36bf2fa8d7bb72abf` ("Correcion en Readme", 2026-09-08). Es el mismo commit de referencia del manual. El trabajo continuará en la rama `proyecto_final_AbrahamLopezMoreno`. |
| Sistema operativo y versión | Windows NT 10.0.26300 (AMD64) · PowerShell 7.6.11 · Python 3.12.10 (venv) · Docker 29.9.2 / Compose v5.6.1 · Git 2.53.0.windows.1 |
| Agente y forma de acceso | Claude (Anthropic) en la aplicación de escritorio, con la carpeta `C:\Workspace\Arquitectura_Software` conectada. **Comprobado:** lectura de archivos del repositorio, búsqueda, lectura de Git en modo consulta y escritura de documentos. **Límites:** sus comandos corren en una VM Linux dentro del equipo, no en PowerShell; no alcanza Docker Desktop ni `localhost` del anfitrión, por lo que los comandos de Windows los ejecuta el estudiante y comparte la salida. Por regla del estudiante, el agente no ejecuta comandos de escritura de Git. |
| Cambios locales previos a conservar | **Ningún cambio de contenido.** `git status` marca 22 archivos como modificados, pero `git diff --ignore-cr-at-eol` no muestra diferencias: solo cambian los finales de línea (CRLF en la copia de trabajo, LF en el repositorio, `core.autocrlf=false`). Archivos locales no versionados que se conservan: `.env` (credenciales `admin` del compose), `venv/`, `batch/mlflow.db`, `data/datalake/`, `data/postgres/` y `C:\mlruns` (artefactos del modelo). Ajustes de entorno de la Actividad 1, solo dentro del venv: pandas 3.1.2 → 2.3.3 y mlflow 3.18.1 → 2.22.5. |

## 2. Arquitectura actual antes del cambio

Los diagramas representan lo encontrado en el commit `a2ca335` y lo observado al ejecutarlo en Windows. Etiquetas: **[H]** hecho comprobado en código o ejecución, **[I]** inferencia.

### Vista estática · módulos, responsabilidades e interfaces

```mermaid
flowchart LR
  SENS["data_sources/sensor_simulador.py<br/>run_sensor()"] -->|"KafkaProducer.send · JSON {patient_id, ecg_value, timestamp}"| K["Kafka · tópico ecg_raw"]
  K -->|"KafkaConsumer · earliest · group datalake-group"| LAKE["streaming/raw_to_datalake.py<br/>run_datalake_ingestion()"]
  LAKE -->|"append JSONL"| DL[("data/datalake/AAAA-MM-DD/raw_ecg.jsonl")]
  TRAIN["batch/train_model.py<br/>train()"] -->|"mlflow.sklearn.log_model · model_ecg"| MLF["MLflow Tracking/Registry"]
  MLF -->|"load_latest_model() · models:/model_ecg/N"| DET["streaming/anomaly_detector.py<br/>run_anomaly_detector()"]
  K -->|"KafkaConsumer · latest · sin group_id"| DET
  DET -->|"DatabaseManager.save_anomaly() · INSERT + commit por mensaje"| CA[("PostgreSQL · cardiac_anomalies")]
  SCH["batch/scheduler.py<br/>cada 60 s"] -->|"subprocess.run"| BDP["batch/batch_daily_processor.py<br/>run_batch_processor()"]
  BDP -->|"lee el día completo"| DL
  BDP -->|"UPSERT por (fecha, patient_id)"| VDB[("PostgreSQL · vitals_daily_batch")]
  API["serving/query_api.py<br/>FastAPI"] -->|"SELECT"| CA
  API -->|"SELECT"| VDB
  GRAF["Grafana"] -->|"SQL"| CA
  GRAF -->|"SQL"| VDB
```

**Evidencia en archivos/funciones:**
- [H] El productor publica en `TOPIC_NAME = KAFKA_TOPIC_RAW` (`ecg_raw`) con `producer.send` (`sensor_simulador.py`, líneas 26 y 66).
- [H] Hay dos consumidores del mismo tópico con políticas distintas: `auto_offset_reset='earliest'` y `group_id='datalake-group'` en `raw_to_datalake.py` (líneas 32–39); `auto_offset_reset='latest'` sin `group_id` en `anomaly_detector.py` (líneas 149–154).
- [H] El detector mantiene una `deque(maxlen=100)` por paciente, llama a `model.predict` sobre una matriz de 1×100 y ejecuta `save_anomaly` (un `INSERT` y un `commit`) **por cada mensaje** una vez llena la ventana (líneas 165–190 y 110–118).
- [H] `query_api.py` define `/`, `/realtime`, `/batch`, `/summary` y `/unified/{patient_id}`; esta última consulta ambas tablas (líneas 120–175).
- [H] `scheduler.py` lanza `batch_daily_processor.py` cada `INTERVALO_SEGUNDOS = 60`.

**Pendientes:** el tópico `vital_signs` se crea en `init-kafka`, pero ningún módulo lo usa; se omite del diagrama. `main_launcher.py` (GUI) solo lanza los mismos procesos y no se dibuja como componente del flujo de datos.

### Vista física · entornos y despliegue

```mermaid
flowchart TB
  subgraph HOST["Anfitrión · Windows NT 10.0.26300 AMD64 · venv Python 3.12.10"]
    SENS["sensor_simulador.py"]
    LAKE["raw_to_datalake.py"]
    DET["anomaly_detector.py"]
    SCH["scheduler.py → batch_daily_processor.py"]
    API["query_api.py · uvicorn :8000"]
    TRAIN["train_model.py"]
    DL[("data/datalake")]
    ART[("C:/mlruns · artefactos del modelo")]
  end
  subgraph DOCKER["Docker Desktop · Compose v5.6.1"]
    ZK["zookeeper · cp-zookeeper:7.4.0"]
    K["kafka · cp-kafka:7.4.0 · :9092"]
    PG[("postgres:15 · :5432<br/>volumen data/postgres")]
    MLF["mlflow:latest (3.18.1) · :5001→5000<br/>backend /mlflow.db = batch/mlflow.db"]
    GRAF["grafana:10.0.0 · :3000"]
  end
  SENS -->|"localhost:9092"| K
  LAKE -->|"localhost:9092"| K
  DET -->|"localhost:9092"| K
  K --- ZK
  DET -->|"localhost:5432"| PG
  SCH -->|"localhost:5432"| PG
  API -->|"localhost:5432"| PG
  GRAF -->|"postgres:5432 · red interna"| PG
  TRAIN -->|"HTTP localhost:5001 · metadatos"| MLF
  DET -->|"HTTP localhost:5001 · registro"| MLF
  TRAIN -->|"escribe archivo"| ART
  DET -->|"lee archivo"| ART
  LAKE -->|"append"| DL
  SCH -->|"lee"| DL
```

**Dónde se ejecuta cada elemento y evidencia:**
- [H] Los cinco servicios permanentes corren en Docker (`docker compose ps`, captura `04.png`); `init-kafka` crea los tópicos y termina (`05.png`).
- [H] Los procesos Python corren en el anfitrión con el intérprete `.\venv\Scripts\python.exe` (`09.png`).
- [H] Grafana alcanza PostgreSQL por el nombre del servicio `postgres:5432`, no por `localhost` (`14b.png`).
- [H] El servidor de MLflow registra `artifact_location = /mlruns/1`, y el cliente de Windows escribe el modelo en `C:\mlruns\1\...` (`08_a.png`); el volumen `batch/mlruns` queda vacío. Se registra como hallazgo; **no forma parte de esta mejora**.

**Pendientes:** no se verificaron límites de CPU o memoria asignados a Docker Desktop.

### Vista dinámica · recorrido de un escenario existente

**Escenario:** una muestra de ECG desde el sensor hasta la consulta unificada, con énfasis en la ruta de la Speed Layer.
**Resultado esperado:** la muestra se guarda en el Data Lake, se evalúa en la Speed Layer casi de inmediato, se agrega en el siguiente ciclo batch y aparece en `/unified/PACIENTE-100`.

```mermaid
sequenceDiagram
  participant S as "sensor_simulador.py"
  participant K as "Kafka (ecg_raw)"
  participant L as "raw_to_datalake.py"
  participant D as "anomaly_detector.py"
  participant P as "PostgreSQL"
  participant B as "scheduler.py + batch_daily_processor.py"
  participant A as "query_api.py"
  participant U as "Cliente HTTP"
  S->>K: send(payload) cada ~10 ms
  K-->>L: mensaje (earliest)
  L->>L: append a data/datalake/AAAA-MM-DD/raw_ecg.jsonl
  K-->>D: mensaje (latest)
  D->>D: deque[patient_id].append(valor)
  D->>D: model.predict(ventana 1x100)
  D->>P: INSERT cardiac_anomalies + commit (1 por mensaje)
  loop cada 60 s
    B->>L: lee el JSONL completo del día
    B->>P: UPSERT vitals_daily_batch
  end
  U->>A: GET /unified/PACIENTE-100
  A->>P: SELECT vitals_daily_batch (7 días)
  A->>P: SELECT cardiac_anomalies (anomalías de hoy)
  A-->>U: 200 JSON {historical_trend_batch, critical_alerts_today_speed}
```

**Evidencia y resultado observado:**
- [H] `/unified/PACIENTE-100` respondió 200 con ambas secciones llenas (`13.png`, `10a.png`); los cinco procesos se ejecutaron en paralelo (`09.png`).
- [H] **La Speed Layer no siguió el ritmo de entrada.** En `15.png`, entre dos consultas separadas por 26.6 s, `cardiac_anomalies` pasó de 136,974 a 138,742 filas (**≈66 filas/s**) y el último `timestamp` avanzó solo 19.9 s; el atraso respecto a la hora real era de ≈27 min. En el mismo periodo el Data Lake seguía recibiendo datos actuales: 278,767 líneas entre 02:41:06 y 03:32:12 (**≈91 mensajes/s**), según una lectura del archivo hecha por el agente a las 03:32.
- [H] En `11.png`, en el mismo instante, la Speed Layer tenía 24,950 filas y la Batch Layer resumía 60,257 muestras (41 %).

**Pendientes:** no se ha medido qué fracción del tiempo por mensaje corresponde a `model.predict` y cuál a `INSERT` + `commit` (ver sección 5).

## 3. Problema o oportunidad

- **Necesidad concreta:** que la Speed Layer procese los mensajes al menos al mismo ritmo con el que el sensor los produce, para que su vista sea realmente de tiempo real.
- **Evidencia observada:** `anomaly_detector.py` procesó ≈66 filas/s frente a ≈91 mensajes/s producidos (`15.png`). El atraso crece mientras el sensor está activo (≈27 min tras ~50 min de ejecución) y Grafana deja de mostrar datos en "Last 5 minutes" (`14.png`). Entorno: Windows 10.0.26300, Python 3.12.10, PostgreSQL 15 en Docker.
- **A quién o qué beneficia:** a quien consulta `/realtime`, `/unified` o el tablero de Grafana (personal clínico simulado). Atributo de calidad: **rendimiento / latencia** de la Speed Layer.
- **Por qué importa para este proyecto:** la razón de ser de la Speed Layer en Lambda es la inmediatez. Si acumula minutos de atraso, el *merge* de `/unified` combina datos batch completos con alertas desactualizadas.
- **Tipo:** funcionalidad / rendimiento (observabilidad del atraso como parte de la comprobación).

## 4. Propuesta de mejora pequeña

**Micro-lotes en la Speed Layer.** El detector leerá de Kafka en grupos pequeños y procesará cada grupo con una predicción y una escritura.

- **Qué sí se cambiará:**
  - En `streaming/anomaly_detector.py`, el ciclo `for message in consumer` se sustituye por `consumer.poll(timeout_ms=…, max_records=…)`.
  - Se agrupan hasta **N = 200 mensajes** o **0.5 s**, lo que ocurra primero. Ambos valores se pueden configurar con variables de entorno y tienen esos valores por defecto.
  - Cada mensaje sigue actualizando la ventana deslizante de su paciente en el mismo orden. Las ventanas llenas del grupo se evalúan con **una** llamada a `model.predict` (matriz k×100).
  - Las filas resultantes se guardan con **un** `INSERT` múltiple (`psycopg2.extras.execute_values`) y **un** `commit`.
  - Se separa en funciones puras la construcción de ventanas para poder probarla sin Kafka ni PostgreSQL.
  - Se agrega `tests/test_speed_batching.py` (con `unittest`, de la biblioteca estándar).
- **Qué queda fuera:**
  - El modelo, `WINDOW_SIZE`, `train_model.py`, el esquema de `cardiac_anomalies` y la política `latest`.
  - La API, Grafana, la capa batch y el Data Lake.
  - La versión de las dependencias (mejora A) y la ubicación de los artefactos de MLflow (mejora B), que se registran como hallazgos sin resolver.
  - Paralelizar con hilos o procesos, y agregar servicios.
- **Archivos o componentes que podrían cambiar:** `streaming/anomaly_detector.py`, `tests/test_speed_batching.py` (nuevo) y, de forma opcional, `.env.example` para documentar las dos variables nuevas.
- **Interfaces, formatos o responsabilidades que se deben conservar:**
  - El tópico `ecg_raw`, el formato JSON del mensaje y `auto_offset_reset='latest'`.
  - Una fila en `cardiac_anomalies (patient_id, timestamp, ecg_value, is_anomaly)` por cada mensaje con ventana llena, con el mismo resultado de predicción que la versión actual.
  - La línea `🚨 ANOMALÍA DETECTADA | Paciente: … | Valor: …`, que `main_launcher.py` usa para contar anomalías.
  - La carga del modelo desde MLflow.
- **Efecto previsto en la vista estática:** los componentes y las relaciones no cambian. Dentro de `anomaly_detector.py` aparecen funciones auxiliares, y se agrega el módulo de prueba que depende de ellas.
- **Efecto previsto en la vista física:** ninguno. Se usan los mismos nodos, puertos y servicios.
- **Efecto previsto en la vista dinámica:** cambia la secuencia de la Speed Layer. Antes era *mensaje → predict(1×100) → INSERT → commit*; ahora será *poll (≤200 mensajes o 0.5 s) → actualizar ventanas → predict(k×100) → INSERT múltiple → commit*. La latencia de cada muestra puede crecer hasta 0.5 s, a cambio de un rendimiento mayor.
- **Riesgo principal y cómo reducirlo:**
  - *Riesgo 1:* que el resultado deje de ser equivalente (otro orden, ventanas incorrectas o pacientes mezclados). Se reduce con una prueba unitaria que compara contra la lógica de uno en uno con varios pacientes intercalados.
  - *Riesgo 2:* perder hasta un lote si el proceso se interrumpe. Se reduce vaciando el lote pendiente en el `finally` y manteniendo el lote pequeño. La capa batch conserva la verdad completa.

### Criterios de aceptación y comprobación

| Criterio observable | Cómo se comprobará | Entorno requerido | Resultado esperado |
|---|---|---|---|
| Equivalencia del procesamiento | `.\venv\Scripts\python.exe -m unittest tests.test_speed_batching -v` con un modelo y una base de datos falsos, dos pacientes intercalados y lotes de varios tamaños | Windows, venv Python 3.12.10; sin Docker | `OK`: mismas filas, en el mismo orden y con el mismo `is_anomaly` que el procesamiento mensaje por mensaje |
| Rendimiento suficiente | Con T3 iniciado antes que T4 y al menos 5 min de ejecución, correr dos veces, separadas ~60 s, la consulta de `15.png` (`COUNT(*)`, `MAX(timestamp)`, `NOW()`) | Windows + Docker (Kafka 7.4.0, PostgreSQL 15) | Δfilas/Δt ≥ ~90 filas/s, y el atraso (hora actual − último dato) no crece entre mediciones (diferencia < 5 s) |
| Contratos conservados | `\d cardiac_anomalies` en psql; `GET /unified/PACIENTE-100`; panel Speed Layer de Grafana en "Last 5 minutes" | Windows + Docker | Mismas columnas; respuesta 200 con alertas recientes; la señal se ve en vivo |
| Comportamiento por defecto | Ejecutar el detector sin definir las nuevas variables en `.env` | Windows + Docker | Arranca con 200 / 0.5 s y sin errores |

## 5. Decisión y pendientes

- **Propuesta que acuerda implementar el estudiante:** mejora C, micro-lotes en `streaming/anomaly_detector.py`.
- **Motivo de la elección frente a alternativas:**
  - Se compararon tres hallazgos del despliegue: (A) versiones sin límite en `requirements.txt`, (B) artefactos de MLflow fuera del volumen y (C) el atraso de la Speed Layer.
  - Se eligió C porque afecta directamente el atributo de calidad que justifica la Speed Layer en una Arquitectura Lambda, tiene evidencia medida (≈66 frente a ≈91 mensajes/s) y su alcance se limita a un archivo sin cambiar responsabilidades ni conexiones.
  - B modificaba el despliegue y obligaba a reiniciar el registro de MLflow. Se descartó para mantener un alcance razonable.
- **Pregunta que se resolverá antes de editar código:** ¿qué parte del tiempo por mensaje corresponde a `model.predict` y qué parte a `INSERT` + `commit`? Se medirá con un script temporal que cronometre ambas operaciones por separado. Así se confirma que agrupar ambas es necesario y no solo una de ellas.
- **Siguiente acción concreta para la semana 2:** crear la rama `proyecto_final_AbrahamLopezMoreno`, hacer la medición de la pregunta anterior, presentar el diff del plan e implementar tras su aprobación.
- **Estimación personal de tiempo disponible:** Dos Días.

## 6. Revisión de este avance

- [x] Confirmé rama, commit y cambios que no debo sobrescribir.
- [x] Las vistas describen el sistema actual y tienen evidencia, o señalan claramente lo pendiente.
- [x] El problema está sustentado y no es solamente una idea del agente.
- [x] La propuesta cabe en el tiempo disponible y tiene exclusiones explícitas.
- [x] Sé qué pruebas o comprobaciones usaré.
- [x] Sé qué responsabilidades, interfaces o flujos deben preservarse.
