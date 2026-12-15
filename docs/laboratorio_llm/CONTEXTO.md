# Contexto del laboratorio Lambda

Generado a partir de `plantillas/CONTEXTO.inicial.md` con datos observados. Lo no confirmado se marca como `PENDIENTE`.

## Proyecto y entorno

| Dato | Valor confirmado |
|---|---|
| Repositorio, rama y commit evaluado | Fork `Masutaren/lambda-architecture_AS2026` · `master` · `a2ca3352d23c54177fd803e36bf2fa8d7bb72abf`. Rama de trabajo prevista: `proyecto_final_AbrahamLopezMoreno` (`PENDIENTE` de crear por el estudiante) |
| Cambios locales que debemos conservar | Ninguno de contenido: los 22 archivos marcados por `git status` difieren solo en finales de línea (CRLF/LF, `core.autocrlf=false`). Archivos locales ignorados: `.env`, `venv/`, `batch/mlflow.db`, `data/datalake/`, `data/postgres/`; artefactos del modelo en `C:\mlruns` |
| SO y versión; arquitectura CPU | Windows NT 10.0.26300 · AMD64 |
| Terminal y shell | PowerShell 7.6.11 (Windows Terminal) |
| Python, intérprete y entorno virtual | Python 3.12.10 oficial (`%LOCALAPPDATA%\Programs\Python\Python312`) · venv en `.\venv`, invocado sin activar. Ajustes en el venv: pandas 2.3.3 (en lugar de 3.1.2) y mlflow 2.22.5 (en lugar de 3.18.1) |
| Docker/Compose, WSL o VM | Docker 29.9.2 · Compose v5.6.1 · Docker Desktop. Imágenes: cp-kafka/cp-zookeeper 7.4.0, postgres:15, grafana 10.0.0, mlflow:latest (servidor 3.18.1) |
| Capacidad del agente | Claude en la app de escritorio, con la carpeta conectada. Lectura y escritura de archivos comprobadas. Sus comandos corren en una VM Linux, sin acceso a Docker ni a `localhost` del anfitrión. Git solo en lectura, por regla del estudiante |

## Estado actual

- **Funciona:** despliegue completo de la Actividad 1. Los cinco procesos se ejecutaron, `/unified/PACIENTE-100` respondió 200 y Grafana mostró ambas capas. La evidencia está en `ProyectoLambda/Reporte_Actividad1_Lambda.pdf` (fuera del repositorio).
- **Ajustes realizados:** instalación de Python 3.12 oficial; `.env` con credenciales `admin`; pandas y mlflow fijados dentro del venv. No se modificó ningún archivo del repositorio.
- **Pruebas ejecutadas:** las comprobaciones manuales de la Actividad 1 (psql, Data Lake, API, Grafana). Aún no hay pruebas automatizadas.
- **Efectos en las vistas:** ninguno todavía. Las vistas iniciales están en `AVANCE_SABADO.md`.
- **Decisión de mejora:** C, micro-lotes en `streaming/anomaly_detector.py`. Se eligió por el atraso medido de la Speed Layer (≈66 frente a ≈91 mensajes/s).
- **Pendientes o límites:** artefactos de MLflow fuera del volumen (mejora B, fuera de alcance); dependencias sin límite superior (mejora A, fuera de alcance); acentos mal mostrados en la salida de `scheduler.py`; reparto del costo por mensaje entre `predict` e `INSERT`/`commit` sin medir.

## Comandos confirmados

| Acción | Directorio y terminal | Comando | Resultado |
|---|---|---|---|
| Levantar infraestructura | Raíz del repo · PowerShell 7 | `docker compose up -d` | 5 servicios activos |
| Entrenar modelo | Raíz · PowerShell 7 | `.\venv\Scripts\python.exe batch\train_model.py` | `model_ecg` v1 registrado |
| Speed Layer | Raíz · PowerShell 7 · `$env:PYTHONIOENCODING="utf-8"` | `.\venv\Scripts\python.exe streaming\anomaly_detector.py` | Carga v1, detecta anomalías |
| Medir atraso | Raíz · PowerShell 7 | `docker compose exec postgres psql -U admin -d medical_iot -c "SELECT COUNT(*), MAX(timestamp), NOW() AT TIME ZONE 'America/Mexico_City' FROM cardiac_anomalies;"` | ≈66 filas/s; atraso ≈27 min |
| Detener | Raíz · PowerShell 7 | `docker compose stop` | 6 contenedores detenidos |

## Continuación

**Siguiente tarea:** el estudiante crea la rama y hace el commit del avance. Después se mide `predict` frente a `INSERT`/`commit`, se presenta el diff de la mejora C y se espera aprobación.
**Resultado esperado:** rama `proyecto_final_AbrahamLopezMoreno` publicada con `AGENTS.md` y `docs/laboratorio_llm/{CONTEXTO,AVANCE_SABADO}.md`.
**Última actualización:** 2026-12-14 · agente (pendiente de confirmación del estudiante).
