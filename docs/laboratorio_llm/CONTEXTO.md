# Contexto del laboratorio Lambda

Generado a partir de `plantillas/CONTEXTO.inicial.md` con datos observados. Lo no confirmado se marca como `PENDIENTE`.

## Proyecto y entorno

| Dato | Valor confirmado |
|---|---|
| Repositorio, rama y commit evaluado | Fork `Masutaren/lambda-architecture_AS2026` · rama `proyecto_final_AbrahamLopezMoreno` · inicial `a2ca335` → avance `c7e9c92` → código de la mejora `2ab48e1` |
| Cambios locales que debemos conservar | Ninguno de contenido (las diferencias CRLF/LF se resolvieron con `core.autocrlf=true`). Archivos locales ignorados: `.env`, `venv/`, `batch/mlflow.db`, `data/datalake/`, `data/postgres/`; artefactos del modelo en `C:\mlruns` |
| SO y versión; arquitectura CPU | Windows NT 10.0.26300 · AMD64 |
| Terminal y shell | PowerShell 7.6.11 (Windows Terminal) |
| Python, intérprete y entorno virtual | Python 3.12.10 oficial · venv `.\venv`, invocado sin activarlo · pandas 2.3.3, mlflow 2.22.5, scikit-learn 1.10.0, numpy 2.5.5 |
| Docker/Compose, WSL o VM | Docker 29.9.2 · Compose v5.6.1 · cp-kafka/cp-zookeeper 7.4.0, postgres:15, grafana 10.0.0, servidor MLflow 3.18.1 |
| Capacidad del agente | Claude, en la app de escritorio, con la carpeta conectada. Lee y escribe archivos y corre pruebas unitarias en su propia VM Linux. No alcanza Docker ni `localhost` del anfitrión. Git solo en modo lectura |

## Estado actual

- **Funciona:** la mejora C (micro-lotes en la Speed Layer) está implementada y probada en Windows. El detector procesa ≈91 filas/s con un atraso de 0.02 s (antes: ≈66 filas/s y un atraso de ≈27 min que seguía creciendo).
- **Ajustes realizados:** `streaming/anomaly_detector.py` (`poll`, `build_windows`, `evaluate_batch`, `save_batch`), `tests/test_speed_batching.py` y `.env.example`. Detalle en `REPORTE_INDIVIDUAL.md`, sección 5.1.
- **Pruebas ejecutadas:** `.\venv\Scripts\python.exe -m unittest tests.test_speed_batching -v` → 9 OK; medición de atraso antes y después; esquema de la tabla; `/unified`; Grafana. Evidencias en `docs/laboratorio_llm/evidencias/`.
- **Efectos en las vistas:** estática, con funciones internas nuevas en el detector y el módulo de prueba; física, sin cambios; dinámica, con `poll` por lote → `predict(k×100)` → un `INSERT` y un `commit`.
- **Decisión de mejora:** C, elegida por el estudiante a partir del atraso medido; se redujo el alcance desde B+C.
- **Pendientes o límites:** no se probaron varios pacientes simultáneos en integración, una falla de la BD durante un lote, una ejecución larga ni la GUI. Siguen abiertos los hallazgos A (versiones sin límite superior) y B (artefactos de MLflow en `C:\mlruns`).

## Comandos confirmados

| Acción | Directorio y terminal | Comando | Resultado |
|---|---|---|---|
| Pruebas unitarias | Raíz · PowerShell 7 | `.\venv\Scripts\python.exe -m unittest tests.test_speed_batching -v` | 9 OK en 1.868 s |
| Infraestructura | Raíz · PowerShell 7 | `docker compose start` / `docker compose stop` | 5 servicios activos / 6 contenedores detenidos |
| Speed Layer | Raíz · PowerShell 7 · `$env:PYTHONIOENCODING="utf-8"` | `.\venv\Scripts\python.exe streaming\anomaly_detector.py` | Micro-lotes de 200 / 500 ms |
| Medir atraso | Raíz · PowerShell 7 | `docker compose exec postgres psql -U admin -d medical_iot -c $q` (consulta en la sección 5.2 del reporte) | ≈91 filas/s; atraso 0.02 s |

## Continuación

**Siguiente tarea:** el estudiante revisa `REPORTE_INDIVIDUAL.md` (secciones 6, 7 y 9) y hace el commit y el push de la documentación sobre `2ab48e1`.
**Resultado esperado:** la rama `proyecto_final_AbrahamLopezMoreno` en GitHub con el código, las pruebas, las evidencias y `REPORTE_INDIVIDUAL.md`.
**Última actualización:** 2026-12-14 · agente (pendiente de confirmación del estudiante).
