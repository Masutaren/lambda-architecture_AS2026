# Acuerdos para el laboratorio con agentes

Basado en `plantillas/AGENTS.inicial.md` del kit de la materia. El repositorio no tenía un `AGENTS.md` previo.

## Contexto

Lee `docs/laboratorio_llm/CONTEXTO.md` al comenzar. Comprueba directorio, rama, commit y cambios existentes. Examina código y configuración antes de afirmar qué hace el sistema. Si falta información, identifícala como pendiente.

## Trabajo

- Realiza la tarea solicitada y conserva los cambios previos del estudiante.
- Usa el intérprete, terminal y entorno confirmados para el proyecto: `.\venv\Scripts\python.exe` (Python 3.12.10) en PowerShell 7, desde la raíz del repositorio.
- Explica el propósito del cambio, revisa el diff y ejecuta una comprobación pertinente.
- Distingue resultado esperado, resultado observado e hipótesis.
- Si una prueba no se ejecutó, decláralo. No inventes mediciones ni compatibilidad.
- Resuelve problemas de ejecución con cambios acotados; evita reinstalaciones o actualizaciones masivas sin evidencia.
- Antes de modificar código, presenta el plan, el alcance, los archivos afectados y el efecto previsto en las vistas estática, física y dinámica. Espera confirmación del estudiante.
- Conserva responsabilidades, interfaces, contratos y flujos existentes salvo que la mejora acordada autorice explícitamente el cambio. No afirmes que una arquitectura se preservó sin comprobarlo.
- No publiques secretos ni hagas push, borrados de datos o cambios globales sin que se solicite esa acción.

## Git (regla del estudiante)

- El agente **no** modifica nada dentro de `.git` ni ejecuta comandos de escritura de Git (`add`, `commit`, `push`, `switch`, `checkout`, `branch`, `merge`, `reset`, etc.).
- El agente solo puede consultar Git en modo lectura. Cuando se requiera una acción de Git, entrega los comandos exactos de PowerShell para que el estudiante los ejecute.
- El agente no se agrega como coautor ni colaborador en commits ni en archivos de configuración.

## Documentación

Mantén en `docs/laboratorio_llm/` las vistas estática, física y dinámica de la arquitectura observada y final, las pruebas y la propuesta. El estudiante completa además su `REPORTE_INDIVIDUAL.md`. Genera documentos a partir del código y de resultados reales. No atribuyas decisiones o aprendizajes al estudiante sin su confirmación.

Al cerrar una sesión, actualiza `CONTEXTO.md` con el estado, los comandos que funcionaron, los límites y la siguiente tarea concreta. Mantenlo breve; no copies toda la conversación.
