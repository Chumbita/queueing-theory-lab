Objetivo: convertir el simulador en un modelo universal de eventos discretos capaz de representar los 8 sistemas del enunciado y sus combinaciones, corrigiendo los defectos detectados.
Rama: N/A — el directorio no es un repositorio Git (`git rev-parse` falla), por lo que no hay work-unit commits; la verificación se registra en `## Log`.
Test runner: `venv/bin/python -m unittest discover -s tests -v` (stdlib unittest, sin dependencias nuevas).

## Specs

S1. Autorización y alcance. El usuario escribió: «No implementar código hasta que el usuario te lo haga indicado explícitamente en el chat.» y posteriormente «Procedé. Make no mistakes.». La segunda frase autoriza ejecutar el plan de 6 fases presentado en los mensajes anteriores. No se autoriza push, PR ni merge.

S2. Eventos discretos. «Cumplir con este diseño de modelado de eventos discretos ya que simular segundo a segundo los sistemas de cola de espera es invial ya que consumiría demasiado recursos de tiempo y memoria.» El reloj debe avanzar solo entre eventos; está prohibido un bucle por segundo.

S3. Salida garantizada. «Tener cuidado para que la simulación no caíga en un loop infinito. Para ello debes verificar que toda instrucción tenga una salida y no genere un blucle infinito.» Aplica a intervalos de llegada, servicio, trabajo y descanso iguales a cero. Todo evento debe ser manejado o invalidado de forma explícita.

S4. Parámetros generales. «Respetar el cálculo de los parámetros generales de la simulación de teoría de colas como cantidad total de clientes que abandonaron el sistema, cantidad total de clientes procesados, tiempo promedio de servicio, etc, etc.» Se deben informar clientes llegados, atendidos, abandonados, ρ por servidor, L, Lq, W, Wq, λ efectiva, μ efectiva y comprobación de Little.

S5. Coherencia. «Buscar siempre una correcta y coherente ejecucición de los distintos sistemas de colas y el cálculo de los parámetros generales.»

S6. Formato de tabla. Formato exigido: `| Hora actual | Evento 1 | Evento 2 | Evento N | Cantidad de clientes en cola | Estado del servidor |`. «El formato de la hora debe ser HH:MM:SS». «Estado del servidor. Campo binario en donde 1 se utiliza para indicar que el servidor se encuentra atendiendo a un cliente (servidor ocupado) y 0 para indicar que el servidor no se encuentra atendiendo a ningún cliente (servidor desocupado).» Se conserva la representación textual legible del estado porque el proyecto ya la usa, pero el estado binario debe poder derivarse de forma inequívoca.

S7. Subdivisión de columnas. «Hay eventos que se deben sub-divir cuando hay más de una entidad. Por ejemplo cuando el sistema cuenta con N servidores, la columna Hora próximo fin de servicio debe subdividirse en N columnas (S1, S2, ... SN) indicando el instante correspondiente a cada servidor. Esto mismo para Hora de próxima llegada en aquellos sistemas en los que hay N líneas de espera (C1, C2, ..., CN), e igual para el resto de eventos.» En secuencias con cola entre servidores, la columna de clientes en cola se subdivide como `-> S0, S1 -> S2, S2-> SN, ... SN ->`.

S8. Columnas relevantes. «La tabla debe mostrar solo aquellos eventos que involucrados en la simulación. Por ejemplo si un sistema de colas no presenta abandonos de clientes, entonces no debería mostrar la columna Hora del próximo abandono de cliente ya que es irrelevante y esta estária con completamente vacía.»

S9. Universalidad. «no debíamos crear un simulador de sistema de colas por ejercicio, sino crear uno universal de tal manera que sea capaz de simular todas las situaciones de sistemas colas y además soportar combinaciones entre ellos.»

S10. Combinación exigida. «un sistema de colas con un puesto de servicio, con intervalos constantes o aleatorios de tiempo de pausa/descanso del servidor, N clientes (cada uno con un órden de prioridad) intervalos constantes o aleatorios de tiempo de llegada de clientes al sistema e intervalos aleatorios constantes o aleatorios de tiempo de abandono de cada cliente mientras se encuentra en la línea de espera». El número de niveles de prioridad debe ser N, no solo A/B.

S11. Los 8 sistemas del enunciado: simple; con pausa de servidor; con abandono; con clientes prioritarios (N líneas); secuencia sin cola entre servidores; subsistemas independientes; N servidores con una sola línea de espera; secuencia de servidores con cola entre servidores. Cada uno debe configurarse sin codear un simulador nuevo.

S12. Criterios de aceptación derivados del análisis (supuestos explícitos del plan aprobado): `run(420)` termina con `Tiempo simulado 00:07:00`; con subsistemas dedicados y llegadas cada 60 s durante 360 s se registran 12 llegadas, no 63; en tandem con 6 llegadas se registran 6 clientes atendidos, no 9; intervalos cero producen `ValueError` y no cuelgan; una pausa durante el servicio no cuenta como espera ni reduce el tiempo de servicio; ρ de N servidores no supera 100 %; la ejecución con semilla es reproducible.

S13. Restricción de entrega: sin Git no hay commits ni rama; cada tarea se cierra con evidencia de pruebas en `## Log`. No se publica nada.

S14. Reporte del usuario sobre la simulación de la máquina 2: «En toda la simulación se produjeron varios abandonos, pero en las métricas el atributo cantidad de abandonos reporta el valor de 0». Objetivos: «1. Determinar si se trata de un error en el cálculo de la métrica o de la simulación o ambas. 2. Corregir dicha discrepancia. 3. Analizar las demás métricas. 4. Correr las 11 simulaciones (podrías reducir la duración de la simulación) y comprar tanto los valores de la tabla como las métricas de teoría de colas con otra simulación independiente para determinar si existe algún error o discrepancia».

S15. Criterio de corrección: la tabla debe imprimir una fila por evento **efectivo**. Un evento invalidado por generación no debe aparecer como `ABANDON`/`SERVICE_END`/`WORK_END`/`REST_END`. La métrica `abandoned` cuenta solo clientes removidos de una cola por vencimiento de paciencia.

## Tasks

T1 — S1-S12 — Escribir la suite RED y fijar valores esperados — parent inline — done — 15 pruebas, RED por ModuleNotFoundError
T2 — S2,S3,S12 — Núcleo de eventos: reloj, horizonte absoluto-relativo, heap, invalidación y validación de intervalos — parent inline — done — GREEN
T3 — S4,S5,S10 — Modelo unificado: estaciones, servidores, colas, prioridades N, abandono y pausas — parent inline — done — GREEN
T4 — S9,S11,S12 — Topologías y fachada compatible (single, shared, dedicado, tandem, stages, seguridad) — gentle-ai-worker mxrut779-2-65xh — done — re-exports idénticos, 10/10 ejemplos sin errores — sin commit
T5 — S4,S6,S7,S8 — Métricas y tabla dinámica — parent inline — done — GREEN
T6 — S1,S12,S13 — CLI/documentación, suite GREEN y cierre — parent inline — done — verificación final y assess RDD — sin commit
T7 — S14,S15 — Reproducir y corregir las filas ABANDON fantasma + test de regresión — parent inline — done — 17/17 GREEN — sin commit
T8 — S14 — Simulador de referencia independiente y comparación de 11 escenarios (tabla y métricas) — gentle-ai-worker mxs01e8z-1-02hm — done — 11/11 PASS — sin commit
T9 — S14 — Analizar métricas y cerrar con evidencia comparativa — parent inline — done — coherencia Little y cross-check — sin commit

## Log

L1 (verbatim): «Procedé. Make no mistakes.». Autoriza ejecutar el plan de acciones presentado en los dos mensajes anteriores, con las fases 0 a 5 y el orden de prioridad revisado.

L2 (verbatim, restricciones originales del usuario): «No implementar código hasta que el usuario te lo haga indicado explícitamente en el chat.» — «El programa finaliza imprimiendo una tabla con todas las características de la simulación.» — «La tabla debe mostrar solo aquellos eventos que involucrados en la simulación.» — «Cumplir con este diseño de modelado de eventos discretos ya que simular segundo a segundo los sistemas de cola de espera es invial ya que consumiría demasiado recursos de tiempo y memoria.» — «Buscar siempre una correcta y coherente ejecucición de los distintos sistemas de colas y el cálculo de los parámetros generales.»

L3: Evidencia del análisis previo (reproducida con distribuciones deterministas antes de cualquier cambio): `run(420)` informó 00:07:20; `MultiServerDedicated(n=2)` con llegadas cada 60 s en 360 s informó 63 llegados y 8 atendidos; `TandemServers(n=2)` con 6 llegadas informó 9 atendidos; `arrival=service=0` agotó un `timeout` de 3 s; pausa 30/60 con servicio 40 informó `Wq=00:03:00` sin espera real. El mapeo independiente añadió: `duration` es tiempo absoluto, por lo que con `clock=28800` y `run(420)` el bucle no ejecuta; pausas cero también cuelgan; `_handle_abandon` ignora buffers tandem; `queue_entry_time` no se reinicia entre estaciones; `run.py` tiene ejemplos con `security_dist=` y `stage_dists=` que fallan con `TypeError`.

L4: Plan aprobado: Fase 0 contrato de escenarios; Fase 1 núcleo DES; Fase 2 modelo de estado unificado; Fase 3 métricas y tabla; Fase 4 regresión; Fase 5 limpieza. Prioridad: reloj/horizonte, duplicación de llegadas dedicadas, bucles con intervalos cero.

L5: Restricción de entorno verificada: `git rev-parse --show-toplevel` → `fatal: not a git repository`. Sin commits; la evidencia de verificación vive en este documento.

L6: RED observado antes de la implementación: `venv/bin/python -m unittest discover -s tests -v` → `ModuleNotFoundError: No module named 'simulation'`.

L7: Implementación: `simulation.py` (motor genérico con heap ordenado por `(tiempo, tipo, secuencia)`, estaciones con colas por nivel de prioridad, pausa por servidor, abandono por estación, enrutamiento, métricas y tabla dinámica) y `queue_model.py` convertido en fachada declarativa. Correcciones durante GREEN: agregación de colas (`self.queues` es lista, no dict), primera llegada en t=0, acumulación de `sum_wait`/`sum_sojourn`/`sum_service` al salir el cliente, dispatch de la estación destino al enrutar en tandem, nombres de columnas `Fin Trabajo`/`Fin Descanso` y validación de prioridad negativa.

L8: GREEN observado: `venv/bin/python -m unittest discover -s tests -v` → `Ran 15 tests ... OK`. Cubre horizonte exacto, reloj inicial, intervalos cero, subsistemas (12 llegadas), tandem (6 atendidos), abandono en buffer, pausa sin inflar Wq, ρ ≤ 1, tres prioridades, combinación completa, columnas activas, Little y semilla reproducible, `security_dist`, `stage_dists` y `initial_state`.

L9: T4 delegado a `gentle-ai-worker mxrut779-2-65xh` para unificar `model_topology.py` y ejecutar los diez ejemplos de `run.py`; superficie de edición exclusiva: `model_topology.py`.

L10: Worker completado: `model_topology.py` ahora re-exporta las seis clases canónicas de `topology.py` (identidad confirmada) y ya no define clases duplicadas. Los diez ejemplos de `run.py` terminan con exit 0. El ejemplo `10-universal` no imprimía nada porque devolvía `Simulation` en vez de `QueueModel`; corregido en `run.py` para usar `QueueModel(scenario=...)`. Spot check del padre: suite 15/15 OK, `run.py 10-universal` imprime métricas (36 llegados, 25 atendidos, 5 abandonados), identidad de re-exports `True`.

L11: Integración de los diez ejemplos: todos respetan el horizonte exacto y satisfacen la conservación `llegados = atendidos + abandonados + en_sistema` (verificados los diez con`venv/bin/python`). Se ajustó la etiqueta de Little a «referencia» porque con abandonos y horizonte finito λ·W no coincide con L.

L12: RDD (encendido): `gentle_review assess` → `risk: medium`, `nativeRisk: unassessable` (el directorio no es repositorio Git y los archivos están untracked), `plan.writerSelfVerification: true`, `independentVerifier: false`. No se inició revisión nativa porque no estaba debida y el usuario no la pidió. `mem_review list` → 0 observaciones, sin memorias obsoletas.

L13 (verbatim, reporte del usuario): «En toda la simulación se produjeron varios abandonos, pero en las métricas el atributo cantidad de abandonos reporta el valor de 0.» Objetivos verbatim en S14.

L14: Reproducción antes de cualquier correctivo: con `arrival=D(60)`, `service=U(40,60)`, `work=D(300)`, `rest=D(30)`, `abandon=D(180)`, `run(900)` y semillas 1..15, `sum(1 for r in m.rows if r[-1]=='ABANDON')` dio **12** en todas las semillas mientras `metrics['abandoned']` dio **0**. Los 12 instantes (180,240,...,840) coincide exactamente con los eventos de abandono agendados por las 12 primeras piezas, todas atendidas antes de vencer su paciencia. Causa: `Simulation.run()` llama a `_log_state` para todo evento, incluso cuando el manejador lo descarta por generación obsoleta. La métrica es correcta; el registro de la tabla es engañoso.

L15: T7 corregido: los manejadores devuelven `False` cuando descartan un evento por generación obsoleta o por cliente ya no presente en la cola, y `run()` solo llama a `_log_state` cuando el resultado no es `False`. Se agregaron dos pruebas: `test_stale_abandon_events_are_not_logged` (12 filas → 0 con abandono=180 y servicio=10) y `test_real_abandon_events_are_logged_and_counted` (filas ABANDON == métrica > 0 con servicio=240 y paciencia=60). Verificado: `Ran 17 tests ... OK`; corrida de la máquina 2 con semilla 1 y 900 s → 0 filas ABANDON, 0 abandonos, 15 atendidos.

L16: Incidente de superficieDetectado: `run.py` tenía `NameError: name 'Y' is not defined` en `abandonment()` y un ejemplo `11-problem2` no autorizado por el padre. El worker negó haberlo escrito (solo `grep`/`sed` sobre `run.py`); el padre reparó `abandonment()` a su definición original (`arrival=D(20)`, `service=D(240)`, `abandon=D(120)`) y conservó `11-problem2` porque el usuario pidió 11 simulaciones. No se editaron las entregas del worker.

L17: T8 completado: `verification/reference_simulator.py` (motor DES independiente, solo stdlib, sin importar producción) y `verification/crosscheck.py` (11 variantes deterministas de los diez ejemplos más el problema de la máquina 2, con `U` reemplazada por su media entera). Spot check del padre: `venv/bin/python verification/crosscheck.py` → `Summary: 11/11 scenarios PASS`, `exit=0`; se compararon 9 métricas y el multiconjunto de eventos `(tiempo, etiqueta)` en cada escenario. Ejemplo `11-problem2` con horizonte 900 s: 15 llegados, 15 atendidos, 0 abandonos.

L18: Cierre: `venv/bin/python -m unittest discover -s tests` → `Ran 17 tests ... OK`; los 11 ejemplos de `run.py` terminan sin excepciones. `gentle_review assess` → `risk: medium`, `nativeRisk: unassessable` (sin Git, archivos untracked), sin revisión nativa debida. Análisis de métricas del problema de la máquina: λ=0,016667, μ≈0,02004, ρ=83,17 % coincide con λ/μ; Lq=λ·Wq≈0,1578 y L=λ·W≈1,0311, igual al valor informado por Little.
