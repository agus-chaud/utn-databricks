# TP Integrador — Pipeline de datos publicitarios (AdTech)

## Por qué estas tablas

El dominio elegido es **publicidad digital (AdTech)**. Se usaron las **6 tablas** del dataset porque juntas forman el **embudo publicitario completo** :

* **3 dimensiones**: `advertisers` (quiénes invierten) → `campaigns` (cuánto y dónde) → `ads` (qué creatividad)
* **3 eventos (hechos)**: `impressions` (se mostró) → `clicks` (se hizo clic) → `conversions` (se vendió)

Cada tabla se une con la anterior por una clave natural (`advertiser_id`, `campaign_id`, `ad_id`, `impression_id`, `click_id`), para poder responder **cualquier pregunta de negocio.**.

## Qué preguntas de negocio se responden 

| # | Pregunta | Notebook | Tabla gold |
|---|---|---|---|
| 1 | ¿Qué industria concentra más presupuesto y en qué canal? | 05 | `q1_presupuesto_por_industria_canal` |
| 2 | ¿Qué % del presupuesto ya gastó cada campaña? | 05 | `q2_presupuesto_usado_por_campana` |
| 3 | ¿Qué canal tiene mejor CTR? | 05 | `q3_ctr_por_canal` |
| 4 | ¿Cuánto cuesta cada conversión (CPA)? | 05 | `q4_cpa_por_canal` |
| 5 | ¿Dónde se pierde más gente en el embudo? | 05 | `q5_embudo_por_canal` |
| 6 | ¿Qué industrias recuperan más por dólar invertido (ROAS)? | 06 | `q6_roas_por_industria` |
| 7 | ¿Qué campañas gastan sin convertir? | 06 | `q7_campanas_sin_conversiones` |
| 8 | ¿Qué países convierten mejor y dónde sale más barato? | 06 | `q8_paises_mejor_conversion` |

## Arquitectura medallion y orden de ejecución

```
create-catalog-schema → catálogo dev + schemas + TODAS las tablas, UNA sola vez:
        │               bronze (vacías) · silver y gold (esquema FIJO, contrato de la capa)
        ▼
00_ads_data_generator (genera JSONL)     [referenciado con %run]
        │
        ▼
02_ingesta_bronze_ads   →  schema dev.bronze_ads   (datos crudos tal cual llegan)
        │
        ▼
03_silver_dimensiones   →  schema dev.silver_ads   (dimensiones limpias y deduplicadas)
04_silver_eventos        →  schema dev.silver_ads   (eventos limpios, con event_key)
        │
        ▼
05_gold_preguntas_1_5   →  schema dev.gold_ads     (tabla puente + Q1-Q5 + gráficos)
06_gold_preguntas_6_8    →  schema dev.gold_ads     (Q6-Q8 + gráficos)
07_controles             →  12 checks de calidad de datos: si uno falla, el run queda FAILED
        │  automatizado por el job Lakeflow tp-integrador-pipeline:
        ▼  cadena 02→07, schedule diario 06:00 UTC (cron 0 0 6 * * ?)
AdTech TP Integrador.lvdash.json → dashboard AI/BI publicado (consume gold, solo SELECTs)
```

**Naming de schemas:** `dev.bronze_ads` / `dev.silver_ads` / `dev.gold_ads` — capa (bronze/silver/gold) + dominio (`ads`). Cada capa sube el nivel de calidad: bronze = fidelidad al origen; silver = limpio, único y tipado; gold = agregados que responden negocio.

**Cómo correr de cero:** 1) `create-catalog-schema` UNA vez (crea catálogo, schemas y todas las tablas: bronze vacías, silver/gold con esquema fijo); 2) ejecutar el pipeline EN ORDEN (02 → 03 → 04 → 05 → 06 → 07 controles de calidad). Todas son **idempotentes**: se pueden re-ejecutar sin duplicar datos (ver la sección de idempotencia). Ninguna notebook del pipeline ejecuta DDL. 3) O dejar que el job `tp-integrador-pipeline` lo haga: corre la cadena completa todos los días a las 06:00 UTC y procesa el día anterior (widgets de 02 vacíos). Su configuración está exportada como YAML en `resources/tp_integrador_pipeline.job.yml` (más `databricks.yml` y `src/` en la carpeta del TP).

## Decisiones de diseño (el porqué, sin leer código)

1. **`event_key = xxhash64(campos)` (silver eventos).** Los ids de eventos NO son únicos: el generador reinicia el contador en cada archivo, y entre octubre y noviembre hay ids repetidos con datos distintos. Si se deduplicara por `id` se perderían 10.000 eventos (probado en la Verificación 3 de 04). La huella digital de todos los campos resuelve deduplicar repeticiones exactas sin pisar eventos distintos.

2. **Tabla puente `clicks_atribuidos` + `conversions_atribuidas` (gold).** Como los ids se repiten, un clic puede apuntar a varias impresiones "con ese id". La regla de atribución (una sola vez, en un solo lugar): la impresión válida más cercana en el tiempo, prefiriendo la anterior al clic. Todas las preguntas gold joinean contra la puente para no duplicar logica.

3. **Valores $0 → NULL (budget, cost_usd).** Un presupuesto o costo de $0 no es un hecho real sino un un dato faltante . Se transforman a NULL para no falsear promedios pero tampoco tener que borrar filas.

4. **Clics huérfanos excluidos; conversiones validadas en cascada.** 16 clics apuntan a una impresión inexistente: sin impresión no hay embudo. Las conversiones se validan contra silver.clicks, no bronze.

5. **MERGE en silver, INSERT OVERWRITE en gold (tablas pre-creadas).** Silver hace upsert (inserta lo nuevo, actualiza lo existente). Gold recalcula desde silver cada vez: es full reload, barato para agregados y siempre consistente.

6. **COPY INTO en bronze = incremental.** Registra qué archivos ya cargó y los salta en corridas siguientes.

7. **DDL separado del pipeline: esquema FIJO en silver y gold.** Silver y gold son capas estandarizadas de consumo (analistas y científicos hacen SELECT sobre ellas): su contrato de columnas y tipos se define de antemano, en un solo lugar (`create-catalog-schema`), y no surge dinámicamente en cada corrida. Las notebooks del pipeline solo escriben datos — MERGE en silver, INSERT OVERWRITE en gold — y nunca ejecutan DDL. Un esquema que mutara solo rompería los flujos de trabajo de los consumidores; con esquema fijo, una query que deje de producir una columna del contrato FALLA en vez de mutar la tabla silenciosamente.

8. **Calidad de datos como parte del pipeline (07_controles).** La calidad no es algo que alguien revisa a mano después: es un **ejecutable** que corre como última tarea del job. 12 checks (freshness del día anterior, unicidad de event_key, integridad referencial en cascada, consistencia de gasto silver vs gold, rangos de negocio) que dejan log auditable en `control_calidad` y **rompen la corrida** (raise → run FAILED) si alguno falla. Un job verde así prueba que los datos están bien, no solo que el código corrió.

## Idempotencia, incrementalidad y control de ejecuciones

* **Bronze (02):** incremental por archivo (COPY INTO).
* **Silver (03, 04):** MERGE upsert — re-ejecutar actualiza, no duplica.
* **Gold (05, 06):** INSERT OVERWRITE sobre tablas pre-creadas con esquema fijo — re-ejecutar recalcula lo mismo.
* **Control de ejecución:** cada notebook registra su corrida en `dev.gold_ads.control_ejecuciones` (notebook, timestamp, volúmenes). Es append-only a propósito: es el historial de corridas, y evidencia que ninguna re-ejecución duplicó datos.
* **Automatización (job Lakeflow):** `tp-integrador-pipeline` encadena 02→07 — la última tarea, `07_controles`, ejecuta los checks de calidad y rompe el run si alguno falla — y corre diario a las 06:00 UTC; cada corrida agrega el día anterior sin duplicar nada (MERGE en silver, INSERT OVERWRITE en gold). Primera corrida de prueba: 2026-12-01, SUCCESS en las 5 tareas (~4 min); 07_controles verificada aparte: 12/12 checks PASS.

## Reglas de limpieza — dónde verlas

El resumen consolidado (tabla/columna → regla → justificación) está al inicio de `03_silver_dimensiones`, y cada celda de transformación documenta sus reglas con el porqué. Las verificaciones de que cada regla se cumplió están al final de 03 y 04.

## Datasets

* Datos sintéticos generados con Faker: **30 días** (2026-10-01 a 2026-10-30) + 2 días de noviembre aislados + **1 día nuevo por corrida del job** (automatizado desde 2026-12-01): al 2026-12-01 son 165.000 impresiones · 3.283 clics · 264 conversiones, y suma un día por corrida.
* Diseño del generador: CTR ≈ 2%, CVR clic→conversión ≈ 8%. El gold midio CTR global 1,99% y CVR 8,04%. el pipeline es coherente .

## Dashboard interactivo (AI/BI)

El dashboard **AdTech TP Integrador** consume las tablas gold de los notebooks 05 y 06 **solo con SELECTs**: no recalcula ninguna métrica, todo número sale de `dev.gold_ads` (y de `dev.silver_ads.impressions` para la serie diaria).

* **Link:** https://dbc-059b48d5-e7d1.cloud.databricks.com/dashboardsv3/01f1e80244e017d5bbf9ca88ab5e1c95/published?o=7474649384340028&f_filtros_globales%7Ecanal_filtro=_all_&f_filtros_globales%7Epais_filtro=_all_

* **Página "Preguntas 1 a 5":** fila de KPIs globales (gasto $6.778,82 · ingresos $5.975,36 · CTR 1,99% · CVR 8,04% · ROAS 0,88 — al 2026-12-01; con el job diario corriendo se actualizan solos), P1 presupuesto por industria apilado por canal, P2 top 10 campañas por % gastado, P3 CTR por canal con línea de referencia global (1,99%), P4 CPA por canal con línea global ($25,68), P5 embudo por canal (barras agrupadas: impresión→clic vs clic→conversión) y serie diaria de impresiones de octubre.
* **Página "Preguntas 6 a 8":** counters de Q7 (1.895 campañas sin conversiones · $6.240,66 · 92,1% del gasto — al 2026-12-01), P6 ROAS por industria con línea de ROAS global (0,88), P7 top quemadoras y gasto sin retorno por canal, P8 top países por tasa de conversión, CPA más barato (top 10) y tabla de detalle de 195 países.
* **Filtros globales** multi-select: canal, industria y país. **Bookmarks** predefinidos "Solo Search" y "Gaming (industria top)" para la demo.

 los KPIs globales no responden a los filtros porque las impresiones no tienen canal ni industria.
