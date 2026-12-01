# AdTech Data Pipeline on Databricks

**Pipeline diario en Databricks que lleva 165.000 impresiones publicitarias de datos crudos a métricas de negocio, valida su calidad con 12 checks automáticos y responde 8 preguntas de negocio en un dashboard interactivo.**

`Databricks` · `PySpark` · `SQL` · `Delta Lake` · `Unity Catalog` · `Lakeflow Jobs` · `AI/BI Dashboards` · `Databricks Asset Bundles`

<!-- TODO: agregar captura del dashboard -->
<!-- ![Dashboard](docs/dashboard.png) -->

## Hallazgos clave

- **El 92% del gasto se fue en campañas que no generaron ninguna venta** (1.895 campañas, $6.240 sin retorno).
- **ROAS global de 0,88:** por cada dólar invertido vuelven 88 centavos.
- **El pipeline es coherente con el diseño de los datos:** CTR medido 1,99% (esperado ≈ 2%) y CVR 8,04% (esperado ≈ 8%).

## Qué hace

```mermaid
flowchart LR
    G[Generador<br/>JSONL diario] --> B[Bronze<br/>datos crudos<br/>COPY INTO]
    B --> S[Silver<br/>limpio y deduplicado<br/>MERGE]
    S --> Au[Gold<br/>8 preguntas de negocio<br/>INSERT OVERWRITE]
    Au --> Q{07 Controles<br/>12 checks}
    Q -->|todos pasan| D[Dashboard AI/BI]
    Q -->|alguno falla| F[Job FAILED]
```

- **Automatizado:** un job Lakeflow corre la cadena completa todos los días a las 06:00 UTC y procesa el día anterior.
- **La calidad corta el pipeline:** si uno de los 12 checks falla, el job falla. Un run en verde prueba que los datos están bien, no solo que el código corrió.
- **Idempotente:** cualquier notebook se puede re-ejecutar sin duplicar datos.
- **Esquema fijo en silver y gold:** el contrato de columnas se define una sola vez; el pipeline nunca ejecuta DDL.

## Preguntas de negocio que responde

| # | Pregunta | Tabla gold |
|---|---|---|
| 1 | ¿Qué industria concentra más presupuesto y en qué canal? | `q1_presupuesto_por_industria_canal` |
| 2 | ¿Qué % del presupuesto ya gastó cada campaña? | `q2_presupuesto_usado_por_campana` |
| 3 | ¿Qué canal tiene mejor CTR? | `q3_ctr_por_canal` |
| 4 | ¿Cuánto cuesta cada conversión (CPA)? | `q4_cpa_por_canal` |
| 5 | ¿Dónde se pierde más gente en el embudo? | `q5_embudo_por_canal` |
| 6 | ¿Qué industrias recuperan más por dólar invertido (ROAS)? | `q6_roas_por_industria` |
| 7 | ¿Qué campañas gastan sin convertir? | `q7_campanas_sin_conversiones` |
| 8 | ¿Qué países convierten mejor y dónde sale más barato? | `q8_paises_mejor_conversion` |

## Cómo correrlo

1. Ejecutar `create-catalog-schema` **una sola vez**: crea el catálogo `dev`, los schemas y todas las tablas.
2. Ejecutar el pipeline en orden: `02 → 03 → 04 → 05 → 06 → 07`, o dejar que lo haga el job `tp-integrador-pipeline`.
3. El job está exportado como código en `resources/tp_integrador_pipeline.job.yml` (con `databricks.yml` y `src/`), así que se puede re-desplegar con `databricks bundle deploy`.

## Estructura

| Archivo | Qué hace | Capa |
|---|---|---|
| `create-catalog-schema` | Catálogo, schemas y tablas (DDL, una sola vez) | — |
| `00_ads_data_generator` | Genera los datos sintéticos (JSONL) | — |
| `02_ingesta_bronze_ads` | Ingesta incremental de archivos crudos | `dev.bronze_ads` |
| `03_silver_dimensiones` | Limpia y deduplica advertisers, campaigns y ads | `dev.silver_ads` |
| `04_silver_eventos` | Limpia impressions, clicks y conversions | `dev.silver_ads` |
| `05_gold_preguntas_1_5` | Tabla de atribución + preguntas 1 a 5 | `dev.gold_ads` |
| `06_gold_preguntas_6_8` | Preguntas 6 a 8 | `dev.gold_ads` |
| `07_controles` | 12 checks de calidad; si uno falla, el run falla | `dev.gold_ads` |
| `Campañas AdTech.lvdash.json` | Dashboard AI/BI (solo SELECTs sobre gold) | — |

<details>
<summary><strong>Detalles técnicos: decisiones de diseño</strong></summary>

### El dominio

Se usaron las 6 tablas del dataset porque juntas forman el embudo publicitario completo:

- **3 dimensiones:** `advertisers` (quiénes invierten) → `campaigns` (cuánto y dónde) → `ads` (qué creatividad).
- **3 eventos:** `impressions` (se mostró) → `clicks` (se hizo clic) → `conversions` (se vendió).

Cada tabla se une con la anterior por una clave natural (`advertiser_id`, `campaign_id`, `ad_id`, `impression_id`, `click_id`).

### Decisiones

1. **`event_key = xxhash64(campos)` en silver eventos.** Los ids de eventos no son únicos: el generador reinicia el contador en cada archivo, y entre octubre y noviembre hay ids repetidos con datos distintos. Deduplicar por `id` perdería 10.000 eventos (probado en la Verificación 3 de `04`). La huella de todos los campos elimina las repeticiones exactas sin pisar eventos distintos.
2. **Tablas puente `clicks_atribuidos` y `conversions_atribuidas` en gold.** Como los ids se repiten, un clic puede apuntar a varias impresiones con ese id. La regla de atribución vive en un solo lugar: la impresión válida más cercana en el tiempo, prefiriendo la anterior al clic. Todas las preguntas gold usan la puente.
3. **Valores $0 → NULL (`budget`, `cost_usd`).** Un presupuesto o costo de $0 es un dato faltante, no un hecho real. Pasarlo a NULL evita falsear promedios sin borrar filas.
4. **Clics huérfanos excluidos; conversiones validadas en cascada.** 16 clics apuntan a una impresión inexistente: sin impresión no hay embudo. Las conversiones se validan contra `silver.clicks`, no contra bronze.
5. **MERGE en silver, INSERT OVERWRITE en gold.** Silver hace upsert. Gold recalcula desde silver en cada corrida: es barato para agregados y siempre consistente.
6. **COPY INTO en bronze.** Registra qué archivos ya cargó y los saltea en las corridas siguientes.
7. **DDL separado del pipeline.** Silver y gold son capas de consumo: su contrato de columnas y tipos se define en un solo lugar (`create-catalog-schema`). Si una query deja de producir una columna del contrato, falla en vez de cambiar la tabla en silencio.
8. **Calidad como parte del pipeline.** `07_controles` corre como última tarea del job: freshness del día anterior, unicidad de `event_key`, integridad referencial en cascada, consistencia de gasto silver vs gold y rangos de negocio. Deja un log auditable en `control_calidad` y rompe la corrida si algo falla.

### Idempotencia y control de ejecuciones

- **Bronze:** incremental por archivo (COPY INTO).
- **Silver:** MERGE upsert; re-ejecutar actualiza, no duplica.
- **Gold:** INSERT OVERWRITE sobre tablas con esquema fijo.
- **Historial:** cada notebook registra su corrida en `dev.gold_ads.control_ejecuciones` (append-only).
- **Primera corrida del job:** 2026-12-01, SUCCESS en las 5 tareas (~4 min); 12/12 checks PASS.

### Reglas de limpieza

El resumen (tabla/columna → regla → justificación) está al inicio de `03_silver_dimensiones`. Las verificaciones de cada regla están al final de `03` y `04`.

### Datos

Datos sintéticos generados con Faker: 30 días de octubre 2026 + 2 días de noviembre + 1 día nuevo por cada corrida del job. Al 2026-12-01: 165.000 impresiones · 3.283 clics · 264 conversiones.

### Dashboard

Dos páginas (preguntas 1–5 y 6–8) con KPIs globales, filtros por canal, industria y país, y bookmarks para la demo. Consume solo tablas gold con SELECTs: no recalcula ninguna métrica. Los KPIs globales no responden a los filtros porque las impresiones no tienen canal ni industria.

</details>
