# ETL de datos abiertos de Chile: CMF y CNE

Procesos ETL en Python y orquestados con Apache Airflow, que consumen las APIs públicas de la
[Comisión para el Mercado Financiero (CMF)](https://www.cmfchile.cl) y de la
[Comisión Nacional de Energía (CNE)](https://api.cne.cl). Los datos se cargan en PostgreSQL y se usan para
calcular 6 indicadores de gestión en SQL.

Proyecto de la Evaluación 2 de INF-522, Ingeniería Civil Informática.

## Qué responde
- ¿Cómo evolucionan la rentabilidad y la solvencia de Banco de Chile, BancoEstado, BCI, Banco BICE y Santander entre 2020 y 2025?
- ¿Cómo avanza la transición eléctrica, cuánto depende Chile de los combustibles importados y qué tan dispersos son sus precios?
- ¿Se relaciona la evolución de los bancos con el contexto energético?

## Arquitectura

```mermaid
flowchart LR
    CNE[API CNE] --> E1[etl_cne]
    CMF[API CMF] --> E2[etl_cmf_indicadores]
    E1 --> R[raw]
    R --> S[staging]
    S --> D[dw]
    E2 --> P[public.cmf_ind_*]
    P --> I[indicadores_gestion]
    D --> I
    I --> D2[dw.fact_finanzas_banco]
    I --> M[mart]
    E1 -. dispara .-> I
    E1 -. registra .-> A[audit.etl_audit]
    E2 -. registra .-> A
    I -. registra .-> A
```

| Tecnología | Uso |
|---|---|
| Python, pandas, requests y SQLAlchemy | Extracción y transformación |
| Apache Airflow 3.3.2 con CeleryExecutor | Orquestación |
| PostgreSQL | Destino de los datos, con los esquemas `raw`, `staging`, `dw`, `mart` y `audit` |
| Docker Compose | Entorno de ejecución |

## DAGs

| DAG | Qué hace | Programación |
|---|---|---|
| `etl_cne` | Lleva 12 fuentes de la CNE a `raw`, y las que alimentan el modelo a `staging` y `dw` | Diario, 09:00 UTC (06:00 de Chile en horario de verano) |
| `etl_cmf_indicadores` | Lleva balances y resultados de 5 bancos a `public.cmf_ind_*` | Día 10 de cada mes, 09:00 UTC |
| `indicadores_gestion` | Calcula los KPIs en SQL y la relación entre CNE y CMF | Se dispara al terminar la carga de `dw` en `etl_cne` |

### Si falla una fuente
Una fuente que falla no detiene a las demás:

1. La tarea reintenta 2 veces, con espera creciente desde 30 s.
2. Si sigue fallando, queda en rojo y se registra en `audit.etl_audit`.
3. Las demás fuentes y los indicadores continúan, y la fuente con falla conserva su último dato válido.
4. `resumen_ejecucion` marca el run como fallido para que el error no pase inadvertido.

Adecuación de capital de la CMF es la excepción: no se usa en los indicadores, así que se omite con registro y sin fallar.

## Indicadores

| Indicador | Fórmula | Fuente | Periodicidad | Verde | Rojo |
|---|---|---|---|---|---|
| ROA | Utilidad / Activos × 100 | CMF | Anual | ≥ 1 % | < 0,5 % |
| ROE | Utilidad / Patrimonio × 100 | CMF | Anual | ≥ 12 % | < 8 % |
| Apalancamiento | Pasivos / Patrimonio | CMF | Anual | ≤ 11 veces | > 14 veces |
| % ERNC de la capacidad | MW ERNC acumulados / MW totales acumulados × 100 | CNE | Anual | ≥ 50 % | < 30 % |
| Cobertura exportadora | Exportaciones / Importaciones × 100 | CNE | Anual | ≥ 5 % | < 2 % |
| CV de precios | Desviación estándar / Promedio × 100, por combustible | CNE | Diaria | ≤ 5 % | > 10 % |

Las metas de los indicadores de la CNE son una propuesta del proyecto, no metas oficiales.

La relación entre ambas APIs se calcula por año, con correlaciones de Pearson y Spearman y un valor q de Benjamini-Hochberg.
Son asociaciones exploratorias: con pocos años de datos, no demuestran causalidad.

## Puesta en marcha

### Requisitos
- Docker y Docker Compose.
- Una base PostgreSQL accesible desde los contenedores.
- Una clave de la API de la CMF.
- Una cuenta registrada en [api.cne.cl](https://api.cne.cl/register).

### Pasos
1. Clona el repositorio y crea tu archivo de configuración:
   ```bash
   cp .env.example .env
   ```
2. Completa los valores de `.env`. Si alguno lleva `$`, ponlo entre comillas simples.
3. Levanta los contenedores:
   ```bash
   docker compose up -d --build
   ```
4. Entra a http://localhost:8080. El usuario y la contraseña predeterminados están en `docker-compose.yaml`.
5. Activa los 3 DAGs y ejecuta `etl_cmf_indicadores`. Cuando termine, ejecuta `etl_cne`, que dispara `indicadores_gestion`.

La tarea `aplicar_ddl` crea los esquemas y tablas, así que no hace falta ejecutar el DDL a mano. Si cambias `.env`, recrea los contenedores con `docker compose up -d`.

### Variables de entorno

| Variable | Uso |
|---|---|
| `AIRFLOW_UID` | Usuario de los contenedores de Airflow |
| `API_KEY` | Clave de la API de la CMF |
| `DATABASE_URL` | Conexión a la base PostgreSQL de destino |
| `CNE_EMAIL` | Correo de la cuenta de la API de la CNE |
| `CNE_PASSWORD` | Contraseña de esa cuenta |

## Probar una falla controlada
En Airflow, abre el DAG, presiona **Trigger** y escribe solo el nombre de la fuente en el campo `fuente_falla`:

| DAG | Valor de ejemplo |
|---|---|
| `etl_cne` | `ventas` |
| `etl_cmf_indicadores` | `balances_001_2020` |

No pegues una URL ni un JSON en ese campo: si el valor no coincide con una fuente, el DAG corre normalmente.

La fuente usará una URL incorrecta y fallará tras 3 intentos, mientras las demás continúan. Para recuperarte, ejecuta el DAG con el campo vacío. Para revisar el registro:

```sql
SELECT dag_id, task_id, intento, fuente, estado, mensaje
FROM audit.etl_audit
WHERE estado <> 'success'
ORDER BY inicio DESC;
```

## Recargar un rango de años
En `etl_cne`, presiona **Trigger** y completa `anio_desde` y `anio_hasta`. Los hechos de ese rango se reemplazan en `dw` sin duplicar registros.

Los precios de estaciones no se pueden recargar hacia atrás, porque la API solo entrega el valor vigente. Por eso, `dw` guarda una foto diaria.

## Pruebas
Las pruebas unitarias cubren el cliente y las transformaciones de la CNE, además de las correlaciones. Usan datos simulados y se ejecutan en el worker:

```bash
docker cp tests/test_cne.py airflow-docker-airflow-worker-1:/tmp/test_cne.py
```

```bash
docker exec -e PYTHONPATH=/opt/airflow/dags airflow-docker-airflow-worker-1 python /tmp/test_cne.py
```

El nombre del contenedor depende de la carpeta donde clonaste el proyecto. Puedes comprobarlo con `docker ps`.

## Estructura

```text
dags/
├── etl_cne.py                  DAG ETL de la CNE
├── etl_cmf_indicadores.py      DAG ETL de la CMF
├── indicadores_gestion.py      DAG de indicadores
├── cne_cliente.py              Login, token, paginación y errores de la API de la CNE
├── transform_cne.py            Limpieza y validaciones de la CNE
├── indicadores.py              Cuentas contables de la CMF
├── indicadores_cne.py          Correlaciones entre CNE y CMF
├── etl_comun.py                Conexión, ejecución de SQL y auditoría
├── endpoints_cne.py            Endpoints de la CNE
├── endpoints_indicadores.py    Endpoints de la CMF
└── sql/
    ├── ddl.sql                 Esquemas, tablas y vistas
    ├── dw_cne.sql              Carga idempotente de staging a dw
    └── mart_kpis.sql           Cálculo de los KPIs
tests/
└── test_cne.py                 Pruebas unitarias
docs/                           Informe, capturas y scripts que los generan
```

## Limitaciones
- La CMF carga en `public`, sin capas `raw` ni `staging` ni validación previa de la API. Sus datos entran al modelo desde `dw`.
- La configuración usa variables de entorno, no Connections ni Variables de Airflow.
- `indicadores_gestion` se dispara con la carga de la CNE, no con la de la CMF.
- La generación eléctrica solo cubre los Sistemas Medianos, y los datos de generación, ventas y PIB EGA no llegan al presente.
- La capacidad histórica considera solo las unidades que operan hoy, sin las retiradas.
- La API no define la unidad `KN` del comercio exterior. Se interpreta como kilos netos.

## Seguridad
Las credenciales solo van en `.env`, que no debe subirse. `.env.example` trae la lista de variables, sin valores reales.
