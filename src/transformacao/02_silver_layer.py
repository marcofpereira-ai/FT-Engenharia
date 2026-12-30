# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Camada Silver (tratamento, qualidade e MERGE incremental)
# MAGIC
# MAGIC Limpa e modela os dados da Bronze:
# MAGIC
# MAGIC - `silver_localidades`: explode o array `results` do geocoding, padroniza tipos e
# MAGIC   aplica MERGE por `id_localidade`.
# MAGIC - `silver_clima_diario`: explode as series diarias do forecast em uma linha por
# MAGIC   localidade/dia, padroniza tipos e aplica MERGE por (`id_localidade`, `data`).
# MAGIC
# MAGIC As chaves de MERGE tornam reexecucoes idempotentes. O ultimo registro vence por
# MAGIC `data_carga_bronze` (e, em empate, por `data_extracao`/arquivo de origem).
# MAGIC
# MAGIC A camada aplica ainda restricoes (`CHECK`) de coordenadas e de metricas
# MAGIC fisicamente plausiveis, valida a unicidade das chaves apos o MERGE e demonstra
# MAGIC Time Travel (`DESCRIBE HISTORY` + `VERSION AS OF`) apos as atualizacoes.

# COMMAND ----------

# DBTITLE 1,Configuracao e widgets
import builtins
import logging
import os

from pyspark.sql import SparkSession

logging.basicConfig(level=logging.INFO)
LOGGER = logging.getLogger("silver_layer")
DBUTILS = globals().get("dbutils") or getattr(builtins, "dbutils", None)


def get_widget(name: str, default: str = "", *env_names: str) -> str:
    if DBUTILS is not None:
        try:
            DBUTILS.widgets.text(name, default)
            value = DBUTILS.widgets.get(name)
            if value not in (None, ""):
                return value
        except Exception:
            pass
    for env_name in (name.upper(), *env_names):
        value = os.getenv(env_name)
        if value not in (None, ""):
            return value
    return default


def get_spark() -> SparkSession:
    try:
        return spark  # type: ignore[name-defined]
    except NameError:
        from pyspark.sql import SparkSession

        builder = (
            SparkSession.builder.appName("02_silver_layer")
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
        )
        try:
            from delta import configure_spark_with_delta_pip

            return configure_spark_with_delta_pip(builder).getOrCreate()
        except ImportError:
            LOGGER.warning("delta-spark nao instalado; usando Spark sem extensao Delta.")
            return builder.getOrCreate()


CATALOGO = get_widget("catalogo", "workspace", "DATABRICKS_CATALOG")
SCHEMA = get_widget("schema", "pipeline_medallion", "DATABRICKS_SCHEMA")
RUN_ID = get_widget("run_id", "", "RUN_ID")
MODO_CARGA = get_widget("modo_carga", "incremental", "MODO_CARGA").lower()
SPARK = get_spark()
SPARK.conf.set("spark.sql.session.timeZone", "UTC")


def table_name(name: str) -> str:
    return f"{CATALOGO}.{SCHEMA}.{name}"


def escape_sql_literal(value: str) -> str:
    return value.replace("'", "''")


def run_id_filter_sql() -> str:
    if MODO_CARGA != "completo" and RUN_ID:
        return f"AND id_execucao = '{escape_sql_literal(RUN_ID)}'"
    return ""


def apply_comments(
    spark: SparkSession,
    target: str,
    table_comment: str,
    column_comments: dict[str, str],
) -> None:
    escaped = escape_sql_literal(table_comment)
    try:
        spark.sql(f"COMMENT ON TABLE {target} IS '{escaped}'")
    except Exception as exc:
        LOGGER.warning("COMMENT ON TABLE nao suportado em %s (%s); usando TBLPROPERTIES.", target, exc)
        spark.sql(f"ALTER TABLE {target} SET TBLPROPERTIES ('comment' = '{escaped}')")
    for column, comment in column_comments.items():
        if column not in spark.table(target).columns:
            continue
        try:
            spark.sql(
                f"ALTER TABLE {target} ALTER COLUMN `{column}` "
                f"COMMENT '{escape_sql_literal(comment)}'"
            )
        except Exception as exc:
            LOGGER.warning("Nao foi possivel comentar a coluna %s.%s: %s", target, column, exc)


def merge_into(spark: SparkSession, staging_view: str, target: str, keys: list[str]) -> None:
    """Cria a tabela de destino se preciso e aplica MERGE idempotente por chaves."""
    staging_df = spark.sql(f"SELECT * FROM {staging_view}")
    if not spark.catalog.tableExists(target):
        staging_df.limit(0).write.format("delta").saveAsTable(target)

    columns = staging_df.columns
    condition = " AND ".join(f"t.`{key}` = s.`{key}`" for key in keys)
    set_clause = ", ".join(
        f"t.`{column}` = s.`{column}`" for column in columns if column not in keys
    )
    insert_columns = ", ".join(f"`{column}`" for column in columns)
    insert_values = ", ".join(f"s.`{column}`" for column in columns)
    spark.sql(
        f"""
        MERGE INTO {target} AS t
        USING {staging_view} AS s
        ON {condition}
        WHEN MATCHED THEN
          UPDATE SET {set_clause}
        WHEN NOT MATCHED THEN
          INSERT ({insert_columns}) VALUES ({insert_values})
        """
    )


def show_summary(rows: list[tuple[str, int]]) -> None:
    summary = SPARK.createDataFrame(rows, ["tabela", "total_registros"])
    try:
        display(summary)
    except NameError:
        summary.show(truncate=False)


def show_df(df, limit: int = 20) -> None:
    try:
        display(df)
    except NameError:
        df.show(limit, truncate=False)


def apply_check_constraint(table: str, name: str, expression: str) -> None:
    """Aplica uma constraint Delta; em ambientes sem suporte apenas registra aviso."""
    try:
        SPARK.sql(f"ALTER TABLE {table} DROP CONSTRAINT IF EXISTS {name}")
    except Exception as exc:
        LOGGER.warning("Nao foi possivel remover constraint %s de %s: %s", name, table, exc)
    try:
        SPARK.sql(f"ALTER TABLE {table} ADD CONSTRAINT {name} CHECK ({expression})")
    except Exception as exc:
        LOGGER.warning("Constraint %s nao aplicada em %s: %s", name, table, exc)


def validar_unicidade(table: str, keys: list[str]) -> None:
    key_list = ", ".join(keys)
    duplicated = SPARK.sql(
        f"""
        SELECT COUNT(*) AS qtd
        FROM (
          SELECT {key_list}
          FROM {table}
          GROUP BY {key_list}
          HAVING COUNT(*) > 1
        )
        """
    ).collect()[0]["qtd"]
    if duplicated:
        raise RuntimeError(f"Chave duplicada em {table}: {duplicated} combinacao(oes) de {keys}")


def demonstrar_time_travel(table: str, label: str) -> None:
    try:
        show_df(SPARK.sql(f"DESCRIBE HISTORY {table} LIMIT 5"), limit=5)
        versions = [
            row["version"]
            for row in SPARK.sql(f"DESCRIBE HISTORY {table}")
            .select("version")
            .orderBy("version")
            .collect()
        ]
        if len(versions) > 1:
            previous_version = versions[-2]
            LOGGER.info("Time Travel em %s: consultando versao %s", label, previous_version)
            show_df(
                SPARK.sql(
                    f"SELECT COUNT(*) AS total_registros "
                    f"FROM {table} VERSION AS OF {previous_version}"
                ),
                limit=1,
            )
        else:
            print(
                f"Time Travel [{label}]: apenas a versao inicial existe; "
                "execute o pipeline novamente para comparar versoes."
            )
    except Exception as exc:
        LOGGER.warning("Nao foi possivel demonstrar Time Travel em %s: %s", table, exc)


# COMMAND ----------

# DBTITLE 1,Silver Localidades (geocoding)
SILVER_LOCALIDADES = "silver_localidades"
BRONZE_LOCALIDADES = table_name("bronze_localidades")

SPARK.sql(
    f"""
    CREATE OR REPLACE TEMP VIEW stg_silver_localidades AS
    WITH base AS (
      SELECT
        CAST(resultado.id AS BIGINT) AS id_localidade,
        resultado.name AS nome_localidade,
        resultado.country AS pais,
        resultado.country_code AS sigla_pais,
        resultado.admin1 AS estado_uf,
        CAST(resultado.latitude AS DOUBLE) AS latitude,
        CAST(resultado.longitude AS DOUBLE) AS longitude,
        CAST(resultado.elevation AS DOUBLE) AS elevacao_m,
        resultado.timezone AS fuso_horario,
        CAST(resultado.population AS BIGINT) AS populacao,
        id_execucao,
        data_extracao,
        data_carga_bronze,
        nome_arquivo_origem
      FROM {BRONZE_LOCALIDADES}
      LATERAL VIEW explode(results) r AS resultado
      WHERE resultado.id IS NOT NULL
        AND resultado.latitude IS NOT NULL
        AND resultado.longitude IS NOT NULL
        AND resultado.timezone IS NOT NULL
        {run_id_filter_sql()}
    ),
    deduplicado AS (
      SELECT
        *,
        ROW_NUMBER() OVER (
          PARTITION BY id_localidade
          ORDER BY data_carga_bronze DESC, data_extracao DESC, nome_arquivo_origem DESC
        ) AS _rn
      FROM base
    )
    SELECT
      id_localidade,
      nome_localidade,
      pais,
      sigla_pais,
      estado_uf,
      latitude,
      longitude,
      elevacao_m,
      fuso_horario,
      populacao,
      id_execucao,
      data_extracao,
      data_carga_bronze,
      nome_arquivo_origem,
      current_timestamp() AS atualizado_em
    FROM deduplicado
    WHERE _rn = 1
    """
)

merge_into(
    SPARK,
    "stg_silver_localidades",
    table_name(SILVER_LOCALIDADES),
    keys=["id_localidade"],
)

apply_comments(
    SPARK,
    table_name(SILVER_LOCALIDADES),
    "Dimensao limpa de localidades da API Open-Meteo (geocoding), uma linha por "
    "id_localidade. Atualizada por MERGE incremental.",
    {
        "id_localidade": "Chave natural da localidade (id do geocoding Open-Meteo).",
        "nome_localidade": "Nome da localidade retornado pela API.",
        "pais": "Nome do pais.",
        "sigla_pais": "Sigla ISO do pais (ex.: BR).",
        "estado_uf": "Unidade federativa/regiao administrativa (admin1).",
        "latitude": "Latitude em graus decimais.",
        "longitude": "Longitude em graus decimais.",
        "elevacao_m": "Elevacao em metros.",
        "fuso_horario": "Fuso horario IANA da localidade (ex.: America/Sao_Paulo).",
        "populacao": "Populacao estimada pela fonte.",
        "id_execucao": "Execucao de ingestao que originou o registro atual.",
        "data_extracao": "Data da particao de extracao.",
        "data_carga_bronze": "Timestamp de carga na Bronze.",
        "nome_arquivo_origem": "Arquivo JSON bruto de origem.",
        "atualizado_em": "Timestamp UTC do ultimo MERGE na Silver.",
    },
)

# COMMAND ----------

# DBTITLE 1,Silver Clima Diario (forecast)
SILVER_CLIMA_DIARIO = "silver_clima_diario"
BRONZE_CLIMA_DIARIO = table_name("bronze_clima_diario")

SPARK.sql(
    f"""
    CREATE OR REPLACE TEMP VIEW stg_silver_clima_diario AS
    WITH base AS (
      SELECT
        CAST(location_id AS BIGINT) AS id_localidade,
        to_date(t.data) AS data,
        timezone AS fuso_horario,
        CAST(latitude AS DOUBLE) AS latitude_grade,
        CAST(longitude AS DOUBLE) AS longitude_grade,
        CAST(element_at(daily.weather_code, t.pos + 1) AS INT) AS codigo_tempo,
        CAST(element_at(daily.temperature_2m_max, t.pos + 1) AS DOUBLE) AS temperatura_maxima_c,
        CAST(element_at(daily.temperature_2m_min, t.pos + 1) AS DOUBLE) AS temperatura_minima_c,
        CAST(element_at(daily.temperature_2m_mean, t.pos + 1) AS DOUBLE) AS temperatura_media_c,
        CAST(element_at(daily.precipitation_sum, t.pos + 1) AS DOUBLE) AS precipitacao_total_mm,
        CAST(element_at(daily.rain_sum, t.pos + 1) AS DOUBLE) AS chuva_mm,
        CAST(element_at(daily.precipitation_hours, t.pos + 1) AS DOUBLE) AS horas_precipitacao,
        CAST(element_at(daily.wind_speed_10m_max, t.pos + 1) AS DOUBLE) AS velocidade_vento_max_kmh,
        id_execucao,
        data_extracao,
        data_carga_bronze,
        nome_arquivo_origem
      FROM {BRONZE_CLIMA_DIARIO}
      LATERAL VIEW posexplode(daily.time) t AS pos, data
      WHERE location_id IS NOT NULL
        AND t.data IS NOT NULL
        {run_id_filter_sql()}
    ),
    deduplicado AS (
      SELECT
        *,
        ROW_NUMBER() OVER (
          PARTITION BY id_localidade, data
          ORDER BY data_carga_bronze DESC, data_extracao DESC, nome_arquivo_origem DESC
        ) AS _rn
      FROM base
    )
    SELECT
      id_localidade,
      data,
      fuso_horario,
      latitude_grade,
      longitude_grade,
      codigo_tempo,
      temperatura_maxima_c,
      temperatura_minima_c,
      temperatura_media_c,
      precipitacao_total_mm,
      chuva_mm,
      horas_precipitacao,
      velocidade_vento_max_kmh,
      id_execucao,
      data_extracao,
      data_carga_bronze,
      nome_arquivo_origem,
      current_timestamp() AS atualizado_em
    FROM deduplicado
    WHERE _rn = 1
    """
)

merge_into(
    SPARK,
    "stg_silver_clima_diario",
    table_name(SILVER_CLIMA_DIARIO),
    keys=["id_localidade", "data"],
)

apply_comments(
    SPARK,
    table_name(SILVER_CLIMA_DIARIO),
    "Fato diario de clima por localidade (Open-Meteo): uma linha por id_localidade e "
    "data. Tratada, tipada e atualizada por MERGE incremental.",
    {
        "id_localidade": "FK para silver_localidades; id do geocoding Open-Meteo.",
        "data": "Data local da observacao/previsao (YYYY-MM-DD).",
        "fuso_horario": "Fuso horario IANA retornado pelo forecast.",
        "latitude_grade": "Latitude do centroide da grade do modelo meteorologico.",
        "longitude_grade": "Longitude do centroide da grade do modelo meteorologico.",
        "codigo_tempo": "Codigo WMO do tempo (weather_code).",
        "temperatura_maxima_c": "Temperatura maxima diaria em graus Celsius.",
        "temperatura_minima_c": "Temperatura minima diaria em graus Celsius.",
        "temperatura_media_c": "Temperatura media diaria em graus Celsius.",
        "precipitacao_total_mm": "Precipitacao total diaria em milimetros.",
        "chuva_mm": "Chuva diaria em milimetros.",
        "horas_precipitacao": "Horas com precipitacao no dia.",
        "velocidade_vento_max_kmh": "Velocidade maxima do vento a 10 m em km/h.",
        "id_execucao": "Execucao de ingestao que originou o registro atual.",
        "data_extracao": "Data da particao de extracao.",
        "data_carga_bronze": "Timestamp de carga na Bronze.",
        "nome_arquivo_origem": "Arquivo JSON bruto de origem.",
        "atualizado_em": "Timestamp UTC do ultimo MERGE na Silver.",
    },
)

# COMMAND ----------

# DBTITLE 1,Qualidade, unicidade e Time Travel
apply_check_constraint(
    table_name(SILVER_LOCALIDADES),
    "chk_silver_localidades_coordenadas",
    "latitude BETWEEN -90 AND 90 AND longitude BETWEEN -180 AND 180",
)
apply_check_constraint(
    table_name(SILVER_CLIMA_DIARIO),
    "chk_silver_clima_coordenadas",
    "(latitude_grade IS NULL OR latitude_grade BETWEEN -90 AND 90) "
    "AND (longitude_grade IS NULL OR longitude_grade BETWEEN -180 AND 180)",
)
apply_check_constraint(
    table_name(SILVER_CLIMA_DIARIO),
    "chk_silver_clima_chuva",
    "(precipitacao_total_mm IS NULL OR precipitacao_total_mm >= 0) "
    "AND (horas_precipitacao IS NULL OR horas_precipitacao BETWEEN 0 AND 24)",
)
apply_check_constraint(
    table_name(SILVER_CLIMA_DIARIO),
    "chk_silver_clima_temperatura",
    "(temperatura_maxima_c IS NULL OR temperatura_maxima_c BETWEEN -90 AND 70) "
    "AND (temperatura_minima_c IS NULL OR temperatura_minima_c BETWEEN -90 AND 70)",
)

validar_unicidade(table_name(SILVER_LOCALIDADES), ["id_localidade"])
validar_unicidade(table_name(SILVER_CLIMA_DIARIO), ["id_localidade", "data"])

demonstrar_time_travel(table_name(SILVER_LOCALIDADES), SILVER_LOCALIDADES)
demonstrar_time_travel(table_name(SILVER_CLIMA_DIARIO), SILVER_CLIMA_DIARIO)

# COMMAND ----------

# DBTITLE 1,Resumo
show_summary(
    [
        (SILVER_LOCALIDADES, SPARK.table(table_name(SILVER_LOCALIDADES)).count()),
        (SILVER_CLIMA_DIARIO, SPARK.table(table_name(SILVER_CLIMA_DIARIO)).count()),
    ]
)
print("Silver concluida com sucesso.")
