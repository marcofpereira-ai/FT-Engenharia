# Databricks notebook source
# MAGIC %md
# MAGIC # Extra opcional - Parquet staging/exportacao
# MAGIC
# MAGIC Este notebook **nao faz parte do DAG oficial** `00_Landing_Ingestion ->
# MAGIC 01_Bronze_Layer -> 02_Silver_Layer -> 03_Gold_Layer`. Ele demonstra duas
# MAGIC formas seguras de usar Parquet no Lakehouse:
# MAGIC
# MAGIC 1. `staging_clima`: deriva da Bronze Delta (`bronze_clima_diario`) uma visao
# MAGIC    tabular diaria, grava Parquet no Volume do Unity Catalog e, opcionalmente,
# MAGIC    registra esse Parquet como uma tabela Delta de staging.
# MAGIC 2. `export_gold`: exporta as quatro tabelas Gold para Parquet no Volume,
# MAGIC    para consumo por Spark, Python, DuckDB ou outras ferramentas.
# MAGIC
# MAGIC O Parquet e gravado em `/Volumes/<catalogo>/<schema>/<volume>/parquet_staging/`
# MAGIC e `/Volumes/<catalogo>/<schema>/<volume>/parquet_export/`. O pipeline oficial
# MAGIC continua usando Delta em todas as camadas; o Delta ja armazena os dados em
# MAGIC Parquet internamente. Este fluxo e apenas um extra de interoperabilidade.

# COMMAND ----------

# DBTITLE 1,Configuracao e widgets
import builtins
import logging
import os

from pyspark.sql import SparkSession, functions as F

logging.basicConfig(level=logging.INFO)
LOGGER = logging.getLogger("parquet_staging_export")
DBUTILS = globals().get("dbutils") or getattr(builtins, "dbutils", None)


def get_widget(name: str, default: str = "", *env_names: str) -> str:
    """Le um widget do Databricks com fallback para variavel de ambiente."""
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


def get_bool_widget(name: str, default: str = "true", *env_names: str) -> bool:
    return get_widget(name, default, *env_names).strip().lower() in (
        "1",
        "true",
        "sim",
        "yes",
    )


def get_spark() -> SparkSession:
    """Reutiliza o SparkSession do Databricks ou cria um local para testes."""
    try:
        return spark  # type: ignore[name-defined]
    except NameError:
        from pyspark.sql import SparkSession

        builder = (
            SparkSession.builder.appName("05_parquet_staging_export")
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
VOLUME = get_widget("volume", "landing_raw_volume", "DATABRICKS_VOLUME")
OPERACAO = get_widget("operacao", "staging_clima", "OPERACAO").strip().lower()
RUN_ID = get_widget("run_id", "", "RUN_ID")
CRIAR_TABELA_DELTA = get_bool_widget(
    "criar_tabela_delta", "true", "CRIAR_TABELA_DELTA"
)

SPARK = get_spark()
SPARK.conf.set("spark.sql.session.timeZone", "UTC")
VOLUME_BASE = f"/Volumes/{CATALOGO}/{SCHEMA}/{VOLUME}"
PARQUET_STAGING_PATH = f"{VOLUME_BASE}/parquet_staging/clima_diario"
PARQUET_EXPORT_BASE = f"{VOLUME_BASE}/parquet_export"


def table_name(name: str) -> str:
    return f"{CATALOGO}.{SCHEMA}.{name}"


def escape_sql_literal(value: str) -> str:
    return value.replace("'", "''")


def show_df(df, limit: int = 50) -> None:
    try:
        display(df)
    except NameError:
        df.show(limit, truncate=False)


print(
    f"Operacao={OPERACAO} | catalogo={CATALOGO} | schema={SCHEMA} | "
    f"volume={VOLUME} | run_id={RUN_ID or '(todos)'}"
)

# COMMAND ----------

# DBTITLE 1,Modo staging_clima - Bronze Delta -> Parquet -> Delta opcional
if OPERACAO == "staging_clima":
    bronze_clima = table_name("bronze_clima_diario")
    if not SPARK.catalog.tableExists(bronze_clima):
        raise RuntimeError(
            f"Tabela de origem nao encontrada: {bronze_clima}. "
            "Execute o pipeline oficial (Bronze) antes deste notebook."
        )

    run_filter = (
        f"AND id_execucao = '{escape_sql_literal(RUN_ID)}'" if RUN_ID else ""
    )
    staging_df = SPARK.sql(
        f"""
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
          FROM {bronze_clima}
          LATERAL VIEW posexplode(daily.time) t AS pos, data
          WHERE location_id IS NOT NULL
            AND t.data IS NOT NULL
            {run_filter}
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
          nome_arquivo_origem
        FROM deduplicado
        WHERE _rn = 1
        """
    )
    staging_df = (
        staging_df.withColumn("ano", F.year("data"))
        .withColumn("mes", F.month("data"))
    )
    staging_count = staging_df.count()
    if staging_count == 0:
        raise RuntimeError(
            "Nenhum registro encontrado para o staging Parquet. "
            "Verifique a Bronze e o run_id informado."
        )

    # Parquet e um formato de arquivo; aqui ele e gravado no Volume UC com
    # particionamento por ano/mes. O pipeline oficial continua em Delta.
    (
        staging_df.write.mode("overwrite")
        .format("parquet")
        .option("compression", "snappy")
        .partitionBy("ano", "mes")
        .save(PARQUET_STAGING_PATH)
    )
    parquet_df = SPARK.read.format("parquet").load(PARQUET_STAGING_PATH)
    parquet_count = parquet_df.count()
    print(
        f"Parquet staging gravado em {PARQUET_STAGING_PATH}: "
        f"{parquet_count} linhas (origem={staging_count})"
    )
    show_df(parquet_df.orderBy("id_localidade", "data").limit(10))

    if CRIAR_TABELA_DELTA:
        STAGING_DELTA_TABLE = table_name("extra_parquet_staging_clima_diario")
        SPARK.sql(
            f"""
            CREATE OR REPLACE TABLE {STAGING_DELTA_TABLE}
            USING DELTA
            AS
            SELECT *
            FROM parquet.`{PARQUET_STAGING_PATH}`
            """
        )
        try:
            SPARK.sql(
                f"""
                COMMENT ON TABLE {STAGING_DELTA_TABLE} IS
                'Tabela Delta opcional criada a partir do Parquet de staging do clima diario. Nao faz parte do DAG oficial; use para validar Parquet -> Delta.'
                """
            )
        except Exception as exc:
            LOGGER.warning("Nao foi possivel comentar %s: %s", STAGING_DELTA_TABLE, exc)
        delta_count = SPARK.table(STAGING_DELTA_TABLE).count()
        print(
            f"Tabela Delta opcional {STAGING_DELTA_TABLE} criada a partir do Parquet: "
            f"{delta_count} linhas"
        )
        show_df(SPARK.sql(f"DESCRIBE DETAIL {STAGING_DELTA_TABLE}"))

# COMMAND ----------

# DBTITLE 1,Modo export_gold - tabelas Gold Delta -> Parquet para consumo externo
if OPERACAO == "export_gold":
    GOLD_TABLES = [
        "gold_dim_localidade",
        "gold_dim_tempo",
        "gold_fato_clima_diario",
        "gold_resumo_meteorologico",
    ]
    export_results = []
    for gold_name in GOLD_TABLES:
        source_table = table_name(gold_name)
        if not SPARK.catalog.tableExists(source_table):
            raise RuntimeError(
                f"Tabela Gold nao encontrada: {source_table}. "
                "Execute o pipeline oficial (Gold) antes do export."
            )
        target_path = f"{PARQUET_EXPORT_BASE}/{gold_name}"
        source_df = SPARK.table(source_table)
        (
            source_df.write.mode("overwrite")
            .format("parquet")
            .option("compression", "snappy")
            .save(target_path)
        )
        exported_count = SPARK.read.format("parquet").load(target_path).count()
        source_count = source_df.count()
        if exported_count != source_count:
            raise RuntimeError(
                f"Divergencia no export de {gold_name}: origem={source_count}, "
                f"parquet={exported_count}"
            )
        export_results.append(
            (gold_name, target_path, source_count, exported_count)
        )
        print(
            f"Export Parquet {gold_name}: {exported_count} linhas -> {target_path}"
        )

    show_df(
        SPARK.createDataFrame(
            export_results,
            ["tabela", "caminho_parquet", "linhas_origem", "linhas_parquet"],
        )
    )

# COMMAND ----------

# DBTITLE 1,Resumo
if OPERACAO not in ("staging_clima", "export_gold"):
    raise ValueError(
        "operacao invalida: use 'staging_clima' ou 'export_gold'. "
        f"Recebido: {OPERACAO!r}"
    )

print(
    f"Notebook opcional Parquet concluido. operacao={OPERACAO}. "
    "Nenhuma tabela oficial do pipeline foi alterada."
)
