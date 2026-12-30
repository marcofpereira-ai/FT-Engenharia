# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Camada Bronze (Delta Lake)
# MAGIC
# MAGIC Le os arquivos JSON brutos do Volume do Unity Catalog e grava duas tabelas
# MAGIC Delta com o schema fiel da API, sem regras de negocio:
# MAGIC
# MAGIC - `bronze_localidades`: resposta do endpoint de geocoding (um registro por arquivo).
# MAGIC - `bronze_clima_diario`: resposta do endpoint de forecast (um registro por arquivo).
# MAGIC
# MAGIC Cada linha recebe metadados de auditoria (`nome_arquivo_origem`, `id_execucao`,
# MAGIC `data_extracao` e `data_carga_bronze`). A carga e idempotente: arquivos ja
# MAGIC presentes na Bronze nao sao inseridos novamente.

# COMMAND ----------

# DBTITLE 1,Configuracao e widgets
import builtins
import glob as glob_module
import logging
import os
import re
from typing import Callable

from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

logging.basicConfig(level=logging.INFO)
LOGGER = logging.getLogger("bronze_layer")
DBUTILS = globals().get("dbutils") or getattr(builtins, "dbutils", None)


def get_widget(name: str, default: str = "", *env_names: str) -> str:
    """Le um widget do Databricks com fallback para variavel de ambiente (execucao local)."""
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
    """Reutiliza o SparkSession do Databricks ou cria um local (Delta Lake) para testes."""
    try:
        return spark  # type: ignore[name-defined]
    except NameError:
        from pyspark.sql import SparkSession

        builder = (
            SparkSession.builder.appName("01_bronze_layer")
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
RUN_ID = get_widget("run_id", "", "RUN_ID")
MODO_CARGA = get_widget("modo_carga", "incremental", "MODO_CARGA").lower()
LANDING_BASE = get_widget(
    "landing_base_path",
    f"/Volumes/{CATALOGO}/{SCHEMA}/{VOLUME}/landing",
    "LANDING_BASE_PATH",
)

SPARK = get_spark()
SPARK.conf.set("spark.sql.session.timeZone", "UTC")


def table_name(name: str) -> str:
    return f"{CATALOGO}.{SCHEMA}.{name}"


def escape_sql_literal(value: str) -> str:
    return value.replace("'", "''")


def normalize_path(path: str) -> str:
    """Normaliza dbfs:/Volumes, file:/C:/ e barras para comparar caminhos no mesmo formato."""
    path = re.sub(r"^dbfs:", "", path)
    path = re.sub(r"^file:/+", "/", path)
    return path.replace("\\", "/")


def list_files(glob_pattern: str) -> list[str]:
    """Lista arquivos sem acessar o JVM do Spark (compativel com serverless).

    - Databricks: percorre o diretorio base com dbutils.fs.ls e filtra pelo glob.
    - Execucao local: usa glob.glob do Python.
    """
    pattern = glob_pattern.replace("\\", "/")
    if DBUTILS is None:
        return sorted(normalize_path(path) for path in glob_module.glob(pattern, recursive=True))

    first_wildcard = pattern.find("*")
    if first_wildcard == -1:
        root = pattern.rsplit("/", 1)[0]
    else:
        root = pattern[:first_wildcard].rsplit("/", 1)[0]

    regex = re.compile(re.escape(pattern).replace(r"\*", "[^/]*"))
    discovered: list[str] = []

    def walk(directory: str) -> None:
        try:
            entries = DBUTILS.fs.ls(directory)
        except Exception:
            return
        for entry in entries:
            path = re.sub(r"^dbfs:", "", str(entry.path)).replace("\\", "/").rstrip("/")
            if entry.isDir():
                walk(path)
            else:
                discovered.append(path)

    walk(root)
    return sorted(path for path in discovered if regex.fullmatch(path))


# COMMAND ----------

# DBTITLE 1,Schemas da API (fieis ao JSON de origem)
LOCALIDADE_RESULT_SCHEMA = StructType(
    [
        StructField("id", LongType()),
        StructField("name", StringType()),
        StructField("latitude", DoubleType()),
        StructField("longitude", DoubleType()),
        StructField("elevation", DoubleType()),
        StructField("feature_code", StringType()),
        StructField("country_code", StringType()),
        StructField("admin1_id", LongType()),
        StructField("timezone", StringType()),
        StructField("population", LongType()),
        StructField("postcodes", ArrayType(StringType())),
        StructField("country_id", LongType()),
        StructField("country", StringType()),
        StructField("admin1", StringType()),
        StructField("admin2_id", LongType()),
        StructField("admin2", StringType()),
        StructField("admin3_id", LongType()),
        StructField("admin3", StringType()),
        StructField("admin4_id", LongType()),
        StructField("admin4", StringType()),
    ]
)

GEOCODING_SCHEMA = StructType(
    [
        StructField("results", ArrayType(LOCALIDADE_RESULT_SCHEMA)),
        StructField("generationtime_ms", DoubleType()),
    ]
)

DAILY_UNITS_SCHEMA = StructType(
    [
        StructField("time", StringType()),
        StructField("weather_code", StringType()),
        StructField("temperature_2m_max", StringType()),
        StructField("temperature_2m_min", StringType()),
        StructField("temperature_2m_mean", StringType()),
        StructField("precipitation_sum", StringType()),
        StructField("rain_sum", StringType()),
        StructField("precipitation_hours", StringType()),
        StructField("wind_speed_10m_max", StringType()),
    ]
)

DAILY_SCHEMA = StructType(
    [
        StructField("time", ArrayType(StringType())),
        StructField("weather_code", ArrayType(IntegerType())),
        StructField("temperature_2m_max", ArrayType(DoubleType())),
        StructField("temperature_2m_min", ArrayType(DoubleType())),
        StructField("temperature_2m_mean", ArrayType(DoubleType())),
        StructField("precipitation_sum", ArrayType(DoubleType())),
        StructField("rain_sum", ArrayType(DoubleType())),
        StructField("precipitation_hours", ArrayType(DoubleType())),
        StructField("wind_speed_10m_max", ArrayType(DoubleType())),
    ]
)

FORECAST_SCHEMA = StructType(
    [
        StructField("latitude", DoubleType()),
        StructField("longitude", DoubleType()),
        StructField("generationtime_ms", DoubleType()),
        StructField("utc_offset_seconds", IntegerType()),
        StructField("timezone", StringType()),
        StructField("timezone_abbreviation", StringType()),
        StructField("elevation", DoubleType()),
        StructField("daily_units", DAILY_UNITS_SCHEMA),
        StructField("daily", DAILY_SCHEMA),
    ]
)


def add_partition_metadata(df: DataFrame) -> DataFrame:
    """Adiciona nome do arquivo, execucao, data de extracao e timestamp de carga.

    O caminho chega em `_source_path` como literal, anexado no read arquivo a arquivo.
    Isso evita input_file_name()/_metadata, que nao sao suportados em Unity Catalog
    serverless.
    """
    path_col = F.regexp_replace(
        F.regexp_replace(F.col("_source_path"), r"^file:/+", "/"), r"^dbfs:", ""
    )
    return (
        df.withColumn("nome_arquivo_origem", path_col)
        .withColumn(
            "id_execucao",
            F.regexp_extract(F.col("nome_arquivo_origem"), r"extracao=([^/]+)", 1),
        )
        .withColumn(
            "_ano",
            F.regexp_extract(F.col("nome_arquivo_origem"), r"ano=(\d{4})", 1),
        )
        .withColumn(
            "_mes",
            F.regexp_extract(F.col("nome_arquivo_origem"), r"mes=(\d{2})", 1),
        )
        .withColumn(
            "_dia",
            F.regexp_extract(F.col("nome_arquivo_origem"), r"dia=(\d{2})", 1),
        )
        .withColumn(
            "data_extracao",
            F.to_date(F.concat_ws("-", F.col("_ano"), F.col("_mes"), F.col("_dia"))),
        )
        .withColumn("data_carga_bronze", F.current_timestamp())
        .drop("_ano", "_mes", "_dia")
    )


def apply_comments(
    spark: SparkSession,
    target: str,
    table_comment: str,
    column_comments: dict[str, str],
) -> None:
    """Adiciona comentarios no Unity Catalog (tabela e colunas principais)."""
    escaped = escape_sql_literal(table_comment)
    try:
        spark.sql(f"COMMENT ON TABLE {target} IS '{escaped}'")
    except Exception as exc:
        LOGGER.warning("COMMENT ON TABLE nao suportado em %s (%s); usando TBLPROPERTIES.", target, exc)
        spark.sql(f"ALTER TABLE {target} SET TBLPROPERTIES ('comment' = '{escaped}')")
    for column, comment in column_comments.items():
        try:
            spark.sql(
                f"ALTER TABLE {target} ALTER COLUMN `{column}` "
                f"COMMENT '{escape_sql_literal(comment)}'"
            )
        except Exception as exc:
            LOGGER.warning("Nao foi possivel comentar a coluna %s.%s: %s", target, column, exc)


def columns_comment_map(df: DataFrame, comments: dict[str, str]) -> dict[str, str]:
    return {column: comments[column] for column in df.columns if column in comments}


# COMMAND ----------

# DBTITLE 1,Funcao generica de carga idempotente na Bronze
def load_bronze(
    target_name: str,
    base_schema: StructType,
    entity_filter: str,
    file_pattern: str,
    add_specific_columns: Callable[[DataFrame], DataFrame],
    table_comment: str,
    column_comments: dict[str, str],
) -> int:
    target = table_name(target_name)
    extraction_partition = "*" if MODO_CARGA == "completo" else (RUN_ID if RUN_ID else "*")
    glob_pattern = (
        f"{LANDING_BASE}/entidade={entity_filter}/ano=*/mes=*/dia=*/"
        f"extracao={extraction_partition}/{file_pattern}"
    )

    table_exists = SPARK.catalog.tableExists(target)
    existing_paths: set[str] = set()
    if table_exists:
        existing_paths = {
            normalize_path(row["nome_arquivo_origem"])
            for row in SPARK.table(target).select("nome_arquivo_origem").distinct().collect()
            if row["nome_arquivo_origem"]
        }

    all_files = list_files(glob_pattern)
    new_files = [path for path in all_files if normalize_path(path) not in existing_paths]
    LOGGER.info(
        "Entidade=%s tabela=%s arquivos_encontrados=%d arquivos_novos=%d",
        entity_filter,
        target,
        len(all_files),
        len(new_files),
    )

    if not table_exists:
        empty_base = SPARK.createDataFrame([], base_schema).withColumn(
            "_source_path", F.lit("")
        )
        empty_df = add_specific_columns(add_partition_metadata(empty_base)).drop("_source_path")
        empty_df.write.format("delta").mode("ignore").saveAsTable(target)

    if new_files:
        frames = [
            SPARK.read.option("multiLine", "true")
            .schema(base_schema)
            .json(source_path)
            .withColumn("_source_path", F.lit(normalize_path(source_path)))
            for source_path in new_files
        ]
        raw_df = frames[0]
        for frame in frames[1:]:
            raw_df = raw_df.unionByName(frame)
        bronze_df = add_specific_columns(add_partition_metadata(raw_df))
        bronze_df = bronze_df.drop("_source_path")
        view_name = f"_stg_{target_name}"
        bronze_df.createOrReplaceTempView(view_name)

        columns = bronze_df.columns
        insert_columns = ", ".join(f"`{column}`" for column in columns)
        insert_values = ", ".join(f"s.`{column}`" for column in columns)
        SPARK.sql(
            f"""
            MERGE INTO {target} AS t
            USING {view_name} AS s
            ON t.nome_arquivo_origem = s.nome_arquivo_origem
            WHEN NOT MATCHED THEN
              INSERT ({insert_columns}) VALUES ({insert_values})
            """
        )
    else:
        LOGGER.info("Nenhum arquivo novo para a entidade=%s.", entity_filter)

    apply_comments(
        SPARK,
        target,
        table_comment,
        columns_comment_map(
            SPARK.table(target),
            column_comments,
        ),
    )
    total = SPARK.table(target).count()
    LOGGER.info("Tabela %s com %d registros.", target, total)
    return total


# COMMAND ----------

# DBTITLE 1,Bronze Localidades
BRONZE_LOCALIDADES = "bronze_localidades"

localidades_total = load_bronze(
    target_name=BRONZE_LOCALIDADES,
    base_schema=GEOCODING_SCHEMA,
    entity_filter="localidades",
    file_pattern="localidades_*.json",
    add_specific_columns=lambda df: df,
    table_comment=(
        "Camada Bronze da API Open-Meteo (geocoding): resposta bruta fiel por arquivo, "
        "com metadados de auditoria da extracao. Formato Delta Lake."
    ),
    column_comments={
        "results": "Array de localidades retornadas pelo endpoint de geocoding da Open-Meteo.",
        "generationtime_ms": "Tempo de geracao da resposta na API, em milissegundos.",
        "nome_arquivo_origem": "Caminho do arquivo JSON bruto no Volume do Unity Catalog.",
        "id_execucao": "Identificador da execucao de ingestao (particao extracao=<run_id>).",
        "data_extracao": "Data da particao de extracao (ano/mes/dia).",
        "data_carga_bronze": "Timestamp UTC em que o registro foi gravado na Bronze.",
    },
)

# COMMAND ----------

# DBTITLE 1,Bronze Clima Diario
BRONZE_CLIMA_DIARIO = "bronze_clima_diario"


def add_location_id_to_clima(df: DataFrame) -> DataFrame:
    return df.withColumn(
        "location_id",
        F.regexp_extract(F.col("nome_arquivo_origem"), r"clima_([0-9]+)\.json$", 1).cast("bigint"),
    )


clima_total = load_bronze(
    target_name=BRONZE_CLIMA_DIARIO,
    base_schema=FORECAST_SCHEMA,
    entity_filter="clima_diario",
    file_pattern="clima_*.json",
    add_specific_columns=add_location_id_to_clima,
    table_comment=(
        "Camada Bronze da API Open-Meteo (forecast diario): resposta bruta fiel por arquivo, "
        "com metadados de auditoria e location_id extraido do nome do arquivo. Formato Delta Lake."
    ),
    column_comments={
        "location_id": "FK para bronze_localidades/silver_localidades (id do geocoding).",
        "daily": "Objeto original da API com as series diarias (arrays).",
        "daily_units": "Unidades originais das series diarias retornadas pela API.",
        "timezone": "Fuso horario da localidade retornado pela API.",
        "latitude": "Latitude da grade do modelo retornada pela API.",
        "longitude": "Longitude da grade do modelo retornada pela API.",
        "nome_arquivo_origem": "Caminho do arquivo JSON bruto no Volume do Unity Catalog.",
        "id_execucao": "Identificador da execucao de ingestao (particao extracao=<run_id>).",
        "data_extracao": "Data da particao de extracao (ano/mes/dia).",
        "data_carga_bronze": "Timestamp UTC em que o registro foi gravado na Bronze.",
    },
)

resumo = SPARK.createDataFrame(
    [
        ("bronze_localidades", localidades_total),
        ("bronze_clima_diario", clima_total),
    ],
    ["tabela", "total_registros"],
)
try:
    display(resumo)
except NameError:
    resumo.show(truncate=False)

# COMMAND ----------

# DBTITLE 1,Resumo
print("Bronze concluida com sucesso.")
if RUN_ID:
    print(f"Execucao processada: run_id={RUN_ID}")
else:
    print("run_id nao informado: todos os arquivos novos do Volume foram considerados.")
