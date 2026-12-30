# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Camada Gold (modelagem dimensional, métricas e governança)
# MAGIC
# MAGIC Esta camada entrega:
# MAGIC
# MAGIC - `gold_dim_localidade`: dimensão de localidades (atributos do geocoding).
# MAGIC - `gold_dim_tempo`: calendário contínuo com ano, mês, dia, trimestre e semana.
# MAGIC - `gold_fato_clima_diario`: fato diário por localidade, com amplitude térmica.
# MAGIC - `gold_resumo_meteorologico`: agregado mensal por fuso horário, com métricas
# MAGIC   derivadas, acumulados e rankings para consumo de BI/Genie.
# MAGIC
# MAGIC ## Perguntas de negócio respondidas pela Gold
# MAGIC
# MAGIC 1. **Quais fusos horários apresentam maior precipitação total e média diária em
# MAGIC    cada mês?** → `precipitacao_total_mm`, `precipitacao_media_diaria_mm`,
# MAGIC    `rank_precipitacao_mes`.
# MAGIC 2. **Como a temperatura média, máxima e mínima evolui por fuso ao longo dos
# MAGIC    meses?** → `temperatura_media_c`, `temperatura_maxima_c`,
# MAGIC    `temperatura_minima_c`, `temperatura_media_movel_3m_c`.
# MAGIC 3. **Quais fusos/localidades têm maior amplitude térmica e vento médio?** →
# MAGIC    `amplitude_termica_c`, `velocidade_media_vento_kmh`.
# MAGIC 4. **Quais meses/fusos concentram mais precipitação acumulada no ano e mais
# MAGIC    horas de precipitação?** → `precipitacao_acumulada_ano_mm` e, no fato diário,
# MAGIC    `horas_precipitacao`.
# MAGIC
# MAGIC ## Governança Delta
# MAGIC
# MAGIC A tabela é recalculada a partir da Silver (`CREATE OR REPLACE TABLE`), o que
# MAGIC mantém a carga idempotente. Todas as tabelas recebem comentários de tabela e de
# MAGIC colunas no Unity Catalog. As tabelas fato e resumo recebem `OPTIMIZE` e
# MAGIC propriedades explícitas de retenção; `VACUUM` é opcional (widget
# MAGIC `executar_vacuum`) para não encurtar o Time Travel acidentalmente. O notebook
# MAGIC também demonstra `DESCRIBE HISTORY` e consulta `VERSION AS OF` quando há versão
# MAGIC anterior.

# COMMAND ----------

# DBTITLE 1,Configuracao e widgets
import builtins
import logging
import os

from pyspark.sql import SparkSession

logging.basicConfig(level=logging.INFO)
LOGGER = logging.getLogger("gold_layer")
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
            SparkSession.builder.appName("03_gold_layer")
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
EXECUTAR_MANUTENCAO = get_widget("executar_manutencao", "true", "EXECUTAR_MANUTENCAO").lower() in (
    "1",
    "true",
    "sim",
    "yes",
)
EXECUTAR_VACUUM = get_widget("executar_vacuum", "false", "EXECUTAR_VACUUM").lower() in (
    "1",
    "true",
    "sim",
    "yes",
)
SPARK = get_spark()
SPARK.conf.set("spark.sql.session.timeZone", "UTC")


def table_name(name: str) -> str:
    return f"{CATALOGO}.{SCHEMA}.{name}"


def escape_sql_literal(value: str) -> str:
    return value.replace("'", "''")


def show_df(df, limit: int = 100) -> None:
    try:
        display(df)
    except NameError:
        df.show(limit, truncate=False)


def apply_column_comments(table: str, comments: dict[str, str]) -> None:
    existing = set(SPARK.table(table).columns)
    for column, comment in comments.items():
        if column not in existing:
            continue
        try:
            SPARK.sql(
                f"ALTER TABLE {table} ALTER COLUMN `{column}` "
                f"COMMENT '{escape_sql_literal(comment)}'"
            )
        except Exception as exc:
            LOGGER.warning("Nao foi possivel comentar %s.%s: %s", table, column, exc)


# COMMAND ----------

# DBTITLE 1,Definicao das tabelas Gold
GOLD_DIM_LOCALIDADE = table_name("gold_dim_localidade")
GOLD_DIM_TEMPO = table_name("gold_dim_tempo")
GOLD_FATO_CLIMA = table_name("gold_fato_clima_diario")
GOLD_RESUMO = table_name("gold_resumo_meteorologico")
SILVER_CLIMA = table_name("silver_clima_diario")
SILVER_LOCALIDADES = table_name("silver_localidades")

GOLD_TABLES = [GOLD_DIM_LOCALIDADE, GOLD_DIM_TEMPO, GOLD_FATO_CLIMA, GOLD_RESUMO]

# COMMAND ----------

# DBTITLE 1,Dimensoes
SPARK.sql(
    f"""
    CREATE OR REPLACE TABLE {GOLD_DIM_LOCALIDADE}
    USING DELTA
    COMMENT 'Dimensao de localidades da camada Gold: uma linha por id_localidade, com atributos geograficos e fuso horario.'
    AS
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
      atualizado_em
    FROM {SILVER_LOCALIDADES}
    """
)

intervalo_calendario = "INTERVAL 1 DAY"
SPARK.sql(
    f"""
    CREATE OR REPLACE TABLE {GOLD_DIM_TEMPO}
    USING DELTA
    COMMENT 'Dimensao de tempo da camada Gold: calendario continuo cobrindo o minimo e o maximo de datas observadas.'
    AS
    WITH limites AS (
      SELECT MIN(data) AS data_minima, MAX(data) AS data_maxima
      FROM {SILVER_CLIMA}
    ),
    calendario AS (
      SELECT explode(sequence(data_minima, data_maxima, {intervalo_calendario})) AS data
      FROM limites
    )
    SELECT
      data,
      year(data) AS ano,
      month(data) AS mes,
      day(data) AS dia,
      quarter(data) AS trimestre,
      weekofyear(data) AS semana_ano,
      date_format(data, 'EEEE') AS dia_semana
    FROM calendario
    WHERE data IS NOT NULL
    """
)

# COMMAND ----------

# DBTITLE 1,Fato diario e resumo mensal
SPARK.sql(
    f"""
    CREATE OR REPLACE TABLE {GOLD_FATO_CLIMA}
    USING DELTA
    COMMENT 'Fato diario de clima da camada Gold: uma linha por id_localidade e data, com chaves para as dimensoes Gold.'
    AS
    SELECT
      c.id_localidade,
      c.data,
      COALESCE(l.fuso_horario, c.fuso_horario) AS fuso_horario,
      c.codigo_tempo,
      c.temperatura_maxima_c,
      c.temperatura_minima_c,
      c.temperatura_media_c,
      ROUND(c.temperatura_maxima_c - c.temperatura_minima_c, 2) AS amplitude_termica_c,
      c.precipitacao_total_mm,
      c.chuva_mm,
      c.horas_precipitacao,
      c.velocidade_vento_max_kmh,
      c.atualizado_em
    FROM {SILVER_CLIMA} AS c
    LEFT JOIN {SILVER_LOCALIDADES} AS l
      ON l.id_localidade = c.id_localidade
    """
)

SPARK.sql(
    f"""
    CREATE OR REPLACE TABLE {GOLD_RESUMO}
    USING DELTA
    COMMENT 'Resumo mensal de clima por fuso horario, com metricas derivadas, acumulados e rankings, pronto para BI e Genie.'
    AS
    WITH base AS (
      SELECT
        COALESCE(l.fuso_horario, c.fuso_horario) AS fuso_horario,
        c.data,
        c.id_localidade,
        c.temperatura_media_c,
        c.temperatura_maxima_c,
        c.temperatura_minima_c,
        c.precipitacao_total_mm,
        c.velocidade_vento_max_kmh,
        COALESCE(l.latitude, c.latitude_grade) AS latitude,
        COALESCE(l.longitude, c.longitude_grade) AS longitude,
        c.atualizado_em
      FROM {SILVER_CLIMA} AS c
      LEFT JOIN {SILVER_LOCALIDADES} AS l
        ON l.id_localidade = c.id_localidade
    ),
    mensal AS (
      SELECT
        fuso_horario,
        year(data) AS ano,
        month(data) AS mes,
        COUNT(*) AS total_registros,
        COUNT(DISTINCT id_localidade) AS qtd_localidades,
        ROUND(AVG(temperatura_media_c), 2) AS temperatura_media_c,
        ROUND(MAX(temperatura_maxima_c), 2) AS temperatura_maxima_c,
        ROUND(MIN(temperatura_minima_c), 2) AS temperatura_minima_c,
        ROUND(MAX(temperatura_maxima_c) - MIN(temperatura_minima_c), 2) AS amplitude_termica_c,
        ROUND(SUM(precipitacao_total_mm), 2) AS precipitacao_total_mm,
        ROUND(AVG(precipitacao_total_mm), 2) AS precipitacao_media_diaria_mm,
        ROUND(AVG(velocidade_vento_max_kmh), 2) AS velocidade_media_vento_kmh,
        ROUND(AVG(latitude), 4) AS latitude_media,
        ROUND(AVG(longitude), 4) AS longitude_media,
        MAX(data) AS data_ultima_observacao,
        MAX(atualizado_em) AS ultima_atualizacao
      FROM base
      WHERE fuso_horario IS NOT NULL
      GROUP BY fuso_horario, year(data), month(data)
    )
    SELECT
      fuso_horario,
      ano,
      mes,
      total_registros,
      qtd_localidades,
      temperatura_media_c,
      temperatura_maxima_c,
      temperatura_minima_c,
      amplitude_termica_c,
      precipitacao_total_mm,
      precipitacao_media_diaria_mm,
      velocidade_media_vento_kmh,
      latitude_media,
      longitude_media,
      data_ultima_observacao,
      ultima_atualizacao,
      ROUND(
        SUM(precipitacao_total_mm) OVER (
          PARTITION BY fuso_horario, ano ORDER BY mes
          ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ),
        2
      ) AS precipitacao_acumulada_ano_mm,
      ROUND(
        AVG(temperatura_media_c) OVER (
          PARTITION BY fuso_horario ORDER BY ano, mes
          ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
        ),
        2
      ) AS temperatura_media_movel_3m_c,
      RANK() OVER (
        PARTITION BY ano, mes ORDER BY precipitacao_total_mm DESC
      ) AS rank_precipitacao_mes,
      RANK() OVER (
        PARTITION BY ano, mes ORDER BY temperatura_media_c DESC
      ) AS rank_temperatura_media_mes,
      current_timestamp() AS atualizado_em
    FROM mensal
    """
)

# COMMAND ----------

# DBTITLE 1,Documentacao no Unity Catalog
apply_column_comments(
    GOLD_DIM_LOCALIDADE,
    {
        "id_localidade": "PK da dimensao; id da localidade no geocoding Open-Meteo.",
        "nome_localidade": "Nome da localidade.",
        "pais": "Nome do pais.",
        "sigla_pais": "Sigla ISO do pais.",
        "estado_uf": "UF/regiao administrativa (admin1).",
        "latitude": "Latitude em graus decimais.",
        "longitude": "Longitude em graus decimais.",
        "elevacao_m": "Elevacao em metros.",
        "fuso_horario": "Fuso horario IANA da localidade.",
        "populacao": "Populacao estimada pela fonte.",
        "atualizado_em": "Timestamp UTC da ultima atualizacao da dimensao.",
    },
)

apply_column_comments(
    GOLD_DIM_TEMPO,
    {
        "data": "PK da dimensao; data do calendario.",
        "ano": "Ano da data.",
        "mes": "Mes da data (1 a 12).",
        "dia": "Dia do mes.",
        "trimestre": "Trimestre do ano (1 a 4).",
        "semana_ano": "Semana do ano.",
        "dia_semana": "Nome do dia da semana.",
    },
)

apply_column_comments(
    GOLD_FATO_CLIMA,
    {
        "id_localidade": "FK para gold_dim_localidade.",
        "data": "FK para gold_dim_tempo; data da observacao/previsao.",
        "fuso_horario": "Fuso horario IANA da localidade.",
        "codigo_tempo": "Codigo WMO do tempo (weather_code).",
        "temperatura_maxima_c": "Temperatura maxima diaria em graus Celsius.",
        "temperatura_minima_c": "Temperatura minima diaria em graus Celsius.",
        "temperatura_media_c": "Temperatura media diaria em graus Celsius.",
        "amplitude_termica_c": "Diferenca entre a temperatura maxima e a minima do dia (graus Celsius).",
        "precipitacao_total_mm": "Precipitacao total diaria em milimetros.",
        "chuva_mm": "Chuva diaria em milimetros.",
        "horas_precipitacao": "Horas com precipitacao no dia.",
        "velocidade_vento_max_kmh": "Velocidade maxima do vento a 10 m em km/h.",
        "atualizado_em": "Timestamp UTC do processamento Silver que originou o registro.",
    },
)

GOLD_RESUMO_COMMENTS = {
    "fuso_horario": "Fuso horario IANA agregado (ex.: America/Sao_Paulo).",
    "ano": "Ano da observacao (parte da chave analitica).",
    "mes": "Mes da observacao (1 a 12, parte da chave analitica).",
    "total_registros": "Quantidade total de registros diarios agregados (localidade x dia).",
    "qtd_localidades": "Quantidade de localidades distintas representadas no grupo.",
    "temperatura_media_c": "Media das temperaturas medias diarias, em graus Celsius.",
    "temperatura_maxima_c": "Maior temperatura maxima diaria observada no grupo, em graus Celsius.",
    "temperatura_minima_c": "Menor temperatura minima diaria observada no grupo, em graus Celsius.",
    "amplitude_termica_c": "Amplitude entre a maior maxima e a menor minima do grupo, em graus Celsius.",
    "precipitacao_total_mm": "Soma da precipitacao diaria no grupo, em milimetros.",
    "precipitacao_media_diaria_mm": "Media diaria de precipitacao no grupo, em milimetros.",
    "velocidade_media_vento_kmh": "Media das velocidades maximas diarias do vento, em km/h.",
    "latitude_media": "Media das latitudes das localidades do grupo (graus decimais).",
    "longitude_media": "Media das longitudes das localidades do grupo (graus decimais).",
    "data_ultima_observacao": "Data mais recente de observacao presente no grupo.",
    "ultima_atualizacao": "Timestamp do ultimo processamento Silver que originou o grupo.",
    "precipitacao_acumulada_ano_mm": "Soma acumulada da precipitacao mensal no ano, por fuso horario (window).",
    "temperatura_media_movel_3m_c": "Media movel de 3 meses da temperatura media mensal, por fuso horario.",
    "rank_precipitacao_mes": "Ranking (1 = maior) da precipitacao mensal entre os fusos no mesmo ano/mes.",
    "rank_temperatura_media_mes": "Ranking (1 = maior) da temperatura media mensal entre os fusos no mesmo ano/mes.",
    "atualizado_em": "Timestamp UTC em que a Gold foi recalculada.",
}
apply_column_comments(GOLD_RESUMO, GOLD_RESUMO_COMMENTS)

# COMMAND ----------

# DBTITLE 1,Manutencao Delta, retencao e Time Travel
if EXECUTAR_MANUTENCAO:
    for table in (GOLD_FATO_CLIMA, GOLD_RESUMO):
        try:
            SPARK.sql(f"OPTIMIZE {table}")
        except Exception as exc:
            LOGGER.warning("OPTIMIZE nao executado em %s: %s", table, exc)

for table in GOLD_TABLES:
    try:
        SPARK.sql(
            f"ALTER TABLE {table} SET TBLPROPERTIES ("
            "'delta.deletedFileRetentionDuration' = 'interval 7 days', "
            "'delta.logRetentionDuration' = 'interval 30 days')"
        )
    except Exception as exc:
        LOGGER.warning("Nao foi possivel configurar retencao de %s: %s", table, exc)

if EXECUTAR_VACUUM:
    for table in (GOLD_FATO_CLIMA, GOLD_RESUMO):
        try:
            SPARK.sql(f"VACUUM {table} RETAIN 168 HOURS")
        except Exception as exc:
            LOGGER.warning("VACUUM nao executado em %s: %s", table, exc)


def demonstrar_time_travel(table: str, label: str) -> None:
    try:
        historico = SPARK.sql(f"DESCRIBE HISTORY {table} LIMIT 5")
        show_df(historico, limit=5)
        versoes = [
            row["version"]
            for row in SPARK.sql(f"DESCRIBE HISTORY {table}")
            .select("version")
            .orderBy("version")
            .collect()
        ]
        if len(versoes) > 1:
            anterior = versoes[-2]
            LOGGER.info("Time Travel em %s: consultando versao %s", label, anterior)
            consulta = SPARK.sql(
                f"SELECT COUNT(*) AS total_registros FROM {table} VERSION AS OF {anterior}"
            )
            show_df(consulta, limit=1)
        else:
            print(
                f"Time Travel [{label}]: apenas a versao inicial existe; "
                "execute o pipeline novamente para comparar versoes."
            )
    except Exception as exc:
        LOGGER.warning("Nao foi possivel demonstrar Time Travel em %s: %s", table, exc)


demonstrar_time_travel(GOLD_FATO_CLIMA, "gold_fato_clima_diario")
demonstrar_time_travel(GOLD_RESUMO, "gold_resumo_meteorologico")

# COMMAND ----------

# DBTITLE 1,Resumo e validacoes
gold_df = SPARK.table(GOLD_RESUMO).orderBy("ano", "mes", "fuso_horario")
gold_total = gold_df.count()
LOGGER.info("Tabela %s com %d grupos (fuso_horario x ano x mes).", GOLD_RESUMO, gold_total)
show_df(gold_df, limit=100)

try:
    display(
        SPARK.createDataFrame(
            [
                ("gold_dim_localidade", SPARK.table(GOLD_DIM_LOCALIDADE).count()),
                ("gold_dim_tempo", SPARK.table(GOLD_DIM_TEMPO).count()),
                ("gold_fato_clima_diario", SPARK.table(GOLD_FATO_CLIMA).count()),
                ("gold_resumo_meteorologico", gold_total),
            ],
            ["tabela", "total_registros"],
        )
    )
except NameError:
    print(
        "gold_dim_localidade=", SPARK.table(GOLD_DIM_LOCALIDADE).count(),
        "gold_dim_tempo=", SPARK.table(GOLD_DIM_TEMPO).count(),
        "gold_fato_clima_diario=", SPARK.table(GOLD_FATO_CLIMA).count(),
        "gold_resumo_meteorologico=", gold_total,
    )
print("Gold concluida com sucesso.")
