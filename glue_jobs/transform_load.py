"""
AWS Glue Job: transform_load.py
--------------------------------
Lê dados da camada Raw (S3/Parquet), aplica transformações de qualidade
e negócio via PySpark, e grava na camada Processed (S3) + Redshift.

Parâmetros do job:
  --RAW_PATH            : s3://bucket/raw/orders/
  --PROCESSED_PATH      : s3://bucket/processed/orders/
  --REDSHIFT_DB         : nome do banco no Redshift
  --REDSHIFT_TABLE      : schema.table_name no Redshift
  --REDSHIFT_CONN       : nome da conexão Glue para o Redshift
  --PROCESS_DATE        : data a processar (YYYY-MM-DD), default = hoje
"""

import sys
from datetime import date, datetime, timedelta

from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import (
    DecimalType, IntegerType, StringType, TimestampType
)

from utils.data_quality import run_quality_checks
from utils.transformations import (
    clean_strings,
    fill_nulls,
    standardize_dates,
    add_audit_columns,
)

# ── Inicialização ──────────────────────────────────────────────────────────────

args = getResolvedOptions(
    sys.argv,
    [
        "JOB_NAME",
        "RAW_PATH",
        "PROCESSED_PATH",
        "REDSHIFT_DB",
        "REDSHIFT_TABLE",
        "REDSHIFT_CONN",
    ],
)
# Data de processamento: argumento opcional, default = ontem (processamento diário)
process_date = args.get("PROCESS_DATE", str(date.today() - timedelta(days=1)))

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

logger = glueContext.get_logger()
logger.info(f"[transform_load] Processando data: {process_date}")

year, month, day = process_date.split("-")

# ── 1. Leitura da camada Raw ───────────────────────────────────────────────────

raw_path = (
    args["RAW_PATH"].rstrip("/")
    + f"/_year={year}/_month={int(month)}/_day={int(day)}"
)

logger.info(f"Lendo raw: {raw_path}")
df_raw: DataFrame = spark.read.parquet(raw_path)

logger.info(f"Schema raw:\n{df_raw._jdf.schema().treeString()}")
logger.info(f"Registros lidos: {df_raw.count()}")

# ── 2. Transformações de limpeza ───────────────────────────────────────────────

df_clean = (
    df_raw
    # Remove espaços extras e padroniza strings
    .transform(clean_strings, cols=["customer_name", "status", "country"])
    # Preenche nulos com valores padrão por tipo
    .transform(fill_nulls, str_cols=["status", "country"], num_cols=["amount", "quantity"])
    # Padroniza colunas de data para TimestampType UTC
    .transform(standardize_dates, date_cols=["order_date", "updated_at"])
    # Remove registros claramente inválidos
    .filter(F.col("order_id").isNotNull())
    .filter(F.col("amount") >= 0)
    .dropDuplicates(["order_id"])
)

# ── 3. Transformações de negócio ───────────────────────────────────────────────

df_enriched = (
    df_clean
    # Categoriza pedidos por valor
    .withColumn(
        "order_tier",
        F.when(F.col("amount") < 100, "low")
         .when(F.col("amount") < 1000, "medium")
         .otherwise("high"),
    )
    # Calcula valor com desconto
    .withColumn(
        "amount_with_discount",
        F.round(
            F.col("amount") * (1 - F.coalesce(F.col("discount_pct"), F.lit(0))),
            2,
        ).cast(DecimalType(18, 2)),
    )
    # Extrai componentes de data para facilitar análises
    .withColumn("order_year",  F.year("order_date"))
    .withColumn("order_month", F.month("order_date"))
    .withColumn("order_dow",   F.dayofweek("order_date"))   # 1=dom ... 7=sab
    # Normaliza status
    .withColumn("status", F.upper(F.trim(F.col("status"))))
    # Adiciona colunas de auditoria
    .transform(add_audit_columns, process_date=process_date)
)

# ── 4. Validação de qualidade de dados ────────────────────────────────────────

quality_passed, quality_report = run_quality_checks(
    df=df_enriched,
    checks={
        "no_null_order_id":   df_enriched.filter(F.col("order_id").isNull()).count() == 0,
        "no_negative_amount": df_enriched.filter(F.col("amount") < 0).count() == 0,
        "valid_status":       df_enriched.filter(
                                  ~F.col("status").isin("PENDING", "COMPLETED", "CANCELLED", "REFUNDED")
                              ).count() == 0,
    },
)

for check_name, passed in quality_report.items():
    status = "✅ PASS" if passed else "❌ FAIL"
    logger.info(f"Quality check [{check_name}]: {status}")

if not quality_passed:
    raise ValueError(
        "Validação de qualidade falhou. Verifique os logs. Job abortado."
    )

# ── 5. Escrita na camada Processed (S3/Parquet) ───────────────────────────────

processed_path = args["PROCESSED_PATH"].rstrip("/")

logger.info(f"Gravando processed em: {processed_path}")

(
    df_enriched
    .write
    .mode("overwrite")
    .partitionBy("order_year", "order_month")
    .option("compression", "snappy")
    .parquet(processed_path)
)

# ── 6. Carga no Redshift ───────────────────────────────────────────────────────

logger.info(f"Carregando no Redshift: {args['REDSHIFT_TABLE']}")

# Seleciona apenas as colunas que existem no Redshift
cols_redshift = [
    "order_id", "customer_id", "customer_name", "country",
    "order_date", "status", "amount", "amount_with_discount",
    "discount_pct", "quantity", "order_tier",
    "order_year", "order_month", "order_dow",
    "_processed_at", "_process_date",
]
df_to_load = df_enriched.select(cols_redshift)

dynamic_frame_out = DynamicFrame.fromDF(df_to_load, glueContext, "df_to_load")

glueContext.write_dynamic_frame.from_jdbc_conf(
    frame=dynamic_frame_out,
    catalog_connection=args["REDSHIFT_CONN"],
    connection_options={
        "dbtable": args["REDSHIFT_TABLE"],
        "database": args["REDSHIFT_DB"],
        "preactions": f"""
            DELETE FROM {args['REDSHIFT_TABLE']}
            WHERE _process_date = '{process_date}';
        """,
    },
    redshift_tmp_dir=args.get("TempDir", "s3://aws-glue-temporary/"),
    transformation_ctx="redshift_sink",
)

final_count = df_to_load.count()
logger.info(f"Job concluído. {final_count} registros carregados no Redshift.")
job.commit()
