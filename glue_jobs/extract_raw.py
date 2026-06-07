"""
AWS Glue Job: extract_raw.py
----------------------------
Extrai dados de uma fonte (S3, JDBC, API) e grava na camada Raw do S3
no formato Parquet particionado por data.

Parâmetros do job (passados via --job-bookmark-option e args):
  --SOURCE_PATH     : s3://bucket/source/
  --RAW_PATH        : s3://bucket/raw/
  --DATABASE_NAME   : nome do banco no Glue Catalog
  --TABLE_NAME      : nome da tabela de origem no Glue Catalog
"""

import sys
from datetime import datetime

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F

# ── Inicialização ──────────────────────────────────────────────────────────────

args = getResolvedOptions(
    sys.argv,
    ["JOB_NAME", "SOURCE_PATH", "RAW_PATH", "DATABASE_NAME", "TABLE_NAME"],
)

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

logger = glueContext.get_logger()
logger.info(f"Iniciando job: {args['JOB_NAME']}")

# ── Extração via Glue Data Catalog ─────────────────────────────────────────────

logger.info(f"Lendo tabela {args['DATABASE_NAME']}.{args['TABLE_NAME']}")

dynamic_frame = glueContext.create_dynamic_frame.from_catalog(
    database=args["DATABASE_NAME"],
    table_name=args["TABLE_NAME"],
    transformation_ctx="datasource",
)

df = dynamic_frame.toDF()
record_count = df.count()
logger.info(f"Registros extraídos: {record_count}")

if record_count == 0:
    logger.info("Nenhum dado encontrado. Encerrando job.")
    job.commit()
    sys.exit(0)

# ── Adição de metadados de ingestão ───────────────────────────────────────────

now = datetime.utcnow()

df = df.withColumn("_ingested_at", F.lit(now.isoformat())) \
       .withColumn("_source_table", F.lit(f"{args['DATABASE_NAME']}.{args['TABLE_NAME']}")) \
       .withColumn("_year",  F.lit(now.year)) \
       .withColumn("_month", F.lit(now.month)) \
       .withColumn("_day",   F.lit(now.day))

# ── Escrita no S3 Raw (Parquet, particionado por data) ────────────────────────

raw_output_path = args["RAW_PATH"].rstrip("/") + f"/{args['TABLE_NAME']}"

logger.info(f"Gravando dados em: {raw_output_path}")

(
    df.write
    .mode("append")
    .partitionBy("_year", "_month", "_day")
    .parquet(raw_output_path)
)

logger.info(f"Job concluído. {record_count} registros gravados em {raw_output_path}")
job.commit()
