"""
utils/transformations.py
-------------------------
Funções reutilizáveis de transformação PySpark.
Cada função segue o padrão .transform() do Spark para encadeamento fluente.
"""

from datetime import datetime
from typing import List

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType


def clean_strings(df: DataFrame, cols: List[str]) -> DataFrame:
    """Remove espaços extras e padroniza para title case nas colunas informadas."""
    for col in cols:
        if col in df.columns:
            df = df.withColumn(col, F.initcap(F.trim(F.col(col))))
    return df


def fill_nulls(
    df: DataFrame,
    str_cols: List[str] = None,
    num_cols: List[str] = None,
) -> DataFrame:
    """
    Preenche nulos:
      - Colunas string  → 'unknown'
      - Colunas numéricas → 0
    """
    str_cols = str_cols or []
    num_cols = num_cols or []

    fill_map = {}
    for col in str_cols:
        if col in df.columns:
            fill_map[col] = "unknown"
    for col in num_cols:
        if col in df.columns:
            fill_map[col] = 0

    return df.fillna(fill_map) if fill_map else df


def standardize_dates(df: DataFrame, date_cols: List[str]) -> DataFrame:
    """
    Converte colunas de data (string ou date) para TimestampType UTC.
    Tenta múltiplos formatos comuns.
    """
    formats = [
        "yyyy-MM-dd HH:mm:ss",
        "yyyy-MM-dd'T'HH:mm:ss",
        "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'",
        "yyyy-MM-dd",
        "dd/MM/yyyy",
        "MM/dd/yyyy",
    ]

    for col in date_cols:
        if col not in df.columns:
            continue

        # Tenta converter cada formato; usa o primeiro que funcionar
        parsed = None
        for fmt in formats:
            attempt = F.to_timestamp(F.col(col).cast("string"), fmt)
            parsed = attempt if parsed is None else F.coalesce(parsed, attempt)

        df = df.withColumn(col, parsed.cast(TimestampType()))

    return df


def add_audit_columns(df: DataFrame, process_date: str) -> DataFrame:
    """
    Adiciona colunas de auditoria padrão ao DataFrame.
      _processed_at  : timestamp da execução do job
      _process_date  : data de referência do processamento (string YYYY-MM-DD)
    """
    return df.withColumn(
        "_processed_at", F.lit(datetime.utcnow().isoformat()).cast(TimestampType())
    ).withColumn(
        "_process_date", F.lit(process_date)
    )


def cast_schema(df: DataFrame, schema_map: dict) -> DataFrame:
    """
    Faz cast explícito de colunas conforme dicionário {coluna: tipo_spark}.

    Exemplo:
        cast_schema(df, {"amount": DecimalType(18,2), "quantity": IntegerType()})
    """
    for col, dtype in schema_map.items():
        if col in df.columns:
            df = df.withColumn(col, F.col(col).cast(dtype))
    return df


def deduplicate(df: DataFrame, pk_cols: List[str], order_col: str = "updated_at") -> DataFrame:
    """
    Remove duplicatas mantendo o registro mais recente por chave primária.
    Útil para fontes com CDC (Change Data Capture).
    """
    from pyspark.sql.window import Window

    window = Window.partitionBy(pk_cols).orderBy(F.col(order_col).desc())

    return (
        df.withColumn("_row_num", F.row_number().over(window))
          .filter(F.col("_row_num") == 1)
          .drop("_row_num")
    )
