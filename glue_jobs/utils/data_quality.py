"""
utils/data_quality.py
----------------------
Executa verificações de qualidade de dados e retorna relatório.
"""

from typing import Dict, Tuple


def run_quality_checks(
    df,
    checks: Dict[str, bool],
) -> Tuple[bool, Dict[str, bool]]:
    """
    Recebe um dict {nome_check: resultado_booleano} e retorna
    (todos_passaram, relatorio_detalhado).

    Uso:
        quality_passed, report = run_quality_checks(df, {
            "no_nulls": df.filter(col("id").isNull()).count() == 0,
            "positive_amount": df.filter(col("amount") < 0).count() == 0,
        })
    """
    report: Dict[str, bool] = {}

    for check_name, result in checks.items():
        report[check_name] = bool(result)

    all_passed = all(report.values())
    return all_passed, report


def assert_min_row_count(df, min_count: int, label: str = "dataset") -> None:
    """Lança exceção se o DataFrame tiver menos linhas que o mínimo esperado."""
    actual = df.count()
    if actual < min_count:
        raise ValueError(
            f"[Quality] {label}: esperado mínimo {min_count} linhas, "
            f"encontrado {actual}."
        )


def assert_no_nulls(df, cols: list, label: str = "") -> None:
    """Lança exceção se qualquer coluna da lista tiver valores nulos."""
    from pyspark.sql import functions as F

    null_counts = df.select(
        [F.count(F.when(F.col(c).isNull(), c)).alias(c) for c in cols]
    ).collect()[0].asDict()

    violations = {c: v for c, v in null_counts.items() if v > 0}
    if violations:
        raise ValueError(
            f"[Quality] {label} Colunas com nulos: {violations}"
        )
