"""O numero de colunas de cada INSERT precisa bater com os valores enviados pelo codigo."""

import re

import pytest

from src.pipeline.alerts import ALERTS_UPSERT_SQL
from src.pipeline.gold import GOLD_INDICATORS_UPSERT_SQL, GOLD_SUMMARY_UPSERT_SQL
from src.pipeline.silver import SILVER_UPSERT_SQL


@pytest.mark.parametrize(
    ("sql", "values_per_row"),
    [
        (SILVER_UPSERT_SQL, 10),
        (GOLD_INDICATORS_UPSERT_SQL, 14),
        (GOLD_SUMMARY_UPSERT_SQL, 9),
        (ALERTS_UPSERT_SQL, 8),
    ],
)
def test_insert_columns_match_row_size(sql, values_per_row):
    columns = re.search(r"INSERT INTO \S+ \((.*?)\)\s*VALUES", sql, re.S).group(1)
    assert len(columns.split(",")) == values_per_row
