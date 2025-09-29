"""
Author: Gerardo Jaramillo
Email: me@gerardojaramillo.dev
Created: 2025-Sep-29
Description: Este script carga datos desde un archivo CSV usando PySpark
             y aplica transformaciones básicas.

Usage:
    poetry run python src/lab/main.py
    poetry run lab-python-pyspark
"""

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.types import (
    DataType,
    DateType,
    StringType,
    StructField,
    StructType,
)

base_dir = Path(__file__).resolve().parent
csv_path = str(base_dir / "resources" / "demo.csv")


def main():
    spark = (
        SparkSession.builder.appName("Lab PySpark")
        .master("local[*]")
        .getOrCreate()
    )

    schema = (
        StructType()
        .add(StructField("name", StringType(), False))
        .add(StructField("paternal", StringType(), False))
        .add(StructField("maternal", StringType(), False))
        .add(StructField("birthday", DateType(), False))
        .add(StructField("gender", StringType(), False))
        .add(StructField("country", StringType(), False))
    )

    df = (
        spark.read.format("csv")
        .schema(schema)
        .option("header", "true")
        .load(csv_path)
    )

    df.printSchema()
    df.show()

    total = df.count()
    print(total)

    gender = df.select(col("gender")).groupBy(col("gender")).count()
    gender.show()

    spark.stop()


if __name__ == "__main__":
    main()
