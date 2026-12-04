"""Gemeinsame Test-Hilfen: eine lokale SparkSession fuer alle Spark-Tests (Java und PySpark noetig)."""
import os
import sys

import pytest

pyspark_sql = pytest.importorskip("pyspark.sql")


@pytest.fixture(scope="session")
def spark():
    os.environ["PYSPARK_PYTHON"] = sys.executable          # Worker = dieselbe Python-Version wie der Test
    s = (pyspark_sql.SparkSession.builder.master("local[2]").appName("tests")
         .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
         .config("spark.driver.bindAddress", "127.0.0.1")
         # kleine Dateisplits: auch eine kurze Test-FASTA wird in viele Partitionen zerlegt (wie ein ganzes Chromosom)
         .config("spark.hadoop.mapreduce.input.fileinputformat.split.maxsize", "4096")
         .getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()
