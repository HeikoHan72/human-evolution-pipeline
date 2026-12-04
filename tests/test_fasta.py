"""Test der FASTA-Zeilennummerierung (Ahnenzustand) und der Zeilenlaenge aus der Datei, mit einer kleinen Test-FASTA."""
import importlib
import sys
from pathlib import Path

import pytest

pytest.importorskip("pysam")
pytest.importorskip("pyspark.sql")

SRC = Path(__file__).resolve().parents[1] / "src"
sys.path.insert(0, str(SRC))
gc = importlib.import_module("genom_chrom")

ZEILEN = 3000
LAENGE = 10


@pytest.fixture(scope="module")
def fasta(tmp_path_factory):
    """Kopfzeile plus 3000 Sequenzzeilen zu je 10 Zeichen; der Inhalt jeder Zeile ist ihre eigene Nummer."""
    pfad = tmp_path_factory.mktemp("fasta") / "test.fa"
    pfad.write_text(">ANCESTOR_test\n" + "".join(f"{i:0{LAENGE}d}\n" for i in range(ZEILEN)), encoding="ascii")
    return pfad


def test_datei_wird_in_viele_partitionen_zerlegt(spark, fasta):
    """Sonst waere der Reihenfolge-Test unten wertlos (eine Partition ist immer in Ordnung)."""
    assert spark.sparkContext.textFile(str(fasta)).getNumPartitions() > 1


def test_zeilennummer_stimmt_mit_dateireihenfolge(spark, fasta):
    zeilen = gc.lese_fasta_zeilen(spark, fasta).collect()
    assert len(zeilen) == ZEILEN
    falsch = [(r["zeile"], r["seq"]) for r in zeilen if r["seq"] != f"{r['zeile']:0{LAENGE}d}"]
    assert falsch == []


def test_zeile_null_ist_die_erste_sequenzzeile(spark, fasta):
    erste = gc.lese_fasta_zeilen(spark, fasta).orderBy("zeile").first()
    assert (erste["zeile"], erste["seq"]) == (0, "0" * LAENGE)


def test_zeilenlaenge_wird_aus_der_datei_gelesen(spark, fasta):
    assert gc.fasta_zeilenlaenge(spark, fasta) == LAENGE
