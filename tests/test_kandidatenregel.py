"""Test der Kandidatenregel (genom_spark.ergaenze_gruppen) mit einer lokalen SparkSession und konstruierten Zeilen.

Pro Gruppe mindestens ein Fall, dazu die Grenzen 3 % (Afrika, <=) und 5 % (Mittel der vier anderen Gruppen, >=).
Keine Rohdaten und keine Datenbanken noetig; Java und PySpark muessen installiert sein.
"""
import importlib
import os
import sys
from pathlib import Path

import pytest

pytest.importorskip("pysam")        # genom_funktionen importiert pysam
pyspark_sql = pytest.importorskip("pyspark.sql")

SRC = Path(__file__).resolve().parents[1] / "src"
sys.path.insert(0, str(SRC))
gs = importlib.import_module("genom_spark")

KAND = "geteilt_Neandertaler_nicht_afrikanisch"
SONST = "geteilt_Neandertaler_sonst"
DENI = "nur_Denisova_geteilt"
MENSCH = "nur_Mensch"
NICHT_ABGEDECKT = "archaisch_nicht_abgedeckt"
UNKLAR = "unklar_Ahnenzustand"

# Alle Faelle: ref = C, alt = T. "anc" ist der Ahnenzustand, af_* die Allelhaeufigkeit der ALT-Base je Grossgruppe.
# Genotypen: "0/1" = traegt die ALT-Base, "0/0" = traegt nur die REF-Base, None oder "./." = nicht abgedeckt.
# name: (anc, af_afr, af_amr, af_eas, af_eur, af_sas, altai, vindija, denisova, chagyrskaya, erwartete Gruppe)
FAELLE = {
    # --- Kandidaten, alle drei Bedingungen erfuellt
    "kandidat_alt_ist_abgeleitet":      ("C", 0.01, 0.10, 0.10, 0.10, 0.10, "0/1", "0/0", "0/0", "0/0", KAND),
    "kandidat_ref_ist_abgeleitet":      ("T", 0.99, 0.90, 0.90, 0.90, 0.90, "0/0", "1/1", "1/1", "1/1", KAND),
    "kandidat_ahnenzustand_klein":      ("c", 0.01, 0.10, 0.10, 0.10, 0.10, "0/1", "0/0", "0/0", "0/0", KAND),
    "ein_neandertaler_genuegt":         ("C", 0.01, 0.10, 0.10, 0.10, 0.10, "0/0", "0/1", "0/0", "0/0", KAND),
    "denisova_aendert_nichts":          ("C", 0.01, 0.10, 0.10, 0.10, 0.10, "0/1", "0/1", "0/1", "0/1", KAND),
    # --- Grenze Afrika: <= 3 %
    "grenze_afrika_genau_3_prozent":    ("C", 0.03, 0.10, 0.10, 0.10, 0.10, "0/1", "0/0", "0/0", "0/0", KAND),
    "grenze_afrika_knapp_ueber_3":      ("C", 0.0301, 0.10, 0.10, 0.10, 0.10, "0/1", "0/0", "0/0", "0/0", SONST),
    "afrika_zu_haeufig":                ("C", 0.20, 0.10, 0.10, 0.10, 0.10, "0/1", "0/0", "0/0", "0/0", SONST),
    # --- Grenze Nicht-Afrika: Mittel der vier Gruppen >= 5 %
    "grenze_nichtafrika_genau_5":       ("C", 0.01, 0.05, 0.05, 0.05, 0.05, "0/1", "0/0", "0/0", "0/0", KAND),
    "grenze_nichtafrika_knapp_unter_5": ("C", 0.01, 0.049, 0.049, 0.049, 0.049, "0/1", "0/0", "0/0", "0/0", SONST),
    "mittel_statt_einzelwert":          ("C", 0.01, 0.20, 0.0, 0.0, 0.0, "0/1", "0/0", "0/0", "0/0", KAND),   # Mittel genau 5 %
    "nichtafrika_zu_selten":            ("C", 0.01, 0.02, 0.02, 0.02, 0.02, "0/1", "0/0", "0/0", "0/0", SONST),
    # --- uebrige Gruppen
    "nur_denisova":                     ("C", 0.01, 0.10, 0.10, 0.10, 0.10, "0/0", "0/0", "0/1", "0/0", DENI),
    "nur_mensch":                       ("C", 0.01, 0.10, 0.10, 0.10, 0.10, "0/0", "0/0", "0/0", "0/0", MENSCH),
    "nicht_abgedeckt_null":             ("C", 0.01, 0.10, 0.10, 0.10, 0.10, None, None, None, None, NICHT_ABGEDECKT),
    "nicht_abgedeckt_punkt":            ("C", 0.01, 0.10, 0.10, 0.10, 0.10, "./.", "./.", "./.", "./.", NICHT_ABGEDECKT),
    "unklar_ahnenzustand":              ("N", 0.01, 0.10, 0.10, 0.10, 0.10, "0/1", "0/1", "0/1", "0/1", UNKLAR),
    "unklar_hat_vorrang":               ("-", 0.01, 0.10, 0.10, 0.10, 0.10, None, None, None, None, UNKLAR),
    # --- fehlende Haeufigkeit: Vergleich mit NULL ist nie wahr, also kein Kandidat
    "fehlende_afrika_haeufigkeit":      ("C", None, 0.10, 0.10, 0.10, 0.10, "0/1", "0/0", "0/0", "0/0", SONST),
}
SCHEMA = ("pos long, ref string, alt string, anc string, af_afr double, af_amr double, af_eas double, "
          "af_eur double, af_sas double, alt_n string, altai string, vindija string, denisova string, "
          "chagyrskaya string")
NAMEN = list(FAELLE)


@pytest.fixture(scope="module")
def spark():
    os.environ["PYSPARK_PYTHON"] = sys.executable          # Worker = dieselbe Python-Version wie der Test
    s = (pyspark_sql.SparkSession.builder.master("local[1]").appName("test_kandidatenregel")
         .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
         .config("spark.driver.bindAddress", "127.0.0.1").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def _tabelle(spark):
    zeilen = []
    for nr, name in enumerate(NAMEN):
        anc, *rest = FAELLE[name][:-1]
        zeilen.append((nr, "C", "T", anc, *rest[:5], "T", *rest[5:]))   # alt_n = alt: gleiche Alt-Base im archaischen Genom
    return spark.createDataFrame(zeilen, SCHEMA)


@pytest.fixture(scope="module")
def ergebnis(spark):
    df = gs.ergaenze_gruppen(_tabelle(spark))
    return {NAMEN[r["pos"]]: r["gruppe"] for r in df.select("pos", "gruppe").collect()}


@pytest.mark.parametrize("name", NAMEN)
def test_gruppe(ergebnis, name):
    assert ergebnis[name] == FAELLE[name][-1]


def test_jede_gruppe_kommt_vor():
    erwartet = {KAND, SONST, DENI, MENSCH, NICHT_ABGEDECKT, UNKLAR}
    assert {f[-1] for f in FAELLE.values()} == erwartet


def test_schwellen_sind_einstellbar(spark):
    """Ein Fall, der mit den Standardwerten SONST ist, wird mit gelockerten Schwellen zum Kandidaten."""
    zeile = [(0, "C", "T", "C", 0.08, 0.30, 0.30, 0.30, 0.30, "T", "0/1", "0/0", "0/0", "0/0")]
    df = spark.createDataFrame(zeile, SCHEMA)
    assert gs.ergaenze_gruppen(df).first()["gruppe"] == SONST
    assert gs.ergaenze_gruppen(df, afr_max=0.10, nichtafr_min=0.20).first()["gruppe"] == KAND
