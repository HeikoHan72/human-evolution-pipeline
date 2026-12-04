"""Small unit tests for the pure helper functions (no Spark, no databases, no raw data needed)."""
import importlib
import importlib.util
import sys
from pathlib import Path

import pytest

SRC = Path(__file__).resolve().parents[1] / "src"
sys.path.insert(0, str(SRC))

cfg = importlib.import_module("00_config")
gf = pytest.importorskip("pysam") and importlib.import_module("genom_funktionen")


def test_ancestral_is_reference():
    assert gf.ahnenzustand_status("C", "T", "C") == "Referenz=ancestral"


def test_ancestral_is_alternative_and_case_insensitive():
    assert gf.ahnenzustand_status("C", "T", "t") == "Alt=ancestral"


def test_ancestral_matches_neither_allele():
    assert gf.ahnenzustand_status("C", "T", "G") == "weder_noch"


def test_ancestral_unknown_character():
    assert gf.ahnenzustand_status("C", "T", "N") == "kein_Ahnenzustand"


def test_genotype_text_never_turns_missing_into_homozygous_reference():
    assert gf.gt_text((0, 1)) == "0/1"
    assert gf.gt_text((None, 1)) == "./."
    assert gf.gt_text(None) == "./."


def test_first_value_of_info_tuple():
    assert gf._erster_wert((0.25, 0.5)) == 0.25
    assert gf._erster_wert(()) is None
    assert gf._erster_wert(None) is None


def test_config_regions_cover_their_genes():
    assert set(cfg.REGIONEN) == {"TLR", "STAT2", "OAS"}
    assert len(cfg.GENE) == 7
    for name, region in cfg.REGIONEN.items():
        assert region["start"] < region["ende"], name


def test_missing_secret_stops_with_clear_message(monkeypatch):
    monkeypatch.delenv("POSTGRES_PASSWORD", raising=False)
    with pytest.raises(SystemExit):
        cfg.env("POSTGRES_PASSWORD")


def test_gene_als_tupel_entspricht_den_bisherigen_listen_der_skripte_12_bis_14():
    """Dieselben sieben Gene, Regionen und Koordinaten wie vorher in den drei Skripten (hier fest eingetragen)."""
    assert cfg.gene_als_tupel() == [
        ("TLR10", "TLR", "chr4", 38772238, 38782990, "-"),
        ("TLR1", "TLR", "chr4", 38787569, 38805644, "-"),
        ("TLR6", "TLR", "chr4", 38822897, 38868390, "-"),
        ("STAT2", "STAT2", "chr12", 56341597, 56360107, "-"),
        ("OAS1", "OAS", "chr12", 112906962, 112933219, "+"),
        ("OAS3", "OAS", "chr12", 112938474, 112973251, "+"),
        ("OAS2", "OAS", "chr12", 112978519, 113011723, "+"),
    ]


def test_chromosomenliste_standard_sind_alle_22(monkeypatch):
    monkeypatch.delenv("GENOM_CHROMOSOMEN", raising=False)
    assert cfg.chromosomen_aus_umgebung() == list(range(1, 23))
    monkeypatch.setenv("GENOM_CHROMOSOMEN", "  ")
    assert cfg.chromosomen_aus_umgebung() == list(range(1, 23))


def test_chromosomenliste_aus_umgebung(monkeypatch):
    monkeypatch.setenv("GENOM_CHROMOSOMEN", "21")
    assert cfg.chromosomen_aus_umgebung() == [21]
    monkeypatch.setenv("GENOM_CHROMOSOMEN", "19, 20,21")
    assert cfg.chromosomen_aus_umgebung() == [19, 20, 21]


@pytest.mark.parametrize("text", ["0", "23", "abc", "21,x", "21,,22"])
def test_chromosomenliste_ungueltig_stoppt_mit_klarer_meldung(monkeypatch, text):
    monkeypatch.setenv("GENOM_CHROMOSOMEN", text)
    with pytest.raises(SystemExit):
        cfg.chromosomen_aus_umgebung()


def _frische_config():
    """00_config als eigene Modulinstanz laden, damit die gemeinsame `cfg` in anderen Tests unveraendert bleibt."""
    spec = importlib.util.spec_from_file_location("config_frisch", SRC / "00_config.py")
    modul = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(modul)
    return modul


def test_ausgabeordner_ist_per_umgebungsvariable_umlenkbar(monkeypatch, tmp_path):
    monkeypatch.delenv("GENOM_AUSGABE", raising=False)
    standard = _frische_config()
    assert standard.AUSGABE == standard.BASIS / "Ausgabe"
    monkeypatch.setenv("GENOM_AUSGABE", str(tmp_path / "test_ausgabe"))
    assert _frische_config().AUSGABE == tmp_path / "test_ausgabe"
