<p align="center">
  <img src="docs/img/banner.jpg" width="90%" alt="Faces from chimpanzee to present-day human overlaid with DNA and data points, above a chart of candidate alleles per 1 Mb window across 22 chromosomes">
</p>

<p align="center"><sub>Banner: portrait artwork generated with ChatGPT to my specification; the chart in the lower part was added with Claude from this project's own scan results.</sub></p>

# Project Human Evolution

[![CI](https://github.com/HeikoHan72/human-evolution-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/HeikoHan72/human-evolution-pipeline/actions/workflows/ci.yml)
![Python 3.11](https://img.shields.io/badge/python-3.11-blue)
![Spark 3.5.9](https://img.shields.io/badge/PySpark-3.5.9-orange)
![License: MIT](https://img.shields.io/badge/license-MIT-green)

**Which of our DNA variants look like Neandertal inheritance?** A Spark pipeline over the full 1000 Genomes
data set (61.6 million SNVs, 3,202 people) that tests Neandertal candidate alleles in immune-gene regions
(OAS1/2/3, TLR1/6/10, STAT2) and scans all 22 autosomes. The results are loaded into PostgreSQL, MongoDB and
Neo4j and shown in an offline dashboard.

**[Live dashboard](https://HeikoHan72.github.io/human-evolution-pipeline/)** (German labels) ·
**[Full documentation (PDF, German)](docs/Projekt_Evolution_Dokumentation.pdf)** ·
**[Deutsche Kurzfassung](README.de.md)**

> Final project of the AI Engineer programme, module 5 "Big Data Engineering". Author: Heiko Han.
> Developed with AI assistance (Claude); the method, checks and decisions are documented in the PDF.

The results are **hints on candidate alleles in regions, not a genome-wide Neandertal share.**

## Results

| | |
|---|---|
| Biallelic SNVs analysed (GRCh38, chr 1-22) | 61,599,150 |
| Candidate alleles | 88,632 (0.14 %) |
| Candidates in the pilot regions | 81 (OAS 51 of 1,989 SNVs; TLR 30 of 2,391; STAT2 0 of 258) |
| People / populations | 3,202 / 26 (AFR 893, AMR 490, EAS 585, EUR 633, SAS 601) |
| Archaic genomes | 4 (Altai, Vindija, Chagyrskaya Neandertals; Denisova) |
| Candidates carried by all 3 Neandertals | 67,992 (76.7 %) |

- **Positive control works.** OAS1/2/3 on chromosome 12 is the best-documented Neandertal locus of the three
  pilot regions (Sams et al. 2016) and yields 51 candidates.
- **The pattern follows ancestry.** Mean derived-allele frequency over all candidates is 8.6 to 11.8 % in
  Europeans, East Asians, South Asians and Americans, but only 0.3 to 2.6 % in the African populations
  (the two highest, ASW and ACB, are admixed populations with known European ancestry).
- **Candidates are clustered, not independent.** Neighbouring candidates are inherited together (haplotype
  blocks), so a tall bar in the genome scan is not many independent events. Why individual windows stand out
  was not investigated.

<p align="center">
  <img src="docs/img/ergebnis_gruppen.png" width="85%" alt="Variants by group">
</p>
<p align="center">
  <img src="docs/img/ergebnis_karte.png" width="85%" alt="Candidate frequency in 26 populations">
</p>
<p align="center">
  <img src="docs/img/ergebnis_scan.png" width="97%" alt="Genome scan in 1 Mb windows">
</p>

## Superset dashboard

Besides the offline dashboard, the PostgreSQL database `genom` (script 12) is connected to **Apache Superset 6.0.0**.
Three charts on the tables `haeufigkeiten`, `scan_1mb` and `kandidaten`: mean candidate-allele frequency per
population, candidates per chromosome, and candidates per pilot gene (STAT2 shows the negative result).
Setup, import of the exported dashboard and notes: [superset/README.md](superset/README.md).

<p align="center">
  <img src="superset/dashboard.jpg" width="97%" alt="Superset dashboard with three charts">
</p>

## Method in one paragraph

Every SNV of 1000 Genomes is joined with the **ancestral base** (Ensembl Ancestral Alleles, release 112) and
the genotypes of four archaic genomes. A variant becomes a **candidate** (group
`geteilt_Neandertaler_nicht_afrikanisch`) if

1. at least one of the three Neandertals carries the derived (non-ancestral) base, **and**
2. the derived base is rare in Africans (AFR frequency <= 3 %), **and**
3. it is more common in non-Africans (mean of AMR/EAS/EUR/SAS >= 5 %).

The derived base is a role per site, not a fixed letter. Condition 2 is part of the rule, so "rare in Africa"
is not independent evidence for archaic origin. The 3 % / 5 % thresholds are my own decisions. The unweighted mean in
condition 3 gives each of the four non-African superpopulations equal influence in candidate selection, independent of
differences in sample size. As a
sensitivity check on chr12, a mean weighted by sample size (1000 Genomes phase 3 group sizes, not re-checked
against the VCF) selects 7,014 instead of 6,936 variants; 6,845 are in both sets.

## Architecture

```mermaid
flowchart LR
    A[1000 Genomes VCF<br/>29 GB] --> S
    B[Archaic BCF<br/>Skov et al.] --> P[bcftools<br/>preprocessing] --> S
    C[Ensembl ancestral<br/>alleles] --> S
    S[08 Spark: join + group<br/>Parquet per chromosome] --> G[09 scan per 1 Mb]
    S --> F[10 frequencies<br/>per population]
    F --> E[11 CSV export]
    E --> PG[(12 PostgreSQL)]
    E --> MG[(13 MongoDB)]
    E --> NE[(14 Neo4j)]
    G --> D[15/16 offline dashboard]
    F --> D
    AF{{Airflow DAG<br/>genom_pipeline.py}} -. runs 08 to 14 .-> S
```

| Step | Script | What it does |
|---|---|---|
| 01-07 | `src/01_*.py` ... `07_*.py` | Development and cross-checks on the pilot regions |
| 08 | `src/08_alle_chromosomen.py` | Spark: VCF + ancestral state + archaic genotypes, grouping, Parquet per chromosome; skips finished chromosomes |
| 09 | `src/09_scan_pro_megabase.py` | Candidates per 1 Mb window (Spark SQL, window function) |
| 10 | `src/10_kandidaten_populationen.py` | Derived-allele frequency per candidate and population (broadcast join, `posexplode`) |
| 11 | `src/11_export_fuer_datenbanken.py` | CSV export |
| 12 | `src/12_postgres_genom.py` | PostgreSQL: 6 tables, view, keys and indexes after bulk `COPY`, 5 queries |
| 13 | `src/13_mongodb_genom.py` | MongoDB: 88,632 documents with embedded frequencies, 4 aggregation pipelines |
| 14 | `src/14_neo4j_genom.py` | Neo4j: the 81 pilot candidates as a graph, 4 Cypher queries |
| 15-16 | `src/15_*.py`, `src/16_*.py` | Dashboard data and a single self-contained HTML file |
| DAG | `src/genom_pipeline.py` | Airflow DAG running 08 to 14 |

Shared code: `src/00_config.py` (paths, genes, regions), `genom_funktionen.py`, `genom_spark.py`, `genom_chrom.py`.
Script names and comments are in German (course language).

Spark runs locally (`local[4]`, 4 GB, 16 shuffle partitions).

## Quickstart

Requirements: Python 3.11, Java (OpenJDK 21), `bcftools`, and for steps 12-14 PostgreSQL, MongoDB and Neo4j
(running locally or started with `docker compose up -d`, passwords from `.env`).

```bash
git clone https://github.com/HeikoHan72/human-evolution-pipeline.git && cd human-evolution-pipeline
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

cp .env.example .env          # fill in database passwords, never commit .env
```

**Raw data (about 80 GB) is not part of this repository.** Download it from the sources below into
`data/Datensätze/` (or point `GENOM_BASIS` in `.env` elsewhere). The expected layout and file names are set in
`src/00_config.py`. Then:

```bash
scripts/preprocess_archaic.sh                 # one-off: archaic BCF -> TSV
python src/08_alle_chromosomen.py             # hours on a laptop
python src/09_scan_pro_megabase.py
python src/10_kandidaten_populationen.py
python src/11_export_fuer_datenbanken.py
GENOM_NEU_AUFBAUEN=1 python src/12_postgres_genom.py   # rebuild only on explicit request
python src/13_mongodb_genom.py
python src/14_neo4j_genom.py
python src/15_dashboard_daten.py && python src/16_dashboard_bauen.py
```

Without the raw data you can still open the result files in `results/` and the dashboard in `docs/index.html`.

Small test run on one chromosome, writing to a separate empty folder (the folder above it must exist; steps 12-14
are left out because they rebuild the databases):

```bash
export GENOM_AUSGABE=/path/to/empty/test_output GENOM_CHROMOSOMEN=21
python src/08_alle_chromosomen.py && python src/09_scan_pro_megabase.py
python src/10_kandidaten_populationen.py && python src/11_export_fuer_datenbanken.py
```

Tests and lint (no raw data needed):

```bash
pip install -r requirements-dev.txt
ruff check src && pytest
```

## Data sources

| Role | Data set | Licence |
|---|---|---|
| Present-day humans | 1000 Genomes, NYGC 30x, 3,202 people, phased VCF, GRCh38 | see source |
| Neandertals, Denisova | Skov et al., archaic variants (hg38), [Zenodo 13368126](https://zenodo.org/records/13368126) | CC BY 4.0 |
| Ancestral state | Ensembl Ancestral Alleles, release 112 | see source |
| Early human (pilot only) | Ust'-Ishim, VCF (hg19), lifted to hg38 | see source |
| Gene coordinates | NCBI GRCh38.p14 annotation | see source |

Exact download links are in the [documentation](docs/Projekt_Evolution_Dokumentation.pdf), section 2.
The licence terms of the sources other than Zenodo were not checked individually; no raw data is redistributed here.

## Limitations

Stated plainly, because they matter more than the headline numbers:

- **Candidates, not proof.** The rule finds variants that are consistent with Neandertal inheritance. It does not
  establish origin, and it says nothing about a genome-wide Neandertal percentage.
- **Two person sets.** The candidate rule uses the allele frequencies from the VCF INFO fields for the 2,504
  unrelated people. The per-population frequencies in step 10 (dashboard, databases) use the 2,590 founders
  (no parents in the data set) of all 3,202 people. A table row can therefore show an AFR value slightly above
  3 % although the rule says <= 3 %.
- **Literature checked for OAS only** (Sams et al. 2016, Genome Biology, DOI 10.1186/s13059-016-1098-6).
  Literature on TLR1/6/10 and STAT2 was not verified.
- **Pipeline testing.** CI runs `ruff` and `pytest` on every push. The tests cover the helper functions and the
  candidate rule (one case per group, both thresholds at their boundary, local SparkSession). The whole Airflow DAG
  (tasks 08 to 14) was run in one `airflow dags test` run on chromosome 21 and in a second run on chromosomes 4 and 12,
  which contain the pilot regions, each from an empty output folder and empty test databases (`docker-compose.yml`);
  all seven tasks succeeded both times.
  - Chromosomes 4 and 12 (test run on December 7, 2026, code state `e01610b`): 7,143,652 SNVs, 13,203
    candidates (chr4 6,267, chr12 6,936, equal to the full run), 343,278 frequency rows (13,203 x 26). Neo4j holds
    the 81 pilot candidates (OAS 51, TLR 30) as a graph of 126 nodes and 2,536 relationships. STAT2 again has 0
    candidates. Log: [docs/validation/dag_test_chromosom_4_12.log](docs/validation/dag_test_chromosom_4_12.log) (copy
    with paths, host name and IP address replaced, colour codes removed and carriage returns turned into line breaks;
    details in the header of the file). The "expected" values printed by scripts 12 and 13 refer to the full run over
    all 22 chromosomes.
  - In an earlier single-task test, the result of tasks 08 to 11 was row-for-row identical to the earlier full run for
    chromosome 21. For chromosomes 4 and 12 only the counts were compared, not the rows.
  - Not done: a scheduled DAG run of the whole chain over all 22 chromosomes, and an Airflow webserver/scheduler setup.
- **Thresholds** (3 % / 5 %) are own decisions and were not tuned or validated.
- **Boundary rounding.** Where the reference base is the derived base, the frequency is computed as 1 - AF. In
  floating point, 1 - 0.97 is slightly above 0.03, so a variant with an African frequency of exactly 97 % is just
  outside the 3 % limit. This only matters for values exactly on a threshold.
- The quality of the archaic genotype calls was taken from the source as is.

## Roadmap

- [x] Apache Superset dashboard on the PostgreSQL database (`superset/`, three charts), in addition to the
      offline dashboard. Still open: more charts (candidate strength, genome scan per window).
- [x] `docker-compose.yml` for the three databases.
- [x] Run the Spark tasks through the Airflow DAG from an empty output folder (chromosome 21, steps 08 to 11).
- [x] Define the gene list once (`00_config.py`) and import it in 12-14.
- [x] Run steps 12 to 14 through the DAG against separate test databases (`docker-compose.yml`, chromosome 21, and chromosomes 4 and 12 with the pilot regions).

## Repository layout

```
src/        pipeline scripts and shared modules
scripts/    one-off preprocessing (bcftools)
tests/      unit tests: helper functions and the candidate rule (local SparkSession)
results/    small result files (scan per 1 Mb, mean frequency per population)
docs/       GitHub Pages dashboard (index.html), images, documentation PDF
```

## References

- Sams et al. (2016), Adaptively introgressed Neandertal haplotype at the OAS locus functionally impacts innate
  immune responses in humans. *Genome Biology*. DOI 10.1186/s13059-016-1098-6
- Skov et al., Archaic variants from Altai, Vindija, Chagyrskaya and Denisova (hg38). Zenodo,
  DOI 10.5281/zenodo.13368126

## Licence

Code: [MIT](LICENSE). The data sets keep their own licences.
