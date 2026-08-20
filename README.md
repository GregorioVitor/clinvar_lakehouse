# ClinVar Variant Lakehouse
![tests](https://github.com/GregorioVitor/clinvar_lakehouse/actions/workflows/tests.yml/badge.svg)

End-to-end data pipeline over the [ClinVar](https://www.ncbi.nlm.nih.gov/clinvar/) (NCBI) dataset, built on **Azure Databricks** with a **medallion architecture** (bronze → silver → gold) and a final layer modeled as a **data warehouse** (star schema with a bridge table) ready for BI.

Portfolio project focused on **Data Engineering**: cloud storage ingestion, distributed transformation in PySpark, data versioning with Delta Lake, governance with Unity Catalog, and dimensional modeling.

---

## Stack

| Layer | Technology |
|---|---|
| Cloud | Microsoft Azure |
| Storage | Azure Data Lake Storage Gen2 (ADLS Gen2) |
| Processing | Azure Databricks (serverless compute) + PySpark |
| Table format | Delta Lake |
| Governance / access | Unity Catalog (storage credential + external location) |
| Modeling | Star schema (fact + dimensions + N:N bridge) |

---

## Architecture

```
NCBI FTP (variant_summary.txt.gz)
          │
          ▼
   ┌──────────────┐     ┌──────────────┐     ┌──────────────┐
   │   BRONZE     │     │    SILVER    │     │     GOLD     │
   │  raw / as-is │ ──▶ │ clean/typed  │ ──▶ │ star schema  │
   └──────────────┘     └──────────────┘     └──────────────┘
   Delta @ ADLS Gen2    Delta @ ADLS Gen2    Delta @ ADLS Gen2
     9,044,810 rows       4,486,273 rows       6 dimensional tables
```

- **Bronze (raw):** faithful copy of the source file, everything as string, with metadata columns (`ingestion_timestamp`, `source_file`). Only normalization: column names (Delta requirement). Goal: reproducibility.
- **Silver (cleaned):** filter to the GRCh38 assembly, proper typing (positions → integer, dates → date), clinical significance standardization, duplicate removal, invalid record filtering. One reliable row per variant.
- **Gold (star schema):** fact table + four dimensions + one bridge table. Layer ready for Power BI / analytical queries.

---

## Dimensional model (gold layer)

```
                   dim_gene
                       │
  dim_variant_type ── fact_variant ── dim_clinical_significance
                       │
             bridge_variant_condition ── dim_condition
```

| Table | Type | Grain / content |
|---|---|---|
| `fact_variant` | Fact | One variant (GRCh38); FKs to dimensions + attributes |
| `dim_gene` | Dimension | Unique gene (GeneID, GeneSymbol, HGNC_ID) |
| `dim_clinical_significance` | Dimension | Standardized clinical significance categories |
| `dim_variant_type` | Dimension | Variant types (SNV, Deletion, etc.) |
| `dim_condition` | Dimension | Unique diseases/phenotypes |
| `bridge_variant_condition` | Bridge (N:N) | Links variants to multiple conditions |

**Surrogate keys:** each dimension uses an artificial integer key (`*_sk`), isolating the model from changes in the source keys — standard data-warehouse practice.

**Bridge table:** ClinVar's `PhenotypeList` field carries several diseases per variant (separated by `|`). Since one variant has several conditions and one condition appears in several variants (many-to-many relationship), the correct modeling uses a bridge table, fed by `split` + `explode`.

---

## Example queries (analytical validation)

The model answers questions such as:

```sql
-- Pathogenic variants per gene
SELECT g.GeneSymbol, COUNT(*) AS n_pathogenic
FROM clinvar.gold.fact_variant f
JOIN clinvar.gold.dim_gene g ON f.gene_sk = g.gene_sk
JOIN clinvar.gold.dim_clinical_significance cs ON f.clinsig_sk = cs.clinsig_sk
WHERE cs.clinical_significance = 'Pathogenic'
GROUP BY g.GeneSymbol
ORDER BY n_pathogenic DESC;
```

The result is validated by domain knowledge: the top genes (BRCA2, BRCA1, ATM, APC, MLH1, MSH2, PALB2, NF1, LDLR...) are exactly the most-cataloged hereditary-disease genes in ClinVar — a sign that the dimensional joins are correct.

---

## Dataset

- **Source:** ClinVar `variant_summary.txt` (NCBI), public TSV file.
- **URL:** `https://ftp.ncbi.nlm.nih.gov/pub/clinvar/tab_delimited/variant_summary.txt.gz`
- **Content:** each row is a genetic variant, with its associated gene, type, clinical significance, and linked condition/disease.
- **Scale:** ~9 million rows / ~3.8 GB decompressed — large enough to justify distributed processing, yet tabular enough to keep the focus on engineering.

> Only public, de-identified data is used.

---

## Architecture decisions and obstacles solved

A record of the technical decisions and real problems faced during development — the most instructive part of the project.

### Serverless compute instead of a classic cluster
The workspace was provisioned as a **Serverless Workspace** (a new type, default in many recent Azure accounts), which **does not offer classic cluster creation**. Rather than recreating the environment as Hybrid, the choice was to proceed with **serverless compute** — sufficient for the volume and aligned with the platform's direction.

### Unity Catalog for ADLS Gen2 access
On serverless, SAS-token access is not supported. Adopted **Unity Catalog with storage credential + external location**, authenticating via a **managed identity** (Access Connector) — notebooks access `abfss://…` with no secrets in the code.

### Permission scope and the "user delegation key"
Writing to ADLS initially failed with `PERMISSION_DENIED: user delegation key is not authorized`. Cause: the `Storage Blob Data Contributor` role must be at the **Storage Account** scope (not just the container) to allow generating the user delegation SAS that serverless uses to write. Reassigning the role at the correct scope fixed it.

### Column names invalid for Delta
ClinVar brings columns like `RS# (dbSNP)` and `nsv/esv (dbVar)`, with characters (`#`, space, `/`, parentheses) forbidden by Delta. Solution: column-name sanitization at bronze ingestion (regex → underscore).

### Resilient date parsing
`LastEvaluated` contains `-` for "not evaluated". `to_date` in strict mode throws; it was replaced with `try_to_date`, which returns NULL on invalid values without breaking the pipeline.

### Surrogate key stability (subtle bug)
`monotonically_increasing_id()` is **not deterministic** across recomputations of a DataFrame: using a dimension in memory in a join let Spark **recompute** the IDs, misaligning the fact keys. The pipeline **ran without any error but produced an incorrect result** — detected only by inspecting the values (obscure genes at the top instead of BRCA/MLH1). Fix: **write each dimension to Delta and re-read it** before using it in joins, freezing the surrogate keys. Lesson: "runs without error" ≠ "is correct"; validation with domain knowledge is essential.

### File events disabled (optional)
The external location's "Test connection" fails only on **file events** (an optional feature for Auto Loader at scale, requiring additional roles). Read/write/list work — the external location is fully functional for the pipeline.

---

## Environment setup (reproducible summary)

Prerequisites: Azure subscription, Storage Account with **hierarchical namespace** (ADLS Gen2) and a container, Azure Databricks workspace.

1. **Access Connector for Azure Databricks** — create in the Azure portal (generates a managed identity).
2. **Role on the Storage Account** — assign `Storage Blob Data Contributor` to the managed identity, **at the Storage Account scope**.
3. **Storage credential** (Databricks → Catalog → External Data) — Managed Identity type, with the full Resource ID of the Access Connector.
4. **External location** — URL `abfss://<container>@<storage-account>.dfs.core.windows.net/`, using the credential.
5. **Test connection** — read/write/list should pass.

---

## Testing

Business logic lives in `src/transformations.py` as **pure functions** (DataFrame in → DataFrame out), unit-tested with pytest on a local SparkSession (no Databricks needed).

```bash
cd clinvar-lakehouse
pip install -r requirements.txt
python -m pytest -v          # 26 tests
```

The tests cover edge cases such as clinical-significance rule ordering (ensuring `Pathogenic/Likely pathogenic` is not misclassified as `Pathogenic`) and the one-to-many explode that underpins the N:N bridge.

---

## Repository structure

```
clinvar-lakehouse/
├── README.md
├── notebooks/
│   ├── 00_ingest_bronze.py     # NCBI download + sanitization + bronze write
│   ├── 01_transform_silver.py  # GRCh38 filter, typing, standardization (PySpark)
│   └── 02_model_gold.py        # star schema + bridge (dimensional modeling)
├── src/
│   ├── config.py               # paths, table names
│   └── transformations.py      # reusable (pure) PySpark functions
├── tests/
│   └── test_transformations.py # unit tests (pytest)
├── docs/
│   └── star_schema.png         # dimensional model diagram
├── pytest.ini
└── requirements.txt
```

---

## Status

- [x] Environment setup (Storage, Databricks, Unity Catalog, external location)
- [x] Bronze — ClinVar ingestion (9,044,810 rows)
- [x] Silver — cleaning, GRCh38 filter, typing (4,486,273 rows)
- [x] Gold — star schema + bridge table (validated)
- [x] Refactor transformations into `src/` + unit tests (pytest, 26 tests)
- [ ] Star schema diagram
- [ ] Power BI dashboard

---

