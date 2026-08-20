"""
Transformation functions for the ClinVar Lakehouse pipeline.

Every function here is "pure" in the data-engineering sense: it takes a DataFrame
(and parameters) and returns a new DataFrame, with no side effects (no writes, no
disk reads, no global state). This makes them unit-testable in isolation with
pytest + a local SparkSession.

The notebooks (00/01/02) import and orchestrate these functions; the business
logic lives here.
"""

import re
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


# ---------------------------------------------------------------------------
# Bronze
# ---------------------------------------------------------------------------

# Characters not allowed in column names by the Delta format.
_INVALID_COL_CHARS = r"[ ,;{}()\n\t=/#]"


def sanitize_column_name(name: str) -> str:
    """Normalize a column name so it is valid in Delta.

    Replaces invalid characters (` ,;{}()\\n\\t=/#`) with underscores, collapses
    repeated underscores and strips them from the edges.

    >>> sanitize_column_name("RS# (dbSNP)")
    'RS_dbSNP'
    >>> sanitize_column_name("#AlleleID")
    'AlleleID'
    >>> sanitize_column_name("nsv/esv (dbVar)")
    'nsv_esv_dbVar'
    """
    clean = re.sub(_INVALID_COL_CHARS, "_", name)
    clean = re.sub(r"_+", "_", clean).strip("_")
    return clean


def sanitize_columns(df: DataFrame) -> DataFrame:
    """Apply `sanitize_column_name` to every column of a DataFrame."""
    renamed = [
        F.col(f"`{c}`").alias(sanitize_column_name(c))
        for c in df.columns
    ]
    return df.select(*renamed)


# ---------------------------------------------------------------------------
# Silver
# ---------------------------------------------------------------------------

def filter_assembly(df: DataFrame, assembly: str = "GRCh38",
                    assembly_col: str = "Assembly") -> DataFrame:
    """Keep only the rows for a given genome assembly (default GRCh38)."""
    return df.filter(F.col(assembly_col) == assembly)


def standardize_clinical_significance(
    df: DataFrame,
    source_col: str = "ClinicalSignificance",
    target_col: str = "clinical_significance_std",
) -> DataFrame:
    """Add a column with clinical significance mapped to canonical categories.

    Preserves the original column; adds `target_col` with the normalized value.
    Rule order matters: combined cases (e.g. 'Pathogenic/Likely pathogenic') are
    checked before the simple ones.
    """
    sig = F.lower(F.trim(F.col(source_col)))
    std = (
        F.when(sig.rlike(r"^pathogenic/likely pathogenic"), "Pathogenic/Likely pathogenic")
         .when(sig.rlike(r"^likely pathogenic"), "Likely pathogenic")
         .when(sig.rlike(r"^pathogenic"), "Pathogenic")
         .when(sig.rlike(r"^benign/likely benign"), "Benign/Likely benign")
         .when(sig.rlike(r"^likely benign"), "Likely benign")
         .when(sig.rlike(r"^benign"), "Benign")
         .when(sig.rlike(r"uncertain significance"), "Uncertain significance")
         .when(sig.rlike(r"conflicting"), "Conflicting interpretations")
         .when(sig.rlike(r"drug response"), "Drug response")
         .when(sig.rlike(r"risk factor"), "Risk factor")
         .when(sig.isNull() | (sig == "") | (sig == "not provided"), "Not provided")
         .otherwise("Other")
    )
    return df.withColumn(target_col, std)


def deduplicate_variants(df: DataFrame,
                         keys=("VariationID", "AlleleID")) -> DataFrame:
    """Remove duplicate rows based on the variant keys."""
    return df.dropDuplicates(list(keys))


def filter_valid_variants(
    df: DataFrame,
    id_col: str = "VariationID",
    gene_col: str = "GeneSymbol",
) -> DataFrame:
    """Drop records with no variant identifier or no gene."""
    return df.filter(
        F.col(id_col).isNotNull()
        & F.col(gene_col).isNotNull()
        & (F.trim(F.col(gene_col)) != "")
    )


# ---------------------------------------------------------------------------
# Gold
# ---------------------------------------------------------------------------

# Placeholders that must not become real conditions in the dimension.
_CONDITION_PLACEHOLDERS = {"", "-", "not provided", "not specified"}


def explode_conditions(
    df: DataFrame,
    id_col: str = "VariationID",
    list_col: str = "PhenotypeList",
    out_col: str = "condition",
    sep: str = r"\|",
) -> DataFrame:
    """Explode the condition list (separated by `|`) into one row per condition.

    Runs split + explode, trims whitespace and drops empty or generic
    placeholders (`-`, `not provided`, `not specified`). Returns the columns
    [id_col, out_col].
    """
    exploded = (
        df.select(id_col, list_col)
          .withColumn(out_col, F.explode(F.split(F.col(list_col), sep)))
          .withColumn(out_col, F.trim(F.col(out_col)))
    )
    valid = (
        F.col(out_col).isNotNull()
        & (~F.lower(F.col(out_col)).isin(list(_CONDITION_PLACEHOLDERS)))
    )
    return exploded.filter(valid).select(id_col, out_col)


def add_surrogate_key(df: DataFrame, sk_name: str) -> DataFrame:
    """Add an integer surrogate key.

    WARNING: `monotonically_increasing_id()` is not deterministic across
    recomputations. When building dimensions, write the table and re-read it from
    Delta before using it in joins, to freeze the keys (see notebook 02).
    """
    return df.withColumn(sk_name, F.monotonically_increasing_id())