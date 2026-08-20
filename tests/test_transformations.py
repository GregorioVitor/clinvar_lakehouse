"""
Unit tests for the ClinVar pipeline transformations.

They run on a LOCAL SparkSession (no Databricks needed). Each test builds a small
in-memory DataFrame, applies a transformation and checks the result.

Run with:
    cd clinvar-lakehouse
    pytest -v
"""

import os
import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

# Allow importing the src/ package without installation (add repo root to path)
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.transformations import (  # noqa: E402
    sanitize_column_name,
    sanitize_columns,
    filter_assembly,
    standardize_clinical_significance,
    deduplicate_variants,
    filter_valid_variants,
    explode_conditions,
)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture(scope="session")
def spark():
    """SparkSession shared across the whole test session.

    Works in three environments:
    - Databricks notebook: reuses the active session.
    - Databricks (subprocess / Spark Connect): builds a session that picks up the
      SPARK_REMOTE from the environment (no local master forced).
    - Laptop / CI: no Spark Connect present, so a local session is created.
    """
    active = SparkSession.getActiveSession()
    if active is not None:
        yield active
        return

    builder = SparkSession.builder.appName("clinvar-tests")

    # Only force a local master when there is NO Spark Connect in the environment.
    # Forcing local[1] together with SPARK_REMOTE raises CANNOT_CONFIGURE_SPARK_CONNECT_MASTER.
    if "SPARK_REMOTE" not in os.environ:
        builder = (
            builder
            .master("local[1]")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.ui.enabled", "false")
        )

    session = builder.getOrCreate()
    yield session
    # Do not stop a Connect session we did not fully own; only stop a local one.
    if "SPARK_REMOTE" not in os.environ:
        session.stop()


# ---------------------------------------------------------------------------
# sanitize_column_name (pure string function — no Spark needed)
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("raw,expected", [
    ("RS# (dbSNP)", "RS_dbSNP"),
    ("#AlleleID", "AlleleID"),
    ("nsv/esv (dbVar)", "nsv_esv_dbVar"),
    ("GeneSymbol", "GeneSymbol"),          # already valid, unchanged
    ("a  b", "a_b"),                        # multiple spaces collapse
    ("(x)", "x"),                           # edge underscores stripped
])
def test_sanitize_column_name(raw, expected):
    assert sanitize_column_name(raw) == expected


# ---------------------------------------------------------------------------
# sanitize_columns
# ---------------------------------------------------------------------------

def test_sanitize_columns_renames_all(spark):
    df = spark.createDataFrame(
        [("1", "2", "3")],
        ["#AlleleID", "RS# (dbSNP)", "GeneSymbol"],
    )
    out = sanitize_columns(df)
    assert out.columns == ["AlleleID", "RS_dbSNP", "GeneSymbol"]
    # content is preserved
    row = out.collect()[0]
    assert row["AlleleID"] == "1"
    assert row["RS_dbSNP"] == "2"


# ---------------------------------------------------------------------------
# filter_assembly
# ---------------------------------------------------------------------------

def test_filter_assembly_keeps_only_grch38(spark):
    df = spark.createDataFrame(
        [("v1", "GRCh38"), ("v2", "GRCh37"), ("v3", "GRCh38"), ("v4", "na")],
        ["VariationID", "Assembly"],
    )
    out = filter_assembly(df)
    assemblies = {r["Assembly"] for r in out.collect()}
    assert assemblies == {"GRCh38"}
    assert out.count() == 2


# ---------------------------------------------------------------------------
# standardize_clinical_significance
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("raw,expected", [
    ("Pathogenic", "Pathogenic"),
    ("pathogenic", "Pathogenic"),                # case-insensitive
    ("  Pathogenic  ", "Pathogenic"),            # trim
    ("Likely pathogenic", "Likely pathogenic"),
    ("Pathogenic/Likely pathogenic", "Pathogenic/Likely pathogenic"),
    ("Benign", "Benign"),
    ("Likely benign", "Likely benign"),
    ("Uncertain significance", "Uncertain significance"),
    ("Conflicting interpretations of pathogenicity", "Conflicting interpretations"),
    ("drug response", "Drug response"),
    ("not provided", "Not provided"),
    ("some weird value", "Other"),               # fallback
])
def test_standardize_clinical_significance(spark, raw, expected):
    df = spark.createDataFrame([(raw,)], ["ClinicalSignificance"])
    out = standardize_clinical_significance(df)
    assert out.collect()[0]["clinical_significance_std"] == expected


def test_standardize_preserves_original_column(spark):
    df = spark.createDataFrame([("pathogenic",)], ["ClinicalSignificance"])
    out = standardize_clinical_significance(df)
    row = out.collect()[0]
    # original intact, standardized value added alongside
    assert row["ClinicalSignificance"] == "pathogenic"
    assert row["clinical_significance_std"] == "Pathogenic"


def test_pathogenic_ordering_not_confused_with_combined(spark):
    """Ensure 'Pathogenic/Likely pathogenic' does not fall into the 'Pathogenic' rule."""
    df = spark.createDataFrame(
        [("Pathogenic",), ("Pathogenic/Likely pathogenic",)],
        ["ClinicalSignificance"],
    )
    out = standardize_clinical_significance(df).collect()
    result = {r["ClinicalSignificance"]: r["clinical_significance_std"] for r in out}
    assert result["Pathogenic"] == "Pathogenic"
    assert result["Pathogenic/Likely pathogenic"] == "Pathogenic/Likely pathogenic"


# ---------------------------------------------------------------------------
# deduplicate_variants
# ---------------------------------------------------------------------------

def test_deduplicate_variants(spark):
    df = spark.createDataFrame(
        [
            ("100", "200"),   # dup of the one below
            ("100", "200"),
            ("101", "201"),
        ],
        ["VariationID", "AlleleID"],
    )
    out = deduplicate_variants(df)
    assert out.count() == 2


# ---------------------------------------------------------------------------
# filter_valid_variants
# ---------------------------------------------------------------------------

def test_filter_valid_variants_drops_null_and_empty_gene(spark):
    df = spark.createDataFrame(
        [
            ("1", "BRCA2"),   # ok
            ("2", None),      # no gene
            ("3", ""),        # empty gene
            (None, "TP53"),   # no id
        ],
        ["VariationID", "GeneSymbol"],
    )
    out = filter_valid_variants(df)
    genes = {r["GeneSymbol"] for r in out.collect()}
    assert genes == {"BRCA2"}
    assert out.count() == 1


# ---------------------------------------------------------------------------
# explode_conditions
# ---------------------------------------------------------------------------

def test_explode_conditions_splits_and_cleans(spark):
    df = spark.createDataFrame(
        [
            ("v1", "Marfan syndrome|Cystic fibrosis"),
            ("v2", "Lynch syndrome"),
            ("v3", "-"),                       # placeholder, dropped
            ("v4", "not provided"),            # placeholder, dropped
            ("v5", "  Spaced disease  |  -  "),  # trim + placeholder in the middle
        ],
        ["VariationID", "PhenotypeList"],
    )
    out = explode_conditions(df).collect()
    pairs = sorted((r["VariationID"], r["condition"]) for r in out)

    assert pairs == [
        ("v1", "Cystic fibrosis"),
        ("v1", "Marfan syndrome"),
        ("v2", "Lynch syndrome"),
        ("v5", "Spaced disease"),
    ]


def test_explode_conditions_is_many_to_one_per_variant(spark):
    """A variant with N conditions yields N rows (the basis of the N:N bridge)."""
    df = spark.createDataFrame(
        [("v1", "A|B|C")],
        ["VariationID", "PhenotypeList"],
    )
    out = explode_conditions(df)
    assert out.count() == 3
    assert {r["condition"] for r in out.collect()} == {"A", "B", "C"}