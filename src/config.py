"""Central configuration of paths and table names for the pipeline."""

STORAGE_ACCOUNT = "clinvar"
CONTAINER = "clinvar"
BASE_PATH = f"abfss://{CONTAINER}@{STORAGE_ACCOUNT}.dfs.core.windows.net"

# Layers
BRONZE_PATH = f"{BASE_PATH}/bronze/clinvar_variant_summary"
SILVER_PATH = f"{BASE_PATH}/silver/clinvar_variant"
GOLD_BASE = f"{BASE_PATH}/gold"

# Source
SOURCE_URL = "https://ftp.ncbi.nlm.nih.gov/pub/clinvar/tab_delimited/variant_summary.txt.gz"

# Intermediate Unity Catalog volume for ingestion on serverless
VOLUME_DIR = "/Volumes/clinvar/raw/files"

# Target assembly
TARGET_ASSEMBLY = "GRCh38"