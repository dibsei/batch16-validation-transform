######################################################################
#                                                                    #
#  Project Name  : Batch 16 Python Task 7                            #
#  File Name     : validate_clean_transform.py                       #
#  Author        : Dibya Dyuti Bhalla                                #
#  Created Date  : 22-12-2026                                       #
#  Modified By   : Dibya Dyuti Bhalla                                #
#  Modified Date : 22-12-2026                                       #
#  Version       : 1.0                                               #
#  Language      : Python 3.10+                                      #
#  Database      : PostgreSQL                                        #
#                                                                    #
#  Description   : Validates source files, cleans pharmacy orders,   #
#                  quarantines invalid records, calculates revenue,  #
#                  loads PostgreSQL and archives processed files.    #
#                                                                    #
######################################################################

# Pseudocode:
# 1. Start fresh terminal/file logging, read configuration and create directories.
# 2. Connect to PostgreSQL and initialize the clean-order staging table.
# 3. Scan incoming CSVs; reject files that fail size or required-header checks.
# 4. Normalize text, numeric values and mixed-format dates in accepted files.
# 5. Keep the latest order ID, quarantine rule failures and filter cancellations.
# 6. Calculate gross/net revenue and export quarantined records.
# 7. Transactionally replace staging data and verify counts and reconciliation.
# 8. Archive processed files, release resources and always log execution end.

import configparser
import logging
import shutil
import sys

from datetime import datetime
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL


base_dir = Path(__file__).resolve().parent.parent
script_name = Path(__file__).name


DATABASE_COLUMNS = [
    "order_id",
    "drug_code",
    "hcp_name",
    "territory",
    "vials_qty",
    "unit_price_usd",
    "rebate_pct",
    "gross_amount_usd",
    "net_amount_usd",
    "order_date",
    "order_status",
]


QUARANTINE_COLUMNS = [
    "order_id",
    "drug_code",
    "hcp_name",
    "territory",
    "vials_qty",
    "unit_price_usd",
    "rebate_pct",
    "order_date",
    "order_status",
    "rejection_reason",
]


# Specification Part A — Resolve configuration-driven filesystem paths.
def resolve_path(path_value):
    """Convert a relative configuration path into a project path."""

    path = Path(path_value)

    if path.is_absolute():
        return path

    return base_dir / path


# Specification Part A — Load and validate application configuration.
def load_config():
    """Read and validate settings.ini."""

    config_path = (
        base_dir
        / "config"
        / "settings.ini"
    )

    if not config_path.exists():
        raise FileNotFoundError(
            f"Configuration file not found: {config_path}"
        )

    config = configparser.ConfigParser(
        interpolation=None
    )

    loaded_files = config.read(
        config_path,
        encoding="utf-8",
    )

    if not loaded_files:
        raise RuntimeError(
            "Unable to read settings.ini."
        )

    required_sections = [
        "database",
        "paths",
        "validation",
    ]

    for section in required_sections:
        if section not in config:
            raise KeyError(
                f"Missing configuration section: {section}"
            )

    return config


# Specification Part A — Prepare archive, rejection, output and log directories.
def setup_directories(config):
    """Create all required operational directories."""

    paths = config["paths"]

    directories = [
        resolve_path(paths["incoming_dir"]),
        resolve_path(paths["archive_dir"]),
        resolve_path(paths["rejected_dir"]),
        resolve_path(paths["quarantine_csv"]).parent,
        resolve_path(paths["log_file"]).parent,
    ]

    for directory in directories:
        directory.mkdir(
            parents=True,
            exist_ok=True,
        )


# Specification Part A — Configure identical terminal and file logging.
def setup_logging(log_file):
    """Write identical messages to the terminal and a fresh log file."""

    log_path = resolve_path(log_file)

    log_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    logging.basicConfig(
        level=logging.INFO,
        format="%(message)s",
        handlers=[
            logging.StreamHandler(sys.stdout),
            logging.FileHandler(
                log_path,
                mode="a",
                encoding="utf-8",
            ),
        ],
        force=True,
    )


# Specification Part A — Create and verify the PostgreSQL connection.
def create_database_engine(config):
    """Create and test the PostgreSQL connection."""

    database = config["database"]

    database_url = URL.create(
        drivername="postgresql+psycopg2",
        username=database["user"],
        password=database["password"],
        host=database["host"],
        port=database.getint("port"),
        database=database["dbname"],
    )

    engine = create_engine(
        database_url,
        pool_pre_ping=True,
    )

    with engine.connect() as connection:
        connection.execute(text("select 1"))

    logging.info(
        "PostgreSQL connection established."
    )

    return engine


# Specification Part A — Initialize the clean-order staging table.
def initialize_database(engine, sql_file):
    """Create the clean-order staging table."""

    sql_path = resolve_path(sql_file)

    if not sql_path.exists():
        raise FileNotFoundError(
            f"SQL file not found: {sql_path}"
        )

    sql_script = sql_path.read_text(
        encoding="utf-8"
    )

    with engine.begin() as connection:
        connection.exec_driver_sql(
            sql_script
        )

    logging.info(
        "Clean-order staging table initialized."
    )


# Specification Part A — Parse the configured mandatory source schema.
def get_required_columns(config):
    """Convert the configured column list into a set."""

    raw_columns = config[
        "validation"
    ].get(
        "required_columns",
        ""
    )

    required_columns = {
        column.strip()
        for column in raw_columns.split(",")
        if column.strip()
    }

    if not required_columns:
        raise ValueError(
            "No required columns were configured."
        )

    return required_columns


# Specification Part B — Apply the pre-read size and header validation gates.
def validate_source_file(
    file_path,
    minimum_size,
    required_columns,
):
    """Perform file-size and header-only validation."""

    file_size = file_path.stat().st_size

    if file_size < minimum_size:
        return (
            False,
            (
                f"File size {file_size} bytes is below "
                f"minimum {minimum_size} bytes."
            ),
        )

    try:
        header_columns = set(
            pd.read_csv(
                file_path,
                nrows=0,
            ).columns
        )

    except Exception as error:
        return (
            False,
            f"Header could not be read: {error}",
        )

    missing_columns = (
        required_columns - header_columns
    )

    if missing_columns:
        return (
            False,
            (
                "Missing required columns: "
                f"{sorted(missing_columns)}"
            ),
        )

    return True, "File validation passed."


# Specification Parts B and E — Route rejected or processed files safely.
def move_file_safely(
    source_file,
    destination_directory,
):
    """Move a file without overwriting an existing file."""

    destination_directory.mkdir(
        parents=True,
        exist_ok=True,
    )

    destination_file = (
        destination_directory
        / source_file.name
    )

    if destination_file.exists():
        timestamp = datetime.now().strftime(
            "%Y%m%d_%H%M%S"
        )

        destination_file = (
            destination_directory
            / (
                f"{source_file.stem}_"
                f"{timestamp}"
                f"{source_file.suffix}"
            )
        )

    shutil.move(
        str(source_file),
        str(destination_file),
    )

    return destination_file


# Specification Parts C–E — Clean, quarantine, filter and derive order metrics.
def clean_and_transform(
    source_df,
    maximum_rebate,
):
    """Clean records, quarantine failures and calculate revenue."""

    df = source_df.copy()

    source_count = len(df)

    text_columns = [
        "order_id",
        "drug_code",
        "hcp_name",
        "territory",
        "order_status",
    ]

    for column in text_columns:
        df[column] = (
            df[column]
            .astype("string")
            .str.strip()
            .str.upper()
        )

    # Convert numeric fields strictly.
    df["vials_qty"] = pd.to_numeric(
        df["vials_qty"],
        errors="raise",
    )

    if (
        df["vials_qty"].dropna() % 1 != 0
    ).any():
        raise ValueError(
            "vials_qty contains a non-integer value."
        )

    df["vials_qty"] = (
        df["vials_qty"].astype("int64")
    )

    df["unit_price_usd"] = pd.to_numeric(
        df["unit_price_usd"],
        errors="raise",
    ).astype("float64")

    # Blank rebates become null and then zero.
    rebate_values = df[
        "rebate_pct"
    ].replace(
        r"^\s*$",
        pd.NA,
        regex=True,
    )

    df["rebate_pct"] = pd.to_numeric(
        rebate_values,
        errors="raise",
    ).fillna(0.00).astype("float64")

    # Parse YYYY-MM-DD and DD/MM/YYYY values.
    df["order_date"] = pd.to_datetime(
        df["order_date"],
        format="mixed",
        dayfirst=True,
        errors="raise",
    ).dt.date

    # Retain the latest occurrence of each order.
    before_deduplication = len(df)

    df = df.drop_duplicates(
        subset=["order_id"],
        keep="last",
    ).copy()

    duplicate_count = (
        before_deduplication - len(df)
    )

    logging.info(
        "Duplicate rows removed: %s",
        duplicate_count,
    )

    # Start with no rejection reason.
    df["rejection_reason"] = ""

    invalid_quantity = (
        df["vials_qty"] <= 0
    )

    invalid_rebate = (
        (df["rebate_pct"] < 0)
        | (
            df["rebate_pct"]
            > maximum_rebate
        )
    )

    df.loc[
        invalid_quantity,
        "rejection_reason",
    ] = "INVALID_QTY"

    # Add a second reason if both rules fail.
    both_invalid = (
        invalid_quantity
        & invalid_rebate
    )

    rebate_only = (
        invalid_rebate
        & ~invalid_quantity
    )

    df.loc[
        rebate_only,
        "rejection_reason",
    ] = "REBATE_OUT_OF_RANGE"

    df.loc[
        both_invalid,
        "rejection_reason",
    ] = (
        "INVALID_QTY;"
        "REBATE_OUT_OF_RANGE"
    )

    quarantine_df = df[
        df["rejection_reason"] != ""
    ][QUARANTINE_COLUMNS].copy()

    rule_valid_df = df[
        df["rejection_reason"] == ""
    ].copy()

    # Cancelled orders are valid but not billable.
    cancelled_mask = (
        rule_valid_df["order_status"]
        == "CANCELLED"
    )

    cancelled_count = int(
        cancelled_mask.sum()
    )

    valid_df = rule_valid_df[
        ~cancelled_mask
    ].copy()

    valid_df["gross_amount_usd"] = (
        valid_df["vials_qty"]
        * valid_df["unit_price_usd"]
    ).round(2)

    valid_df["net_amount_usd"] = (
        valid_df["gross_amount_usd"]
        * (
            1
            - (
                valid_df["rebate_pct"]
                / 100
            )
        )
    ).round(2)

    valid_df["unit_price_usd"] = (
        valid_df["unit_price_usd"]
        .round(2)
    )

    valid_df["rebate_pct"] = (
        valid_df["rebate_pct"]
        .round(2)
    )

    valid_df = valid_df[
        DATABASE_COLUMNS
    ].copy()

    metrics = {
        "source_rows": source_count,
        "loaded_rows": len(valid_df),
        "quarantined_rows": len(
            quarantine_df
        ),
        "duplicate_rows": duplicate_count,
        "cancelled_rows": cancelled_count,
    }

    return valid_df, quarantine_df, metrics


# Specification Part D — Persist row-level business-rule failures.
def export_quarantine(
    quarantine_df,
    output_file,
):
    """Export row-level failures for investigation."""

    output_path = resolve_path(
        output_file
    )

    output_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    quarantine_df.to_csv(
        output_path,
        index=False,
        encoding="utf-8",
    )

    logging.info(
        "Quarantine file exported to %s.",
        output_path,
    )


# Specification Part E — Replace staging data in one transaction.
def load_valid_orders(engine, valid_df):
    """Replace staging data inside one transaction."""

    with engine.begin() as connection:
        connection.execute(
            text(
                "truncate table "
                "stg_clean_pharmacy_orders"
            )
        )

        if not valid_df.empty:
            valid_df.to_sql(
                name="stg_clean_pharmacy_orders",
                con=connection,
                if_exists="append",
                index=False,
                method="multi",
            )

    logging.info(
        "Loaded %s clean orders into PostgreSQL.",
        len(valid_df),
    )


# Specification Part E — Verify loaded counts and commercial totals.
def verify_database(engine, expected_rows):
    """Verify the database count and revenue totals."""

    verification_query = text("""
        select
            count(*) as row_count,
            coalesce(
                sum(gross_amount_usd),
                0
            ) as total_gross,
            coalesce(
                sum(net_amount_usd),
                0
            ) as total_net
        from stg_clean_pharmacy_orders
    """)

    with engine.connect() as connection:
        result = connection.execute(
            verification_query
        ).mappings().one()

    row_count = result["row_count"]
    total_gross = round(
        float(result["total_gross"]),
        2,
    )

    total_net = round(
        float(result["total_net"]),
        2,
    )

    if row_count != expected_rows:
        raise RuntimeError(
            f"Expected {expected_rows} database rows, "
            f"found {row_count}."
        )

    logging.info(
        "Database verification | "
        "Rows: %s | Gross: %.2f | Net: %.2f",
        row_count,
        total_gross,
        total_net,
    )

    return total_gross, total_net


# Specification Part E — Prove that every source row has one outcome.
def verify_reconciliation(metrics):
    """Prove that every incoming row is accounted for."""

    accounted_rows = (
        metrics["loaded_rows"]
        + metrics["quarantined_rows"]
        + metrics["duplicate_rows"]
        + metrics["cancelled_rows"]
    )

    source_rows = metrics["source_rows"]

    if source_rows != accounted_rows:
        raise RuntimeError(
            "Reconciliation failed: "
            f"{source_rows} != {accounted_rows}"
        )

    logging.info(
        "Reconciliation passed | "
        "Source: %s = Loaded: %s "
        "+ Quarantined: %s "
        "+ Duplicates: %s "
        "+ Cancelled: %s",
        source_rows,
        metrics["loaded_rows"],
        metrics["quarantined_rows"],
        metrics["duplicate_rows"],
        metrics["cancelled_rows"],
    )


# Specification Part E — Assemble batch outputs, including empty results.
def combine_dataframes(
    dataframes,
    columns,
):
    """Combine output frames while supporting empty results."""

    if not dataframes:
        return pd.DataFrame(
            columns=columns
        )

    return pd.concat(
        dataframes,
        ignore_index=True,
    )


# Specification Parts A–E — Orchestrate the complete processing workflow.
def main():
    """Control the complete validation and transformation pipeline."""

    engine = None

    setup_logging(
        "logs/validation_transform.log"
    )

    logging.info(
        "%s_started_%s",
        script_name,
        datetime.now().strftime(
            "%d/%m/%Y %H:%M:%S"
        ),
    )

    try:
        logging.info(
            "step_1: Configuration and directory setup started."
        )

        config = load_config()

        setup_directories(config)

        logging.info(
            "step_1 completed successfully."
        )

        logging.info(
            "step_2: Database connection and table initialization started."
        )

        engine = create_database_engine(
            config
        )

        initialize_database(
            engine,
            config["paths"]["sql_init_file"],
        )

        logging.info(
            "step_2 completed successfully."
        )

        logging.info(
            "step_3: Incoming file validation and transformation started."
        )

        incoming_directory = resolve_path(
            config["paths"]["incoming_dir"]
        )

        archive_directory = resolve_path(
            config["paths"]["archive_dir"]
        )

        rejected_directory = resolve_path(
            config["paths"]["rejected_dir"]
        )

        minimum_size = config[
            "validation"
        ].getint(
            "min_file_size_bytes"
        )

        maximum_rebate = config[
            "validation"
        ].getfloat(
            "max_rebate_pct"
        )

        required_columns = get_required_columns(
            config
        )

        incoming_files = sorted(
            incoming_directory.glob("*.csv")
        )

        if not incoming_files:
            raise FileNotFoundError(
                "No incoming CSV files were found."
            )

        valid_frames = []
        quarantine_frames = []
        successfully_processed_files = []

        total_metrics = {
            "source_rows": 0,
            "loaded_rows": 0,
            "quarantined_rows": 0,
            "duplicate_rows": 0,
            "cancelled_rows": 0,
        }

        for file_path in incoming_files:
            is_valid, validation_message = (
                validate_source_file(
                    file_path,
                    minimum_size,
                    required_columns,
                )
            )

            if not is_valid:
                logging.warning(
                    "Rejected %s | Reason: %s",
                    file_path.name,
                    validation_message,
                )

                rejected_path = move_file_safely(
                    file_path,
                    rejected_directory,
                )

                logging.warning(
                    "Moved rejected file to %s.",
                    rejected_path,
                )

                continue

            logging.info(
                "File validation passed: %s",
                file_path.name,
            )

            source_df = pd.read_csv(
                file_path
            )

            (
                valid_df,
                quarantine_df,
                file_metrics,
            ) = clean_and_transform(
                source_df,
                maximum_rebate,
            )

            valid_frames.append(
                valid_df
            )

            quarantine_frames.append(
                quarantine_df
            )

            successfully_processed_files.append(
                file_path
            )

            for metric_name in total_metrics:
                total_metrics[metric_name] += (
                    file_metrics[metric_name]
                )

        logging.info(
            "step_3 completed successfully."
        )

        logging.info(
            "step_4: Quarantine export, database load and verification started."
        )

        combined_valid_df = combine_dataframes(
            valid_frames,
            DATABASE_COLUMNS,
        )

        combined_quarantine_df = (
            combine_dataframes(
                quarantine_frames,
                QUARANTINE_COLUMNS,
            )
        )

        export_quarantine(
            combined_quarantine_df,
            config["paths"]["quarantine_csv"],
        )

        load_valid_orders(
            engine,
            combined_valid_df,
        )

        total_gross, total_net = (
            verify_database(
                engine,
                len(combined_valid_df),
            )
        )

        verify_reconciliation(
            total_metrics
        )

        logging.info(
            "step_4 completed successfully."
        )

        logging.info(
            "step_5: Source archiving and batch summary started."
        )

        # Archive only after successful processing and loading.
        for processed_file in (
            successfully_processed_files
        ):
            archive_path = move_file_safely(
                processed_file,
                archive_directory,
            )

            logging.info(
                "Archived processed file to %s.",
                archive_path,
            )

        logging.info(
            "Processing summary | "
            "Source rows: %s | "
            "Loaded: %s | "
            "Quarantined: %s | "
            "Duplicates: %s | "
            "Cancelled: %s | "
            "Gross revenue: %.2f | "
            "Net revenue: %.2f",
            total_metrics["source_rows"],
            total_metrics["loaded_rows"],
            total_metrics[
                "quarantined_rows"
            ],
            total_metrics["duplicate_rows"],
            total_metrics["cancelled_rows"],
            total_gross,
            total_net,
        )

        logging.info(
            "step_5 completed successfully."
        )

        return 0

    except Exception as error:
        logging.exception(
            "%s failed: %s",
            script_name,
            error,
        )

        return 1

    finally:
        if engine is not None:
            try:
                engine.dispose()

                logging.info(
                    "Database resources released."
                )

            except Exception as error:
                logging.exception(
                    "Database resource cleanup failed: %s",
                    error,
                )

        logging.info(
            "%s_ended_%s",
            script_name,
            datetime.now().strftime(
                "%d/%m/%Y %H:%M:%S"
            ),
        )


if __name__ == "__main__":
    sys.exit(main())
