import argparse
import csv
import hashlib
import json
import logging
import posixpath
import random
import re
import tempfile
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import List, Optional, Sequence, Tuple
from xml.etree import ElementTree
from zipfile import ZipFile

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, length, lit
from pyspark.sql.types import LongType, StringType, StructField, StructType


MAIN_NS = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
REL_NS = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
PACKAGE_REL_NS = "http://schemas.openxmlformats.org/package/2006/relationships"
EXPECTED_SHEETS = ("Year 2009-2010", "Year 2010-2011")
SOURCE_COLUMNS = (
    "Invoice",
    "StockCode",
    "Description",
    "Quantity",
    "InvoiceDate",
    "Price",
    "Customer ID",
    "Country",
)
BRONZE_COLUMNS = (
    "Invoice",
    "StockCode",
    "Description",
    "Quantity",
    "InvoiceDate",
    "Price",
    "customer_id_sha256",
    "Country",
    "invoice_timestamp_normalized",
    "source_sheet",
    "source_file",
    "source_row_number",
)
EVENT_REFERENCE_SAMPLE_SIZE = 5000


def normalize_cell(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    if isinstance(value, date):
        return value.isoformat()
    return str(value)


def excel_date_to_iso(value: object) -> str:
    normalized = normalize_cell(value)
    try:
        serial = float(normalized)
    except ValueError:
        return normalized
    return (datetime(1899, 12, 30) + timedelta(days=serial)).isoformat(sep=" ")


def hash_customer_id(value: object) -> str:
    normalized = normalize_cell(value).strip()
    if not normalized:
        return ""
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


def event_reference_record(source: dict) -> Optional[dict]:
    product_id = normalize_cell(source["StockCode"]).strip()
    if not product_id:
        return None
    try:
        quantity = Decimal(normalize_cell(source["Quantity"]))
        price = Decimal(normalize_cell(source["Price"]))
    except InvalidOperation:
        return None
    if (
        not quantity.is_finite()
        or quantity != quantity.to_integral_value()
        or quantity < 1
        or quantity > 100
        or not price.is_finite()
        or price <= 0
        or price > 1000
    ):
        return None

    return {
        "product_id": product_id,
        "product_name": normalize_cell(source["Description"]) or None,
        "quantity": int(quantity),
        "unit_price": str(price),
    }


def excel_column_index(cell_reference: str) -> int:
    match = re.match(r"[A-Z]+", cell_reference)
    if not match:
        raise ValueError(f"Invalid Excel cell reference: {cell_reference}")
    index = 0
    for character in match.group(0):
        index = index * 26 + ord(character) - ord("A") + 1
    return index - 1


def shared_strings(archive: ZipFile) -> List[str]:
    if "xl/sharedStrings.xml" not in archive.namelist():
        return []
    root = ElementTree.fromstring(archive.read("xl/sharedStrings.xml"))
    text_tag = f"{{{MAIN_NS}}}t"
    item_tag = f"{{{MAIN_NS}}}si"
    return [
        "".join(text.text or "" for text in item.iter(text_tag))
        for item in root.iter(item_tag)
    ]


def worksheet_files(archive: ZipFile) -> List[Tuple[str, str]]:
    workbook = ElementTree.fromstring(archive.read("xl/workbook.xml"))
    relationships = ElementTree.fromstring(
        archive.read("xl/_rels/workbook.xml.rels")
    )
    targets = {
        relationship.attrib["Id"]: relationship.attrib["Target"]
        for relationship in relationships.iter(f"{{{PACKAGE_REL_NS}}}Relationship")
    }

    sheets = []
    for sheet in workbook.iter(f"{{{MAIN_NS}}}sheet"):
        relationship_id = sheet.attrib[f"{{{REL_NS}}}id"]
        target = targets[relationship_id].lstrip("/")
        if not target.startswith("xl/"):
            target = posixpath.normpath(posixpath.join("xl", target))
        sheets.append((sheet.attrib["name"], target))
    return sheets


def worksheet_rows(
    archive: ZipFile, worksheet_path: str, strings: List[str]
):
    with archive.open(worksheet_path) as xml_file:
        iterator = ElementTree.iterparse(xml_file, events=("start", "end"))
        _, root = next(iterator)
        stack = [root]
        for event, element in iterator:
            if event == "start":
                stack.append(element)
                continue

            if element.tag == f"{{{MAIN_NS}}}row":
                values = {}
                for cell in element.findall(f"{{{MAIN_NS}}}c"):
                    cell_type = cell.attrib.get("t")
                    if cell_type == "inlineStr":
                        value = "".join(
                            text.text or ""
                            for text in cell.iter(f"{{{MAIN_NS}}}t")
                        )
                    else:
                        value_node = cell.find(f"{{{MAIN_NS}}}v")
                        value = value_node.text if value_node is not None else None
                        if cell_type == "s" and value is not None:
                            value = strings[int(value)]
                    values[excel_column_index(cell.attrib["r"])] = value

                row_values = (
                    [values.get(index) for index in range(max(values) + 1)]
                    if values
                    else []
                )
                row_number = int(element.attrib.get("r", "0"))
                yield row_number, row_values
                stack[-2].remove(element)
                element.clear()
            stack.pop()


def convert_workbook_to_csv(
    workbook_path: Path, staging_dir: Path
) -> Tuple[List[Path], int]:
    with ZipFile(workbook_path) as archive:
        worksheets = worksheet_files(archive)
        if tuple(name for name, _ in worksheets) != EXPECTED_SHEETS:
            raise ValueError(
                f"Expected worksheets {EXPECTED_SHEETS}, got {tuple(name for name, _ in worksheets)}"
            )
        strings = shared_strings(archive)
        csv_paths = []
        total_rows = 0
        reference_sample = []
        reference_rows_seen = 0
        sampler = random.Random(42)
        for sheet_index, (sheet_name, worksheet_path) in enumerate(worksheets):
            rows = worksheet_rows(archive, worksheet_path, strings)
            header_row_number, header_values = next(rows, (0, []))
            headers = tuple(normalize_cell(value) for value in header_values)
            if header_row_number != 1:
                raise ValueError(f"Expected headers in row 1 of {sheet_name}")
            if headers != SOURCE_COLUMNS:
                raise ValueError(
                    f"Unexpected headers in {sheet_name}: {headers}"
                )

            csv_path = staging_dir / f"sheet_{sheet_index}.csv"
            sheet_rows = 0
            with csv_path.open("w", encoding="utf-8", newline="") as output_file:
                writer = csv.writer(output_file)
                writer.writerow(BRONZE_COLUMNS)
                for row_number, values in rows:
                    if not any(value is not None for value in values):
                        continue
                    if any(value is not None for value in values[len(SOURCE_COLUMNS) :]):
                        raise ValueError(
                            f"Unexpected populated columns in {sheet_name} row {row_number}"
                        )

                    values.extend([None] * (len(SOURCE_COLUMNS) - len(values)))
                    source = dict(zip(SOURCE_COLUMNS, values))
                    reference_record = event_reference_record(source)
                    if reference_record is not None:
                        reference_rows_seen += 1
                        if len(reference_sample) < EVENT_REFERENCE_SAMPLE_SIZE:
                            reference_sample.append(reference_record)
                        else:
                            sample_index = sampler.randrange(reference_rows_seen)
                            if sample_index < EVENT_REFERENCE_SAMPLE_SIZE:
                                reference_sample[sample_index] = reference_record

                    writer.writerow(
                        [
                            normalize_cell(source["Invoice"]),
                            normalize_cell(source["StockCode"]),
                            normalize_cell(source["Description"]),
                            normalize_cell(source["Quantity"]),
                            normalize_cell(source["InvoiceDate"]),
                            normalize_cell(source["Price"]),
                            hash_customer_id(source["Customer ID"]),
                            normalize_cell(source["Country"]),
                            excel_date_to_iso(source["InvoiceDate"]),
                            sheet_name,
                            workbook_path.name,
                            row_number,
                        ]
                    )
                    sheet_rows += 1

            logging.info("Prepared %s rows from worksheet %s", sheet_rows, sheet_name)
            total_rows += sheet_rows
            csv_paths.append(csv_path)

        return csv_paths, total_rows, reference_sample


def bronze_schema() -> StructType:
    fields = [
        StructField(column, StringType(), nullable=True)
        for column in BRONZE_COLUMNS
        if column != "source_row_number"
    ]
    fields.append(StructField("source_row_number", LongType(), nullable=False))
    return StructType(fields)


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Ingest both UCI Online Retail II worksheets into Delta Bronze."
    )
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("/opt/spark/work/input/online_retail_II.xlsx"),
        help="Path to the downloaded Online Retail II workbook.",
    )
    parser.add_argument(
        "--lakehouse-root",
        type=Path,
        default=Path("/opt/spark/work/lakehouse"),
        help="Shared local path for Bronze Delta output and temporary staging.",
    )
    parser.add_argument(
        "--skip-if-exists",
        action="store_true",
        help="Keep the existing Bronze snapshot instead of re-ingesting the workbook.",
    )
    return parser.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    args = parse_args(argv)
    bronze_path = args.lakehouse_root / "bronze" / "historical_sales"
    reference_path = (
        args.lakehouse_root / "reference" / "historical_sales_events.json"
    )
    if (
        args.skip_if_exists
        and (bronze_path / "_delta_log").is_dir()
        and reference_path.is_file()
    ):
        logging.info(
            "Historical Bronze already exists at %s; skipping workbook ingestion.",
            bronze_path,
        )
        return 0
    if not args.input.is_file():
        raise FileNotFoundError(f"Dataset workbook not found: {args.input}")

    lakehouse_root = args.lakehouse_root
    staging_root = lakehouse_root / "_staging"
    staging_root.mkdir(parents=True, exist_ok=True)
    bronze_path.parent.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder.appName("RetailFlowHistoricalBronze")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension",
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .getOrCreate()
    )
    try:
        with tempfile.TemporaryDirectory(
            prefix="online_retail_ii_", dir=staging_root
        ) as temp_dir:
            csv_paths, source_row_count, reference_sample = convert_workbook_to_csv(
                args.input, Path(temp_dir)
            )
            raw_sales = (
                spark.read.format("csv")
                .option("header", "true")
                .option("multiLine", "true")
                .option("mode", "FAILFAST")
                .schema(bronze_schema())
                .load([str(path) for path in csv_paths])
                .withColumn("source_system", lit("uci_online_retail_ii"))
                .withColumn("ingested_at", current_timestamp())
            )
            spark_row_count = raw_sales.count()
            if spark_row_count != source_row_count:
                raise RuntimeError(
                    f"Row count mismatch: converted {source_row_count}, Spark read {spark_row_count}"
                )

            (
                raw_sales.write.format("delta")
                .mode("overwrite")
                .option("overwriteSchema", "true")
                .save(str(bronze_path))
            )
            persisted_sales = spark.read.format("delta").load(str(bronze_path))
            persisted_row_count = persisted_sales.count()
            if persisted_row_count != source_row_count:
                raise RuntimeError(
                    f"Delta row count mismatch: expected {source_row_count}, found {persisted_row_count}"
                )

            malformed_hashes = (
                persisted_sales.filter(
                    col("customer_id_sha256").isNotNull()
                    & (length("customer_id_sha256") != 64)
                )
                .limit(1)
                .count()
            )
            if malformed_hashes:
                raise RuntimeError("Bronze contains a malformed customer ID hash")

            if not reference_sample:
                raise RuntimeError("No valid historical sales found for event simulation")
            reference_path.parent.mkdir(parents=True, exist_ok=True)
            temporary_reference = reference_path.with_suffix(".json.tmp")
            with temporary_reference.open("w", encoding="utf-8", newline="\n") as output_file:
                json.dump(reference_sample, output_file, ensure_ascii=False)
            temporary_reference.replace(reference_path)

            logging.info(
                "Wrote %s rows to Delta Bronze at %s",
                persisted_row_count,
                bronze_path,
            )
            logging.info(
                "Wrote %s non-PII reference records for event simulation",
                len(reference_sample),
            )
            print(f"rows_written={persisted_row_count}")
            print(f"delta_path={bronze_path}")
            print(f"event_reference_path={reference_path}")
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
