"""Build the analyst vacancies lakehouse and save reproducible evidence."""

import argparse
import csv
import json
import os
import sqlite3
import sys
from contextlib import closing
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZIP_DEFLATED, ZipFile

import pyarrow as pa
import pyarrow.csv as arrow_csv
from pyiceberg.catalog import load_catalog
from pyiceberg.transforms import MonthTransform
from pyspark import StorageLevel
from pyspark.sql import SparkSession, Window, functions as F
from sqlalchemy.engine import URL

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from config import ANALYST_ROLES

BRONZE = "bronze.vacancies"
SILVER = "silver.analyst_vacancies"
GOLD = "gold.skill_salaries"
KEYS = ["stack_size", "stack"]

# Bank of Russia rates effective on 2024-07-01, in RUB per currency unit.
FX_RUB = {
    "RUR": 1.0, "RUB": 1.0, "USD": 85.7480, "EUR": 92.4184,
    "BYR": 27.0823, "BYN": 27.0823, "KZT": 0.184198,
    "KGS": 0.991932, "UZS": 0.0068297,
}


def save_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str) + "\n",
                    encoding="utf-8")


def table_location(warehouse, name):
    return f"{warehouse}/{name.replace('.', '/')}"


def bronze_load(catalog, path, warehouse):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        names = next(csv.reader(stream))
    schema = pa.schema([(name, pa.string()) for name in names])
    table = catalog.create_table(BRONZE, schema=schema, location=table_location(warehouse, BRONZE))
    batches = arrow_csv.open_csv(
        path,
        read_options=arrow_csv.ReadOptions(block_size=32 * 1024**2),
        parse_options=arrow_csv.ParseOptions(newlines_in_values=True),
        convert_options=arrow_csv.ConvertOptions(
            column_types=schema, strings_can_be_null=False,
        ),
    )
    count = 0
    with table.transaction() as transaction:
        for batch in batches:
            transaction.append(pa.Table.from_batches([batch]))
            count += batch.num_rows
    if table.scan().count() != count:
        raise RuntimeError("Bronze row count differs from the CSV reader count")
    return count, names


def read_snapshot(spark, table, snapshot_id=None):
    # Resolve the current or historical file set through Iceberg manifests.
    # This bridge is valid for this pipeline's append/full-overwrite tables.
    tasks = list(table.scan(snapshot_id=snapshot_id).plan_files())
    if any(task.delete_files for task in tasks):
        raise RuntimeError("The Spark Parquet bridge cannot apply Iceberg delete files")
    if not tasks:
        raise RuntimeError(f"No data files in {table.name()}")
    return spark.read.parquet(*(task.file.file_path for task in tasks))


def clean(bronze, evidence):
    selected = bronze.filter(F.col("role").isin(*ANALYST_ROLES))
    typed = selected.withColumns({
        "vacancy_id": F.expr("try_cast(vacancy_id as bigint)"),
        "employer_id": F.expr("try_cast(employer_id as bigint)"),
        "published_at": F.expr("try_cast(published_at as date)"),
        "snapshot_date": F.expr("try_cast(snapshot_date as date)"),
        "salary_from": F.expr("try_cast(salary_from as decimal(18, 2))"),
        "salary_to": F.expr("try_cast(salary_to as decimal(18, 2))"),
        "gross": F.when(F.lower(F.trim("gross")) == "true", True)
                  .when(F.lower(F.trim("gross")) == "false", False),
        "skills": F.sort_array(F.array_distinct(F.filter(
            F.transform(F.split(F.coalesce(F.col("key_skills"), F.lit("")), ";"),
                        lambda value: F.trim(value)),
            lambda value: value != "",
        ))),
        "_has_bound": (F.trim("salary_from") != "") | (F.trim("salary_to") != ""),
        "_bad_bound_cast": F.expr(
            "(trim(salary_from) <> '' AND try_cast(salary_from as decimal(18, 2)) IS NULL)"
            " OR (trim(salary_to) <> '' AND try_cast(salary_to as decimal(18, 2)) IS NULL)"
        ),
    })
    fx = F.create_map(*[F.lit(value) for item in FX_RUB.items() for value in item])
    lower, upper = F.col("salary_from"), F.col("salary_to")
    amount = (F.coalesce(lower, upper) + F.coalesce(upper, lower)) / 2
    typed = typed.withColumn("_fx", F.element_at(fx, F.upper(F.trim("currency"))))
    typed = typed.withColumn("_net", amount * F.col("_fx") *
                             F.when(F.col("gross"), 0.87).otherwise(1.0))

    checks = {
        # A missing identity or title makes a vacancy unverifiable.
        "required_fields": F.coalesce(
            (F.trim("source") != "") & (F.col("vacancy_id") > 0) & (F.trim("name") != ""),
            F.lit(False),
        ),
        # Missing or future dates would produce invalid monthly partitions.
        "publication_date": F.coalesce(F.col("published_at") <= F.current_date(), F.lit(False)),
        # Empty lists are valid; blank items or repeated skills inflate stack counts.
        "normalized_skills": F.col("skills").isNotNull()
        & ~F.exists("skills", lambda skill: skill.isNull() | (skill == "") | (F.trim(skill) != skill))
        & (F.size("skills") == F.size(F.array_distinct("skills"))),
        # Reject malformed, nonpositive or swapped bounds instead of averaging them.
        "valid_bounds": ~F.col("_bad_bound_cast")
        & F.coalesce(lower > 0, F.lit(True)) & F.coalesce(upper > 0, F.lit(True))
        & F.coalesce(lower <= upper, F.lit(True)),
        # Prevent an unknown currency or tax flag from producing an incorrect net salary.
        "currency_and_gross": ~F.col("_has_bound") | (F.col("_fx").isNotNull() & F.col("gross").isNotNull()),
        # Implausible monthly pay often indicates a data entry error or a different pay period.
        "salary_range": F.col("_net").isNull() | F.col("_net").between(10_000, 2_000_000),
    }
    checked = typed.withColumns(checks).persist(StorageLevel.MEMORY_AND_DISK)
    row_ok = F.col("required_fields") & F.col("publication_date") & F.col("normalized_skills")
    salary_ok = F.col("valid_bounds") & F.col("currency_and_gross") & F.col("salary_range")
    counts = checked.agg(
        F.count("*").alias("segment_rows"),
        *[F.count(F.when(~F.col(name), 1)).alias(f"failed_{name}") for name in checks],
        F.count(F.when(row_ok & F.col("_has_bound") & ~salary_ok, 1)).alias("invalid_salary_kept_as_null"),
    ).first().asDict()
    silver = checked.filter(row_ok).withColumn(
        "salary_net_rub", F.when(salary_ok, F.round("_net", 2)).cast("decimal(18, 2)"),
    ).drop(*checks, "_has_bound", "_bad_bound_cast", "_fx", "_net", "key_skills")
    # Counting duplicate identities as separate vacancies would bias both statistics.
    duplicate_rows = silver.groupBy("source", "vacancy_id").count().filter("count > 1")
    counts["duplicate_identities"] = duplicate_rows.count()
    save_json(evidence / "quality.json", counts)
    if counts["duplicate_identities"]:
        raise ValueError("Duplicate vacancy identities found; see quality.json")
    return silver, checked


def aggregate_stacks(silver):
    vacancies = silver.select("skills", "salary_net_rub")
    singles = vacancies.select("*", F.posexplode("skills").alias("i", "s1"))
    pairs = singles.withColumn("remaining", F.slice("skills", F.col("i") + 2, F.size("skills"))).select(
        "*", F.posexplode("remaining").alias("j", "s2"),
    )
    triples = pairs.select(
        "*", F.explode(F.slice("remaining", F.col("j") + 2, F.size("remaining"))).alias("s3"),
    )
    rows = singles.select(F.array("s1").alias("stack"), "salary_net_rub").unionByName(
        pairs.select(F.array("s1", "s2").alias("stack"), "salary_net_rub"),
    ).unionByName(
        triples.select(F.array("s1", "s2", "s3").alias("stack"), "salary_net_rub"),
    )
    return rows.groupBy("stack").agg(
        F.count("*").alias("vacancy_count"),
        F.count("salary_net_rub").alias("salary_count"),
        F.expr("percentile(salary_net_rub, 0.5)").alias("median"),
    ).withColumn("stack_size", F.size("stack"))


def gold_version(aggregated, threshold):
    return aggregated.select(
        *KEYS, "vacancy_count", "salary_count",
        F.when(F.col("salary_count") >= threshold, F.col("median"))
         .cast("decimal(18, 3)").alias("median_salary_net_rub"),
    )


def compare_hw3(gold, reference, evidence):
    ordering = Window.partitionBy("stack_size").orderBy(F.desc("vacancy_count"), "stack")
    top = gold.withColumn("rank", F.row_number().over(ordering)).where("rank <= 10")
    by_size = {size: [] for size in (1, 2, 3)}
    for row in top.orderBy("stack_size", "rank").collect():
        by_size[row.stack_size].append(row.asDict())
    comparison = {}
    with (evidence / "top10_hw3.csv").open("w", encoding="utf-8", newline="") as stream:
        out = csv.writer(stream)
        out.writerow(["size", "rank", "spark_stack", "spark_count", "salary_count", "spark_median",
                      "hw3_stack", "hw3_count", "hw3_median", "stack_and_count_match"])
        for size, rows in by_size.items():
            with (reference / f"top100_{size}.csv").open(encoding="utf-8-sig", newline="") as source:
                reader = csv.DictReader(source)
                has_median = "median_salary_net_rub" in reader.fieldnames
                baseline = [row for _, row in zip(range(10), reader)]
            if len(rows) != 10 or len(baseline) != 10:
                raise ValueError(f"Expected ten stacks of size {size} in both datasets")
            matches = median_matches = 0
            for row, expected in zip(rows, baseline):
                stack = [expected[f"skill_{index}"] for index in range(1, size + 1)]
                count_matches = row["stack"] == stack and row["vacancy_count"] == int(expected["count"])
                median = expected.get("median_salary_net_rub")
                if has_median and row["stack"] == stack:
                    median_matches += row["median_salary_net_rub"] == (Decimal(median) if median else None)
                matches += count_matches
                out.writerow([size, row["rank"], " + ".join(row["stack"]), row["vacancy_count"],
                              row["salary_count"], row["median_salary_net_rub"], " + ".join(stack),
                              expected["count"], median, count_matches])
            comparison[size] = {"stack_and_count_matches": matches,
                                "median_matches": median_matches if has_median else None}
    save_json(evidence / "hw3_comparison.json", comparison)
    return comparison


def compare_versions(old, new, evidence):
    joined = old.alias("a").join(new.alias("b"), KEYS, "full")
    summary = joined.groupBy("stack_size").agg(
        F.count("*").alias("stacks"),
        F.count("a.median_salary_net_rub").alias("medians_at_30"),
        F.count("b.median_salary_net_rub").alias("medians_at_10"),
        F.count(F.when(F.col("a.median_salary_net_rub").isNull()
                       & F.col("b.median_salary_net_rub").isNotNull(), 1)).alias("new_medians"),
        F.count(F.when(~F.col("a.vacancy_count").eqNullSafe(F.col("b.vacancy_count"))
                       | ~F.col("a.salary_count").eqNullSafe(F.col("b.salary_count")), 1)).alias("count_changes"),
        F.count(F.when(F.col("a.median_salary_net_rub").isNotNull()
                       & ~F.col("a.median_salary_net_rub").eqNullSafe(F.col("b.median_salary_net_rub")), 1))
         .alias("previous_median_changes"),
        F.count(F.when(
            ((F.col("b.salary_count") >= 10) != F.col("b.median_salary_net_rub").isNotNull())
            | ((F.col("a.salary_count") >= 30) != F.col("a.median_salary_net_rub").isNotNull()), 1,
        )).alias("threshold_violations"),
    ).orderBy("stack_size")
    stats = [row.asDict() for row in summary.collect()]
    save_json(evidence / "version_comparison.json", stats)
    if any(row["count_changes"] or row["previous_median_changes"] or row["threshold_violations"] for row in stats):
        raise AssertionError("Unexpected change between gold snapshots")
    return stats


def check_spark_sql(spark, tagged_id, current_id, evidence):
    queries = {
        "silver_rows": "SELECT count(*) AS rows FROM lake.silver.analyst_vacancies",
        "hw3": "SELECT stack_size, count(*) AS stacks, count(median_salary_net_rub) AS medians "
               "FROM lake.gold.skill_salaries VERSION AS OF 'hw3' GROUP BY stack_size ORDER BY stack_size",
        "current": "SELECT stack_size, count(*) AS stacks, count(median_salary_net_rub) AS medians "
                   "FROM lake.gold.skill_salaries GROUP BY stack_size ORDER BY stack_size",
        "snapshots": "SELECT snapshot_id, parent_id, operation, committed_at "
                     "FROM lake.gold.skill_salaries.snapshots ORDER BY committed_at",
    }
    results = {name: {"sql": sql, "rows": [row.asDict() for row in spark.sql(sql).collect()]}
               for name, sql in queries.items()}
    snapshot_ids = {row["snapshot_id"] for row in results["snapshots"]["rows"]}
    if not {tagged_id, current_id}.issubset(snapshot_ids):
        raise AssertionError("Spark SQL could not see both gold snapshots")
    save_json(evidence / "spark_sql.json", results)
    return results


def archive(run, silver, gold):
    target = run / "silver_gold.zip"
    with TemporaryDirectory(dir=run) as staging:
        backup = Path(staging) / "catalog.db"
        # Back up the committed catalog, including any pages still in the WAL.
        with closing(sqlite3.connect(run / "catalog.db")) as source:
            with closing(sqlite3.connect(backup)) as destination:
                source.backup(destination)
                destination.execute("PRAGMA journal_mode=DELETE").fetchone()
        with ZipFile(target, "x", ZIP_DEFLATED) as output:
            output.write(backup, "catalog.db")
            for table in (silver, gold):
                folder = run / "warehouse" / table.replace(".", "/")
                for file in sorted(folder.rglob("*")):
                    if file.is_file():
                        output.write(file, file.relative_to(run).as_posix())
            output.writestr("restore.txt", f"Extract into the original absolute directory:\n{run}\n"
                            "The SQLite catalog also references the bronze table, which is outside this archive.\n")
    return target


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", type=Path, default=ROOT / "data/it_vacancies_2024.csv")
    parser.add_argument("--hw3", type=Path, default=ROOT / "hw3_results")
    parser.add_argument("--run-dir", type=Path, required=True, help="New or empty output directory")
    parser.add_argument("--master", default="local[4]")
    parser.add_argument("--spark-sql", action="store_true", help="Enable native Iceberg Spark SQL validation")
    args = parser.parse_args()
    if not args.csv.is_file():
        parser.error(f"Missing input: {args.csv}")
    run = args.run_dir.resolve()
    run.mkdir(parents=True, exist_ok=True)
    if any(run.iterdir()):
        parser.error(f"Choose an empty run directory: {run}")
    evidence = run / "evidence"
    evidence.mkdir()
    database = run / "catalog.db"
    warehouse = (run / "warehouse").as_uri()
    catalog = load_catalog(
        "lake", type="sql", uri=URL.create("sqlite", database=database.as_posix()).render_as_string(),
        warehouse=warehouse,
        **({"py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO"} if os.name == "nt" else {}),
    )
    for name in ("bronze", "silver", "gold"):
        catalog.create_namespace_if_not_exists(name)
    bronze_count, columns = bronze_load(catalog, args.csv, warehouse)
    save_json(evidence / "bronze.json", {"rows": bronze_count, "string_columns": columns})
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    builder = (SparkSession.builder.master(args.master).appName("Analyst skills Iceberg lakehouse")
               .config("spark.sql.session.timeZone", "Europe/Moscow")
               .config("spark.sql.shuffle.partitions", "24"))
    if args.spark_sql:
        ivy = ROOT / "data" / "spark-ivy"
        jars = [
            ivy / "jars" / "org.apache.iceberg_iceberg-spark-runtime-4.0_2.13-1.10.0.jar",
            ivy / "jars" / "org.xerial_sqlite-jdbc-3.50.3.0.jar",
        ]
        if all(jar.is_file() for jar in jars) and args.master.startswith("local"):
            # Local workers share the driver JVM. Loading JARs directly also
            # avoids Hadoop's Windows chmod when Spark distributes local JARs.
            classpath = os.pathsep.join(str(jar) for jar in jars)
            builder = builder.config("spark.driver.extraClassPath", classpath)
        else:
            builder = builder.config(
                "spark.jars.packages",
                "org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.0,org.xerial:sqlite-jdbc:3.50.3.0",
            ).config("spark.jars.ivy", ivy.as_posix())
        builder = (builder.config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
                   .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
                   .config("spark.sql.catalog.lake.catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog")
                   .config("spark.sql.catalog.lake.uri", f"jdbc:sqlite:{database.as_posix()}")
                   .config("spark.sql.catalog.lake.warehouse", warehouse)
                   .config("spark.sql.catalog.lake.cache-enabled", "false"))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        bronze = read_snapshot(spark, catalog.load_table(BRONZE))
        silver, checked = clean(bronze, evidence)
        arrow = silver.toArrow()
        checked.unpersist()
        with catalog.create_table_transaction(
            SILVER, schema=arrow.schema, location=table_location(warehouse, SILVER),
        ) as transaction:
            with transaction.update_spec() as update:
                update.add_field("published_at", MonthTransform(), "published_month")
            transaction.append(arrow)
        silver_table = catalog.load_table(SILVER)
        partitions = silver_table.inspect.partitions().to_pylist()
        silver_count = silver_table.scan().count()
        save_json(evidence / "silver.json", {"rows": silver_count,
                  "partition_spec": str(silver_table.spec()), "partitions": partitions})
        aggregated = aggregate_stacks(read_snapshot(spark, silver_table)).persist(StorageLevel.MEMORY_AND_DISK)
        at_30 = gold_version(aggregated, 30)
        initial = at_30.toArrow()
        gold = catalog.create_table(GOLD, schema=initial.schema, location=table_location(warehouse, GOLD))
        gold.append(initial, snapshot_properties={"min-salary-count": "30"})
        del initial
        comparison = compare_hw3(read_snapshot(spark, gold), args.hw3, evidence)
        tagged_id = gold.current_snapshot().snapshot_id
        gold.manage_snapshots().create_tag(tagged_id, "hw3").commit()
        gold.overwrite(gold_version(aggregated, 10).toArrow(),
                       snapshot_properties={"min-salary-count": "10"})
        aggregated.unpersist()
        gold.refresh()
        tagged = gold.snapshot_by_name("hw3")
        if tagged is None or tagged.snapshot_id != tagged_id:
            raise RuntimeError("The hw3 tag does not resolve to the baseline snapshot")
        current_id = gold.current_snapshot().snapshot_id
        if current_id == tagged_id:
            raise RuntimeError("The second gold version did not create a new snapshot")
        save_json(evidence / "snapshots.json", {"hw3_snapshot_id": tagged_id, "current_snapshot_id": current_id,
                  "snapshots": gold.inspect.snapshots().to_pylist(), "history": gold.inspect.history().to_pylist(),
                  "references": gold.inspect.refs().to_pylist()})
        stats = compare_versions(read_snapshot(spark, gold, tagged.snapshot_id), read_snapshot(spark, gold), evidence)
        if args.spark_sql:
            # JDBC readers open after the final PyIceberg commit so their
            # pooled SQLite connections cannot retain an earlier catalog view.
            sql = check_spark_sql(spark, tagged_id, current_id, evidence)
            assert sql["silver_rows"]["rows"] == [{"rows": silver_count}]
            for row, hw3, current in zip(stats, sql["hw3"]["rows"], sql["current"]["rows"], strict=True):
                assert (row["stack_size"], row["stacks"], row["medians_at_30"]) == tuple(hw3.values())
                assert (row["stack_size"], row["stacks"], row["medians_at_10"]) == tuple(current.values())
        print(json.dumps({"hw3": comparison, "versions": stats}, ensure_ascii=False, indent=2))
    finally:
        spark.stop()
    print(archive(run, SILVER, GOLD))


if __name__ == "__main__":
    main()
