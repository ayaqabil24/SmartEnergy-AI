"""DataFrame rules for SmartEnergy AI Silver, without imputation."""

from pyspark.sql import functions as F

from src.collection.prepare import SECTIONS


def normalize(column):
    return F.trim(F.regexp_replace(column, r"(?U)\s+", " "))


def classify(spark, bronze, reference, periods):
    mapping = spark.createDataFrame([
        (f"r{row:02d}", section, unit)
        for section, units in SECTIONS.items()
        for unit, rows in units.items()
        for row in rows
    ], "indicator_id string, expected_section string, expected_unit string")
    labels = reference.select("indicator_id", normalize(F.col("indicator")).alias("expected_label"))
    calendar = spark.createDataFrame(list(enumerate(periods, start=1)),
                                     "expected_order int, expected_period string")
    calendar.createOrReplaceTempView("chronological_periods")

    keys = ["indicator_id", "period"]
    duplicates = bronze.groupBy(*keys).count().where("count > 1").withColumnRenamed("count", "key_count")
    rows = (bronze.join(mapping, "indicator_id", "left").join(labels, "indicator_id", "left")
            .join(calendar, bronze.period_order == calendar.expected_order, "left")
            .join(duplicates, keys, "left")
            .withColumn("indicator_normalized", normalize(F.col("indicator"))))

    value = F.col("value")
    code = F.col("quality")
    bounded_pct = (F.col("expected_unit") == "pct") & (F.col("indicator_id") != "r29")
    signed = F.col("indicator_id").isin("r26", "r29")
    rules = [
        (F.col("expected_section").isNull(), "unknown_indicator"),
        (~F.col("section").eqNullSafe(F.col("expected_section")), "section_mismatch"),
        (~F.col("unit").eqNullSafe(F.col("expected_unit")), "unit_mismatch"),
        (F.col("expected_label").isNull() | ~F.col("indicator_normalized").eqNullSafe(F.col("expected_label")),
         "label_mismatch"),
        (F.col("expected_order").isNull() | ~F.col("period").eqNullSafe(F.col("expected_period"))
         | ~F.col("period_type").eqNullSafe(F.lit("observation")), "invalid_period"),
        (F.col("key_count") > 1, "duplicate_business_key"),
        (code == "blank", "source_blank"),
        (code == "excel_error", "source_excel_error"),
        (code == "text_marker", "source_text_marker"),
        (code.isNull() | ~code.isin("valid", "blank", "excel_error", "text_marker"), "unknown_source_quality"),
        ((code == "valid") & value.isNull(), "missing_numeric_value"),
        (F.isnan(value) | (F.abs(value) == float("inf")), "non_finite_value"),
        (bounded_pct & ~value.between(0, 100), "percentage_out_of_range"),
        (~bounded_pct & ~signed & (value < 0), "negative_value"),
    ]
    return rows.select(*bronze.columns, "indicator_normalized",
                       F.filter(F.array(*(F.when(condition, reason) for condition, reason in rules)),
                                lambda reason: reason.isNotNull()).alias("rejection_reasons"))
