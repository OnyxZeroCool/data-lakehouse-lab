-- Only the active batch is visible through the three public views.
CREATE DATABASE IF NOT EXISTS analytics_mart ENGINE = Atomic;

CREATE TABLE IF NOT EXISTS analytics_mart._active (
    batch UUID, previous Nullable(UUID)
) ENGINE = MergeTree ORDER BY tuple();

CREATE TABLE IF NOT EXISTS analytics_mart._next AS analytics_mart._active;

CREATE TABLE IF NOT EXISTS analytics_mart.sales_by_region_product_monthly_versions (
    _batch UUID,
    sale_month   Nullable(Date),
    _source      String,
    region       Nullable(String),
    product      Nullable(String),
    orders_cnt   UInt64,
    total_amount Decimal(18, 2),
    avg_amount   Decimal(18, 2)
) ENGINE = MergeTree
PARTITION BY _batch
ORDER BY (sale_month, region, product) SETTINGS allow_nullable_key=1;

CREATE VIEW IF NOT EXISTS analytics_mart.sales_by_region_product_monthly AS
SELECT sale_month, _source, region, product, orders_cnt, total_amount, avg_amount
FROM analytics_mart.sales_by_region_product_monthly_versions
WHERE _batch IN (SELECT batch FROM analytics_mart._active);

CREATE TABLE IF NOT EXISTS analytics_mart.sales_monthly_versions (
    _batch UUID,
    sale_month   Nullable(Date),
    _source      String,
    orders_cnt   UInt64,
    total_amount Decimal(18, 2),
    regions_cnt  UInt64,
    products_cnt UInt64
) ENGINE = MergeTree
PARTITION BY _batch
ORDER BY (sale_month) SETTINGS allow_nullable_key=1;

CREATE VIEW IF NOT EXISTS analytics_mart.sales_monthly AS
SELECT sale_month, _source, orders_cnt, total_amount, regions_cnt, products_cnt
FROM analytics_mart.sales_monthly_versions
WHERE _batch IN (SELECT batch FROM analytics_mart._active);

CREATE TABLE IF NOT EXISTS analytics_mart.sales_quality_versions (
    _batch UUID,
    _source                 String,
    month                   Nullable(Date),
    rows_cnt                UInt64,
    null_id_cnt             UInt64,
    null_region_cnt         UInt64,
    null_amount_cnt         UInt64,
    dup_id_cnt              UInt64,
    amount_out_of_range_cnt UInt64,
    checked_at              DateTime
) ENGINE = MergeTree
PARTITION BY _batch
ORDER BY (month, _source) SETTINGS allow_nullable_key=1;

CREATE VIEW IF NOT EXISTS analytics_mart.sales_quality AS
SELECT _source, month, rows_cnt, null_id_cnt, null_region_cnt, null_amount_cnt, dup_id_cnt, amount_out_of_range_cnt, checked_at
FROM analytics_mart.sales_quality_versions
WHERE _batch IN (SELECT batch FROM analytics_mart._active);
