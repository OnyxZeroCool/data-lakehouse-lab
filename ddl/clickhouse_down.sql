-- Removes only the demonstration objects, including all retained versions.
DROP VIEW IF EXISTS analytics_mart.sales_by_region_product_monthly;
DROP VIEW IF EXISTS analytics_mart.sales_monthly;
DROP VIEW IF EXISTS analytics_mart.sales_quality;
DROP TABLE IF EXISTS analytics_mart.sales_by_region_product_monthly_versions;
DROP TABLE IF EXISTS analytics_mart.sales_monthly_versions;
DROP TABLE IF EXISTS analytics_mart.sales_quality_versions;
DROP TABLE IF EXISTS analytics_mart._next;
DROP TABLE IF EXISTS analytics_mart._active;
