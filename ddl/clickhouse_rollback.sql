-- Execute with sales_medallion stopped. No previous release means no change.
TRUNCATE TABLE analytics_mart._next;
INSERT INTO analytics_mart._next
SELECT ifNull(previous, batch), if(isNull(previous), previous, batch) FROM analytics_mart._active;
EXCHANGE TABLES analytics_mart._active AND analytics_mart._next;
