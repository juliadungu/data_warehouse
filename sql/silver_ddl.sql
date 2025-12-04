CREATE SCHEMA IF NOT EXISTS `operating-ethos-478913-u5.mind_silver`;

CREATE TABLE IF NOT EXISTS `operating-ethos-478913-u5.mind_silver.fact_impressions` (
  impression_id STRING,
  user_id       STRING,
  impression_ts TIMESTAMP,
  news_id       STRING,
  clicked       BOOL
)
PARTITION BY DATE(impression_ts)
CLUSTER BY user_id, news_id;

CREATE TABLE IF NOT EXISTS `operating-ethos-478913-u5.mind_silver.dim_news` (
  news_id     STRING,
  category    STRING,
  subcategory STRING,
  title       STRING,
  abstract    STRING
);
