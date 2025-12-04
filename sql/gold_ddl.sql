CREATE SCHEMA IF NOT EXISTS `operating-ethos-478913-u5.mind_gold`;

CREATE TABLE IF NOT EXISTS `operating-ethos-478913-u5.mind_gold.fact_daily_engagement` (
  engagement_date DATE,
  news_id         STRING,
  impressions     INT64,
  clicks          INT64,
  ctr             FLOAT64
)
PARTITION BY engagement_date;
