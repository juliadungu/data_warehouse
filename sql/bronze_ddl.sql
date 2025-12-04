CREATE SCHEMA IF NOT EXISTS `operating-ethos-478913-u5.mind_bronze`;

CREATE TABLE IF NOT EXISTS `operating-ethos-478913-u5.mind_bronze.behaviors_raw` (
  impression_id STRING,
  user_id       STRING,
  time          STRING,    -- keep raw string
  history       STRING,
  impressions   STRING
);

CREATE TABLE IF NOT EXISTS `operating-ethos-478913-u5.mind_bronze.news_raw` (
  news_id       STRING,
  category      STRING,
  subcategory   STRING,
  title         STRING,
  abstract      STRING,
  url           STRING
);
