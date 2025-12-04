## Installation

```bash
python -m venv venv
source venv/bin/activate   # Windows: venv\Scripts\activate
pip install "apache-beam[gcp]" google-cloud-bigquery

```

## Usage
"""
1. Prepare the data in GCS
1.1 Create buckets

Pick names (replace with yours):

gs://news-raw
gs://news-process

gsutil mb -l europe-west1 gs://news-raw
gsutil mb -l europe-west1 gs://news-process

copy them to gcp
gsutil cp news.tsv gs://news-raw/
gsutil cp behaviors.tsv gs://news-raw/ 


2. Create BigQuery datasets and tables

In BigQuery, create two datasets:

mind_silver

mind_gold

You can do this in the UI or with CLI:

bq mk --dataset operating-ethos-478913-u5:mind_silver
bq mk --dataset operating-ethos-478913-u5:mind_gold


4. Run the pipelines locally first (DirectRunner)

This is the easiest way to understand what’s happening before moving to full Dataflow.

From your project root:

# News metadata → dim_news
python beam/batch_ingest_news.py

# Behaviors → fact_impressions
python beam/batch_ingest_behaviors.py

# key pathname /Users/juliadungu/Downloads/operating-ethos-478913-u5-6253eb8a82ea.json

export GOOGLE_APPLICATION_CREDENTIALS="/Users/juliadungu/Downloads/operating-ethos-478913-u5-6253eb8a82ea.json"

check BigQuery if successful 

SELECT * FROM `operating-ethos-478913-u5.mind_silver.dim_news` LIMIT 5;

SELECT * FROM `operating-ethos-478913-u5.mind_silver.fact_impressions` LIMIT 5;

INSERT INTO `operating-ethos-478913-u5.mind_gold.fact_daily_engagement`
SELECT
  DATE(impression_ts) AS engagement_date,
  news_id,
  COUNT(*) AS impressions,
  SUM(CASE WHEN clicked THEN 1 ELSE 0 END) AS clicks,
  SAFE_DIVIDE(
    SUM(CASE WHEN clicked THEN 1 ELSE 0 END),
    COUNT(*)
  ) AS ctr
FROM `operating-ethos-478913-u5.mind_silver.fact_impressions`
GROUP BY engagement_date, news_id;

python batch_ingest_news.py \
  --runner DataflowRunner \
  --project operating-ethos-478913-u5 \
  --temp_location gs://news-temp \
  --region europe-west1



Upload the DAG file
gsutil cp orchestration/dags/minds_batch_dag.py gs://my-composer-bucket/dags/

"""
## License

[MIT](https://choosealicense.com/licenses/mit/)