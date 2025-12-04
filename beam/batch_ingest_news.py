"""
  Using DataFlow for this
"""
# beam/batch_ingest_news.py

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions


class ParseNewsRow(beam.DoFn):  # DO Function
    def process(self, element):
        # Beam feeds each input record to your function one at a time.
        # MIND news.tsv format (tab-separated):
        # newsId    category    subCategory    title    abstract    url    titleEntities    abstractEntities
        # We only care about the first 5 columns.
        parts = element.split('\t')

        # Skip empty or malformed lines
        if len(parts) < 5:
            return

        news_id, category, subcategory, title, abstract = parts[:5]

        # Optional: skip header row if present
        # Some versions of the dataset may have a header like "newsId"
        if news_id.lower() in ("newsid", "news_id"):
            return

        yield {
            "news_id": news_id,
            "category": category,
            "subcategory": subcategory,
            "title": title,
            "abstract": abstract,
        }


def run():
    options = PipelineOptions(
        project="operating-ethos-478913-u5",
        region="europe-west1",
        temp_location="gs://news-temp",
        save_main_session=True,
    )

    # Path to your news.tsv files in GCS
    input_pattern = "gs://news-raw/news.tsv"

    # Target BigQuery table (must exist already)
    table_spec = "operating-ethos-478913-u5.mind_silver.dim_news"

    schema = {
        "fields": [
            {"name": "news_id", "type": "STRING"},
            {"name": "category", "type": "STRING"},
            {"name": "subcategory", "type": "STRING"},
            {"name": "title", "type": "STRING"},
            {"name": "abstract", "type": "STRING"},
        ]
    }

    with beam.Pipeline(options=options) as p:
        (
            p
            | "ReadNewsTSV" >> beam.io.ReadFromText(input_pattern)
            | "ParseNewsRows" >> beam.ParDo(ParseNewsRow())
            | "WriteNewsToBQ" >> beam.io.WriteToBigQuery(
                table_spec,
                schema=schema,
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
            )
        )


if __name__ == "__main__":
    run()
