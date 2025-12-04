# beam/batch_ingest_news.py

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions


class ParseNewsRow(beam.DoFn):
    def process(self, element):
        """
        Parse one line from news.tsv.

        Expected MIND format (tab-separated):
        news_id    category    subcategory    title    abstract    url    title_entities    abstract_entities

        We only care about: news_id, category, subcategory, title, abstract
        """
        # Skip empty lines
        if not element.strip():
            return

        parts = element.split('\t')

        # Basic sanity check: need at least 5 columns
        if len(parts) < 5:
            return

        news_id = parts[0]
        category = parts[1]
        subcategory = parts[2]
        title = parts[3]
        abstract = parts[4]

        # Optional: skip header if present
        if news_id.lower() == "newsid":
            return

        yield {
            "news_id": news_id,
            "category": category,
            "subcategory": subcategory,
            "title": title,
            "abstract": abstract,
        }


def run():
    project_id = "YOUR_PROJECT"
    region = "europe-west1"
    temp_location = "gs://YOUR_TEMP_BUCKET/tmp"
    input_pattern = "gs://YOUR_BUCKET/mind/news/*.tsv"
    table_spec = f"{project_id}.mind_silver.dim_news"

    pipeline_options = PipelineOptions(
        project=project_id,
        region=region,
        temp_location=temp_location,
        save_main_session=True,
    )

    table_schema = {
        "fields": [
            {"name": "news_id", "type": "STRING"},
            {"name": "category", "type": "STRING"},
            {"name": "subcategory", "type": "STRING"},
            {"name": "title", "type": "STRING"},
            {"name": "abstract", "type": "STRING"},
        ]
    }

    with beam.Pipeline(options=pipeline_options) as p:
        (
            p
            | "ReadNewsTSV" >> beam.io.ReadFromText(input_pattern)
            | "ParseNewsRows" >> beam.ParDo(ParseNewsRow())
            | "WriteNewsToBQ" >> beam.io.WriteToBigQuery(
                table_spec,
                schema=table_schema,
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
            )
        )


if __name__ == "__main__":
    run()
