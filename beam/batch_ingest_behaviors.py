"""
  Using DataFlow for this
"""
# beam/batch_ingest_behaviors.py
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from datetime import datetime

"""
ParDo
ParDo is the core parallel processing operation in the Apache Beam SDKs,
 invoking a user-specified function on each of the elements of the input PCollection.
  ParDo collects the zero or more output elements into an output PCollection.
   The ParDo transform processes elements independently and possibly in parallel. 
   The user-defined function for a ParDo is called a DoFn.
"""
class ParseBehaviorsRow(beam.DoFn):
    def process(self, element):
        parts = element.split('\t')
        if len(parts) < 5:
            return

        impression_id, user_id, time_str, history, impressions = parts[:5]

        # Adjust format if needed based on MIND file
        dt = datetime.strptime(time_str, "%m/%d/%Y %I:%M:%S %p")

        for item in impressions.split():
            try:
                news_id, clicked_str = item.split('-')
            except ValueError:
                continue

            yield {
                "impression_id": impression_id,
                "user_id": user_id,
                "impression_ts": dt.isoformat(),
                "news_id": news_id,
                "clicked": clicked_str == '1',
            }

def run():
    options = PipelineOptions(
        project="operating-ethos-478913-u5",
        region="europe-west1",
        temp_location="gs://news-temp",
        save_main_session=True,
    )

    input_pattern = "gs://news-raw/behaviors.tsv"
    table_spec = "operating-ethos-478913-u5.mind_silver.fact_impressions"

    schema = {
        "fields": [
            {"name": "impression_id", "type": "STRING"},
            {"name": "user_id", "type": "STRING"},
            {"name": "impression_ts", "type": "TIMESTAMP"},
            {"name": "news_id", "type": "STRING"},
            {"name": "clicked", "type": "BOOL"},
        ]
    }

    with beam.Pipeline(options=options) as p:
        (
            p
            | "ReadTSV" >> beam.io.ReadFromText(input_pattern)
            | "ParseRows" >> beam.ParDo(ParseBehaviorsRow())
            | "WriteBQ" >> beam.io.WriteToBigQuery(
                table_spec,
                schema=schema,
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
            )
        )


if __name__ == "__main__":
    run()
