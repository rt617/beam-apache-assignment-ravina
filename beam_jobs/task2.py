import json
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from .transforms import FilterAndAggregate

def run():
    input_path = "data/transactions.csv"
    output_prefix = "output/results"
    opts = PipelineOptions()
    with beam.Pipeline(options=opts) as p:
        (
            p
            | "ReadCSV" >> beam.io.ReadFromText(input_path, skip_header_lines=1)
            | "FilterAndAggregate" >> FilterAndAggregate()
            | "ToJSON" >> beam.Map(lambda kv: json.dumps({"date": kv[0], "total_amount": round(kv[1], 2)}))
            | "WriteJSONL.GZ" >> beam.io.WriteToText(
                output_prefix,
                file_name_suffix=".jsonl.gz",
                compression_type=beam.io.filesystem.CompressionTypes.GZIP,
            )
        )

if __name__ == "__main__":
    run()

