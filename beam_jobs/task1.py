import json
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from .transforms import parse_row

def run():
    input_path = "data/transactions.csv"
    output_prefix = "output/results"
    opts = PipelineOptions()
    with beam.Pipeline(options=opts) as p:
        (
            p
            | "ReadCSV" >> beam.io.ReadFromText(input_path, skip_header_lines=1)
            | "Parse" >> beam.Map(parse_row)
            | "DropBad" >> beam.Filter(lambda d: d["date"] and d["amount"])
            | "Amt>20" >> beam.Filter(lambda d: float(d["amount"]) > 20.0)
            | "Year>=2010" >> beam.Filter(lambda d: int(d["date"].split("-")[0]) >= 2010)
            | "ToKV" >> beam.Map(lambda d: (d["date"], float(d["amount"])))
            | "SumPerDate" >> beam.CombinePerKey(sum)
            | "ToJSON" >> beam.Map(lambda kv: json.dumps({"date": kv[0], "total_amount": round(kv[1], 2)}))
            | "WriteJSONL.GZ" >> beam.io.WriteToText(
                output_prefix,
                file_name_suffix=".jsonl.gz",
                compression_type=beam.io.filesystem.CompressionTypes.GZIP,
            )
        )

if __name__ == "__main__":
    run()

