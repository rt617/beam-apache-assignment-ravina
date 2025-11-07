import csv
import apache_beam as beam

HEADERS = ["timestamp", "origin", "destination", "transaction_amount"]

def parse_row(line: str):
    """Parse one CSV line into {'date': 'YYYY-MM-DD', 'amount': 'float-as-string'}."""
    row = next(csv.DictReader([line], fieldnames=HEADERS))
    ts = (row.get("timestamp") or "").strip()
    amt = (row.get("transaction_amount") or "").strip()
    # '2017-03-18 14:09:16 UTC' -> '2017-03-18'
    date_str = ts.split(" ")[0] if ts else ""
    return {"date": date_str, "amount": amt}

class FilterAndAggregate(beam.PTransform):
    """Composite Transform for Task 2."""
    def expand(self, pcoll):
        return (
            pcoll
            | "Parse" >> beam.Map(parse_row)
            | "DropBad" >> beam.Filter(lambda d: d["date"] and d["amount"])
            | "Amt>20" >> beam.Filter(lambda d: float(d["amount"]) > 20.0)
            | "Year>=2010" >> beam.Filter(lambda d: int(d["date"].split("-")[0]) >= 2010)
            | "ToKV" >> beam.Map(lambda d: (d["date"], float(d["amount"])))
            | "SumPerDate" >> beam.CombinePerKey(sum)
        )

