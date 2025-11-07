import apache_beam as beam
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that, equal_to
from beam_jobs.transforms import FilterAndAggregate

def test_filter_and_aggregate():
    input_lines = [
        "2009-01-09 02:54:25 UTC,wa,wb,1021101.99",  # drop (<2010)
        "2017-01-01 04:22:23 UTC,wa,wb,19.95",       # drop (<=20)
        "2017-03-18 14:09:16 UTC,wa,wb,2102.22",     # keep
        "2018-05-05 00:00:00 UTC,wx,wy,30.0",        # keep
        "2018-05-06 00:00:00 UTC,wx,wy,21.00",       # keep
    ]
    with TestPipeline() as p:
        res = (p | "Create" >> beam.Create(input_lines) | "Composite" >> FilterAndAggregate())
        expected = [("2017-03-18", 2102.22), ("2018-05-05", 30.0), ("2018-05-06", 21.0)]
        assert_that(res, equal_to(expected))