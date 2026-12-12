"""BRZ-AC2: offset range computation."""
from masterflow.spark.offsets import compute_offset_ranges


def test_BRZ_AC2_first_run_reads_from_zero_to_latest():
    assert compute_offset_ranges(committed={}, latest={0: 10, 1: 5}) == {0: (0, 10), 1: (0, 5)}


def test_BRZ_AC2_resumes_after_last_committed_offset():
    # last committed offset 9 means offsets 0..9 were ingested; next to read is 10
    assert compute_offset_ranges(committed={0: 9}, latest={0: 25}) == {0: (10, 25)}


def test_BRZ_AC2_empty_range_when_up_to_date():
    assert compute_offset_ranges(committed={0: 9, 1: 4}, latest={0: 10, 1: 5}) == {}


def test_BRZ_AC2_partition_without_new_data_is_omitted():
    result = compute_offset_ranges(committed={0: 9, 1: 4}, latest={0: 20, 1: 5})
    assert result == {0: (10, 20)}


def test_BRZ_AC2_new_partition_starts_from_zero():
    assert compute_offset_ranges(committed={0: 9}, latest={0: 10, 2: 3}) == {2: (0, 3)}


def test_BRZ_01_spark_offsets_json_includes_every_partition():
    """Spark's Kafka source requires all partitions: those without new data get an empty range."""
    import json

    from masterflow.spark.offsets import to_spark_offsets

    starting, ending = to_spark_offsets("t", ranges={0: (10, 20)}, latest={0: 20, 1: 7, 2: 3})
    assert json.loads(starting) == {"t": {"0": 10, "1": 7, "2": 3}}
    assert json.loads(ending) == {"t": {"0": 20, "1": 7, "2": 3}}
