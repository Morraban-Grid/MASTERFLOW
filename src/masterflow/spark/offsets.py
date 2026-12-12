"""Kafka offset range computation for incremental ingestion (BRZ-01, BRZ-02)."""
import json


# partition -> (start offset inclusive, end offset exclusive)
OffsetRanges = dict[int, tuple[int, int]]


def compute_offset_ranges(committed: dict[int, int], latest: dict[int, int]) -> OffsetRanges:
    """Return the offsets still to ingest per partition.

    `committed` maps a partition to the last offset already ingested.
    `latest` maps a partition to Kafka's end offset (the next offset to be written).
    Partitions with nothing new are omitted.
    """
    ranges: OffsetRanges = {}
    for partition, end in latest.items():
        start = committed[partition] + 1 if partition in committed else 0
        if start < end:
            ranges[partition] = (start, end)
    return ranges


def to_spark_offsets(topic: str, ranges: OffsetRanges, latest: dict[int, int]) -> tuple[str, str]:
    """Build Spark's `startingOffsets` / `endingOffsets` JSON for the Kafka batch source.

    Spark requires every partition to be listed, so partitions without new data
    get an empty range (start == end == latest).
    """
    starting, ending = {}, {}
    for partition, end in latest.items():
        start, stop = ranges.get(partition, (end, end))
        starting[str(partition)], ending[str(partition)] = start, stop
    return json.dumps({topic: starting}), json.dumps({topic: ending})
