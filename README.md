[![pre-commit.ci status](https://results.pre-commit.ci/badge/github/orcasound/orca-hls-utils/master.svg)](https://results.pre-commit.ci/latest/github/orcasound/orca-hls-utils/master)


# Orcasound HLS utilities

This simple package is a collection of useful utilities needed for streaming/downloading of HLS audio from Orcasound AWS buckets.

`HLSStream` class is being used for continuous streaming and `DateRangeHLSStream` class is being used to get data in the specified time range.

`DateRangeHLSStream` accepts Unix timestamps for its range. Its normal clip
start strings and filenames use UTC by default; pass a `datetime.tzinfo` as
`output_timezone` (for example, `pytz.timezone("US/Pacific")`) to use another
time zone. The strings use `YYYY_MM_DD_HH_MM_SS` without an offset, so local
times can repeat when daylight saving time ends. Demo mode (`current_clip_name`)
retains its existing UTC timestamp and Pacific filename behavior.

To install locally, use

`pip install . `
