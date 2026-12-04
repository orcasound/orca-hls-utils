"""Offline tests for S3 folder selection."""

import pytest

from orca_hls_utils.s3_utils import get_folders_between_timestamp


@pytest.mark.tests
def test_get_folders_between_timestamp_empty_list():
    assert get_folders_between_timestamp([], "150", "350") == []


@pytest.mark.tests
def test_get_folders_between_timestamp_nonempty_list():
    assert get_folders_between_timestamp(
        ["100", "200", "300", "400"], "250", "350"
    ) == [200, 300]
