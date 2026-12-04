from unittest.mock import patch

import pytest

from ch_tools.common import backup


@pytest.mark.parametrize("disk_fields", [{"cloud_disks": None}, {}])
def test_missing_chs3_backups_skips_pending_deletion(
    disk_fields: dict[str, None],
) -> None:
    backups = [
        {"name": "pending", "state": "deleting", **disk_fields},
        {"name": "missing", "state": "created", "cloud_disks": ["s3"]},
        {"name": "present", "state": "created", "cloud_disks": ["s3"]},
        {"name": "other", "state": "created", "cloud_disks": ["other_disk"]},
    ]
    with (
        patch.object(backup, "get_backups", return_value=backups),
        patch.object(backup, "get_chs3_backups", return_value={"present"}),
    ):
        assert backup.get_missing_chs3_backups("s3") == ["missing"]
