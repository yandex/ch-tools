Feature: chadmin object-storage commands

  Background:
    Given default configuration
    Given clickhouse-tools configuration on clickhouse01,clickhouse02
    """
    chadmin:
      server:
        restart:
          command: supervisorctl restart clickhouse-server
      wait:
        ping_command: ch-monitoring ping
    clickhouse:
        user: "_admin"
        password: ""
    object_storage:
      space_usage:
        database: test
        local_blobs_table_prefix: "local_objects_"
        remote_blobs_table_prefix: "listing_objects_from_"
        orphaned_blobs_table_prefix: "orphaned_objects_"
    """
    And a working s3
    And a working zookeeper
    And a working clickhouse on clickhouse01
    And a working clickhouse on clickhouse02
    And we have executed queries on clickhouse01
    """
    CREATE DATABASE IF NOT EXISTS test ON CLUSTER '{cluster}';

    CREATE TABLE IF NOT EXISTS test.table_s3_01 UUID '10000000-0000-0000-0000-000000000001' ON CLUSTER '{cluster}' (n Int32)
    ENGINE = ReplicatedMergeTree('/tables/table_s3_01', '{replica}') ORDER BY n PARTITION BY (n%10)
    SETTINGS storage_policy = 'object_storage';

    INSERT INTO test.table_s3_01 (n) SELECT number FROM system.numbers LIMIT 10;
    """
    Then S3 contains greater than 0 objects

  Scenario: Collect info
    When we execute query on clickhouse01
    """
    ALTER TABLE test.table_s3_01 DETACH PARTITION '0';
    """
    And we put object in S3
    """
      bucket: cloud-storage-test
      path: /data/cluster_id/shard_1/orpaned_object.tsv
      data: '1'
    """
    And we execute command on clickhouse01
    """
    chadmin server restart &&
    chadmin object-storage collect-info --to-time 0h --traverse-remote
    """
    And we execute command on clickhouse01
    """
    chadmin --format yaml object-storage space-usage
    """
    Then we get response matches
    """
    total:
      active: '?([1-9][0-9]*)'?
      unique_detached: '?([1-9][0-9]*)'?
      orphaned: '?(1)'?
    """

  Scenario Outline: Collect info with frozen parts for all replicas
    When we execute queries on clickhouse01
    """
    CREATE TABLE IF NOT EXISTS test.table_s3_02 ON CLUSTER '{cluster}' (n Int32)
    ENGINE = ReplicatedMergeTree('/tables/table_s3_02', '{replica}') ORDER BY n PARTITION BY (n%10)
    SETTINGS storage_policy = 'object_storage', allow_remote_fs_zero_copy_replication = 1;

    INSERT INTO test.table_s3_02 (n) SELECT number FROM system.numbers LIMIT 10;

    ALTER TABLE test.table_s3_01 FREEZE;
    """
    And we execute query on clickhouse01
    """
    ALTER TABLE test.table_s3_01 DETACH PARTITION '0';
    """
    And we put object in S3
    """
      bucket: cloud-storage-test
      path: /data/cluster_id/shard_1/orpaned_object.tsv
      data: '1'
    """
    And we execute command on clickhouse01
    """
    chadmin object-storage collect-info --to-time 0h --traverse-remote
    """
    And we execute command on clickhouse01
    """
    chadmin --format yaml object-storage space-usage -v
    """
    Then we get response matches
    """
    '\[''clickhouse01''\]':
      active: '?([1-9][0-9]*)'?
      unique_frozen: '?([1-9][0-9]*)'?<clickhouse01_detached>
    '\[''clickhouse02''\]':
      active: '?([1-9][0-9]*)'?
      unique_detached: '?([1-9][0-9]*)'?
    '\[''clickhouse01'',''clickhouse02''\]':
      active: '?([1-9][0-9]*)'?
    '\[''unknown_replicas''\]':
      orphaned: '?([1-9][0-9]*)'?
    total:
      active: '?([1-9][0-9]*)'?
      unique_frozen: '?([1-9][0-9]*)'?
      unique_detached: '?([1-9][0-9]*)'?
      orphaned: '?([1-9][0-9]*)'?
    """

  @require_version_less_than_26.3
  Examples:
  | clickhouse01_detached              |
  |                                    |

  # Since 26.3 metadata_version.txt is kept in detached parts, clickhouse01 should show unique_detached: 1
  @require_version_26.3
  Examples:
  | clickhouse01_detached              |
  | \n  unique_detached: '?(1)'?       |

  Scenario: Detect different space usage table schema
    When we execute command on clickhouse01
    """
    chadmin object-storage collect-info --to-time 0h --traverse-remote
    """
    And we execute query on clickhouse02
    """
    DROP TABLE test.space_usage_from_object_storage SYNC;
    """
    And we try to execute command on clickhouse01
    """
    chadmin --format yaml object-storage space-usage
    """
    Then it fails with response contains
    """
    Table schema for 'test.space_usage_from_object_storage' on replica 'clickhouse02' is different from local schema
    """

    Given merged clickhouse-tools configuration on clickhouse01
    """
    clickhouse:
      decommissioned_hosts: [clickhouse02]
      settings:
        log_comment: decommissioned_host_test
    """
    When we execute command on clickhouse01
    """
    chadmin object-storage collect-info --to-time 0h --traverse-remote &&
    chadmin object-storage clean --to-time 0h --dry-run
    """
    And we try to execute command on clickhouse01
    """
    chadmin object-storage space-usage
    """
    Then it fails with response contains
    """
    Cluster 'cluster' contains decommissioned hosts: clickhouse02
    """
    When we execute query on clickhouse02
    """
    SYSTEM FLUSH LOGS;
    """
    And we execute query on clickhouse02
    """
    SELECT count() FROM system.query_log WHERE log_comment = 'decommissioned_host_test';
    """
    Then we get response
    """
    0
    """

  Scenario: Dry-run clean with guard period
    When we execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --to-time 0h --dry-run
    """
    Then we get response contains
    """
      WouldDeleted: 0
      WouldDeletedSize: 0
      Total: 0
      TotalSize: 0
    """

  Scenario: Dry-run clean with max random sleep
    When we execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --dry-run --max-random-sleep 3s
    """
    Then we get response contains
    """
      WouldDeleted: 0
      WouldDeletedSize: 0
      Total: 0
      TotalSize: 0
    """

  Scenario: Clean orphaned objects
    When we put object in S3
    """
      bucket: cloud-storage-test
      path: /data/cluster_id/shard_1/orpaned_object.tsv
      data: '1'
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --dry-run --to-time 0h
    """
    Then we get response contains
    """
      WouldDeleted: 1
      WouldDeletedSize: 1
      Total: 1
      TotalSize: 1
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --to-time 0h
    """
    Then we get response contains
    """
      Deleted: 1
      DeletedSize: 1
      Total: 1
      TotalSize: 1
    """
    And path does not exist in S3
    """
      bucket: cloud-storage-test
      path: /data/orpaned_object.tsv
    """
  
  Scenario: Clean many orphaned objects
    When we put 100 objects in S3
    """
      bucket: cloud-storage-test
      path: /data/cluster_id/shard_1/orpaned_object-{}
      data: '10'
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --dry-run --to-time 0h
    """
    Then we get response contains
    """
      WouldDeleted: 100
      WouldDeletedSize: 200
      Total: 100
      TotalSize: 200
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --to-time 0h
    """
    Then we get response contains
    """
      Deleted: 100
      DeletedSize: 200
      Total: 100
      TotalSize: 200
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --to-time 0h --dry-run
    """
    Then we get response contains
    """
      WouldDeleted: 0
      WouldDeletedSize: 0
      Total: 0
      TotalSize: 0
    """
 
  Scenario: Clean orphaned objects with prefix
    Given merged clickhouse-tools configuration on clickhouse01,clickhouse02
    """
    object_storage:
      clean:
        verify: False
    """
    When we put object in S3
    """
      bucket: cloud-storage-test
      path: /data_1/orpaned_object.tsv
      data: '10'
    """
    When we put object in S3
    """
      bucket: cloud-storage-test
      path: /data_2/orpaned_object.tsv
      data: '100'
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --dry-run --to-time 0h --prefix "data_1"
    """
    Then we get response contains
    """
      WouldDeleted: 1
      WouldDeletedSize: 2
      Total: 1
      TotalSize: 2
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --to-time 0h --prefix "data_1"
    """
    Then we get response contains
    """
      Deleted: 1
      DeletedSize: 2
      Total: 1
      TotalSize: 2
    """
    And path does not exist in S3
    """
      bucket: cloud-storage-test
      path: /data_1/orpaned_object.tsv
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --dry-run --to-time 0h --prefix "data_2"
    """
    Then we get response contains
    """
      WouldDeleted: 1
      WouldDeletedSize: 3
      Total: 1
      TotalSize: 3
    """
  
  Scenario: Clean with store-state-zk-path works
    When we execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --dry-run --to-time 0h --keep-paths --store-state-zk-path /tmp/shard_1
    """
    Then we get zookeeper node with "/tmp/shard_1" path
    """
    {
        "orphaned_objects_size": 0,
        "deleted_orphaned_objects_size": 0,
        "deleted": false,
        "error_msg": ""
    }
    """
    When we put object in S3
    """
      bucket: cloud-storage-test
      path: /data/orpaned_object.tsv
      data: '1234567890'
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --dry-run --to-time 0h --keep-paths --store-state-zk-path /tmp/shard_1
    """
    Then we get zookeeper node with "/tmp/shard_1" path
    """
    {
        "orphaned_objects_size": 10,
        "deleted_orphaned_objects_size": 10,
        "deleted": false,
        "error_msg": ""
    }
    """

  Scenario: Clean with store-state-local works
    When we execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --dry-run --to-time 0h --keep-paths --store-state-local
    """
    Then we get file /tmp/object_storage_cleanup_state.json
    """
    {
        "orphaned_objects_size": 0,
        "deleted_orphaned_objects_size": 0,
        "deleted": false,
        "error_msg": ""
    }
    """
    When we put object in S3
    """
      bucket: cloud-storage-test
      path: /data/cluster_id/shard_1/orpaned_object.tsv
      data: '1234567890'
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --dry-run --to-time 0h --keep-paths --store-state-local
    """
    Then we get file /tmp/object_storage_cleanup_state.json
    """
    {
        "orphaned_objects_size": 10,
        "deleted_orphaned_objects_size": 10,
        "deleted": false,
        "error_msg": ""
    }
    """

  Scenario: Check incorrect file path
    When we put object in S3
    """
      bucket: cloud-storage-test
      path: /unrelated_path/orpaned_object.tsv
      data: '100'
    """
    When we try to execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --to-time 0h --prefix "unrelated_path"
    """
    Then we get response contains
    """
    Path validation failed
    """

  Scenario: Clean many orphaned objects with size limit bytes
    When we put 20 objects in S3
    """
      bucket: cloud-storage-test
      path: /data/cluster_id/shard_1/orpaned_object-{}
      data: '13'
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --dry-run --to-time 0h
    """
    Then we get response contains
    """
      WouldDeleted: 20
      WouldDeletedSize: 40
      Total: 20
      TotalSize: 40
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --to-time 0h --max-size-to-delete-bytes 30
    """
    Then we get response contains
    """
      Deleted: 15
      DeletedSize: 30
      Total: 20
      TotalSize: 40
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --to-time 0h --dry-run
    """
    Then we get response contains
    """
      WouldDeleted: 5
      WouldDeletedSize: 10
      Total: 5
      TotalSize: 10
    """

  Scenario: Clean many orphaned objects with size limit fraction
    Given merged clickhouse-tools configuration on clickhouse01,clickhouse02
    """
    object_storage:
      clean:
        verify: False
    """
    When we put 20 objects in S3
    """
      bucket: cloud-storage-test
      path: /data_2/orpaned_object-{}
      data: '13'
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --dry-run --to-time 0h --prefix "data_2"
    """
    Then we get response contains
    """
      WouldDeleted: 20
      WouldDeletedSize: 40
      Total: 20
      TotalSize: 40
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --to-time 0h --max-size-to-delete-fraction 0.75 --prefix "data_2"
    """
    Then we get response contains
    """
      Deleted: 15
      DeletedSize: 30
      Total: 20
      TotalSize: 40
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --to-time 0h --dry-run --prefix "data_2"
    """
    Then we get response contains
    """
      WouldDeleted: 5
      WouldDeletedSize: 10
      Total: 5
      TotalSize: 10
    """

  Scenario: Clean with fraction of orphaned size with fraction mode
    Given merged clickhouse-tools configuration on clickhouse01,clickhouse02
    """
    object_storage:
      clean:
        verify: True
        verify_size_error_rate_threshold_fraction: 0
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --to-time 0h --max-size-to-delete-fraction 0.75 --fraction-mode OF_ORPHANED --prefix "data/cluster_id/shard_1"
    """
    Then we get response contains
    """
      Deleted: 0
      DeletedSize: 0
      Total: 0
      TotalSize: 0
    """
    Given merged clickhouse-tools configuration on clickhouse01,clickhouse02
    """
    object_storage:
      clean:
        verify: False
    """
    When we put 20 objects in S3
    """
      bucket: cloud-storage-test
      path: /data/cluster_id/shard_1/orphaned_object-{}
      data: '13'
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --dry-run --to-time 0h --max-size-to-delete-fraction 0.75 --prefix "data/cluster_id/shard_1"
    """
    Then we get response contains
    """
      WouldDeleted: 20
      WouldDeletedSize: 40
      Total: 20
      TotalSize: 40
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --dry-run --to-time 0h --max-size-to-delete-fraction 0.75 --fraction-mode OF_ORPHANED --prefix "data/cluster_id/shard_1"
    """
    Then we get response contains
    """
      WouldDeleted: 15
      WouldDeletedSize: 30
      Total: 20
      TotalSize: 40
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --to-time 0h --max-size-to-delete-fraction 0.75 --fraction-mode OF_ORPHANED --prefix "data/cluster_id/shard_1"
    """
    Then we get response contains
    """
      Deleted: 15
      DeletedSize: 30
      Total: 20
      TotalSize: 40
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --dry-run --to-time 0h --prefix "data/cluster_id/shard_1"
    """
    Then we get response contains
    """
      WouldDeleted: 5
      WouldDeletedSize: 10
      Total: 5
      TotalSize: 10
    """

  Scenario: Sanity check clean many orphaned objects
    Given merged clickhouse-tools configuration on clickhouse01,clickhouse02
    """
    object_storage:
      clean:
        verify_size_error_rate_threshold_fraction: 0.05
    """
    When we put 100 objects in S3
    """
      bucket: cloud-storage-test
      path: /data/cluster_id/shard_1/orpaned_object-{}
      data: '01234567890'
    """
    When we try to execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --dry-run --to-time 0h
    """
    Then we get response contains
    """
      WouldDeleted: 100
      WouldDeletedSize: 1100
      Total: 100
      TotalSize: 1100
    """
    When we try to execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --to-time 0h
    """
    Then it fails with response contains
    """
    Size validation failed
    """

  Scenario: Download of missing backups prevents data from removal
    When we execute command on clickhouse01
    """
    ch-backup backup --name test1 --databases test -f
    """
    And we execute command on clickhouse01
    """
    ls /var/lib/clickhouse/disks/object_storage/shadow
    """
    Then we get response
    """
    test1
    """
    When we execute query on clickhouse01
    """
    DROP TABLE test.table_s3_01 SYNC
    """
    And we execute command on clickhouse01
    """
    chadmin server restart &&
    chadmin --format yaml object-storage clean --to-time 0h --dry-run
    """
    Then we get response contains
    """
      WouldDeleted: 0
      WouldDeletedSize: 0
      Total: 0
      TotalSize: 0
    """
    When we execute command on clickhouse01
    """
    rm -r /var/lib/clickhouse/disks/object_storage/shadow
    """
    And we execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --to-time 0h --dry-run --ignore-missing-cloud-storage-backups
    """
    Then we get response matches
    """
      WouldDeleted: [1-9][0-9]*
      WouldDeletedSize: [1-9][0-9]*
      Total: [1-9][0-9]*
      TotalSize: [1-9][0-9]*
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --to-time 0h --dry-run
    """
    Then we get response contains
    """
      WouldDeleted: 0
      WouldDeletedSize: 0
      Total: 0
      TotalSize: 0
    """
    When we execute command on clickhouse01
    """
    ls /tmp
    """
    Then we get response
    """
    """

  Scenario: All missing backups are downloaded
    When we execute command on clickhouse01
    """
    ch-backup backup --name test1 --databases test -f &&
    ch-backup backup --name test2 --databases test -f &&
    ch-backup backup --name test3 --databases test -f
    """
    And we execute command on clickhouse01
    """
    ls /var/lib/clickhouse/disks/object_storage/shadow
    """
    Then we get response
    """
    test1
    test2
    test3
    """
    When we execute command on clickhouse01
    """
    rm -r /var/lib/clickhouse/disks/object_storage/shadow/test3
    """
    And we execute command on clickhouse01
    """
    chadmin object-storage clean --to-time 0h --dry-run
    """
    Then we get response contains
    """
    Downloading cloud storage metadata from missing backup 'test3'
    """
    When we execute command on clickhouse01
    """
    rm -r /var/lib/clickhouse/disks/object_storage/shadow
    """
    And we execute command on clickhouse01
    """
    chadmin object-storage clean --to-time 0h --dry-run
    """
    Then we get response contains
    """
    Downloading cloud storage metadata from missing backup 'test3'
    """
    And we get response contains
    """
    Downloading cloud storage metadata from missing backup 'test2'
    """
    And we get response contains
    """
    Downloading cloud storage metadata from missing backup 'test1'
    """

  Scenario: Backup deleted before metadata download is skipped
    When we execute command on clickhouse01
    """
    ch-backup backup --name race_backup --databases test -f &&
    rm -r /var/lib/clickhouse/disks/object_storage/shadow/race_backup
    """
    And we execute command on clickhouse01
    """
    real_ch_backup="$(command -v ch-backup)"
    cat > /tmp/ch-backup <<EOF
    #!/bin/bash
    set -e
    if [ "\$1" = "get-cloud-storage-metadata" ]; then
        "${real_ch_backup}" delete "\${@: -1}"
    fi
    exec "${real_ch_backup}" "\$@"
    EOF
    chmod +x /tmp/ch-backup
    PATH="/tmp:${PATH}" chadmin object-storage clean --to-time 0h --dry-run
    """
    Then we get response contains
    """
    Skipping cloud storage metadata from backup 'race_backup': backup is no longer in CREATED state
    """

  Scenario: Sanity check when no objects in CH
    Given we have executed queries on clickhouse02
    """
    SYSTEM SYNC REPLICA test.table_s3_01;
    """
    And we have executed queries on clickhouse01
    """
    DROP TABLE test.table_s3_01 ON CLUSTER '{cluster}' SYNC;
    """
    When we try to execute command on clickhouse01
    """
    chadmin server restart &&
    chadmin --format yaml object-storage clean --dry-run --to-time 0h
    """
    Then we get response contains
    """
      WouldDeleted: 0
      WouldDeletedSize: 0
      Total: 0
      TotalSize: 0
    """

  Scenario: Clean with use-saved-list option
    When we execute query on clickhouse01
    """
    ALTER TABLE test.table_s3_01 DETACH PARTITION '0';
    """
    And we put object in S3
    """
      bucket: cloud-storage-test
      path: /data/cluster_id/shard_1/orpaned_object.tsv
      data: '1'
    """
    And we execute command on clickhouse01
    """
    chadmin server restart &&
    chadmin object-storage collect-info --to-time 0h --traverse-remote
    """
    And we execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --from-time 0h --to-time 0h --dry-run --use-saved-list --keep-paths
    """
    Then we get response contains
    """
      WouldDeleted: 0
      WouldDeletedSize: 0
      Total: 0
      TotalSize: 0
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --from-time 1h --to-time 0h --dry-run --use-saved-list --keep-paths
    """
    Then we get response contains
    """
      WouldDeleted: 1
      WouldDeletedSize: 1
      Total: 1
      TotalSize: 1
    """

  Scenario Outline: Recreate a saved listing with a lost replica left in Keeper
    When we execute query on clickhouse01
    """
    CREATE TABLE test.listing_objects_from_object_storage ON CLUSTER '{cluster}'
    (last_modified DateTime, obj_path String, obj_size UInt64)
    ENGINE = ReplicatedMergeTree('/_system/tables/{shard}/test.listing_objects_from_object_storage<suffix>', '{replica}')
    ORDER BY (last_modified, obj_path)
    """
    And we execute command on clickhouse01
    """
    chadmin zookeeper create '/_system/tables/{shard}/test.listing_objects_from_object_storage<suffix>/replicas/removed-replica/is_lost' 1 --make-parents
    """
    And we execute command on clickhouse01
    """
    chadmin object-storage clean --dry-run --to-time 0h --keep-paths
    """
    Then ZooKeeper node /_system/tables/shard1/test.listing_objects_from_object_storage<suffix>/replicas/removed-replica is absent
    When we execute query on clickhouse01
    """
    SELECT count() = 2 AND countIf(is_readonly) = 0
    FROM clusterAllReplicas('{cluster}', system.replicas)
    WHERE database = 'test' AND table = 'listing_objects_from_object_storage'
    """
    Then we get response
    """
    1
    """
    Examples:
      | suffix                            |
      |                                   |
      | _11111111111111111111111111111111 |

  Scenario: Clean with permanently unavailable replica preserves saved remote listing table locally
    When we execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --dry-run --to-time 0h --keep-paths
    """
    Then we get response contains
    """
      WouldDeleted: 0
      WouldDeletedSize: 0
      Total: 0
      TotalSize: 0
    """
    When we stop clickhouse on clickhouse02
    And we try to execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --dry-run --to-time 0h --keep-paths
    """
    Then it fails
    When we execute query on clickhouse01
    """
    SELECT count() FROM system.tables
    WHERE database = 'test'
    AND name = 'listing_objects_from_object_storage'
    """
    Then we get response
    """
    1
    """

  Scenario: Clean with temporarily unavailable replica succeeds after replica returns
    # The initial availability probe must keep retrying while the replica starts.
    # A request timeout does not delay retries when connections are refused.
    Given merged clickhouse-tools configuration on clickhouse01
    """
    clickhouse:
      retries:
        max_attempts: 30
        max_interval: 1
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --dry-run --to-time 0h --keep-paths
    """
    Then we get response contains
    """
      WouldDeleted: 0
      WouldDeletedSize: 0
      Total: 0
      TotalSize: 0
    """
    When we stop clickhouse on clickhouse02
    And we start executing command on clickhouse01 in background
    """
    chadmin --format yaml object-storage clean --dry-run --to-time 0h --keep-paths
    """
    And we sleep for 1 seconds
    And we start clickhouse on clickhouse02
    Then background command completes successfully
    When we execute query on clickhouse01
    """
    SELECT count() FROM system.tables
    WHERE database = 'test'
    AND name = 'listing_objects_from_object_storage'
    """
    Then we get response
    """
    1
    """

  Scenario: Clean with stat partitioning
    When we execute query on clickhouse01
    """
    ALTER TABLE test.table_s3_01 DETACH PARTITION '0';
    """
    And we put object in S3
    """
      bucket: cloud-storage-test
      path: /data/cluster_id/shard_1/orpaned_object.tsv
      data: '1'
    """
    And we execute command on clickhouse01
    """
    chadmin server restart &&
    chadmin --format yaml object-storage clean --to-time 0h --dry-run --stat-by-period 'day'
    """
    Then we get response matches
    """
    '\d{4}-\d{2}-\d{2}':
      WouldDeleted: 1
      WouldDeletedSize: 1
      Total: 0
      TotalSize: 0
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --to-time 0h --dry-run --stat-by-period 'month'
    """
    Then we get response matches
    """
    \d{4}-\d{2}:
      WouldDeleted: 1
      WouldDeletedSize: 1
      Total: 0
      TotalSize: 0
    """

  Scenario: Clean with use-saved-list option recreates table with outdated schema
    When we execute query on clickhouse01
    """
    CREATE TABLE test.listing_objects_from_object_storage (id UInt32) ENGINE MergeTree ORDER BY id;
    """
    And we execute command on clickhouse01
    """
    chadmin --format yaml object-storage clean --from-time 0h --to-time 0h --dry-run --use-saved-list --keep-paths
    """
    Then we get response contains
    """
      WouldDeleted: 0
      WouldDeletedSize: 0
      Total: 0
      TotalSize: 0
    """
    When we execute query on clickhouse01
    """
    SHOW CREATE TABLE test.listing_objects_from_object_storage
    """
    Then we get response contains
    """
    `last_modified` DateTime
    """
    And we get response contains
    """
    `obj_path` String
    """
    And we get response contains
    """
    `obj_size` UInt64
    """

  Scenario Outline: Service tables cleanup - old tables are removed with retention_days = 0
    Given merged clickhouse-tools configuration on clickhouse01,clickhouse02
    """
    object_storage:
      space_usage:
        service_tables_retention_days: 0        
    """
    # First, create some service tables by running collect-info
    When we execute command on clickhouse01
    """
    chadmin server restart &&
    chadmin object-storage collect-info --to-time 0h --traverse-remote
    """
    When we execute query on clickhouse01
    """
    SELECT count() FROM system.tables
    WHERE database = 'test'
    AND (name LIKE '%local_objects_object_storage%'
         OR name LIKE '%orphaned_objects_object_storage%'
         OR name LIKE '%listing_objects_from_object_storage%')
    """
    Then we get response
    """
    3
    """
    # Run <command> - this should clean up old unique tables and create new ones
    When we execute command on clickhouse01
    """
    chadmin server restart &&
    <command>
    """
    # Should still have 3 service tables (cleanup old, create new)
    When we execute query on clickhouse01
    """
    SELECT count() FROM system.tables
    WHERE database = 'test'
    AND (name LIKE '%local_objects_object_storage%'
         OR name LIKE '%orphaned_objects_object_storage%'
         OR name LIKE '%listing_objects_from_object_storage%')
    """
    Then we get response
    """
    3
    """

    Examples:
      | command                                                            |
      | chadmin object-storage collect-info --to-time 0h --traverse-remote |
      | chadmin object-storage clean --to-time 0h --dry-run                |

  Scenario: Service tables cleanup - retention period works correctly
    Given merged clickhouse-tools configuration on clickhouse01,clickhouse02
    """
    object_storage:
      space_usage:
        service_tables_retention_days: 1
    """
    # Create one old table (older than 1 day) and one recent table (newer than 1 day)
    When we execute query on clickhouse01
    """
    CREATE TABLE test.local_objects_object_storage_11111111_1111_1111_1111_111111111111_20240101_120000 (
        obj_path String,
        state String,
        obj_size UInt64,
        ref_count UInt32
    ) ENGINE MergeTree ORDER BY obj_path;
    """
    And we execute query on clickhouse01
    """
    CREATE TABLE test.local_objects_object_storage_22222222_2222_2222_2222_222222222222_20991231_120000 (
        obj_path String,
        state String,
        obj_size UInt64,
        ref_count UInt32
    ) ENGINE MergeTree ORDER BY obj_path
    """
    # Run collect-info - should remove old table but keep recent one
    When we execute command on clickhouse01
    """
    chadmin object-storage collect-info --to-time 0h  --traverse-remote
    """
    # Verify old table was removed
    When we execute query on clickhouse01
    """
    SELECT count() FROM system.tables
    WHERE database = 'test'
    AND name = 'local_objects_object_storage_11111111_1111_1111_1111_111111111111_20240101_120000'
    """
    Then we get response
    """
    0
    """
    # Verify recent table was kept
    When we execute query on clickhouse01
    """
    SELECT count() FROM system.tables
    WHERE database = 'test'
    AND name = 'local_objects_object_storage_22222222_2222_2222_2222_222222222222_20991231_120000'
    """
    Then we get response
    """
    1
    """

  Scenario: Service tables cleanup - preserve the base table and tables for another disk
    Given merged clickhouse-tools configuration on clickhouse01,clickhouse02
    """
    object_storage:
      space_usage:
        service_tables_retention_days: 0
        local_blobs_table_prefix: "local_blobs_"
    """
    # Create a non-unique service table (simulating base table without UUID/timestamp)
    When we execute query on clickhouse01
    """
    CREATE TABLE test.local_blobs_object_storage (
        obj_path String,
        state String,
        obj_size UInt64,
        ref_count UInt32
    ) ENGINE MergeTree ORDER BY obj_path
    """
    And we execute query on clickhouse01
    """
    CREATE TABLE test.local_blobs_object_storage_cold_00000000_0000_0000_0000_000000000001_20000101_000000
    (x UInt8) ENGINE=Memory
    """
    # Run cleanup for object_storage, which shares a prefix with object_storage_cold.
    When we execute command on clickhouse01
    """
    chadmin object-storage collect-info --to-time 0h --traverse-remote
    """
    # Both the base table and the other disk's old unique table must survive.
    When we execute query on clickhouse01
    """
    SELECT count() FROM system.tables
    WHERE database = 'test'
    AND name IN ('local_blobs_object_storage',
                 'local_blobs_object_storage_cold_00000000_0000_0000_0000_000000000001_20000101_000000')
    """
    Then we get response
    """
    2
    """
