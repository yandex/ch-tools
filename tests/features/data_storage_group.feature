Feature: chadmin data-store commands

  Background:
    Given default configuration
    And a working s3
    And a working zookeeper
    And a working clickhouse on clickhouse01
    And a working clickhouse on clickhouse02
    
  Scenario: Check collect clean orphaned data.
    When we execute command on clickhouse01
    """
    mkdir -p /var/lib/clickhouse/disks/object_storage/store/123/1234678-f435-49dd-9358-fffc12b758b0
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml data-store clean-orphaned-tables --store-path /var/lib/clickhouse/disks/object_storage/store
    """
    Then we get response contains
    """
    - path: /var/lib/clickhouse/disks/object_storage/store/123
      status: not_used
      size: 8.0K
      removed: false
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml data-store clean-orphaned-tables --store-path /var/lib/clickhouse/disks/object_storage/store --remove
    """
    Then we get response contains
    """
    - path: /var/lib/clickhouse/disks/object_storage/store/123
      status: not_used
      size: 8.0K
      removed: true
    """

  Scenario: Check remove orphaned sql object whole db.
    When we execute command on clickhouse01
    """
    mkdir -p /var/lib/clickhouse/disks/object_storage/data/db2/test2
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml data-store cleanup-data-dir --disk object_storage
    """
    Then we get response contains
    """
    - path: /var/lib/clickhouse/disks/object_storage/data/db2
      deleted: 'No'
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml data-store cleanup-data-dir --disk object_storage --remove
    """
    Then we get response contains
    """
    - path: /var/lib/clickhouse/disks/object_storage/data/db2
      deleted: 'Yes'
    """

  @require_version_less_than_26.1
  Scenario: Check remove orphaned sql object single table.
    When we execute queries on clickhouse01
    """
    CREATE DATABASE db1 Engine=Lazy(20);
    CREATE TABLE db1.test (a int) Engine=StripeLog() SETTINGS storage_policy='object_storage';
    """
    When we execute command on clickhouse01
    """
    mkdir -p /var/lib/clickhouse/disks/object_storage/data/db1/test1
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml data-store cleanup-data-dir --disk object_storage
    """
    Then we get response contains
    """
    - path: /var/lib/clickhouse/disks/object_storage/data/db1/test1
      deleted: 'No'
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml data-store cleanup-data-dir --disk object_storage --remove
    """
    Then we get response contains
    """
    - path: /var/lib/clickhouse/disks/object_storage/data/db1/test1
      deleted: 'Yes'
    """

  Scenario: Offline-detach object-storage parts while the second replica is unavailable.
    When we execute queries on clickhouse01
    """
    DROP DATABASE IF EXISTS quarantine_parts ON CLUSTER 'cluster' SYNC;
    CREATE DATABASE quarantine_parts ON CLUSTER 'cluster';
    CREATE TABLE quarantine_parts.parts UUID '20000000-0000-0000-0000-000000000001' ON CLUSTER 'cluster' (n UInt32)
    ENGINE = ReplicatedMergeTree('/tables/quarantine_parts', '{replica}')
    PARTITION BY n ORDER BY n SETTINGS storage_policy = 'object_storage';
    INSERT INTO quarantine_parts.parts VALUES (0);
    """
    And we execute queries on clickhouse02
    """
    SYSTEM SYNC REPLICA quarantine_parts.parts;
    """
    And we execute query on clickhouse02
    """
    SELECT count() FROM quarantine_parts.parts
    """
    Then we get response
    """
    1
    """
    When we stop clickhouse on clickhouse02
    And we stop clickhouse on clickhouse01
    And we sleep for 5 seconds
    And we execute command on clickhouse01
    """
    chadmin --format yaml data-store detach-object-storage-parts --parts-file /tmp/quarantined-parts.json
    """
    Then we get response contains
    """
      moved: 1
    """
    And we get response contains
    """
      zookeeper_nodes: 2
    """
    And we get response contains
    """
      local_replicas:
      - clickhouse01.ch_tools_test
      replicas_to_mark_lost:
      - clickhouse02.ch_tools_test
    """
    When we execute command on clickhouse01
    """
    test -d /var/lib/clickhouse/disks/object_storage/store/200/20000000-0000-0000-0000-000000000001/detached/broken-on-start_0_0_0_0
    python3 -c "import json; manifest = json.load(open('/tmp/quarantined-parts.json')); assert manifest['dry_run'] is False; assert manifest['parts'][0]['part_name'] == '0_0_0_0'"
    ! chadmin zookeeper exists /tables/quarantine_parts/replicas/clickhouse01.ch_tools_test/parts/0_0_0_0
    ! chadmin zookeeper exists /tables/quarantine_parts/replicas/clickhouse02.ch_tools_test/parts/0_0_0_0
    test "$(chadmin zookeeper get /tables/quarantine_parts/replicas/clickhouse01.ch_tools_test/is_lost)" = 0
    test "$(chadmin zookeeper get /tables/quarantine_parts/replicas/clickhouse02.ch_tools_test/is_lost)" = 1
    """
    And we execute command on clickhouse02
    """
    supervisorctl status clickhouse-server | grep -q STOPPED
    """
    And we start clickhouse on clickhouse01
    And we execute query on clickhouse01
    """
    SELECT count() FROM system.parts WHERE database = 'quarantine_parts' AND table = 'parts' AND active
    """
    Then we get response
    """
    0
    """
    When we execute query on clickhouse01
    """
    SELECT count() FROM system.detached_parts WHERE database = 'quarantine_parts' AND table = 'parts'
    """
    Then we get response
    """
    1
    """

  Scenario: Refuse to detach object-storage parts while another replica is active.
    When we execute queries on clickhouse01
    """
    DROP DATABASE IF EXISTS quarantine_active ON CLUSTER 'cluster' SYNC;
    CREATE DATABASE quarantine_active ON CLUSTER 'cluster';
    CREATE TABLE quarantine_active.parts UUID '20000000-0000-0000-0000-000000000002' ON CLUSTER 'cluster' (n UInt32)
    ENGINE = ReplicatedMergeTree('/tables/quarantine_active', '{replica}')
    PARTITION BY n ORDER BY n SETTINGS storage_policy = 'object_storage';
    INSERT INTO quarantine_active.parts VALUES (0);
    """
    And we execute command on clickhouse01
    """
    chadmin wait replication-sync --total-timeout 10 --replica-timeout 3
    """
    When we stop clickhouse on clickhouse01
    And we sleep for 5 seconds
    And we try to execute command on clickhouse01
    """
    chadmin --format yaml data-store detach-object-storage-parts
    """
    Then it fails with response contains
    """
    Keeper replica is active for quarantine_active.parts
    """
    When we execute command on clickhouse01
    """
    table_dir=/var/lib/clickhouse/disks/object_storage/store/200/20000000-0000-0000-0000-000000000002
    test -d "$table_dir/0_0_0_0"
    test ! -e "$table_dir/detached/broken-on-start_0_0_0_0"
    chadmin zookeeper exists /tables/quarantine_active/replicas/clickhouse01.ch_tools_test/parts/0_0_0_0
    chadmin zookeeper exists /tables/quarantine_active/replicas/clickhouse02.ch_tools_test/parts/0_0_0_0
    """

  Scenario: Dry-run preserves an object-storage part and its replica metadata.
    When we execute queries on clickhouse01
    """
    DROP DATABASE IF EXISTS quarantine_dry_run ON CLUSTER 'cluster' SYNC;
    CREATE DATABASE quarantine_dry_run ON CLUSTER 'cluster';
    CREATE TABLE quarantine_dry_run.parts UUID '20000000-0000-0000-0000-000000000003' ON CLUSTER 'cluster' (n UInt32)
    ENGINE = ReplicatedMergeTree('/tables/quarantine_dry_run', '{replica}')
    PARTITION BY n ORDER BY n SETTINGS storage_policy = 'object_storage';
    INSERT INTO quarantine_dry_run.parts VALUES (0);
    """
    And we execute command on clickhouse01
    """
    chadmin wait replication-sync --total-timeout 10 --replica-timeout 3
    """
    When we stop clickhouse on clickhouse02
    And we stop clickhouse on clickhouse01
    And we sleep for 5 seconds
    And we execute command on clickhouse01
    """
    chadmin --format yaml data-store detach-object-storage-parts --dry-run --parts-file /tmp/quarantined-dry-run-parts.json
    """
    Then we get response contains
    """
      dry_run: true
    """
    And we get response contains
    """
      moved: 0
    """
    And we get response contains
    """
      zookeeper_nodes: 2
    """
    And we get response contains
    """
      local_replicas:
      - clickhouse01.ch_tools_test
      replicas_to_mark_lost:
      - clickhouse02.ch_tools_test
    """
    When we execute command on clickhouse01
    """
    table_dir=/var/lib/clickhouse/disks/object_storage/store/200/20000000-0000-0000-0000-000000000003
    test -d "$table_dir/0_0_0_0"
    test ! -e "$table_dir/detached/broken-on-start_0_0_0_0"
    python3 -c "import json; manifest = json.load(open('/tmp/quarantined-dry-run-parts.json')); assert manifest['dry_run'] is True; assert manifest['parts'][0]['part_name'] == '0_0_0_0'"
    chadmin zookeeper exists /tables/quarantine_dry_run/replicas/clickhouse01.ch_tools_test/parts/0_0_0_0
    chadmin zookeeper exists /tables/quarantine_dry_run/replicas/clickhouse02.ch_tools_test/parts/0_0_0_0
    test "$(chadmin zookeeper get /tables/quarantine_dry_run/replicas/clickhouse01.ch_tools_test/is_lost)" = 0
    test "$(chadmin zookeeper get /tables/quarantine_dry_run/replicas/clickhouse02.ch_tools_test/is_lost)" = 0
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml data-store detach-object-storage-parts --dry-run --no-mark-replicas-lost
    """
    Then we get response contains
    """
      local_replicas:
      - clickhouse01.ch_tools_test
      replicas_to_mark_lost: []
    """

  Scenario: Offline detachment permits attaching the same S3 data again.
    When we execute queries on clickhouse01
    """
    DROP DATABASE IF EXISTS quarantine_dedup ON CLUSTER 'cluster' SYNC;
    CREATE DATABASE quarantine_dedup ON CLUSTER 'cluster';
    CREATE TABLE quarantine_dedup.parts UUID '20000000-0000-0000-0000-000000000004' ON CLUSTER 'cluster' (n UInt32)
    ENGINE = ReplicatedMergeTree('/tables/quarantine_dedup', '{replica}')
    PARTITION BY n ORDER BY n SETTINGS storage_policy = 'object_storage';
    INSERT INTO quarantine_dedup.parts VALUES (0);
    """
    And we execute command on clickhouse01
    """
    set -e
    chadmin wait replication-sync --total-timeout 10 --replica-timeout 3
    chadmin zookeeper create /tables/quarantine_dedup/blocks/0_test 0_0_0_0
    """
    And we stop clickhouse on clickhouse02
    And we stop clickhouse on clickhouse01
    And we sleep for 5 seconds
    And we execute command on clickhouse01
    """
    set -e
    chadmin data-store detach-object-storage-parts
    ! chadmin zookeeper exists /tables/quarantine_dedup/blocks/0_test
    chadmin zookeeper create /tables/quarantine_dedup/blocks/0_test 0_0_0_0
    """
    And we start clickhouse on clickhouse01
    And we execute command on clickhouse01
    """
    set -e
    chadmin partition attach --database quarantine_dedup --reason broken-on-start --check-s3-objects range --cleanup-deduplication
    ! chadmin zookeeper exists /tables/quarantine_dedup/blocks/0_test
    """
    And we execute query on clickhouse01
    """
    SELECT count(), sum(n) FROM quarantine_dedup.parts;
    """
    Then we get response
    """
    1	0
    """

  Scenario: Range mode detects an object whose HEAD succeeds but body cannot be read.
    When we execute queries on clickhouse01
    """
    DROP DATABASE IF EXISTS object_check_mode;
    CREATE DATABASE object_check_mode;
    CREATE TABLE object_check_mode.data (value String, p UInt32)
    ENGINE=MergeTree() ORDER BY value PARTITION BY p
    SETTINGS storage_policy='object_storage', min_bytes_for_wide_part=0;
    INSERT INTO object_check_mode.data
    SELECT randomPrintableASCII(128), 0 FROM numbers(10000);
    """
    And we make s3 objects for active part file value.bin unreadable from table object_check_mode.data on clickhouse01
    When we execute command on clickhouse01
    """
    chadmin --format yaml data-store detect-broken-partitions
    """
    Then we get response
    """
    data: []
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml data-store detect-broken-partitions --mode range
    """
    Then we get response contains
    """
    - database: object_check_mode
      table: data
      partition_id: '0'
    """
    When we try to execute command on clickhouse01
    """
    chadmin --format yaml data-store detect-broken-partitions --mode range --detach
    """
    Then it fails with response contains
    """
    S3 check circuit breaker: 1 of 1 checked part(s) are broken (100.00%), threshold is 50.00%; no actions were performed
    """
    And we get response contains
    """
    - database: object_check_mode
      table: data
      partition_id: '0'
      check: unknown
      action: none
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml data-store detect-broken-partitions --mode range --detach --max-broken-parts-percentage 100
    """
    Then we get response contains
    """
      check: unknown
      action: none
    """
    And we get response contains
    """
        - name: value.bin
          check: unknown
          recoverable: false
          action: none
    """
    When we execute query on clickhouse01
    """
    SELECT count() FROM system.parts
    WHERE database = 'object_check_mode' AND table = 'data' AND active
    """
    Then we get response
    """
    1
    """

  Scenario: Full object check detects a size mismatch after a successful range read.
    When we execute queries on clickhouse01
    """
    DROP DATABASE IF EXISTS object_check_mode;
    CREATE DATABASE object_check_mode;
    CREATE TABLE object_check_mode.data (value UInt32, p UInt32)
    ENGINE=MergeTree() ORDER BY value PARTITION BY p
    SETTINGS storage_policy='object_storage', min_bytes_for_wide_part=0;
    INSERT INTO object_check_mode.data SELECT number, 0 FROM numbers(3);
    """
    And we replace s3 objects for active part file columns.txt from table object_check_mode.data on clickhouse01 with content of size 1
    When we execute command on clickhouse01
    """
    chadmin --format yaml data-store detect-broken-partitions --mode range
    """
    Then we get response
    """
    data: []
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml data-store detect-broken-partitions --mode full
    """
    Then we get response contains
    """
    - database: object_check_mode
      table: data
      partition_id: '0'
      check: corrupted
    """
    And we get response contains
    """
        - name: columns.txt
          check: corrupted
          recoverable: false
          action: none
    """
    When we execute command on clickhouse01
    """
    chadmin --format json data-store detect-broken-partitions --mode full > /tmp/broken-partitions.json
    chadmin partition attach --dry-run --use-partition-list-from-json /tmp/broken-partitions.json
    """
    Then we get response contains
    """
    ALTER TABLE `object_check_mode`.`data` ATTACH PARTITION ID '0'
    """

  @require_version_26.12
  Scenario Outline: Report an unrecoverable <filename> in a <storage> part
    When we execute queries on clickhouse01
    """
    CREATE TABLE default.unrecoverable_part
    (
        id UInt64,
        PROJECTION p (SELECT id ORDER BY id)
    )
    ENGINE = MergeTree ORDER BY id
    SETTINGS storage_policy = 'object_storage', min_bytes_for_full_part_storage = <min_bytes>;
    INSERT INTO default.unrecoverable_part SELECT number FROM numbers(3);
    """
    And we remove s3 object for active part file <filename> from table default.unrecoverable_part on clickhouse01
    When we execute command on clickhouse01
    """
    chadmin --format yaml data-store detect-broken-partitions --restore-recoverable --max-broken-parts-percentage 100
    """
    Then we get response contains
    """
        - name: <filename>
          check: missing
          recoverable: false
          action: unrecoverable
          action_detail: <detail>
    """

    Examples:
    | storage | min_bytes  | filename           | detail                                                |
    | Packed  | 1073741824 | data.packed        | Packed part cannot be regenerated from local metadata |
    | Full    | 0          | p.proj/count.txt   | Projection files are not restored                     |
    | Packed  | 1073741824 | p.proj/data.packed | Projection files are not restored                     |

  @require_version_26.12
  Scenario Outline: Preserve a partition with a broken Packed projection during <action>
    When we execute queries on clickhouse01
    """
    CREATE TABLE default.unsafe_detach (id UInt64, PROJECTION p (SELECT id ORDER BY id))
    ENGINE = MergeTree ORDER BY id
    SETTINGS storage_policy = 'object_storage', min_bytes_for_full_part_storage = 0,
             allow_remote_fs_zero_copy_replication = 1;
    SYSTEM STOP MERGES default.unsafe_detach;
    INSERT INTO default.unsafe_detach VALUES (0);
    ALTER TABLE default.unsafe_detach MODIFY SETTING min_bytes_for_full_part_storage = 1073741824;
    INSERT INTO default.unsafe_detach VALUES (1);
    INSERT INTO default.unsafe_detach VALUES (2);
    """
    And we remove s3 object for active part 0 file checksums.txt from table default.unsafe_detach on clickhouse01
    And we remove s3 object for active part 1 file p.proj/data.packed from table default.unsafe_detach on clickhouse01
    When we execute command on clickhouse01
    """
    chadmin --format yaml data-store detect-broken-partitions <action> --max-broken-parts-percentage 100
    """
    Then we get response contains
    """
    action: detach_skipped
    """
    And we get response contains
    """
    DETACH skipped: a broken Packed projection can cause data loss in MergeTree
    """
    When we execute query on clickhouse01
    """
    SELECT arraySort(groupArray(id)) FROM default.unsafe_detach SETTINGS optimize_use_projections = 0
    """
    Then we get response
    """
    [0,1,2]
    """

    Examples:
    | action                |
    | --detach              |
    | --reattach            |
    | --restore-recoverable |

  Scenario Outline: Restore recoverable <filename> file for broken object storage part.
    When we execute queries on clickhouse01
    """
    DROP DATABASE IF EXISTS restore_recoverable;
    CREATE DATABASE restore_recoverable;
    CREATE TABLE restore_recoverable.file_restore (a UInt32, p UInt32) ENGINE=MergeTree() ORDER BY a PARTITION BY p SETTINGS storage_policy='object_storage', min_bytes_for_wide_part=0;
    INSERT INTO restore_recoverable.file_restore SELECT number, 0 FROM numbers(3);
    """
    And we remove s3 object for active part file <filename> from table restore_recoverable.file_restore on clickhouse01
    When we execute command on clickhouse01
    """
    chadmin --format yaml data-store detect-broken-partitions --restore-recoverable --max-broken-parts-percentage 100
    """
    Then we get response contains
    """
        - name: <filename>
          check: missing
          recoverable: true
          action: restored
          action_detail: <detail>
    """
    When we execute query on clickhouse01
    """
    SELECT count() FROM restore_recoverable.file_restore
    """
    Then we get response
    """
    3
    """

    Examples:
    | filename                      | detail                                              |
    | checksums.txt                 | regenerated by ClickHouse ATTACH PARTITION          |
    | count.txt                     | uploaded generated content with exact metadata size |
    | default_compression_codec.txt | uploaded generated content with exact metadata size |
    | columns.txt                   | regenerated by ClickHouse ATTACH PARTITION          |

  Scenario: Restore all recoverable files missing from the same object storage part.
    When we execute queries on clickhouse01
    """
    DROP DATABASE IF EXISTS restore_recoverable;
    CREATE DATABASE restore_recoverable;
    CREATE TABLE restore_recoverable.file_restore (a UInt32, p UInt32) ENGINE=MergeTree() ORDER BY a PARTITION BY p SETTINGS storage_policy='object_storage', min_bytes_for_wide_part=0;
    INSERT INTO restore_recoverable.file_restore SELECT number, 0 FROM numbers(3);
    """
    And we remove s3 object for active part file checksums.txt from table restore_recoverable.file_restore on clickhouse01
    And we remove s3 object for active part file columns.txt from table restore_recoverable.file_restore on clickhouse01
    And we remove s3 object for active part file count.txt from table restore_recoverable.file_restore on clickhouse01
    And we remove s3 object for active part file default_compression_codec.txt from table restore_recoverable.file_restore on clickhouse01
    When we execute command on clickhouse01
    """
    chadmin --format yaml data-store detect-broken-partitions --restore-recoverable --max-broken-parts-percentage 100
    """
    Then we get response contains
    """
        - name: checksums.txt
          check: missing
          recoverable: true
          action: restored
          action_detail: regenerated by ClickHouse ATTACH PARTITION
    """
    And we get response contains
    """
        - name: columns.txt
          check: missing
          recoverable: true
          action: restored
          action_detail: regenerated by ClickHouse ATTACH PARTITION
    """
    And we get response contains
    """
        - name: count.txt
          check: missing
          recoverable: true
          action: restored
          action_detail: uploaded generated content with exact metadata size
    """
    And we get response contains
    """
        - name: default_compression_codec.txt
          check: missing
          recoverable: true
          action: restored
          action_detail: uploaded generated content with exact metadata size
    """
    When we execute query on clickhouse01
    """
    SELECT count() FROM restore_recoverable.file_restore
    """
    Then we get response
    """
    3
    """

  Scenario Outline: Restore multiple broken parts in one partition with <partition_action>.
    When we execute queries on clickhouse01
    """
    DROP DATABASE IF EXISTS restore_recoverable;
    CREATE DATABASE restore_recoverable;
    CREATE TABLE restore_recoverable.multi_part (a UInt32, p UInt32) ENGINE=MergeTree() ORDER BY a PARTITION BY p SETTINGS storage_policy='object_storage', min_bytes_for_wide_part=1000000000, min_rows_for_wide_part=1000000000;
    SYSTEM STOP MERGES restore_recoverable.multi_part;
    INSERT INTO restore_recoverable.multi_part SELECT number, 0 FROM numbers(3);
    INSERT INTO restore_recoverable.multi_part SELECT number + 3, 0 FROM numbers(3);
    """
    And we remove s3 object for active part 0 file checksums.txt from table restore_recoverable.multi_part on clickhouse01
    And we remove s3 object for active part 1 file columns.txt from table restore_recoverable.multi_part on clickhouse01
    When we execute command on clickhouse01
    """
    chadmin --format yaml data-store detect-broken-partitions --restore-recoverable <partition_action> --max-broken-parts-percentage 100
    """
    Then we get response contains
    """
        - name: checksums.txt
          check: missing
          recoverable: true
          action: restored
          action_detail: regenerated by ClickHouse ATTACH PARTITION
    """
    And we get response contains
    """
        - name: columns.txt
          check: missing
          recoverable: false
          action: unrecoverable
          action_detail: columns.txt can be restored only for Wide parts
    """
    And we get response contains
    """
      action: <partition_status>
    """
    When we execute query on clickhouse01
    """
    SELECT count() FROM system.parts WHERE database='restore_recoverable' AND table='multi_part' AND active
    """
    Then we get response
    """
    <active_parts>
    """
    When we execute query on clickhouse01
    """
    SELECT count() FROM system.detached_parts WHERE database='restore_recoverable' AND table='multi_part'
    """
    Then we get response
    """
    <detached_parts>
    """

    Examples:
    | partition_action | partition_status | active_parts | detached_parts |
    | --reattach       | reattached       | 1            | 1              |
    | --detach         | detached         | 0            | 2              |

  # TODO: enable after detach partition fix
  @skip
  Scenario: Reattach partitions with broken parts from zero copy
    When we execute queries on clickhouse01
    """
    SYSTEM STOP MERGES;

    DROP DATABASE IF EXISTS test_db;
    CREATE DATABASE test_db;
    CREATE TABLE test_db.table1 (a int, b int) ENGINE=ReplicatedMergeTree('/clickhouse/{database}/{table}', '{replica}') ORDER BY a PARTITION BY a 
    SETTINGS storage_policy='object_storage', allow_remote_fs_zero_copy_replication=1, disable_detach_partition_for_zero_copy_replication = 0;
    INSERT INTO test_db.table1 SELECT 1, 1;
    INSERT INTO test_db.table1 SELECT 1, 2;
    INSERT INTO test_db.table1 SELECT 2, 1;
    INSERT INTO test_db.table1 SELECT 3, 1;

    CREATE TABLE test_db.table2 (a int, b int) ENGINE=ReplicatedMergeTree('/clickhouse/{database}/{table}', '{replica}') ORDER BY a PARTITION BY a 
    SETTINGS storage_policy='object_storage', allow_remote_fs_zero_copy_replication=1, disable_detach_partition_for_zero_copy_replication = 0;

    INSERT INTO test_db.table2 SELECT 1, 1;
    INSERT INTO test_db.table2 SELECT 2, 1;
    INSERT INTO test_db.table2 SELECT 3, 1;
    """
    # Imitate "bad" behavior of zero copy, when s3 objects are removed earlier than needed.
    And we remove key from s3 for partitions database test_db on clickhouse01
    """
    test_db:
      table1: ['1', '2']
      table2: ['1', '2', '3']
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml data-store detect-broken-partitions
    """
    Then we get response contains
    """
    - database: test_db
      table: table1
      partition_id: '1'
    - database: test_db
      table: table1
      partition_id: '2'
    - database: test_db
      table: table2
      partition_id: '1'
    - database: test_db
      table: table2
      partition_id: '2'
    - database: test_db
      table: table2
      partition_id: '3'
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml data-store detect-broken-partitions --reattach --max-broken-parts-percentage 100
    """
    When we execute queries on clickhouse01
    """
    SELECT * FROM test_db.table1;
    SELECT * FROM test_db.table2;
    """

  # TODO: enable after detach partition fix
  @skip
  Scenario: Detach partitions with broken parts from zero copy
    When we execute queries on clickhouse01
    """
    SYSTEM STOP MERGES;

    DROP DATABASE IF EXISTS test_db;
    CREATE DATABASE test_db;
    CREATE TABLE test_db.table1 (a int, b int) ENGINE=ReplicatedMergeTree('/clickhouse/{database}/{table}', '{replica}') ORDER BY a PARTITION BY a 
    SETTINGS storage_policy='object_storage', allow_remote_fs_zero_copy_replication=1, disable_detach_partition_for_zero_copy_replication = 0;
    INSERT INTO test_db.table1 SELECT 1, 1;
    INSERT INTO test_db.table1 SELECT 1, 2;
    INSERT INTO test_db.table1 SELECT 2, 1;
    INSERT INTO test_db.table1 SELECT 3, 1;

    CREATE TABLE test_db.table2 (a int, b int) ENGINE=ReplicatedMergeTree('/clickhouse/{database}/{table}', '{replica}') ORDER BY a PARTITION BY a 
    SETTINGS storage_policy='object_storage', allow_remote_fs_zero_copy_replication=1, disable_detach_partition_for_zero_copy_replication = 0;

    INSERT INTO test_db.table2 SELECT 1, 1;
    INSERT INTO test_db.table2 SELECT 2, 1;
    INSERT INTO test_db.table2 SELECT 3, 1;
    """
    # Imitate "bad" behavior of zero copy, when s3 objects are removed earlier than needed.
    And we remove key from s3 for partitions database test_db on clickhouse01
    """
    test_db:
      table1: ['1', '2']
      table2: ['1', '2', '3']
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml data-store detect-broken-partitions
    """
    Then we get response contains
    """
    - database: test_db
      table: table1
      partition_id: '1'
    - database: test_db
      table: table1
      partition_id: '2'
    - database: test_db
      table: table2
      partition_id: '1'
    - database: test_db
      table: table2
      partition_id: '2'
    - database: test_db
      table: table2
      partition_id: '3'
    """
    When we execute command on clickhouse01
    """
    chadmin --format yaml data-store detect-broken-partitions --detach --max-broken-parts-percentage 100
    """
    When we execute queries on clickhouse01
    """
    SELECT * FROM test_db.table1;
    SELECT * FROM test_db.table2;
    """

  Scenario: Attach broken partitions.
    When we execute queries on clickhouse01
    """
    CREATE DATABASE test;
    CREATE TABLE test.table(a UInt32, b UInt32) ENGINE=MergeTree() ORDER BY a PARTITION BY b;
    INSERT INTO test.table SELECT number, number FROM numbers(3);
    """
    When we move parts as broken_on_start for table test.table on clickhouse01
    And we execute command on clickhouse01
    """
    chadmin part remove-detached-part-prefix --reason broken-on-start --all
    chadmin partition attach --all
    """
    And we execute query on clickhouse01
    """
    SELECT count() FROM test.table
    """
    Then we get response
    """
    3
    """
