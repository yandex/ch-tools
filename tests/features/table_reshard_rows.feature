Feature: Reshard fixed table history through a Distributed target

  Background:
    Given a working s3
    And a working clickhouse on clickhouse01
    And a working clickhouse on clickhouse02

  Scenario: Forecast unequal weights, select a current replica and copy the history once
    Given we have executed queries on clickhouse01
    """
    CREATE TABLE history (id UInt64, value String) ENGINE=ReplicatedMergeTree('/reshard/history', 'one') ORDER BY id;
    SYSTEM STOP PULLING REPLICATION LOG history;
    CREATE TABLE new_local (value String, id UInt64) ENGINE=MergeTree ORDER BY id;
    CREATE TABLE new_dist AS new_local ENGINE=Distributed(rows_weighted, default, new_local, id);
    """
    And we have executed queries on clickhouse02
    """
    CREATE TABLE history (id UInt64, value String) ENGINE=ReplicatedMergeTree('/reshard/history', 'two') ORDER BY id;
    INSERT INTO history SELECT number, toString(number) FROM numbers(12);
    SYSTEM SYNC REPLICA history;
    CREATE TABLE new_local (value String, id UInt64) ENGINE=MergeTree ORDER BY id;
    """
    When we execute command on clickhouse01
    """
    chadmin table reshard --mode rows --cluster cluster --table default.history --target-distributed default.new_dist --dry-run
    """
    Then we get response contains
    """
    shard 1 = clickhouse02:9000
    """
    And we get response contains
    """
    Forecast: shard 1 = 8 rows
    Forecast: shard 2 = 4 rows
    """
    When we execute query on clickhouse01
    """
    SELECT count() FROM new_dist
    """
    Then we get query response
    """
    0
    """
    When we execute queries on clickhouse01
    """
    SYSTEM START PULLING REPLICATION LOG history;
    SYSTEM SYNC REPLICA history;
    """
    And we execute command on clickhouse01
    """
    chadmin table reshard --mode rows --cluster cluster --table default.history --target-distributed default.new_dist
    """
    Then we get response contains
    """
    Verified 12 rows and checksum
    """
    When we execute query on clickhouse02
    """
    SELECT arraySort(groupArray(id)), countIf(value != toString(id)) FROM new_local
    """
    Then we get query response
    """
    [0,1,3,4,6,7,9,10]\t0
    """
    When we execute query on clickhouse01
    """
    SELECT arraySort(groupArray(id)), (SELECT count() FROM history) FROM new_local
    """
    Then we get query response
    """
    [2,5,8,11]\t12
    """

  Scenario: Report partial foreground delivery and refuse a retry against the nonempty target
    Given we have executed queries on clickhouse02
    """
    CREATE TABLE old_parts (id UInt64) ENGINE=MergeTree ORDER BY id;
    INSERT INTO old_parts VALUES (0), (2);
    CREATE TABLE received (id UInt64, CONSTRAINT allowed CHECK id != 3) ENGINE=MergeTree ORDER BY id;
    """
    And we have executed queries on clickhouse01
    """
    CREATE TABLE old_parts (id UInt64) ENGINE=MergeTree ORDER BY id;
    INSERT INTO old_parts VALUES (3);
    CREATE TABLE received (id UInt64) ENGINE=MergeTree ORDER BY id;
    CREATE TABLE route AS received ENGINE=Distributed(rows_weighted, default, received, id);
    """
    When we try to execute command on clickhouse01
    """
    chadmin table reshard --mode rows --cluster rows_weighted --table default.old_parts --target-distributed default.route
    """
    Then it fails with response contains
    """
    Target shard 1 (clickhouse02:9000): 1 rows
    """
    And we get response contains
    """
    Target shard 2 (clickhouse01:9000): 1 rows
    """
    When we try to execute command on clickhouse01
    """
    chadmin table reshard --mode rows --cluster rows_weighted --table default.old_parts --target-distributed default.route
    """
    Then it fails with response contains
    """
    Target is not empty
    """
    When we execute query on clickhouse01
    """
    SELECT arraySort(groupArray(id)), (SELECT count() FROM cluster('rows_weighted', default.old_parts)) FROM route
    """
    Then we get query response
    """
    [0,2]\t3
    """

  Scenario: Explain a nondeterministic forecast and stop before loading a queued destination
    Given we have executed queries on clickhouse01
    """
    CREATE TABLE source_data (id UInt64) ENGINE=MergeTree ORDER BY id;
    CREATE TABLE destination (id UInt64) ENGINE=MergeTree ORDER BY id;
    CREATE TABLE random_route AS destination ENGINE=Distributed(rows_weighted, default, destination, rand());
    CREATE TABLE weighted_route AS destination ENGINE=Distributed(rows_weighted, default, destination, id);
    """
    And we have executed queries on clickhouse02
    """
    CREATE TABLE source_data (id UInt64) ENGINE=MergeTree ORDER BY id;
    INSERT INTO source_data VALUES (42);
    CREATE TABLE destination (id UInt64) ENGINE=MergeTree ORDER BY id;
    """
    When we execute command on clickhouse01
    """
    chadmin table reshard --mode rows --cluster rows_weighted --table default.source_data --target-distributed default.random_route -n
    """
    Then we get response contains
    """
    Forecast unavailable: key rand()
    """
    When we execute queries on clickhouse02
    """
    CREATE TABLE other_ingress AS destination ENGINE=Distributed(rows_weighted, default, destination, id);
    SYSTEM STOP DISTRIBUTED SENDS other_ingress;
    INSERT INTO other_ingress SETTINGS distributed_foreground_insert=0 VALUES (2);
    """
    And we try to execute command on clickhouse01
    """
    chadmin table reshard --mode rows --cluster rows_weighted --table default.source_data --target-distributed default.weighted_route
    """
    Then it fails with response contains
    """
    Pending inserts via default.other_ingress
    """
    When we execute query on clickhouse01
    """
    SELECT count() FROM weighted_route
    """
    Then we get query response
    """
    0
    """

  Scenario: Wait for target replication after the foreground insert has arrived
    Given we have executed queries on clickhouse01
    """
    CREATE TABLE lag_source (id UInt64) ENGINE=MergeTree ORDER BY id;
    CREATE TABLE lag_target (id UInt64) ENGINE=ReplicatedMergeTree('/reshard/lag_target', 'one') ORDER BY id;
    CREATE TABLE lag_route AS lag_target ENGINE=Distributed(cluster, default, lag_target, id);
    SYSTEM STOP FETCHES lag_target;
    """
    And we have executed queries on clickhouse02
    """
    CREATE TABLE lag_source (id UInt64) ENGINE=MergeTree ORDER BY id;
    INSERT INTO lag_source VALUES (42);
    CREATE TABLE lag_target (id UInt64) ENGINE=ReplicatedMergeTree('/reshard/lag_target', 'two') ORDER BY id;
    SYSTEM STOP FETCHES lag_target;
    """
    When we start executing command on clickhouse01 in background
    """
    chadmin --timeout 30s table reshard --mode rows --cluster rows_weighted --table default.lag_source --target-distributed default.lag_route
    """
    And we execute command on clickhouse01
    """
    for attempt in $(seq 1 80); do
        copies=$(clickhouse-client -q "SELECT count() FROM clusterAllReplicas('cluster', default.lag_target)")
        [ "$copies" = 1 ] && break
        sleep 0.2
    done
    test "$copies" = 1
    """
    Then background command is still running after 1 second
    When we execute queries on clickhouse02
    """
    SYSTEM START FETCHES lag_target;
    """
    And we execute queries on clickhouse01
    """
    SYSTEM START FETCHES lag_target;
    """
    Then background command completes successfully
    When we execute query on clickhouse01
    """
    SELECT arraySort(groupArray(id)) FROM clusterAllReplicas('cluster', default.lag_target)
    """
    Then we get query response
    """
    [42,42]
    """

  Scenario: Read limits must fail instead of certifying the same truncated prefix twice
    Given we have executed queries on clickhouse01
    """
    CREATE TABLE limited_source (id UInt64) ENGINE=MergeTree ORDER BY id;
    INSERT INTO limited_source SELECT number FROM numbers(300000);
    CREATE TABLE limited_target (id UInt64) ENGINE=MergeTree ORDER BY id;
    CREATE TABLE limited_route AS limited_target ENGINE=Distributed(rows_weighted, default, limited_target, id);
    """
    And we have executed queries on clickhouse02
    """
    CREATE TABLE limited_source (id UInt64) ENGINE=MergeTree ORDER BY id;
    CREATE TABLE limited_target (id UInt64) ENGINE=MergeTree ORDER BY id;
    """
    When we try to execute command on clickhouse01
    """
    chadmin --setting clickhouse.settings.max_rows_to_read 50000 --setting clickhouse.settings.read_overflow_mode break table reshard --mode rows --cluster rows_weighted --table default.limited_source --target-distributed default.limited_route --dry-run
    """
    Then it fails with response contains
    """
    TOO_MANY_ROWS
    """
    When we try to execute command on clickhouse01
    """
    chadmin --setting clickhouse.settings.max_rows_to_read 50000 --setting clickhouse.settings.read_overflow_mode break table reshard --mode rows --cluster rows_weighted --table default.limited_source --target-distributed default.limited_route
    """
    Then it fails with response contains
    """
    TOO_MANY_ROWS
    """
    When we execute query on clickhouse01
    """
    SELECT count(), (SELECT count() FROM limited_source) FROM limited_route
    """
    Then we get query response
    """
    0\t300000
    """

  Scenario: A row policy on a receiving replica prevents certifying an apparently empty table
    Given we have executed queries on clickhouse01
    """
    CREATE TABLE policy_source (id UInt64) ENGINE=MergeTree ORDER BY id;
    INSERT INTO policy_source VALUES (42);
    CREATE TABLE guarded (id UInt64) ENGINE=MergeTree ORDER BY id;
    CREATE TABLE policy_route AS guarded ENGINE=Distributed(rows_weighted, default, guarded, id);
    """
    And we have executed queries on clickhouse02
    """
    CREATE TABLE policy_source (id UInt64) ENGINE=MergeTree ORDER BY id;
    CREATE TABLE guarded (id UInt64) ENGINE=MergeTree ORDER BY id;
    INSERT INTO guarded VALUES (999);
    CREATE ROW POLICY hidden ON default.guarded USING id != 999 TO ALL;
    """
    When we execute query on clickhouse01
    """
    SELECT count() FROM policy_route
    """
    Then we get query response
    """
    0
    """
    When we try to execute command on clickhouse01
    """
    chadmin table reshard --mode rows --cluster rows_weighted --table default.policy_source --target-distributed default.policy_route
    """
    Then it fails with response contains
    """
    Cannot verify unfiltered rows of rows_weighted/default.guarded
    """
    When we execute query on clickhouse01
    """
    SELECT count() FROM policy_route
    """
    Then we get query response
    """
    0
    """

  Scenario: Resolve an empty replica log and refuse to read one replication group as two shards
    Given we have executed queries on clickhouse01
    """
    CREATE TABLE dup_history (id UInt64) ENGINE=ReplicatedMergeTree('/reshard/dup_history', 'one') ORDER BY id;
    CREATE TABLE dup_target (id UInt64) ENGINE=MergeTree ORDER BY id;
    CREATE TABLE dup_route AS dup_target ENGINE=Distributed(rows_receiver, default, dup_target, id);
    """
    And we have executed queries on clickhouse02
    """
    CREATE TABLE dup_history (id UInt64) ENGINE=ReplicatedMergeTree('/reshard/dup_history', 'two') ORDER BY id;
    """
    When we execute command on clickhouse01
    """
    chadmin table reshard --mode rows --cluster cluster --table default.dup_history --target-distributed default.dup_route -n
    """
    Then we get response contains
    """
    Forecast: shard 1 = 0 rows
    """
    When we execute queries on clickhouse01
    """
    INSERT INTO dup_history VALUES (7);
    """
    And we try to execute command on clickhouse01
    """
    chadmin table reshard --mode rows --cluster rows_weighted --table default.dup_history --target-distributed default.dup_route
    """
    Then it fails with response contains
    """
    Cannot prove disjoint shards
    """

  Scenario: An empty local target still has an old part waiting in its replication queue
    Given we have executed queries on clickhouse01
    """
    CREATE TABLE clean_source (id UInt64) ENGINE=MergeTree ORDER BY id;
    INSERT INTO clean_source VALUES (1);
    CREATE TABLE catching_up (id UInt64) ENGINE=ReplicatedMergeTree('/reshard/catching_up', 'one') ORDER BY id;
    SYSTEM STOP FETCHES catching_up;
    CREATE TABLE pending_route AS catching_up ENGINE=Distributed(rows_receiver, default, catching_up, id);
    """
    And we have executed queries on clickhouse02
    """
    CREATE TABLE catching_up (id UInt64) ENGINE=ReplicatedMergeTree('/reshard/catching_up', 'two') ORDER BY id;
    INSERT INTO catching_up VALUES (99);
    """
    When we execute queries on clickhouse01
    """
    SYSTEM SYNC REPLICA catching_up PULL;
    """
    And we try to execute command on clickhouse01
    """
    chadmin table reshard --mode rows --cluster rows_receiver --table default.clean_source --target-distributed default.pending_route
    """
    Then it fails with response contains
    """
    Cannot confirm an empty, caught-up replication queue
    """
    When we execute queries on clickhouse01
    """
    SYSTEM START FETCHES catching_up;
    SYSTEM SYNC REPLICA catching_up;
    """
    And we execute query on clickhouse01
    """
    SELECT groupArray(id) FROM catching_up
    """
    Then we get query response
    """
    [99]
    """

  Scenario: A client timeout leaves an unresolved marker while a foreground insert can still finish
    Given we have executed queries on clickhouse01
    """
    CREATE TABLE timeout_source (id UInt64) ENGINE=MergeTree ORDER BY id;
    INSERT INTO timeout_source VALUES (1);
    CREATE TABLE slow_target (id UInt64, CONSTRAINT slow CHECK sleep(6) = 0) ENGINE=MergeTree ORDER BY id;
    CREATE TABLE slow_route AS slow_target ENGINE=Distributed(rows_receiver, default, slow_target, id);
    """
    When we try to execute command on clickhouse01
    """
    chadmin --timeout 1s --setting clickhouse.settings.function_sleep_max_microseconds_per_block 10000000 table reshard --mode rows --cluster rows_receiver --table default.timeout_source --target-distributed default.slow_route
    """
    Then it fails with response contains
    """
    Delivery incomplete or unconfirmed
    """
    When we execute query on clickhouse01
    """
    SELECT count() FROM slow_target
    """
    Then we get query response
    """
    0
    """
    When we try to execute command on clickhouse01
    """
    chadmin table reshard --mode rows --cluster rows_receiver --table default.timeout_source --target-distributed default.slow_route
    """
    Then it fails with response contains
    """
    An earlier delivery is unconfirmed
    """
    When we execute command on clickhouse01
    """
    for attempt in $(seq 1 80); do
        rows=$(clickhouse-client -q "SELECT count() FROM slow_target")
        [ "$rows" = 1 ] && break
        sleep 0.2
    done
    test "$rows" = 1
    """

  Scenario: Replicas of one source shard must describe the same physical history
    Given we have executed queries on clickhouse01
    """
    CREATE TABLE inconsistent (id UInt64) ENGINE=ReplicatedMergeTree('/reshard/independent_one', 'one') ORDER BY id;
    INSERT INTO inconsistent VALUES (1);
    CREATE TABLE independent_target (id UInt64) ENGINE=MergeTree ORDER BY id;
    CREATE TABLE independent_route AS independent_target ENGINE=Distributed(rows_receiver, default, independent_target, id);
    """
    And we have executed queries on clickhouse02
    """
    CREATE TABLE inconsistent (id UInt64) ENGINE=ReplicatedMergeTree('/reshard/independent_two', 'two') ORDER BY id;
    INSERT INTO inconsistent VALUES (2);
    """
    When we try to execute command on clickhouse01
    """
    chadmin table reshard --mode rows --cluster cluster --table default.inconsistent --target-distributed default.independent_route
    """
    Then it fails with response contains
    """
    Cannot identify one replicated source table within shard 1
    """
    When we execute query on clickhouse01
    """
    SELECT count() FROM independent_target
    """
    Then we get query response
    """
    0
    """

  Scenario: Refuse stored generated columns before their values can be recomputed
    Given we have executed queries on clickhouse01
    """
    CREATE TABLE generated_source (id UInt64, ts DateTime64(6) MATERIALIZED now64(6)) ENGINE=MergeTree ORDER BY id;
    INSERT INTO generated_source (id) VALUES (42);
    CREATE TABLE generated_target AS generated_source ENGINE=MergeTree ORDER BY id;
    CREATE TABLE generated_route AS generated_target ENGINE=Distributed(rows_receiver, default, generated_target, id);
    """
    When we try to execute command on clickhouse01
    """
    chadmin table reshard --mode rows --cluster rows_receiver --table default.generated_source --target-distributed default.generated_route
    """
    Then it fails with response contains
    """
    Cannot preserve MATERIALIZED column
    """
    When we execute query on clickhouse01
    """
    SELECT count() FROM generated_target
    """
    Then we get query response
    """
    0
    """

  Scenario: Internal replication needs a real replicated target shared by the receivers
    Given we have executed queries on clickhouse01
    """
    CREATE TABLE ordinary_source (id UInt64) ENGINE=MergeTree ORDER BY id;
    INSERT INTO ordinary_source VALUES (42);
    CREATE TABLE ordinary_target (id UInt64) ENGINE=MergeTree ORDER BY id;
    CREATE TABLE ordinary_route AS ordinary_target ENGINE=Distributed(cluster, default, ordinary_target, id);
    """
    And we have executed queries on clickhouse02
    """
    CREATE TABLE ordinary_target (id UInt64) ENGINE=MergeTree ORDER BY id;
    """
    When we try to execute command on clickhouse01
    """
    chadmin table reshard --mode rows --cluster rows_receiver --table default.ordinary_source --target-distributed default.ordinary_route --dry-run
    """
    Then it fails with response contains
    """
    Cannot identify one replicated target table within shard 1
    """
    When we try to execute command on clickhouse01
    """
    chadmin table reshard --mode rows --cluster rows_receiver --table default.ordinary_source --target-distributed default.ordinary_route
    """
    Then it fails with response contains
    """
    Cannot identify one replicated target table within shard 1
    """
    When we execute query on clickhouse01
    """
    SELECT count() FROM clusterAllReplicas('cluster', default.ordinary_target)
    """
    Then we get query response
    """
    0
    """

  Scenario: Reject an incomplete source shard before selecting the responding replica with the table
    Given we have executed queries on clickhouse01
    """
    CREATE TABLE incomplete (id UInt64) ENGINE=ReplicatedMergeTree('/reshard/incomplete', 'one') ORDER BY id;
    INSERT INTO incomplete VALUES (1);
    CREATE TABLE incomplete_target (id UInt64) ENGINE=MergeTree ORDER BY id;
    CREATE TABLE incomplete_route AS incomplete_target ENGINE=Distributed(rows_receiver, default, incomplete_target, id);
    """
    When we try to execute command on clickhouse01
    """
    chadmin table reshard --mode rows --cluster cluster --table default.incomplete --target-distributed default.incomplete_route
    """
    Then it fails with response contains
    """
    Missing local table default.incomplete on responding endpoint 2
    """
    When we execute query on clickhouse01
    """
    SELECT count() FROM incomplete_target
    """
    Then we get query response
    """
    0
    """

  Scenario Outline: Reject a target that can transform copied rows during a merge
    Given we have executed queries on clickhouse01
    """
    CREATE TABLE src_<case> (id UInt64, ts DateTime, msg String) ENGINE=MergeTree ORDER BY id;
    INSERT INTO src_<case> VALUES (1, now(), 'old'), (1, now(), 'new');
    CREATE TABLE dst_<case> (id UInt64, ts DateTime, msg String <column_ttl>) ENGINE=<engine> ORDER BY id <table_ttl>;
    CREATE TABLE route_<case> AS src_<case> ENGINE=Distributed(rows_receiver, default, dst_<case>, id);
    """
    When we try to execute command on clickhouse01
    """
    chadmin table reshard --mode rows --cluster rows_receiver --table default.src_<case> --target-distributed default.route_<case>
    """
    Then it fails with response contains
    """
    Expected a MergeTree or ReplicatedMergeTree target without TTL
    """
    When we execute query on clickhouse01
    """
    SELECT count() FROM dst_<case>
    """
    Then we get query response
    """
    0
    """

    Examples:
      | case        | engine             | column_ttl              | table_ttl              |
      | replacing   | ReplacingMergeTree |                         |                        |
      | col_expiry  | MergeTree          | TTL ts + INTERVAL 1 DAY |                        |
      | row_expiry  | MergeTree          |                         | TTL ts + INTERVAL 1 DAY |
