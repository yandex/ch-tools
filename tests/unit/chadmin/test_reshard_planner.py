from ch_tools.chadmin.internal.reshard_planner import Size, partition_plan


def test_balance_can_cross_the_mean_without_using_an_occupied_partition() -> None:
    inventory = {
        1: {"closed": Size(50, 60), "shared": Size(50, 55)},
        2: {"shared": Size(20, 25)},
    }
    occupied: dict[int, set[str]] = {1: set(), 2: set()}
    args = (inventory, {1: 0, 2: 60}, occupied, None, None, None, None)
    plan = partition_plan(*args)
    assert plan["after"] == {1: 50, 2: 70}
    assert [m["partition_id"] for m in plan["moves"]] == ["closed"]
    assert partition_plan(*args) == plan


def test_drain_accounts_for_remaining_capacity_and_detached_parts() -> None:
    inventory = {1: {"a": Size(20, 21), "b": Size(10, 11)}, 2: {}, 3: {}}

    def drain(space: int) -> dict:
        return partition_plan(
            inventory,
            {1: 100, 2: 26, 3: space},
            {1: set(), 2: set(), 3: {"a"}},
            None,
            None,
            None,
            1,
        )

    assert drain(11)["after"] == {1: 0, 2: 20, 3: 10}
    blocked = drain(10)
    assert blocked["status"] == "blocked" and blocked["remaining"] == ["b"]
