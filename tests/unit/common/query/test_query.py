from ch_tools.common.clickhouse.client.query import Query


def test_query_renders_only_the_requested_view() -> None:
    views = []

    def render(masked: bool) -> str:
        views.append(masked)
        return "masked" if masked else "actual"

    query = Query(render) + " FORMAT TSV"
    assert views == []
    assert str(query) == "masked FORMAT TSV"
    assert "actual" not in repr(query)
    assert all(views)
    assert query.render(masked=False) == "actual FORMAT TSV"
    assert views[-1] is False
