import json

from eval.directory import Person, load


def test_people_get_their_org_and_the_teams_that_list_them(tmp_path):
    (tmp_path / "metadata").mkdir()
    (tmp_path / "products").mkdir()
    employees = {"e1": {"org": "slack"}, "e2": {"org": "slack"}, "e3": {"org": "tableau"}}
    (tmp_path / "metadata" / "employee.json").write_text(json.dumps(employees))
    teams = {"ActionGenie": ["e1", "e2", "ghost"], "SearchFlow": ["e1"], "VizForce": ["e3"]}
    for product, team in teams.items():
        (tmp_path / "products" / f"{product}.json").write_text(json.dumps({"team": team}))

    people = load(tmp_path)
    assert people == {
        "e1": Person("e1", "slack", ("ActionGenie", "SearchFlow")),
        "e2": Person("e2", "slack", ("ActionGenie",)),
        "e3": Person("e3", "tableau", ("VizForce",)),
    }
