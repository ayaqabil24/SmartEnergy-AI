"""AppTest checks against the live FastAPI service, without fixture data."""

import argparse
import csv
import io
import json

from streamlit.testing.v1 import AppTest

from api_client import ApiClient
from main import PAGES, csv_bytes, number, pct


def rendered(app):
    return "\n".join(el.value for el in app.markdown)


def assert_ready(app):
    assert not app.exception, [el.value for el in app.exception]
    assert not app.error, [el.value for el in app.error]


def select(app, page):
    app.sidebar.radio[0].set_value(page).run()
    assert_ready(app)
    assert f"<h1>{page}</h1>" in rendered(app)
    return app


def run():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--unavailable", action="store_true")
    args = parser.parse_args()
    app = AppTest.from_file("main.py", default_timeout=55).run()
    if args.unavailable:
        assert not app.exception and app.error
        assert "backend" in app.error[0].value.lower()
        assert not app.get("plotly_chart") and 'class="kpi-value"' not in rendered(app)
        return {"test": "backend_unavailable", "message": app.error[0].value}

    client = ApiClient()
    assert client.ready()["status"] == "ready"
    overview = client.get("overview", live=True)
    assert_ready(app)
    for value in (str(overview["observations"]), str(overview["dam_count"]), pct(overview["acceptance_pct"]),
                  number(overview["silhouette"], 4), str(len(overview["provenance"]["periods"]))):
        assert f'class="kpi-value">{value}<' in rendered(app), value

    expected_plots = [0, 2, 2, 2, 1, 1, 0]
    plots = {}
    for page, expected in zip(PAGES, expected_plots, strict=True):
        select(app, page)
        plots[page] = len(app.get("plotly_chart"))
        assert plots[page] == expected, (page, plots[page])

    source = client.get("energy/consumption", live=True)["observations"]
    date = source[-1]["period"]
    select(app, PAGES[1]).multiselect[0].set_value([date]).run()
    assert_ready(app)
    selection = app.dataframe[0].value.to_dict("records")
    assert len(selection) == 1 and selection[0]["Période"] == date
    exported = list(csv.DictReader(io.StringIO(csv_bytes(selection).decode("utf-8-sig")), delimiter=";"))
    assert exported[0]["Période"] == date
    assert float(exported[0]["Consommation (millions de kWh)"]) == source[-1]["consumption_million_kwh"]
    assert len(app.get("download_button")) == 1
    select(app, PAGES[2]).multiselect[0].set_value(["r47"]).run()
    app.multiselect[1].set_value([date]).run()
    assert_ready(app)
    water = app.dataframe[0].value.to_dict("records")
    expected = client.get("dams/history", live=True, dam_id="r47", period=date)[0]
    assert len(water) == 1 and water[0]["Taux (%)"] == expected["fill_pct"]

    select(app, PAGES[3]).slider[0].set_value(100.0)
    next(b for b in app.button if b.label == "Analyser").click().run()
    assert_ready(app)
    prediction = client.classify(100.0)
    assert app.session_state["simulation_result"] == prediction
    assert prediction["cluster_name"] in rendered(app)
    assert any("hors de la plage historique" in warning.value for warning in app.warning)
    return {"test": "apptest", "pages": list(PAGES), "plotly_charts": plots, "overview_rows": overview["observations"],
            "quality_pct": overview["acceptance_pct"], "filtered_csv": exported, "water_filter": water,
            "classification": prediction}


if __name__ == "__main__":
    print(json.dumps(run(), ensure_ascii=True, allow_nan=False))
