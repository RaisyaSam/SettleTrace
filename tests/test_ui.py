from streamlit.testing.v1 import AppTest
import pipeline as p


def test_pages(monkeypatch, tmp_path):
    monkeypatch.setattr(p, "ROOT", tmp_path)
    monkeypatch.setenv("STORE", "file")
    p.main("demo")
    app = AppTest.from_file("dashboard/app.py", default_timeout=30).run()
    for page in app.radio[0].options:
        app.radio[0].set_value(page).run()
        assert not app.exception


def test_split_refund_investigation(monkeypatch, tmp_path):
    monkeypatch.setattr(p, "ROOT", tmp_path)
    monkeypatch.setenv("STORE", "file")
    p.prepare(p.DAY, 500)
    p.main("pipeline")
    app = AppTest.from_file("dashboard/app.py", default_timeout=30).run()
    app.radio[0].set_value("Exception Investigation").run()
    app.text_input[0].set_value(f"{p.DAY}-0000202").run()
    assert not app.exception
    assert {metric.label: metric.value for metric in app.metric} == {
        "Approved": "RM232.46",
        "Returned": "RM232.46",
        "Difference": "RM0.00",
        "References": "2",
    }
