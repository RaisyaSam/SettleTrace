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
