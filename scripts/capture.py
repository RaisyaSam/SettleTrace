from playwright.sync_api import sync_playwright

with sync_playwright() as pw:
    b = pw.chromium.launch(channel="chrome")
    page = b.new_page(viewport=dict(width=1440, height=970))
    page.goto("http://localhost:8501")
    page.get_by_text("Payment volume by channel").wait_for(timeout=10000)
    page.wait_for_timeout(1000)
    page.screenshot(path="screenshots/overview.png")
    page.get_by_text("Exception Investigation", exact=True).first.click()
    page.get_by_text("Flagged payment").wait_for(timeout=5000)
    page.wait_for_timeout(1000)
    page.screenshot(path="screenshots/investigation.png")
    b.close()
