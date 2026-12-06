from pathlib import Path
from playwright.sync_api import sync_playwright
from playwright.sync_api import TimeoutError as PlaywrightTimeoutError

# Configuration
URL = "https://www.pordata.pt/db/municipios/ambiente+de+consulta/tabela/5844763"

ROOT_DIR = Path(__file__).resolve().parent.parent.parent
OUTPUT_PATH = ROOT_DIR / "data" / "pordata" / "pordata_download.xlsx"

with sync_playwright() as p:

    # Start browser
    browser = p.chromium.launch(headless=True)

    # Open page
    page = browser.new_page(accept_downloads=True)
    page.goto(URL, wait_until="domcontentloaded")

    # Handle cookie consent
    try:
        page.get_by_role(
            "button",
            name="Permitir todos",
            exact=False
        ).click(timeout=15000)

        print("Cookies accepted.")

    except PlaywrightTimeoutError:
        print("Cookie consent button not found.")

    # Find export hyperlink
    export_link = page.locator(
        "a[href*='wt2$wtWorkspaceMode$wt3$wt143']"
    )

    # Click and wait for download
    with page.expect_download(timeout=120000) as download_info:
        export_link.click()

    download = download_info.value

    # Save file
    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    download.save_as(str(OUTPUT_PATH))

    print(f"Download completed: {OUTPUT_PATH}")

    # Close browser
    browser.close()