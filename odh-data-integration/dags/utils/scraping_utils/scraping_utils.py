import logging
import re
import time
from typing import List, Optional, Union
from urllib.parse import urljoin
import requests
from bs4 import BeautifulSoup

try:
    from playwright.sync_api import sync_playwright
    PLAYWRIGHT_AVAILABLE = True
except ImportError:
    PLAYWRIGHT_AVAILABLE = False

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("ScrapingUtils")

def get_target_links(
    url: str,
    css_selector: str,
    attribute: str = "href",
    use_browser: bool = False,
    wait_selector: Optional[str] = None,
    regex_filter: Optional[str] = None,
    timeout: int = 30000
) -> List[str]:
    
    html_content = ""

    if use_browser:
        if not PLAYWRIGHT_AVAILABLE:
            logger.error("Playwright não está instalado ou importável.")
            return []
            
        logger.info(f"[BROWSER] Iniciando navegação em: {url}")
        try:
            with sync_playwright() as p:
                browser = p.chromium.launch(headless=True, args=["--no-sandbox"])
                page = browser.new_page()
                
                page.goto(url, timeout=timeout, wait_until="domcontentloaded")
                
                if wait_selector:
                    try:
                        page.wait_for_selector(wait_selector, timeout=timeout)
                    except Exception:
                        logger.warning(f"Timeout esperando seletor '{wait_selector}', prosseguindo com HTML atual.")

                html_content = page.content()
                browser.close()
        except Exception as e:
            logger.error(f"[BROWSER] Erro ao carregar página: {e}")
            return []

    else:
        logger.info(f"[REQUESTS] Acessando: {url}")
        try:
            headers = {
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36"
            }

            response = requests.get(url, headers=headers, timeout=60, verify=False)
            response.raise_for_status()
            html_content = response.text
        except Exception as e:
            logger.error(f"[REQUESTS] Erro na requisição: {e}")
            return []

    if not html_content:
        return []

    try:
        soup = BeautifulSoup(html_content, "html.parser")
        elements = soup.select(css_selector)
        
        extracted_links = []
        
        for el in elements:
            raw_value = el.get(attribute)
            
            if not raw_value:
                continue

            absolute_url = urljoin(url, raw_value)
            
            if regex_filter:
                if not re.search(regex_filter, absolute_url, re.IGNORECASE):
                    continue
            
            extracted_links.append(absolute_url)

        result = list(dict.fromkeys(extracted_links))
        
        logger.info(f"Sucesso: {len(result)} links extraídos de {len(elements)} elementos encontrados.")
        return result

    except Exception as e:
        logger.error(f"Erro no parsing do HTML: {e}")
        return []
    



