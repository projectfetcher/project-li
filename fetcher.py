import requests
from bs4 import BeautifulSoup
import logging
import time
import re
from urllib.parse import urljoin, urlparse, parse_qs, unquote
import base64
import json
import hashlib
import random
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
import os
import sys
import traceback
import urllib.parse
import subprocess
from pathlib import Path

# ================================
#  SETUP: Directories & Logging
# ================================
os.makedirs("uploads", exist_ok=True)

logging.basicConfig(
    level=logging.DEBUG,
    format='%(asctime)s - %(levelname)s - %(funcName)s:%(lineno)d - %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(os.path.join("uploads", 'fetcher.log'))
    ]
)
logger = logging.getLogger(__name__)

# ================================
#  ENVIRONMENT VARIABLES
# ================================
WP_SITE_URL = os.getenv('WP_SITE_URL')
WP_USERNAME = os.getenv('WP_USERNAME')
WP_APP_PASSWORD = os.getenv('WP_APP_PASSWORD')
COUNTRY = os.getenv('COUNTRY', 'Worldwide')
KEYWORD = os.getenv('KEYWORD', '')
LICENSE_KEY = os.getenv('LICENSE_KEY', '')
LINKEDIN_COOKIES = os.getenv('LINKEDIN_COOKIES', '')

# Encode for LinkedIn
COUNTRY_ENCODED = urllib.parse.quote(COUNTRY)
KEYWORD_ENCODED = urllib.parse.quote(KEYWORD) if KEYWORD else ''

logger.debug(f"Loaded: COUNTRY={COUNTRY}, KEYWORD={KEYWORD}, LICENSE_KEY={'***' if LICENSE_KEY else 'None'}")

# ================================
#  CONSTANTS
# ================================
WP_SAVE_COMPANY_URL = f"{WP_SITE_URL}/wp-json/fetcher/v1/save-company" if WP_SITE_URL else None
WP_SAVE_JOB_URL = f"{WP_SITE_URL}/wp-json/fetcher/v1/save-job" if WP_SITE_URL else None

PROCESSED_IDS_FILE = os.path.join("uploads", "processed_job_ids.json")
LAST_PAGE_FILE = os.path.join("uploads", "last_processed_page.txt")
JOBS_JSON_FILE = os.path.join("uploads", "scraped_jobs.json")

VALID_LICENSE_KEY = "A1B2C-3D4E5-F6G7H-8I9J0-K1L2M-3N4O5"
UNLICENSED_MESSAGE = 'Get license: https://mimusjobs.com/job-fetcher'

headers = {
    'user-agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36'
}

JOB_TYPE_MAPPING = {
    "Full-time": "full-time", "Part-time": "part-time", "Contract": "contract",
    "Temporary": "temporary", "Freelance": "freelance", "Internship": "internship",
    "Volunteer": "volunteer"
}
FRENCH_TO_ENGLISH_JOB_TYPE = {
    "Temps plein": "Full-time", "Temps partiel": "Part-time", "Contrat": "Contract",
    "Temporaire": "Temporary", "Indépendant": "Freelance", "Stage": "Internship",
    "Bénévolat": "Volunteer"
}

# ================================
#  LICENSE & VALIDATION
# ================================

def application_markup(value):
    from html import escape

    value = str(value or "").strip()
    if re.fullmatch(r"[\w.+%\-]+@[\w.\-]+\.[A-Za-z]{2,}", value):
        target, label = f"mailto:{value}", "Email your application"
    elif re.fullmatch(r"https?://[^\s/]+(?:/[^\s]*)?", value):
        target, label = value, "Open the application page"
    else:
        return ""
    return f'<p><strong>How to apply</strong><br><a href="{escape(target, quote=True)}">{label}</a></p>'


def validate_license_key(key):
    return key.strip() == VALID_LICENSE_KEY

def get_license_status():
    licensed = validate_license_key(LICENSE_KEY)
    if licensed:
        logger.info("License VALID – Full access enabled")
        print("License: VALID")
    else:
        logger.warning("License INVALID – Basic mode")
        print("License: INVALID – Get key: https://mimusjobs.com/job-fetcher")
    return licensed

def validate_environment():
    missing = []
    for var in ["WP_SITE_URL", "WP_USERNAME", "WP_APP_PASSWORD", "COUNTRY"]:
        if not os.getenv(var):
            missing.append(var)
    if missing:
        raise ValueError(f"Missing: {', '.join(missing)}")
    return True

# ================================
#  UTILITIES
# ================================
def sanitize_text(text, is_url=False):
    if not text: return ''
    if is_url:
        text = text.strip()
        if not text.startswith(('http://', 'https://')):
            text = 'https://' + text
        return text
    text = re.sub(r'<[^>]+>', '', text)
    text = ' '.join(text.split())
    return text

def generate_id(text):
    return hashlib.md5(text.encode()).hexdigest()[:16] if text else ''

def split_paragraphs(text, max_length=200):
    if not text: return ''
    paragraphs = text.split('\n\n')
    result = []
    for p in paragraphs:
        p = p.strip()
        while len(p) > max_length:
            split = p.rfind(' ', 0, max_length)
            if split == -1: split = max_length
            result.append(p[:split].strip())
            p = p[split:].strip()
        if p: result.append(p)
    return '\n\n'.join(result)

def create_wp_auth_headers():
    auth = base64.b64encode(f"{WP_USERNAME}:{WP_APP_PASSWORD}".encode()).decode()
    return {"Authorization": f"Basic {auth}", "Content-Type": "application/json"}

# ================================
#  JSON OUTPUT & GITHUB PUSH
# ================================
def init_json_file():
    if not os.path.exists(JOBS_JSON_FILE):
        with open(JOBS_JSON_FILE, "w", encoding="utf-8") as f:
            json.dump([], f)
        logger.info(f"Created {JOBS_JSON_FILE}")

def append_job_to_json(job_dict):
    try:
        with open(JOBS_JSON_FILE, "r+", encoding="utf-8") as f:
            data = json.load(f)
            data.append(job_dict)
            f.seek(0)
            json.dump(data, f, indent=2, ensure_ascii=False)
            f.truncate()
        logger.debug("Appended job to JSON")
    except Exception as e:
        logger.error(f"JSON append failed: {e}")

def commit_and_push_results():
    json_path = Path(JOBS_JSON_FILE)
    if not json_path.exists():
        logger.warning("No JSON to push")
        return

    try:
        subprocess.run(["git", "config", "user.name", "github-actions"], check=True)
        subprocess.run(["git", "config", "user.email", "actions@github.com"], check=True)
        subprocess.run(["git", "add", str(json_path)], check=True)

        commit_msg = f"chore: update scraped_jobs.json ({time.strftime('%Y-%m-%d %H:%M:%S')})"
        subprocess.run(["git", "commit", "-m", commit_msg], check=True)

        token = os.getenv("GITHUB_TOKEN")
        repo = os.getenv("GITHUB_REPOSITORY")
        branch = os.getenv("GITHUB_REF", "refs/heads/main").split("/")[-1]
        push_url = f"https://{os.getenv('GITHUB_ACTOR')}:{token}@github.com/{repo}.git"
        subprocess.run(["git", "remote", "set-url", "origin", push_url], check=True)
        subprocess.run(["git", "push", "origin", f"HEAD:{branch}"], check=True)

        logger.info("Pushed scraped_jobs.json to GitHub")
        print("Pushed results to repository")
    except Exception as e:
        logger.error(f"GitHub push failed: {e}")
        print(f"Push failed: {e}")

# ================================
#  WORDPRESS SAVE
# ================================
def save_company_to_wordpress(data, wp_headers, licensed):
    if not WP_SAVE_COMPANY_URL: return None, "No endpoint"
    company_name = data.get("company_name", "")
    if not company_name: return None, "No name"

    payload = {
        "company_id": generate_id(company_name),
        "company_name": sanitize_text(company_name),
        "company_details": data.get("company_details", UNLICENSED_MESSAGE if not licensed else ""),
        "company_logo": sanitize_text(data.get("company_logo", ""), is_url=True),
        "company_website": sanitize_text(data.get("company_website_url", ""), is_url=True),
        "company_industry": sanitize_text(data.get("company_industry", "")),
        "company_founded": sanitize_text(data.get("company_founded", "")),
        "company_type": sanitize_text(data.get("company_type", "")),
        "company_address": sanitize_text(data.get("company_address", "")),
        "company_tagline": "",
        "company_twitter": "",
        "company_video": ""
    }
    try:
        r = requests.post(WP_SAVE_COMPANY_URL, json=payload, headers=wp_headers, timeout=15)
        r.raise_for_status()
        res = r.json()
        return res.get("id"), res.get("message", "Saved")
    except Exception as e:
        return None, str(e)

def save_article_to_wordpress(data, company_id, wp_headers, licensed):
    if not WP_SAVE_JOB_URL: return None, "No endpoint"
    title = data.get("job_title", "")
    if not title: return None, "No title"

    app = data.get("resolved_application_url") or data.get("application_url", "")
    payload = {
        "job_id": generate_id(f"{title}_{data.get('company_name', '')}"),
        "job_title": sanitize_text(title),
        "job_description": data.get("job_description", UNLICENSED_MESSAGE if not licensed else "") + application_markup(app),
        "job_type": sanitize_text(data.get("job_type", "")),
        "location": sanitize_text(data.get("location", COUNTRY)),
        "job_url": sanitize_text(data.get("job_url", ""), is_url=True),
        "environment": sanitize_text(data.get("environment", "")),
        "job_salary": "",
        "application": sanitize_text(app, is_url=True),
        "company_id": company_id,
        "company_name": sanitize_text(data.get("company_name", "")),
        "company_website_url": sanitize_text(data.get("company_website_url", ""), is_url=True),
        "company_logo": sanitize_text(data.get("company_logo", ""), is_url=True),
        "company_details": data.get("company_details", UNLICENSED_MESSAGE if not licensed else ""),
        "company_address": data.get("company_address", UNLICENSED_MESSAGE if not licensed else ""),
        "company_industry": sanitize_text(data.get("company_industry", "")),
        "company_founded": sanitize_text(data.get("company_founded", "")),
        "company_twitter": "",
        "company_video": ""
    }
    try:
        r = requests.post(WP_SAVE_JOB_URL, json=payload, headers=wp_headers, timeout=15)
        r.raise_for_status()
        res = r.json()
        return res.get("id"), res.get("message", "Saved")
    except Exception as e:
        return None, str(e)

# ================================
#  SCRAPING
# ================================
def build_search_url(page=0):
    base = "https://www.linkedin.com/jobs/search"
    params = {'location': COUNTRY_ENCODED, 'start': str(page * 25)}
    if KEYWORD:
        params['keywords'] = KEYWORD_ENCODED
    qs = '&'.join(f"{k}={v}" for k, v in params.items())
    return f"{base}?{qs}"

def load_cookies(session):
    if not LINKEDIN_COOKIES:
        return
    try:
        cookies = json.loads(LINKEDIN_COOKIES)
        for c in cookies:
            session.cookies.set(c['name'], c['value'], domain=c.get('domain', '.linkedin.com'))
        logger.info("Loaded LinkedIn cookies")
    except Exception as e:
        logger.error(f"Failed to load cookies: {e}")

def scrape_job_details(job_url, licensed, session):
    try:
        response = session.get(job_url, headers=headers, timeout=15)
        response.raise_for_status()
        soup = BeautifulSoup(response.text, 'html.parser')

        job_title = soup.select_one("h1.top-card-layout__title")
        job_title = job_title.get_text().strip() if job_title else ""

        company_logo_elem = soup.select_one("img.artdeco-entity-image.artdeco-entity-image--square-5")
        company_logo = company_logo_elem['src'] if company_logo_elem and company_logo_elem.get('src') else ""
        if company_logo and 'media.licdn.com' in company_logo:
            company_logo = re.sub(r'\?.*$', '', company_logo)
            if not company_logo.lower().endswith(('.jpg', '.jpeg', '.png')):
                company_logo += ".jpg"

        company_name_elem = soup.select_one(".topcard__org-name-link")
        company_name = company_name_elem.get_text().strip() if company_name_elem else ""
        company_url = company_name_elem['href'].split('?')[0] if company_name_elem and company_name_elem.get('href') else ""

        location = soup.select_one(".topcard__flavor.topcard__flavor--bullet")
        location = location.get_text().strip() if location else "Unknown"

        environment = ""
        for e in soup.select(".topcard__flavor--metadata"):
            t = e.get_text().lower()
            if any(x in t for x in ['remote', 'hybrid', 'on-site']):
                environment = e.get_text().strip()
                break

        job_type_elem = soup.select_one(".description__job-criteria-list > li:nth-child(2) > span")
        job_type = job_type_elem.get_text().strip() if job_type_elem else ""
        job_type = FRENCH_TO_ENGLISH_JOB_TYPE.get(job_type, job_type)

        description_container = soup.select_one(".show-more-less-html__markup")
        job_description = ""
        if description_container:
            raw = description_container.get_text(separator='\n').strip()
            paragraphs = [p.strip() for p in raw.split('\n\n') if p.strip()]
            unwanted = ["Never Miss a Job Update Again", "Don't Keep! Kindly Share:"]
            filtered = [p for p in paragraphs if not any(phrase.lower() in p.lower() for phrase in unwanted)]
            seen = set()
            unique = []
            for p in filtered:
                norm = re.sub(r'[^\w\s]', '', p.lower())
                if norm not in seen:
                    seen.add(norm)
                    unique.append(sanitize_text(p))
            job_description = split_paragraphs('\n\n'.join(unique))
        job_description = job_description if licensed else UNLICENSED_MESSAGE

        application_url = soup.select_one("#teriary-cta-container a")
        application_url = application_url['href'] if application_url and application_url.get('href') else ""

        resolved_application_url = application_url
        if application_url and licensed:
            try:
                time.sleep(3)
                r = session.get(application_url, headers=headers, timeout=15, allow_redirects=True)
                resolved_application_url = r.url
            except:
                pass

        # Company details (licensed only)
        company_details = UNLICENSED_MESSAGE
        company_website_url = UNLICENSED_MESSAGE
        company_industry = UNLICENSED_MESSAGE
        company_address = UNLICENSED_MESSAGE
        company_founded = UNLICENSED_MESSAGE
        company_type = UNLICENSED_MESSAGE

        if licensed and company_url:
            try:
                r = session.get(company_url, headers=headers, timeout=15)
                r.raise_for_status()
                cs = BeautifulSoup(r.text, 'html.parser')
                company_details = cs.select_one("p[data-test-id='about-us__description']")
                company_details = company_details.get_text().strip() if company_details else ""

                web_div = cs.select_one("div[data-test-id='about-us__website']")
                web_a = web_div.select_one("dd a") if web_div else None
                company_website_url = web_a['href'] if web_a else ""

                if 'linkedin.com/redir' in company_website_url:
                    q = parse_qs(urlparse(company_website_url).query)
                    company_website_url = unquote(q.get('url', [''])[0])

                def get_detail(label):
                    d = cs.select_one(f"div[data-test-id='about-us__{label.lower()}']")
                    if d:
                        dd = d.select_one("dd")
                        return dd.get_text().strip() if dd else ""
                    return ""

                company_industry = get_detail("industry")
                company_founded = get_detail("foundedOn")
                company_type = get_detail("organizationType")
                company_address = get_detail("headquarters")
            except:
                pass

        return {
            "job_title": job_title,
            "company_logo": company_logo,
            "company_name": company_name,
            "company_url": company_url,
            "location": location,
            "environment": environment,
            "job_type": job_type,
            "level": "",
            "job_functions": "",
            "industries": company_industry,
            "job_description": job_description,
            "job_url": job_url,
            "company_details": company_details,
            "company_website_url": company_website_url,
            "company_industry": company_industry,
            "company_size": "",
            "company_headquarters": company_address,
            "company_type": company_type,
            "company_founded": company_founded,
            "company_specialties": "",
            "company_address": company_address,
            "application_url": application_url,
            "description_application_info": "",
            "resolved_application_info": "",
            "final_application_email": "",
            "final_application_url": resolved_application_url,
            "resolved_application_url": resolved_application_url,
            "job_salary": ""
        }
    except Exception as e:
        logger.error(f"Scrape failed: {e}")
        return None

# ================================
#  CRAWL
# ================================
def crawl(wp_headers, processed_ids, licensed):
    session = requests.Session()
    load_cookies(session)
    retries = Retry(total=3, backoff_factor=1, status_forcelist=[429, 500, 502, 503, 504])
    session.mount('https://', HTTPAdapter(max_retries=retries))

    start_page = 0
    try:
        with open(LAST_PAGE_FILE, "r") as f:
            start_page = int(f.read().strip())
    except:
        pass

    success = failure = total = 0

    for page in range(start_page, start_page + 50):  # Limit for testing
        url = build_search_url(page)
        logger.info(f"Page {page}: {url}")
        time.sleep(random.uniform(4, 8))

        try:
            resp = session.get(url, headers=headers, timeout=20)
            if "login" in resp.url.lower():
                logger.error("Login wall – stopping")
                break
            resp.raise_for_status()
            soup = BeautifulSoup(resp.text, 'html.parser')
            links = soup.select("ul.jobs-search__results-list li a")
            job_urls = [a['href'].split('?')[0] for a in links if a.get('href') and 'jobs/view' in a['href']]

            if not job_urls:
                logger.info("No more jobs")
                break

            for job_url in job_urls:
                data = scrape_job_details(job_url, licensed, session)
                if not data or not data.get("job_title") or not data.get("company_name"):
                    failure += 1
                    continue

                job_id = generate_id(f"{data['job_title']}_{data['company_name']}")
                if job_id in processed_ids:
                    continue

                data["application"] = data.get("resolved_application_url") or data.get("application_url") or job_url
                data["application_url"] = data["application"]
                data.setdefault("job_url", job_url)
                with open("jobs.csv", "a", newline="", encoding="utf-8") as output:
                    import csv
                    csv.writer(output).writerow(data.get(key, "") for key in ['job_title', 'job_type', 'job_qualifications', 'job_experience', 'location', 'job_functions', 'date_posted', 'deadline', 'job_description', 'application', 'company_url', 'company_name', 'company_logo', 'company_industry', 'company_founded', 'company_type', 'company_website_url', 'company_address', 'company_details', 'job_url', 'estimated_deadline', 'job_salary'])

                total += 1
                company_id, _ = save_company_to_wordpress(data, wp_headers, licensed)
                if not company_id:
                    failure += 1
                    continue

                job_post_id, _ = save_article_to_wordpress(data, company_id, wp_headers, licensed)
                if job_post_id:
                    processed_ids.add(job_id)
                    success += 1
                    print(f"Saved: {data['job_title']} at {data['company_name']}")
                    append_job_to_json(data)
                else:
                    failure += 1

                time.sleep(random.uniform(2, 5))

            with open(LAST_PAGE_FILE, "w") as f:
                f.write(str(page + 1))

        except Exception as e:
            logger.error(f"Page error: {e}")
            failure += 1

    # Save IDs
    with open(PROCESSED_IDS_FILE, "w") as f:
        json.dump(list(processed_ids), f)

    print(f"\nSummary: Total={total}, Saved={success}, Failed={failure}")
    logger.info(f"Crawl done: {success} saved")

# ================================
#  MAIN
# ================================
def main():
    print(f"Job Fetcher – {time.strftime('%Y-%m-%d %H:%M:%S')} CAT")
    print(f"Country: {COUNTRY} | Keyword: {KEYWORD or 'ALL'}")

    validate_environment()
    licensed = get_license_status()
    wp_headers = create_wp_auth_headers()

    processed_ids = set()
    if os.path.exists(PROCESSED_IDS_FILE):
        with open(PROCESSED_IDS_FILE, "r") as f:
            processed_ids = set(json.load(f))

    init_json_file()
    with open("jobs.csv", "w", newline="", encoding="utf-8") as output:
        import csv
        csv.writer(output).writerow(['Job Title', 'Job Type', 'Job Qualifications', 'Job Experience', 'Job Location', 'Job Field', 'Date Posted', 'Deadline', 'Job Description', 'Application', 'Company URL', 'Company Name', 'Company Logo', 'Company Industry', 'Company Founded', 'Company Type', 'Company Website', 'Company Address', 'Company Details', 'Job URL', 'Estimated Deadline', 'Salary Range'])

    crawl(wp_headers, processed_ids, licensed)
    commit_and_push_results()

    print("Completed!")
    logger.info("Fetcher finished")

if __name__ == "__main__":
    main()
