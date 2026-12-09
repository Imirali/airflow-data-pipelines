import requests 
from requests import RequestException
from datetime import timedelta,datetime
import xmltodict
from loguru import logger
import sys
import os
from time import sleep
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart

#logger setup
logger.remove()

path_to_logs = os.path.join("C:\\", "imir_docs", "airflow-data-pipelines", "logs", "currency.log")

logger.add(
    sys.stdout,
    format="<green>{time:YYYY-MM-DD HH:mm:ss}</green> | <level>{level: <8}</level> | <cyan>{name}</cyan>:<cyan>{line}</cyan> - <level>{message}</level>",
    level="INFO",
)
logger.add(
    path_to_logs,
    rotation="10 MB",
    encoding="utf-8",
    level="DEBUG",
    format="{time:YYYY-MM-DD HH:mm:ss} | {level: <8} | {name}:{line} - {message}",
)

#GLobal const
CURRENT_REQUEST_DATE = (datetime.now() + timedelta(days=1)).date().strftime("%d/%m/%Y")

BASE_URL = 'https://www.cbr.ru/scripts/XML_daily.asp'
params = {
    'date_req':CURRENT_REQUEST_DATE
    }

def parse_cbr_xml(url:str,params:dict) -> dict:
    """
    Fetch and parse the CBR XML daily rates feed.

    Args:
        url (str): CBR XML endpoint (e.g. https://www.cbr.ru/scripts/XML_daily.asp).
        params (dict): Query parameters. Typically {"date_req": "DD/MM/YYYY"}.
            CBR returns the latest available data for the requested date.

    Returns:
        dict: Parsed result in the form
            {
                "date": "DD.MM.YYYY",
                "USD": float,
                "EUR": float,
                "CNY": float,
            }
            Empty dict if the request or parsing failed.
    """
    results = {}
    logger.info(f"Requesting {url} with params={params}")
    try:
        response = requests.get(url, params=params,timeout=15)
        response.raise_for_status()
        logger.info(f"Response status code:  {response.status_code}")
        response = response.text
        
        
    except RequestException as e:
        logger.error(f"Request failed with HTTP error: {e}")
        return {}
    except Exception as e:
        logger.error(f"Unexpected error: {e}.")
        return {}

    data = xmltodict.parse(response)
    root = data["ValCurs"]

    if datetime.strptime(root["@Date"], "%d.%m.%Y").date() != (datetime.now() + timedelta(days=1)).date():
        return {}

    logger.info(f"Data parsing has started.")
    #parse the data
    try:

        date_str = root["@Date"]                       
        valutes = root["Valute"]
        if isinstance(valutes, dict):
            valutes = [valutes]
        rates = {}
        for v in valutes:
            code = v["CharCode"]                        
            value = float(v["Value"].replace(",", "."))
            nominal = int(v["Nominal"])
            rates[code] = {
                "value": value,                         
                "nominal": nominal,
                "name": v["Name"],
            }
    except Exception as e:
        logger.error(f"Unexpected error: {e}.")
        return {}
    logger.info(f"Data parsing has been completed.")

    logger.info(f"Started building result dict.")
    parsed = {"date": date_str, "rates": rates}
    #add the parse data to dict results
    results['date'] = parsed["date"]
    for code in ("USD", "EUR", "CNY"):
        if code in parsed["rates"]: 
            rate = parsed["rates"][code]
            results[code] = rate['value']
    logger.info(f"Finished building result dict.")
    return results

def send_mail(data: dict) -> bool:
    """Send a notification email with tomorrow's CBR rates.

    Args:
        data: Parsed result, e.g. {"date": "01.10.2026", "USD": 84.4075, ...}.

    Returns:
        True if the email was sent, False otherwise.
    """
    SMTP_HOST = "E17.ud.ru"
    SMTP_PORT = 25
    EMAIL_FROM = "i.bayrambekov@unident.net"
    EMAIL_TO = ["i.bayrambekov@unident.net","a.manzurova@unident.net"]
    SUBJECT = "Курс валют на завтра"

    lines = [f"Курсы ЦБ на {data.get('date', '—')}", ""]
    for code in ("USD", "EUR", "CNY"):
        if code in data:
            lines.append(f"{code}: {data[code]:.4f} ₽")
    body = "\n".join(lines)

    try:
        msg = MIMEMultipart()
        msg["From"] = EMAIL_FROM
        msg["To"] = ", ".join(EMAIL_TO)
        msg["Subject"] = SUBJECT
        msg.attach(MIMEText(body, "plain", "utf-8"))

        # Для порта 25 НЕ используем STARTTLS
        with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=30) as server:
            # server.starttls()  #для порта 25 не нужно
            server.send_message(msg)

        logger.info("Email sent successfully: {}", SUBJECT)
        return True

    except Exception as e:
        logger.error("Failed to send email: {}", e)
        return False

if __name__ == "__main__":
    INTERVAL = 5 * 60
    END_AT = datetime.now().replace(hour=19, minute=0, second=0, microsecond=0)

    if datetime.now() >= END_AT:
        logger.error(f"Started too late ({datetime.now():%H:%M}); "
                     f"deadline was {END_AT:%H:%M}")
        sys.exit(1)

    results = {}
    while not results and datetime.now() < END_AT:
        results = parse_cbr_xml(BASE_URL, params=params)
        if results:
            break
        if datetime.now() < END_AT:
            logger.info(f"No data yet, sleeping {INTERVAL}s (until {END_AT:%H:%M})")
            sleep(INTERVAL)

    if not results:
        logger.error("Rates not published before 19:00 MSK")
        sys.exit(1)
    else:
        send_mail(results)
        
        logger.info(f"Дата: {results['date']}")
        for key, value in results.items():
            if key == "date":
                continue
            logger.info(f"{key}: {value}")
        sys.exit(0)