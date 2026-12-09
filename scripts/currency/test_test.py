import requests
from datetime import datetime, timedelta
import xmltodict

CURRENT_REQUEST_DATE = (datetime.now() + timedelta(days=1)).date().strftime("%d/%m/%Y")

BASE_URL = 'https://www.cbr.ru/scripts/XML_daily.asp'
params = {
    'date_req':CURRENT_REQUEST_DATE
    }

response = requests.get(BASE_URL, params=params)

data = xmltodict.parse(response.text)

print(data)