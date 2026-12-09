import os
import re
import shutil
import sys
from datetime import datetime, date
from decimal import Decimal
from typing import TypedDict
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart

import dbf
import pyodbc
from dbf import Table
from dotenv import load_dotenv
from loguru import logger

# ============================================
# ЛОГИРОВАНИЕ
# ============================================
LOG_PATH = os.path.join("C:\\", "imir_docs", "airflow-data-pipelines", "logs", "farmtek.log")

logger.remove()
logger.add(
    sys.stdout,
    format="<green>{time:YYYY-MM-DD HH:mm:ss}</green> | <level>{level: <8}</level> | "
           "<cyan>{name}</cyan>:<cyan>{line}</cyan> - <level>{message}</level>",
    level="INFO",
)
logger.add(
    LOG_PATH,
    rotation="10 MB",
    encoding="utf-8",
    level="INFO",
    format="{time:YYYY-MM-DD HH:mm:ss} | {level: <8} | {name}:{line} - {message}",
)

# ============================================
# КОНСТАНТЫ
# ============================================
CUSTOMER_DB      = 'ООО "Фармтек"'   # для фильтра bim_dbf_list.customer
CUSTOMER_PROC    = 'Фармтек'         # для EXEC bim_dbf_for_customers
CUSTOMER_DISPLAY = "Фармтек"         # для текста письма

OUTPUT_DIR = r"C:\imir_docs\exports\farmtek"

SMTP_HOST = "E17.ud.ru"
SMTP_PORT = 25
EMAIL_FROM = "i.bayrambekov@unident.net"
EMAIL_TO   = "i.bayrambekov@unident.net"

FIELDS = [
    'CODE N(18,5)', 'PRODUCT C(100)', 'PRODUCER C(100)', 'STRPROD C(50)',
    'KOLVO N(18,5)', 'NDS N(10,5)', 'PRICENDS N(18,5)', 'GTD C(25)',
    'SERIA C(50)', 'BESTBFR C(10)', 'DATEMADE C(10)', 'SUMMBUH N(18,5)',
    'RERPRICE N(18,5)', 'PRPRICE N(18,5)', 'BARCODE C(14)', 'NPRPRICE N(18,5)',
    'PRPRCS N(18,5)', 'SERTIF C(100)', 'DATESERT C(10)', 'ORGSERT C(100)',
    'SERTGIVE C(100)', 'DOCNUM C(20)', 'DOCDATE C(10)'
]

CUSTOM_FIELDS_STR = "; ".join(FIELDS)

# {FIELD_NAME: max_len} — чтобы не парсить FIELDS на каждое значение
C_MAX_LEN: dict[str, int] = {}
for _spec in FIELDS:
    _parts = _spec.split()
    _name, _type_spec = _parts[0], _parts[1]
    _m = re.match(r'C\((\d+)\)', _type_spec)
    if _m:
        C_MAX_LEN[_name] = int(_m.group(1))


class PipelineResult(TypedDict):
    """Результат прогона — для внешней логики отправки писем."""
    had_documents: bool          # были ли документы в БД за сегодня
    processed: list[str]         # успешно сформированные DBF
    failed: list[str]            # упали при записи DBF (status остался 0)
    skipped_empty: list[str]     # процедура вернула 0 строк


# ============================================
# БД
# ============================================
def get_db_conn() -> pyodbc.Connection:
    load_dotenv()
    conn_str = (
        f"DRIVER={{{os.getenv('DB_DRIVER')}}}; "
        f"SERVER={os.getenv('DB_SERVER')}; "
        f"DATABASE={os.getenv('DB_DATABASE', 'UD')}; "
        f"UID={os.getenv('DB_USER')}; "
        f"PWD={os.getenv('DB_PASSWORD')}"
    )
    conn = pyodbc.connect(conn_str)
    logger.info("DB connection established")
    return conn


def get_docs_from_db(conn: pyodbc.Connection) -> list[tuple]:
    """Шаг 1: получаем список необработанных документов Фармтек за сегодня."""
    cur = conn.cursor()
    try:
        cur.execute("exec bim_add_docs_to_dbf_list")
        cur.execute(
            """
            select docno, customer
            from bim_dbf_list
            where status = 0
              and customer = ?
              and docdate >= dateadd(dd, datediff(dd, 0, getdate()), 0)
            """,
            (CUSTOMER_DB,),
        )
        return cur.fetchall()
    finally:
        cur.close()


def get_customer_details(conn: pyodbc.Connection, docno: str) -> list[dict]:
    """Шаг 2: получаем строки накладной по документу."""
    cur = conn.cursor()
    try:
        cur.execute("EXEC bim_dbf_for_customers ?, ?", (CUSTOMER_PROC, docno))
        if not cur.description:
            return []
        columns = [c[0] for c in cur.description]
        return [dict(zip(columns, row)) for row in cur.fetchall()]
    finally:
        cur.close()


def update_doc_status(conn: pyodbc.Connection, docno: str) -> None:
    """Шаг 4: помечаем документ как успешно выгруженный."""
    cur = conn.cursor()
    try:
        cur.execute("update bim_dbf_list set status = 1 where docno = ?", (docno,))
        conn.commit()
        logger.info(f"Document {docno}: status -> 1")
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()


# ============================================
# КОНВЕРТАЦИЯ СТРОКИ БД -> DBF
# ============================================
def convert_db_row_to_dict(row_dict: dict) -> dict:
    result = {}
    for col_name, value in row_dict.items():
        name = col_name.upper()

        if value is None:
            result[name] = None
            continue

        # ВАЖНО: datetime — подкласс date, поэтому проверяем его первым
        if isinstance(value, datetime):
            result[name] = value.date()
            continue
        if isinstance(value, date):
            result[name] = value
            continue
        if isinstance(value, bool):
            result[name] = int(value)
            continue
        if isinstance(value, (int, float, Decimal)):
            result[name] = value
            continue

        if isinstance(value, bytes):
            value = value.decode('cp1251', errors='replace')

        if isinstance(value, str):
            max_len = C_MAX_LEN.get(name)
            if max_len and len(value) > max_len:
                logger.warning(f"Truncated {name}: {len(value)} -> {max_len}")
                value = value[:max_len]
            result[name] = value
            continue

        result[name] = str(value)
    return result


# ============================================
# ФАЙЛЫ
# ============================================
def safe_filename(docno: str) -> str:
    base = re.sub(r'[\\/*?:"<>|]', '_', str(docno)).strip()
    if not base:
        raise ValueError(f"Empty docno: {docno!r}")
    return f"{base}.dbf"


def archive_old_files(directory: str, old_dir_name: str = "old") -> None:
    """Переносит существующие .dbf в подпапку old с меткой времени."""
    old_path = os.path.join(directory, old_dir_name)
    os.makedirs(old_path, exist_ok=True)

    moved = 0
    for filename in os.listdir(directory):
        if not filename.lower().endswith('.dbf'):
            continue
        src = os.path.join(directory, filename)
        if not os.path.isfile(src):
            continue
        base = os.path.splitext(filename)[0]
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        dst = os.path.join(old_path, f"{base}_{ts}.dbf")
        try:
            shutil.move(src, dst)
            logger.info(f"Archived: {filename} -> old/{os.path.basename(dst)}")
            moved += 1
        except Exception:
            logger.exception(f"Failed to archive {filename}")
    logger.info(f"Archived {moved} file(s)" if moved else "No DBF files to archive")


# ============================================
# ОСНОВНОЙ ПАЙПЛАЙН
# ============================================
def create_dbf_for_farmtek(output_dir: str = OUTPUT_DIR) -> PipelineResult:
    """
    Сканирует БД на документы Фармтек за сегодня и формирует по одному DBF на документ.

    Возвращает PipelineResult для внешней логики (например, отправки писем):
    - had_documents == False  → документов не было
    - had_documents == True   → были; списки processed/failed/skipped_empty для тикета
    """
    result: PipelineResult = {
        "had_documents": False,
        "processed": [],
        "failed": [],
        "skipped_empty": [],
    }

    conn = None
    try:
        conn = get_db_conn()

        # 1. Список необработанных накладных Фармтек
        documents = get_docs_from_db(conn)
        if not documents:
            logger.info(f"No documents for '{CUSTOMER_DISPLAY}' today.")
            return result  # had_documents остаётся False

        result["had_documents"] = True
        logger.info(f"Found {len(documents)} document(s) to process.")

        # 2. Подготовка директории (один раз до цикла)
        os.makedirs(output_dir, exist_ok=True)
        archive_old_files(output_dir)

        # 3. Обход документов
        for docno, _ in documents:
            docno = str(docno)
            logger.info(f"Processing document '{docno}'")

            rows = get_customer_details(conn, docno)
            if not rows:
                logger.warning(f"Document {docno}: 0 rows. Skipping.")
                result["skipped_empty"].append(docno)
                continue

            dbf_path = os.path.join(output_dir, safe_filename(docno))
            table = None
            try:
                table = Table(dbf_path, CUSTOM_FIELDS_STR, codepage='cp866')
                table.open(mode=dbf.READ_WRITE)
                for row in rows:
                    table.append(convert_db_row_to_dict(row))
                table.close()
                table = None
                logger.info(f"Written DBF: {dbf_path} ({len(rows)} rows)")
            except Exception:
                logger.exception(f"Failed to write DBF for {docno}")
                if table is not None:
                    try:
                        table.close()
                    except Exception:
                        logger.exception(f"Failed to close table for {docno}")
                if os.path.exists(dbf_path):
                    try:
                        os.remove(dbf_path)
                    except OSError:
                        logger.exception(f"Failed to remove {dbf_path}")
                result["failed"].append(docno)
                continue

            # 4. Обновляем статус
            update_doc_status(conn, docno)
            result["processed"].append(docno)

        logger.info(
            f"Pipeline finished: "
            f"processed={len(result['processed'])}, "
            f"failed={len(result['failed'])}, "
            f"skipped_empty={len(result['skipped_empty'])}"
        )
        return result

    except Exception:
        logger.exception("Global pipeline failure")
        raise
    finally:
        if conn is not None:
            conn.close()
            logger.info("DB connection closed.")


# ============================================
# EMAIL
# ============================================
def send_email(subject: str, body: str) -> bool:
    """
    Отправляет email с результатом выполнения скрипта.

    Args:
        subject: тема письма
        body: тело письма
    """
    try:
        msg = MIMEMultipart()
        msg['From'] = EMAIL_FROM
        msg['To'] = EMAIL_TO
        msg['Subject'] = subject
        msg.attach(MIMEText(body, 'plain', 'utf-8'))

        # Для порта 25 НЕ используем STARTTLS
        with smtplib.SMTP(SMTP_HOST, SMTP_PORT) as server:
            # server.starttls()  # ЗАКОММЕНТИРОВАНО - для порта 25 не нужно
            server.send_message(msg)

        logger.info(f"Email sent successfully: {subject}")
        return True

    except Exception as e:
        logger.error(f"Failed to send email: {e}")
        return False


# ============================================
# ТОЧКА ВХОДА
# ============================================
if __name__ == "__main__":
    result = create_dbf_for_farmtek()
    now = datetime.now()
    date_str = now.strftime('%d.%m.%Y')
    subject = f'ОТГРУЗКА ФАРМТЕК {date_str}'

    if not result["had_documents"]:
        body = (
            f'Сегодня, {date_str}, нет отгрузок для "{CUSTOMER_DISPLAY}".\n'
        )
        send_email(subject, body)
        logger.info("[EMAIL] Would send: no documents today")
    else:
        body = (
            f'Сегодня, {date_str}, обработаны документы на отгрузку '
            f'для клиента "{CUSTOMER_DISPLAY}".\n\n'
            f'dbf сформированы: {len(result["processed"])}\n\n'
            f'Документы: {result["processed"]}\n'
        )
        send_email(subject, body)
        logger.info(f"[EMAIL] Would send: ticket with docnos {result['processed']}")
        if result["failed"]:
            logger.info(f"[EMAIL] Also failed: {result['failed']}")
        if result["skipped_empty"]:
            logger.info(f"[EMAIL] Also empty: {result['skipped_empty']}")