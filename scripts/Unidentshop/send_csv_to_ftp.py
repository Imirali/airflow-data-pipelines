# --Файл в формате CSV, разделитель - точка с запятой
# Название файла: products.csv
# Кодировка: UTF-8 без BOM; кириллица в виде \uXXXX
# Пример файла с сайта прикладываю к сообщению

# Доступ к FTP:
# Адрес: 82.202.247.183
# Логин: unidftp
# Пароль: yD]0qn95JRAjVMRJ]3#]
# Порт 21

from scripts.tools.DB_tools import get_db_conn, exec_the_procedure
from scripts.Unidentshop.mail_sender_products import send_email
from loguru import logger
import os
import sys
import csv
import io
import shutil
from datetime import datetime
from ftplib import FTP


path = os.path.join("C:\\", "imir_docs", "airflow-data-pipelines", "logs", "UnidentShopUpload.log")

logger.remove()

logger.add(
    sys.stdout,
    format="<green>{time:YYYY-MM-DD HH:mm:ss}</green> | <level>{level: <8}</level> | <cyan>{name}</cyan>:<cyan>{line}</cyan> - <level>{message}</level>",
    level="INFO",
)
logger.add(
    path,
    rotation="10 MB",
    encoding="utf-8",
    level="DEBUG",
    format="{time:YYYY-MM-DD HH:mm:ss} | {level: <8} | {name}:{line} - {message}",
)


DB_NAME = 'UD_OLAP'
EXPORT_PATH = r"C:\imir_docs\airflow-data-pipelines\data\exports\unidentshop"
OLD_PATH = os.path.join(EXPORT_PATH, "old")
FILE_NAME = "products.csv"
FTP_HOST = "82.202.247.183"
FTP_USER = "unidftp"
FTP_PASSWORD = "yD]0qn95JRAjVMRJ]3#]"
FTP_PORT = 21


@logger.catch
def move_old_file_to_old_folder():
    """
    Перемещает существующий файл products.csv в папку old
    с добавлением временной метки к имени файла
    """
    file_path = os.path.join(EXPORT_PATH, FILE_NAME)
    
    if not os.path.exists(file_path):
        logger.info(f"File {FILE_NAME} does not exist, no need to move")
        return True
    
    try:
        os.makedirs(OLD_PATH, exist_ok=True)
        logger.info(f"Old folder ensured: {OLD_PATH}")
        
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        name_without_ext, ext = os.path.splitext(FILE_NAME)
        new_filename = f"{name_without_ext}_{timestamp}{ext}"
        new_file_path = os.path.join(OLD_PATH, new_filename)
        
        shutil.move(file_path, new_file_path)
        logger.info(f"Moved old file to: {new_file_path}")
        return True
        
    except Exception as e:
        logger.error(f"Error moving old file: {e}")
        return False


@logger.catch
def upload_to_ftp(file_content, filename):
    """
    Загружает файл на FTP сервер в папку products (перезаписывает существующий)
    """
    try:
        logger.info(f"Connecting to FTP {FTP_HOST}:{FTP_PORT}")
        ftp = FTP()
        ftp.connect(FTP_HOST, FTP_PORT)
        ftp.login(FTP_USER, FTP_PASSWORD)
        logger.info("FTP connection established")
        
        current_dir = ftp.pwd()
        logger.info(f"Current FTP directory: {current_dir}")
        
        try:
            ftp.cwd("products")
            logger.info(f"Changed to directory: {ftp.pwd()}")
        except Exception as e:
            logger.error(f"Cannot enter 'products' directory: {e}")
            logger.info("Trying to upload to root instead...")
            ftp.storbinary(f'STOR {filename}', io.BytesIO(file_content))
            ftp.quit()
            logger.info(f"File uploaded to root as {filename}")
            return True
        
        logger.info(f"Uploading {filename} to {ftp.pwd()}")
        ftp.storbinary(f'STOR {filename}', io.BytesIO(file_content))
        logger.info(f"File '{filename}' successfully uploaded to FTP/products")
        
        try:
            logger.info(f"Setting permissions 0775 on {filename}")
            ftp.voidcmd(f'SITE CHMOD 0775 {filename}')
            logger.info(f"Permissions set to 0775 for {filename}")
        except Exception as e:
            logger.warning(f"Could not set permissions 0775 for {filename}: {e}")
        
        ftp.quit()
        return True
        
    except Exception as e:
        logger.error(f"Error uploading to FTP: {e}")
        return False


@logger.catch
def main():
    start_time = datetime.now()
    success = False
    error_message = ""
    rows_count = 0
    columns = []
    data = []
    csv_content = None
    
    try:
        try:
            with get_db_conn(DB_NAME) as conn:
                columns, data = exec_the_procedure('aaaIM_example', conn)
                rows_count = len(data)
                logger.info(f"Procedure 'aaaIM_example' finished, rows: {rows_count}")
                
                if not data:
                    logger.warning("Procedure returned no data")
                    error_message = "No data returned from database"
                    return columns, data
                
                csv_content = generate_csv_from_data(columns, data)
                
        except Exception as e:
            logger.error(f"Error executing procedure: {e}")
            error_message = str(e)
            raise

        if csv_content:
            try:
                if not move_old_file_to_old_folder():
                    logger.warning("Failed to move old file, but continuing with new file creation")
                
                os.makedirs(EXPORT_PATH, exist_ok=True)
                file_path = os.path.join(EXPORT_PATH, FILE_NAME)
                
                with open(file_path, 'wb') as f:
                    f.write(csv_content)
                logger.info(f"File saved locally to: {file_path}")
            except Exception as e:
                logger.error(f"Error saving local file: {e}")
                error_message = str(e)
                raise
        else:
            logger.warning("No CSV content to save")
            error_message = "No CSV content to save"
            return columns, data

        try:
            ftp_success = upload_to_ftp(csv_content, FILE_NAME)
            if ftp_success:
                logger.info("FTP upload completed successfully")
                success = True
            else:
                logger.error("FTP upload failed")
                error_message = "FTP upload failed"
                success = False
        except Exception as e:
            logger.error(f"Error during FTP upload: {e}")
            error_message = str(e)
            success = False
            raise

        return columns, data
        
    except Exception as e:
        success = False
        if not error_message:
            error_message = str(e)
        logger.error(f"Script failed: {error_message}")
        raise
        
    finally:
        end_time = datetime.now()
        duration = end_time - start_time
        
        status = "SUCCESS" if success else "FAILURE"
        subject = f"UnidentShop Product Upload - {status} - {end_time.strftime('%Y-%m-%d %H:%M:%S')}"
        
        body = f"""
UnidentShop Product Upload Report
====================================
Status: {status}
Date: {end_time.strftime('%Y-%m-%d %H:%M:%S')}
Duration: {duration.total_seconds():.2f} seconds
Rows exported: {rows_count}
File: {FILE_NAME}
FTP Host: {FTP_HOST}

{'' if success else f'Error: {error_message}'}

        """
        
        send_email(subject, body.strip(), success)


@logger.catch
def generate_csv_from_data(columns, data, delimiter=';'):
    r"""
    Формирует CSV файл из данных, полученных из БД
    
    Args:
        columns: список названий колонок
        data: данные из БД (список кортежей)
        delimiter: разделитель полей (по умолчанию ';')
    
    Returns:
        bytes: содержимое CSV файла в кодировке UTF-8 без BOM
    """
    output = io.StringIO()
    writer = csv.writer(output, delimiter=delimiter, quoting=csv.QUOTE_MINIMAL)
    
    writer.writerow(columns)
    
    for row in data:
        processed_row = []
        for value in row:
            if value is None:
                processed_row.append('')
            elif isinstance(value, str):
                processed_row.append(convert_cyrillic_to_unicode(value))
            else:
                processed_row.append(str(value))
        writer.writerow(processed_row)
    
    return output.getvalue().encode('utf-8')


@logger.catch
def convert_cyrillic_to_unicode(text):
    r"""
    Конвертирует строку с кириллицей в формат \uXXXX
    
    Args:
        text: исходная строка
    
    Returns:
        str: строка в формате \uXXXX
    """
    if not text:
        return text
    
    result = []
    for char in text:
        if '\u0400' <= char <= '\u04FF' or char in 'Ёё':
            result.append(f'\\u{ord(char):04x}')
        else:
            result.append(char)
    
    return ''.join(result)


if __name__ == "__main__":
    try:
        columns, data = main()
        logger.info(f"Main function completed. Columns: {len(columns)}, Rows: {len(data)}")
    except Exception as e:
        logger.error(f"Main function failed: {e}")
        sys.exit(1)