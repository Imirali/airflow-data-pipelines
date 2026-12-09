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
OLD_PATH = os.path.join(EXPORT_PATH, "old")  # Путь к папке old
FILE_NAME = "products.csv"
# FTP настройки
FTP_HOST = "82.202.247.183"
FTP_USER = "unidftp"
FTP_PASSWORD = "yD]0qn95JRAjVMRJ]3#]"
FTP_PORT = 21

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
    
    # Проверяем, существует ли файл
    if not os.path.exists(file_path):
        logger.info(f"File {FILE_NAME} does not exist, no need to move")
        return True
    
    try:
        # Создаем папку old, если её нет
        os.makedirs(OLD_PATH, exist_ok=True)
        logger.info(f"Old folder ensured: {OLD_PATH}")
        
        # Генерируем новое имя с временной меткой
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        name_without_ext, ext = os.path.splitext(FILE_NAME)
        new_filename = f"{name_without_ext}_{timestamp}{ext}"
        new_file_path = os.path.join(OLD_PATH, new_filename)
        
        # Перемещаем файл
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
        
        # Переходим в папку products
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
        
        # Загружаем файл (STOR автоматически перезаписывает)
        logger.info(f"Uploading {filename} to {ftp.pwd()}")
        ftp.storbinary(f'STOR {filename}', io.BytesIO(file_content))
        logger.info(f"File '{filename}' successfully uploaded to FTP/products")
        
        # Устанавливаем права 0775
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
    columns = []
    data = []
    csv_content = None
    
    try:
        with get_db_conn(DB_NAME) as conn:
            try:
                columns, data = exec_the_procedure('aaaIM_example', conn)
                logger.info(f"Procedure 'aaaIM_example' finished, rows: {len(data)}")
                
                if not data:
                    logger.warning("Procedure returned no data")
                    return columns, data
                
                csv_content = generate_csv_from_data(columns, data)
                
            except Exception as e:
                logger.error(f"Error executing procedure: {e}")
                raise
    except Exception as e:
        logger.error(f"Error connecting to DB: {e}")
        raise

    # Перемещаем старый файл в папку old (если существует)
    if csv_content:
        try:
            # Сначала перемещаем старый файл
            if not move_old_file_to_old_folder():
                logger.warning("Failed to move old file, but continuing with new file creation")
            
            # Создаем директорию, если её нет
            os.makedirs(EXPORT_PATH, exist_ok=True)
            
            file_path = os.path.join(EXPORT_PATH, FILE_NAME)
            
            with open(file_path, 'wb') as f:
                f.write(csv_content)
            logger.info(f"File saved locally to: {file_path}")
        except Exception as e:
            logger.error(f"Error saving local file: {e}")
            raise
    else:
        logger.warning("No CSV content to save")
        return columns, data

    # Загрузка на FTP
    try:
        success = upload_to_ftp(csv_content, FILE_NAME)
        if success:
            logger.info("FTP upload completed successfully")
        else:
            logger.error("FTP upload failed")
    except Exception as e:
        logger.error(f"Error during FTP upload: {e}")
        raise

    return columns, data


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
    
    # Запись заголовков
    writer.writerow(columns)
    
    # Обработка и запись данных
    for row in data:
        processed_row = []
        for value in row:
            if value is None:
                processed_row.append('')
            elif isinstance(value, str):
                # Конвертируем кириллицу в \uXXXX
                processed_row.append(convert_cyrillic_to_unicode(value))
            else:
                processed_row.append(str(value))
        writer.writerow(processed_row)
    
    # Возвращаем в UTF-8 без BOM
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
        # Проверяем, является ли символ кириллицей (включая Ёё)
        if '\u0400' <= char <= '\u04FF' or char in 'Ёё':
            result.append(f'\\u{ord(char):04x}')
        else:
            result.append(char)
    
    return ''.join(result)


if __name__ == "__main__":
    columns, data = main()
    logger.info(f"Main function completed. Columns: {len(columns)}, Rows: {len(data)}")