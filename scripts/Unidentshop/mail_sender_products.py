# scripts/Unidentshop/mail_sender_products.py
from loguru import logger
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart

# Email настройки
SMTP_HOST = "E17.ud.ru"
SMTP_PORT = 25
EMAIL_FROM = "i.bayrambekov@unident.net"
EMAIL_TO = "i.bayrambekov@unident.net"


@logger.catch
def send_email(subject, body, is_success=True):
    """
    Отправляет email с результатом выполнения скрипта
    
    Args:
        subject: тема письма
        body: тело письма
        is_success: успешно ли выполнена задача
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