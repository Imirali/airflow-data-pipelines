from ftplib import FTP

ftp = FTP()
ftp.connect("82.202.247.183", 21)
ftp.login("unidftp", "yD]0qn95JRAjVMRJ]3#]")

# Показать информацию о пользователе
try:
    print(ftp.voidcmd('STAT'))
except:
    pass

# Показать текущие права
try:
    print(ftp.voidcmd('SITE HELP'))
except:
    pass

# Показать владельца папки
try:
    print(ftp.voidcmd('STAT products'))
except:
    pass

ftp.quit()