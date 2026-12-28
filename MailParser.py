from PySide6.QtCore import QThread, Signal
import time
import traceback
import os
import re
import datetime
import imaplib
import email
from email.header import decode_header
import shutil
import chardet
from zipfile import ZipFile
import aspose.zip as az
from sqlalchemy import func
from sqlalchemy.orm import sessionmaker
from sqlalchemy.exc import OperationalError, UnboundExecutionError
from models import FileSettings, MailReport, MailReportUnloaded, CatalogUpdateTime, Orders, MassOffers
from sqlalchemy import select, delete, insert, update, and_, case
import pandas as pd
from requests_html import HTMLSession
import openpyxl
import colors

from CatalogUpdate import update_catalog, LOG_ID as CU_LOG_ID

import setting
engine = setting.get_engine()
session = sessionmaker(engine)
settings_data = setting.get_vars()

LOG_ID = 0
REPORT_FILE = r"mail_report_unloaded.csv"

last_mail_id_path = "last_mail_id.txt"
if not os.path.exists(last_mail_id_path):
    with open(last_mail_id_path, 'w', encoding='utf-8') as mf:
        mf.write("0")

class MailParserClass(QThread):
    SetButtonEnabledSignal = Signal(bool)
    UpdateReportSignal = Signal(bool)
    isPause = None
    letters_b = set()

    def __init__(self, log=None, parent=None):
        self.log = log
        QThread.__init__(self, parent)


    def run(self):
        global session, engine
        self.SetButtonEnabledSignal.emit(False)
        self.log.add(LOG_ID, "Старт", f"<span style='color:{colors.green_log_color};'>Старт</span>  ")
        wait_sec = 80

        while not self.isPause:

            self.update_orders_table()

            start_cycle_time = datetime.datetime.now()

            # if check_box:
            self.check_since = (datetime.datetime.now() - datetime.timedelta(days=1)).strftime("%d-%b-%Y")

            self.now_time = datetime.datetime.now().strftime("%d-%b-%Y")
            try:
                mail = imaplib.IMAP4_SSL(host='imap.yandex.ru', port=993, timeout=100)
                mail.login(settings_data['mail_login'], settings_data['mail_imap_password'])
                mail.select("inbox")
                # self.get_mail("112898", mail)
                # self.get_mail("156404", mail)
                # self.get_mail("156425", mail)
                # self.get_mail("156356", mail)
                # self.get_mail("168955", mail)
                # return
                _, res = mail.uid('search', '(SINCE "' + self.check_since + '")', "ALL")
                letters_id = res[0].split()[:]

                if letters_id:
                    if letters_id[0] == b'[UNAVAILABLE]':
                        self.log.add(LOG_ID, "UNAVAILABLE")
                        time.sleep(wait_sec)
                        continue

                    for id_, i in enumerate(letters_id):
                        if self.isPause:
                            self.log.add(LOG_ID, "Пауза", f"<span style='color:{colors.orange_log_color};'>Пауза</span>  ")
                            self.SetButtonEnabledSignal.emit(True)
                            return
                        
                        with open(last_mail_id_path, 'r', encoding='utf-8') as mf:
                            last_mail_id = mf.read()

                        if str(i) > last_mail_id and i not in self.letters_b:
                            self.log.add(LOG_ID, f"{i}")
                            self.get_mail(i, mail)  # получение необходимых файлов из письма
                            self.letters_b.add(i)

                            with open(last_mail_id_path, 'w', encoding='utf-8') as mf:
                                mf.write(str(i))

                        if id_ == 15:
                            mail.noop()

                    if self.now_time < (datetime.datetime.now()).strftime("%d-%b-%Y"):
                        self.now_time = (datetime.datetime.now()).strftime("%d-%b-%Y")
                        self.check_since = (datetime.datetime.now() - datetime.timedelta(days=1)).strftime("%d-%b-%Y")

                        _, yesterday_id_list = mail.uid('search', '(SINCE "' + (
                                datetime.datetime.now() - datetime.timedelta(days=1)).strftime(
                            "%d-%b-%Y") + '" BEFORE "' + datetime.datetime.now().strftime(
                            "%d-%b-%Y") + '")', "ALL")
                        self.letters_b = set(yesterday_id_list[0].split()[:])

                        # обновление времени при наутуплении следующего дня
                        self.log.add(LOG_ID, f"{'=' * 35}\nОбновление времени\n{'=' * 35}")
                mail.logout()

            except (OperationalError, UnboundExecutionError) as db_ex:
                self.log.add(LOG_ID, f"Повторное подключение к БД ...",  f"<span style='color:{colors.orange_log_color};"
                                                                         f"font-weight:bold;'>Повторное подключение к БД ...</span>  ")
                try:
                    engine = setting.get_engine()
                    session = sessionmaker(engine)
                except:
                    pass
            except Exception as ex:
                try:
                    mail.logout()
                except:
                    pass
                ex_text = traceback.format_exc()
                self.log.error(LOG_ID, "ERROR", ex_text)
                time.sleep(60)

            self.UpdateReportSignal.emit(True)

            # проверка на паузу
            finish_cycle_time = datetime.datetime.now()
            if wait_sec > (finish_cycle_time - start_cycle_time).seconds:
                for _ in range(wait_sec - (finish_cycle_time - start_cycle_time).seconds):
                    if self.isPause:
                        break
                    time.sleep(1)
        else:
            self.SetButtonEnabledSignal.emit(True)

    def get_mail(self, id, mail):
        # try:
        _, res = mail.uid('fetch', id, "(RFC822)")
        raw_email = res[0][1]
        try:
            msg = email.message_from_string(raw_email.decode("utf-8"))
        except:
            msg = email.message_from_bytes(raw_email)
        # print(msg.__dict__)
        sender = None
        try:
            msg_from = msg['From'].split(' ')
            # print(msg_from)
            if len(msg_from) > 1:
                sender = msg_from[-1][1:-1]
            else:
                sender = msg['From']
            # if len(sender) > 1 and sender[0] == '<':
            #     sender = sender[1:]
            if len(sender) > 1 and sender[-1] == '>':
                sender = sender[:-1]
                sender = sender.split('<')[-1]
            # print(sender)
        except:
            pass

        if sender:
            pass
        elif msg['X-Envelope-From']:
            sender = msg['X-Envelope-From']
        else:
            sender = msg['Return-path']

        # удаление папки для временных файлов из архивов
        tmp_dir = r"tmp"
        if os.path.exists(tmp_dir):
            shutil.rmtree(tmp_dir)

        # удаление старых архивов
        tmp_archive_dir = r'Archives'
        for f in os.listdir(tmp_archive_dir):
            os.remove(f"{tmp_archive_dir}/{f}")

        # logger.info(f"Sender: {sender}")
        self.log.add(LOG_ID, f"Sender: {sender}")
        if not msg['Subject']:
            header = 'Заголовок отсутствует'
        else:
            try:
                header = decode_header(msg['Subject'])[0][0].decode()
            except:
                header = decode_header(msg['Subject'])[0][0]
        # logger.info(f"Header: {header}")
        self.log.add(LOG_ID, f"Header: {header}")

        rcv = msg.get('Received')
        received_time = rcv.split(',')[-1].strip().replace(':', '-').split()[:-1]
        received_time = ' '.join(received_time)
        # logger.info(f"Date: {received_time}")
        self.log.add(LOG_ID, f"Date: {received_time}")
        received_time = datetime.datetime.strptime(str(received_time), "%d %b %Y %H-%M-%S")

        with session() as sess:
            req = select(FileSettings.file_name, FileSettings.file_name_cond, FileSettings.price_code, FileSettings.mail_type
                         ).where(
                and_(func.lower(FileSettings.email) == str.lower(sender), func.upper(FileSettings.save) == "ДА"))
            db_data = sess.execute(req).all()

            if not db_data:
                # logger.info('Не подходит')
                # logger.info('=' * 20)
                self.log.add(LOG_ID, f"Не подходит\n{'*'*35}", f"<span style='color:{colors.orange_log_color};'>Не подходит</span><br>"
                                                               f"[{datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]{'*'*35}")
                sess.query(MailReportUnloaded).where(and_(MailReportUnloaded.sender == sender,
                                                          MailReportUnloaded.file_name == '')).delete()
                sess.add(MailReportUnloaded(sender=sender, file_name='', date=received_time))
                sess.commit()
                return

            self.load_content(msg, tmp_archive_dir, tmp_dir, db_data, sender, received_time)

        self.log.add(LOG_ID, "*" * 35)
        # except Exception as ex:
        #     ex_text = traceback.format_exc()
        #     self.log.error(LOG_ID, "get_mail Error", ex_text)
        #     time.sleep(20)

    def load_content(self, message, tmp_archive_dir, tmp_dir, db_data, sender, received_time):
        '''Скачивает необходимые файлы, в случае с архивами, скачивает полный архив в папку Archives, далее распаковывает
        его в папку tmp, нужные файлы переносит в папку для сырых прайсов'''
        # received_time = datetime.datetime.strptime(str(received_time), "%d %b %Y %H-%M-%S")
        loaded = False

        for part in message.walk():

            # Получение прайсов по ссылке
            self.check_ref_content(part, db_data, tmp_archive_dir, tmp_dir, sender, received_time)

            self.get_impeks_price(sender, part, tmp_archive_dir, tmp_dir, db_data, received_time)


            if part.get_content_disposition() == 'attachment':

                if part.get_content_maintype() != 'multipart' and part.get('Content-Disposition') is not None:
                    try:
                        # print(decode_header(part.get_filename()))
                        name = ''
                        for n in decode_header(part.get_filename()):
                            enc = chardet.detect(n[0])['encoding']
                            name += n[0].decode(enc)

                        # enc = chardet.detect(decode_header(part.get_filename())[0][0])['encoding']
                        # name = decode_header(part.get_filename())[0][0].decode(enc)

                    except:
                        name = part.get_filename()

                    self.log.add(LOG_ID, f"{name}")

                    file_format = name.split('.')[-1]

                    with session() as sess:
                        # обработка архивов
                        if file_format in ('zip', 'rar'):
                            path_to_archive = f'{tmp_archive_dir}/{name}'
                            open(path_to_archive, 'wb').write(part.get_payload(decode=True))
                            if self.load_archieve(sess, tmp_dir, file_format, path_to_archive, db_data, sender, received_time):
                                loaded = True

                            if not loaded:
                                sess.query(MailReportUnloaded).where(and_(MailReportUnloaded.sender == sender,
                                                                          MailReportUnloaded.file_name == name)).delete()
                                sess.add(MailReportUnloaded(sender=sender, file_name=name, date=received_time))
                                sess.commit()

                            continue

                        # обработка других файлов
                        for d_name in db_data:
                            cont = False
                            if self.check_file_name(name, d_name[0], d_name[1]):
                                cont = True
                            if not cont:
                                for en in ('windows-1251', 'utf-8'):
                                    try:
                                        cont = bool(self.check_file_name(decode_header(part.get_filename())[0][0].decode(en), d_name[0], d_name[1]))
                                    except:
                                        pass
                                    if cont:
                                        break

                            if cont:
                                price_code = str(d_name[2])
                                addition = f"{d_name[0]}.{name.split('.')[-1]}"
                                if d_name[1] == 'Равно + расширение':
                                    addition = ".".join(addition.split('.')[:-1])

                                price_from_db = sess.execute(select(MailReport).where(
                                    and_(MailReport.sender == sender, MailReport.file_name == addition))).scalar()

                                if price_from_db:
                                    # print(f"{price_from_db.date=}")
                                    if received_time <= price_from_db.date:
                                        self.log.add(LOG_ID, f"- ({price_code}) - {name}",
                                                     f"- ({price_code}) - {name}")
                                        loaded = True
                                        continue

                                self.del_duplicates(price_code, id)

                                open(fr"{settings_data['mail_files_dir']}\{price_code} {addition}", 'wb').write(part.get_payload(decode=True))
                                # shutil.copy(fr"{settings_data['mail_files_dir']}\{price_code} {addition}",
                                #             fr"{settings_data['mail_files_dir_copy']}\{price_code} {addition}")

                                self.log.add(LOG_ID, f"+ ({price_code}) - {name}", f"✔ (<span style='color:{colors.green_log_color};"
                                                                                        f"font-weight:bold;'>{price_code}</span>) - {name}")

                                sess.query(MailReport).where(
                                    and_(MailReport.sender == sender, MailReport.file_name == addition)).delete()
                                sess.add(
                                    MailReport(price_code=price_code, sender=sender, file_name=addition, date=received_time))
                                sess.commit()
                                loaded = True
                                break

                        if not loaded:
                            sess.query(MailReportUnloaded).where(and_(MailReportUnloaded.sender == sender,
                                                                      MailReportUnloaded.file_name == name)).delete()
                            sess.add(MailReportUnloaded(sender=sender, file_name=name, date=received_time))
                            sess.commit()

    def check_ref_content(self, part, db_data, tmp_archive_dir, tmp_dir, sender, received_time):
        try:
            for file_name, file_name_cond, price_code, mail_type in db_data:
                if mail_type == 'ссылка' and str(part.get_content_type()).startswith('text/'):
                    text = part.get_payload(decode=True).decode('unicode-escape')
                    pattern = "доступен для скачивания по ссылке.+<a href='.+.zip"  # для ABS
                    if not re.search(pattern, text, re.DOTALL):
                        break

                    url = re.search(fr"href='[^']+", text)
                    url = url.group()[6:]
                    # print(url)

                    name = 'price'
                    file_dir = fr"{tmp_archive_dir}/{name}.zip"

                    HTMLsess = HTMLSession()
                    response = HTMLsess.get(url, stream=True, timeout=100)
                    response.raise_for_status()

                    with open(file_dir, 'wb') as f:
                        for chunk in response.iter_content(chunk_size=10485760):  # 10 MB
                            f.write(chunk)


                    with session() as sess:
                        if self.load_archieve(sess, tmp_dir, 'zip', file_dir, db_data, sender, received_time):
                            loaded = True

                        if not loaded:
                            sess.query(MailReportUnloaded).where(and_(MailReportUnloaded.sender == sender,
                                                                      MailReportUnloaded.file_name == name)).delete()
                            sess.add(MailReportUnloaded(sender=sender, file_name=name, date=received_time))
                            sess.commit()
                    break

        except Exception as get_price_from_url_ex:
            ex_text = traceback.format_exc()
            self.log.error(LOG_ID, "get_price_from_url_ex Error", ex_text)


    def get_impeks_price(self, sender, part, tmp_archive_dir, tmp_dir, db_data, received_time):
        try:
            if sender == 'no-reply@impeks-autoparts.ru' and str(part.get_content_type()).startswith('text/'):
                # Прайс-лист сгенерирован, для загрузки перейдите по <a href="https://impeks-autoparts.ru/?page=get_price&p=5ed3f1f27add4da9a2afb279737646ab&FranchiseeId=10148069">ссылке</a>.<br />Дата и время
                text = part.get_payload(decode=True).decode('utf-8')
                pattern = 'для загрузки перейдите по <a href="'
                if not re.search(pattern, text):
                    return
                url = re.search(fr'{pattern}[^"]+', text)
                url = url.group()[len(pattern):]

                name = 'price'
                file_dir = fr"{tmp_archive_dir}/{name}.zip"

                HTMLsess = HTMLSession()
                response = HTMLsess.get(url, stream=True, timeout=100)
                response.raise_for_status()

                with open(file_dir, 'wb') as f:
                    for chunk in response.iter_content(chunk_size=10485760):  # 10 MB
                        f.write(chunk)

                with session() as sess:
                    if self.load_archieve(sess, tmp_dir, 'zip', file_dir, db_data, sender, received_time):
                        loaded = True

                    if not loaded:
                        sess.query(MailReportUnloaded).where(
                            and_(MailReportUnloaded.sender == sender, MailReportUnloaded.file_name == name)).delete()
                        sess.add(MailReportUnloaded(sender=sender, file_name=name, date=received_time))
                        sess.commit()

        except Exception as get_impeks_ex:
            ex_text = traceback.format_exc()
            self.log.error(LOG_ID, "get_impeks_ex Error", ex_text)

    def load_archieve(self, sess, tmp_dir, file_format, path_to_archive, db_data, sender, received_time):
        loaded = False
        if not os.path.exists(tmp_dir):
            os.mkdir(tmp_dir)
        if file_format == 'zip':
            with ZipFile(path_to_archive, 'r') as archive:
                archive.extractall(path=tmp_dir)
        elif file_format == 'rar':
            with az.rar.RarArchive(path_to_archive) as archive:
                archive.extract_to_directory(tmp_dir)
        os.remove(path_to_archive)

        for f in os.listdir(tmp_dir):
            for d_name in db_data:
                if self.check_file_name(f, d_name[0], d_name[1]):
                    price_code = str(d_name[2])
                    addition = f"{d_name[0]}.{f.split('.')[-1]}"
                    if d_name[1] == 'Равно + расширение':
                        addition = ".".join(addition.split('.')[:-1])

                    price_from_db = sess.execute(select(MailReport).where(
                        and_(MailReport.sender == sender,
                             MailReport.file_name == addition))).scalar()

                    if price_from_db:
                        # print(f"{price_from_db.date=}")
                        if received_time <= price_from_db.date:
                            self.log.add(LOG_ID, f"- ({price_code}) - {addition}",
                                         f"- ({price_code}) - {addition}")
                            loaded = True
                            continue

                    self.del_duplicates(price_code, id)

                    shutil.move(fr"{tmp_dir}/{f}",
                                fr"{settings_data['mail_files_dir']}\{price_code} {addition}")

                    self.log.add(LOG_ID, f"+ ({price_code}) - {f}",
                                 f"✔ (<span style='color:{colors.green_log_color};"
                                 f"font-weight:bold;'>{price_code}</span>) - {f}")

                    sess.query(MailReport).where(
                        and_(MailReport.sender == sender,
                             MailReport.file_name == addition)).delete()
                    sess.add(
                        MailReport(price_code=price_code, sender=sender, file_name=addition,
                                   date=received_time))
                    sess.commit()
                    loaded = True
                    break

        shutil.rmtree(tmp_dir)
        return loaded

    def del_duplicates(self, file_code, id):
        '''Удаляет файл при совпадении первых 4 символов (код прайса)'''
        try:
            for i in os.listdir(settings_data['mail_files_dir']):
                try:
                    if ".".join(i.split('.')[:-1])[:4] == file_code:
                        os.remove(f"{settings_data['mail_files_dir']}/{i}")

                except Exception as e:
                    if id in self.letters_b:
                        self.letters_b.remove(id)
                    ex_text = traceback.format_exc()
                    self.log.error(LOG_ID, f"del Error ({file_code})", ex_text)

        except Exception as ex:
            ex_text = traceback.format_exc()
            self.log.error(LOG_ID, f"del_duplicates Error", ex_text)

    def check_file_name(self, file_name, file_db_name, type):
        try:
            file_name = str(file_name).lower()
            file_db_name = str(file_db_name).lower()
            if not file_db_name:
                return 0

            if type == 'Равно + расширение':
                if file_name == file_db_name:
                    return 1
            elif type == 'Равно':
                return 1 if ".".join(file_name.split('.')[:-1]) == file_db_name else 0
            elif type == 'Содержит':
                return 1 if file_db_name in file_name else 0
            elif type == 'Начинается':
                if len(file_name) < len(file_db_name):
                    return 0
                return 1 if file_name[:len(file_db_name)] == file_db_name else 0
            elif type == 'Заканчивается':
                if len(file_name) < len(file_db_name):
                    return 0
                clear_name = ".".join(file_name.split('.')[:-1])
                return 1 if clear_name[-len(file_db_name):] == file_db_name else 0
            else:
                return 0

        except Exception as ex:
            ex_text = traceback.format_exc()
            self.log.error(LOG_ID, f"check_file_name Error", ex_text)
            return 0


    def update_orders_table(self):
        try:
            with session() as sess:
                last_update = sess.execute(select(CatalogUpdateTime.updated_at).where(CatalogUpdateTime.catalog_name == 'Заказы')).scalar()
                now = datetime.datetime.now()
                # print(last_update)
                # if now.date() == last_update.date() or now.hour < 11:
                #     return
                if now.date() != last_update.date() and now.hour == 11:
                    pass
                elif now.date() == last_update.date() and last_update.time().hour < 12 and now.hour > 11:  # 12
                    sess.query(Orders).where(func.date(Orders.updated_at) == datetime.datetime.now().date()).delete()
                    # pass
                else:
                    return

                for log_i in [LOG_ID, CU_LOG_ID]:
                    self.log.add(log_i, f"Загзузка заказов в БД ...",
                                 f"Загзузка <span style='color:{colors.green_log_color};font-weight:bold;'>заказов</span> в БД ...")
                start_time = datetime.datetime.now()
                workbook = openpyxl.load_workbook(filename=settings_data["orders"])
                lists = workbook.sheetnames
                sheet_names = []
                for list_name in lists:
                    for table_name in workbook[list_name]._tables: #workbook['AvtoTO']._tables:
                        if str(table_name).startswith('таб'):
                            # print(list_name, table_name)
                            sheet_names.append(list_name)

                # table_name = 'orders'
                table_class = Orders
                cols = {"order_time": ["Заказ"], "client": ["Клиент"], "auto": ["Автомат"], "manually": ["В ручную"],
                        "for_sort": ["Для сортировки"], "check_markup": ["Проверка наценки"], "who_has_it": ["У кого есть"],
                        "key_1_ord": ["Ключ1 в заказ"], "article_ord": ["Артикул в заказ"], "brand_ord": ["Производитель в заказ"],
                        "count_ord": ["Заказ шт"], "price_ord": ["Цена в заказ"], "code_1c": ["В 1С Код наш"],
                        "article_1c": ["В 1С Артикул наш"], "article": ["Тех. Артикул"], "brand": ["Тех. Производитель"],
                        "count": ["Тех. Кол-во"], "price": ["Тех. Цена"], "name": ["Тех. Наименование"],
                        "code_optt": ["Код ТутОптТорг"], "our_brand": ["Наш производитель"], "code_09": ["09Код"],
                        "supplier_cost_pct": ["Постоянные издержки поставщика %"], "customer_purchase_cost_pct": ["Издержки покупателя от закупки %"],
                        "customer_sale_cost_pct": ["Издержки покупателя от продажи %"], "supplier_cost_sum": ["Издержки поставщика ₽"],
                        "customer_cost_sum": ["Издержки покупателя ₽"], "total_cost_sum": ["Всего издержек ₽"],
                        "vp_excel": ["ВП"], "profit_after_costs": ["Прибыль после издержек"],
                        }

                for sheet_name in sheet_names:
                    # self.log.add(LOG_ID, sheet_name)
                    update_catalog(sess, settings_data["orders"], cols, table_class, sheet_name=sheet_name,
                                   del_table=False, skiprows=3, orders_table=True, null_value=True)

                # Предложений опт
                sess.execute(update(Orders).where(and_(Orders.updated_at == None, Orders.code_optt == func.regexp_replace(func.concat(MassOffers.article, MassOffers.brand), r"\W|_", "", 'g')))
                             .values(offers_wh=MassOffers.offers_count))
                # Отказано шт
                conditions = [(Orders.auto == Orders.manually, func.greatest(0, Orders.count - Orders.count_ord))]
                sess.execute(update(Orders).where(Orders.updated_at == None).values(refuse=case(*conditions, else_=0)))
                # Заявка сумма
                sess.execute(update(Orders).where(Orders.updated_at == None).values(ord_sum=Orders.count * Orders.price))
                # Сумма в закупке
                conditions = [(Orders.count_ord == 0, 0),
                              (Orders.price_ord == 0, Orders.count_ord * Orders.price)]
                sess.execute(update(Orders).where(Orders.updated_at == None).values(buy_sum=case(*conditions, else_=Orders.count_ord * Orders.price_ord)))
                # ВП по подтверждённому
                sess.execute(update(Orders).where(Orders.updated_at == None).values(vp_accept=(Orders.price - Orders.price_ord) * Orders.count_ord))
                # Сумма подтверждённого
                sess.execute(update(Orders).where(Orders.updated_at == None).values(sum_accept=Orders.price_ord * Orders.count_ord))
                # Тип товара
                conditions = [(Orders.offers_wh >= 2, 'Опт'),]
                sess.execute(update(Orders).where(Orders.updated_at == None).values(product_type=case(*conditions, else_='УТ')))

                now = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                sess.execute(update(Orders).where(Orders.updated_at == None).values(updated_at=now))

                sess.query(CatalogUpdateTime).filter(CatalogUpdateTime.catalog_name == 'Заказы').delete()
                sess.add(CatalogUpdateTime(catalog_name='Заказы', updated_at=datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")))
                sess.commit()
                for log_i in [LOG_ID, CU_LOG_ID]:
                    self.log.add(log_i,
                                 f"Заказы загружены в БД [{str(datetime.datetime.now() - start_time)[:7]}]",
                                 f"<span style='color:{colors.green_log_color};font-weight:bold;'>Заказы</span> загружены в БД "
                                 f"[{str(datetime.datetime.now() - start_time)[:7]}]")
        except (OperationalError, UnboundExecutionError) as db_ex:
            raise db_ex
        except Exception as ex:
            ex_text = traceback.format_exc()
            self.log.error(LOG_ID, f"update_orders_table Error", ex_text)

class MailReportDelete(QThread):
    def __init__(self, log=None, parent=None):
        self.log = log
        QThread.__init__(self, parent)

    def run(self):
        try:
            with session() as sess:
                sess.query(MailReport).delete()
                sess.commit()
            self.log.add(LOG_ID, f"Отчёт обнулён", f"<span style='color:{colors.green_log_color};'>Отчёт обнулён</span>  ")
        except Exception as ex:
            ex_text = traceback.format_exc()
            self.log.error(LOG_ID, f"MailReportDelete Error", ex_text)


class MailReportUnloadedDelete(QThread):
    def __init__(self, log=None, parent=None):
        self.log = log
        QThread.__init__(self, parent)

    def run(self):
        try:
            with session() as sess:
                sess.query(MailReportUnloaded).delete()
                sess.commit()
            self.log.add(LOG_ID, f"Отчёт обнулён", f"<span style='color:{colors.green_log_color};'>Отчёт обнулён</span>  ")
        except Exception as ex:
            ex_text = traceback.format_exc()
            self.log.error(LOG_ID, f"MailReportDelete Error", ex_text)

class MailReportUpdate(QThread):
    UpdateInfoTableSignal = Signal(str, str, str)
    UpdateMailReportTime = Signal(str)
    # first_start = True
    def __init__(self, log=None, parent=None):
        self.log = log
        QThread.__init__(self, parent)

    def run(self):
        try:
            with session() as sess:
                req = select(MailReportUnloaded.sender.label("Sender"),
                             MailReportUnloaded.file_name.label("File name"), MailReportUnloaded.date.label("Date"))
                db_data = sess.execute(req).all()
                for i in db_data:
                    self.UpdateInfoTableSignal.emit(i[0], i[1], str(i[2]))

                sess.query(CatalogUpdateTime).filter(CatalogUpdateTime.catalog_name == 'Отчёт несохранённые файлы').delete()
                sess.add(CatalogUpdateTime(catalog_name='Отчёт несохранённые файлы', updated_at=str(datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"))))
                sess.commit()

            self.UpdateMailReportTime.emit(str(datetime.datetime.now().strftime("%Y.%m.%d %H:%M:%S")))

            df = pd.read_sql(req, engine)
            df.to_csv(fr"{settings_data['catalogs_dir']}/{REPORT_FILE}", sep=';', encoding="windows-1251",
                      index=False, header=True, errors='ignore') # ['Sender', 'File name', 'Date']

        except Exception as ex:
            ex_text = traceback.format_exc()
            self.log.error(LOG_ID, f"MailReportUpdate Error", ex_text)
