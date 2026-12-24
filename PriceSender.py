import time
from PySide6.QtCore import QThread, Signal
from sqlalchemy import text, select, delete, insert, update, and_, not_, func, cast, distinct, or_, inspect, REAL, literal_column, case
from sqlalchemy.orm import sessionmaker
from sqlalchemy.exc import OperationalError, UnboundExecutionError
from models import (TotalPrice_2, FinalPrice, FinalPrice_1, FinalComparePrice, FinalComparePrice_1, Base3, Base3_1,
                    BuyersForm, Data07, Data09, PriceException, SuppliersForm, PriceSendTime, FinalPriceHistory,
                    AppSettings, PriceReport, PriceSendTimeHistory, FinalPriceHistoryDel, SupplierPriceSettings,
                    CrossBrandTypeMarkupPct, PrevDynamicParts, LastPrice, PriceCompareCatalog)
from ftplib import FTP
import smtplib
from email.mime.text import MIMEText
from email.mime.application import MIMEApplication
from email.mime.base import MIMEBase
from email.mime.multipart import MIMEMultipart
from email.header import Header
from email import encoders
from selenium import webdriver
from selenium.webdriver.common.by import By
from selenium.webdriver.common.keys import Keys
from selenium.webdriver.support.ui import Select
from selenium.webdriver.chrome.service import Service as ChromeService
from webdriver_manager.chrome import ChromeDriverManager
from telebot import TeleBot
import pandas as pd
import traceback
import datetime
import re
import os
import shutil
from zipfile import ZipFile, ZIP_DEFLATED
import random
import holidays
import holidays_ru

from tg_users_id import USERS, TG_TOKEN
import colors
import setting
engine = setting.get_engine()
# engine.echo = True
session = sessionmaker(engine)
settings_data = setting.get_vars()
CHUNKSIZE = int(settings_data["chunk_size"])
tg_bot = TeleBot(TG_TOKEN)

LOG_ID = 4
WEEKDAYS = {0: "пон", 1: "втор", 2: "сре", 3: "чет", 4: "пят", 5: "суб", 6: "вос"}
REPORT_FILE = r"final_price_report.csv"
TABLES = [FinalPrice, FinalPrice_1]
COMPARE_TABLES = [FinalComparePrice, FinalComparePrice_1]
BASE = [Base3, Base3_1]

class Sender(QThread):
    UpdatePriceStatusTableSignal = Signal(int, str, str, bool)
    ResetPriceStatusTableSignal = Signal(int)
    UpdateReportSignal = Signal(bool)
    SetLabelColorSignal = Signal(str)
    StartCreationSignal = Signal(int, bool)
    SetProgressBarValue = Signal(int, int)
    isPause = None
    need_to_send = True
    def __init__(self, therad_id, log=None, parent=None):
        self.log = log
        self.therad_id = therad_id
        QThread.__init__(self, parent)
        self.FinalPriceTmp = TABLES[therad_id]
        self.FinalComparePriceTmp = COMPARE_TABLES[therad_id]
        self.BaseTmp = BASE[therad_id]
    def run(self):
        global session, engine
        # self.UpdatePriceStatusTableSignal.emit(self.therad_id, 'ABS-0', 'Загрузка ...', True)
        # return
        self.SetLabelColorSignal.emit('green')
        wait_sec = 15

        while not self.isPause:
            if self.therad_id == 0:
                self.send_tg_msg()
            start_cycle_time = datetime.datetime.now()
            try:
                # with session() as sess:
                #     miss_email = sess.execute(select(distinct(PriceSendTime.price_code)).where(and_(PriceSendTime.send_time == None,
                #                                                                                     PriceSendTime.price_code == BuyersForm.buyer_price_code,
                #                                                                                     func.upper(BuyersForm.for_send) == 'ДА')).
                #                               order_by(PriceSendTime.price_code)).scalars().all()
                #     print(miss_email)

                # self.log.add(LOG_ID, f"Начало загрузки")
                # ftp = FTP()
                # ftp.connect(host=r'suppliers-ftp.avtoto.ru', port=21, timeout=100)
                # ftp.login(user='10001694', passwd='n0tutumn')
                # self.log.add(LOG_ID, f"Авторизован")
                # with open(r"\\Fileserver\рабочая папка\Работа с прайсами\4.0\обработка 2\Отправка\Прайс AvtoTO ТутОптТорг.csv", 'rb') as f:
                #     # ftp.storbinary(fr"{self.price_settings.choose_on_site}{self.file_name}", f)
                #     ftp.storbinary(fr"STOR /suppliers_ftp/10001694/K23/price.csv", f) # .replace('/', '\\')
                #
                # self.log.add(LOG_ID, f"Загружен на сайт")
                # return

                # СНАЧАЛА С МИН СРОКОМ
                weekday = WEEKDAYS[datetime.datetime.now().weekday()]

                price_name_list = []
                with session() as sess:
                    therad_conditions = [func.upper(BuyersForm.included)=='ДА']
                    main_prices = select(BuyersForm.main_price).where(BuyersForm.main_price.isnot(None))
                    # if self.therad_id == 0:
                    #     therad_conditions.append(or_(BuyersForm.main_price.isnot(None), BuyersForm.price_site.isnot(None), BuyersForm.file_name.in_(main_prices)))
                    # elif self.therad_id == 1:
                    #     therad_conditions.append(and_(BuyersForm.main_price.is_(None), BuyersForm.price_site.is_(None), BuyersForm.file_name.notin_(main_prices)))

                    # половина прайсов начинается на A + выносить в отдельный поток прайсы с загрузкой на сайт
                    if self.therad_id == 0:
                        therad_conditions.append(or_(BuyersForm.buyer_price_code.like('A%'), BuyersForm.price_site.isnot(None)))
                    elif self.therad_id == 1:
                        therad_conditions.append(and_(BuyersForm.buyer_price_code.not_like('A%'), BuyersForm.price_site.is_(None)))

                    prices = sess.execute(select(BuyersForm).where(and_(*therad_conditions)).order_by(BuyersForm.period)).scalars().all()
                    for p in prices:
                        if not datetime_check(weekday, p.send_days):
                            continue
                        send_times = [p.time1, p.time2, p.time3, p.time4, p.time5, p.time6]
                        last_update = sess.execute(select(PriceSendTime.update_time).where(PriceSendTime.price_code==p.buyer_price_code)).scalar()
                        for st in send_times:
                            if st is not None:
                                try:
                                    t_now = datetime.datetime.now()
                                    h, m = map(int, str(st).split(':')[:2])
                                    t = t_now.replace(hour=h, minute=m)
                                    # print(p.buyer_price_code, t)

                                    if t_now > t and (not last_update or last_update < t):
                                        price_name_list.append(p.id)
                                        break
                                except:
                                    pass
                # Для тестов:
                # price_name_list = []
                # if self.therad_id == 0:
                #     price_name_list = [7]


                self.cur_file_count = 0
                self.total_file_count = len(price_name_list)

                # print(self.therad_id, price_name_list, len(price_name_list)) # [4, 2, 9, 10, 13, 14, 15, 17, 24, 7, 20, 21, 19, 18]
                # price_name_list = [price_name_list[0], price_name_list[1]]
                # print(self.therad_id, price_name_list)

                # return
                if price_name_list:
                    self.StartCreationSignal.emit(self.therad_id, True)
                    start_creating = datetime.datetime.now()
                    self.log.add(LOG_ID, f"Начало формирования [{self.therad_id}] ...")
                    for id in price_name_list:
                        try:
                            self.create_price(id)

                        except smtplib.SMTPDataError as smtp_ex:
                            # try:
                            #     er_msg = smtplib.SMTPDataError.strerror  #.decode("utf-8", errors='ignore')
                            # except:
                            #     er_msg = smtplib.SMTPDataError.smtp_error.decode("utf-8", errors='ignore')

                            # print(smtp_ex.smtp_code)
                            ex_text = traceback.format_exc()

                            e_reason = 'Ошибка'
                            info_msg = 'Ошибка'
                            if 'message file too big' in str(ex_text):
                                e_reason = 'Файл слишком большой'
                                info_msg = 'Файл слишком большой'
                            elif 'suspicion of SPAM' in str(ex_text):
                                e_reason = 'Подозрение на спам'
                                info_msg = 'Спам'

                            self.log.error(LOG_ID, f"{e_reason} ({smtp_ex.smtp_code}) ERROR:", ex_text)
                            with session() as sess:
                                buyer_price_code = sess.execute(select(BuyersForm.buyer_price_code).where(and_(BuyersForm.id == id,
                                                                                                               func.upper(BuyersForm.included) == 'ДА'))).scalar()
                                sess.execute(update(PriceSendTime).where(PriceSendTime.price_code==buyer_price_code).
                                             values(info_msg=info_msg, update_time=datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")))  # было send_time
                                sess.commit()
                        except Exception as create_ex:
                            ex_text = traceback.format_exc()
                            self.log.error(LOG_ID, "create_ex ERROR:", ex_text)
                        finally:
                            self.cur_file_count += 1
                            self.SetProgressBarValue.emit(self.cur_file_count, self.total_file_count)
                    self.log.add(LOG_ID, f"Формирование закончено [{str(datetime.datetime.now() - start_creating)[:7]}]")
                    self.StartCreationSignal.emit(self.therad_id, False)
                    self.UpdateReportSignal.emit(True)

                    if self.therad_id == 0:
                        self.log.add(LOG_ID, f"vacuum start")
                        with engine.connect().execution_options(isolation_level='AUTOCOMMIT') as conn:
                            conn.execute(text(f"VACUUM ANALYZE {FinalPriceHistory.__tablename__};"))
                            conn.execute(text(f"VACUUM ANALYZE {FinalPriceHistoryDel.__tablename__};"))
                        self.log.add(LOG_ID, f"vacuum finish")

            except (OperationalError, UnboundExecutionError) as db_ex:
                self.log.add(LOG_ID, f"Повторное подключение к БД ...", f"<span style='color:{colors.orange_log_color};"
                                                                         f"font-weight:bold;'>Повторное подключение к БД ...</span>  ")
                try:
                    engine = setting.get_engine()
                    session = sessionmaker(engine)
                except:
                    pass
            except Exception as ex:
                ex_text = traceback.format_exc()
                self.log.error(LOG_ID, "ERROR:", ex_text)

            self.ResetPriceStatusTableSignal.emit(self.therad_id)
            finish_cycle_time = datetime.datetime.now()
            if wait_sec > (finish_cycle_time - start_cycle_time).seconds:
                for _ in range(wait_sec - (finish_cycle_time - start_cycle_time).seconds):
                    if self.isPause:
                        break
                    time.sleep(1)
        else:
            self.log.add(LOG_ID, f"Пауза [{self.therad_id}]", f"<span style='color:{colors.orange_log_color};'>Пауза [{self.therad_id}]</span>  ")
            self.SetLabelColorSignal.emit('red')


    def send_tg_msg(self):
        try:
            cur_time = datetime.datetime.now()
            if cur_time.hour < 13 or cur_time.hour > 20:
                return

            with session() as sess:
                last_tg_send_time = sess.execute(select(AppSettings.var).where(AppSettings.param=='last_tg_price_send')).scalar()
                last_tg_send_time = datetime.datetime.strptime(last_tg_send_time, "%Y-%m-%d %H:%M:%S")
                if (cur_time - last_tg_send_time).total_seconds() < 20 * 60 * 60:
                    return

                last_time = sess.execute(select(func.max(PriceSendTime.send_time))).scalar()
                if not last_time or last_time.day != cur_time.day:
                    html_text = '<p>❗❗ <b>СЕГОДНЯ ПРАЙСЫ НЕ ОТПРАВЛЯЛИСЬ</b> ❗❗</p>'
                    header_text = 'Статус отправки: ОШИБКА'
                else:
                    html_text = f"<p>Последняя отправка прайсов была {last_time}</p>"
                    header_text = 'Статус отправки: ОК'

                # for u in USERS:
                #     tg_bot.send_message(chat_id=u, text=html_text, parse_mode='HTML', timeout=300)
                # self.last_tg_send = datetime.datetime.now()

                send_to = "ytopttorg@mail.ru"
                msg = MIMEMultipart()
                msg["Subject"] = Header(header_text)
                msg["From"] = settings_data['mail_login']
                msg["To"] = send_to

                msg.attach(MIMEText(html_text, 'html'))

                s = smtplib.SMTP("smtp.yandex.ru", 587, timeout=100)
                s.starttls()
                s.login(settings_data['mail_login'], settings_data['mail_imap_password'])
                s.sendmail(msg["From"], msg["To"], msg.as_string())
                s.quit()

                sess.execute(update(AppSettings).where(AppSettings.param=='last_tg_price_send').values(var=cur_time.strftime("%Y-%m-%d %H:%M:%S")))
                self.log.add(LOG_ID, f"Уведомление отправлено", f"<span style='color:{colors.green_log_color};'>Уведомление отправлено</span>  ")
                sess.commit()

        except Exception as tg_ex:
            ex_text = traceback.format_exc()
            self.log.error(LOG_ID, "ERROR:", ex_text)

    def create_price(self, id):
        start_time = datetime.datetime.now()
        cur_time = datetime.datetime.now()
        self.color = [random.randrange(0, 360), random.randrange(55, 100), 90]

        inspct = inspect(engine)
        if inspct.has_table(self.FinalPriceTmp.__tablename__):
            self.FinalPriceTmp.__table__.drop(engine)
        if inspct.has_table(self.FinalComparePriceTmp.__tablename__):
            self.FinalComparePriceTmp.__table__.drop(engine)

        # self.BaseTmp.metadata.create_all(engine)
        today_dt = datetime.datetime.now()
        time_part_name = f"{today_dt.strftime('%Y_%m_%d')}"
        table_is_exists = inspct.has_table(f"fph_{time_part_name}")

        # print(inspct.has_table('fphd_2026_04_06'))
        # print(inspct.has_table('fphd_2026_04_05'))
        # with session() as sess:
        #     res = sess.execute(text("SELECT inhrelid::regclass FROM pg_inherits WHERE inhparent = 'final_price_history'::regclass;")).scalars().all()
        #     for t in res:
        #         dt = datetime.datetime.strptime(str(t)[-10:], '%Y_%m_%d')
        #         print(dt)
        #         if dt < datetime.datetime.now() - datetime.timedelta(days=1):
        #         # if dt > datetime.datetime.now():
        #             sess.execute(text(f"drop table {t};"))
        #             print('del')
        #
        #     sess.commit()
        # return
        # with engine.begin() as conn:
        self.BaseTmp.metadata.create_all(engine)

        with session() as sess:
            sess.execute(text(f"ALTER TABLE {self.FinalPriceTmp.__tablename__} SET (autovacuum_enabled = false);"))
            sess.execute(text(f"ALTER TABLE {self.FinalComparePriceTmp.__tablename__} SET (autovacuum_enabled = false);"))

            if not table_is_exists:
                sess.execute(text(f"create table IF NOT EXISTS fph_{time_part_name} partition of final_price_history "
                         f"for values from ('{today_dt.date()}') to ('{today_dt.date() + datetime.timedelta(days=1)}')"))
                sess.execute(text(f"create table IF NOT EXISTS fphd_{time_part_name} partition of final_price_history_del "
                                  f"for values from ('{today_dt.date()}') to ('{today_dt.date() + datetime.timedelta(days=1)}')"))
            sess.commit()

            self.price_settings = sess.execute(select(BuyersForm).where(and_(BuyersForm.id == id,
                                                                             func.upper(BuyersForm.included)=='ДА'))).scalar()
            self.add_log(self.price_settings.buyer_price_code,f" ...")
            self.UpdatePriceStatusTableSignal.emit(self.therad_id, f'{self.price_settings.buyer_price_code}',
                                                   'Загрузка, фильтрация по поставщикам/брендам ...', True)

            # allow_brands = sess.execute(
            #     select(Brands_3.correct, Brands_3.short_name).where(Brands_3.zp_brands_setting == self.price_settings.zp_brands_setting)).all()
            brands_check = sess.execute(select(CrossBrandTypeMarkupPct.customer_price_code).where(CrossBrandTypeMarkupPct.customer_price_code==
                                                                                                  self.price_settings.buyer_price_code)).all()
            if not brands_check:
                self.add_log(self.price_settings.buyer_price_code,f"Не указаны бренды")
                sess.query(PriceSendTime).where(
                    PriceSendTime.price_code == self.price_settings.buyer_price_code).delete()
                sess.add(PriceSendTime(price_code=self.price_settings.buyer_price_code,
                                  send_time=datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                                  info_msg='Не указаны бренды'))
                sess.commit()
                return

            self.now_dt = datetime.datetime.now().strftime('%Y.%m.%d %H:%M:%S')
            allow_prices = self.get_allow_prises(sess)
            # TotalPrice_2.code_pb_p, TotalPrice_2.markup_os, TotalPrice_2.put_away_zp
            cols_for_price = [TotalPrice_2.key1_s, TotalPrice_2.article_s, TotalPrice_2.brand_s, TotalPrice_2.name_s,
                              TotalPrice_2.count_s, TotalPrice_2.price_s, TotalPrice_2.currency_s, TotalPrice_2.mult_s,
                              TotalPrice_2.notice_s, TotalPrice_2._01article_comp, TotalPrice_2._01article, TotalPrice_2._02brand,
                              TotalPrice_2._03name,TotalPrice_2._04count, TotalPrice_2._05price, TotalPrice_2.clear_price,
                              TotalPrice_2._05price_plus, TotalPrice_2._06mult_new, TotalPrice_2._07supplier_code,
                              TotalPrice_2._09code_supl_goods, TotalPrice_2.alternative_article, TotalPrice_2._13grad,
                              TotalPrice_2._14brand_filled_in, TotalPrice_2._15code_optt, TotalPrice_2._17code_unique,
                              TotalPrice_2.delay, TotalPrice_2.sell_for_OS, TotalPrice_2.markup_R,
                              TotalPrice_2.markup_pb, TotalPrice_2.min_markup, TotalPrice_2.min_wholesale_markup,
                              TotalPrice_2.grad_step, TotalPrice_2.wh_step, TotalPrice_2.access_pp, TotalPrice_2.offers_wh,
                              TotalPrice_2.price_b, TotalPrice_2.count, TotalPrice_2.mult_less, TotalPrice_2.buy_count,
                              TotalPrice_2.unload_percent, TotalPrice_2.min_price, TotalPrice_2.to_price, TotalPrice_2.tnved,
                              TotalPrice_2.okpd2, TotalPrice_2.ref]
            cols_for_price = {i: i.__dict__['name'] for i in cols_for_price}
            price = select(TotalPrice_2._03name, TotalPrice_2.count, *cols_for_price.keys()).where(TotalPrice_2._07supplier_code.in_(allow_prices))
            sess.execute(insert(self.FinalPriceTmp).from_select(['_03name_old', 'count_old', *cols_for_price.values()], price))

            total_prices_result = dict()
            price_count = sess.execute(select(self.FinalPriceTmp._07supplier_code, func.count(self.FinalPriceTmp.id).label('cnt')).
                                       group_by(self.FinalPriceTmp._07supplier_code).order_by(self.FinalPriceTmp._07supplier_code))
            for p, c in price_count:
                total_prices_result[p] = c
            self.add_log(self.price_settings.buyer_price_code, f"{total_prices_result}")
            # del_put_away_zp = sess.query(self.FinalPriceTmp).where(and_(self.FinalPriceTmp.put_away_zp!=None, self.FinalPriceTmp.put_away_zp.like(f"%{self.price_settings.zp_brands_setting}%")))
            # del_put_away_zp

            # cnt = self.add_dels_in_history(sess, or_(self.FinalPriceTmp.put_away_zp == 'все',
            #         self.FinalPriceTmp.put_away_zp.like(f"%{self.price_settings.zp_brands_setting}%")), 'УбратьЗП')
            # if cnt:
            #     self.add_log(self.price_settings.buyer_price_code, f"Удалено: {cnt} (УбратьЗП)")


            self.delete_exceptions(sess)
            count_after_first_filter = sess.execute(func.count(self.FinalPriceTmp.id)).scalar()

            self.add_log(self.price_settings.buyer_price_code, f"Кол-во строк после первого фильтра: {count_after_first_filter}",
                         cur_time)
            self.UpdatePriceStatusTableSignal.emit(self.therad_id, f'{self.price_settings.buyer_price_code}',
                                                   'Расчёт цены и количества ...', False)

            cur_time = datetime.datetime.now()

            #self.set_lot(sess)

            self.update_count(sess)

            self.brand_filter(sess)

            self.update_price(sess)

            self.add_log(self.price_settings.buyer_price_code, f"Расчёт цены и количества", cur_time)
            self.UpdatePriceStatusTableSignal.emit(self.therad_id, f'{self.price_settings.buyer_price_code}',
                                                   'Удаление дублей ...', False)

            cur_time = datetime.datetime.now()
            self.del_duples(sess)
            self.add_log(self.price_settings.buyer_price_code, f"Удаление дублей", cur_time)
            self.UpdatePriceStatusTableSignal.emit(self.therad_id, f'{self.price_settings.buyer_price_code}',
                                                   'Удаление ЦенаБ, макс. снижение цены ...', False)

            cur_time = datetime.datetime.now()

            # self.price_check(sess)
            self.set_direct_markup(sess)

            self.set_lot(sess)

            self.del_price_below_zero(sess)

            self.del_over_price_b(sess)

            self.del_over_price(sess)

            # self.set_rating(sess)
            self.create_dupls(sess)
            self.add_log(self.price_settings.buyer_price_code, f"Удаление ЦенаБ, макс. снижение цены", cur_time)
            self.UpdatePriceStatusTableSignal.emit(self.therad_id, f'{self.price_settings.buyer_price_code}',
                                                   'Создание csv ...', False)

            cur_time = datetime.datetime.now()
            if 'csv' in self.price_settings.file_extension or 'zip' in self.price_settings.file_extension:
                self.file_name = f"{str(self.price_settings.file_name).replace('.xlsx', '')}.csv"
                self.create_csv(sess)
            if 'xls' in self.price_settings.file_extension:
                self.file_name = f"{str(self.price_settings.file_name).replace('.xlsx', '')}.xls"
                self.create_csv(sess, format='xls')

            self.create_price_for_compare(sess)

            self.add_log(self.price_settings.buyer_price_code, f"csv создан", cur_time)

            self.UpdatePriceStatusTableSignal.emit(self.therad_id, f'{self.price_settings.buyer_price_code}',
                                                   'Отправка, сохранение прайса в истории ...', False)

            total_rows = sess.execute(func.count(self.FinalPriceTmp.id)).scalar()
            log_msg = f"Итоговое кол-во строк: {total_rows}"
            if self.price_settings.max_rows:
                log_msg += f". Лимит: {self.price_settings.max_rows}"
            self.add_log(self.price_settings.buyer_price_code, log_msg)

            cur_time = datetime.datetime.now()
            # is_sended = False
            self.send_time = sess.execute(select(PriceSendTime.send_time).where(PriceSendTime.price_code==self.price_settings.buyer_price_code)).scalar()
            recent_send = False
            if self.send_time:
                if (datetime.datetime.now()-self.send_time) < datetime.timedelta(minutes=25):
                    recent_send = True

            self.new_info_msg = None
            self.new_send_time = None
            if total_rows == 0:
                self.add_log(self.price_settings.buyer_price_code, "Итоговое кол-во 0, не отправлен")
                self.new_info_msg = 'Итоговое кол-во 0, не отправлен'
            else:
                if self.need_to_send and str(self.price_settings.for_send).upper() == 'ДА' and not recent_send:
                    if self.send_mail():
                        last_supplier_price_updates = select(PriceReport.price_code, PriceReport.db_added)
                        sess.execute(update(self.FinalPriceTmp).where(self.FinalPriceTmp._07supplier_code == last_supplier_price_updates.c.price_code).
                                     values(supplier_update_time=last_supplier_price_updates.c.db_added))
                if self.need_to_send and not recent_send:
                    if self.price_settings.price_site == r'https://autopiter.ru/account/supplier/price-lists':
                        if self.load_price_autopiter():
                            last_supplier_price_updates = select(PriceReport.price_code, PriceReport.db_added)
                            sess.execute(update(self.FinalPriceTmp).where(
                                self.FinalPriceTmp._07supplier_code == last_supplier_price_updates.c.price_code).
                                         values(supplier_update_time=last_supplier_price_updates.c.db_added))
                        else:
                            self.add_log(self.price_settings.buyer_price_code, "Не удалось загрузить на сайт")
                            self.new_info_msg = 'Не удалось загрузить на сайт'

                    elif self.price_settings.price_site == r'suppliers-ftp.avtoto.ru':
                        if self.load_price_avtoto():
                            last_supplier_price_updates = select(PriceReport.price_code, PriceReport.db_added)
                            sess.execute(update(self.FinalPriceTmp).where(
                                self.FinalPriceTmp._07supplier_code == last_supplier_price_updates.c.price_code).
                                         values(supplier_update_time=last_supplier_price_updates.c.db_added))
                        else:
                            self.add_log(self.price_settings.buyer_price_code, "Не удалось загрузить на сайт")
                            self.new_info_msg = 'Не удалось загрузить на сайт'


            cols_for_price = [self.FinalPriceTmp.key1_s, self.FinalPriceTmp.article_s, self.FinalPriceTmp.brand_s, self.FinalPriceTmp.name_s,
                              self.FinalPriceTmp.count_s, self.FinalPriceTmp.price_s, self.FinalPriceTmp.currency_s, self.FinalPriceTmp.mult_s,
                              self.FinalPriceTmp.notice_s, self.FinalPriceTmp._01article_comp, self.FinalPriceTmp._01article, self.FinalPriceTmp._02brand,
                              self.FinalPriceTmp.brand, self.FinalPriceTmp._03name_old, self.FinalPriceTmp._03name, self.FinalPriceTmp._04count,
                              self.FinalPriceTmp._05price, self.FinalPriceTmp._05price_plus, self.FinalPriceTmp._06mult_new, self.FinalPriceTmp._07supplier_code,
                              self.FinalPriceTmp.alternative_article, self.FinalPriceTmp._14brand_filled_in,
                              self.FinalPriceTmp._15code_optt, self.FinalPriceTmp._17code_unique, self.FinalPriceTmp.count_old,
                              self.FinalPriceTmp.count, self.FinalPriceTmp.price, self.FinalPriceTmp.supplier_update_time, self.FinalPriceTmp.tnved,
                              self.FinalPriceTmp.tnved, self.FinalPriceTmp.price_formula]
            cols_for_price = {i: i.__dict__['name'] for i in cols_for_price}

            if self.new_send_time is not None:
                send_time_val = f"'{datetime.datetime.now().strftime('%Y.%m.%d %H:%M:%S')}'"
            elif self.send_time is not None:
                send_time_val = f"'{self.send_time}'"
            else:
                send_time_val = "NULL"

            # now_dt = f"'{datetime.datetime.now().strftime('%Y.%m.%d %H:%M:%S')}'"
            price = select(literal_column(f"'{self.price_settings.buyer_price_code}'"),
                           literal_column(f"'{self.now_dt}'"), *cols_for_price.keys()) # send_time_val
            sess.execute(insert(FinalPriceHistory).from_select(['price_code', 'send_time', *cols_for_price.values()], price))

            price_count = sess.execute(
                select(self.FinalPriceTmp._07supplier_code, func.count(self.FinalPriceTmp.id).label('cnt')).group_by(
                    self.FinalPriceTmp._07supplier_code))

            prices_count_msg = ''
            new_total_prices_result = dict()
            for p, c in price_count:
                new_total_prices_result[p] = c

            for k in total_prices_result:
                prices_count_msg += f"{k} {total_prices_result[k]}/{new_total_prices_result.get(k, 0)}; "

            if prices_count_msg: prices_count_msg = prices_count_msg[:-1]

            count_for_report = self.price_settings.max_rows if self.price_settings.max_rows > total_rows else total_rows

            sess.query(PriceSendTime).where(PriceSendTime.price_code==self.price_settings.buyer_price_code).delete()
            # now_dt = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            sess.add(PriceSendTime(price_code=self.price_settings.buyer_price_code,
                                   update_time=self.now_dt, send_time=None if send_time_val == "NULL" else send_time_val,
                                   info_msg=self.new_info_msg if self.new_info_msg else 'Ок',
                                   count=count_for_report, count_after_filter=count_after_first_filter,
                                   del_price_b=self.del_price_b, exception_words_del=self.exception_words_del,
                                   count_mult_del=self.count_mult_del, correct_brands_del=self.correct_brands_del,
                                   price_del=self.price_del, dup_del=self.dup_del, price_compare_del=self.price_compare_del,
                                   prices_count=prices_count_msg, unused_prices=self.unused_prices))
            sess.add(PriceSendTimeHistory(price_code=self.price_settings.buyer_price_code,
                                   update_time=self.now_dt, send_time=None if send_time_val == "NULL" else send_time_val,
                                   info_msg=self.new_info_msg if self.new_info_msg else 'Ок',
                                   count=count_for_report, count_after_filter=count_after_first_filter,
                                   del_price_b=self.del_price_b, exception_words_del=self.exception_words_del,
                                   count_mult_del=self.count_mult_del, correct_brands_del=self.correct_brands_del,
                                   price_del=self.price_del, dup_del=self.dup_del, price_compare_del=self.price_compare_del,
                                   prices_count=prices_count_msg, unused_prices=self.unused_prices))

            # sess.query(self.FinalPriceTmp).delete()
            sess.commit()
            # if is_sended:
            self.add_log(self.price_settings.buyer_price_code, f"Отправка, сохранение прайса в истории", cur_time)

            total_price_calc_time = str(datetime.datetime.now() - start_time)[:7]
            self.log.add(LOG_ID,
                         f"+ {self.price_settings.buyer_price_code} готов! ({self.cur_file_count + 1}/{self.total_file_count}) [{total_price_calc_time}]",
                         f"<span style='color:{colors.green_log_color};font-weight:bold;'>✔</span> "
                         f"<span style='background-color:hsl({self.color[0]}, {self.color[1]}%, {self.color[2]}%);'>"
                         f"{self.price_settings.buyer_price_code}</span> готов! ({self.cur_file_count + 1}/{self.total_file_count}) [{total_price_calc_time}]")

        self.FinalPriceTmp.__table__.drop(engine)
        self.FinalComparePriceTmp.__table__.drop(engine)


    def add_dels_in_history(self, sess, condition, reason):
        # cols_for_del_history = [self.FinalPriceTmp.key1_s, self.FinalPriceTmp.article_s, self.FinalPriceTmp.brand_s, self.FinalPriceTmp.name_s,
        #                   self.FinalPriceTmp.count_s, self.FinalPriceTmp.price_s, self.FinalPriceTmp.currency_s, self.FinalPriceTmp.mult_s,
        #                   self.FinalPriceTmp.notice_s, self.FinalPriceTmp._01article_comp, self.FinalPriceTmp._01article, self.FinalPriceTmp._02brand,
        #                   self.FinalPriceTmp.brand, self.FinalPriceTmp._03name_old, self.FinalPriceTmp._03name, self.FinalPriceTmp._04count, self.FinalPriceTmp._05price,
        #                   self.FinalPriceTmp._05price_plus, self.FinalPriceTmp._06mult_new, self.FinalPriceTmp._07supplier_code,
        #                   self.FinalPriceTmp.alternative_article, self.FinalPriceTmp._14brand_filled_in, self.FinalPriceTmp._15code_optt,
        #                   self.FinalPriceTmp._17code_unique, self.FinalPriceTmp.count_old, self.FinalPriceTmp.count, self.FinalPriceTmp.price,
        #                   self.FinalPriceTmp.supplier_update_time, self.FinalPriceTmp.tnved, self.FinalPriceTmp.okpd2]
        #
        # price = select(literal_column(f"'{reason}'"),
        #                literal_column(f"'{self.price_settings.buyer_price_code}'"),
        #                literal_column(f"'{self.now_dt}'"), *cols_for_del_history).where(condition)
        # cnt = sess.execute(insert(FinalPriceHistoryDel).from_select(['reason', 'price_code', 'send_time', *cols_for_del_history], price)).rowcount
        # return cnt

        cols_for_del_history = [self.FinalPriceTmp.key1_s, self.FinalPriceTmp.article_s, self.FinalPriceTmp.brand_s, self.FinalPriceTmp.name_s,
                                self.FinalPriceTmp.count_s, self.FinalPriceTmp.price_s, self.FinalPriceTmp.currency_s, self.FinalPriceTmp.mult_s,
                                self.FinalPriceTmp.notice_s, self.FinalPriceTmp._01article_comp, self.FinalPriceTmp._01article,
                                self.FinalPriceTmp._02brand, self.FinalPriceTmp.brand, self.FinalPriceTmp._03name_old,
                                self.FinalPriceTmp._03name, self.FinalPriceTmp._04count, self.FinalPriceTmp._05price,
                                self.FinalPriceTmp._05price_plus, self.FinalPriceTmp._06mult_new, self.FinalPriceTmp._07supplier_code,
                                self.FinalPriceTmp.alternative_article, self.FinalPriceTmp._14brand_filled_in,
                                self.FinalPriceTmp._15code_optt, self.FinalPriceTmp._17code_unique, self.FinalPriceTmp.count_old,
                                self.FinalPriceTmp.count, self.FinalPriceTmp.price, self.FinalPriceTmp.supplier_update_time,
                                self.FinalPriceTmp.tnved, self.FinalPriceTmp.okpd2, self.FinalPriceTmp.ref, self.FinalPriceTmp.price_formula, ]
        raw_name_cols_for_del_history = [c.__dict__['name'] for c in cols_for_del_history]

        del_positions = delete(self.FinalPriceTmp).where(condition).returning(*cols_for_del_history).cte()

        selected_rows = select(literal_column(f"'{reason}'"),
                               literal_column(f"'{self.price_settings.buyer_price_code}'"),
                               literal_column(f"'{self.now_dt}'"), del_positions)
        cnt = sess.execute(insert(FinalPriceHistoryDel).from_select(
            ['reason', 'price_code', 'send_time', *raw_name_cols_for_del_history],
            selected_rows)).rowcount
        return cnt


    def get_allow_prises(self, sess):
        all_prices = set(sess.execute(select(Data07.setting)).scalars().all())
        allow_prices = set(sess.execute(select(Data07.setting).where(and_(Data07.access_pp.like(f"%{self.price_settings.buyer_price_code}%")),
                             SupplierPriceSettings.price_code==Data07.setting, func.upper(SupplierPriceSettings.works)=='ДА', func.upper(SupplierPriceSettings.calculate)=='ДА',
                                                                     PriceReport.price_code==Data07.setting, PriceReport.info_message2=='Ок',
                                                                     Data07.to_price==self.price_settings.period)).scalars().all())
        weekday = WEEKDAYS[datetime.datetime.now().weekday()]

        allow_prices_wd_settings = sess.execute(select(SuppliersForm.setting, SuppliersForm.days).
                                                where(SuppliersForm.days.like(f"%{weekday}%"))).all()

        allow_prices_wd = set()
        for price in allow_prices_wd_settings:
            # print(price.setting, price.days)
            if datetime_check(weekday, price.days):
                allow_prices_wd.add(price.setting)

        # self.add_log(self.price_settings.buyer_price_code, f"{allow_prices_wd=}")
        allow_prices = allow_prices & allow_prices_wd

        # self.add_log(self.price_settings.buyer_price_code, f"{allow_prices=}")
        # self.add_log(self.price_settings.buyer_price_code, f"Не прошли: {all_prices-allow_prices}")
        self.unused_prices = ', '.join([str(i) for i in (all_prices-allow_prices)])


        return select(Data07.setting).where(Data07.setting.in_(allow_prices))

    def delete_exceptions(self, sess):
        cols = {"03Наименование": self.FinalPriceTmp._03name, "15КодТутОптТорг": self.FinalPriceTmp._15code_optt, }
        conditions = {"Начинается с": lambda col, x: col.ilike(f"{x}%"),  # '^{}'], startswith
                      "Содержит": lambda col, x: col.ilike(f"%{x}%"),  # '{}'],
                      "Не содержит": lambda col, x: not_(col.contains(x)),  # '{}'],
                      "Заканчивается на": lambda col, x: col.ilike(f"%{x}"),  # '{}$'], endswith
                      "Не начинается с": lambda col, x: col.not_ilike(f"%{x}"),
                      "Равно": lambda col, x: func.upper(col) == x,
                      # "Не равно": lambda col, x: func.upper(col) != x,
                      }
        exceptions = sess.execute(
            select(PriceException).where(or_(PriceException.deny.like(f"%{self.price_settings.buyer_code}"),
                                              func.lower(PriceException.deny) == "всем"))).scalars().all()

        for e in exceptions:
            # print(e.text, e.condition)
            condition = conditions.get(e.condition, None)
            col = cols.get(e.find, None)
            if condition and col:
                if e.price_code:
                    sess.execute(update(self.FinalPriceTmp).where(and_(self.FinalPriceTmp._07supplier_code==e.price_code, condition(col, e.text))).
                                 values(mult_less='0'))
                else:
                    sess.execute(update(self.FinalPriceTmp).where(condition(col, e.text)).values(mult_less='0'))


        # self.exception_words_del = self.add_dels_in_history(sess, (self.FinalPriceTmp.mult_less != None), 'Слова исключения')
        # if self.exception_words_del:
        #     sess.query(self.FinalPriceTmp).where(self.FinalPriceTmp.mult_less != None).delete()
        #     self.add_log(self.price_settings.buyer_price_code, f"Удалено: {self.exception_words_del} (Слова исключения)")
        self.exception_words_del = self.add_dels_in_history(sess, self.FinalPriceTmp.mult_less != None, 'Слова исключения')
        if self.exception_words_del:
            self.add_log(self.price_settings.buyer_price_code, f"Удалено: {self.exception_words_del} (Слова исключения)")

    def set_lot(self, sess):
        cur_dt = datetime.datetime.now()
        # с утра пятницы до утра понедельника
        if (cur_dt.weekday() in (5, 6) or cur_dt.date() in holidays.RU(years=datetime.datetime.now().year) or
                (cur_dt.weekday() == 4 and cur_dt.hour >= 8) or (cur_dt.weekday() == 0 and cur_dt.hour < 8)):
            self.add_log(self.price_settings.buyer_price_code, f"Учитывается supplier_weekend_min_lot_int")
            # max_lot = sess.execute(select(func.greatest(SuppliersForm.supplier_min_lot_int, SuppliersForm.supplier_weekend_min_lot_int)).
            #     where(SuppliersForm.setting == tbl._07supplier_code)).scalar()
            max_lot = func.greatest(SuppliersForm.supplier_min_lot_int, SuppliersForm.supplier_weekend_min_lot_int)

            mult_conds = [
                # (max_lot == 0, self.FinalPriceTmp._06mult_new),
                (and_(max_lot > self.FinalPriceTmp.price * self.FinalPriceTmp._04count,
                      self.FinalPriceTmp._04count > 0), self.FinalPriceTmp._04count)
            ]
            sess.execute(update(self.FinalPriceTmp).where(SuppliersForm.setting == self.FinalPriceTmp._07supplier_code
                                                    ).values(_06mult_new=case(*mult_conds, else_=func.ceil(
                func.greatest(self.FinalPriceTmp._06mult_new, max_lot / self.FinalPriceTmp.price)))))

            # 2 step
            m_count = sess.execute(
                update(self.FinalPriceTmp).where(and_(SuppliersForm.setting == self.FinalPriceTmp._07supplier_code,
                                                self.FinalPriceTmp._06mult_new * self.FinalPriceTmp.price < max_lot,
                                                self.FinalPriceTmp.price * self.FinalPriceTmp._04count >= max_lot,
                                                func.ceil(max_lot / self.FinalPriceTmp.price) >= 1)).
                values(_06mult_new=func.ceil(max_lot / self.FinalPriceTmp.price))).rowcount

            price_cond = [
                (max_lot / self.FinalPriceTmp._06mult_new >= self.FinalPriceTmp.price,
                 max_lot / self.FinalPriceTmp._06mult_new),
            ]
            p_count = sess.execute(
                update(self.FinalPriceTmp).where(and_(SuppliersForm.setting == self.FinalPriceTmp._07supplier_code,
                                                self.FinalPriceTmp._06mult_new * self.FinalPriceTmp.price < max_lot))
                .values(price=case(*price_cond, else_=max_lot), price_formula=self.FinalPriceTmp.price_formula + 'weekend_min_lot ')).rowcount

        else:
            # max_lot = sess.execute(
            #     select(SuppliersForm.supplier_min_lot_int).where(SuppliersForm.setting == tbl._07supplier_code)).scalar()
            mult_conds = [
                (SuppliersForm.supplier_min_lot_int == 0, self.FinalPriceTmp._06mult_new),
                (and_(SuppliersForm.supplier_min_lot_int > self.FinalPriceTmp.price * self.FinalPriceTmp._04count,
                      self.FinalPriceTmp._04count > 0), self.FinalPriceTmp._04count)
            ]

            sess.execute(update(self.FinalPriceTmp).where(SuppliersForm.setting == self.FinalPriceTmp._07supplier_code
                                                    ).values(_06mult_new=case(*mult_conds, else_=func.ceil(
                func.greatest(self.FinalPriceTmp._06mult_new, SuppliersForm.supplier_min_lot_int / self.FinalPriceTmp.price)))))

            # 2 step
            m_count = sess.execute(
                update(self.FinalPriceTmp).where(and_(SuppliersForm.setting == self.FinalPriceTmp._07supplier_code,
                                                self.FinalPriceTmp._06mult_new * self.FinalPriceTmp.price < SuppliersForm.supplier_min_lot_int,
                                                self.FinalPriceTmp.price * self.FinalPriceTmp._04count >= SuppliersForm.supplier_min_lot_int,
                                                func.ceil(
                                                    SuppliersForm.supplier_min_lot_int / self.FinalPriceTmp.price) >= 1)).
                values(_06mult_new=func.ceil(SuppliersForm.supplier_min_lot_int / self.FinalPriceTmp.price))).rowcount

            price_cond = [
                (SuppliersForm.supplier_min_lot_int / self.FinalPriceTmp._06mult_new >= self.FinalPriceTmp.price,
                 SuppliersForm.supplier_min_lot_int / self.FinalPriceTmp._06mult_new),
            ]
            # # SupplierPriceSettings.price_code == TotalPrice_2._07supplier_code,
            p_count = sess.execute(
                update(self.FinalPriceTmp).where(and_(SuppliersForm.setting == self.FinalPriceTmp._07supplier_code,
                                                self.FinalPriceTmp._06mult_new * self.FinalPriceTmp.price < SuppliersForm.supplier_min_lot_int))
                .values(price=case(*price_cond, else_=SuppliersForm.supplier_min_lot_int), price_formula=self.FinalPriceTmp.price_formula + 'min_lot ')).rowcount

        # return m_count, p_count

        if p_count or m_count:
            self.add_log(self.price_settings.buyer_price_code, f"Корректировка под supplier_min_lot_int: "
                           f"{m_count} (кратность), {p_count} (цена) [{str(datetime.datetime.now() - cur_dt)[:7]}]", )

    def update_count(self, sess):
        self.count_mult_del = 0
        # расчёт кол-ва
        if self.price_settings.us_above is not None:
            # ШтР
            sess.execute(update(self.FinalPriceTmp).where(and_(self.FinalPriceTmp._09code_supl_goods==Data09.code_09,
                                                               Data09.reserve_count > 0)
                                                          ).values(count=self.FinalPriceTmp.count - Data09.reserve_count))


            sess.execute(update(self.FinalPriceTmp).where(and_(self.FinalPriceTmp.unload_percent < self.price_settings.us_above, self.FinalPriceTmp.unload_percent != 1)).
                         values(count=func.floor(self.FinalPriceTmp.count * (1 - (self.price_settings.us_above - self.FinalPriceTmp.unload_percent)))))

            self.count_mult_del = self.add_dels_in_history(sess, or_(self.FinalPriceTmp.count < 1, self.FinalPriceTmp._06mult_new > self.FinalPriceTmp.count), 'Кол-во или кратность')
            if self.count_mult_del:
                self.add_log(self.price_settings.buyer_price_code, f"Удалено: {self.count_mult_del} (Кол-во или кратность)")

    def brand_filter(self, sess):
        # allow_brands = select(CrossBrandTypeMarkupPct.supplier_price_code, CrossBrandTypeMarkupPct.normalized_brand).where(
        #     self.price_settings.buyer_price_code==CrossBrandTypeMarkupPct.customer_price_code)
        allow_brands = sess.query(CrossBrandTypeMarkupPct).where(and_(self.price_settings.buyer_price_code == CrossBrandTypeMarkupPct.customer_price_code,
                                                                  self.FinalPriceTmp._07supplier_code==CrossBrandTypeMarkupPct.supplier_price_code,
                                                                  self.FinalPriceTmp._14brand_filled_in == CrossBrandTypeMarkupPct.normalized_brand))

        # self.correct_brands_del = self.add_dels_in_history(sess, (~allow_brands.exists()), 'Правильные бренды')
        #
        # # print(self.correct_brands_del)
        # if self.correct_brands_del:
        #    # sess.query(self.FinalPriceTmp).where(self.FinalPriceTmp._14brand_filled_in.not_in(allow_brands_set)).delete()
        #     sess.query(self.FinalPriceTmp).where(~allow_brands.exists()).delete()
        #     self.add_log(self.price_settings.buyer_price_code, f"Удалено: {self.correct_brands_del} (Правильные бренды)")

        self.correct_brands_del = self.add_dels_in_history(sess, ~allow_brands.exists(),'Правильные бренды')
        if self.correct_brands_del:
            self.add_log(self.price_settings.buyer_price_code, f"Удалено: {self.correct_brands_del} (Правильные бренды)")


        sess.execute(update(self.FinalPriceTmp).where(and_(self.price_settings.buyer_price_code == CrossBrandTypeMarkupPct.customer_price_code,
                            self.FinalPriceTmp._07supplier_code==CrossBrandTypeMarkupPct.supplier_price_code,
                            self.FinalPriceTmp._14brand_filled_in == CrossBrandTypeMarkupPct.normalized_brand)).
                     values(brand=CrossBrandTypeMarkupPct.customer_brand))

        # _03name = case((CrossBrandTypeMarkupPct.short_name == 'ДА', self.FinalPriceTmp._18short_name),
        #                else_=self.FinalPriceTmp._03name)

    def update_price(self, sess):
        # БЕЗ ОТБОРА ПО БРЕНДАМ?? САМО ОТБЕРЁТСЯ ПО ЦЕНЕ = 0
        # conditions = [(and_(self.FinalPriceTmp.offers_wh > 1, CrossBrandTypeMarkupPct.customer_price_code==self.price_settings.buyer_price_code,
        #                     CrossBrandTypeMarkupPct.supplier_price_code==self.FinalPriceTmp._07supplier_code,
        #                     CrossBrandTypeMarkupPct.normalized_brand==self.FinalPriceTmp._14brand_filled_in),
        #                self.FinalPriceTmp._05price_plus * (1 + func.greatest(CrossBrandTypeMarkupPct.floor_markup_pct, (CrossBrandTypeMarkupPct.opt_starting_markup_pct +
        #                                                                    (CrossBrandTypeMarkupPct.opt_grad_step_pct * self.FinalPriceTmp.grad_step))))),
        #                (and_(self.FinalPriceTmp.offers_wh < 2,
        #                     CrossBrandTypeMarkupPct.customer_price_code == self.price_settings.buyer_price_code,
        #                     CrossBrandTypeMarkupPct.supplier_price_code == self.FinalPriceTmp._07supplier_code,
        #                     CrossBrandTypeMarkupPct.normalized_brand == self.FinalPriceTmp._14brand_filled_in),
        #                self.FinalPriceTmp._05price_plus * (1 + func.greatest(CrossBrandTypeMarkupPct.floor_markup_pct,
        #                         (CrossBrandTypeMarkupPct.unique_starting_markup_pct +
        #                          (CrossBrandTypeMarkupPct.unique_grad_step_pct * self.FinalPriceTmp.grad_step))))),]
        #
        # sess.execute(update(self.FinalPriceTmp).where().values(price=case(*conditions)))
        # print('start')
        # nt = datetime.datetime.now()

        # Определяем базовую наценку в зависимости от количества оптовых предложений:
        # Если Предложений_опт > 1:
        # базовая_наценка = max(floor_markup_pct, opt_starting_markup_pct + opt_grad_step_pct × Шаг_градации)
        # Если Предложений_опт ≤ 1:
        # базовая_наценка = max(floor_markup_pct, unique_starting_markup_pct + unique_grad_step_pct × Шаг_градации)
        # Определяем дополнительную наценку:
        # Если 15КодТутОтпТопр равно PrevDynamicParts.code_optт, то дополнительная наценка = PrevDynamicParts.parts_markup_pct
        # Иначе дополнительная наценка = 0
        # Итоговая цена:
        # text
        # Цена = Ø5price_plus + базовая_наценка + дополнительная_наценка

        sess.execute(update(self.FinalPriceTmp).where(and_(CrossBrandTypeMarkupPct.customer_price_code == self.price_settings.buyer_price_code,
                            CrossBrandTypeMarkupPct.supplier_price_code == self.FinalPriceTmp._07supplier_code,
                            CrossBrandTypeMarkupPct.normalized_brand == self.FinalPriceTmp._14brand_filled_in)).values(
            direct_supplier_customer_markup_pct=CrossBrandTypeMarkupPct.direct_supplier_customer_markup_pct,
            floor_markup_pct=CrossBrandTypeMarkupPct.floor_markup_pct, opt_starting_markup_pct=CrossBrandTypeMarkupPct.opt_starting_markup_pct,
            opt_grad_step_pct=CrossBrandTypeMarkupPct.opt_grad_step_pct, unique_starting_markup_pct=CrossBrandTypeMarkupPct.unique_starting_markup_pct,
            unique_grad_step_pct=CrossBrandTypeMarkupPct.unique_grad_step_pct, customer_brand_alias=CrossBrandTypeMarkupPct.customer_brand_alias,
            customer_period_markup_pct=CrossBrandTypeMarkupPct.customer_period_markup_pct,
            supplier_customer_sales_share_pct=CrossBrandTypeMarkupPct.supplier_customer_sales_share_pct,
            customer_min_markup_pct=CrossBrandTypeMarkupPct.customer_min_markup_pct,))
        # print('ok', datetime.datetime.now() - nt)

        # and_(self.FinalPriceTmp.offers_wh > 1,
        # sess.execute(update(self.FinalPriceTmp).where(self.FinalPriceTmp._15code_optt == PrevDynamicParts.code_optt).values(
        #     price=self.FinalPriceTmp._05price_plus * (1 + func.greatest(self.FinalPriceTmp.floor_markup_pct,
        #                                                              (PrevDynamicParts.parts_markup_pct + self.FinalPriceTmp.opt_starting_markup_pct +
        #                                                                   (self.FinalPriceTmp.opt_grad_step_pct * self.FinalPriceTmp.grad_step))))
        # ))

        conditions = [(self.FinalPriceTmp.offers_wh > 1,
                       self.FinalPriceTmp._05price_plus * (1 + func.greatest(self.FinalPriceTmp.floor_markup_pct, (self.FinalPriceTmp.opt_starting_markup_pct +
                                                                           (self.FinalPriceTmp.opt_grad_step_pct * self.FinalPriceTmp.grad_step))))
                      ),
                       (self.FinalPriceTmp.offers_wh < 2,
                       self.FinalPriceTmp._05price_plus * (1 + func.greatest(self.FinalPriceTmp.floor_markup_pct,
                                (self.FinalPriceTmp.unique_starting_markup_pct +
                                 (self.FinalPriceTmp.unique_grad_step_pct * self.FinalPriceTmp.grad_step))))),]

        sess.execute(update(self.FinalPriceTmp).values(price=case(*conditions)))
        # sess.execute(update(self.FinalPriceTmp).where(self.FinalPriceTmp._15code_optt == PrevDynamicParts.code_optt).values(
        #     price=self.FinalPriceTmp._05price_plus * (1 + PrevDynamicParts.parts_markup_pct + self.FinalPriceTmp.floor_markup_pct)))

        # PrevDynamicParts.store_price_rub * (1 + self.FinalPriceTmp.customer_min_markup_pct + self.FinalPriceTmp.customer_period_markup_pct)
        next_day = datetime.datetime.now() + datetime.timedelta(days=1)  # если след. день выходной / праздник
        if next_day.weekday() in (5, 6) or next_day.date() in holidays.RU(years=datetime.datetime.now().year):
            sess.execute(update(self.FinalPriceTmp).where(and_(SuppliersForm.supplier_weekend_markup_pct > 0,
                                                               self.FinalPriceTmp._07supplier_code==SuppliersForm.setting))
                         .values(price=self.FinalPriceTmp.price*(SuppliersForm.supplier_weekend_markup_pct+1), price_formula=self.FinalPriceTmp.price_formula + 'weekend_markup '))


        # nt = datetime.datetime.now()
        # rc = sess.execute(update(self.FinalPriceTmp).where(self.FinalPriceTmp.offers_wh > 1).values(price=self.FinalPriceTmp._05price_plus * (1 + func.greatest(self.FinalPriceTmp.floor_markup_pct,
        #                                                                (self.FinalPriceTmp.opt_starting_markup_pct +
        #                                                                    (self.FinalPriceTmp.opt_grad_step_pct * self.FinalPriceTmp.grad_step)))))).rowcount
        # print('ok 2', rc, datetime.datetime.now() - nt)
        # nt = datetime.datetime.now()
        # rc = sess.execute(update(self.FinalPriceTmp).where(self.FinalPriceTmp.price==None).values(price=self.FinalPriceTmp._05price_plus * (1 + func.greatest(self.FinalPriceTmp.floor_markup_pct,
        #                         (self.FinalPriceTmp.unique_starting_markup_pct +
        #                          (self.FinalPriceTmp.unique_grad_step_pct * self.FinalPriceTmp.grad_step)))))).rowcount
        # print('ok 3', rc, datetime.datetime.now() - nt)



    def del_duples(self, sess):
        # было _15code_optt
        sess.execute(update(self.FinalPriceTmp).values(art_brand=text(f"upper(concat({self.FinalPriceTmp._01article_comp.__dict__['name']}, "
                                                                      f"{self.FinalPriceTmp.brand.__dict__['name']}))")))
        # D для всех дублей
        duples = select(self.FinalPriceTmp.art_brand).group_by(self.FinalPriceTmp.art_brand).having(func.count(self.FinalPriceTmp.id) > 1)
        sess.execute(update(self.FinalPriceTmp).where(self.FinalPriceTmp.art_brand.in_(duples)).values(mult_less='D'))

        # D1 не с мин. ценой среди D
        min_p_table = (select(self.FinalPriceTmp.art_brand, func.min(self.FinalPriceTmp.price).label('min_p')).
                       where(self.FinalPriceTmp.mult_less=='D').group_by(self.FinalPriceTmp.art_brand))
        sess.execute(update(self.FinalPriceTmp).where(and_(self.FinalPriceTmp.art_brand==min_p_table.c.art_brand,
                                                   self.FinalPriceTmp.price==min_p_table.c.min_p)).values(mult_less='D1'))

        # D2 не с макс. кол-вом среди D1
        max_c_table = (select(self.FinalPriceTmp.art_brand, func.max(self.FinalPriceTmp.count).label('max_c')).
                       where(self.FinalPriceTmp.mult_less == 'D1').group_by(self.FinalPriceTmp.art_brand))
        sess.execute(update(self.FinalPriceTmp).where(and_(self.FinalPriceTmp.art_brand==max_c_table.c.art_brand,
                                                   self.FinalPriceTmp.count==max_c_table.c.max_c)).values(mult_less='D2'))

        # D3 не с макс. id среди D2
        max_id_table = (select(self.FinalPriceTmp.art_brand, func.max(self.FinalPriceTmp.id).label('max_id')).
                        where(self.FinalPriceTmp.mult_less == 'D2').group_by(self.FinalPriceTmp.art_brand))
        sess.execute(update(self.FinalPriceTmp).where(self.FinalPriceTmp.id==max_id_table.c.max_id).values(mult_less='D3'))

        sess.execute(update(self.FinalPriceTmp).where(self.FinalPriceTmp.mult_less=='D3').values(mult_less=None))

        # self.dup_del = self.add_dels_in_history(sess, (self.FinalPriceTmp.mult_less != None),'Дубли')
        # if self.dup_del:
        #     sess.query(self.FinalPriceTmp).where(self.FinalPriceTmp.mult_less != None).delete()
        #     self.add_log(self.price_settings.buyer_price_code, f"Удалено: {self.dup_del} (Дубли)")

        self.dup_del = self.add_dels_in_history(sess, self.FinalPriceTmp.mult_less != None,'Дубли')
        if self.dup_del:
            self.add_log(self.price_settings.buyer_price_code, f"Удалено: {self.dup_del} (Дубли)")


    # def price_check(self, sess):
    #     # !! ТОЛЬКО ЕСЛИ art_brand СОЗАДЁТСЯ ДО ЭТОГО МЕТОДА !!
    #     sess.execute(update(self.FinalPriceTmp).values(art_brand_07=text(
    #         f"upper(concat({self.FinalPriceTmp.art_brand.__dict__['name']}, {self.FinalPriceTmp._07supplier_code.__dict__['name']}))")))
    #     cond = and_(SuppliersForm.setting==self.FinalPriceTmp._07supplier_code, SuppliersForm.max_price_drop_pct > 0,
    #                 self.FinalPriceTmp.art_brand_07==LastPrice.art_brand_07,
    #                 self.FinalPriceTmp.price < LastPrice.price * (1 - SuppliersForm.max_price_drop_pct))
    #     changed_rows = sess.execute(update(self.FinalPriceTmp).where(cond).values(price=LastPrice.price * (1 - SuppliersForm.max_price_drop_pct),
    #                                                                               price_formula=self.FinalPriceTmp.price_formula + 'last_price ')).rowcount
    #     lp_changed_rows = sess.execute(update(LastPrice).where(cond).values(price=LastPrice.price * (1 - SuppliersForm.max_price_drop_pct),
    #                                                                         updated_at=datetime.datetime.now().strftime("%Y.%m.%d %H:%M:%S"))).rowcount
    #     if changed_rows:
    #         self.add_log(self.price_settings.buyer_price_code, f"Строк с изменённой ценой по макс. снижению: {changed_rows}. В справочнике LP изменено: {lp_changed_rows}")
    #     # new_rows = sess.query(self.FinalPriceTmp.art_brand_07, literal_column(f"'{self.price_settings.buyer_price_code}'"),
    #     #                 self.FinalPriceTmp.price, literal_column(f"now()")
    #     #                       ).where(SuppliersForm.setting==self.FinalPriceTmp._07supplier_code,
    #     #             SuppliersForm.max_price_drop_pct > 0, LastPrice.price_code==self.price_settings.buyer_price_code,
    #     #             self.FinalPriceTmp.art_brand_07!=LastPrice.art_brand_07)


    #     old_rows = select(1).where(LastPrice.art_brand_07==self.FinalPriceTmp.art_brand_07).exists()
    #     new_rows = select(self.FinalPriceTmp.art_brand_07, self.FinalPriceTmp.price).where(and_(~old_rows,
    #                                                             SuppliersForm.setting==self.FinalPriceTmp._07supplier_code,
    #                                                             SuppliersForm.max_price_drop_pct > 0))
    #     new_rows_select = select(new_rows.c.art_brand_07, new_rows.c.price, func.now().label('updated_at'))
    #     new_rows_cnt = sess.execute(insert(LastPrice).from_select(['art_brand_07', 'price', 'updated_at'], new_rows_select)).rowcount

    #     if new_rows_cnt:
    #         self.add_log(self.price_settings.buyer_price_code, f"Новых строк в справочнике LP: {new_rows_cnt}")
        # new_prices = sess.query(LastPrice).where(LastPrice.art_brand_07==self.FinalPriceTmp.art_brand_07)
        # sess.query(LastPrice).where(new_prices.exists()).delete()
        # sess.execute(insert(LastPrice).from_select(['art_brand_07', 'price_code', 'price', 'updated_at'],
        #                                            select(self.FinalPriceTmp.art_brand_07, literal_column(f"'{self.price_settings.buyer_price_code}'"),
        #                                                   self.FinalPriceTmp.price, literal_column(f"now()"))
        #        .where(and_(SuppliersForm.setting==self.FinalPriceTmp._07supplier_code, SuppliersForm.max_price_drop_pct > 0))))


    def set_direct_markup(self, sess):
        # prev dynamic parts (в приоритете, перекрывает всё)
        # sess.execute(update(self.FinalPriceTmp).where(self.FinalPriceTmp._15code_optt == PrevDynamicParts.code_optt).values(
        #     price=func.greatest(self.FinalPriceTmp._05price_plus * (1 + self.FinalPriceTmp.floor_markup_pct),
        #                         PrevDynamicParts.store_price_rub)))
        sess.execute(update(self.FinalPriceTmp).where(self.FinalPriceTmp._15code_optt == PriceCompareCatalog._15code_optt).values(
            price=func.greatest(self.FinalPriceTmp._05price_plus * (1 + self.FinalPriceTmp.floor_markup_pct),
                                PriceCompareCatalog.price),
            price_formula='prev_dynamic_parts '))

        # direct прямая
        direct_conds = [(self.FinalPriceTmp.direct_supplier_customer_markup_pct > 0,
                         func.greatest(self.FinalPriceTmp._05price_plus * (1 + self.FinalPriceTmp.direct_supplier_customer_markup_pct),
                                                self.FinalPriceTmp._05price_plus, self.FinalPriceTmp._05price)),
                        (self.FinalPriceTmp.direct_supplier_customer_markup_pct < 0,
                         self.FinalPriceTmp._05price_plus * (1 + self.FinalPriceTmp.direct_supplier_customer_markup_pct)),]
        sess.execute(update(self.FinalPriceTmp).where(self.FinalPriceTmp.direct_supplier_customer_markup_pct!=0).values(price=case(*direct_conds), price_formula='direct '))
        # sess.execute(update(self.FinalPriceTmp).where(self.FinalPriceTmp.direct_supplier_customer_markup_pct!=0).
        #              values(price=func.greatest(self.FinalPriceTmp._05price_plus * (1 + self.FinalPriceTmp.direct_supplier_customer_markup_pct),
        #                                         self.FinalPriceTmp._05price_plus, self.FinalPriceTmp._05price),
        #                     price_formula='direct '))


    def del_price_below_zero(self, sess):
        # self.price_del = self.add_dels_in_history(sess, (or_(self.FinalPriceTmp.price <= 0, self.FinalPriceTmp.price == None)),
        #                                           'Цена меньше/равна 0')
        # if self.price_del:
        #     sess.query(self.FinalPriceTmp).where(or_(self.FinalPriceTmp.price <= 0, self.FinalPriceTmp.price == None)).delete()
        #     self.add_log(self.price_settings.buyer_price_code, f"Удалено: {self.price_del} (Цена меньше/равна 0)")

        self.price_del = self.add_dels_in_history(sess, or_(self.FinalPriceTmp.price <= 0, self.FinalPriceTmp.price == None),'Цена меньше/равна 0')
        if self.price_del:
            self.add_log(self.price_settings.buyer_price_code, f"Удалено: {self.price_del} (Цена меньше/равна 0)")

    def del_over_price_b(self, sess):
        # sess.execute(update(self.FinalPriceTmp).where(and_(self.FinalPriceTmp.price_b != None,
        #                                            self.FinalPriceTmp.price_b / self.price_settings.kb_price < self.FinalPriceTmp.price)).
        #              values(over_base_price=True))
        sess.execute(update(self.FinalPriceTmp).where(and_(self.FinalPriceTmp.price_b != None,
                                   self.FinalPriceTmp.price > self.FinalPriceTmp.price_b * (1 + self.price_settings.base_price_tolerance_pct + self.FinalPriceTmp._13grad/100))).
                     values(over_base_price=True))

        # self.del_price_b = self.add_dels_in_history(sess, (self.FinalPriceTmp.over_base_price == True), 'ЦенаБ')
        # if self.del_price_b:
        #     sess.query(self.FinalPriceTmp).where(self.FinalPriceTmp.over_base_price == True).delete()
        #     self.add_log(self.price_settings.buyer_price_code, f"Удалено: {self.del_price_b} (ЦенаБ)")

        self.del_price_b = self.add_dels_in_history(sess, self.FinalPriceTmp.over_base_price == True,'ЦенаБ')
        if self.del_price_b:
            self.add_log(self.price_settings.buyer_price_code, f"Удалено: {self.del_price_b} (ЦенаБ)")

    def del_over_price(self, sess):
        self.price_compare_del = 0
        if self.price_settings.period != 1 and self.price_settings.main_price:
            main_prices = list(map(str.strip, str(self.price_settings.main_price).split(',')))
            for p in main_prices:
                base_name = str(p).rstrip('.xlsx')
                price_path = fr"price_for_compare/{base_name}.csv"
                if os.path.exists(price_path):
                    if self.price_settings.period is None:
                        continue
                    main_price = pd.read_csv(price_path, header=0, sep=';', encoding='windows-1251',
                                             usecols=["15КодТутОптТорг", "Цена"], encoding_errors='ignore', na_filter=False)
                    main_price = main_price.rename(columns={"15КодТутОптТорг": self.FinalComparePriceTmp._15code_optt.__dict__['name'],
                                                            "Цена": self.FinalComparePriceTmp.price.__dict__['name']})
                    main_price['price'] = main_price['price'].str.replace(',', '.')
                    main_price.to_sql(name=self.FinalComparePriceTmp.__tablename__, con=sess.connection(), if_exists='append',
                                      index=False)
                    sess.commit()

                    sess.execute(update(self.FinalPriceTmp).where(and_(self.FinalPriceTmp._15code_optt == self.FinalComparePriceTmp._15code_optt,
                                                               self.FinalPriceTmp.price >= self.FinalComparePriceTmp.price)).
                                 values(over_base_price=True))
                    # new_del = self.add_dels_in_history(sess, (self.FinalPriceTmp.over_base_price == True), 'Сравнение цены с осн. прайсом')
                    new_del = self.add_dels_in_history(sess, self.FinalPriceTmp.over_base_price == True, 'Сравнение цены с осн. прайсом')
                    if new_del:
                        # sess.query(self.FinalPriceTmp).where(self.FinalPriceTmp.over_base_price == True).delete()
                        self.price_compare_del += new_del
                    sess.query(self.FinalComparePriceTmp).delete()

                # base_name = str(p).rstrip('.xlsx')
                # price_path = fr"{settings_data['send_dir']}/{base_name}.csv"
                # if os.path.exists(price_path):
                #     if self.price_settings.period is None:
                #         continue
                #     main_price = pd.read_csv(price_path, header=0, sep=';', encoding='windows-1251',
                #                              usecols=["Артикул", "Бренд", "Цена"], encoding_errors='ignore',
                #                              na_filter=False)
                #     main_price = main_price.rename(columns={"Артикул": self.FinalComparePriceTmp._01article.__dict__['name'],
                #                                             "Бренд": self.FinalComparePriceTmp._14brand_filled_in.__dict__['name'],
                #                                             "Цена": self.FinalComparePriceTmp.price.__dict__['name']})
                #     main_price['period'] = self.price_settings.period
                #     main_price['price'] = main_price['price'].str.replace(',', '.')
                #     main_price.to_sql(name=self.FinalComparePriceTmp.__tablename__, con=sess.connection(), if_exists='append',
                #                       index=False)
                #     sess.commit()
                #
                #     sess.execute(update(self.FinalPriceTmp).where(and_(self.FinalPriceTmp._01article == self.FinalComparePriceTmp._01article,
                #                                                self.FinalPriceTmp._14brand_filled_in == self.FinalComparePriceTmp._14brand_filled_in,
                #                                                self.FinalPriceTmp.price > self.FinalComparePriceTmp.price)).
                #                  values(over_base_price=True))
                #     # new_del = self.add_dels_in_history(sess, (self.FinalPriceTmp.over_base_price == True), 'Сравнение цены с осн. прайсом')
                #     new_del = self.add_dels_in_history(sess, self.FinalPriceTmp.over_base_price == True, 'Сравнение цены с осн. прайсом')
                #     if new_del:
                #         # sess.query(self.FinalPriceTmp).where(self.FinalPriceTmp.over_base_price == True).delete()
                #         self.price_compare_del += new_del
                #     sess.query(self.FinalComparePriceTmp).delete()

            if self.price_compare_del:
                self.add_log(self.price_settings.buyer_price_code, f"Удалено: {self.price_compare_del} (Сравнение цены с осн. прайсом)")

    # def set_rating(self, sess):
    #     self.del_min_r = 0
    #     sess.execute(update(self.FinalPriceTmp).where(self.FinalPriceTmp._07supplier_code == SuppliersForm.setting).
    #                  values(rating=SuppliersForm.rating))
    #     sess.execute(update(self.FinalPriceTmp).values(rating=self.FinalPriceTmp.rating * self.FinalPriceTmp.price))
    #
    #     if sess.execute(select(func.count(self.FinalPriceTmp.id))).scalar() < self.price_settings.max_rows:
    #         return
    #
    #     ratings = select(self.FinalPriceTmp.rating).order_by(self.FinalPriceTmp.rating.desc()).limit(self.price_settings.max_rows)
    #     min_rating = sess.execute(select(func.min(ratings.c.rating))).scalar()
    #     # self.add_log(self.price_settings.buyer_price_code, f"Мин. рейтинг: {min_rating}")
    #
    #     if min_rating:
    #         # self.del_min_r = self.add_dels_in_history(sess, (self.FinalPriceTmp.rating < min_rating), 'Лимит строк')
    #         # if self.del_min_r:  # для оптимизации
    #         #     sess.query(self.FinalPriceTmp).where(self.FinalPriceTmp.rating < min_rating).delete()
    #         self.del_min_r = self.add_dels_in_history(sess, self.FinalPriceTmp.rating < min_rating, 'Лимит строк')
    #         if self.del_min_r:
    #             self.add_log(self.price_settings.buyer_price_code, f"Удалено [pre]: {self.del_min_r} (Лимит строк)")

            # sess.query(self.FinalPriceTmp).where(self.FinalPriceTmp.rating < min_rating).delete()  # для оптимизации
            # self.log.add(LOG_ID, f"удалено по мин. рейтингу: {del_cnt}")

    def create_dupls(self, sess):
        cols = [self.FinalPriceTmp.key1_s, self.FinalPriceTmp.article_s, self.FinalPriceTmp.brand_s, self.FinalPriceTmp.name_s,
                self.FinalPriceTmp.count_s, self.FinalPriceTmp.price_s, self.FinalPriceTmp.currency_s, self.FinalPriceTmp.mult_s,
                self.FinalPriceTmp.notice_s, self.FinalPriceTmp._01article_comp, self.FinalPriceTmp._01article,
                self.FinalPriceTmp._02brand, self.FinalPriceTmp.brand, self.FinalPriceTmp._03name_old, self.FinalPriceTmp._03name,
                self.FinalPriceTmp._04count, self.FinalPriceTmp._05price, self.FinalPriceTmp.clear_price,
                self.FinalPriceTmp._05price_plus, self.FinalPriceTmp._06mult_new, self.FinalPriceTmp._07supplier_code,
                self.FinalPriceTmp.alternative_article, self.FinalPriceTmp._14brand_filled_in, self.FinalPriceTmp._15code_optt,
                self.FinalPriceTmp._17code_unique, self.FinalPriceTmp.count_old, self.FinalPriceTmp.count,
                self.FinalPriceTmp.price, self.FinalPriceTmp.supplier_update_time, self.FinalPriceTmp.customer_brand_alias,
                self.FinalPriceTmp.supplier_customer_sales_share_pct, self.FinalPriceTmp.tnved, self.FinalPriceTmp.okpd2,
                self.FinalPriceTmp.ref, self.FinalPriceTmp.price_formula]
        dupl_rows = select(*cols, literal_column("'e'")).where(self.FinalPriceTmp.customer_brand_alias != None)
        cols_names = [i.__dict__['name'] for i in cols]

        created_dpls = sess.execute(insert(self.FinalPriceTmp).from_select([*cols_names, 'mult_less'], dupl_rows)).rowcount
        if created_dpls:
            self.add_log(self.price_settings.buyer_price_code, f"Создано дублей: {created_dpls}")
        sess.execute(update(self.FinalPriceTmp).where(self.FinalPriceTmp.mult_less!=None).values(brand=self.FinalPriceTmp.customer_brand_alias))

        # добавление артикула к имени
        sess.execute(update(self.FinalPriceTmp).where(and_(self.FinalPriceTmp.mult_less != None, self.FinalPriceTmp.article_s != None,
                                                   not_(self.FinalPriceTmp._03name.regexp_replace('\W|_', '', 'g').op('~*')
                                                        (self.FinalPriceTmp.article_s.regexp_replace('\W|_', '', 'g')))))
                     .values(_03name=text(f"concat({self.FinalPriceTmp._03name.__dict__['name']}, ' ', {self.FinalPriceTmp._01article.__dict__['name']})")))
        # добавление бренда к имени
        sess.execute(update(self.FinalPriceTmp).where(and_(self.FinalPriceTmp.mult_less != None, self.FinalPriceTmp.brand_s != None,
                                                   not_(self.FinalPriceTmp._03name.regexp_replace('\W|_', '', 'g').op('~*')
                                                        (self.FinalPriceTmp.brand_s.regexp_replace('\W|_', '', 'g')))))
                     .values(_03name=text(
            f"concat({self.FinalPriceTmp._03name.__dict__['name']}, ' ', {self.FinalPriceTmp.brand.__dict__['name']})")))

        # sess.execute(update(self.FinalPriceTmp).where(self.FinalPriceTmp.mult_less != None).values(_01article=self.FinalPriceTmp.alternative_article,
        #                _01article_comp=func.upper(self.FinalPriceTmp.alternative_article.regexp_replace(r'\W|_', '', 'g'))))
        # ПРИ ФОРМАТЕ В СКОБКАХ, МОЖНО ИСПОЛЬЗОВАТЬ ДОП КОЛОНКИ ДЛЯ ВРЕМЕННОГО СОДЕРЖАНИЯ НОВЫХ ДАННЫХ, ДАЛЬШЕ ИХ ОБЪЕДИНИТЬ


    def create_csv(self, sess, format='csv'):
        try:
            csv_path = fr"{settings_data['catalogs_dir']}/pre Отправка"

            headers_patterns = {"Артикул": self.FinalPriceTmp._01article, "Бренд": self.FinalPriceTmp.brand, "Наименование": self.FinalPriceTmp._03name,
                                "Кол-во": self.FinalPriceTmp.count, "Цена": self.FinalPriceTmp.price, "Кратность": self.FinalPriceTmp._06mult_new,
                                "17КодУникальности": self.FinalPriceTmp._17code_unique, "ТН ВЭД": self.FinalPriceTmp.tnved,
                                "ОКПД2": self.FinalPriceTmp.okpd2, "Ссылка на запись в реестре сертификатов": self.FinalPriceTmp.ref}
            cols = [self.price_settings.col_1, self.price_settings.col_2, self.price_settings.col_3, self.price_settings.col_4,
                    self.price_settings.col_5, self.price_settings.col_6, self.price_settings.col_7, self.price_settings.col_8,
                    self.price_settings.col_9, self.price_settings.col_10]
            headers = dict()

            for c in cols:
                col_name = headers_patterns.get(c, None)
                if col_name:
                    headers[c] = col_name
                else:
                    headers[c] = None

            # "Артикул", "Бренд", "Наименование", "Кол-во", "Цена", "Кратность", "17КодУникальности"
            df = pd.DataFrame(columns=[*headers.keys()])
            if format == 'csv':
                df.to_csv(fr"{csv_path}/_{self.file_name}", sep=';', decimal=',',
                          encoding="windows-1251", index=False, errors='ignore')
            elif format == 'xls':
                with pd.ExcelWriter(fr"{csv_path}/_{self.file_name}", engine='openpyxl') as xls_writer:
                    df.to_excel(xls_writer, index=False, header=[*headers.keys()])
                # df.to_excel(fr"{csv_path}/_{self.file_name}", encoding="windows-1251", index=False, errors='ignore')

            limit = CHUNKSIZE
            loaded = 0
            while True:
                if self.price_settings.max_rows < loaded + limit:
                    limit = self.price_settings.max_rows - loaded
                # req = select(*headers.values()).order_by(self.FinalPriceTmp.rating.desc(), self.FinalPriceTmp.art_brand_07).offset(loaded).limit(limit)
                req = select(*headers.values()).order_by(self.FinalPriceTmp.price, self.FinalPriceTmp.supplier_customer_sales_share_pct.desc(),
                                                         self.FinalPriceTmp._17code_unique).offset(loaded).limit(limit)
                df = pd.read_sql_query(req, sess.connection(), index_col=None)
                df = df.sort_values(self.FinalPriceTmp.price.__dict__['name'], ascending=False)

                df_len = len(df)

                # loaded += df_len
                if not df_len:
                    break

                if format == 'csv':
                    df.to_csv(fr"{csv_path}/_{self.file_name}", mode='a',
                              sep=';', decimal=',', encoding="windows-1251", index=False, header=False,
                              errors='ignore')
                elif format == 'xls':
                    with pd.ExcelWriter(fr"{csv_path}/_{self.file_name}", engine='openpyxl', mode='a', if_sheet_exists='overlay') as xls_writer:
                        df.to_excel(xls_writer, index=False, startrow=loaded+1, header=False, )

                loaded += df_len

            # limit = CHUNKSIZE
            if self.price_settings.max_rows == loaded:
                # loaded_to_del = loaded
                # total_rows = sess.execute(func.count(self.FinalPriceTmp.id)).scalar()
                # self.add_log(self.price_settings.buyer_price_code, f"start: {loaded_to_del=}, T: {total_rows=}")
                # while True:
                # self.add_log(self.price_settings.buyer_price_code, f"W: {loaded_to_del=}")
                # id_to_del = select(self.FinalPriceTmp.id).order_by(self.FinalPriceTmp.rating.desc(),
                #                                                    self.FinalPriceTmp.art_brand_07).offset(loaded_to_del).limit(limit)
                # # sess.execute(delete(self.FinalPriceTmp).where(self.FinalPriceTmp.id.in_(id_to_del)))
                # del_min_r_2 = self.add_dels_in_history(sess, self.FinalPriceTmp.id.in_(id_to_del),'Лимит строк')
                # ==========
                # id_to_del = sess.query(self.FinalPriceTmp).order_by(self.FinalPriceTmp.rating.desc(),
                #                                                    self.FinalPriceTmp.art_brand_07).offset(loaded_to_del).limit(limit)
                # del_min_r_2 = self.add_dels_in_history(sess, id_to_del.exists(),'Лимит строк')
                # =============
                # id_to_del = select(self.FinalPriceTmp.id).order_by(self.FinalPriceTmp.rating.desc(),self.FinalPriceTmp.art_brand_07).offset(loaded)#.limit(limit)
                id_to_del = select(self.FinalPriceTmp.id).order_by(self.FinalPriceTmp.price,
                                                                   self.FinalPriceTmp.supplier_customer_sales_share_pct.desc(),
                                                                   self.FinalPriceTmp._17code_unique).offset(loaded)
                # result_del = list(sess.scalars(id_to_del).all())
                # del_min_r_2 =
                self.del_min_r = self.add_dels_in_history(sess, self.FinalPriceTmp.id.in_(id_to_del),'Лимит строк')
                # self.del_min_r += del_min_r_2  # при rating

                # total_rows = sess.execute(func.count(self.FinalPriceTmp.id)).scalar()
                # self.add_log(self.price_settings.buyer_price_code, f"LN del: {del_min_r_2=}, T: {total_rows=}")
                    # # sess.query(self.FinalPriceTmp).where(self.FinalPriceTmp.id.in_(result_del)).delete()
                    # if del_min_r_2:
                    #     self.del_min_r += del_min_r_2
                    #     loaded_to_del += del_min_r_2
                    # else:
                    #     break
                    #
                    # if del_min_r_2 < limit:
                    #     break

                # total_rows = sess.execute(func.count(self.FinalPriceTmp.id)).scalar()
                # self.add_log(self.price_settings.buyer_price_code, f"{loaded_to_del=}, T: {total_rows=}")

                # id_to_del = sess.query(self.FinalPriceTmp).order_by(self.FinalPriceTmp.rating.desc(), self.FinalPriceTmp.art_brand_07).offset(loaded)
                # del_min_r_2 = self.add_dels_in_history(sess, ~id_to_del.exists(),'Лимит строк')
                # self.add_log(self.price_settings.buyer_price_code, f"{del_min_r_2=}")
                # if del_min_r_2:
                #     self.del_min_r += del_min_r_2
                #
                # if self.del_min_r:
                self.add_log(self.price_settings.buyer_price_code, f"Удалено: {self.del_min_r} (Лимит строк)")



            shutil.copy(fr"{csv_path}/_{self.file_name}", fr"{settings_data['send_dir']}/{self.file_name}")

        except PermissionError:
            self.log.add(LOG_ID,
                         f"Не удалось сформировать прайс {self.price_settings.buyer_price_code} ({self.cur_file_count + 1}/{self.total_file_count})",
                         f"Не удалось сформировать прайс <span style='background-color:hsl({self.color[0]}, {self.color[1]}%, {self.color[2]}%);'>"
                         f"{self.price_settings.buyer_price_code}</span> ({self.cur_file_count + 1}/{self.total_file_count})")


    def create_price_for_compare(self, sess):
        csv_path = fr"price_for_compare/{str(self.price_settings.file_name).replace('.xlsx', '')}.csv"

        headers = {"15КодТутОптТорг": self.FinalPriceTmp._15code_optt, "Цена": self.FinalPriceTmp.price,}

        df = pd.DataFrame(columns=[*headers.keys()])
        df.to_csv(csv_path, sep=';', decimal=',', encoding="windows-1251", index=False, errors='ignore')

        limit = CHUNKSIZE
        loaded = 0
        while True:
            req = select(*headers.values()).order_by(self.FinalPriceTmp.price, self.FinalPriceTmp.supplier_customer_sales_share_pct.desc(),
                                                     self.FinalPriceTmp._17code_unique).offset(loaded).limit(limit)
            df = pd.read_sql_query(req, sess.connection(), index_col=None)
            # df = df.sort_values(self.FinalPriceTmp.price.__dict__['name'], ascending=False)

            df_len = len(df)

            if not df_len:
                break

            df.to_csv(csv_path, mode='a', sep=';', decimal=',', encoding="windows-1251", index=False, header=False, errors='ignore')

            loaded += df_len


    def send_mail(self):
        # emails = []
        emails = self.price_settings.emails
        if not emails:
            emails = []
        elif ',' in emails:
            emails = list(map(str.strip, str(self.price_settings.emails).split(',')))
        else:
            emails = [str(emails).strip()]

        if emails:
            for send_to in [*emails, "ytopttorg@mail.ru"]:
                # self.add_log(self.price_settings.buyer_price_code, f"SEND {send_to}")
                # msg.attach(MIMEText("price PL3", 'plain'))


                for frmt in ('zip', 'csv', 'xls'):
                    msg = MIMEMultipart()
                    msg["Subject"] = Header(f"{self.price_settings.price_name}")
                    msg["From"] = settings_data['mail_login']
                    msg["To"] = send_to

                    s = smtplib.SMTP("smtp.yandex.ru", 587, timeout=100)
                    try:
                        s.starttls()
                        s.login(settings_data['mail_login'], settings_data['mail_imap_password'])

                        if frmt == 'zip' and frmt in self.price_settings.file_extension:
                            file_path_csv = fr"{settings_data['send_dir']}/{self.file_name}"
                            file_path_zip = fr"{settings_data['send_dir']}/{os.path.splitext(self.file_name)[0]}.zip"
                            with ZipFile(file_path_zip, 'w', compression=ZIP_DEFLATED) as zf:
                                zf.write(file_path_csv, arcname=os.path.basename(file_path_csv))

                            with open(file_path_zip, 'rb') as f:
                                # file = MIMEApplication(f.read())
                                file = MIMEBase('application', 'zip')
                                file.set_payload(f.read())
                                encoders.encode_base64(file)

                                file.add_header('Content-Disposition', 'attachment', filename=os.path.basename(file_path_zip))
                                msg.attach(file)

                            # OLD SEND
                            # with open(file_path_zip, 'rb') as f:
                            #     file = MIMEApplication(f.read())
                            #
                            # file.add_header('Content-Disposition', 'attachment', filename=os.path.basename(file_path_zip))
                            # msg.attach(file)

                            s.sendmail(msg["From"], send_to, msg.as_string())

                            shutil.copy(file_path_csv, fr"{settings_data['catalogs_dir']}/Последнее отправленное/{self.file_name}")

                        elif frmt in ('csv', 'xls') and frmt in self.price_settings.file_extension:
                            file_path = fr"{settings_data['send_dir']}/{self.file_name}"
                            with open(file_path, 'rb') as f:
                                file = MIMEBase('application', 'vnd.ms-excel')
                                file.set_payload(f.read())

                            encoders.encode_base64(file)
                            file.add_header('Content-Disposition', 'attachment', filename=os.path.basename(file_path))
                            msg.attach(file)

                            s.sendmail(msg["From"], send_to, msg.as_string())

                            shutil.copy(file_path, fr"{settings_data['catalogs_dir']}/Последнее отправленное/{self.file_name}")

                    except Exception as mail_ex:
                        raise mail_ex
                    finally:
                        s.quit()

            self.new_send_time = datetime.datetime.now().strftime("%Y.%m.%d %H:%M:%S")
            self.add_log(self.price_settings.buyer_price_code, f"Отправлено ({self.price_settings.emails})")
            return True
        else:
            self.add_log(self.price_settings.buyer_price_code, f"НЕ отправлено, почта для отправки не указана")
            self.new_info_msg = 'Не отправлено, почта для отправки не указана'
            return False

    def load_price_autopiter(self):
        useragrnt = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0.0.0 Safari/537.36'
        option = webdriver.ChromeOptions()
        option.add_argument(f'user-agent={useragrnt}')
        # option.add_argument('--headless')

        driver = webdriver.Chrome(options=option, service=ChromeService(ChromeDriverManager().install()))
        try:
            url = r'https://autopiter.ru/account/supplier/price-lists'
            driver.set_page_load_timeout(200)
            driver.maximize_window()
            driver.get(url=url)
            time.sleep(15)
            login_element = driver.find_element(By.XPATH, "//*[text()='Вход']")
            time.sleep(3)
            login_element.click()
            time.sleep(3)
            login_input = driver.find_element(By.XPATH, "//input[@placeholder='Клиентский номер']")
            login_input.send_keys(self.price_settings.login)
            time.sleep(2)
            password_input = driver.find_element(By.XPATH, "//input[@placeholder='Пароль']")
            password_input.send_keys(self.price_settings.password)
            time.sleep(2)
            password_input.send_keys(Keys.ENTER)
            time.sleep(30)

            storage_id = 'warehouse-select'
            price_id = 'price-list-select'

            storage_val = re.search(r'Склад.+=.+\d+', self.price_settings.choose_on_site)
            storage_val = re.search(r'\d+', storage_val.group()).group()

            price_val = re.search(r'Прайс.+=.+\d+', self.price_settings.choose_on_site)
            price_val = re.search(r'\d+', price_val.group()).group()

            for i in range(4):
                try:
                    storage_select = Select(driver.find_element(By.ID, storage_id))
                    break
                except Exception as ex_:
                    time.sleep(30)
                    pass

            storage_select.select_by_value(storage_val)
            time.sleep(20)

            price_select = Select(driver.find_element(By.ID, price_id))
            price_select.select_by_value(price_val)

            time.sleep(5)
            file_path = fr"{settings_data['send_dir']}/{self.file_name}"
            file_input = driver.find_element(By.CSS_SELECTOR, 'input[type="file"]')
            file_input.send_keys(file_path)
            time.sleep(30)

            send_button = driver.find_element(By.XPATH, "//*[text()='Загрузить прайс']")
            time.sleep(3)
            send_button.click()

            time.sleep(60)
            self.add_log(self.price_settings.buyer_price_code, f"Загружен на сайт")
            return True
        except Exception as load_a_ex:
            ex_text = traceback.format_exc()
            self.log.error(LOG_ID, "load_price_autopiter Error", ex_text)
        finally:
            driver.close()
            driver.quit()
        return False


    def load_price_avtoto(self):
        try:
            ftp = FTP()
            ftp.connect(host=self.price_settings.price_site, port=21, timeout=100)
            ftp.login(user=self.price_settings.login, passwd=self.price_settings.password)
            file_format = self.file_name.split('.')[-1]
            with open(fr"{settings_data['send_dir']}/{self.file_name}", 'rb') as f:
                ftp.storbinary(fr"STOR {self.price_settings.choose_on_site}price.{file_format}", f)

            self.add_log(self.price_settings.buyer_price_code, f"Загружен на сайт")
            return True
        except Exception as load_av_ex:
            ex_text = traceback.format_exc()
            self.log.error(LOG_ID, "load_price_avtoto Error", ex_text)
        return False

    def add_log(self, price_code, msg, cur_time=None):
        # лог с выводом этапа в таблицу
        if cur_time:
            log_text = "{}{price}{} {log_main_text} [{time_spent}]"
            self.log.add(LOG_ID, log_text.format('', '', price=price_code, log_main_text=msg,
                                                                time_spent=str(datetime.datetime.now() - cur_time)[:7]),
                         log_text.format(f"<span style='background-color:hsl({self.color[0]}, {self.color[1]}%, {self.color[2]}%);'>",
                                         '</span>',
                                         price=price_code, log_main_text=msg,
                                         time_spent=str(datetime.datetime.now() - cur_time)[:7]))

        else:
            log_text = "{}{price}{} {log_main_text}"
            self.log.add(LOG_ID, log_text.format('', '', price=price_code, log_main_text=msg),
                         log_text.format(f"<span style='background-color:hsl({self.color[0]}, {self.color[1]}%, {self.color[2]}%);'>",
                                         '</span>', price=price_code, log_main_text=msg))


def datetime_check(weekday, days):
    price_times = re.search(weekday + r' \d{1,2}:\d{2}.?-.?\d{1,2}:\d{2}', str(days))
    if price_times:
        price_times = price_times.group()
        price_times = price_times.strip(weekday).strip()
        time_list = [None] * 2
        time_list[0], time_list[1] = map(str.strip, price_times.split('-'))
        time_list = [datetime.time(hour=int(t.split(':')[0]), minute=int(t.split(':')[1])) for t in time_list]

        cur_time = datetime.datetime.now().time()
        if time_list[0] > cur_time or time_list[1] < cur_time:
            return False
    else:
        price_time = re.search(weekday + ' \d{1,2}:\d{2}', str(days))
        if price_time:
            price_time = price_time.group()
            price_time = price_time.strip(weekday).strip()
            h, m = map(int, price_time.split(':'))
            price_time = datetime.time(hour=h, minute=m)
            cur_time = datetime.datetime.now().time()
            if price_time < cur_time:
                return False
    return True


class FinalPriceReportReset(QThread):
    def __init__(self, log=None, parent=None):
        self.log = log
        QThread.__init__(self, parent)
    def run(self):
        try:
            with session() as sess:
                sess.query(PriceSendTime).delete()
                sess.commit()
            self.log.add(LOG_ID, f"Отчёт обнулён", f"<span style='color:{colors.green_log_color};'>Отчёт обнулён</span>  ")

        except Exception as ex:
            ex_text = traceback.format_exc()
            self.log.error(LOG_ID, "PriceReportReset Error", ex_text)

class FinalPriceReportUpdate(QThread):
    UpdateInfoTableSignal = Signal(list)
    UpdatePriceReportTime = Signal(str)

    def __init__(self, log=None, parent=None):
        self.log = log
        QThread.__init__(self, parent)
    def run(self):
        try:
            with (session() as sess):
                cols = (PriceSendTime.price_code, PriceSendTime.info_msg, PriceSendTime.send_time,)
                req = select(*cols).order_by(PriceSendTime.price_code)
                res = sess.execute(req).all()

                for r in res:
                    self.UpdateInfoTableSignal.emit(r)

                self.UpdatePriceReportTime.emit(str(datetime.datetime.now().strftime("%Y.%m.%d %H:%M:%S")))

                cols = (PriceSendTime.price_code.label("Код прайса покупателя"), PriceSendTime.info_msg.label("Статус"),
                        PriceSendTime.update_time.label("Время последнего формирования"), PriceSendTime.send_time.label("Время последней отправки"),
                        PriceSendTime.count.label("Итоговое кол-во"), PriceSendTime.count_after_filter.label("Кол-во после первого фильтра"),
                        PriceSendTime.del_price_b.label("Уд. ЦенаБ"), PriceSendTime.exception_words_del.label("Уд. Слова исключения"),
                        PriceSendTime.count_mult_del.label("Уд. Кол-во и Кратность"), PriceSendTime.correct_brands_del.label("Уд. правильные бренды"),
                        PriceSendTime.price_del.label("Уд. Нулевая/отрицательная цена"), PriceSendTime.dup_del.label("Уд. Дубли"),
                        PriceSendTime.price_compare_del.label("Уд. Сравнение цены с осн. прайсами"),
                        PriceSendTime.prices_count.label("Кол-во в разрезе прайсов поставщиков"),
                        PriceSendTime.unused_prices.label("Нет в Разрешения ПП/Не работаем/Не стандартизируем/Ошибка стандартизации/'В прайс' не равен 'Срок'"),
                        )
                req = select(*cols).order_by(PriceSendTime.price_code)

                df = pd.read_sql(req, engine)
                df.to_csv(fr"{settings_data['catalogs_dir']}/{REPORT_FILE}", sep=';', encoding="windows-1251",
                          index=False, header=True, errors='ignore')

        except Exception as ex:
            ex_text = traceback.format_exc()
            self.log.error(LOG_ID, "FinalPriceReportUpdate Error", ex_text)