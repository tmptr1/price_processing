from PySide6.QtCore import QThread, Signal
import time
import math
import datetime
import traceback
import requests
import os
import re
import shutil
import pandas as pd
import openpyxl
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from email.header import Header
from email import encoders
from sqlalchemy import (text, select, delete, insert, update, Sequence, func, and_, or_, not_, distinct, case, cast, REAL,
                        Numeric, intersect, except_, Integer, exists, literal_column, inspect, String)
from sqlalchemy.orm import sessionmaker
from sqlalchemy.exc import OperationalError, UnboundExecutionError
from models import (Base, BasePrice, MassOffers, MailReport, CatalogUpdateTime, SupplierPriceSettings, FileSettings,
                    ColsFix, Brands, SupplierGoodsFix, AppSettings, ExchangeRate, Data07, BuyersForm, PriceException,
                    Data07_14, Data15, Data09, Buy_for_OS, TotalPrice_1, TotalPrice_2, PriceReport,
                    SuppliersForm, FinalPriceHistory, Orders, PriceSendTime, FinalPriceHistoryDel, PriceSendTimeHistory,
                    MailReportUnloaded, CrossBrandTypeMarkupPct, PrevDynamicParts, LastPrice, LastColsFix, RuDictionary,
                    CommonWordExclusions, PriceCompareDiscount, PriceCompareCatalog, PriceCompareCatalogClear, Base_compare, PriceCompareTmp)
from telebot import TeleBot
from telebot import apihelper
import holidays
import holidays_ru

# from PriceReader import update_count_in_price_compare_catalog, update_price_in_price_compare_catalog
from tg_users_id import USERS, TG_TOKEN
import colors

# apihelper.proxy

import setting
engine = setting.get_engine()
session = sessionmaker(engine)
settings_data = setting.get_vars()

tg_bot = TeleBot(TG_TOKEN)

PARAM_LIST = ["base_price_update", "mass_offers_update"]
CHUNKSIZE = int(settings_data["chunk_size"])
LOG_ID = 2


class CatalogUpdate(QThread):
    SetButtonEnabledSignal = Signal(bool)
    StartTablesUpdateSignal = Signal(bool)
    CreateBasePriceSignal = Signal(bool)
    CreateMassOffersSignal = Signal(bool)
    # CreateTotalCsvSignal = Signal(bool)

    isPause = None
    del_history_day = (datetime.datetime.now() - datetime.timedelta(days=1)).day

    def __init__(self, log=None, parent=None):
        self.log = log
        self.CBP = CreateBasePrice(log=log)
        self.CMO = CreateMassOffers(log=log)
        # self.CTC = CreateTotalCsv(log=log)
        QThread.__init__(self, parent)

    def run(self):
        global session, engine
        wait_sec = 30
        last_update_h = None
        self.SetButtonEnabledSignal.emit(False)
        while not self.isPause:
            start_cycle_time = datetime.datetime.now()
            try:
                # self.update_DB_4()
                # self.update_price_compare_catalog()
                # self.update_price_settings_catalog_3_0()
                # self.update_price_settings_catalog_4_0()
                # self.update_price_settings_catalog_4_0_cond()
                # path_to_file = fr"{settings_data['catalogs_dir']}\4.0 Настройка прайсов поставщиков.xlsx"
                # get_tables_skip_row_dict(path_to_file)
                # return

                # self.check_prices_update_time()
                # self.send_tg_notification()
                # self.update_currency()
                # self.update_orders_table()
                # print(get_work_days(datetime.date(year=2026, month=5, day=8)))
                # self.working_files_price_compare()
                # return


                # with session() as sess:

                    # return

                    # self.update_price_compare_discount(sess)
                    # price_conditions = [(func.upper(TotalPrice_2.currency_s) == ExchangeRate.code,
                    #                      TotalPrice_2.price_s * ExchangeRate.rate * (1 + cast(func.regexp_replace(ColsFix.set, ',', '.'), Numeric(12, 2))))]

                    # price_conditions_2 = [(and_(TotalPrice_2.currency_s != None, func.upper(func.trim(ExchangeRate.code)) == func.upper(func.trim(TotalPrice_2.currency_s))), -4)]
                    # sess.execute(update(TotalPrice_2).where(and_(ColsFix.col_change == '05Цена', ColsFix.col_find.in_(
                    #     ['Производитель поставщика', '14Производитель заполнен']),
                    #                                              TotalPrice_2._07supplier_code == ColsFix.price_code,
                    #                                              TotalPrice_2._14brand_filled_in == ColsFix.find,
                    #                                              ColsFix.find != None)).values(
                    #     _05price=case(*price_conditions_2, else_=-1),
                    #     _05price_plus=None))

                    # sess.execute(update(TotalPrice_2).where(and_(ColsFix.col_change == '05Цена', ColsFix.col_find.in_(
                    #     ['Производитель поставщика', '14Производитель заполнен']),
                    #                                              TotalPrice_2._07supplier_code == ColsFix.price_code,
                    #                                              TotalPrice_2._14brand_filled_in == ColsFix.find,
                    #                                              ColsFix.find != None, TotalPrice_2.currency_s != None,
                    #                                              TotalPrice_2.currency_s==ExchangeRate.code)).values(
                    #     _05price=TotalPrice_2.price_s * ExchangeRate.rate * (1 + cast(func.regexp_replace(ColsFix.set, ',', '.'), Numeric(12, 2))),
                    #     _05price_plus=None))
                    #
                    # sess.execute(update(TotalPrice_2).where(and_(ColsFix.col_change == '05Цена', ColsFix.col_find.in_(
                    #     ['Производитель поставщика', '14Производитель заполнен']),
                    #                                              TotalPrice_2._07supplier_code == ColsFix.price_code,
                    #                                              TotalPrice_2._14brand_filled_in == ColsFix.find,
                    #                                              ColsFix.find != None, TotalPrice_2.currency_s == None,)).values(
                    #     _05price=TotalPrice_2.price_s * (1 + cast(func.regexp_replace(ColsFix.set, ',', '.'), Numeric(12, 2))),
                    #     _05price_plus=None))
                    # sess.commit()
                    # print('ok')
                    # # update_price_compare_catalog(sess, PriceCompareCatalogClear)
                    # return

                #     cur_time = datetime.datetime.now()
                #     self.log.add(LOG_ID, f"Слияние PriceCompareCatalog с PrevDynamicParts ...", )
                #
                #     # Слияние PriceCompareCatalog с PrevDynamicParts
                #     sess.execute(update(PriceCompareCatalog).where(
                #         and_(PriceCompareCatalog._15code_optt == PrevDynamicParts.code_optt,
                #              PrevDynamicParts.code_optt != None)).values(
                #         price=func.greatest(PriceCompareCatalog.price, PrevDynamicParts.store_price_rub),
                #         price_code='prev', updated_at=datetime.datetime.now()))
                #
                #     new_rows = select(literal_column("'prev new'"), PrevDynamicParts.code_optt,
                #                       PrevDynamicParts.store_price_rub,
                #                       literal_column(f"now()")).where(and_(
                #         ~exists().where(and_(PriceCompareCatalog._15code_optt == PrevDynamicParts.code_optt)),
                #         PrevDynamicParts.code_optt != None, PrevDynamicParts.store_price_rub > 0))
                #     sess.execute(insert(PriceCompareCatalog).from_select(['price_code', '_15code_optt', 'price', 'updated_at'], new_rows))
                #
                #     # Доп. таблица
                #     sess.query(PriceCompareCatalogClear).delete()
                #     sess.execute(text(f"insert into {PriceCompareCatalogClear.__tablename__} select * from {PriceCompareCatalog.__tablename__};"))
                #
                #     sess.execute(update(PriceCompareCatalogClear).where(or_(PriceCompareCatalogClear.price_code == 'prev',
                #                                           PriceCompareCatalogClear.price_code == 'prev new')).values(price=0))
                #
                #     # замена prev на min значение из tp1
                #     prices_for_price_compare = select(SupplierPriceSettings.price_code).where(
                #         func.upper(SupplierPriceSettings.for_price_compare) == 'ДА')
                #     min_price_q = select(TotalPrice_1._15code_optt, TotalPrice_1._05price.label('min_price'),
                #                          TotalPrice_1._07supplier_code, TotalPrice_1.price_s
                #                          ).where(and_(PriceCompareCatalogClear.price == 0,
                #                                       PriceCompareCatalogClear._15code_optt == TotalPrice_1._15code_optt,
                #                                       TotalPrice_1._07supplier_code.in_(prices_for_price_compare),
                #                                       TotalPrice_1._05price > 0)
                #                                  ).distinct(TotalPrice_1._15code_optt
                #                                             ).order_by(TotalPrice_1._15code_optt,
                #                                                        TotalPrice_1._05price.asc())
                #
                #     sess.execute(update(PriceCompareCatalogClear).where(
                #         PriceCompareCatalogClear._15code_optt == min_price_q.c._15code_optt
                #     ).values(old_price=min_price_q.c.min_price, price_s=min_price_q.c.price_s, price=0,
                #              price_code=min_price_q.c._07supplier_code, updated_at=datetime.datetime.now()))
                #
                #     # Скидки для PriceCompareCatalogClear
                #     # Скидки int
                #     sess.execute(
                #         update(PriceCompareCatalogClear).where(
                #             and_(PriceCompareCatalogClear.price == 0,
                #                  PriceCompareDiscount.suppliers_count.op("~")(r"^\d+$"),
                #                  PriceCompareCatalogClear.suppliers_count == cast(
                #                      PriceCompareDiscount.suppliers_count, Integer))
                #         ).values(
                #             price=PriceCompareCatalogClear.old_price * (1 + PriceCompareDiscount.discount)))
                #
                #     # Скидки вида: >15
                #     custom_suppliers_counts = sess.execute(select(PriceCompareDiscount).where(
                #         PriceCompareDiscount.suppliers_count.op("~")("^[><]"))).scalars().all()
                #     # print(custom_suppliers_counts)
                #     for csc in custom_suppliers_counts:
                #         if '>' in csc.suppliers_count:
                #             count_filter = int(''.join([i if i.isdigit() else '' for i in csc.suppliers_count]))
                #             sess.execute(update(PriceCompareCatalogClear).where(
                #                 and_(PriceCompareCatalogClear.price == 0,
                #                      PriceCompareCatalogClear.suppliers_count > count_filter)).values(
                #                 price=(PriceCompareCatalogClear.old_price * (1 + csc.discount))))
                #         if '<' in csc.suppliers_count:
                #             count_filter = int(''.join([i if i.isdigit() else '' for i in csc.suppliers_count]))
                #             sess.execute(update(PriceCompareCatalogClear).where(
                #                 and_(PriceCompareCatalogClear.price == 0,
                #                      PriceCompareCatalogClear.suppliers_count < count_filter)).values(
                #                 price=(PriceCompareCatalogClear.old_price * (1 + csc.discount))))
                #
                #     prev_del = sess.query(PriceCompareCatalogClear).where(
                #         or_(PriceCompareCatalogClear.price_code == 'prev',
                #             PriceCompareCatalogClear.price_code == 'prev new')).delete()
                #
                #     sess.commit()
                #
                #     self.log.add(LOG_ID,
                #                  f"Слияние PriceCompareCatalog с PrevDynamicParts закончено (удалено {prev_del} prev из отдельного справочника) "
                #                  f"[{str(datetime.datetime.now() - cur_time)[:7]}]", )
                #     return


                #     price_comp_cat_dels = sess.query(PriceCompareCatalog).where(or_(~select(1).where(and_(
                #         TotalPrice_1._07supplier_code == SupplierPriceSettings.price_code,
                #         func.upper(SupplierPriceSettings.for_price_compare) == 'ДА',
                #         PriceCompareCatalog._15code_optt == TotalPrice_1._15code_optt)).exists(),
                #                                                                 PriceCompareCatalog.updated_at < func.now() - text(
                #                                                                     "interval '25 hour'"))).delete()
                #     print(price_comp_cat_dels)
                #     return
                #     self.lot_update(sess)
                    # прайсы, для которых были удалены старые настройки, обрабатываются заново
                    # diff_settings = except_(select(LastColsFix), select(ColsFix))
                    # actual_price_codes = sess.execute(select(distinct(TotalPrice_2._07supplier_code))).scalars().all()
                    # prices_with_deleted_settings = sess.execute(select(diff_settings.c.price_code).where(diff_settings.c.price_code.in_(actual_price_codes)).distinct()).scalars().all()
                    # print(prices_with_deleted_settings)
                    #
                    # new_settings = sess.execute(except_(select(ColsFix), select(LastColsFix))).scalars().all()
                    # print(len(new_settings))
                    # for ns in new_settings:
                    #     print(ns)
                    #     print(ns.price_code, ns.find, ns.change_type, ns.set)
                    # sess.query(LastColsFix).delete()
                    # sess.execute(insert(LastColsFix).from_select(select(ColsFix)))
                    # sess.execute(text(f"insert into {LastColsFix.__tablename__} select * from {ColsFix.__tablename__};"))
                    # sess.commit()
                #     self.suppliers_goods_update(sess)
                #     updated_rows = self.words_except(sess)
                #     print(f"{updated_rows=}")
                # return
                #     expired_prices = sess.execute(select(PriceReport.price_code).where(and_(SupplierPriceSettings.price_code == PriceReport.price_code,
                #             PriceReport.updated_at_2_step != None, SupplierPriceSettings.update_time > 0))).scalars().all()
                #     print(expired_prices)
                    # expired_prices_set = set()
                    # for price_code, updated_at_2_step, update_time in expired_prices:
                    #     print(price_code, updated_at_2_step, update_time, get_work_days(updated_at_2_step))
                    #     if update_time < get_work_days(updated_at_2_step):
                    #         expired_prices_set.add(price_code)
                    #
                    # print(expired_prices_set)

                #     # engine.autocommit = True
                #     cur_time = datetime.datetime.now()
                #     self.log.add(LOG_ID, f"vacuum ...",
                #                  f"<span style='color:{colors.green_log_color};font-weight:bold;'>vacuum</span> ... ")
                #     sess.execute(text('VACUUM FULL'))
                #     self.log.add(LOG_ID, f"vacuum завершен [{str(datetime.datetime.now() - cur_time)[:7]}]",
                #                  f"<span style='color:{colors.green_log_color};font-weight:bold;'>vacuum</span> завершен "
                #                  f"[{str(datetime.datetime.now() - cur_time)[:7]}]")
                #     sess.execute(update(LastPrice).where(LastPrice.price_code=='AVX-1').values(price=99.1))
                #     sess.commit()
                #     working_prices = sess.execute(select(distinct(SupplierPriceSettings.price_code)).where(
                #         func.upper(SupplierPriceSettings.works) == 'ДА')).scalars().all()
                #     sess.query(PriceReport).where(PriceReport.price_code.not_in(working_prices)).delete()
                # return
                # self.update_orders_table()
                self.check_prices_update_time()
                self.send_tg_notification()
                self.update_currency()
                self.update_price_settings_catalog_4_0()
                self.update_price_settings_catalog_4_0_cond()

                self.working_files_price_compare()
                # if self.update_price_settings_catalog_3_0():
                    # self.CreateTotalCsvSignal.emit(True)
                    # self.CTC.start()
                    # self.CTC.wait()
                    # pass

                # + удаление из final_price_history и удаление неактуальных прайсов
                if self.update_DB_4():
                    self.vacuum_analyze()
                    # pass
                    # self.CTC.start()
                    # self.CTC.wait()
                self.lot_update()  # лот на выходные

                # self.update_price_compare_catalog()

                self.update_mass_offers()
                self.CMO.wait()
                self.update_base_price()
                self.CBP.wait()

                if datetime.datetime.now().hour != last_update_h:
                    last_update_h = datetime.datetime.now().hour
                    self.StartTablesUpdateSignal.emit(1)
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
                self.log.error(LOG_ID, "ERROR", ex_text)

            # проверка на паузу
            finish_cycle_time = datetime.datetime.now()
            if wait_sec > (finish_cycle_time - start_cycle_time).seconds:
                for _ in range(wait_sec - (finish_cycle_time - start_cycle_time).seconds):
                    if self.isPause:
                        break
                    time.sleep(1)
        else:
            self.SetButtonEnabledSignal.emit(True)

    def update_currency(self):
        try:
            with session() as sess:
                now = datetime.datetime.now()  #.strftime("%Y-%m-%d %H:%M:%S")
                req = select(CatalogUpdateTime.updated_at).where(CatalogUpdateTime.catalog_name == 'Курс валют')
                res = sess.execute(req).scalar()

                if res:
                    if now.strftime("%Y-%m-%d") == res.strftime("%Y-%m-%d"):
                        return

                self.log.add(LOG_ID, "Обновление курса валют", f"Обновление <span style='color:{colors.green_log_color};font-weight:bold;'>курса валют</span>...")
                sess.query(ExchangeRate).delete()
                valute_data = requests.get('https://www.cbr-xml-daily.ru/daily_json.js', timeout=100).json()
                valute_dict = dict()
                for c in valute_data['Valute']:
                    info = valute_data['Valute'][c]
                    valute_dict[info["CharCode"]] = info["Value"] / info["Nominal"]

                df = pd.DataFrame.from_dict(valute_dict, orient='index')
                df = df.reset_index()
                df = df.rename(columns={"index": "code", 0: "rate"})
                df.to_sql(name='exchange_rate', con=sess.connection(), if_exists='append', index=False)

                sess.query(CatalogUpdateTime).where(CatalogUpdateTime.catalog_name == 'Курс валют').delete()
                sess.add(CatalogUpdateTime(catalog_name='Курс валют', updated_at=now.strftime("%Y-%m-%d %H:%M:%S")))

                # sess.execute(update(TotalPrice_1).where(and_(TotalPrice_1.currency_s != None,
                #                                              ExchangeRate.code == func.upper(TotalPrice_1.currency_s)))
                #              .values(_05price=TotalPrice_1.price_s * ExchangeRate.rate,
                #                      _05price_protected=TotalPrice_1.price_s * ExchangeRate.rate))
                # sess.execute(update(TotalPrice_2).where(and_(TotalPrice_2.currency_s != None,
                #                                              ExchangeRate.code == func.upper(TotalPrice_2.currency_s)))
                #              .values(_05price_protected=TotalPrice_2.price_s * ExchangeRate.rate))

                # # discounts = sess.execute(select(ColsFix).where(ColsFix.col_change.in_(['05Цена', 'Цена поставщика']))).scalars().all()

                # # for dscnt in discounts:
                # #     # if not isinstance(dscnt.set, (float, int)):
                # #     #     continue
                # #     add = (1 + float(str(dscnt.set).replace(',', '.')))
                # #     print(dscnt.set, add, dscnt.col_change, dscnt.find, dscnt.price_code)
                # #     sess.execute(update(TotalPrice_1).where(and_(TotalPrice_1._07supplier_code == dscnt.price_code,
                # #                                                  TotalPrice_1.currency_s != None,
                # #                                                  TotalPrice_1._14brand_filled_in == dscnt.find)).values(
                # #         _05price=TotalPrice_1._05price * add))
                # #         # {price_cols[dscnt.col_change].__dict__['name']: price_cols[dscnt.col_change] * (1 + float(dscnt.set))})) # price_cols[dscnt.col_change]
                # #
                # #     sess.execute(update(TotalPrice_2).where(and_(TotalPrice_2._07supplier_code == dscnt.price_code,
                # #                                                  TotalPrice_2.currency_s != None,
                # #                                                  TotalPrice_2._14brand_filled_in == dscnt.find)).values(
                # #         _05price=TotalPrice_2._05price * add))

                # # currency_s != None
                # sess.execute(update(TotalPrice_1).where(and_(TotalPrice_1.currency_s != None, ColsFix.col_change == '05Цена',
                #                                              ColsFix.col_find.in_(['Производитель поставщика', '14Производитель заполнен']),
                #                                              TotalPrice_1._07supplier_code == ColsFix.price_code,
                #                                              TotalPrice_1._14brand_filled_in == ColsFix.find,
                #                                              ColsFix.find != None)).values(
                #     _05price=TotalPrice_1._05price * (1 + cast(func.regexp_replace(ColsFix.set, ',', '.'), Numeric(12, 2))),
                #     _05price_protected=TotalPrice_1._05price_protected * (1 + cast(func.regexp_replace(ColsFix.set, ',', '.'), Numeric(12, 2)))))
                # # {price_cols[dscnt.col_change].__dict__['name']: price_cols[dscnt.col_change] * (1 + float(dscnt.set))})) # price_cols[dscnt.col_change]
                # sess.execute(update(TotalPrice_2).where(and_(TotalPrice_2.currency_s != None, ColsFix.col_change == '05Цена',
                #                                              ColsFix.col_find.in_(['Производитель поставщика', '14Производитель заполнен']),
                #                                              TotalPrice_2._07supplier_code == ColsFix.price_code,
                #                                              TotalPrice_2._14brand_filled_in == ColsFix.find,
                #                                              ColsFix.find != None)).values(
                #     _05price_protected=TotalPrice_2._05price_protected * (1 + cast(func.regexp_replace(ColsFix.set, ',', '.'), Numeric(12, 2)))))
                #         # {price_cols2[dscnt.col_change].__dict__['name']: price_cols2[dscnt.col_change] * (1 + float(dscnt.set))})) # price_cols2[dscnt.col_change]

                # # req = update(TotalPrice_1).where(and_(ColsFix.price_code == TotalPrice_1._07supplier_code, ColsFix.col_find == '15КодТутОптТорг',
                # #          ColsFix.col_change == '05Цена', TotalPrice_1._15code_optt == ColsFix.find)
                # #     ).values(_05price=TotalPrice_1._05price * (
                # #             1 + cast(ColsFix.set.regexp_replace(',', '.', 'g'), Numeric(12, 2))))
                # # sess.execute(req)

                # # req = update(TotalPrice_2).where(and_(ColsFix.price_code == TotalPrice_2._07supplier_code, ColsFix.col_find == '15КодТутОптТорг',
                # #          ColsFix.col_change == 'Цена поставщика', TotalPrice_2._15code_optt == ColsFix.find)
                # #     ).values(price_s=TotalPrice_2.price_s * (
                # #             1 + cast(ColsFix.set.regexp_replace(',', '.', 'g'), Numeric(12, 2))))
                # # sess.execute(req)


                # # sess.execute(update(TotalPrice_2).where(TotalPrice_2.currency_s != None).values(_05price_plus=None))
                # conditions = [(and_(TotalPrice_2._04count > 0,
                #                     TotalPrice_2.markup_holidays > TotalPrice_2._05price_protected * TotalPrice_2._04count),
                #                TotalPrice_2.markup_holidays / TotalPrice_2._04count)]
                # sess.execute(update(TotalPrice_2).where(TotalPrice_2.currency_s != None).
                #         values(_05price_plus=case(*conditions, else_=TotalPrice_2._05price_protected)))

                # # sess.execute(update(TotalPrice_2).where(TotalPrice_2._05price_plus == None).values(_05price_plus=TotalPrice_2._05price))
                # # для пересчёта прайсов, где указана валюта
                # # prices_with_curr = sess.execute(select(distinct(TotalPrice_1._07supplier_code)).
                # #                                 where(TotalPrice_1.currency_s != None)).scalars().all()
                # # sess.query(TotalPrice_2).where(TotalPrice_2._07supplier_code.in_(prices_with_curr)).delete()
                # # sess.execute(update(PriceReport).where(PriceReport.price_code.in_(prices_with_curr)).values(updated_at_2_step=None))

                self.prices_update(sess)
                sess.commit()

                self.log.add(LOG_ID, "Курс валют обновлён", f"<span style='color:{colors.green_log_color};font-weight:bold;'>Курс валют</span> обновлён")

        except (OperationalError, UnboundExecutionError) as db_ex:
            raise db_ex
        except Exception as ex:
            ex_text = traceback.format_exc()
            self.log.error(LOG_ID, "update_currency Error", ex_text)


    def send_tg_notification(self):
        try:
            with session() as sess:
                cur_time = datetime.datetime.now()
                last_tg_nt = sess.execute(select(AppSettings.var).where(AppSettings.param == 'last_tg_notification_time')).scalar()
                last_tg_nt = datetime.datetime.strptime(last_tg_nt, "%Y-%m-%d %H:%M:%S")
                # print(last_tg_nt)
                cont = False
                for t in ['tg_notification_time_1', 'tg_notification_time_2']:
                    tg_nt_time = sess.execute(select(AppSettings).where(AppSettings.param == t)).scalar()
                    h, m = tg_nt_time.var.split()
                    time_to_upd = datetime.time(hour=int(h), minute=int(m))
                    # print(cur_time.time(), time_to_upd)
                    cont = cur_time.time() > time_to_upd and (last_tg_nt.time() < time_to_upd or cur_time.date() != last_tg_nt.date())
                    if cont:
                        break


                # now = datetime.datetime.now()

                # last_tg_nt = datetime.datetime.strptime(f"{last_tg_nt.var[:10]} {h}:{m}:00", "%Y-%m-%d %H:%M:%S")
                # print(last_tg_nt)
                # diff = now - last_tg_nt
                # print(diff)
                # print(diff.total_seconds()/60/60/24)
                # print(times)
                if not cont:
                    return
                # if diff.days >= 1:
                style = ' style = "background-color: #DFEBF7;'
                style_flag = False
                html_text = '<table style="padding: 0; margin: 0;">'

                miss_brands_prices = sess.execute(select(distinct(PriceSendTime.price_code)).where(PriceSendTime.info_msg=='Не указаны бренды').
                                                      order_by(PriceSendTime.price_code)).scalars().all()
                if miss_brands_prices:
                    miss_brands_prices = ', '.join(miss_brands_prices)
                    # html_text += f"📧 Не указаны бренды: {miss_brands_prices}\n\n"
                    html_text += f'<tr style="background-color: #FFC169;"><td>Не указаны бренды</td><td>{miss_brands_prices}</td></tr>'

                spam = sess.execute(select(distinct(PriceSendTime.price_code)).where(PriceSendTime.info_msg=='Спам').
                                                      order_by(PriceSendTime.price_code)).scalars().all()
                if spam:
                    spam = ', '.join(spam)
                    # html_text += f"📧 Попало в спам: {spam}\n\n"
                    html_text += f'<tr style="background-color: #FFC169;"><td>Попало в спам</td><td>{spam}</td></tr>'

                file_too_big = sess.execute(select(distinct(PriceSendTime.price_code)).where(PriceSendTime.info_msg=='Файл слишком большой').
                                                      order_by(PriceSendTime.price_code)).scalars().all()
                if file_too_big:
                    file_too_big = ', '.join(file_too_big)
                    # html_text += f"📧 Попало в спам: {spam}\n\n"
                    html_text += f'<tr style="background-color: #FFC169;"><td>Файл слишком большой</td><td>{file_too_big}</td></tr>'

                not_loaded = sess.execute(select(distinct(PriceSendTime.price_code)).where(PriceSendTime.info_msg=='Не удалось загрузить на сайт').
                                                      order_by(PriceSendTime.price_code)).scalars().all()
                if not_loaded:
                    not_loaded = ', '.join(not_loaded)
                    # html_text += f"📧 Не удалось загрузить на сайт: {not_loaded}\n\n"
                    html_text += f'<tr style="background-color: #FFC169;"><td>Не удалось загрузить на сайт</td><td>{not_loaded}</td></tr>'

                zero_count = sess.execute(select(distinct(PriceSendTime.price_code)).where(PriceSendTime.info_msg=='Итоговое кол-во 0, не отправлен').
                                                      order_by(PriceSendTime.price_code)).scalars().all()
                if zero_count:
                    zero_count = ', '.join(zero_count)
                    # html_text += f"📧 Итоговое кол-во 0: {zero_count}\n\n"
                    html_text += f'<tr style="background-color: #FFC169;"><td>Итоговое кол-во 0</td><td>{zero_count}</td></tr>'

                miss_email = sess.execute(select(distinct(PriceSendTime.price_code)).where(and_(PriceSendTime.info_msg=='Не отправлено, почта для отправки не указана',
                                                                                                PriceSendTime.price_code == BuyersForm.buyer_price_code,
                                                                                                func.upper(BuyersForm.for_send) == 'ДА')).
                                                      order_by(PriceSendTime.price_code)).scalars().all()
                if miss_email:
                    miss_email = ', '.join(miss_email)
                    # html_text += f"📧 Почта для отправки не указана: {miss_email}\n\n"
                    html_text += f'<tr style="background-color: #FFC169;"><td>Почта для отправки не указана</td><td>{miss_email}</td></tr>'

                miss_4_settings_prices = sess.execute(select(distinct(PriceReport.price_code)).where(and_(PriceReport.info_message != None,
                              PriceReport.info_message.contains('Нет в условиях'))).order_by(PriceReport.price_code)).scalars().all()
                if miss_4_settings_prices:
                    miss_4_settings_prices = ', '.join(miss_4_settings_prices)
                    # html_text += f"Нет в условиях (4.0 - Настройка прайсов): {miss_4_settings_prices}\n\n"
                    html_text += f'<tr{style if style_flag else ""}><td>Нет в условиях (4.0 - Настройка прайсов)</td><td>{miss_4_settings_prices}</td></tr>'
                    style_flag = not style_flag

                not_standarted = sess.execute(select(distinct(PriceReport.price_code)).where(and_(PriceReport.info_message != None,
                              PriceReport.info_message=="Не указана стандартизация")).order_by(PriceReport.price_code)).scalars().all()
                if not_standarted:
                    not_standarted = ', '.join(not_standarted)
                    # html_text += f"Не указана стандартизация: {not_standarted}\n\n"
                    html_text += f'<tr{style if style_flag else ""}><td>Не указана стандартизация</td><td>{not_standarted}</td></tr>'
                    style_flag = not style_flag

                not_save = sess.execute(select(distinct(PriceReport.price_code)).where(and_(PriceReport.info_message != None,
                              PriceReport.info_message=="Не указано сохранение")).order_by(PriceReport.price_code)).scalars().all()
                if not_save:
                    not_save = ', '.join(not_save)
                    # html_text += f"Не указано сохранение: {not_save}\n\n"
                    html_text += f'<tr{style if style_flag else ""}><td>Не указано сохранение</td><td>{not_save}</td></tr>'
                    style_flag = not style_flag

                update_times = sess.execute(select(distinct(PriceReport.price_code)).where(and_(PriceReport.info_message != None,
                              PriceReport.info_message=="Не подходит по сроку обновления")).order_by(PriceReport.price_code)).scalars().all()
                if update_times:
                    update_times = ', '.join(update_times)
                    # html_text += f"Не подходит по сроку обновления: {update_times}\n\n"
                    html_text += f'<tr{style if style_flag else ""}><td>Не подходит по сроку обновления</td><td>{update_times}</td></tr>'
                    style_flag = not style_flag

                miss_4_settings_cols = sess.execute(select(distinct(PriceReport.price_code)).where(and_(PriceReport.info_message != None,
                              PriceReport.info_message=="Нет настроек")).order_by(PriceReport.price_code)).scalars().all()
                if miss_4_settings_cols:
                    miss_4_settings_cols = ', '.join(miss_4_settings_cols)
                    # html_text += f"Нет в условиях (4.0 - Настройка строк): {miss_4_settings_cols}\n\n"
                    html_text += f'<tr{style if style_flag else ""}><td>Нет в условиях (4.0 - Настройка строк)</td><td>{miss_4_settings_cols}</td></tr>'
                    style_flag = not style_flag

                cols_uncomp = sess.execute(select(distinct(PriceReport.price_code)).where(and_(PriceReport.info_message != None,
                              PriceReport.info_message.contains("Нет подходящих настроек столбцов"))).order_by(PriceReport.price_code)).scalars().all()
                if cols_uncomp:
                    cols_uncomp = ', '.join(cols_uncomp)
                    # html_text += f"Нет подходящих настроек столбцов: {cols_uncomp}\n\n"
                    html_text += f'<tr{style if style_flag else ""}><td>Нет подходящих настроек столбцов</td><td>{cols_uncomp}</td></tr>'
                    style_flag = not style_flag

                format_problem = sess.execute(select(distinct(PriceReport.price_code)).where(and_(PriceReport.info_message != None,
                              PriceReport.info_message=="Ошибка формата")).order_by(PriceReport.price_code)).scalars().all()
                if format_problem:
                    format_problem = ', '.join(format_problem)
                    # html_text += f"Нестандартный формат входящих прайсов: {format_problem}\n\n"
                    html_text += f'<tr{style if style_flag else ""}><td>Нестандартный формат входящих прайсов</td><td>{format_problem}</td></tr>'
                    style_flag = not style_flag

                cols_uncomp_2 = sess.execute(select(distinct(PriceReport.price_code)).where(and_(PriceReport.info_message != None,
                              PriceReport.info_message=="Настройки столбцов не подошли")).order_by(PriceReport.price_code)).scalars().all()
                if cols_uncomp_2:
                    cols_uncomp_2 = ', '.join(cols_uncomp_2)
                    # html_text += f"Настройки столбцов не подошли: {cols_uncomp_2}\n\n"
                    html_text += f'<tr{style if style_flag else ""}><td>Настройки столбцов не подошли</td><td>{cols_uncomp_2}</td></tr>'
                    style_flag = not style_flag

                miss_07data = sess.execute(select(distinct(PriceReport.price_code)).where(and_(PriceReport.info_message2 != None,
                              PriceReport.info_message2=="Нет настроек или срока обновления в 07Данные")).order_by(PriceReport.price_code)).scalars().all()
                if miss_07data:
                    miss_07data = ', '.join(miss_07data)
                    # html_text += f"Нет настроек или срока обновления в 07Данные: {miss_07data}\n\n"
                    html_text += f'<tr{style if style_flag else ""}><td>Нет настроек или срока обновления в 07Данные</td><td>{miss_07data}</td></tr>'
                    style_flag = not style_flag

                update_times_07data = sess.execute(select(distinct(PriceReport.price_code)).where(and_(PriceReport.info_message2 != None,
                              PriceReport.info_message2=="Не подходит период обновления")).order_by(PriceReport.price_code)).scalars().all()
                if update_times_07data:
                    update_times_07data = ', '.join(update_times_07data)
                    # html_text += f"Не подходит период обновления из 07Данные: {update_times_07data}\n\n"
                    html_text += f'<tr{style if style_flag else ""}><td>Не подходит период обновления из 07Данные</td><td>{update_times_07data}</td></tr>'
                    style_flag = not style_flag


                total_cnt = sess.execute(select(func.count()).select_from(TotalPrice_2)).scalar()
                total_cnt = '{0:,d}'.format(total_cnt)
                # html_text += f'Всего позиций: {total_cnt}'
                html_text += f'''</table>
                <p>Итоговое кол-во: <b>{total_cnt}</b></p>
                '''

                # for u in USERS:
                #     tg_bot.send_message(chat_id=u, text=msg, parse_mode='HTML', timeout=300, )

                mail_notification_send('Отчёт по прайсам', html_text)
                # print(msg)
                self.log.add(LOG_ID, "Уведомление отправлено", f"<span style='color:{colors.green_log_color};font-weight:bold;'>Уведомление отправлено</span>  ")

                sess.query(AppSettings).where(AppSettings.param == 'last_tg_notification_time').delete()
                now = cur_time.strftime("%Y-%m-%d %H:%M:%S")
                sess.add(AppSettings(param='last_tg_notification_time', var=f'{now}'))
                sess.commit()

        except (OperationalError, UnboundExecutionError) as db_ex:
            raise db_ex
        except Exception as ex:
            ex_text = traceback.format_exc()
            self.log.error(LOG_ID, "send_tg_notification Error", ex_text)


    def update_price_settings_catalog_4_0(self):
        try:
            path_to_file = fr"{settings_data['catalogs_dir']}\4.0 Настройка прайсов поставщиков.xlsx"
            base_name = os.path.basename(path_to_file)
            new_update_time = datetime.datetime.fromtimestamp(os.path.getmtime(path_to_file)).strftime("%Y-%m-%d %H:%M:%S")
            with session() as sess:
                req = select(CatalogUpdateTime.updated_at).where(CatalogUpdateTime.catalog_name == base_name)
                res = sess.execute(req).scalar()
                if res and str(res) >= new_update_time:
                    return
                cur_time = datetime.datetime.now()
                self.log.add(LOG_ID, f"Обновление {base_name} ...",
                             f"Обновление <span style='color:{colors.green_log_color};font-weight:bold;'>{base_name}</span> ...")

                tables_skip_rows_dict = get_tables_skip_row_dict(path_to_file)
                # print(tables_skip_rows_dict)

                # table_name = 'file_settings'
                sheet_name = "Настройка строк"
                table_class = FileSettings
                ex_table_name = 'Настройка_строк'
                cols = {"price_code": ["Прайс"], "parent_code": ["Прайс родитель"], "save": ["Сохраняем"], "email": ["Почта"],
                        "mail_type": ["Тип вложения"], "file_name_cond": ["Условие имени файла"], "file_name": ["Имя файла"],
                        "pass_up": ["Пропуск сверху"], "pass_down": ["Пропуск снизу"], "compare": ["Сопоставление по"],
                        "rc_key_s": ["R/C КлючП"], "name_key_s": ["Название КлючП"], "rc_article_s": ["R/C АртикулП"],
                        "name_article_s": ["Название АртикулП"], "rc_brand_s": ["R/C БрендП"], "name_brand_s": ["Название БрендП"],
                        "replace_brand_s": ["Подставить Бренд"], "rc_name_s": ["R/C НаименованиеП"], "name_name_s": ["Название НаименованиеП"],
                        "rc_count_s": ["R/C КоличествоП"], "name_count_s": ["Название КоличествоП"], "rc_price_s": ["R/C ЦенаП"],
                        "name_price_s": ["Название ЦенаП"], "rc_mult_s": ["R/C КратностьП"], "name_mult_s": ["Название КратностьП"],
                        "rc_notice_s": ["R/C ПримечаниеП"], "name_notice_s": ["Название ПримечаниеП"],
                        "rc_currency_s": ["R/C Валюта"], "name_currency_s": ["Название Валюта"],
                        "change_price_type": ["Вариант изменения цены"], "change_price_val": ["Значение исправления цены"],
                        "rc_tnved": ["R/C ТНВЭД"], "name_tnved": ["ТНВЭД"], "rc_okpd2": ["R/C ОКПД2"], "name_okpd2": ["ОКПД2"],
                        "rc_ref": ["R/C Ссылка на запись в реестре сертификатов"], "name_ref": ["Название Ссылка на запись в реестре сертификатов"]
                        }
                update_catalog(sess, path_to_file, cols, table_class, skiprows=tables_skip_rows_dict[ex_table_name][0],
                               nrows=tables_skip_rows_dict[ex_table_name][1], sheet_name=sheet_name)
                sess.execute(update(FileSettings).values(email=FileSettings.email.regexp_replace(' ', '', 'g')))

                rc_cols = [['r_key_s', 'c_key_s', 'rc_key_s'],
                           ['r_article_s', 'c_article_s', 'rc_article_s'],
                           ['r_brand_s', 'c_brand_s', 'rc_brand_s'],
                           ['r_name_s', 'c_name_s', 'rc_name_s'],
                           ['r_count_s', 'c_count_s', 'rc_count_s'],
                           ['r_price_s', 'c_price_s', 'rc_price_s'],
                           ['r_mult_s', 'c_mult_s', 'rc_mult_s'],
                           ['r_notice_s', 'c_notice_s', 'rc_notice_s'],
                           ['r_currency_s', 'c_currency_s', 'rc_currency_s'],
                           ['r_tnved', 'c_tnved', 'rc_tnved'],
                           ['r_okpd2', 'c_okpd2', 'rc_okpd2'],
                           ['r_ref', 'c_ref', 'rc_ref'],
                           ]
                req = ''
                for r, c, rc in rc_cols:
                    req += (f"update file_settings set {r} = (regexp_split_to_array({rc}, '[RC]'))[2]::INTEGER, "
                            f"{c} = (regexp_split_to_array({rc}, '[RC]'))[3]::INTEGER where {rc} SIMILAR TO 'R[0-9]{{1,}}C[0-9]{{1,}}';")
                sess.execute(text(req))
                sess.query(FileSettings).filter(FileSettings.price_code == None).delete()

                # table_name = 'supplier_price_settings'
                sheet_name = "Настройка прайсов"
                table_class = SupplierPriceSettings
                ex_table_name = "Настройка_прайсов_поставщиков"
                # "short_name": ["Краткое наименование"],
                cols = {"supplier_code": ["Код поставщика"], "price_code": ["Код прайса"],
                        "standard": ["Стандартизируем"], "calculate": ["Обрабатываем"], "buy": ["Можем купить?"],
                        "works": ["Работаем"], "for_price_compare": ["Для проценки"], "for_price_compare_discount": ["Скидка  проценки"],
                        "use_ru_dictionary": ["use_ru_dictionary"],
                        "wholesale": ["Прайс оптовый"], "buy_for_working_capital": ["Закупка для оборотных средств"],
                        "is_base_price": ["Цену считать базовой"], "update_time_str": ["Срок обновление не более"],
                        "in_price": ["В прайс"], "access_pp": ["Разрешения ПП"],
                        "supplier_lot": ["Лот поставщика"], "over_base_price": ["К.Превышения базовой цены"],
                        "convenient_lot": ["Лот удобный нам"], "min_markup": ["Наценка мин"],
                        "markup_wholesale": ["Наценка опт"],
                        "max_markup": ["Наценка макс"], "unload_percent": ["% Отгрузки"], "delay": ["Отсрочка"],
                        "row_change_percent": ["Допустимый процент изменения количества строк"],
                        "price_change_percent": ["Допустимый процент изменения цены"],
                        "supplier_rating": ["Рейтинг поставщика"],
                        }
                # "markup_os": ["Наценка для ОС"], "costs": ["Издержки"],
                update_catalog(sess, path_to_file, cols, table_class, skiprows=tables_skip_rows_dict[ex_table_name][0],
                               nrows=tables_skip_rows_dict[ex_table_name][1], sheet_name=sheet_name)
                sess.query(SupplierPriceSettings).filter(SupplierPriceSettings.price_code == None).delete()  # supplier_code
                sess.execute(update(SupplierPriceSettings).values(update_time=cast(func.regexp_substr(SupplierPriceSettings.update_time_str, r'\d+'), REAL)))

                # table_name = 'cols_fix'
                sheet_name = "ИсправНомПоУсл"
                table_class = ColsFix
                ex_table_name = "Исправ_Ном_по_Услов"
                cols = {"price_code": ["Код прайса"], "col_find": ["Столбец поиска"], "find": ["Найти"],
                        "change_type": ["Вариант исправления"], "col_change": ["Столбец исправления"], "set": ["Установить"]}
                update_catalog(sess, path_to_file, cols, table_class, skiprows=tables_skip_rows_dict[ex_table_name][0],
                               nrows=tables_skip_rows_dict[ex_table_name][1], sheet_name=sheet_name)
                sess.execute(update(ColsFix).values(find=func.upper(ColsFix.find)))
                # дублирование MI01, MI02 ... для MIK
                supplier_settings = sess.execute(select(ColsFix).where(func.length(ColsFix.price_code)==3)).scalars()
                for supplier_setting in supplier_settings:
                    price_codes = sess.execute(select(SupplierPriceSettings.price_code).where(
                        SupplierPriceSettings.supplier_code==supplier_setting.price_code)).scalars().all()
                    for price_code_cf in price_codes:
                        sess.execute(insert(ColsFix).values(price_code=price_code_cf, col_find=supplier_setting.col_find,
                                find=supplier_setting.find, change_type=supplier_setting.change_type,
                                col_change=supplier_setting.col_change, set=supplier_setting.set))

                # table_name = 'brands'
                sheet_name = "Справочник Бренды"
                table_class = Brands
                ex_table_name = "Бренды_"
                cols = {"correct_brand": ["Правильный Бренд"], "brand": ["Поиск"],
                        "mass_offers": ["Для подсчёта предложений в опте"], "base_price": ["Для базовой цены"], }
                update_catalog(sess, path_to_file, cols, table_class, skiprows=tables_skip_rows_dict[ex_table_name][0],
                               nrows=tables_skip_rows_dict[ex_table_name][1], sheet_name=sheet_name)
                sess.execute(update(Brands).values(brand_low=func.lower(Brands.brand.regexp_replace(r'\W|_', '', 'g'))))

                # table_name = 'supplier_goods_fix'
                sheet_name = "Исправление товаров поставщиков"
                table_class = SupplierGoodsFix
                ex_table_name = "Исправление_товаров_поставщиков"
                cols = {"supplier": ["Поставщик"], "import_setting": ["Настройка импорта прайса"], "key1": ["Ключ1"],
                        "article_s": ["Артикул поставщика"], "brand_s": ["Производитель поставщика"],
                        "name": ["Наименование"],
                        "brand": ["Производитель"], "article": ["Артикул"], "price_s": ["Цена поставщика"],
                        "sales_ban": ["Запрет продажи"], "original": ["Оригинал"],
                        "marketable_appearance": ["Товарный вид"],
                        "put_away_percent": ["Убрать %"], "put_away_count": ["Убрать шт"], "nomenclature": ["Номенклатура"],
                        "mult_s": ["Кратность поставщика"], "name_s": ["Наименование поставщика"]
                        }
                update_catalog(sess, path_to_file, cols, table_class, skiprows=tables_skip_rows_dict[ex_table_name][0],
                               nrows=tables_skip_rows_dict[ex_table_name][1], sheet_name=sheet_name)

                # table_name = 'price_compare_discount'
                sheet_name = "Скидки от цены конкурентов"
                table_class = PriceCompareDiscount
                ex_table_name = "Проценка_изменение_цен2"
                self.update_price_compare_discount(sess)
                # cols = {"suppliers_count": ["Конкурентов"], "less_500": ["<= 500"], "more_500": ["> 500 <= 1000"],
                #         "more_1000": ["> 1000 <= 5000"], "more_5000": ["> 5000 <= 15000"], "more_15000": ["> 15000 <= 30000"],
                #         "more_30000": ["> 30000"], }
                # update_catalog(sess, path_to_file, cols, table_class, skiprows=tables_skip_rows_dict[ex_table_name][0],
                # nrows=tables_skip_rows_dict[ex_table_name][1], sheet_name=sheet_name)

                sess.query(CatalogUpdateTime).filter(CatalogUpdateTime.catalog_name == base_name).delete()
                sess.add(CatalogUpdateTime(catalog_name=base_name, updated_at=new_update_time))

                sess.commit()

                self.log.add(LOG_ID, f"{base_name} обновлён [{str(datetime.datetime.now() - cur_time)[:7]}]",
                             f"<span style='color:{colors.green_log_color};font-weight:bold;'>{base_name}</span> обновлён "
                             f"[{str(datetime.datetime.now() - cur_time)[:7]}]")

                self.prices_update(sess)
                sess.commit()

        except (OperationalError, UnboundExecutionError) as db_ex:
            raise db_ex
        except Exception as ex:
            ex_text = traceback.format_exc()
            self.log.error(LOG_ID, f"update_price_settings_catalog_4_0 Error", ex_text)


    def prices_update(self, sess):
        self.log.add(LOG_ID, "price updating...")
        cur_time = datetime.datetime.now()

        # 1. Выносим условия ColsFix в переменные, чтобы сброс и расчет всегда совпадали 1-в-1
        colsfix_brand_cond = and_(
            TotalPrice_2._07supplier_code == ColsFix.price_code,
            ColsFix.col_find.in_(['Производитель поставщика', '14Производитель заполнен']),
            ColsFix.col_change.in_(['05Цена', 'Цена поставщика']),
            ColsFix.find.isnot(None),
            or_(
                and_(
                    ColsFix.col_find == 'Производитель поставщика',
                    func.upper(func.trim(TotalPrice_2.brand_s)) == func.upper(func.trim(ColsFix.find))
                ),
                and_(
                    ColsFix.col_find == '14Производитель заполнен',
                    func.upper(func.trim(TotalPrice_2._14brand_filled_in)) == func.upper(func.trim(ColsFix.find))
                )
            )
        )

        colsfix_code_cond = and_(
            TotalPrice_2._07supplier_code == ColsFix.price_code,
            ColsFix.col_find == '15КодТутОптТорг',
            ColsFix.col_change.in_(['05Цена', 'Цена поставщика']),
            ColsFix.find.isnot(None),
            func.upper(func.trim(TotalPrice_2._15code_optt)) == func.upper(func.trim(ColsFix.find))
        )

        # 2. Помечаем строки для пересчета (_05price_plus = None)
        sess.execute(
            update(TotalPrice_2)
            .where(or_(colsfix_brand_cond, colsfix_code_cond))
            .values(_05price_plus=None)
        )

        # 3. Откатываем цены к базовой clear_price для помеченных строк
        sess.execute(
            update(TotalPrice_2)
            .where(TotalPrice_2._05price_plus.is_(None))
            .values(
                _05price=TotalPrice_2.clear_price,
                _05price_protected=TotalPrice_2.clear_price
            )
        )

        # 4. Пересчет валюты
        sess.execute(
            update(TotalPrice_2)
            .where(
                and_(
                    TotalPrice_2._05price_plus.is_(None),
                    TotalPrice_2.currency_s.isnot(None),
                    func.upper(func.trim(TotalPrice_2.currency_s)) == ExchangeRate.code
                )
            )
            .values(
                _05price=TotalPrice_2._05price * ExchangeRate.rate,
                _05price_protected=TotalPrice_2._05price_protected * ExchangeRate.rate
            )
        )

        # 5. Защита от резкого падения цены
        protected_floor = LastPrice.price * (1 - SuppliersForm.max_price_drop_pct)
        sess.execute(
            update(TotalPrice_2)
            .where(
                and_(
                    TotalPrice_2._05price_plus.is_(None),
                    SuppliersForm.setting == TotalPrice_2._07supplier_code,
                    SuppliersForm.max_price_drop_pct > 0,
                    LastPrice.art_brand_07 == func.upper(func.concat(TotalPrice_2._15code_optt, TotalPrice_2._07supplier_code)),
                    TotalPrice_2._05price_protected < protected_floor
                )
            )
            .values(_05price_protected=protected_floor)
        )

        # 6. Наценки/скидки из FileSettings (одним SQL-запросом вместо цикла)
        sign_expr = case(
            (FileSettings.change_price_type.in_(("- X %", "- Х %")), -1.0),
            (FileSettings.change_price_type.in_(("+ X %", "+ Х %")), 1.0),
            else_=0.0
        )
        # Безопасное приведение значения наценки/скидки
        fs_val_clean = func.nullif(func.trim(func.replace(cast(FileSettings.change_price_val, String), ',', '.')), '')
        fs_mult = 1.0 + (sign_expr * cast(fs_val_clean, Numeric))

        sess.execute(
            update(TotalPrice_2)
            .where(
                and_(
                    TotalPrice_2._05price_plus.is_(None),
                    TotalPrice_2._07supplier_code == FileSettings.price_code,
                    FileSettings.change_price_type.in_(("- X %", "+ X %", "- Х %", "+ Х %")),
                    fs_val_clean.isnot(None)
                )
            )
            .values(
                _05price=TotalPrice_2._05price * fs_mult,
                _05price_protected=TotalPrice_2._05price_protected * fs_mult
            )
        )

        # 7. Скидки из ColsFix по брендам (строго для _05price_plus IS NULL)
        colsfix_mult = 1.0 + cast(func.nullif(func.trim(func.replace(ColsFix.set, ',', '.')), ''), Numeric)

        sess.execute(
            update(TotalPrice_2)
            .where(and_(TotalPrice_2._05price_plus.is_(None), colsfix_brand_cond))
            .values(
                _05price=TotalPrice_2._05price * colsfix_mult,
                _05price_protected=TotalPrice_2._05price_protected * colsfix_mult
            )
        )

        # 8. Скидки из ColsFix по коду ТутОптТорг (строго для _05price_plus IS NULL)
        sess.execute(
            update(TotalPrice_2)
            .where(and_(TotalPrice_2._05price_plus.is_(None), colsfix_code_cond))
            .values(
                _05price=TotalPrice_2._05price * colsfix_mult,
                _05price_protected=TotalPrice_2._05price_protected * colsfix_mult
            )
        )

        # 9. Расчет итоговой цены _05price_plus с учетом праздничной наценки
        holiday_cond = [
            (
                and_(
                    TotalPrice_2._04count > 0,
                    TotalPrice_2.markup_holidays > TotalPrice_2._05price_protected * TotalPrice_2._04count
                ),
                TotalPrice_2.markup_holidays / TotalPrice_2._04count
            )
        ]
        sess.execute(
            update(TotalPrice_2)
            .where(TotalPrice_2._05price_plus.is_(None))
            .values(_05price_plus=case(*holiday_cond, else_=TotalPrice_2._05price_protected))
        )

        # 10. Корректировка цены под минимальный лот
        max_lot = func.greatest(SuppliersForm.supplier_min_lot_int, SuppliersForm.supplier_weekend_min_lot_int)
        lot_cond = [
            (
                and_(TotalPrice_2._06mult_new > 0, max_lot / TotalPrice_2._06mult_new >= TotalPrice_2._05price_plus),
                max_lot / TotalPrice_2._06mult_new
            )
        ]
        sess.execute(
            update(TotalPrice_2)
            .where(
                and_(
                    SuppliersForm.setting == TotalPrice_2._07supplier_code,
                    TotalPrice_2._06mult_new * TotalPrice_2._05price_plus < max_lot
                )
            )
            .values(_05price_plus=case(*lot_cond, else_=max_lot))
        )

        self.log.add(LOG_ID, f"price updated [{str(datetime.datetime.now() - cur_time)[:7]}]")


    def prices_update_old(self, sess):
        # Обновление цен по ИсправНомПоУсл (для всех currency_s)
        self.log.add(LOG_ID, f"price updating...")
        cur_time = datetime.datetime.now()
        # price_conditions = [(and_(TotalPrice_2.currency_s != None, func.upper(TotalPrice_2.currency_s) == ExchangeRate.code),
        #                     TotalPrice_2.price_s * ExchangeRate.rate *
        #                      (1 + cast(func.regexp_replace(ColsFix.set, ',', '.'), Numeric(12, 2)))),]
        # sess.execute(update(TotalPrice_2).where(and_(ColsFix.col_change == '05Цена', ColsFix.col_find.in_(
        #     ['Производитель поставщика', '14Производитель заполнен']),
        #                                              TotalPrice_2._07supplier_code == ColsFix.price_code,
        #                                              TotalPrice_2._14brand_filled_in == ColsFix.find,
        #                                              ColsFix.find != None)).values(
        #     _05price=case(*price_conditions, else_=TotalPrice_2.price_s * (1 + cast(func.regexp_replace(ColsFix.set, ',', '.'), Numeric(12, 2)))),
        #     _05price_plus=None))


        sess.execute(update(TotalPrice_2).where(or_(
            and_(ColsFix.col_change == '05Цена', ColsFix.col_find.in_(
                ['Производитель поставщика', '14Производитель заполнен']), 
                TotalPrice_2._07supplier_code == ColsFix.price_code,
                TotalPrice_2._14brand_filled_in == ColsFix.find),
            and_(ColsFix.price_code == TotalPrice_2._07supplier_code, ColsFix.col_find == '15КодТутОптТорг',
                    ColsFix.col_change == '05Цена', TotalPrice_2._15code_optt == ColsFix.find)
                )).values(_05price_plus=None))

        sess.execute(update(TotalPrice_2).where(TotalPrice_2._05price_plus==None
                        ).values(_05price=TotalPrice_2.clear_price, _05price_protected=TotalPrice_2.clear_price))

        # расчёт валюты
        sess.execute(update(TotalPrice_2).where(and_(TotalPrice_2._05price_plus==None, TotalPrice_2.currency_s != None,
                                        func.upper(TotalPrice_2.currency_s) == ExchangeRate.code)).values(
                _05price=TotalPrice_2._05price * ExchangeRate.rate,
                _05price_protected=TotalPrice_2._05price_protected * ExchangeRate.rate))
        # Защита цены
        sess.execute(update(TotalPrice_2).where(and_(SuppliersForm.setting == TotalPrice_2._07supplier_code, 
                SuppliersForm.max_price_drop_pct > 0, TotalPrice_2._05price_plus==None,
                LastPrice.art_brand_07 == func.upper(func.concat(TotalPrice_2._15code_optt, TotalPrice_2._07supplier_code)),
                TotalPrice_2._05price_protected < LastPrice.price * (1 - SuppliersForm.max_price_drop_pct)
                )).values(_05price_protected=LastPrice.price * (1 - SuppliersForm.max_price_drop_pct)))

        # Настройка строк: Вариант изменения цены
        results = (sess.query(distinct(FileSettings.price_code), 
                                FileSettings.change_price_type,
                                FileSettings.change_price_val
                ).where(FileSettings.change_price_type.in_(("- X %", "+ X %", "- Х %", "+ Х %"))).all())

        for code, change_type, val in results:
            try:
                # Берём первый символ (знак) из change_type и добавляем значение
                sign = change_type[0]
                percent_val = float(f"{sign}{val}")
                # settings_with_percent[code] = percent_val
                sess.execute(update(TotalPrice_2).where(and_(TotalPrice_2._05price_plus==None, 
                                                            TotalPrice_2._07supplier_code == code)
                                        ).values(_05price=TotalPrice_2._05price * (1 + percent_val),
                                _05price_protected=TotalPrice_2._05price_protected * (1 + percent_val)))
            except (ValueError, TypeError):
                # Пропускаем некорректные значения
                continue

        
        # sess.execute(update(TotalPrice_2).where(and_(ColsFix.col_change == '05Цена', ColsFix.col_find.in_(
        #     ['Производитель поставщика', '14Производитель заполнен']),
        #                                              TotalPrice_2._07supplier_code == ColsFix.price_code,
        #                                              TotalPrice_2._14brand_filled_in == ColsFix.find,
        #                                              ColsFix.find != None, TotalPrice_2.currency_s != None,
        #                                              func.upper(TotalPrice_2.currency_s) == ExchangeRate.code)).values(
        #     _05price=TotalPrice_2.clear_price * ExchangeRate.rate * (1 + cast(func.regexp_replace(ColsFix.set, ',', '.'), Numeric(12, 2))),
        #     _05price_protected=TotalPrice_2.clear_price * ExchangeRate.rate * (1 + cast(func.regexp_replace(ColsFix.set, ',', '.'), Numeric(12, 2))),
        #     _05price_plus=None))

        # currency_s == None
        join_condition = and_(
            TotalPrice_2._07supplier_code == ColsFix.price_code,
            ColsFix.col_find.in_(['Производитель поставщика', '14Производитель заполнен']),
            ColsFix.col_change.in_(['05Цена', 'Цена поставщика']),
            or_(
                and_(
                    ColsFix.col_find == 'Производитель поставщика',
                    func.upper(TotalPrice_2.brand_s) == func.upper(func.trim(ColsFix.find))
                ),
                and_(
                    ColsFix.col_find == '14Производитель заполнен',
                    func.upper(TotalPrice_2._14brand_filled_in) == func.upper(func.trim(ColsFix.find))
                )
            )
        )

        # Преобразуем строковое поле set (с заменой запятой на точку) в число прямо в SQL
        multiplier = 1.0 + cast(func.replace(ColsFix.set, ',', '.'), Numeric)

        stmt = (
            update(TotalPrice_2)
            .where(join_condition)
            .values(
                _05price=TotalPrice_2._05price * multiplier,
                _05price_protected=TotalPrice_2._05price_protected * multiplier,
            )
        )

        sess.execute(stmt)
        
        # sess.execute(update(TotalPrice_2).where(and_(TotalPrice_2._07supplier_code == ColsFix.price_code, 
        #                                              ColsFix.col_change == '05Цена', ColsFix.col_find.in_(
        #         ['Производитель поставщика', '14Производитель заполнен']), TotalPrice_2._05price_plus==None)).values(
        #     _05price=TotalPrice_2._05price * (1 + cast(func.regexp_replace(ColsFix.set, ',', '.'), Numeric(12, 2))),
        #     _05price_protected=TotalPrice_2._05price_protected * (1 + cast(func.regexp_replace(ColsFix.set, ',', '.'), Numeric(12, 2)))))

        # sess.execute(update(TotalPrice_2).where(and_(ColsFix.col_change == '05Цена', ColsFix.col_find.in_(
        #     ['Производитель поставщика', '14Производитель заполнен']),
        #                                              TotalPrice_2._07supplier_code == ColsFix.price_code,
        #                                              TotalPrice_2._14brand_filled_in == ColsFix.find,
        #                                              ColsFix.find != None,
        #                                              TotalPrice_2.currency_s == None, )).values(
        #     _05price=TotalPrice_2.clear_price * (1 + cast(func.regexp_replace(ColsFix.set, ',', '.'), Numeric(12, 2))),
        #     _05price_protected=TotalPrice_2.clear_price * (1 + cast(func.regexp_replace(ColsFix.set, ',', '.'), Numeric(12, 2))),
        #     _05price_plus=None))


        req = update(TotalPrice_2).where(
            and_(ColsFix.price_code == TotalPrice_2._07supplier_code, ColsFix.col_find == '15КодТутОптТорг',
                    ColsFix.col_change == '05Цена', TotalPrice_2._15code_optt == ColsFix.find)
            ).values(_05price=TotalPrice_2._05price * (1 + cast(ColsFix.set.regexp_replace(',', '.', 'g'), Numeric(12, 2))),
                        _05price_protected=TotalPrice_2._05price_protected * (1 + cast(ColsFix.set.regexp_replace(',', '.', 'g'), Numeric(12, 2))))
        sess.execute(req)

        conditions = [(and_(TotalPrice_2._04count > 0,
                            TotalPrice_2.markup_holidays > TotalPrice_2._05price_protected * TotalPrice_2._04count),
                        TotalPrice_2.markup_holidays / TotalPrice_2._04count)]
        sess.execute(update(TotalPrice_2).where(TotalPrice_2._05price_plus == None).
                values(_05price_plus=case(*conditions, else_=TotalPrice_2._05price_protected)))
        
        # корректировка цены под лот
        max_lot = func.greatest(SuppliersForm.supplier_min_lot_int, SuppliersForm.supplier_weekend_min_lot_int)
        price_cond = [
            (max_lot / TotalPrice_2._06mult_new >= TotalPrice_2._05price_plus,
            max_lot / TotalPrice_2._06mult_new),
        ]
    
        sess.execute(update(TotalPrice_2).where(and_(SuppliersForm.setting == TotalPrice_2._07supplier_code,
                                            TotalPrice_2._06mult_new * TotalPrice_2._05price_plus < max_lot)
                                            ).values(_05price_plus=case(*price_cond, else_=max_lot)))
        self.log.add(LOG_ID, f"price updated [{str(datetime.datetime.now() - cur_time)[:7]}]")

    def working_files_price_compare(self):
        try:
            cur_time = datetime.datetime.now()

            with session() as sess:
                for_price_compare = sess.execute(select(SupplierPriceSettings.price_code).where(and_(func.upper(SupplierPriceSettings.for_price_compare)=='ДА',
                                                                                                     func.upper(SupplierPriceSettings.calculate)=='ДА',
                                                                                                     PriceReport.price_code==SupplierPriceSettings.price_code,
                                                                                                     or_(PriceReport.prices_compared_at==None,
                                                                                                         PriceReport.prices_compared_at < PriceReport.updated_at)))).scalars().all()
                # print(for_price_compare)
            if not for_price_compare:
                return

            self.log.add(LOG_ID, f"{for_price_compare=}")
            for price_code in for_price_compare:
                inspct = inspect(engine)
                if inspct.has_table(PriceCompareTmp.__tablename__):
                    PriceCompareTmp.__table__.drop(engine)

                Base_compare.metadata.create_all(engine)

                with session() as sess:
                    cur_price_time = datetime.datetime.now()
                    self.log.add(LOG_ID, f"{price_code} ...")
                    sess.execute(text(f"ALTER TABLE {PriceCompareTmp.__tablename__} SET (autovacuum_enabled = false);"))
                    sess.commit()

                    # load rows
                    cols_for_price = [TotalPrice_1.price_s, TotalPrice_1._15code_optt, TotalPrice_1._07supplier_code,]
                    cols_for_price = {i: i.__dict__['name'] for i in cols_for_price}
                    price = select(*cols_for_price.keys()).where(TotalPrice_1._07supplier_code == price_code)
                    sess.execute(insert(PriceCompareTmp).from_select(cols_for_price.values(), price))
                    # set _05price
                    sess.execute(update(PriceCompareTmp).where(SupplierPriceSettings.price_code == price_code).values(
                        _05price=PriceCompareTmp.price_s * (1 + SupplierPriceSettings.for_price_compare_discount)))

                    added_rows, added_rows_1, added_rows_2 = update_count_in_price_compare_catalog(sess, price_code, PriceCompareTmp)
                    self.log.add(LOG_ID, f"{price_code} Добавлено в справочник для проценок: {added_rows} ({added_rows_1} + {added_rows_2})")
                    old_rows = update_price_in_price_compare_catalog(sess)
                    if old_rows:
                        self.log.add(LOG_ID, f"{price_code} Удалено из price_compare_catalog: {old_rows}")

                    sess.execute(update(PriceReport).where(PriceReport.price_code==price_code).values(prices_compared_at=datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")))
                    sess.commit()
                    self.log.add(LOG_ID, f"{price_code} Готов [{str(datetime.datetime.now() - cur_price_time)[:7]}]")

                PriceCompareTmp.__table__.drop(engine)

            self.log.add(LOG_ID, f"Сравнение цен в рабочих прайсах закончено [{str(datetime.datetime.now() - cur_time)[:7]}]")

        except (OperationalError, UnboundExecutionError) as db_ex:
            raise db_ex
        except Exception as ex:
            ex_text = traceback.format_exc()
            self.log.error(LOG_ID, f"working_files_price_compare Error", ex_text)

    def update_price_compare_discount(self, sess):
        sess.execute(delete(PriceCompareDiscount))
        sess.execute(text(f"ALTER SEQUENCE {PriceCompareDiscount.__tablename__}_id_seq restart 1"))

        path_to_file = fr"{settings_data['catalogs_dir']}\4.0 Настройка прайсов поставщиков.xlsx"
        tables_skip_rows_dict = get_tables_skip_row_dict(path_to_file)

        df = pd.read_excel(path_to_file, na_filter=False, sheet_name='Скидки от цены конкурентов',
                           skiprows=tables_skip_rows_dict['Проценка_изменение_цен2'][0], nrows=1)
        cols = []
        start_append_flag = False
        for c in df:
            if start_append_flag:  # skip first cols
                if str(c).startswith('Unnamed:'):
                    break
                cols.append(c)
            elif c == 'Конкурентов':
                start_append_flag = True
                cols.append(c)
        # print(cols)
        new_df = pd.read_excel(path_to_file, usecols=[*cols], na_filter=False, sheet_name='Скидки от цены конкурентов',
                               skiprows=tables_skip_rows_dict['Проценка_изменение_цен2'][0], nrows=tables_skip_rows_dict['Проценка_изменение_цен2'][1])
        # cols.remove('Конкурентов')
        new_df = new_df.reindex(columns=[*cols])
        price_conditions = []
        for row in new_df.values:
            # print(row)
            for i, rng in enumerate(row[1:], start=1):
                # print(f"[{row[0]}] ({cols[i]}) : {rng}")
                price_conditions.append(PriceCompareDiscount(suppliers_count=str(row[0]), price_condition=str(cols[i]).replace('≤', '<=').replace('≥', '>='),
                                                             price_mult=float(rng)))
                # sess.add(PriceCompareDiscount())
        sess.add_all(price_conditions)
            # print(row['Конкурентов'])


    # def update_price_settings_catalog_3_0(self):
    #     try:
    #         path_to_file = fr"{settings_data['3_cond_dir']}\3.0 Условия.xlsx"
    #         base_name = os.path.basename(path_to_file)
    #         new_update_time = datetime.datetime.fromtimestamp(os.path.getmtime(path_to_file)).strftime("%Y-%m-%d %H:%M:%S")
    #         with session() as sess:
    #             req = select(CatalogUpdateTime.updated_at).where(CatalogUpdateTime.catalog_name == base_name)
    #             last_time_update = sess.execute(req).scalar()
    #
    #             if last_time_update and str(last_time_update) >= new_update_time:
    #                 return
    #             cur_time = datetime.datetime.now()
    #             self.log.add(LOG_ID, f"Обновление {base_name} ...",
    #                          f"Обновление <span style='color:{colors.green_log_color};font-weight:bold;'>{base_name}</span> ...")
    #
    #             table_name = 'data07_14'
    #             table_class = Data07_14
    #             cols = {"works": ["Работаем?"], "update_time": ["Период обновления не более"], "setting": ["Настройка"],
    #                     "max_decline": ["Макс снижение от базовой цены"], "correct": ["Правильное"],
    #                     "markup_pb": ["Наценка ПБ"], "code_pb_p": ["Код ПБ_П"]}
    #             sheet_name = "07&14Данные"
    #             update_catalog(sess, path_to_file, cols, table_name, table_class, sheet_name=sheet_name)
    #             sess.execute(update(Data07_14).values(correct=func.upper(Data07_14.correct)))
    #
    #             table_name = 'data07'
    #             table_class = Data07
    #             cols = {"works": ["Работаем?"], "update_time": ["Период обновления не более"], "setting": ["Настройка"],
    #                     "to_price": ["В прайс"], "delay": ["Отсрочка"], "sell_os": ["Продаём для ОС"], "markup_os": ["Наценка для ОС"],
    #                     "max_decline": ["Макс снижение от базовой цены"],
    #                     "markup_holidays": ["Наценка на праздники (1,02)"], "markup_R": ["Наценка Р"],
    #                     "min_markup": ["Мин наценка"], "min_wholesale_markup": ["Мин опт наценка"],
    #                     "markup_wholesale": ["Наценка на оптовые товары"], "grad_step": ["Шаг градации"],
    #                     "wholesale_step": ["Шаг опт"], "access_pp": ["Разрешения ПП"], "unload_percent": ["% Отгрузки"]}
    #             sheet_name = "07Данные"
    #             update_catalog(sess, path_to_file, cols, table_name, table_class, sheet_name=sheet_name)
    #
    #             # table_name = 'data15'
    #             # table_class = Data15
    #             # cols = {"code_15": ["15"], "offers_wholesale": ["Предложений опт"], "price_b": ["ЦенаБ"]}
    #             # sheet_name = "15Данные"
    #             # update_catalog(sess, path_to_file, cols, table_name, table_class, sheet_name=sheet_name)
    #
    #             table_name = 'data09'
    #             table_class = Data09
    #             cols = {"put_away_zp": ["УбратьЗП"], "reserve_count": ["ШтР"], "code_09": ["09"]}
    #             sheet_name = "09Данные"
    #             update_catalog(sess, path_to_file, cols, table_name, table_class, sheet_name=sheet_name)
    #
    #             table_name = 'buy_for_os'
    #             table_class = Buy_for_OS
    #             cols = {"buy_count": ["Количество закупок"], "article_producer": ["АртикулПроизводитель"]}
    #             sheet_name = "Закупки для ОС"
    #             update_catalog(sess, path_to_file, cols, table_name, table_class, sheet_name=sheet_name)
    #
    #             table_name = 'reserve'
    #             table_class = Reserve
    #             cols = {"code_09": ["09Код"], "reserve_count": ["ШтР"], "code_07": ["07Код"]}
    #             sheet_name = "Резерв_да"
    #             update_catalog(sess, path_to_file, cols, table_name, table_class, sheet_name=sheet_name)
    #
    #             # table_name = 'sale_dk'
    #             # table_class = SaleDK
    #             # cols = {"price_code": ["Код покупателя / прайса поставщика"], "agr": ["Атрибут"], "val": ["Значение"]}
    #             # sheet_name = "СкидкиДК"
    #             # update_catalog(sess, path_to_file, cols, table_name, table_class, sheet_name=sheet_name)
    #
    #             # table_name = 'brands_3'
    #             # table_class = Brands_3
    #             # cols = {"correct": ["Сюда правильное"], "zp_brands_setting": ["Настройка ЗП и Брендов"], "brand": ["Бренд"],
    #             #         "short_name": ["Короткое наименование бренда"], }
    #             # sheet_name = "Справочник_Бренд3"
    #             # update_catalog(sess, path_to_file, cols, table_name, table_class, sheet_name=sheet_name)
    #             # # unique rows
    #             # uniques_rows_id = select(func.max(Brands_3.id)).group_by(Brands_3.correct, Brands_3.zp_brands_setting)
    #             # sess.query(Brands_3).where(Brands_3.id.not_in(uniques_rows_id)).delete()
    #
    #             table_name = 'suppliers_form'
    #             table_class = SuppliersForm
    #             cols = {"rating": ["Рейтинг поставщика"], "setting": ["Настройка"], "days": ["Дни трансляции"], }
    #             sheet_name = "Анкета поставщика"
    #             update_catalog(sess, path_to_file, cols, table_name, table_class, sheet_name=sheet_name)
    #
    #             table_name = 'buyers_form'
    #             table_class = BuyersForm
    #             # "us_set": ["Установить УС"],
    #             cols = {"name": ["Наименование"], "name2": ["Наименование2"], "buyer_code": ["Код покупателя"],
    #                     "price_name": ["Имя прайса"], "file_name": ["Имя файла"], "file_extension": ["Расширение файла"],
    #                     "buyer_price_code": ["Код прайса покупателя"], "main_price": ["Основной прайс"],
    #                     "zp_brands_setting": ["Настройка ЗП и Брендов"], "included": ["Включен?"],
    #                     "period": ["Срок"], "us_buyer_req": ["УС по требованиям покупателя"], "us_current": ["УС текущий"],
    #                     "us_was": ["УС была"], "us_change": ["УС Изменения"], "us_above": ["Уровень сервиса не ниже"],
    #                     "vp_dynamic": ["Динамика ВП"], "val_dynamic": ["Динамика Вал"],
    #                     "d_val_was": ["Д Вал была"], "d_change": ["Д изменения"], "rise_markup": ["Доп наценка рост"],
    #                     "costs": ["Издержки"], "final_markup": ["Итоговая наценка"],
    #                     "markup_buyer_wh": ["Наценка покупателя опт"], "name_check": ["Прохождение наименования"],
    #                     "short_name": ["Короткое наименование"], "delay": ["Отсрочка дней"],
    #                     "kb_price": ["КБ цены"], "percent": ["Проценты за период"], "base_price_tolerance_pct": ["base_price_tolerance_pct"],
    #                     "max_rows": ["Максимум строк"], "max_rise": ["Максимальный рост"], "max_fall": ["Максимальное снижение"],
    #                     "quality_markup": ["Наценка качество приёма товара"], "sell_for_kos": ["Продаём для К.ОС"],
    #                     "kos_markup": ["Наценка для К.ОС"], "emails": ["Адрес для прайсов"], "send_days": ["Дни отправки"],
    #                     "time1": ["Время 1"], "time2": ["Время 2"], "time3": ["Время 3"], "time4": ["Время 4"],
    #                     "time5": ["Время 5"], "time6": ["Время 6"], "for_send": ["Рассылка"], "col_1": ["1 Столбец в прайсе"],
    #                     "col_2": ["2 Столбец в прайсе"], "col_3": ["3 Столбец в прайсе"], "col_4": ["4 Столбец в прайсе"],
    #                     "col_5": ["5 Столбец в прайсе"], "col_6": ["6 Столбец в прайсе"], "col_7": ["7 Столбец в прайсе"],
    #                     }
    #             sheet_name = "Анкета покупателя"
    #             update_catalog(sess, path_to_file, cols, table_name, table_class, sheet_name=sheet_name)
    #
    #             # sess.execute(update(TotalPrice_2).values(count=TotalPrice_2._04count))
    #             # sess.execute(update(TotalPrice_2).where(TotalPrice_2.reserve_count > 0).values(count=TotalPrice_2._04count - TotalPrice_2.reserve_count))
    #             # sess.execute(update(TotalPrice_2).values(mult_less=None))
    #             # sess.execute(update(TotalPrice_2).where(TotalPrice_2.count < TotalPrice_2._06mult_new).values(mult_less='-'))
    #             sess.commit()
    #
    #             sess.query(CatalogUpdateTime).filter(CatalogUpdateTime.catalog_name == base_name).delete()
    #             sess.add(CatalogUpdateTime(catalog_name=base_name, updated_at=new_update_time))
    #
    #             sess.commit()
    #             self.log.add(LOG_ID, f"{base_name} обновлён [{str(datetime.datetime.now() - cur_time)[:7]}]",
    #                          f"<span style='color:{colors.green_log_color};font-weight:bold;'>{base_name}</span> обновлён "
    #                          f"[{str(datetime.datetime.now() - cur_time)[:7]}]")
    #             return 1
    #
    #     except (OperationalError, UnboundExecutionError) as db_ex:
    #         raise db_ex
    #     except Exception as ex:
    #         ex_text = traceback.format_exc()
    #         self.log.error(LOG_ID, f"update_price_settings_catalog_3_0 Error", ex_text)
    #     return None

    def update_price_settings_catalog_4_0_cond(self):
        try:
            path_to_file = fr"{settings_data['3_cond_dir']}\4.0 Условия.xlsx"
            base_name = os.path.basename(path_to_file)
            new_update_time = datetime.datetime.fromtimestamp(os.path.getmtime(path_to_file)).strftime("%Y-%m-%d %H:%M:%S")
            with session() as sess:
                req = select(CatalogUpdateTime.updated_at).where(CatalogUpdateTime.catalog_name == base_name)
                last_time_update = sess.execute(req).scalar()

                if last_time_update and str(last_time_update) >= new_update_time:
                    return
                cur_time = datetime.datetime.now()
                self.log.add(LOG_ID, f"Обновление {base_name} ...",
                             f"Обновление <span style='color:{colors.green_log_color};font-weight:bold;'>{base_name}</span> ...")

                tables_skip_rows_dict = get_tables_skip_row_dict(path_to_file)
                # print(tables_skip_rows_dict)

                # table_name = 'cross_brand_type_markup_pct'
                sheet_name = "Разрешения и наценки"
                ex_table_name = "cross_brand_type_markup_pct"
                table_class = CrossBrandTypeMarkupPct
                # "short_name": ["short_name"]
                cols = {"customer_brand_alias": ["customer_brand_alias"], "supplier_price_code": ["supplier_price_code"],
                        "normalized_brand": ["normalized_brand"], "customer_price_code": ["customer_price_code"],
                        "direct_supplier_customer_markup_pct": ["direct_supplier_customer_markup_pct"],
                        "customer_brand": ["customer_brand"],
                        "customer_period_markup_pct": ["customer_period_markup_pct"],
                        "customer_min_markup_pct": ["customer_min_markup_pct"], "floor_markup_pct": ["floor_markup_pct"],
                        "starting_markup_pct": ["starting_markup_pct"], "grad_step_pct": ["grad_step_pct"],
                        "unique_starting_markup_pct": ["unique_starting_markup_pct"],
                        "opt_starting_markup_pct": ["opt_starting_markup_pct"],
                        "supplier_customer_sales_share_pct": ["supplier_customer_sales_share_pct"],
                        "unique_grad_step_pct": ["unique_grad_step_pct"], "opt_grad_step_pct": ["opt_grad_step_pct"], }
                update_catalog(sess, path_to_file, cols, table_class, skiprows=tables_skip_rows_dict[ex_table_name][0],
                               nrows=tables_skip_rows_dict[ex_table_name][1], sheet_name=sheet_name)

                # sheet_names = []
                # df = pd.ExcelFile(path_to_file)
                # for c in df.sheet_names:
                #     if str(c).startswith('cross_brand_type_markup_pct'):
                #         sheet_names.append(c)
                # if sheet_names:
                #     update_catalog(sess, path_to_file, cols, table_name, table_class, sheet_name=sheet_names[0])
                # if len(sheet_names) > 1:
                #     for sh in sheet_names[1:]:
                #         update_catalog(sess, path_to_file, cols, table_name, table_class, sheet_name=sh, del_table=False)

                sess.execute(update(CrossBrandTypeMarkupPct).values(normalized_brand=func.upper(CrossBrandTypeMarkupPct.normalized_brand)))
                # short_name=func.upper(CrossBrandTypeMarkupPct.short_name),

                # table_name = 'data07_14'
                sheet_name = "07&14Данные"
                table_class = Data07_14
                ex_table_name = "_07_14Данные"
                # "max_decline": ["Макс снижение от базовой цены"]
                cols = {"works": ["Работаем?"], "update_time": ["Период обновления не более"], "setting": ["Настройка"],
                        "correct": ["Правильное"], "markup_pb": ["Наценка ПБ"], "code_pb_p": ["Код ПБ_П"]}
                update_catalog(sess, path_to_file, cols, table_class, skiprows=tables_skip_rows_dict[ex_table_name][0],
                               nrows=tables_skip_rows_dict[ex_table_name][1], sheet_name=sheet_name)
                sess.execute(update(Data07_14).values(correct=func.upper(Data07_14.correct)))

                # table_name = 'data07'
                sheet_name = "07Данные"
                table_class = Data07
                ex_table_name = "_07Данные"
                # "max_decline": ["Макс снижение от базовой цены"],
                cols = {"works": ["Работаем?"], "update_time": ["Период обновления не более"], "setting": ["Настройка"],
                        "to_price": ["В прайс"], "delay": ["Отсрочка"], "sell_os": ["Продаём для ОС"],
                        "markup_holidays": ["Наценка на праздники (1,02)"], "markup_R": ["Наценка Р"],
                        "min_markup": ["Мин наценка"], "min_wholesale_markup": ["Мин опт наценка"],
                        "markup_wholesale": ["Наценка на оптовые товары"], "grad_step": ["Шаг градации"],
                        "wholesale_step": ["Шаг опт"], "access_pp": ["Разрешения ПП"], "unload_percent": ["% Отгрузки"]}
                # "markup_os": ["Наценка для ОС"],
                update_catalog(sess, path_to_file, cols, table_class, skiprows=tables_skip_rows_dict[ex_table_name][0],
                               nrows=tables_skip_rows_dict[ex_table_name][1], sheet_name=sheet_name)

                # table_name = 'data09'
                sheet_name = "09Данные"
                table_class = Data09
                ex_table_name = "_09Данные"
                cols = {"reserve_count": ["ШтР"], "code_09": ["09"], }  # "put_away_zp": ["УбратьЗП"]
                update_catalog(sess, path_to_file, cols, table_class, skiprows=tables_skip_rows_dict[ex_table_name][0],
                               nrows=tables_skip_rows_dict[ex_table_name][1], sheet_name=sheet_name)
                # sess.execute(update(Data09).where(Data09.put_away_zp.is_(None)).values(put_away_zp='все'))

                # table_name = 'buy_for_os'
                sheet_name = "Закупки для ОС"
                table_class = Buy_for_OS
                ex_table_name = "Закупки_для_ОС"
                cols = {"buy_count": ["Количество закупок"], "article_producer": ["АртикулПроизводитель"]}
                update_catalog(sess, path_to_file, cols, table_class, skiprows=tables_skip_rows_dict[ex_table_name][0],
                               nrows=tables_skip_rows_dict[ex_table_name][1], sheet_name=sheet_name)

                # table_name = 'reserve'
                # sheet_name = "Резерв_да"
                # table_class = Reserve
                # ex_table_name = "Резерв_да"
                # cols = {"code_09": ["09Код"], "reserve_count": ["ШтР"], "code_07": ["07Код"]}
                # update_catalog(sess, path_to_file, cols, table_class, skiprows=tables_skip_rows_dict[ex_table_name][0],
                # nrows=tables_skip_rows_dict[ex_table_name][1], sheet_name=sheet_name)

                # table_name = 'suppliers_form'
                sheet_name = "Анкета поставщика"
                table_class = SuppliersForm
                ex_table_name = "Анкета_поставщика"
                # "use_ru_dictionary": ["use_ru_dictionary"],
                cols = {"rating": ["Рейтинг поставщика"], "setting": ["Настройка"],
                        "supplier_min_lot_int": ["supplier_min_lot_int"],
                        "supplier_weekend_min_lot_int": ["supplier_weekend_min_lot_int"], "days": ["Дни трансляции"],
                        "supplier_weekend_markup_pct": ["supplier_weekend_markup_pct"],
                        "price_age_for_notification_hours": ["price_age_for_notification_hours"],
                        "price_update_notification_emails": ["price_update_notification_emails"],
                        "max_price_drop_pct": ["max_price_drop_pct"],
                        }
                update_catalog(sess, path_to_file, cols, table_class, skiprows=tables_skip_rows_dict[ex_table_name][0],
                               nrows=tables_skip_rows_dict[ex_table_name][1], sheet_name=sheet_name)

                # table_name = 'buyers_form'
                sheet_name = "Анкета покупателя"
                table_class = BuyersForm
                ex_table_name = "Анкета_покупателя"
                # "us_set": ["Установить УС"], "kos_markup": ["Наценка для К.ОС"], "markup_buyer_wh": ["Наценка покупателя опт"],
                # "final_markup": ["Итоговая наценка"], "d_val_was": ["Д Вал была"], "rise_markup": ["Доп наценка рост"],
                # "val_dynamic": ["Динамика Вал"], "vp_dynamic": ["Динамика ВП"], "d_change": ["Д изменения"],
                # "kb_price": ["КБ цены"], "costs": ["Издержки"], "short_name": ["Короткое наименование"]

                cols = {"name": ["Наименование"], "name2": ["Наименование2"], "buyer_code": ["Код покупателя"],
                        "price_name": ["Имя прайса"], "file_name": ["Имя файла"], "file_extension": ["Расширение файла"],
                        "buyer_price_code": ["Код прайса покупателя"], "main_price": ["Основной прайс"],
                        "zp_brands_setting": ["Настройка ЗП и Брендов"], "included": ["Включен?"], "period": ["Срок"],
                        "us_buyer_req": ["УС по требованиям покупателя"], "us_current": ["УС текущий"],
                        "us_was": ["УС была"], "us_change": ["УС Изменения"], "us_above": ["Уровень сервиса не ниже"],
                        "name_check": ["Прохождение наименования"],
                        "delay": ["Отсрочка дней"], "percent": ["Проценты за период"],
                        "base_price_tolerance_pct": ["base_price_tolerance_pct"], "max_rows": ["Максимум строк"],
                        "max_rise": ["Максимальный рост"], "max_fall": ["Максимальное снижение"],
                        "quality_markup": ["Наценка качество приёма товара"], "sell_for_kos": ["Продаём для К.ОС"],
                        "emails": ["Адрес для прайсов"], "price_site": ['Страница для прайсов'],
                        "login": ['Логин'], "password": ['Пароль'], "choose_on_site": ['Выбор на сайте'],
                        "send_days": ["Дни отправки"],
                        "time1": ["Время 1"], "time2": ["Время 2"], "time3": ["Время 3"], "time4": ["Время 4"],
                        "time5": ["Время 5"], "time6": ["Время 6"], "for_send": ["Рассылка"], "col_1": ["1 Столбец в прайсе"],
                        "col_2": ["2 Столбец в прайсе"], "col_3": ["3 Столбец в прайсе"], "col_4": ["4 Столбец в прайсе"],
                        "col_5": ["5 Столбец в прайсе"], "col_6": ["6 Столбец в прайсе"], "col_7": ["7 Столбец в прайсе"],
                        "col_8": ["8 Столбец в прайсе"], "col_9": ["9 Столбец в прайсе"], "col_10": ["10 Столбец в прайсе"],
                        }
                update_catalog(sess, path_to_file, cols, table_class, skiprows=tables_skip_rows_dict[ex_table_name][0],
                               nrows=tables_skip_rows_dict[ex_table_name][1], sheet_name=sheet_name)

                # table_name = 'prev_dynamic_parts'
                sheet_name = "prev dynamic parts"
                table_class = PrevDynamicParts
                ex_table_name = "prev_dynamic_parts"
                # "parts_markup_pct": ["parts_markup_pct"],
                cols = {"code_optt": ["code_optt"], "store_price_rub": ["store_price_rub"]}
                update_catalog(sess, path_to_file, cols, table_class, skiprows=tables_skip_rows_dict[ex_table_name][0],
                               nrows=tables_skip_rows_dict[ex_table_name][1], sheet_name=sheet_name)

                # table_name = 'price_exception'
                sheet_name = "ИсключитьизПрайса"
                table_class = PriceException
                ex_table_name = "ИсключитьизПрайса"
                cols = {"price_code": ["Код прайса"], "condition": ["Условие"], "find": ["Столбец поиска"],
                        "text": ["Текст"], "deny": ["Куда запрещено"], "extra": ["Примечание"], }
                update_catalog(sess, path_to_file, cols, table_class, skiprows=tables_skip_rows_dict[ex_table_name][0],
                               nrows=tables_skip_rows_dict[ex_table_name][1], sheet_name=sheet_name)

                # table_name = 'common_word_exclusions'
                sheet_name = "Исключить массовые наименования"
                table_class = CommonWordExclusions
                ex_table_name = "common_word_exclusions"
                cols = {"name": ["word"], }
                update_catalog(sess, path_to_file, cols, table_class, skiprows=tables_skip_rows_dict[ex_table_name][0],
                               nrows=tables_skip_rows_dict[ex_table_name][1], sheet_name=sheet_name)
                sess.execute(update(CommonWordExclusions).values(name=func.lower(CommonWordExclusions.name)))


                sess.query(CatalogUpdateTime).filter(CatalogUpdateTime.catalog_name == base_name).delete()
                sess.add(CatalogUpdateTime(catalog_name=base_name, updated_at=new_update_time))

                sess.commit()
                self.log.add(LOG_ID, f"{base_name} обновлён [{str(datetime.datetime.now() - cur_time)[:7]}]",
                             f"<span style='color:{colors.green_log_color};font-weight:bold;'>{base_name}</span> обновлён "
                             f"[{str(datetime.datetime.now() - cur_time)[:7]}]")

                cur_time = datetime.datetime.now()
                self.log.add(LOG_ID, f"Слияние PriceCompareCatalog с PrevDynamicParts ...",)

                # Слияние PriceCompareCatalog с PrevDynamicParts
                sess.execute(update(PriceCompareCatalog).where(and_(PriceCompareCatalog._15code_optt == PrevDynamicParts.code_optt,
                                                            PrevDynamicParts.code_optt != None)).values(
                    price=func.greatest(PriceCompareCatalog.price, PrevDynamicParts.store_price_rub),
                    price_code='prev', updated_at=datetime.datetime.now()))

                new_rows = select(literal_column("'prev new'"), PrevDynamicParts.code_optt, PrevDynamicParts.store_price_rub,
                                  literal_column(f"now()")).where(and_(
                                ~exists().where(and_(PriceCompareCatalog._15code_optt == PrevDynamicParts.code_optt)),
                                PrevDynamicParts.code_optt != None, PrevDynamicParts.store_price_rub > 0))
                sess.execute(insert(PriceCompareCatalog).from_select(['price_code', '_15code_optt', 'price', 'updated_at'], new_rows))

                # Доп. таблица по тз
                sess.query(PriceCompareCatalogClear).delete()
                sess.execute(text(f"insert into {PriceCompareCatalogClear.__tablename__} select * from {PriceCompareCatalog.__tablename__};"))

                sess.execute(update(PriceCompareCatalogClear).where(or_(PriceCompareCatalogClear.price_code == 'prev',
                                                            PriceCompareCatalogClear.price_code == 'prev new')).values(price=0))

                # замена prev на min значение из tp1
                prices_for_price_compare = select(SupplierPriceSettings.price_code).where(
                    func.upper(SupplierPriceSettings.for_price_compare) == 'ДА')
                min_price_q = select(TotalPrice_1._15code_optt, TotalPrice_1._05price.label('min_price'),
                                     TotalPrice_1._07supplier_code, TotalPrice_1.price_s
                                     ).where(and_(PriceCompareCatalogClear.price == 0,
                                                  PriceCompareCatalogClear._15code_optt == TotalPrice_1._15code_optt,
                                                  TotalPrice_1._07supplier_code.in_(prices_for_price_compare),
                                                  TotalPrice_1._05price > 0)
                                             ).distinct(TotalPrice_1._15code_optt
                                                        ).order_by(TotalPrice_1._15code_optt,
                                                                   TotalPrice_1._05price.asc())

                sess.execute(update(PriceCompareCatalogClear).where(
                    PriceCompareCatalogClear._15code_optt == min_price_q.c._15code_optt
                ).values(old_price=min_price_q.c.min_price, price_s=min_price_q.c.price_s, price=0,
                         price_code=min_price_q.c._07supplier_code, updated_at=datetime.datetime.now()))

                # # Скидки для PriceCompareCatalogClear
                update_price_compare_catalog(sess, PriceCompareCatalogClear)


                # # Скидки int
                # discount_conditions = [
                #     (PriceCompareCatalogClear.old_price <= 500, PriceCompareCatalogClear.old_price * (1 + PriceCompareDiscount.less_500)),
                #     (PriceCompareCatalogClear.old_price <= 1000, PriceCompareCatalogClear.old_price * (1 + PriceCompareDiscount.more_500)),
                #     (PriceCompareCatalogClear.old_price <= 5000, PriceCompareCatalogClear.old_price * (1 + PriceCompareDiscount.more_1000)),
                #     (PriceCompareCatalogClear.old_price <= 15000, PriceCompareCatalogClear.old_price * (1 + PriceCompareDiscount.more_5000)),
                #     (PriceCompareCatalogClear.old_price <= 30000, PriceCompareCatalogClear.old_price * (1 + PriceCompareDiscount.more_15000)),
                #     (PriceCompareCatalogClear.old_price > 30000, PriceCompareCatalogClear.old_price * (1 + PriceCompareDiscount.more_30000)),
                # ]
                # sess.execute(
                #     update(PriceCompareCatalogClear).where(
                #         and_(PriceCompareCatalogClear.price == 0,
                #              PriceCompareDiscount.suppliers_count.op("~")(r"^\d+$"),
                #              PriceCompareCatalogClear.suppliers_count == cast(
                #                  PriceCompareDiscount.suppliers_count, Integer))
                #     ).values(price=case(*discount_conditions)))
                #         # price=PriceCompareCatalogClear.old_price * (1 + PriceCompareDiscount.discount)))
                #
                # # Скидки вида: >15
                # custom_suppliers_counts = sess.execute(select(PriceCompareDiscount).where(
                #     PriceCompareDiscount.suppliers_count.op("~")("^[><]"))).scalars().all()
                # # print(custom_suppliers_counts)
                # for csc in custom_suppliers_counts:
                #     csc_conditions = [
                #         (PriceCompareCatalogClear.old_price <= 500, PriceCompareCatalogClear.old_price * (1 + csc.less_500)),
                #         (PriceCompareCatalogClear.old_price <= 1000, PriceCompareCatalogClear.old_price * (1 + csc.more_500)),
                #         (PriceCompareCatalogClear.old_price <= 5000, PriceCompareCatalogClear.old_price * (1 + csc.more_1000)),
                #         (PriceCompareCatalogClear.old_price <= 15000, PriceCompareCatalogClear.old_price * (1 + csc.more_5000)),
                #         (PriceCompareCatalogClear.old_price <= 30000, PriceCompareCatalogClear.old_price * (1 + csc.more_15000)),
                #         (PriceCompareCatalogClear.old_price > 30000, PriceCompareCatalogClear.old_price * (1 + csc.more_30000)),
                #     ]
                #     if '>' in csc.suppliers_count:
                #         count_filter = int(''.join([i if i.isdigit() else '' for i in csc.suppliers_count]))
                #         sess.execute(update(PriceCompareCatalogClear).where(
                #             and_(PriceCompareCatalogClear.price == 0,
                #                  PriceCompareCatalogClear.suppliers_count > count_filter)).values(
                #             price=case(*csc_conditions)))
                #             # price=(PriceCompareCatalogClear.old_price * (1 + csc.discount))))
                #     if '<' in csc.suppliers_count:
                #         count_filter = int(''.join([i if i.isdigit() else '' for i in csc.suppliers_count]))
                #         sess.execute(update(PriceCompareCatalogClear).where(
                #             and_(PriceCompareCatalogClear.price == 0,
                #                  PriceCompareCatalogClear.suppliers_count < count_filter)).values(
                #             price=case(*csc_conditions)))
                #             # price=(PriceCompareCatalogClear.old_price * (1 + csc.discount))))
                #
                prev_del = sess.query(PriceCompareCatalogClear).where(
                    or_(PriceCompareCatalogClear.price_code == 'prev',
                        PriceCompareCatalogClear.price_code == 'prev new')).delete()

                sess.commit()

                self.log.add(LOG_ID,
                             f"Слияние PriceCompareCatalog с PrevDynamicParts закончено (удалено {prev_del} prev из отдельного справочника) "
                             f"[{str(datetime.datetime.now() - cur_time)[:7]}]", )

        except (OperationalError, UnboundExecutionError) as db_ex:
            raise db_ex
        except Exception as ex:
            ex_text = traceback.format_exc()
            self.log.error(LOG_ID, f"update_price_settings_catalog_4_0_cond Error", ex_text)

    def update_DB_4(self):
        with session() as sess:
            cur_time = datetime.datetime.now()
            if cur_time.hour > 8:
                return

            last_4_condition_update = sess.execute(select(CatalogUpdateTime.updated_at).where(CatalogUpdateTime.catalog_name == '4.0 Условия.xlsx')).scalar()
            last_DB_4_update = sess.execute(select(CatalogUpdateTime.updated_at).where(CatalogUpdateTime.catalog_name == 'Обновление данных в БД по 4.0')).scalar()


            last_DB_4_update_HM = sess.execute(select(AppSettings.var).where(AppSettings.param == "last_DB_4_update")).scalar()
            h, m = last_DB_4_update_HM.split()

            compare_time = datetime.datetime.strptime(f"{str(last_DB_4_update)[:10]} {h}:{m}:00", "%Y-%m-%d %H:%M:%S")
            if (cur_time - compare_time).days < 1:
                return

            # Сначала общее обновление, потом 4.0 Условия
            # удаление старых наименований в ru_dictionary
            cur_time = datetime.datetime.now()
            ru_dict_dels = sess.query(RuDictionary).where(RuDictionary.updated_at < cur_time - datetime.timedelta(days=30)).delete()
            if ru_dict_dels:
                self.log.add(LOG_ID, f"Удалено строк из справочника наименований: {ru_dict_dels} [{str(datetime.datetime.now() - cur_time)[:7]}]",
                             f"Удалено строк из <span style='color:{colors.green_log_color};font-weight:bold;'>справочника наименований</span>: "
                             f"{ru_dict_dels} [{str(datetime.datetime.now() - cur_time)[:7]}]")

            # удаление из Справочника для проценок (прайсы, старше 25 часов)
            cur_time = datetime.datetime.now()
            price_comp_cat_dels = sess.query(PriceCompareCatalog).where(or_(~select(1).where(and_(
                TotalPrice_1._07supplier_code == SupplierPriceSettings.price_code,
                func.upper(SupplierPriceSettings.for_price_compare) == 'ДА',
                PriceCompareCatalog._15code_optt == TotalPrice_1._15code_optt)).exists(),
                PriceCompareCatalog.updated_at < func.now() - text("interval '25 hour'"))).delete()
            if price_comp_cat_dels:
                self.log.add(LOG_ID, f"Удалено строк из справочника для проценок: {price_comp_cat_dels} [{str(datetime.datetime.now() - cur_time)[:7]}]",
                             f"Удалено строк из <span style='color:{colors.green_log_color};font-weight:bold;'>справочника для проценок</span>: "
                             f"{price_comp_cat_dels} [{str(datetime.datetime.now() - cur_time)[:7]}]")

            # удалить позиции старше 14 дней + неактуальные прайсы
            if self.del_history_day != cur_time.day:
                self.del_history_day = cur_time.day
                cur_time = datetime.datetime.now()

                save_period_hist = 5
                save_period_hist_d = 3
                dels = sess.query(FinalPriceHistory).where(or_(FinalPriceHistory.send_time < cur_time - datetime.timedelta(days=save_period_hist),
                                                               FinalPriceHistory.send_time == None)).delete()
                if dels:
                    total_fph_rows = sess.execute(func.count(FinalPriceHistory.id)).scalar()
                    self.log.add(LOG_ID, f"Удалено строк из истории: {dels} [{str(datetime.datetime.now() - cur_time)[:7]}]. Всего строк: {total_fph_rows}",
                                 f"Удалено строк из <span style='color:{colors.green_log_color};font-weight:bold;'>истории</span>: "
                                 f"{dels} [{str(datetime.datetime.now() - cur_time)[:7]}]. Всего строк: {total_fph_rows}")

                cur_time = datetime.datetime.now()
                delsD = sess.query(FinalPriceHistoryDel).where(or_(FinalPriceHistoryDel.send_time < cur_time - datetime.timedelta(days=save_period_hist_d),
                                                                   FinalPriceHistoryDel.send_time == None)).delete()
                if delsD:
                    total_fphd_rows = sess.execute(func.count(FinalPriceHistoryDel.id)).scalar()
                    self.log.add(LOG_ID, f"Удалено строк из истории удалённых строк: {delsD} [{str(datetime.datetime.now() - cur_time)[:7]}]. Всего строк: {total_fphd_rows}",
                                 f"Удалено строк из <span style='color:{colors.green_log_color};font-weight:bold;'>истории удалённых строк</span>: "
                                 f"{delsD} [{str(datetime.datetime.now() - cur_time)[:7]}]. Всего строк: {total_fphd_rows}")

                # Удаление партиций
                for p_table_name, period in (['final_price_history', save_period_hist], ['final_price_history_del', save_period_hist_d]):
                    res = sess.execute(text(f"SELECT inhrelid::regclass FROM pg_inherits WHERE inhparent = '{p_table_name}'::regclass;")).scalars().all()
                    for t in res:
                        dt = datetime.datetime.strptime(str(t)[-10:], '%Y_%m_%d')
                        if dt < datetime.datetime.now() - datetime.timedelta(days=period):
                            sess.execute(text(f"drop table {t};"))

                # Удаление из таблицы для сравнения цен (макс. снижение цены)
                sess.query(LastPrice).where(or_(LastPrice.updated_at < cur_time - datetime.timedelta(days=14), LastPrice.updated_at == None)).delete()
                # if price_comp_d:
                #     self.log.add(LOG_ID, f"Удалено строк last_price: {price_comp_d} [{str(datetime.datetime.now() - cur_time)[:7]}]",
                #                      f"Удалено строк <span style='color:{colors.green_log_color};font-weight:bold;'>last_price</span>: "
                #                      f"{price_comp_d} [{str(datetime.datetime.now() - cur_time)[:7]}]")

                cur_time = datetime.datetime.now()
                delsPST = sess.query(PriceSendTimeHistory).where(PriceSendTimeHistory.update_time < cur_time - datetime.timedelta(days=62)).delete()
                if delsPST:
                    self.log.add(LOG_ID, f"Удалено строк из отчёта по отправленым прайсам: {delsPST} [{str(datetime.datetime.now() - cur_time)[:7]}]",
                                 f"Удалено строк из <span style='color:{colors.green_log_color};font-weight:bold;'>отчёта по отправленым прайсам</span>: "
                                 f"<span style='color:{colors.orange_log_color};font-weight:bold;'>{delsPST}</span> [{str(datetime.datetime.now() - cur_time)[:7]}]")

                sess.query(MailReportUnloaded).where(MailReportUnloaded.date < cur_time - datetime.timedelta(days=62))
                sess.query(Orders).where(Orders.updated_at < cur_time - datetime.timedelta(days=182)).delete()

                sess.commit()

            # проверка неактуальных прайсов TP2
            loaded_prices = set(sess.execute(select(distinct(TotalPrice_2._07supplier_code))).scalars().all())
            actual_prices = set(sess.execute(select(SupplierPriceSettings.price_code).where(and_(SupplierPriceSettings.calculate == 'ДА',
                                                                                                 SupplierPriceSettings.works == 'ДА'))).scalars().all())
            useless_prices_2 = (loaded_prices - actual_prices)
            # print(useless_prices)
            if useless_prices_2:
                self.log.add(LOG_ID, f"Не обрабатываем или не работаем (tp2): {useless_prices_2}")
                dels = sess.query(TotalPrice_2).where(TotalPrice_2._07supplier_code.in_(useless_prices_2)).delete()
                sess.execute(update(PriceReport).where(PriceReport.price_code.in_(useless_prices_2)).values(
                    info_message="Не обрабатываем или не работаем", info_message2=None))
                self.log.add(LOG_ID, f"Удалено строк (Обрабаытваем, Работаем): {dels}",
                             f"Удалено строк (Обрабаытваем, Работаем): <span style='color:{colors.orange_log_color};font-weight:bold;'>{dels}</span> ")
            sess.commit()

            # проверка неактуальных прайсов TP1
            loaded_prices = set(sess.execute(select(distinct(TotalPrice_1._07supplier_code))).scalars().all())
            actual_prices = set(sess.execute(select(SupplierPriceSettings.price_code).where(and_(SupplierPriceSettings.standard == 'ДА',
                                                                    SupplierPriceSettings.works == 'ДА'))).scalars().all())
            useless_prices_1 = (loaded_prices - actual_prices)
            if useless_prices_1:
                self.log.add(LOG_ID, f"Не обрабатываем или не работаем (tp1): {useless_prices_1}")
                dels = sess.query(TotalPrice_1).where(TotalPrice_1._07supplier_code.in_(useless_prices_1)).delete()
                sess.execute(update(PriceReport).where(PriceReport.price_code.in_(useless_prices_1)).values(
                    info_message="Не стандартизируем или не работаем", info_message2=None))
                self.log.add(LOG_ID, f"Удалено строк (Стандартизируем, Работаем): {dels}",
                             f"Удалено строк (Стандартизируем, Работаем): <span style='color:{colors.orange_log_color};font-weight:bold;'>{dels}</span> ")
            sess.commit()
            # expired_prices = set(sess.execute(select(PriceReport.price_code).where(
            #     and_(SupplierPriceSettings.price_code == PriceReport.price_code, PriceReport.updated_at_2_step != None,
            #          SupplierPriceSettings.update_time > 0,
            #          PriceReport.updated_at_2_step < func.now() - SupplierPriceSettings.update_time * text("interval '1 day'")))).scalars().all())

            expired_prices_req = sess.execute(
                select(PriceReport.price_code, PriceReport.updated_at_2_step, SupplierPriceSettings.update_time).where(
                    and_(SupplierPriceSettings.price_code == PriceReport.price_code,
                         PriceReport.updated_at_2_step != None, SupplierPriceSettings.update_time > 0))).all()
            expired_prices = set()
            for price_code, updated_at_2_step, update_time in expired_prices_req:
                # print(price_code, updated_at_2_step, update_time, get_work_days(updated_at_2_step))
                if update_time < get_work_days(updated_at_2_step):
                    expired_prices.add(price_code)

            if expired_prices:
                self.log.add(LOG_ID, f"Не подходят по сроку обновления: {expired_prices}")
                dels = sess.query(TotalPrice_2).where(TotalPrice_2._07supplier_code.in_(expired_prices)).delete()
                sess.query(TotalPrice_1).where(TotalPrice_1._07supplier_code.in_(expired_prices)).delete()
                sess.execute(update(PriceReport).where(PriceReport.price_code.in_(expired_prices)).values(info_message="Не подходит по сроку обновления", info_message2=None))
                self.log.add(LOG_ID, f"Удалено строк (Срок обновления не более): {dels}",
                             f"Удалено строк (Срок обновления не более): <span style='color:{colors.orange_log_color};font-weight:bold;'>{dels}</span> ")

            working_prices = sess.execute(select(distinct(SupplierPriceSettings.price_code)).where(func.upper(SupplierPriceSettings.works)=='ДА')).scalars().all()
            sess.query(PriceReport).where(PriceReport.price_code.not_in(working_prices)).delete()

            prices_for_price_compare = select(SupplierPriceSettings.price_code).where(SupplierPriceSettings.standard == 'ДА')
            sess.execute(update(PriceReport).where(and_(or_(PriceReport.info_message != 'Ок', PriceReport.info_message2 != 'Ок',
                                                       PriceReport.price_code.in_(useless_prices_2.union(expired_prices))),
                                                       PriceReport.price_code.notin_(prices_for_price_compare))).values(
                updated_at=None, updated_at_2_step=None))
            # sess.execute(update(PriceReport).where(or_(PriceReport.info_message2 != 'Ок',
            #                                            PriceReport.price_code.in_(useless_prices.union(expired_prices)))).values(updated_at_2_step=None))
            sess.commit()

            # self.lot_update(sess)
            # sess.commit()


            # 4.0 Условия
            if last_4_condition_update and last_4_condition_update <= last_DB_4_update:
                sess.query(CatalogUpdateTime).filter(CatalogUpdateTime.catalog_name == 'Обновление данных в БД по 4.0').delete()
                sess.add(CatalogUpdateTime(catalog_name='Обновление данных в БД по 4.0', updated_at=cur_time.strftime("%Y-%m-%d %H:%M:%S")))

                sess.commit()
                return

            # Обновление данных в total по новым 4.0 Условия
            self.log.add(LOG_ID, f"Обновление данных в Итоговом прайсе...",
                         f"Обновление данных в <span style='color:{colors.green_log_color};font-weight:bold;'>Итоговом прайсе</span> ...")
            cur_time = datetime.datetime.now()
            # max_decline=Data07.max_decline,
            cur_time_step = datetime.datetime.now()
            sess.execute(update(TotalPrice_2).values(delay=Data07.delay, to_price=Data07.to_price, sell_for_OS=Data07.sell_os,
                                                     markup_holidays=Data07.markup_holidays,
                                                     markup_R=Data07.markup_R, min_markup=Data07.min_markup,
                                                     min_wholesale_markup=Data07.min_wholesale_markup,
                                                     markup_wh_goods=Data07.markup_wholesale,
                                                     grad_step=Data07.grad_step, wh_step=Data07.wholesale_step,
                                                     access_pp=Data07.access_pp,
                                                     unload_percent=Data07.unload_percent).where(TotalPrice_2._07supplier_code == Data07.setting))
            self.log.add(LOG_ID, f"Data07 - done [{str(datetime.datetime.now() - cur_time_step)[:7]}]")

            # cur_time_step = datetime.datetime.now()
            # sess.execute(update(TotalPrice_2).where(TotalPrice_2._09code_supl_goods == Data09.code_09).
            #              values(reserve_count=Data09.reserve_count))  # put_away_zp=Data09.put_away_zp
            # self.log.add(LOG_ID, f"Data09 - done [{str(datetime.datetime.now() - cur_time_step)[:7]}]")
            # sess.commit()

            # вычет ШтР
            # cur_time_step = datetime.datetime.now()
            # sess.execute(update(TotalPrice_2).values(count=TotalPrice_2._04count))
            # sess.execute(update(TotalPrice_2).where(TotalPrice_2.reserve_count > 0).values(count=TotalPrice_2._04count - TotalPrice_2.reserve_count))
            # sess.execute(update(TotalPrice_2).values(mult_less=None))
            # sess.execute(update(TotalPrice_2).where(TotalPrice_2.count < TotalPrice_2._06mult_new).values(mult_less='-'))
            # self.log.add(LOG_ID, f"ШтР - done [{str(datetime.datetime.now() - cur_time_step)[:7]}]")
            # sess.commit()

            # sess.execute(update(TotalPrice_2).where(and_(TotalPrice_2._07supplier_code == Data07_14.setting,
            #                                         TotalPrice_2._14brand_filled_in == Data07_14.correct))
            #              .values(markup_pb=Data07_14.markup_pb)) # code_pb_p=Data07_14.code_pb_p

            # sess.execute(update(TotalPrice_2).where(TotalPrice_2._15code_optt == Buy_for_OS.article_producer).values(
            #     buy_count=Buy_for_OS.buy_count))

            self.update_suppliers_settings_4(sess, last_DB_4_update)

            self.log.add(LOG_ID, f"Данные в Итоговом прайсе обновлены [{str(datetime.datetime.now() - cur_time)[:7]}]",
                         f"Данные в <span style='color:{colors.green_log_color};font-weight:bold;'>Итоговом прайсе</span> обновлены "
                         f"[{str(datetime.datetime.now() - cur_time)[:7]}]")

            sess.query(CatalogUpdateTime).filter(CatalogUpdateTime.catalog_name == 'Обновление данных в БД по 4.0').delete()
            sess.add(CatalogUpdateTime(catalog_name='Обновление данных в БД по 4.0', updated_at=cur_time.strftime("%Y-%m-%d %H:%M:%S")))

            sess.commit()
            return True


    def lot_update(self):
        try:
            with session() as sess:
                cur_time = datetime.datetime.now()
                if cur_time.hour < 8:
                    return

                last_lot_update = sess.execute(select(CatalogUpdateTime.updated_at).where(CatalogUpdateTime.catalog_name == 'Лот на выходные')).scalar()

                compare_time = datetime.datetime.strptime(f"{str(last_lot_update)[:10]} 08:00:00", "%Y-%m-%d %H:%M:%S")
                if (cur_time - compare_time).days < 1:
                    return

                # self.log.add(LOG_ID, f"Корректировка под лот в Итоговом прайсе ...", f"<span style='color:{colors.green_log_color};font-weight:bold;'>Корректировка под лот</span> в Итоговом прайсе ...")
                # cur_time = datetime.datetime.now()
                # # next_day = datetime.datetime.now() + datetime.timedelta(days=1)  # если след. день выходной / праздник
                #
                # m_count, p_count = set_lot(self, sess)
                #
                # sess.commit()
                #
                # if p_count or m_count:
                #     self.log.add(LOG_ID, f"Корректировка №1 под supplier_min_lot_int в Итоговом прайсе: {m_count} (кратность), {p_count} (цена) [{str(datetime.datetime.now() - cur_time)[:7]}]",
                #                  f"<span style='color:{colors.green_log_color};font-weight:bold;'>Корректировка №1 под supplier_min_lot_int</span> в Итоговом прайсе: {m_count} (кратность), {p_count} (цена) [{str(datetime.datetime.now() - cur_time)[:7]}]",)

                # Лот удобный нам / поставщика
                cur_time = datetime.datetime.now()
                max_lot = func.greatest(SupplierPriceSettings.supplier_lot, SupplierPriceSettings.convenient_lot)
                m_count = sess.execute(update(TotalPrice_2).where(
                    and_(SupplierPriceSettings.price_code == TotalPrice_2._07supplier_code,
                         TotalPrice_2._06mult_new * TotalPrice_2._05price_plus < max_lot,
                         TotalPrice_2._05price_plus * TotalPrice_2._04count >= max_lot,
                         func.ceil(max_lot / TotalPrice_2._05price_plus) >= 1)).
                                       values(
                    _06mult_new=func.ceil(max_lot / TotalPrice_2._05price_plus))).rowcount

                price_cond = [
                    (max_lot / TotalPrice_2._06mult_new >= TotalPrice_2._05price_plus,
                     max_lot / TotalPrice_2._06mult_new)
                ]
                p_count = sess.execute(update(TotalPrice_2).where(and_(SupplierPriceSettings.price_code == TotalPrice_2._07supplier_code,
                                                                       TotalPrice_2._06mult_new * TotalPrice_2._05price_plus < max_lot)).
                                       values(_05price_plus=case(*price_cond, else_=max_lot))).rowcount

                if p_count or m_count:
                    self.log.add(LOG_ID,
                                 f"Корректировка под лот в Итоговом прайсе: {m_count} (кратность), {p_count} (цена) [{str(datetime.datetime.now() - cur_time)[:7]}]",
                                 f"<span style='color:{colors.green_log_color};font-weight:bold;'>Корректировка под лот</span> в Итоговом прайсе: {m_count} (кратность), {p_count} (цена) [{str(datetime.datetime.now() - cur_time)[:7]}]", )

                sess.execute(update(CatalogUpdateTime).where(CatalogUpdateTime.catalog_name == 'Лот на выходные'
                                                             ).values(updated_at=cur_time.strftime("%Y-%m-%d %H:%M:%S")))
                sess.commit()

        except (OperationalError, UnboundExecutionError) as db_ex:
            raise db_ex
        except Exception as lot_update_ex:
            ex_text = traceback.format_exc()
            self.log.error(LOG_ID, f"lot_update Error", ex_text)


    def update_suppliers_settings_4(self, sess, last_DB_4_update):
        last_4_condition_2_update = sess.execute(select(CatalogUpdateTime.updated_at).where(
            CatalogUpdateTime.catalog_name == '4.0 Настройка прайсов поставщиков.xlsx')).scalar()
        if last_4_condition_2_update and last_4_condition_2_update <= last_DB_4_update:
            return

        self.suppliers_goods_update(sess)

        # cur_time_step = datetime.datetime.now()
        # # Обновить ColsFix discount, где currency_s == None + обнулить наценку? (расчёт цены по новой)
        # for brand_find, brand_set in [['Производитель поставщика', TotalPrice_2.brand_s], ['14Производитель заполнен', TotalPrice_2._14brand_filled_in]]:
        #     sess.execute(update(TotalPrice_2).where(and_(ColsFix.col_change == '05Цена', ColsFix.col_find == brand_find,
        #                                                 TotalPrice_2._07supplier_code == ColsFix.price_code,
        #                                                 TotalPrice_2.currency_s == None,
        #                                                 brand_set == ColsFix.find,
        #                                                 ColsFix.find != None)).values(
        #         _05price=TotalPrice_2.price_s * (1 + cast(func.regexp_replace(ColsFix.set, ',', '.'), Numeric(12, 2))),  # price_s
        #         _05price_protected=TotalPrice_2.price_s * (1 + cast(func.regexp_replace(ColsFix.set, ',', '.'), Numeric(12, 2))),  # price_s
        #         _05price_plus=None))

        # req = update(TotalPrice_2).where(and_(ColsFix.price_code == TotalPrice_2._07supplier_code, ColsFix.col_find == '15КодТутОптТорг',
        #          ColsFix.col_change == '05Цена', TotalPrice_2.currency_s == None,
        #          TotalPrice_2._15code_optt == ColsFix.find)
        #     ).values(_05price=TotalPrice_2._05price * (1 + cast(ColsFix.set.regexp_replace(',', '.', 'g'), Numeric(12, 2))),
        #              _05price_protected=TotalPrice_2._05price_protected * (1 + cast(ColsFix.set.regexp_replace(',', '.', 'g'), Numeric(12, 2))),
        #              _05price_plus=None)
        # sess.execute(req)

        # conditions = [(and_(TotalPrice_2._04count > 0,
        #                     TotalPrice_2.markup_holidays > TotalPrice_2._05price_protected * TotalPrice_2._04count),
        #                TotalPrice_2.markup_holidays / TotalPrice_2._04count)]
        # sess.execute(
        #     update(TotalPrice_2).where(and_(TotalPrice_2.currency_s == None, TotalPrice_2._05price_plus == None)).
        #     values(_05price_plus=case(*conditions, else_=TotalPrice_2._05price_protected)))
        # self.log.add(LOG_ID, f"05price - done [{str(datetime.datetime.now() - cur_time_step)[:7]}]")
        self.prices_update(sess)
        sess.commit()

        cur_time_step = datetime.datetime.now()
        updated_rows = self.words_except(sess)
        ex_dels = sess.query(TotalPrice_2).where(TotalPrice_2._20exclude != None).delete()
        self.log.add(LOG_ID, f"words_except - done ({updated_rows}), del ({ex_dels}) [{str(datetime.datetime.now() - cur_time_step)[:7]}]")
        sess.commit()

        cur_time_step = datetime.datetime.now()
        cols_fix(sess)
        self.log.add(LOG_ID, f"cols_fix - done [{str(datetime.datetime.now() - cur_time_step)[:7]}]")

        sess.commit()


    def suppliers_goods_update(self, sess):
        self.log.add(LOG_ID, f"Исправление товаров поставщиков...")
        cur_time = datetime.datetime.now()

        settings = sess.execute(select(FileSettings).where(FileSettings.price_code.in_(select(distinct(TotalPrice_2._07supplier_code))))).scalars().all()

        for sett in settings:
            key_conditions = and_(SupplierGoodsFix.import_setting == sett.price_code,
                                  SupplierGoodsFix.import_setting == TotalPrice_2._07supplier_code,
                                  func.lower(TotalPrice_2.key1_s) == func.lower(SupplierGoodsFix.key1))
            article_brand_conditions = and_(SupplierGoodsFix.import_setting == sett.price_code,
                                            SupplierGoodsFix.import_setting == TotalPrice_2._07supplier_code,
                                            func.lower(TotalPrice_2.article_s) == func.lower(SupplierGoodsFix.article_s),
                                            func.lower(TotalPrice_2.brand_s) == func.lower(SupplierGoodsFix.brand_s))
            article_name_conditions = and_(SupplierGoodsFix.import_setting == sett.price_code,
                                           SupplierGoodsFix.import_setting == TotalPrice_2._07supplier_code,
                                           func.lower(TotalPrice_2.article_s) == func.lower(SupplierGoodsFix.article_s),
                                           func.lower(TotalPrice_2.name_s) == func.lower(SupplierGoodsFix.name_s))
            compare_vars = {"Ключ": key_conditions, "Артикул + Бренд": article_brand_conditions,
                            "Артикул + НаименованиеП": article_name_conditions}

            if sett.compare in compare_vars.keys():
                # print(sett.price_code, sett.compare)
                sess.execute(update(TotalPrice_2).where(
                    and_(compare_vars[sett.compare], SupplierGoodsFix.article != None)).values(
                    _01article=SupplierGoodsFix.article))
                sess.execute(
                    update(TotalPrice_2).where(and_(compare_vars[sett.compare], SupplierGoodsFix.brand != None)).values(
                        _02brand=SupplierGoodsFix.brand))
                sess.execute(
                    update(TotalPrice_2).where(and_(compare_vars[sett.compare], SupplierGoodsFix.name != None)).values(
                        _03name=SupplierGoodsFix.name))
                sess.execute(update(TotalPrice_2).where(
                    and_(compare_vars[sett.compare], SupplierGoodsFix.put_away_count != 0)).values(
                    _04count=SupplierGoodsFix.put_away_count))
                sess.execute(
                    update(TotalPrice_2).where(and_(compare_vars[sett.compare], SupplierGoodsFix.price_s != 0)).values(
                        _05price_protected=SupplierGoodsFix.price_s))  # clear_price=self.TmpPrice_1.price_s
                sess.execute(
                    update(TotalPrice_2).where(and_(compare_vars[sett.compare], SupplierGoodsFix.mult_s != 0)).values(
                        _06mult=SupplierGoodsFix.mult_s))
                sess.execute(update(TotalPrice_2).where(
                    and_(compare_vars[sett.compare], SupplierGoodsFix.sales_ban != None)).values(
                    _20exclude=SupplierGoodsFix.sales_ban))

        sess.commit()
        self.log.add(LOG_ID, f"Исправление товаров поставщиков - Done [{str(datetime.datetime.now() - cur_time)[:7]}]")



    def vacuum_analyze(self):
        try:
            cur_time = datetime.datetime.now()
            self.log.add(LOG_ID, f"vacuum start")
            with engine.connect().execution_options(isolation_level='AUTOCOMMIT') as conn:
                conn.execute(text(f"VACUUM ANALYZE {BasePrice.__tablename__};"))
                conn.execute(text(f"VACUUM ANALYZE {MassOffers.__tablename__};"))
                conn.execute(text(f"VACUUM ANALYZE {TotalPrice_1.__tablename__};"))
                conn.execute(text(f"VACUUM ANALYZE {TotalPrice_2.__tablename__};"))
                conn.execute(text(f"VACUUM ANALYZE {LastPrice.__tablename__};"))
                conn.execute(text(f"VACUUM ANALYZE {RuDictionary.__tablename__};"))
                conn.execute(text(f"VACUUM ANALYZE {PriceCompareCatalog.__tablename__};"))
            self.log.add(LOG_ID, f"vacuum finish [{str(datetime.datetime.now() - cur_time)[:7]}]")
        except (OperationalError, UnboundExecutionError) as db_ex:
            raise db_ex
        except Exception as va_ex:
            ex_text = traceback.format_exc()
            self.log.error(LOG_ID, f"vacuum_analyze Error", ex_text)

    # def update_orders_table(self):
    #     try:
    #         with session() as sess:
    #             last_update = sess.execute(select(CatalogUpdateTime.updated_at).where(CatalogUpdateTime.catalog_name == 'Заказы')).scalar()
    #             now = datetime.datetime.now()
    #             # print(last_update)
    #             # if now.date() == last_update.date() or now.hour < 11:
    #             #     return
    #             if now.date() != last_update.date() and now.hour == 11:
    #                 pass
    #             elif now.date() == last_update.date() and last_update.time().hour < 12 and now.hour > 11:  # 12
    #                 sess.query(Orders).where(func.date(Orders.updated_at) == datetime.datetime.now().date()).delete()
    #                 # pass
    #             else:
    #                 return

    #             self.log.add(LOG_ID, f"Загзузка заказов в БД ...",
    #                          f"Загзузка <span style='color:{colors.green_log_color};font-weight:bold;'>заказов</span> в БД ...")
    #             start_time = datetime.datetime.now()
    #             workbook = openpyxl.load_workbook(filename=settings_data["orders"])
    #             lists = workbook.sheetnames
    #             sheet_names = []
    #             for list_name in lists:
    #                 for table_name in workbook[list_name]._tables: #workbook['AvtoTO']._tables:
    #                     if str(table_name).startswith('таб'):
    #                         # print(list_name, table_name)
    #                         sheet_names.append(list_name)

    #             # table_name = 'orders'
    #             table_class = Orders
    #             cols = {"order_time": ["Заказ"], "client": ["Клиент"], "auto": ["Автомат"], "manually": ["В ручную"],
    #                     "for_sort": ["Для сортировки"], "key_1_ord": ["Ключ1 в заказ"],
    #                     "article_ord": ["Артикул в заказ"],
    #                     "brand_ord": ["Производитель в заказ"], "count_ord": ["Заказ шт"],
    #                     "price_ord": ["Цена в заказ"],
    #                     "code_1c": ["В 1С Код наш"], "article_1c": ["В 1С Артикул наш"], "article": ["Тех. Артикул"],
    #                     "brand": ["Тех. Производитель"], "count": ["Тех. Кол-во"], "price": ["Тех. Цена"],
    #                     "name": ["Тех. Наименование"], "code_optt": ["Код ТутОптТорг"],
    #                     "our_brand": ["Наш производитель"],
    #                     "code_09": ["09Код"], }

    #             for sheet_name in sheet_names:
    #                 # self.log.add(LOG_ID, sheet_name)
    #                 update_catalog(sess, settings_data["orders"], cols, table_class, sheet_name=sheet_name,
    #                                del_table=False, skiprows=3, orders_table=True)

    #             # Предложений опт
    #             sess.execute(update(Orders).where(and_(Orders.updated_at == None, Orders.code_optt == func.concat(MassOffers.article, MassOffers.brand)))
    #                          .values(offers_wh=MassOffers.offers_count))
    #             # Отказано шт
    #             conditions = [(Orders.auto == Orders.manually, func.greatest(0, Orders.count - Orders.count_ord))]
    #             sess.execute(update(Orders).where(Orders.updated_at == None).values(refuse=case(*conditions, else_=0)))
    #             # Заявка сумма
    #             sess.execute(update(Orders).where(Orders.updated_at == None).values(ord_sum=Orders.count * Orders.price))
    #             # Сумма в закупке
    #             conditions = [(Orders.count_ord == 0, 0),
    #                           (Orders.price_ord == 0, Orders.count_ord * Orders.price)]
    #             sess.execute(update(Orders).where(Orders.updated_at == None).values(buy_sum=case(*conditions, else_=Orders.count_ord * Orders.price_ord)))
    #             # ВП по подтверждённому
    #             sess.execute(update(Orders).where(Orders.updated_at == None).values(vp_accept=(Orders.price - Orders.price_ord) * Orders.count_ord))
    #             # Сумма подтверждённого
    #             sess.execute(update(Orders).where(Orders.updated_at == None).values(sum_accept=Orders.price_ord * Orders.count_ord))
    #             # Тип товара
    #             conditions = [(Orders.offers_wh >= 2, 'Опт'),]
    #             sess.execute(update(Orders).where(Orders.updated_at == None).values(product_type=case(*conditions, else_='УТ')))

    #             now = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    #             sess.execute(update(Orders).where(Orders.updated_at == None).values(updated_at=now))

    #             sess.query(CatalogUpdateTime).filter(CatalogUpdateTime.catalog_name == 'Заказы').delete()
    #             sess.add(CatalogUpdateTime(catalog_name='Заказы', updated_at=datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")))
    #             sess.commit()
    #             self.log.add(LOG_ID,
    #                          f"Заказы загружены в БД [{str(datetime.datetime.now() - start_time)[:7]}]",
    #                          f"<span style='color:{colors.green_log_color};font-weight:bold;'>Заказы</span> загружены в БД "
    #                          f"[{str(datetime.datetime.now() - start_time)[:7]}]")
    #     except (OperationalError, UnboundExecutionError) as db_ex:
    #         raise db_ex
    #     except Exception as ex:
    #         ex_text = traceback.format_exc()
    #         self.log.error(LOG_ID, f"update_orders_table Error", ex_text)

    def check_prices_update_time(self):
        try:
            with session() as sess:
                last_update = sess.execute(select(CatalogUpdateTime.updated_at).where(CatalogUpdateTime.catalog_name == 'Рассылка уведомлений')).scalar()
                now = datetime.datetime.now()
                if now.date() == last_update.date() or now.hour < 12:
                    return

                start_time = datetime.datetime.now()
                # if days > 0 amd info_msg = 'Не подходит по сроку обновления' and last_not != None
                prices = sess.execute(select(distinct(SuppliersForm.setting), SuppliersForm.price_update_notification_emails, PriceReport.updated_at,
                                             SuppliersForm.price_age_for_notification_hours).where(
                    and_(SuppliersForm.price_age_for_notification_hours > 0, SuppliersForm.price_update_notification_emails!=None,
                         PriceReport.price_code==SuppliersForm.setting, PriceReport.last_notification==None, PriceReport.updated_at!=None,)))  #.scalars().all()
                # PriceReport.updated_at < func.now() - SuppliersForm.price_age_for_notification_hours * text("interval '1 day'"))
                # PriceReport.info_message=='Не подходит по сроку обновления',
                # if not prices.scalars().all():
                #     return

                # for price_code, emails, updated_at, days in prices:
                #     if get_work_days(updated_at) <= days:
                #         print('pass')
                #     print(price_code, emails, updated_at, days)
                # return
                cur_time = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")

                self.log.add(LOG_ID, f"Рассылка уведомлений ...",
                             f"<span style='color:{colors.green_log_color};font-weight:bold;'>Рассылка уведомлений</span> ...")
                # self.log.add(LOG_ID, f"{prices.scalars().all()}")
                price_codes = []
                for price_code, emails, updated_at, days in prices:
                    if get_work_days(updated_at) <= days:
                        continue
                    price_codes.append(price_code)
                    self.log.add(LOG_ID, f"{price_code} - {emails} ...")
                    emails = list(map(str.strip, str(emails).split(',')))

                    file_name = sess.execute(select(FileSettings.file_name).where(FileSettings.price_code==price_code)).scalar()
                    price_msg = ''
                    if file_name:
                        price_msg = f"\nПризнак прайса: {file_name}\n"
                    with open('send.txt', 'r', encoding='utf-8') as f:
                        msg_text = f.read()
                        msg_text = msg_text.format(price_msg=price_msg, updated_at=updated_at)

                    for email in [*emails, "ytopttorg@mail.ru"]:
                        msg = MIMEText(msg_text, "plain", "utf-8")
                        msg["Subject"] = Header("Запрос на обновление прайс-листа для ИП Шевелько СН")
                        msg["From"] = settings_data['mail_login']
                        msg["To"] = email

                        s = smtplib.SMTP("smtp.yandex.ru", 587, timeout=100)
                        s.starttls()
                        s.login(settings_data['mail_login'], settings_data['mail_imap_password'])
                        s.sendmail(msg["From"], msg["To"], msg.as_string())
                        s.quit()

                    sess.execute(update(PriceReport).where(PriceReport.price_code==price_code).values(
                        last_notification=cur_time))

                if price_codes:
                    price_codes = ', '.join(price_codes)
                    html_text = f'Напоминания о необходимости обновить прайсы отправлены ({price_codes})'
                    # for u in USERS:
                    #     tg_bot.send_message(chat_id=u, text=html_text, parse_mode='HTML', timeout=300)
                    mail_notification_send('Напоминания о необходимости обновить прайсы', html_text)
                else:
                    self.log.add(LOG_ID, f"Рассылка не требуется")

                sess.execute(update(CatalogUpdateTime).where(CatalogUpdateTime.catalog_name == 'Рассылка уведомлений').values(
                    updated_at=cur_time))
                sess.commit()
                self.log.add(LOG_ID,
                             f"Напоминания о необходимости обновить прайсы отправлены ({price_codes}) [{str(datetime.datetime.now() - start_time)[:7]}]",
                             f"<span style='color:{colors.green_log_color};font-weight:bold;'>Напоминания о необходимости обновить прайсы отправлены</span> "
                             f"({price_codes}) [{str(datetime.datetime.now() - start_time)[:7]}]")
        except (OperationalError, UnboundExecutionError) as db_ex:
            raise db_ex
        except Exception as ex:
            ex_text = traceback.format_exc()
            self.log.error(LOG_ID, f"check_prices_update_time Error", ex_text)

    def update_base_price(self, force_update=False):
        '''Формирование справочника Базовая цена'''
        try:
            if not self.CBP.isRunning():  # and not self.CMO.isRunning():
                # self.CreateBasePriceSignal.emit(False)
                self.CBP = CreateBasePrice(log=self.log, force_update=force_update)
                self.CBP.start()
        except (OperationalError, UnboundExecutionError) as db_ex:
            raise db_ex
        except Exception as ex:
            ex_text = traceback.format_exc()
            self.log.error(LOG_ID, f"update_base_price Error", ex_text)

    def update_mass_offers(self, force_update=False):
        '''Формирование справочника Базовая цена'''
        try:
            if not self.CMO.isRunning():# and not self.CMO.isRunning():
                # self.CreateBasePriceSignal.emit(False)
                self.CMO = CreateMassOffers(log=self.log, force_update=force_update)
                self.CMO.start()
        except (OperationalError, UnboundExecutionError) as db_ex:
            raise db_ex
        except Exception as ex:
            ex_text = traceback.format_exc()
            self.log.error(LOG_ID, f"update_mass_offers Error", ex_text)

    def words_except(self, sess):
        updated_rows = 0

        cols_dict = {"Ключ1 поставщика": TotalPrice_2.key1_s, "Артикул поставщика": TotalPrice_2.article_s,
                     "Производитель поставщика": TotalPrice_2.brand_s,
                     "Наименование поставщика": TotalPrice_2.name_s, "Валюта поставщика": TotalPrice_2.currency_s,
                     "Примечание поставщика": TotalPrice_2.notice_s,
                     "Ключ1П": TotalPrice_2.key1_s, "АртикулП": TotalPrice_2.article_s,
                     "ПроизводительП": TotalPrice_2.brand_s,
                     "НаименованиеП": TotalPrice_2.name_s, " ВалютаП": TotalPrice_2.currency_s,
                     "ПримечаниеП": TotalPrice_2.notice_s,
                     "15КодТутОптТорг": TotalPrice_2._15code_optt,
                     }
        check_types = {"Начинается с": lambda col, x: col.ilike(f"{x}%"),  # '^{}'], startswith
                       "Содержит": lambda col, x: col.ilike(f"%{x}%"),  # '{}'],
                       "Не содержит": lambda col, x: not_(col.contains(x)),  # '{}'],
                       "Заканчивается на": lambda col, x: col.ilike(f"%{x}"),  # '{}$'], endswith
                       "Равно": lambda col, x: func.upper(col) == x,
                       "Не равно": lambda col, x: func.upper(col) != x,
                       }
        actual_price_codes = sess.execute(select(distinct(TotalPrice_2._07supplier_code))).scalars().all()

        # прайсы, для которых были удалены старые настройки, обрабатываются заново
        diff_settings = except_(select(LastColsFix), select(ColsFix))
        prices_with_deleted_settings = sess.execute(select(diff_settings.c.price_code).where(
            diff_settings.c.price_code.in_(actual_price_codes)).distinct()).scalars().all()
        # print(prices_with_deleted_settings)
        if prices_with_deleted_settings:
            # sess.query(TotalPrice_2).where(TotalPrice_2._07supplier_code.in_(prices_with_deleted_settings)).delete()
            # sess.query(TotalPrice_1).where(TotalPrice_1._07supplier_code.in_(prices_with_deleted_settings)).delete()
            sess.execute(update(PriceReport).where(PriceReport.price_code.in_(prices_with_deleted_settings)).values(
                updated_at=None, updated_at_2_step=None, info_message=None, info_message2=None))
            sess.commit()
            self.log.add(LOG_ID, f"ИсправНомПоУсл обработка по-новой: {prices_with_deleted_settings}")

        new_settings = sess.execute(except_(select(ColsFix), select(LastColsFix))).scalars().all()

        actual_price_codes = sess.execute(select(distinct(TotalPrice_2._07supplier_code))).scalars().all()

        rules = sess.execute(
            select(ColsFix.price_code, ColsFix.col_find, ColsFix.change_type, ColsFix.col_change, ColsFix.set)
            .where(and_(ColsFix.col_change == '20ИсключитьИзПрайса', ColsFix.change_type != 'Не содержит',
                        ColsFix.price_code.in_(actual_price_codes), ColsFix.id.in_(new_settings)))
            .group_by(ColsFix.price_code, ColsFix.col_find, ColsFix.change_type, ColsFix.col_change, ColsFix.set)).all()
        # print(rules)
        for price_code, col_f, ch_type, col_c, set_val in rules:
            # print(price_code, col_f, ch_type, col_c, set_val)
            find_values = sess.execute(
                select(ColsFix.find).where(and_(ColsFix.price_code == price_code, ColsFix.col_find == col_f,
                                                ColsFix.change_type == ch_type, ColsFix.col_change == col_c,
                                                ColsFix.set == set_val))).scalars().all()
            # print(find_values)  # АСТФ 15КодТутОптТорг Равно 20ИсключитьИзПрайса Розливное

            check = check_types.get(f"{ch_type}", None)
            col = cols_dict.get(col_f, None)
            if not check or not col:
                continue

            conditions = []
            for fv in find_values:
                conditions.append(check(col, fv))
            # print(conditions)
            updated_rows += sess.execute(update(TotalPrice_2).where(and_(*conditions, TotalPrice_2._20exclude == None,
                                                                         TotalPrice_2._07supplier_code == price_code)).values(
                _20exclude=str(set_val)[:50])).rowcount
            # print(rc)
            # print('---')
        # print(f'1 step ({updated_rows})')
        # return

        # Не содержит
        words = sess.execute(select(ColsFix).where(
            and_(ColsFix.col_change == '20ИсключитьИзПрайса', ColsFix.change_type == 'Не содержит',
                 ColsFix.price_code.in_(actual_price_codes), ColsFix.id.in_(new_settings)))).scalars().all()

        not_like = dict()  # key: find, price_code
        for w in words:
            # print(f"{w.col_find}|{w.change_type}|{w.set}")
            check = check_types.get(f"{w.change_type}", None)
            col = cols_dict.get(w.col_find, None)
            # print(check, col)
            if check and col:
                # if w.change_type == 'Не содержит':
                # not_like.append([col, w.find])
                if not_like.get(w.col_find, None):
                    not_like[w.col_find].append([w.find, w.price_code])
                else:
                    not_like[w.col_find] = [w.find, w.price_code]
                continue
                # sess.execute(update(TotalPrice_2).where(and_(check(col, w.find), TotalPrice_2._20exclude==None,
                #                                              TotalPrice_2._07supplier_code==w.price_code)).values(_20exclude=str(w.set)[:50]))

        if not_like:
            # print(not_like)
            for i in not_like:
                cond = []
                values = ''
                not_like_cols = set(not_like[i][0])
                for c in not_like_cols:
                    # print(c)
                    values += f"{c}, "
                    # cond.append(cols_dict[i].contains(c))
                    cond.append(cols_dict[i].ilike(f"%{c}%"))
                values = values[:-2]
                # print(cond)
                updated_rows += sess.execute(
                    update(TotalPrice_2).where(and_(not_(or_(*cond)), TotalPrice_2._20exclude == None,
                                                    TotalPrice_2._07supplier_code == not_like[i][1])).values(
                        _20exclude=values[:50])).rowcount

        sess.query(LastColsFix).delete()
        sess.execute(text(f"insert into {LastColsFix.__tablename__} select * from {ColsFix.__tablename__};"))

        return updated_rows


    # def update_price_compare_catalog(self):
    #     cur_time = datetime.datetime.now()
    #     catalog_name = 'Справочник для проценок'
    #     if cur_time.hour < 3 or cur_time.hour > 9:
    #         return
    #     with session() as sess:
    #         last_update = sess.execute(select(CatalogUpdateTime.updated_at).where(CatalogUpdateTime.catalog_name==catalog_name)).scalar()
    #         if last_update.strftime("%Y-%m-%d") == str(cur_time.date()):
    #             return
    #
    #     self.log.add(LOG_ID, f"Обновление {catalog_name} ...",
    #                  f"Обновление <span style='color:{colors.green_log_color};font-weight:bold;'>{catalog_name}</span> ...",)
    #
    #     sess.query(PriceCompareCatalog).delete()
    #     sess.execute(text(f"ALTER SEQUENCE {PriceCompareCatalog.__tablename__}_id_seq restart 1"))
    #
    #     subq = select(TotalPrice_1._15code_optt, TotalPrice_1._07supplier_code, TotalPrice_1._05price, TotalPrice_1._05price).where(and_(
    #             TotalPrice_1._07supplier_code==SupplierPriceSettings.price_code, func.upper(SupplierPriceSettings.for_price_compare)=='ДА'),
    #             TotalPrice_1._20exclude == None, TotalPrice_1._07supplier_code == MailReport.price_code, MailReport.date > func.now() - text("interval '25 hour'"))
    #
    #     rows = sess.execute(insert(PriceCompareCatalog).from_select(['_15code_optt', 'price_code', 'old_price', 'price'], subq)).rowcount
    #     self.log.add(LOG_ID, f"Всего строк {rows}", )
    #
    #     cnt_price = select(PriceCompareCatalog._15code_optt, func.count(PriceCompareCatalog.id).label('cnt')). \
    #         group_by(PriceCompareCatalog._15code_optt).having(func.count(PriceCompareCatalog.id) > 1)
    #     sess.execute(update(PriceCompareCatalog).where(PriceCompareCatalog._15code_optt == cnt_price.c._15code_optt).values(suppliers_count=cnt_price.c.cnt))
    #
    #     # Удаление всех, кроме мин цен
    #     min_price_q = select(PriceCompareCatalog._15code_optt, func.min(PriceCompareCatalog.old_price).label('min_price')).where(
    #                 PriceCompareCatalog.suppliers_count > 1).group_by(PriceCompareCatalog._15code_optt)
    #     sess.execute(update(PriceCompareCatalog).where(PriceCompareCatalog._15code_optt == min_price_q.c._15code_optt).values(
    #             price=min_price_q.c.min_price, duple=True))
    #     dup_del_1 = sess.query(PriceCompareCatalog).where(PriceCompareCatalog.old_price != PriceCompareCatalog.price).delete()
    #
    #     # Оставить только строки с max id
    #     max_id_q = select(PriceCompareCatalog._15code_optt, func.max(PriceCompareCatalog.id).label('max_id')).where(
    #                 PriceCompareCatalog.duple == True).group_by(PriceCompareCatalog._15code_optt)
    #     # sess.execute(update(PriceCompareCatalog).where(and_(PriceCompareCatalog._15code_optt == max_id_q.c._15code_optt,
    #     #                                                     PriceCompareCatalog.id != max_id_q.c.max_id)).values(
    #     #         price=min_price_q.c.min_price, discount=-1))
    #     dup_del_2 = sess.query(PriceCompareCatalog).where(and_(PriceCompareCatalog._15code_optt == max_id_q.c._15code_optt,
    #                 PriceCompareCatalog.id != max_id_q.c.max_id)).delete()
    #
    #     dup_del = dup_del_1 + dup_del_2
    #     self.log.add(LOG_ID, f"Удалено дублей {dup_del}", )
    #
    #     # Скидки int
    #     sess.execute(update(PriceCompareCatalog).where(and_(PriceCompareDiscount.suppliers_count.op("~")("^\d+$"),
    #                                                         PriceCompareCatalog.suppliers_count == cast(PriceCompareDiscount.suppliers_count, Integer))
    #                                                    ).values(price=(PriceCompareCatalog.old_price * (1 + PriceCompareDiscount.discount))))
    #     # Скидки вида: >15
    #     custom_suppliers_counts = sess.execute(select(PriceCompareDiscount).where(PriceCompareDiscount.suppliers_count.op("~")("^[><]"))).scalars().all()
    #     # print(custom_suppliers_counts)
    #     for csc in custom_suppliers_counts:
    #         if '>' in csc.suppliers_count:
    #             count_filter = int(''.join([i if i.isdigit() else '' for i in csc.suppliers_count]))
    #             sess.execute(update(PriceCompareCatalog).where(PriceCompareCatalog.suppliers_count > count_filter).values(
    #                     price=(PriceCompareCatalog.old_price * (1 + csc.discount))))
    #         if '<' in csc.suppliers_count:
    #             count_filter = int(''.join([i if i.isdigit() else '' for i in csc.suppliers_count]))
    #             sess.execute(update(PriceCompareCatalog).where(PriceCompareCatalog.suppliers_count < count_filter).values(
    #                     price=(PriceCompareCatalog.old_price * (1 + csc.discount))))
    #
    #     # Слияние PriceCompareCatalog с PrevDynamicParts
    #     sess.execute(update(PriceCompareCatalog).where(and_(PriceCompareCatalog._15code_optt == PrevDynamicParts.code_optt,
    #                                                         PrevDynamicParts.code_optt != None)).values(
    #                         price=func.greatest(PriceCompareCatalog.price, PrevDynamicParts.store_price_rub), price_code='prev'))
    #
    #     new_rows = select(literal_column("'prev new'"), PrevDynamicParts.code_optt, PrevDynamicParts.store_price_rub).where(
    #                         ~exists().where(and_(PriceCompareCatalog._15code_optt == PrevDynamicParts.code_optt,
    #                                                         PrevDynamicParts.code_optt != None)))
    #     sess.execute(insert(PriceCompareCatalog).from_select(['price_code', '_15code_optt', 'price'], new_rows))
    #
    #
    #     sess.query(CatalogUpdateTime).filter(CatalogUpdateTime.catalog_name == catalog_name).delete()
    #     sess.add(CatalogUpdateTime(catalog_name=catalog_name, updated_at=cur_time.strftime("%Y-%m-%d %H:%M:%S")))
    #     sess.commit()
    #     self.log.add(LOG_ID, f"{catalog_name} обновлен [{str(datetime.datetime.now() - cur_time)[:7]}]",
    #                  f"<span style='color:{colors.green_log_color};font-weight:bold;'>{catalog_name}</span> обновлен [{str(datetime.datetime.now() - cur_time)[:7]}]")


def old_words_except(sess):
    cols_dict = {"Ключ1 поставщика": TotalPrice_2.key1_s, "Артикул поставщика": TotalPrice_2.article_s,
                 "Производитель поставщика": TotalPrice_2.brand_s,
                 "Наименование поставщика": TotalPrice_2.name_s, "Валюта поставщика": TotalPrice_2.currency_s,
                 "Примечание поставщика": TotalPrice_2.notice_s,
                 "Ключ1П": TotalPrice_2.key1_s, "АртикулП": TotalPrice_2.article_s, "ПроизводительП": TotalPrice_2.brand_s,
                 "НаименованиеП": TotalPrice_2.name_s, " ВалютаП": TotalPrice_2.currency_s, "ПримечаниеП": TotalPrice_2.notice_s,
                 "15КодТутОптТорг": TotalPrice_2._15code_optt,
                 }
    check_types = {"Начинается с": lambda col, x: col.ilike(f"{x}%"),  # '^{}'], startswith
                   "Содержит": lambda col, x: col.ilike(f"%{x}%"),  # '{}'],
                   "Не содержит": lambda col, x: not_(col.contains(x)),  # '{}'],
                   "Заканчивается на": lambda col, x: col.ilike(f"%{x}"),  # '{}$'], endswith
                   "Равно": lambda col, x: func.upper(col) == x,
                   "Не равно": lambda col, x: func.upper(col) != x,
                   }
    words = sess.execute(select(ColsFix).where(ColsFix.col_change == '20ИсключитьИзПрайса')).scalars().all()

    not_like = dict()  # key: find, price_code
    for w in words:
        # print(f"{w.col_find}|{w.change_type}|{w.set}")
        check = check_types.get(f"{w.change_type}", None)
        col = cols_dict.get(w.col_find, None)
        # print(check, col)
        if check and col:
            if w.change_type == 'Не содержит':
                # not_like.append([col, w.find])
                if not_like.get(w.col_find, None):
                    not_like[w.col_find].append([w.find, w.price_code])
                else:
                    not_like[w.col_find] = [w.find, w.price_code]
                continue
            sess.execute(update(TotalPrice_2).where(and_(check(col, w.find), TotalPrice_2._20exclude==None,
                                                         TotalPrice_2._07supplier_code==w.price_code)).values(_20exclude=str(w.set)[:50]))

    if not_like:
        # print(not_like)
        for i in not_like:
            cond = []
            values = ''
            not_like_cols = set(not_like[i][0])
            for c in not_like_cols:
                # print(c)
                values += f"{c}, "
                # cond.append(cols_dict[i].contains(c))
                cond.append(cols_dict[i].ilike(f"%{c}%"))
            values = values[:-2]
            # print(cond)
            sess.execute(update(TotalPrice_2).where(and_(not_(or_(*cond)), TotalPrice_2._20exclude == None,
                                                         TotalPrice_2._07supplier_code == not_like[i][1])).values(_20exclude=values[:50]))






def cols_fix(sess):
    cols_name_find = {"Ключ1 поставщика": TotalPrice_2.key1_s, "Артикул поставщика": TotalPrice_2.article_s,
                 "Производитель поставщика": TotalPrice_2.brand_s,
                 "Наименование поставщика": TotalPrice_2.name_s, "Валюта поставщика": TotalPrice_2.currency_s,
                 "Примечание поставщика": TotalPrice_2.notice_s, "01Артикул": TotalPrice_2._01article,
                 "14Производитель заполнен": TotalPrice_2._14brand_filled_in,
                 "03Наименование": TotalPrice_2._03name, "15КодТутОптТорг": TotalPrice_2._15code_optt,
                 }
    cols_name_set = {"01Артикул": TotalPrice_2._01article, "03Наименование": TotalPrice_2._03name,
                 "Примечание поставщика": TotalPrice_2.notice_s,
                 "15КодТутОптТорг": TotalPrice_2._15code_optt, "06Кратность": TotalPrice_2._06mult,
                 }
    # cols_name_set = {k: cols_name_set[k] for k in keys}
    # print(cols_name_set)
    custom_cols = {"Ключ1 поставщика": TotalPrice_2.key1_s.__dict__['name'],
                   "Артикул поставщика": TotalPrice_2.article_s.__dict__['name'],
                   "Производитель поставщика": TotalPrice_2.brand_s.__dict__['name'],
                   "Наименование поставщика": TotalPrice_2.name_s.__dict__['name'],
                   "Количество поставщика": TotalPrice_2.count_s.__dict__['name'],
                   "Цена поставщика": TotalPrice_2.price_s.__dict__['name'],
                   "Валюта поставщика": TotalPrice_2.currency_s.__dict__['name'], }
    change_types = {"Начинается с": [lambda tb, x: tb.startswith(x), '^{}'],
                    "Содержит": [lambda tb, x: tb.contains(x), '{}'],
                    "Заканчивается на": [lambda tb, x: tb.endswith(x), '{}$'],
                    "Равно": [lambda tb, x: tb == x, '{}$'],
                    "Не равно": [lambda tb, x: tb != x, '{}$'],
                    "Добавить в конце": True,
                    "Добавить в начале": True,
                    }
    req = select(ColsFix).where(ColsFix.col_change.in_(cols_name_set.keys()))
    cols_settings = sess.execute(req).scalars().all()  # Price_1.article_s

    for cs in cols_settings:
        # print(f"{cs.col_change}|{cs.change_type}|{cs.find}|{cs.set}")#|{cols_name[cs.col_find]}")
        change_type = change_types.get(cs.change_type, None)
        set_col_name = cols_name_set.get(cs.col_change, None)
        find_col_name = cols_name_find.get(cs.col_find, None)
        # print(f"{change_type}|{col_name}")
        if change_type and set_col_name and find_col_name:  # Производитель поставщика: Цена поставщика р. (Количество поставщика шт.)
            # print(change_type, set_col_name, find_col_name)
            if cs.change_type in ("Добавить в конце", "Добавить в начале"):
                change = cs.set
                not_null_check = "and "

                for c in custom_cols:
                    new_change = re.sub(c, f"',{custom_cols[c]},'", change)
                    if new_change != change:
                        change = new_change
                        not_null_check += f"{custom_cols[c]} is not NULL and "

                if change.startswith("',"):
                    change = change[2:]
                else:
                    change = f"'{change}"
                if change.endswith(",'"):
                    change = change[:-2]
                else:
                    change = f"{change}'"
                # print(change)
                if not_null_check != "and ":
                    not_null_check = not_null_check[:-5]
                else:
                    not_null_check = ''

                if cs.change_type == "Добавить в конце":
                    add_order = f"{find_col_name.__dict__['name']}, {change}"
                else:
                    add_order = f"{change},{find_col_name.__dict__['name']}"

                req_text = (f"update {TotalPrice_2.__tablename__} set {set_col_name} = CONCAT({add_order}) "
                            f"where _07supplier_code = '{cs.price_code}' {not_null_check}")
                # print(req_text)
                sess.execute(text(req_text))
                # return
                # pb = func.concat(Price_1.brand_s, ' ', func.cast(change.format(brand_s=Price_1.brand_s, article_s=Price_1.article_s), String))
                # req = update(Price_1).where(Price_1._07supplier_code == price_code
                #                             ).values({cols_name[a.col_name][1]: func.concat(cols_name[a.col_name][0],
                #                                                                             # pb
                #                         # change.format(brand_s=Price_1.brand_s, article_s=Price_1.article_s)
                #                                                                             )
                # })
                # sess.execute(req)
            elif cs.col_change == '06Кратность':
                req = update(TotalPrice_2).where(and_(change_type[0](func.upper(find_col_name), cs.find),
                                                      TotalPrice_2._07supplier_code == cs.price_code)
                ).values({set_col_name: 0 if not cs.set else int(cs.set)})
                sess.execute(req)
            else:
                # print(cs.price_code, cs.find, cs.change_type, cs.col_find)
                cs_find = str(cs.find).replace("\\", "\\\\").replace('_', r"\_").replace('%', r"\%")
                req = update(TotalPrice_2).where(and_(change_type[0](func.upper(find_col_name), cs_find), TotalPrice_2._07supplier_code == cs.price_code)
                ).values({set_col_name: find_col_name.regexp_replace(change_type[1].format(re.escape(cs.find)), "" if not cs.set else cs.set)})
                sess.execute(req)



def mail_notification_send(header_text, html_text):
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


class CreateBasePrice(QThread):
    CreateBasePriceSignal = Signal(bool)

    def __init__(self, log=None, force_update=False, parent=None):
        self.log = log
        self.force_update = force_update
        QThread.__init__(self, parent)

    def run(self):
        self.CreateBasePriceSignal.emit(False)
        # limit = 1_048_500
        try:
            catalog_name = 'Базовая цена'
            with session() as sess:
                # report_parts_count = sess.execute(select(func.count()).select_from(TotalPrice_1)).scalar()
                # report_parts_count = math.ceil(report_parts_count / 1_040_500)
                # print(f"{report_parts_count=}")
                # report_parts_count = 4
                hm = sess.execute(select(AppSettings.var).where(AppSettings.param == "base_price_update")).scalar()
                h, m = hm.split()

                cur_time = datetime.datetime.now()

                if not self.force_update:
                    last_update = sess.execute(select(CatalogUpdateTime.updated_at).where(
                        CatalogUpdateTime.catalog_name == catalog_name)).scalar()
                    compare_time = datetime.datetime.strptime(f"{str(last_update)[:10]} {h}:{m}:00","%Y-%m-%d %H:%M:%S")
                    # print(f"{compare_time=}")
                    if cur_time.hour > 8 or (cur_time - compare_time).days < 1:
                        return

                self.log.add(LOG_ID, f"Обновление {catalog_name} ...",
                             f"Обновление <span style='color:{colors.green_log_color};font-weight:bold;'>{catalog_name}</span> ...")

                sess.query(BasePrice).delete()
                sess.execute(text(f"ALTER SEQUENCE {BasePrice.__tablename__}_id_seq restart 1"))

                actual_prices = select(distinct(MailReport.price_code))\
                    .where(datetime.datetime.now() - datetime.timedelta(days=1) < MailReport.date)
                subq = select(TotalPrice_1._01article_comp, TotalPrice_1._14brand_filled_in, TotalPrice_1._05price,
                              TotalPrice_1._07supplier_code).where(
                    and_(TotalPrice_1._07supplier_code.in_(actual_prices), TotalPrice_1._07supplier_code == SupplierPriceSettings.price_code,
                         SupplierPriceSettings.is_base_price == 'ДА',
                         TotalPrice_1._20exclude == None, TotalPrice_1._05price > 0,
                         TotalPrice_1._14brand_filled_in != None, TotalPrice_1._01article_comp != None))
                sess.execute(insert(BasePrice).from_select(['article', 'brand', 'price_b', 'min_supplier'], subq))
                sess.query(BasePrice).where(BasePrice.brand.in_(select(distinct(Brands.correct_brand)).where(Brands.base_price != 'ДА'))).delete()
                sess.query(BasePrice).where(and_(BasePrice.article == MassOffers.article, BasePrice.brand == MassOffers.brand, MassOffers.offers_count <= 1)).delete()
                sess.commit()

                min_price_T = select(BasePrice.article, BasePrice.brand,
                                     func.min(BasePrice.price_b).label('min_price')) \
                    .group_by(BasePrice.article, BasePrice.brand).having(func.count(BasePrice.id) > 1)
                min_supl_T = select(BasePrice.article.label('min_art'), BasePrice.brand.label('min_brand'),
                                    BasePrice.min_supplier.label('min_supl')) \
                    .where(and_(BasePrice.article == min_price_T.c.article, BasePrice.brand == min_price_T.c.brand,
                                BasePrice.price_b == min_price_T.c.min_price))
                sess.execute(update(BasePrice).where(
                    and_(BasePrice.article == min_supl_T.c.min_art, BasePrice.brand == min_supl_T.c.min_brand)).
                             values(min_supplier=min_supl_T.c.min_supl))

                avg_price = select(BasePrice.article, BasePrice.brand,
                                   func.avg(BasePrice.price_b).label('avg_price_b'),
                                   func.min(BasePrice.price_b).label('min_price_b')).group_by(BasePrice.article,
                                                                                              BasePrice.brand)
                sess.execute(update(BasePrice).where(
                    and_(BasePrice.article == avg_price.c.article, BasePrice.brand == avg_price.c.brand)).
                             values(price_b=avg_price.c.avg_price_b, min_price=avg_price.c.min_price_b))

                max_id_dupl = select(func.max(BasePrice.id).label('max_id')).group_by(BasePrice.article,
                                                                                      BasePrice.brand)
                sess.execute(update(BasePrice).where(BasePrice.id.in_(max_id_dupl)).values(duple=False))
                sess.query(BasePrice).where(BasePrice.duple == True).delete()
                sess.commit()

                # Удаление старых данных
                # for file in os.listdir(fr"{settings_data['catalogs_dir']}/pre Справочник Базовая цена"):
                #     if file.startswith('Справочник Базовая цена - страница'):
                #         os.remove(fr"{settings_data['catalogs_dir']}/pre Справочник Базовая цена/{file}")
                #
                # loaded = 0
                # for i in range(1, report_parts_count + 1):
                #     df = pd.DataFrame(columns=['Артикул', 'Бренд', 'ЦенаБ', 'Мин. Цена', 'Мин. Поставщик'])
                #     df.to_csv(
                #         fr"{settings_data['catalogs_dir']}/pre Справочник Базовая цена/Справочник Базовая цена - страница {i}.csv",
                #         sep=';', decimal=',',
                #         encoding="windows-1251", index=False, errors='ignore')
                #     req = select(BasePrice.article, BasePrice.brand, BasePrice.price_b, BasePrice.min_price,
                #                  BasePrice.min_supplier). \
                #         order_by(BasePrice.id).offset(loaded).limit(limit)
                #     df = pd.read_sql_query(req, sess.connection(), index_col=None)
                #
                #     df.to_csv(
                #         fr"{settings_data['catalogs_dir']}/pre Справочник Базовая цена/Справочник Базовая цена - страница {i}.csv",
                #         mode='a',
                #         sep=';', decimal=',', encoding="windows-1251", index=False, header=False, errors='ignore')
                #
                #     df_len = len(df)
                #     loaded += df_len
                #
                # # create_csv_catalog(path_to_catalogs + "/pre Справочник Базовая цена/Базовая цена - страница {}.csv",
                # #                    """SELECT base_price.Артикул as "Артикул", base_price.Бренд as "Бренд",
                # #                         base_price.ЦенаБ as "ЦенаБ", base_price.ЦенаМин as "Мин. Цена", ЦенаМинПоставщик
                # #                         as "Мин. Поставщик" FROM base_price ORDER BY Бренд OFFSET {} LIMIT {}""",
                # #                    host, user, password, db_name, report_parts_count)
                # #
                # for file in os.listdir(fr"{settings_data['catalogs_dir']}/Справочник Базовая цена"):
                #     if file.startswith('Справочник Базовая цена - страница'):
                #         os.remove(fr"{settings_data['catalogs_dir']}/Справочник Базовая цена/{file}")
                #
                # for i in range(1, report_parts_count + 1):
                #     shutil.copy(
                #         fr"{settings_data['catalogs_dir']}/pre Справочник Базовая цена/Справочник Базовая цена - страница {i}.csv",
                #         fr"{settings_data['catalogs_dir']}/Справочник Базовая цена/Справочник Базовая цена - страница {i}.csv")

                # Обновление итога
                sess.execute(update(TotalPrice_2).where(and_(TotalPrice_2._01article_comp == BasePrice.article,
                                                             TotalPrice_2._14brand_filled_in == BasePrice.brand))
                             .values(price_b=BasePrice.price_b, min_price=BasePrice.min_price,
                                     min_supplier=BasePrice.min_supplier))

                sess.query(CatalogUpdateTime).filter(CatalogUpdateTime.catalog_name == catalog_name).delete()
                sess.add(
                    CatalogUpdateTime(catalog_name=catalog_name, updated_at=cur_time.strftime("%Y-%m-%d %H:%M:%S")))
                sess.commit()


            self.log.add(LOG_ID, f"{catalog_name} обновлен [{str(datetime.datetime.now() - cur_time)[:7]}]",
                         f"<span style='color:{colors.green_log_color};font-weight:bold;'>{catalog_name}</span> "
                         f"Обновлен [{str(datetime.datetime.now() - cur_time)[:7]}]")
        # except (OperationalError, UnboundExecutionError) as db_ex:
        #     raise db_ex
        except Exception as ex:
            ex_text = traceback.format_exc()
            self.log.error(LOG_ID, f"CreateBasePrice Error", ex_text)
        finally:
            self.CreateBasePriceSignal.emit(True)


class CreateMassOffers(QThread):
    CreateMassOffersSignal = Signal(bool)

    def __init__(self, log=None, force_update=False, parent=None):
        self.log = log
        self.force_update = force_update
        QThread.__init__(self, parent)

    def run(self):
        self.CreateMassOffersSignal.emit(False)
        # limit = 1_048_500
        try:
            catalog_name = 'Предложений в опте'
            with session() as sess:
                # report_parts_count = sess.execute(select(func.count()).select_from(TotalPrice_1)).scalar()
                # report_parts_count = math.ceil(report_parts_count / 1_040_500)
                # print(f"{report_parts_count=}")
                # report_parts_count = 4
                hm = sess.execute(select(AppSettings.var).where(AppSettings.param == "mass_offers_update")).scalar()
                h, m = hm.split()
                # hm_time = datetime.time(int(h), int(m))

                cur_time = datetime.datetime.now()

                if not self.force_update:
                    last_update = sess.execute(select(CatalogUpdateTime.updated_at).where(
                        CatalogUpdateTime.catalog_name == catalog_name)).scalar()
                    compare_time = datetime.datetime.strptime(f"{str(last_update)[:10]} {h}:{m}:00", "%Y-%m-%d %H:%M:%S")
                    # print(f"{compare_time=}")
                    if cur_time.hour > 8 or (cur_time - compare_time).days < 1:
                        return

                # report_parts_count = math.ceil(sess.execute(select(func.count()).select_from(TotalPrice_1)).scalar() / limit)
                # if report_parts_count < 1:
                #     report_parts_count = 1


                self.log.add(LOG_ID, f"Обновление {catalog_name} ...",
                             f"Обновление <span style='color:{colors.green_log_color};font-weight:bold;'>{catalog_name}</span> ...")

                sess.query(MassOffers).delete()
                sess.execute(text(f"ALTER SEQUENCE {MassOffers.__tablename__}_id_seq restart 1"))

                actual_prices = select(distinct(MailReport.price_code))\
                    .where(datetime.datetime.now() - datetime.timedelta(days=1) < MailReport.date)
                subq = select(TotalPrice_1._01article_comp, TotalPrice_1._14brand_filled_in, TotalPrice_1._07supplier_code).where(
                    and_(TotalPrice_1._07supplier_code.in_(actual_prices), TotalPrice_1._07supplier_code == SupplierPriceSettings.price_code,
                         func.upper(SupplierPriceSettings.wholesale) == 'ДА', func.upper(SupplierPriceSettings.works) == 'ДА',
                         TotalPrice_1._20exclude == None, TotalPrice_1._05price > 0,
                         TotalPrice_1._14brand_filled_in != None, TotalPrice_1._01article_comp != None))
                sess.execute(insert(MassOffers).from_select(['article', 'brand', 'price_code'], subq))
                sess.query(MassOffers).where(
                    MassOffers.brand.in_(select(distinct(Brands.correct_brand)).where(Brands.mass_offers != 'ДА'))).delete()


                # # Замена 1MIK, 2MIK на MIK

                sess.execute(update(MassOffers).where(MassOffers.price_code == SupplierPriceSettings.price_code).
                             values(price_code=SupplierPriceSettings.supplier_code))
                # # Удаление дублей в разрезе MIK
                duple_pos = select(MassOffers.article, MassOffers.brand, MassOffers.price_code).\
                    group_by(MassOffers.article, MassOffers.brand, MassOffers.price_code).having(func.count(MassOffers.id) > 1)
                sess.execute(update(MassOffers).where(and_(MassOffers.article == duple_pos.c.article, MassOffers.brand == duple_pos.c.brand,
                                                           MassOffers.price_code == duple_pos.c.price_code)).values(duple=True))

                max_id_in_duple = select(func.max(MassOffers.id)).where(MassOffers.duple == True).\
                    group_by(MassOffers.article, MassOffers.brand, MassOffers.price_code)
                sess.execute(update(MassOffers).where(and_(MassOffers.duple == True, MassOffers.id.in_(max_id_in_duple))).
                             values(duple=False))
                sess.query(MassOffers).where(MassOffers.duple == True).delete()

                # # Предложений_в_опте
                cnt_price = select(MassOffers.article, MassOffers.brand, func.count(MassOffers.id).label('cnt')).\
                    group_by(MassOffers.article, MassOffers.brand).having(func.count(MassOffers.id) > 1)
                sess.execute(update(MassOffers).where(and_(MassOffers.article == cnt_price.c.article, MassOffers.brand == cnt_price.c.brand)).
                             values(offers_count=cnt_price.c.cnt))

                # # Удаление дублей (Артикул, Бренд)
                max_id_in_duple = select(MassOffers.article, MassOffers.brand).group_by(MassOffers.article, MassOffers.brand).\
                    having(func.count(MassOffers.id) > 1)
                sess.execute(update(MassOffers).where(and_(MassOffers.article == max_id_in_duple.c.article,
                                                           MassOffers.brand == max_id_in_duple.c.brand)).values(duple=True))

                max_id_in_duple = select(func.max(MassOffers.id)).where(MassOffers.duple == True).group_by(MassOffers.article, MassOffers.brand). \
                    having(func.count(MassOffers.id) > 1)
                sess.execute(update(MassOffers).where(MassOffers.id.in_(max_id_in_duple)).values(duple=False))
                sess.query(MassOffers).where(MassOffers.duple == True).delete()  # MassOffers.offers_count <= 1

                sess.commit()

                # for file in os.listdir(fr"{settings_data['catalogs_dir']}/pre Справочник Предложений в опте"):
                #     if file.startswith('Справочник Предложений в опте - страница'):
                #         os.remove(fr"{settings_data['catalogs_dir']}/pre Справочник Предложений в опте/{file}")
                #
                # loaded = 0
                # for i in range(1, report_parts_count + 1):
                #     df = pd.DataFrame(columns=['Артикул', 'Бренд', 'Предложений в опте'])
                #     df.to_csv(
                #         fr"{settings_data['catalogs_dir']}/pre Справочник Предложений в опте/Справочник Предложений в опте - страница {i}.csv",
                #         sep=';', decimal=',',
                #         encoding="windows-1251", index=False, errors='ignore')
                #     req = select(MassOffers.article, MassOffers.brand, MassOffers.offers_count).order_by(MassOffers.id).offset(loaded).limit(limit)
                #     df = pd.read_sql_query(req, sess.connection(), index_col=None)
                #
                #     df.to_csv(
                #         fr"{settings_data['catalogs_dir']}/pre Справочник Предложений в опте/Справочник Предложений в опте - страница {i}.csv",
                #         mode='a',
                #         sep=';', decimal=',', encoding="windows-1251", index=False, header=False, errors='ignore')
                #
                #     df_len = len(df)
                #     loaded += df_len
                #
                # for file in os.listdir(fr"{settings_data['catalogs_dir']}/Справочник Предложений в опте"):
                #     if file.startswith('Справочник Предложений в опте - страница'):
                #         os.remove(fr"{settings_data['catalogs_dir']}/Справочник Предложений в опте/{file}")
                #
                # for i in range(1, report_parts_count + 1):
                #     shutil.copy(
                #         fr"{settings_data['catalogs_dir']}/pre Справочник Предложений в опте/Справочник Предложений в опте - страница {i}.csv",
                #         fr"{settings_data['catalogs_dir']}/Справочник Предложений в опте/Справочник Предложений в опте - страница {i}.csv")

                # Обновление итога
                sess.execute(update(TotalPrice_2).where(and_(TotalPrice_2._01article_comp == MassOffers.article,
                                                        TotalPrice_2._14brand_filled_in == MassOffers.brand))
                             .values(offers_wh=MassOffers.offers_count))

                sess.query(CatalogUpdateTime).filter(CatalogUpdateTime.catalog_name == catalog_name).delete()
                sess.add(
                    CatalogUpdateTime(catalog_name=catalog_name, updated_at=cur_time.strftime("%Y-%m-%d %H:%M:%S")))
                sess.commit()

            self.log.add(LOG_ID, f"{catalog_name} обновлён [{str(datetime.datetime.now() - cur_time)[:7]}]",
                         f"Обновление <span style='color:{colors.green_log_color};font-weight:bold;'>{catalog_name}</span> "
                         f"обновлён [{str(datetime.datetime.now() - cur_time)[:7]}]")
        except (OperationalError, UnboundExecutionError) as db_ex:
            raise db_ex
        except Exception as ex:
            ex_text = traceback.format_exc()
            self.log.error(LOG_ID, f"CreateMassOffers Error", ex_text)
        finally:
            self.CreateMassOffersSignal.emit(True)


class SaveTime(QThread):
    def __init__(self, BasePriceTime, MassOffersTime, log=None, parent=None):
        self.param_dict = {PARAM_LIST[0]: BasePriceTime, PARAM_LIST[1]: MassOffersTime}
        self.log = log
        QThread.__init__(self, parent)

    def run(self):
        try:
            with session() as sess:
                sess.query(AppSettings).filter(AppSettings.param.in_(PARAM_LIST)).delete()
                for k in self.param_dict:
                    sess.add(AppSettings(param=k, var=f"{self.param_dict[k].hour()} {self.param_dict[k].minute()}"))
                sess.commit()
            self.log.add(LOG_ID, f"Время сохранено", f"<span style='color:{colors.green_log_color};font-weight:bold;'>Время сохранено</span>  ")
        except Exception as ex:
            ex_text = traceback.format_exc()
            self.log.error(LOG_ID, f"SaveTime Error", ex_text)


# class SaveTgTime(QThread):
#     def __init__(self, tg_time, log=None, parent=None):
#         self.log = log
#         self.tg_time = tg_time
#         QThread.__init__(self, parent)
#
#     def run(self):
#         try:
#             with session() as sess:
#                 sess.query(AppSettings).filter(AppSettings.param=='tg_notification_time').delete()
#                 sess.add(AppSettings(param='tg_notification_time', var=f"{self.tg_time.hour()} {self.tg_time.minute()}"))
#                 sess.commit()
#             self.log.add(LOG_ID, f"Время сохранено", f"<span style='color:{colors.green_log_color};font-weight:bold;'>Время сохранено</span>  ")
#         except Exception as ex:
#             ex_text = traceback.format_exc()
#             self.log.error(LOG_ID, f"SaveTgTime Error", ex_text)

class SaveCond3Time(QThread):
    def __init__(self, tg_time, log=None, parent=None):
        self.log = log
        self.tg_time = tg_time
        QThread.__init__(self, parent)

    def run(self):
        try:
            with session() as sess:
                sess.query(AppSettings).filter(AppSettings.param == 'last_DB_4_update').delete()
                sess.add(AppSettings(param='last_DB_4_update',
                                     var=f"{self.tg_time.hour()} {self.tg_time.minute()}"))
                sess.commit()
            self.log.add(LOG_ID, f"Время сохранено",
                         f"<span style='color:{colors.green_log_color};font-weight:bold;'>Время сохранено</span>  ")
        except Exception as ex:
            ex_text = traceback.format_exc()
            self.log.error(LOG_ID, f"SaveCond3Time Error", ex_text)

class CatalogsUpdateTable(QThread):
    CatalogsInfoSignal = Signal(CatalogUpdateTime)
    TimeUpdateSetSignal = Signal(str)
    def __init__(self, log=None, parent=None):
        self.log = log
        QThread.__init__(self, parent)

    def run(self):
        try:
            with session() as sess:
                catalogs_info = sess.execute(select(CatalogUpdateTime)).scalars().all()
                # print(f"{catalogs_info=}")
                self.CatalogsInfoSignal.emit(catalogs_info)
            # self.log.add(LOG_ID, f"Таблица 'Последние обновления - справочники' обновлена", f"Таблица <span style='color:{colors.green_log_color};'>"
            #                                                                                 f"'Последние обновления - справочники'</span> обновлена  ")
            self.TimeUpdateSetSignal.emit(datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
        except Exception as ex:
            ex_text = traceback.format_exc()
            self.log.error(LOG_ID, f"CatalogsUpdateTable Error", ex_text)


class CurrencyUpdateTable(QThread):
    CurrencyInfoSignal = Signal(ExchangeRate)
    TimeUpdateSetSignal = Signal(str)
    def __init__(self, log=None, parent=None):
        self.log = log
        QThread.__init__(self, parent)

    def run(self):
        try:
            with session() as sess:
                catalogs_info = sess.execute(select(ExchangeRate).where(ExchangeRate.code.in_(['USD', 'EUR', 'CNY']))).scalars().all()
                self.CurrencyInfoSignal.emit(catalogs_info)
                catalogs_info = sess.execute(select(ExchangeRate).where(ExchangeRate.code.notin_(['USD', 'EUR', 'CNY']))).scalars().all()
                self.CurrencyInfoSignal.emit(catalogs_info)
            # self.log.add(LOG_ID, f"Таблица 'Курс валют' обновлена", f"Таблица <span style='color:{colors.green_log_color};'>"
            #                                                         f"'Курс валют'</span> обновлена  ")
            self.TimeUpdateSetSignal.emit(datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
        except Exception as ex:
            ex_text = traceback.format_exc()
            self.log.error(LOG_ID, f"CurrencyUpdateTable Error", ex_text)

def get_catalogs_time_update():
    try:
        with session() as sess:
            req = select(AppSettings).where(AppSettings.param.in_(PARAM_LIST))
            times = sess.execute(req).scalars().all()
            times = {t.param: t.var for t in times}

            return times
    except:
        return None

def set_lot(self, sess):
    cur_dt = datetime.datetime.now()
    if cur_dt.weekday() in (4, 5, 6) or cur_dt.date() in holidays.RU(years=datetime.datetime.now().year):
        # self.log.add(LOG_ID, f"Учитывается supplier_weekend_min_lot_int")
        # max_lot = sess.execute(select(func.greatest(SuppliersForm.supplier_min_lot_int, SuppliersForm.supplier_weekend_min_lot_int)).
        #     where(SuppliersForm.setting == tbl._07supplier_code)).scalar()
        max_lot = func.greatest(SuppliersForm.supplier_min_lot_int, SuppliersForm.supplier_weekend_min_lot_int)

        mult_conds = [
            (max_lot == 0, TotalPrice_2._06mult),
            (and_(max_lot > TotalPrice_2._05price * TotalPrice_2._04count,
                  TotalPrice_2._04count > 0), TotalPrice_2._04count)
        ]
        sess.execute(update(TotalPrice_2).where(SuppliersForm.setting == TotalPrice_2._07supplier_code
                                                   ).values(_06mult_new=case(*mult_conds, else_=func.ceil(
            func.greatest(TotalPrice_2._06mult, max_lot / TotalPrice_2._05price)))))

        # 2 step
        m_count = sess.execute(
            update(TotalPrice_2).where(and_(SuppliersForm.setting == TotalPrice_2._07supplier_code,
                                               TotalPrice_2._06mult_new * TotalPrice_2._05price_plus < max_lot,
                                               TotalPrice_2._05price_plus * TotalPrice_2._04count >= max_lot,
                                               func.ceil(max_lot / TotalPrice_2._05price_plus) >= 1)).
            values(_06mult_new=func.ceil(max_lot / TotalPrice_2._05price_plus))).rowcount

        price_cond = [
            (max_lot / TotalPrice_2._06mult_new >= TotalPrice_2._05price_plus,
             max_lot / TotalPrice_2._06mult_new),
        ]
        p_count = sess.execute(
            update(TotalPrice_2).where(and_(SuppliersForm.setting == TotalPrice_2._07supplier_code,
                                               TotalPrice_2._06mult_new * TotalPrice_2._05price_plus < max_lot))
            .values(_05price_plus=case(*price_cond, else_=max_lot))).rowcount

    else:
        # max_lot = sess.execute(
        #     select(SuppliersForm.supplier_min_lot_int).where(SuppliersForm.setting == tbl._07supplier_code)).scalar()
        mult_conds = [
            (SuppliersForm.supplier_min_lot_int == 0, TotalPrice_2._06mult),
            (and_(SuppliersForm.supplier_min_lot_int > TotalPrice_2._05price * TotalPrice_2._04count,
                  TotalPrice_2._04count > 0), TotalPrice_2._04count)
        ]

        sess.execute(update(TotalPrice_2).where(SuppliersForm.setting == TotalPrice_2._07supplier_code
                                                   ).values(_06mult_new=case(*mult_conds, else_=func.ceil(
            func.greatest(TotalPrice_2._06mult, SuppliersForm.supplier_min_lot_int / TotalPrice_2._05price)))))

        # 2 step
        m_count = sess.execute(
            update(TotalPrice_2).where(and_(SuppliersForm.setting == TotalPrice_2._07supplier_code,
                                               TotalPrice_2._06mult_new * TotalPrice_2._05price_plus < SuppliersForm.supplier_min_lot_int,
                                               TotalPrice_2._05price_plus * TotalPrice_2._04count >= SuppliersForm.supplier_min_lot_int,
                                               func.ceil(
                                                   SuppliersForm.supplier_min_lot_int / TotalPrice_2._05price_plus) >= 1)).
            values(_06mult_new=func.ceil(SuppliersForm.supplier_min_lot_int / TotalPrice_2._05price_plus))).rowcount

        price_cond = [
            (SuppliersForm.supplier_min_lot_int / TotalPrice_2._06mult_new >= TotalPrice_2._05price_plus,
             SuppliersForm.supplier_min_lot_int / TotalPrice_2._06mult_new),
        ]
        # # SupplierPriceSettings.price_code == TotalPrice_2._07supplier_code,
        p_count = sess.execute(
            update(TotalPrice_2).where(and_(SuppliersForm.setting == TotalPrice_2._07supplier_code,
                                               TotalPrice_2._06mult_new * TotalPrice_2._05price_plus < SuppliersForm.supplier_min_lot_int))
            .values(_05price_plus=case(*price_cond, else_=SuppliersForm.supplier_min_lot_int))).rowcount



    return m_count, p_count

def update_count_in_price_compare_catalog(sess, price_code, table):
    # cur_time_pc = datetime.datetime.now()
    # обновление
    # self.added_rows_1 = sess.execute(update(PriceCompareCatalog).where(PriceCompareCatalog._15code_optt == self.TmpPrice_1._15code_optt
    #                                       ).values(suppliers_count=PriceCompareCatalog.suppliers_count + 1,
    #                                                price=0)).rowcount  # price=0

                                                 # updated_at = datetime.datetime.now()
                                                   # old_price=func.least(PriceCompareCatalog.old_price,
                                                   #                      self.TmpPrice_1._05price))).rowcount
    # sess.execute(update(PriceCompareCatalog).where(and_(PriceCompareCatalog._15code_optt == self.TmpPrice_1._15code_optt,
    #                                            PriceCompareCatalog.old_price > self.TmpPrice_1._05price)
    #                                       ).values(price_s=self.TmpPrice_1.price_s,
    #                                                price_code=self.TmpPrice_1._07supplier_code))

    # Удаление count <= 0
    sess.execute(update(PriceCompareCatalog).where(and_(TotalPrice_1._07supplier_code == price_code,
                                                        PriceCompareCatalog._15code_optt == TotalPrice_1._15code_optt)
                                                   ).values(suppliers_count=PriceCompareCatalog.suppliers_count - 1,
                                                            price=0))
    sess.query(PriceCompareCatalog).where(PriceCompareCatalog.suppliers_count < 0).delete()  # <= 0

    price_codes_for_price_compare = select(SupplierPriceSettings.price_code).where(func.upper(SupplierPriceSettings.for_price_compare) == 'ДА')
    cnt_price = select(TotalPrice_1._15code_optt, func.count(TotalPrice_1.id).label('cnt')
                       ).where(and_(TotalPrice_1._15code_optt==table._15code_optt,
                                    TotalPrice_1._07supplier_code.in_(price_codes_for_price_compare))).group_by(TotalPrice_1._15code_optt)
    added_rows_1 = sess.execute(update(PriceCompareCatalog).where(PriceCompareCatalog._15code_optt == cnt_price.c._15code_optt
                                          ).values(suppliers_count=cnt_price.c.cnt, price=0)).rowcount

    new_rows = select(table._15code_optt, table._07supplier_code, table.price_s,
                      table._05price, literal_column(f"now()")).where(
        ~select(1).where(PriceCompareCatalog._15code_optt == table._15code_optt).exists())

    cols_to_price_comp = ['_15code_optt', 'price_code', 'price_s', 'old_price', 'updated_at']
    added_rows_2 = sess.execute(insert(PriceCompareCatalog).from_select(cols_to_price_comp, new_rows)).rowcount
    added_rows = added_rows_1 + added_rows_2
    return added_rows, added_rows_1, added_rows_2

    # self.add_log(self.file_size_type, price_code, f"Добавлено в справочник для проценок: {self.added_rows} ({self.added_rows_1} + {self.added_rows_2})")

    # prices_for_price_compare = select(SupplierPriceSettings.price_code).where(
    #                             func.upper(SupplierPriceSettings.for_price_compare) == 'ДА')
    #
    # min_price_q = select(TotalPrice_1._15code_optt, TotalPrice_1._05price.label('min_price'),
    #                          TotalPrice_1._07supplier_code, TotalPrice_1.price_s).where(
    #         and_(PriceCompareCatalog.price==None,
    #              PriceCompareCatalog._15code_optt == TotalPrice_1._15code_optt,
    #              TotalPrice_1._07supplier_code.in_(prices_for_price_compare),)
    #     ).distinct(TotalPrice_1._15code_optt
    #                     ).order_by(TotalPrice_1._15code_optt, TotalPrice_1._05price.asc())
    #
    # recalc = sess.execute(update(PriceCompareCatalog).where(PriceCompareCatalog._15code_optt==min_price_q.c._15code_optt
    #                                ).values(old_price=min_price_q.c.min_price,
    #                                         price_s=min_price_q.c.price_s,
    #                                        price_code=min_price_q.c._07supplier_code,
    #                                        updated_at=datetime.datetime.now())).rowcount
    # print(f"{recalc=}")

def update_price_in_price_compare_catalog(sess):
    # self.add_log(self.file_size_type, price_code, f"step 1")
    prices_for_price_compare = select(SupplierPriceSettings.price_code).where(
        func.upper(SupplierPriceSettings.for_price_compare) == 'ДА')

    # min_price_q = select(TotalPrice_1._15code_optt, TotalPrice_1._05price.label('min_price'),
    #                          TotalPrice_1._07supplier_code, TotalPrice_1.price_s).where(
    #         and_(PriceCompareCatalog._15code_optt == self.TmpPrice_1._15code_optt,
    #              PriceCompareCatalog._15code_optt == TotalPrice_1._15code_optt,
    #              TotalPrice_1._07supplier_code.in_(prices_for_price_compare),
    #              TotalPrice_1._15code_optt != None, TotalPrice_1._05price > 0)
    #     ).distinct(TotalPrice_1._15code_optt
    #                     ).order_by(TotalPrice_1._15code_optt, TotalPrice_1._05price.asc())
    #
    # sess.execute(update(PriceCompareCatalog).where(PriceCompareCatalog._15code_optt==min_price_q.c._15code_optt
    #                                ).values(old_price=min_price_q.c.min_price,
    #                                         price_s=min_price_q.c.price_s,
    #                                        price_code=min_price_q.c._07supplier_code,
    #                                        updated_at=datetime.datetime.now()))

    # self.add_log(self.file_size_type, price_code, f"step 2")
    min_price_q = select(TotalPrice_1._15code_optt, TotalPrice_1._05price.label('min_price'),
                         TotalPrice_1._07supplier_code, TotalPrice_1.price_s).where(
        and_(PriceCompareCatalog.price == 0,
             PriceCompareCatalog._15code_optt == TotalPrice_1._15code_optt,
             TotalPrice_1._07supplier_code.in_(prices_for_price_compare),
             TotalPrice_1._15code_optt != None, TotalPrice_1._05price > 0)
    ).distinct(TotalPrice_1._15code_optt
               ).order_by(TotalPrice_1._15code_optt, TotalPrice_1._05price.asc())

    sess.execute(
        update(PriceCompareCatalog).where(PriceCompareCatalog._15code_optt == min_price_q.c._15code_optt
                                          ).values(old_price=min_price_q.c.min_price,
                                                   price_s=min_price_q.c.price_s,
                                                   price_code=min_price_q.c._07supplier_code,
                                                   updated_at=datetime.datetime.now()))
    # self.add_log(self.file_size_type, price_code, f"step 3")
    # print(f"{recalc=}")
    # self.apply_discounts_pcc(sess)
    update_price_compare_catalog(sess, PriceCompareCatalog)
    # self.add_log(self.file_size_type, price_code, f"step 4")

    old_rows = sess.query(PriceCompareCatalog).where(PriceCompareCatalog.price == 0).delete()
    return old_rows

def update_price_compare_catalog(sess, table):
    # clear int suppliers_count
    price_conditions_obj = sess.execute(select(PriceCompareDiscount).where(PriceCompareDiscount.suppliers_count.op("~")(r"^\d+$"))).scalars()
    price_conditions_chars = {'>': lambda obj, v: obj > v,
                        '>=': lambda obj, v: obj >= v,
                        '<': lambda obj, v: obj < v,
                        '<=': lambda obj, v: obj <= v,
                        }
    cond_list = []
    for p_cond in price_conditions_obj:
        local_cond_list = []
        conds = re.findall(r"(?:[<>]=?)\s*\d+", p_cond.price_condition)
        for c in conds:
            re_res = re.search(r'[<>]=?', c)
            if re_res:
                cond_char = re_res.group()
                val = int(''.join(filter(str.isdigit, c)))
                # cond_list.append(price_conditions[cond_char](PriceCompareDiscount.price_mult, val))
                local_cond_list.append(price_conditions_chars[cond_char](table.old_price, val))

        if local_cond_list:
            cond_list.append((and_(table.suppliers_count==cast(p_cond.suppliers_count, Integer), *local_cond_list),
                              table.old_price * (1 + p_cond.price_mult)))
            # print(p_cond.suppliers_count)
            # print(conds)
    # print(cond_list)
    req = update(table).where(and_(table.price == 0,PriceCompareDiscount.suppliers_count.op("~")(r"^\d+$"),
                                   table.suppliers_count == cast(PriceCompareDiscount.suppliers_count, Integer))
                                          ).values(price=case(*cond_list))
    # print(req.compile(compile_kwargs={"literal_binds": True},))
    sess.execute(req)

    # Скидки вида: >15
    custom_suppliers_counts = sess.execute(select(PriceCompareDiscount).where(
        PriceCompareDiscount.suppliers_count.op("~")("^[><]"))).scalars()

    cond_list = []
    for csc in custom_suppliers_counts:
        count_filter = int(''.join([i if i.isdigit() else '' for i in csc.suppliers_count]))

        conds = re.findall(r"(?:[<>]=?)\s*\d+", csc.price_condition)
        local_cond_list = []
        for c in conds:
            re_res = re.search(r'[<>]=?', c)
            if re_res:
                cond_char = re_res.group()
                val = int(''.join(filter(str.isdigit, c)))
                # cond_list.append(price_conditions[cond_char](PriceCompareDiscount.price_mult, val))
                local_cond_list.append(price_conditions_chars[cond_char](table.old_price, val))

        if local_cond_list:
            cond_char_c = None
            if '>' in csc.suppliers_count:
                cond_char_c = '>'
            if '<' in csc.suppliers_count:
                cond_char_c = '<'
            if not cond_char_c:
                continue

            cond_list.append((and_(price_conditions_chars[cond_char_c](table.suppliers_count, count_filter), *local_cond_list),
                     table.old_price * (1 + csc.price_mult)))
            # print(p_cond.suppliers_count)

    req = update(table).where(table.price == 0).values(price=case(*cond_list))
    # print(req.compile(compile_kwargs={"literal_binds": True},))
    sess.execute(req)


def update_catalog(ses, path_to_file, cols, table_class, sheet_name=0, del_table=True, skiprows=0, nrows=None, orders_table=False, null_value=False):
    '''for varchar(x), real, numeric, integer'''
    table_name = table_class.__tablename__
    con = ses.connection()

    # берутся столбцы из таблицы: название столбца, максимальная длина его поля
    if del_table:
        req = delete(table_class)
        con.execute(req)
        con.execute(text(f"ALTER SEQUENCE {table_name}_id_seq restart 1"))

    res = con.execute(text(
        f"SELECT column_name, character_maximum_length FROM information_schema.columns WHERE table_name = '{table_name}' "
        f"and column_name != 'id'")).all()
    for i in res:
        if cols.get(i[0], None):
            cols[i[0]].append(i[1])
    res = con.execute(text(
        f"SELECT column_name FROM information_schema.columns WHERE table_name = '{table_name}' and is_nullable = 'NO' "
        f"and column_name != 'id'")).all()
    pk = [i[0] for i in res]

    df = pd.read_excel(path_to_file, usecols=[cols[c][0] for c in cols], na_filter=False, sheet_name=sheet_name,
                       skiprows=skiprows, nrows=nrows)
    df = df.rename(columns={cols[c][0]: c for c in cols})

    for c in cols:
        char_limit = cols[c][1]
        if char_limit:  # str
            df[c] = df[c].apply(lambda x: str(x).replace(' ', ' '))
            df[c] = df[c].apply(lambda x: str(x)[:char_limit] or None)
        else:  # float/int
            df[c] = df[c].apply(lambda x: to_float(x, null_value))
            # df[c] = df[c].replace('', 0)
            # df = df[df[c].apply(is_float)]
            # df[c] = np.float64(df[c])
        if c in pk:  # для PK
            df = df[df[c].notna()]
    # return (df)
    # print(df)
    if orders_table:
        df = df[df['count'] > 0]  # Тех. Кол-во
        # now = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        # df['updated_at'] = now
    df.to_sql(name=table_name, con=con, if_exists='append', index=False, index_label=False, chunksize=CHUNKSIZE)

def to_float(x, null_value=False):
    try:
        x = float(str(x).replace(',', '.'))
        if math.isnan(x) or math.isinf(x):
            return None if null_value else 0
        if 1E+37 < x < 1E-37:  # real
            return None if null_value else 0
        return x
    except:
        return None if null_value else 0


def get_work_days(dt: datetime.datetime):
    dt = dt.date()
    # print(dt)
    year = dt.year
    work_days = 0
    holiday_list = holidays.RU(years=year)

    while dt < datetime.datetime.now().date():
        # print(dt)
        if dt.year != year:
            year = dt.year
            holiday_list = holidays.RU(years=year)
        if dt.weekday() not in (5, 6) and dt not in holiday_list:
            work_days += 1
        dt = dt + datetime.timedelta(days=1)

    return work_days


def get_tables_skip_row_dict(path_to_file):
    workbook = openpyxl.load_workbook(filename=path_to_file)
    tables_skip_rows_dict = dict()
    for ws in workbook.worksheets:
        for t in ws.tables:
            # print(f"{t=}")
            table = ws.tables[t]
            # print(f"{table=}")
            # print(f"{ws.title=}")
            # print(ws.title)
            # print(table.ref)
            skip_r = int(''.join(filter(str.isdigit, (str(table.ref).split(':')[0])))) - 1
            nrows = int(''.join(filter(str.isdigit, (str(table.ref).split(':')[1])))) - 1
            # print(f"{t}, {nrows=}")
            tables_skip_rows_dict[t] = [skip_r, nrows]

    return tables_skip_rows_dict
