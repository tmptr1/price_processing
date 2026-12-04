from PySide6.QtCore import QThread, Signal
import random
import multiprocessing as mp
import time
import re
import traceback
import datetime
import math
import os
import holidays
import holidays_ru
from sqlalchemy import (text, select, delete, insert, update, Sequence, and_, not_, func, distinct, or_, String, inspect,
                        case, Integer, literal_column, except_, exists, cast, Numeric)
# from sqlalchemy.dialects.postgresql import insert as p_insert
from sqlalchemy.orm import sessionmaker
from sqlalchemy.exc import OperationalError, UnboundExecutionError
import numpy as np
import pandas as pd
from python_calamine.pandas import pandas_monkeypatch
pd.set_option('future.no_silent_downcasting', True)
import openpyxl
import xml.etree.ElementTree as ET
import warnings
warnings.filterwarnings('ignore')

import colors
from models import (Base1, Base1_1, Base1_2, PriceReport, Price_1, Price_1_1, Price_1_2, SupplierPriceSettings,
                    FileSettings, ColsFix, Brands, SupplierGoodsFix, ExchangeRate, SumTable, SumTable2, SumTable3, TotalPrice_1,
                    AppSettings, RuDictionary, CommonWordExclusions, SuppliersForm, PriceCompareCatalog, PriceCompareDiscount)
from CatalogUpdate import update_price_compare_catalog
import setting
engine = setting.get_engine()
# engine.echo = True
session = sessionmaker(engine)
settings_data = setting.get_vars()

CHUNKSIZE = int(settings_data["chunk_size"])
LOG_ID = 1
REPORT_FILE = r"price_report.csv"
TABLES = [Price_1, Price_1_1, Price_1_2]
SUM_TABLES = [SumTable, SumTable2, SumTable3]
BASE = [Base1, Base1_1, Base1_2]


class MainWorker(QThread):
    UpdatePriceStatusTableSignal = Signal(int, str, str, bool)
    ResetPriceStatusTableSignal = Signal(int)
    SetProgressBarValue = Signal(int, int)
    SetTotalTome = Signal(bool)

    SetLabelColorSignal = Signal(str)
    UpdateReportSignal = Signal(bool)
    isPause = None
    total_file_count = 0
    cur_file_count = 0

    def __init__(self, file_size_limit, log=None, parent=None): # threads_count=None, sender=None
        self.log = log
        self.file_size_limit = file_size_limit
        if file_size_limit[0] == '>':
            self.file_size_type = 1  # 0 - light, 1 - heavy
        elif file_size_limit == 'without calculate':
            self.file_size_type = 2
        else:
            self.file_size_type = 0
        self.TmpPrice_1 = TABLES[self.file_size_type]
        self.TmpSum = SUM_TABLES[self.file_size_type]
        QThread.__init__(self, parent)


    def run(self):
        global session, engine
        wait_sec = 15
        self.SetLabelColorSignal.emit('green')
        while not self.isPause:
            start_cycle_time = datetime.datetime.now()
            try:
                # files = ['1FAL', '0MI1', '1IMP', '1PRD', '1VAL', '1АТХ', '1ГУД', '2AVX', '4MI0']
                price_dir = settings_data["mail_files_dir"]
                files = os.listdir(price_dir)
                for file in files:
                    if os.path.isdir(fr"{price_dir}\{file}"):
                        for file_in_dir in os.listdir(fr"{price_dir}\{file}"):
                            if not file_in_dir.startswith('~$'):
                                files.append(fr"{file}\{file_in_dir}")

                new_files = []

                with session() as sess:
                    self.mb_limit = int(sess.execute(select(AppSettings.var).where(AppSettings.param == 'mb_limit_1')).scalar())
                    # print(f"{self.mb_limit}")
                    for file in files:
                        base_file_name = os.path.basename(file)
                        if file.startswith('~$'):
                            continue
                        if file == 'Thumbs.db':  # системный файл
                            continue
                        file_name = '.'.join(base_file_name.split('.')[:-1])
                        if len(file_name) < 4:
                            continue
                        price_code = file_name[:4]
                        new_update_time = datetime.datetime.fromtimestamp(os.path.getmtime(fr"{settings_data['mail_files_dir']}/{file}")
                                                                          ).strftime("%Y-%m-%d %H:%M:%S")

                        req = select(PriceReport.updated_at).where(PriceReport.price_code == price_code)
                        last_update_tile = sess.execute(req).scalar()
                        if last_update_tile and str(last_update_tile) == new_update_time:
                            continue

                        works = sess.execute(select(func.upper(SupplierPriceSettings.works)).where(SupplierPriceSettings.price_code == price_code)).scalar()
                        if not works or works != 'ДА':
                            sess.query(PriceReport).where(PriceReport.price_code == price_code).delete()
                            sess.add(PriceReport(file_name=base_file_name, price_code=price_code,
                                                 info_message="Не работаем",
                                                 updated_at=new_update_time))
                            sess.execute(req)
                            self.log.add(LOG_ID, f"{price_code} Не работаем",
                                         f"<span style='color:{colors.orange_log_color};"
                                         f"font-weight:bold;'>{price_code}</span> Не работаем")
                            continue

                        req = select(SupplierPriceSettings.standard).where(SupplierPriceSettings.price_code == price_code)
                        standard = sess.execute(req).scalar()
                        if not standard:
                            sess.query(PriceReport).where(PriceReport.price_code == price_code).delete()
                            sess.add(PriceReport(file_name=base_file_name, price_code=price_code, info_message="Нет в условиях (4.0 - Настройка прайсов)",
                                                 updated_at=new_update_time))
                            self.log.add(LOG_ID, f"{price_code} Нет в условиях", f"<span style='color:{colors.orange_log_color};"
                                                                                 f"font-weight:bold;'>{price_code}</span> Нет в условиях")
                            continue
                        elif str(standard).upper() != 'ДА':
                            sess.query(PriceReport).where(PriceReport.price_code == price_code).delete()
                            sess.add(PriceReport(file_name=base_file_name, price_code=price_code, info_message="Не указана стандартизация",
                                                 updated_at=new_update_time))
                            sess.execute(req)
                            self.log.add(LOG_ID, f"{price_code} Не указана стандартизация",
                                         f"<span style='color:{colors.orange_log_color};"
                                         f"font-weight:bold;'>{price_code}</span> Не указана стандартизация")
                            continue

                        # TMP
                        # req = select(SupplierPriceSettings.for_price_compare).where(
                        #     SupplierPriceSettings.price_code == price_code)
                        # for_price_compare = sess.execute(req).scalar()
                        # if not for_price_compare:
                        #     pass
                        # elif str(for_price_compare).upper() == 'ДА':
                        #     self.log.add(LOG_ID, f"{price_code} ---",)
                        #     continue

                        save = sess.execute(select(FileSettings.save).where(FileSettings.price_code == price_code)).scalar()
                        if not save or str(save).upper() != 'ДА':
                            sess.query(PriceReport).where(PriceReport.price_code == price_code).delete()
                            sess.add(PriceReport(file_name=base_file_name, price_code=price_code,
                                                 info_message="Не указано сохранение",
                                                 updated_at=new_update_time))
                            sess.execute(req)
                            self.log.add(LOG_ID, f"{price_code} Не указано сохранение",
                                         f"<span style='color:{colors.orange_log_color};"
                                         f"font-weight:bold;'>{price_code}</span> Не указано сохранение")
                            continue

                        if not last_update_tile:
                            new_files.append(file)
                            continue
                        if str(last_update_tile) < new_update_time:
                            new_files.append(file)

                    # Удаление неактуальных прайсов (сохранение != ДА)
                    # loaded_prices = set(sess.execute(select(distinct(TotalPrice_1._07supplier_code))).scalars().all())
                    # actual_prices = set(sess.execute(select(FileSettings.price_code).where(func.upper(FileSettings.save) == 'ДА')).scalars().all())
                    # useless_prices = (loaded_prices-actual_prices)
                    # if useless_prices:
                    #     self.log.add(LOG_ID, f"Удаление неактуальных прайсов")
                    #     cur_time = datetime.datetime.now()
                    #     sess.query(TotalPrice_1).where(TotalPrice_1._07supplier_code.in_(useless_prices)).delete()
                    #     self.log.add(LOG_ID, f"Удаление неактуальных прайсов завершено [{str(datetime.datetime.now() - cur_time)[:7]}]")
                    sess.commit()

                # print(f"{new_files=}")
                # return

                # new_files = ['A988 KRD_310.csv', 'A652 MSK_1152.csv', ]#'A734 RND_187.csv', 'A660 MSK_90.csv', 'A954 MSK_787.csv', 'A955 MSK_696.csv', 'A937 MSK_691.csv']
                # new_files = ['A734 RND_187.csv', 'A660 MSK_90.csv', 'A954 MSK_787.csv', 'A955 MSK_696.csv', 'A937 MSK_691.csv']
                # new_files = ['A949 MSK_502.csv', 'A988 KRD_310.csv', 'A652 MSK_1152.csv', '1LAM Прайс-лист.xls', 'MI24 mikado_price_smf.csv']
                # new_files = ['2PAR Прайс-лист удобный XLSX.xlsx']
                # new_files = ['АКД1 price_KRD1.xlsx', '1МТЗ Прайс.xlsx', 'VTTE Электроинструмент.xlsx', '1MTK Остатки оригинал.xlsx',
                #              '1MKO остатки_ОС.xls', 'MKOZ остатки_ИМ.xls', ]
                # new_files = ['1LAM Прайс-лист.xls']
                # new_files = ['1MKO остатки_ОС.xls', 'MKOZ остатки_ИМ.xls']
                # new_files = ['1MTK Остатки оригинал.xlsx', '2MTK Остатки не оригинал.xlsx', '3MTK Остатки HIDROMEK.xlsx']
                # new_files = ['1ГУД Крд прайс PQ.xls']
                # new_files = ['1IMP IMPEKS_KRD.xlsx', '1LAM Прайс-лист.xls', '1STP KRD.xls', '1АТХ Прайс-лист.xlsx', '1МТЗ Прайс.xlsx',
                #              '2ETP Прайс ЕТП.csv', '1ГУД Крд прайс PQ.xls']
                files = []
                for f in new_files:
                    if self.check_file_condition_price_comp(f):
                        files.append(f)

                if files:
                    self.log.add(LOG_ID, f"Начало обработки [{self.file_size_type+1}]") # (потоков: {self.threads_count})
                    cur_time = datetime.datetime.now()
                    self.SetTotalTome.emit(True)

                    self.total_file_count = len(files)
                    self.cur_file_count = 0
                    for file in files:
                        self.multi_calculate([file, False])
                        # print(self.file_size_type, ']', file)

                    self.log.add(LOG_ID, f"Обработка закончена [{str(datetime.datetime.now() - cur_time)[:7]}] [{self.file_size_type+1}]")

                    self.SetTotalTome.emit(False)
                    self.UpdateReportSignal.emit(1)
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
            finally:
                self.ResetPriceStatusTableSignal.emit(self.file_size_type)
                self.SetTotalTome.emit(False)

            # проверка на паузу
            finish_cycle_time = datetime.datetime.now()
            if wait_sec > (finish_cycle_time - start_cycle_time).seconds:
                for _ in range(wait_sec - (finish_cycle_time - start_cycle_time).seconds):
                    if self.isPause:
                        break
                    time.sleep(1)
        else:
            self.log.add(LOG_ID, f"Пауза [{self.file_size_type+1}]", f"<span style='color:{colors.orange_log_color};'>Пауза [{self.file_size_type+1}]</span>  ")
            self.SetLabelColorSignal.emit('red')

    def check_file_condition_size(self, file_name):
        MB = os.path.getsize(f"{settings_data['mail_files_dir']}/{file_name}") / 1024 / 1024
        if self.file_size_type == 1:
            if MB > self.mb_limit:
                return True
            return False
        # type = 0
        if MB <= self.mb_limit:
            return True
        return False

    def check_file_condition_price_comp(self, file_name):
        price_code = file_name[:4]
        with session() as sess:
            for_price_compare = sess.execute(select(func.upper(SupplierPriceSettings.for_price_compare)).where(and_(
                SupplierPriceSettings.price_code == price_code, func.upper(SupplierPriceSettings.for_price_compare) == 'ДА',
                func.upper(SupplierPriceSettings.calculate) != 'ДА'))).scalar() == 'ДА'
            if self.file_size_type == 2 and for_price_compare:  # без calculate
                return True
            if self.file_size_type in (0, 1) and not for_price_compare:
                return self.check_file_condition_size(file_name)

            # if self.file_size_type == 1 and for_price_compare:
            #     return True
            # if self.file_size_type == 0 and not for_price_compare:
            #     return True

            return False


    def multi_calculate(self, args):
        file_path, custom_price_code = args
        file_name = os.path.basename(file_path)
        self.color = [random.randrange(0, 360), random.randrange(55, 100), 90]
        children_prices = None
        try:
            if not custom_price_code:
                price_code = file_name[:4]
            else:
                price_code = custom_price_code
            self.UpdatePriceStatusTableSignal.emit(self.file_size_type, price_code, "Загрузка сырых дынных...", True)

            path_to_price = fr"{settings_data['mail_files_dir']}/{file_path}"
            frmt = file_name.split('.')[-1]
            new_update_time = datetime.datetime.fromtimestamp(os.path.getmtime(path_to_price)).strftime("%Y-%m-%d %H:%M:%S")

            start_calc_price_time = datetime.datetime.now()
            cur_time = datetime.datetime.now()


            inspct = inspect(engine)
            if inspct.has_table(self.TmpPrice_1.__tablename__):
                self.TmpPrice_1.__table__.drop(engine)
            if inspct.has_table(self.TmpSum.__tablename__):
                self.TmpSum.__table__.drop(engine)

            # BASE[self.file_size_type].metadata.create_all(engine)
            # self.TmpPrice_1.create(engine)
            # self.TmpSum.create(engine)
            # self.TmpPrice_1.metadata.create_all(engine)
            # self.TmpSum.metadata.create_all(engine)
            # with engine.begin() as conn:
            BASE[self.file_size_type].metadata.create_all(engine)

            with session() as sess:  # bind=conn
                # sess.query(Price_1).where(Price_1._07supplier_code == price_code).delete()
                # sess.execute(text(f"REINDEX TABLE {Price_1.__tablename__}"))
                # sess.execute(text(f"REINDEX TABLE {SumTable.__tablename__}"))
                # sess.execute(text(f"ALTER SEQUENCE {Price_1.__tablename__}_id_seq restart 1"))
                # sess.execute(text(f"ALTER SEQUENCE {SumTable.__tablename__}_id_seq restart 1"))
                # sess.query(Price_1).delete() # FOR 1 THREAD
                # sess.query(SumTable).delete() # FOR 1 THREAD
                sess.execute(text(f"ALTER TABLE {self.TmpPrice_1.__tablename__} SET (autovacuum_enabled = false);"))
                sess.execute(text(f"ALTER TABLE {self.TmpSum.__tablename__} SET (autovacuum_enabled = false);"))
                sess.commit()

                req = select(PriceReport).where(PriceReport.price_code == price_code)
                is_report_exists = sess.execute(req).scalar()
                if not is_report_exists:
                    sess.add(PriceReport(file_name=file_name, price_code=price_code))

                if not self.check_price_time(price_code, file_path, sess) and price_code != 'NAME':  # прайс для ру словаря
                    self.cur_file_count += 1
                    sess.execute(update(PriceReport).where(PriceReport.price_code == price_code).values(
                        info_message="Не подходит по сроку обновления", updated_at=new_update_time))
                    sess.commit()
                    self.add_log(self.file_size_type, price_code,f"Не подходит по сроку обновления ({self.cur_file_count}/{self.total_file_count})", cur_time)
                    return

                req = select(FileSettings).where(FileSettings.price_code == price_code)
                price_table_settings = sess.execute(req).scalars().all()
                if not price_table_settings:
                    self.cur_file_count += 1
                    sess.execute(update(PriceReport).where(PriceReport.price_code == price_code).values(
                        info_message=f"Нет настроек", updated_at=new_update_time))
                    sess.commit()
                    self.add_log(self.file_size_type, price_code, f"Нет настроек ({self.cur_file_count}/{self.total_file_count})", cur_time)
                    return

                # сопоставление столлцов
                try:
                    id_settig, rc_dict, new_frmt, reason = self.get_setting_id(sess, price_table_settings, frmt, path_to_price, price_code)
                    if not id_settig:
                        self.cur_file_count += 1
                        if reason:
                            reason = f"({reason[:200]})"
                        sess.execute(update(PriceReport).where(PriceReport.price_code == price_code).values(
                            info_message=f"Нет подходящих настроек столбцов {reason}", updated_at=new_update_time))
                        sess.commit()
                        self.add_log(self.file_size_type, price_code,
                                     f"Нет подходящих настроек столбцов {reason} ({self.cur_file_count}/{self.total_file_count})", cur_time)
                        return
                except ValueError as val_ex:
                    self.cur_file_count += 1
                    sess.execute(update(PriceReport).where(PriceReport.price_code == price_code).values(
                        info_message="Ошибка формата", updated_at=new_update_time))
                    sess.commit()

                    self.add_log(self.file_size_type, price_code, f"Ошибка формата", cur_time)
                    raise val_ex
                    # return

                # Удаление старой версии
                # sess.query(Price_1).where(Price_1._07supplier_code == price_code).delete()
                for_price_compare = sess.execute(select(func.upper(SupplierPriceSettings.for_price_compare)).where(SupplierPriceSettings.price_code==price_code)).scalar() == 'ДА'
                for_calculate = sess.execute(select(func.upper(SupplierPriceSettings.calculate)).where(SupplierPriceSettings.price_code == price_code)).scalar() == 'ДА'
                lite_update = for_price_compare and not for_calculate

                # загрузка сырых данных
                sett = sess.get(FileSettings, {'id': id_settig})

                if new_frmt == 'tmp_csv':  # для html ЭНЯ0
                    path_to_price = f"tmp_{self.file_size_type}.csv"
                    frmt = 'csv'

                if new_frmt == 'xml':
                    loaded = self.load_data_from_xml_to_db(rc_dict, path_to_price, price_code, sess)
                else:
                    loaded = self.load_data_to_db(sett, rc_dict, frmt, path_to_price, price_code, sess)
                if not loaded:
                    self.cur_file_count += 1
                    sess.execute(update(PriceReport).where(PriceReport.price_code == price_code).values(
                        info_message="Настройки столбцов не подошли", updated_at=new_update_time))
                    sess.commit()
                    # add_log_cf(LOG_ID, f"Настройки столбцов не подошли ({self.cur_file_count}/{self.total_file_count})", sender, price_code, color)
                    self.add_log(self.file_size_type, price_code,
                                 f"Настройки столбцов не подошли ({self.cur_file_count}/{self.total_file_count})", cur_time)
                    return

                # sess.commit() #sess.flush()
                # add_log_cf(LOG_ID, "Загрузка сырых дынных завершена", sender, price_code, color, cur_time)
                self.add_log(self.file_size_type, price_code,"Загрузка сырых дынных завершена", cur_time)

                cur_time = datetime.datetime.now()
                # sender.send(["add", mp.current_process().name, price_code, 1, f"Обработка 1, 2, 3, 4, 14 ..."])
                if not lite_update:
                    self.UpdatePriceStatusTableSignal.emit(self.file_size_type, price_code, "Обработка 1, 2, 3, 5, 6 ...", False)
                else:
                    self.UpdatePriceStatusTableSignal.emit(self.file_size_type, price_code, "Обработка 1, 2, 5 ...", False)

                # замена пустых бренд п на значение по умолчанию
                sess.execute(update(self.TmpPrice_1).where(func.trim(self.TmpPrice_1.brand_s) == '').values(brand_s=None))
                if sett.replace_brand_s:
                    sess.execute(update(self.TmpPrice_1).where(self.TmpPrice_1.brand_s==None).values(_02brand=sett.replace_brand_s))
                # print(f"замена пустых бренд {datetime.datetime.now() - n_dt}")

                # self.suppliers_goods_compare

                # замена ; на ,
                text_cols = [self.TmpPrice_1.key1_s, self.TmpPrice_1.article_s, self.TmpPrice_1.brand_s, self.TmpPrice_1.name_s,
                             self.TmpPrice_1.currency_s, self.TmpPrice_1.notice_s]
                for c in text_cols:
                    sess.execute(update(self.TmpPrice_1).where(c != None).values({c.__dict__['name']: c.regexp_replace(';', ',', 'g')}))

                # Исправление Номенклатуры (проверить дальнейшее .where(self.TmpPrice_1._03name == None) и тд)
                self.cols_fix(price_code, sess, ("01Артикул", "03Наименование", "Примечание поставщика"))

                # 01Артикул
                sess.execute(update(self.TmpPrice_1).where(self.TmpPrice_1._01article == None).values(_01article=func.upper(self.TmpPrice_1.article_s)))
                sess.execute(update(self.TmpPrice_1).values(_01article=func.upper(self.TmpPrice_1._01article.regexp_replace(' +', ' ', 'g')
                                                     .regexp_replace('^ | $', '', 'g'))))
                sess.execute(update(self.TmpPrice_1).values(_01article_comp=func.upper(self.TmpPrice_1._01article.regexp_replace(r'\W|_', '', 'g'))))

                # 02Производитель
                sess.execute(update(self.TmpPrice_1).values(brand_s_low=func.lower(self.TmpPrice_1.brand_s.regexp_replace(r'\W|_', '', 'g'))))
                sess.execute(update(self.TmpPrice_1).where(self.TmpPrice_1.brand_s_low == Brands.brand_low).values(_02brand=Brands.correct_brand))
                # and (self.TmpPrice_1._02brand == None

                # Изменение цены по условиям (Цена поставщика)
                # apply_discount(sess, price_code, 'Цена поставщика')

                # 03Наименование
                sess.execute(update(self.TmpPrice_1).where(self.TmpPrice_1._03name == None).values(_03name=self.TmpPrice_1.name_s))
                if not lite_update:
                    sess.execute(update(self.TmpPrice_1).values(_03name=self.TmpPrice_1._03name.regexp_replace('[\n\r]', ' ', 'g').
                                                                regexp_replace(' +', ' ', 'g').
                                                                regexp_replace('^ | $', '', 'g')))

                # 05Цена
                sess.execute(update(self.TmpPrice_1).values(_05price=self.TmpPrice_1.price_s, clear_price=self.TmpPrice_1.price_s))
                # .where(self.TmpPrice_1._05price == None)

                # для валют
                sess.execute(update(self.TmpPrice_1).where(
                    and_(self.TmpPrice_1.currency_s != None, ExchangeRate.code == func.upper(self.TmpPrice_1.currency_s)))
                             .values(_05price=self.TmpPrice_1._05price * ExchangeRate.rate)) #, clear_price=self.TmpPrice_1._05price * ExchangeRate.rate))

                if not lite_update:
                    # 06Кратность
                    sess.execute(update(self.TmpPrice_1).values(_06mult=self.TmpPrice_1.mult_s))  # .where(self.TmpPrice_1._06mult == None)
                    sess.execute(update(self.TmpPrice_1).where(or_(self.TmpPrice_1._06mult == None, self.TmpPrice_1._06mult < 1)).values(_06mult=1))

                    self.add_log(self.file_size_type, price_code, "Обработка 1, 2, 3, 5, 6 завершена", cur_time)
                else:
                    self.add_log(self.file_size_type, price_code, "Обработка 1, 2, 5 завершена", cur_time)

                cur_time = datetime.datetime.now()
                if not lite_update:
                    self.UpdatePriceStatusTableSignal.emit(self.file_size_type, price_code, "Обработка 4, 14, 15, 17, 20 ...", False)
                else:
                    self.UpdatePriceStatusTableSignal.emit(self.file_size_type, price_code, "Обработка 4, 14, 15, 20 ...", False)

                # исправление товаров поставщиков (01Артикул, 02Производитель, 03Наименование, 04Количество, 05Цена, 06Кратность)
                self.suppliers_goods_compare(price_code, sett, sess)

                # 14Производитель заполнен
                sess.execute(update(self.TmpPrice_1).values(_14brand_filled_in=func.upper(func.coalesce(self.TmpPrice_1._02brand, self.TmpPrice_1.brand_s))))

                if not lite_update:
                    # 04Количество
                    sess.execute(update(self.TmpPrice_1).values(_04count=case((self.TmpPrice_1._04count != None, self.TmpPrice_1.count_s - self.TmpPrice_1._04count),
                                                                              else_=self.TmpPrice_1.count_s)))
                    # Названия после 14 кода
                    self.check_ru_name(sess, price_code)
                else:
                    sess.execute(update(self.TmpPrice_1).values(_04count=self.TmpPrice_1.count_s))
                # sess.execute(update(self.TmpPrice_1).where(self.TmpPrice_1._04count != None).values(_04count=self.TmpPrice_1.count_s - self.TmpPrice_1._04count))
                # sess.execute(update(self.TmpPrice_1).where(self.TmpPrice_1._04count == None).values(_04count=self.TmpPrice_1.count_s))

                # 12Сумма
                # numeric_max = 9999999999 # numeric 12,2
                # sess.execute(update(self.TmpPrice_1).where(self.TmpPrice_1.count_s * self.TmpPrice_1.price_s < numeric_max).
                #              values(_12sum=self.TmpPrice_1.count_s * self.TmpPrice_1.price_s))
                # sess.execute(update(self.TmpPrice_1).where(self.TmpPrice_1.count_s * self.TmpPrice_1.price_s >= numeric_max).values(_12sum=numeric_max))

                # Настройка строк: Вариант изменения цены
                if sett.change_price_type in ("- X %", "+ X %", "- Х %", "+ Х %"):
                    percent = None
                    try:
                        percent = float(f"{sett.change_price_type[0]}{sett.change_price_val}")
                    except:
                        pass
                    if percent:
                        sess.execute(update(self.TmpPrice_1).values(_05price=self.TmpPrice_1._05price * (1+percent)))

                # 15КодТутОптТорг
                sess.execute(update(self.TmpPrice_1).values(_15code_optt=(self.TmpPrice_1._01article+self.TmpPrice_1._14brand_filled_in).
                                                            regexp_replace(r"\W|_", "", 'g'))) # func.upper
                # Изменение цены по условиям (05Цена)
                self.apply_discount(sess, price_code)

                self.cols_fix(price_code, sess, ("15КодТутОптТорг", "06Кратность"))

                self.del_dupl = self.del_duples(sess)

                if self.del_dupl:
                    self.add_log(self.file_size_type, price_code, f"Удалено дублей: {self.del_dupl}", )

                if for_price_compare:  # Скидка  проценки
                    sess.execute(update(self.TmpPrice_1).where(SupplierPriceSettings.price_code==price_code).values(
                        _05price=self.TmpPrice_1.price_s * (1 + SupplierPriceSettings.for_price_compare_discount)))

                # 20ИсключитьИзПрайса
                self.words_except(sess, price_code)

                if not lite_update:
                    # 17КодУникальности
                    sess.execute(update(self.TmpPrice_1).values(_17code_unique=func.upper(self.TmpPrice_1._07supplier_code + self.TmpPrice_1._15code_optt + "ДАSS")))

                # 18КороткоеНаименование
                # sess.execute(update(self.TmpPrice_1).values(_18short_name=func.regexp_substr(self.TmpPrice_1._03name, r'(\S+.){1,2}(\S+){0,1}')))

                # sess.commit()  #sess.flush()
                if not lite_update:
                    self.add_log(self.file_size_type, price_code, "Обработка 4, 14, 15, 17, 20 завершена", cur_time)
                else:
                    self.add_log(self.file_size_type, price_code, "Обработка 4, 14, 15, 20 завершена", cur_time)

                if not lite_update:
                    cur_time = datetime.datetime.now()
                    self.UpdatePriceStatusTableSignal.emit(self.file_size_type, price_code, "Обработка 13 ...", False)

                    # 13Градация
                    total_sum = sess.execute(select(func.sum(self.TmpPrice_1._05price))).scalar() or 1

                    subq = select(self.TmpPrice_1.id, self.TmpPrice_1._07supplier_code,
                                  func.floor((total_sum - func.sum(self.TmpPrice_1._05price).over(order_by=(self.TmpPrice_1._05price,
                                                                                                            self.TmpPrice_1.id))) / (total_sum / 100))).where(
                        and_(self.TmpPrice_1._20exclude == None, self.TmpPrice_1._05price > 0))

                    sess.execute(insert(self.TmpSum).from_select(['id', 'price_code', 'prev_sum'], subq))
                    # sess.commit()  #sess.flush()

                    sess.execute(update(self.TmpPrice_1).where(self.TmpPrice_1.id == self.TmpSum.id).values(_13grad=self.TmpSum.prev_sum))
                    # sess.query(self.TmpSum).where(self.TmpSum.price_code == price_code).delete()

                    self.add_log(self.file_size_type, price_code, "Обработка 13 завершена", cur_time)

                cur_time = datetime.datetime.now()
                csv_cols_dict = {"Ключ1 поставщика": self.TmpPrice_1.key1_s, "Артикул поставщика": self.TmpPrice_1.article_s,
                                 "Производитель поставщика": self.TmpPrice_1.brand_s, "Наименование поставщика": self.TmpPrice_1.name_s,
                                 "Количество поставщика": self.TmpPrice_1.count_s, "Цена поставщика": self.TmpPrice_1.price_s,
                                 "ВалютаП": self.TmpPrice_1.currency_s, "Кратность поставщика": self.TmpPrice_1.mult_s,
                                 "Примечание поставщика": self.TmpPrice_1.notice_s, "01Артикул": self.TmpPrice_1._01article,
                                 "02Производитель": self.TmpPrice_1._02brand,
                                 "14Производитель заполнен": self.TmpPrice_1._14brand_filled_in,
                                 "03Наименование": self.TmpPrice_1._03name, "04Количество": self.TmpPrice_1._04count,
                                 "05Цена": self.TmpPrice_1._05price, "Чистая цена": self.TmpPrice_1.clear_price, "06Кратность": self.TmpPrice_1._06mult,
                                 "15КодТутОптТорг": self.TmpPrice_1._15code_optt, "07Код поставщика": self.TmpPrice_1._07supplier_code,
                                 "20ИсключитьИзПрайса": self.TmpPrice_1._20exclude, "13Градация": self.TmpPrice_1._13grad,
                                 "17КодУникальности": self.TmpPrice_1._17code_unique,
                                 "ТНВЭД": self.TmpPrice_1.tnved, "ОКПД2": self.TmpPrice_1.okpd2,
                                 "Ссылка на запись в реестре сертификатов": self.TmpPrice_1.ref,
                                 }
                # sess.commit()
                self.cur_file_count += 1
                # to csv
                if not self.create_csv(sess, price_code, csv_cols_dict, start_calc_price_time, new_update_time):
                    return

                # Обновление каталога PriceCompareCatalog
                if for_price_compare:
                    self.cur_time_pc = datetime.datetime.now()
                    self.update_price_compare_catalog(sess, price_code)


                # перенос данных в total
                sess.query(TotalPrice_1).where(TotalPrice_1._07supplier_code == price_code).delete()
                # self.TmpPrice_1._12sum,
                cols_for_total = [self.TmpPrice_1.key1_s, self.TmpPrice_1.article_s, self.TmpPrice_1.brand_s,
                                  self.TmpPrice_1.name_s, self.TmpPrice_1.count_s, self.TmpPrice_1.price_s,
                                  self.TmpPrice_1.currency_s, self.TmpPrice_1.mult_s, self.TmpPrice_1.notice_s,
                                  self.TmpPrice_1._01article, self.TmpPrice_1._01article_comp, self.TmpPrice_1._02brand,
                                  self.TmpPrice_1._14brand_filled_in, self.TmpPrice_1._03name, self.TmpPrice_1._04count,
                                  self.TmpPrice_1._05price, self.TmpPrice_1.clear_price, self.TmpPrice_1._06mult,
                                  self.TmpPrice_1._15code_optt, self.TmpPrice_1._07supplier_code, self.TmpPrice_1._20exclude,
                                  self.TmpPrice_1._13grad, self.TmpPrice_1._17code_unique,
                                  self.TmpPrice_1.tnved, self.TmpPrice_1.okpd2, self.TmpPrice_1.ref]
                cols_for_total = {i: i.__dict__['name'] for i in cols_for_total}
                total = select(*cols_for_total.keys())
                sess.execute(insert(TotalPrice_1).from_select(cols_for_total.values(), total))

                if for_price_compare:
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
                    if old_rows:
                        self.add_log(self.file_size_type, price_code, f"Удалено из price_compare_catalog: {old_rows}")

                    self.add_log(self.file_size_type, price_code,
                         f"Добавлено в справочник для проценок: {self.added_rows} ({self.added_rows_1} + {self.added_rows_2})", self.cur_time_pc)

                # if for_price_compare:
                #     # Мин цена из актуальных строк. Пересчёт новых и старых (price=none) строк
                #     # min_price_q = select(TotalPrice_1._15code_optt, func.min(TotalPrice_1._05price).label('min_price')).where(
                #     #                      and_(PriceCompareCatalog._15code_optt==self.TmpPrice_1._15code_optt,
                #     #                           PriceCompareCatalog._15code_optt==TotalPrice_1._15code_optt)).group_by(TotalPrice_1._15code_optt)
                #     prices_for_price_compare = select(SupplierPriceSettings.price_code).where(
                #                                 func.upper(SupplierPriceSettings.for_price_compare) == 'ДА')
                #
                #     min_price_q = select(TotalPrice_1._15code_optt, TotalPrice_1._05price.label('min_price'),
                #                          TotalPrice_1._07supplier_code, TotalPrice_1.price_s).where(
                #             and_(PriceCompareCatalog._15code_optt==self.TmpPrice_1._15code_optt,
                #                  PriceCompareCatalog._15code_optt==TotalPrice_1._15code_optt,
                #                  TotalPrice_1._07supplier_code.in_(prices_for_price_compare))
                #                     ).distinct(TotalPrice_1._15code_optt
                #                     ).order_by(TotalPrice_1._15code_optt, TotalPrice_1._05price.asc())
                #
                #     sess.execute(update(PriceCompareCatalog).where(PriceCompareCatalog._15code_optt==min_price_q.c._15code_optt
                #                                    ).values(old_price=min_price_q.c.min_price,
                #                                             price_s=min_price_q.c.price_s,
                #                                            price_code=min_price_q.c._07supplier_code,
                #                                            updated_at=datetime.datetime.now()))
                #     print('1')
                #     min_price_q = select(TotalPrice_1._15code_optt, TotalPrice_1._05price.label('min_price'),
                #                          TotalPrice_1._07supplier_code, TotalPrice_1.price_s).where(
                #         and_(PriceCompareCatalog.price==None,
                #              PriceCompareCatalog._15code_optt == TotalPrice_1._15code_optt,
                #              TotalPrice_1._07supplier_code.in_(prices_for_price_compare))
                #     ).distinct(TotalPrice_1._15code_optt
                #                     ).order_by(TotalPrice_1._15code_optt, TotalPrice_1._05price.asc())
                #
                #     recalc = sess.execute(update(PriceCompareCatalog).where(PriceCompareCatalog._15code_optt==min_price_q.c._15code_optt
                #                                    ).values(old_price=min_price_q.c.min_price,
                #                                             price_s=min_price_q.c.price_s,
                #                                            price_code=min_price_q.c._07supplier_code,
                #                                            updated_at=datetime.datetime.now())).rowcount
                #     print('2')
                #     if recalc:
                #         self.add_log(self.file_size_type, price_code, f"Обновлена цена из TP1: {recalc}")
                #
                #     self.apply_discounts_pcc(sess)
                #
                #     old_rows = sess.query(PriceCompareCatalog).where(PriceCompareCatalog.price == None).delete()
                #     if old_rows:
                #         self.add_log(self.file_size_type, price_code, f"Удалено из price_compare_catalog: {old_rows}")

                # дочерние прайсы
                children_prices = sess.execute(select(distinct(FileSettings.price_code))
                                               .where(and_(FileSettings.parent_code == price_code, FileSettings.parent_code != FileSettings.price_code,
                                                           func.upper(FileSettings.save) == 'ДА'))).scalars().all()
                # УДАЛИТЬ ИЗ БД
                # sess.query(Price_1).delete()

                sess.commit()

                self.add_log(self.file_size_type, price_code, "создание csv, загрузка в БД, Проценка", cur_time)
                total_price_calc_time = str(datetime.datetime.now() - start_calc_price_time)[:7]
                self.log.add(LOG_ID,
                             f"+ {price_code} готов! ({self.cur_file_count}/{self.total_file_count}) [{total_price_calc_time}]",
                             f"<span style='color:{colors.green_log_color};font-weight:bold;'>✔</span> "
                             f"<span style='background-color:hsl({self.color[0]}, {self.color[1]}%, {self.color[2]}%);'>"
                             f"{price_code}</span> готов! ({self.cur_file_count}/{self.total_file_count}) [{total_price_calc_time}]")

            self.TmpPrice_1.__table__.drop(engine)
            self.TmpSum.__table__.drop(engine)

        except Exception as ex:
            ex_text = traceback.format_exc()
            self.log.error(LOG_ID, "ERROR", ex_text)
        finally:
            self.SetProgressBarValue.emit(self.cur_file_count, self.total_file_count)  # +1

        if children_prices:
            for children_price in children_prices:
                # print(children_price)
                self.total_file_count += 1
                self.multi_calculate([file_path, children_price])

    def check_price_time(self, price_code, file_path, sess):
        '''Расчёт рабочих дней с последнего изменения прайса'''

        d1 = datetime.datetime.fromtimestamp(os.path.getmtime(fr"{settings_data['mail_files_dir']}/{file_path}"))
        d2 = datetime.datetime.today()
        days = (d2 - d1)
        days = days.days + days.seconds / 86400

        if days > 50:  # если прошло больше 50 дней, кол-во рабочих дней считается 'грубо'
            days -= (((d2 - d1) // 7) * 2).days
        else:
            tmp_d = d1
            for i in range(int(days)):  # расчёт рабочих дней
                tmp_d += datetime.timedelta(days=1)
                if tmp_d.weekday() in (5, 6):
                    days -= 1

            holidays_list = holidays.RU(years=d2.year).items()
            date_list = set()
            for i in holidays_list:  # выборка праздников, которые НЕ выпадают на субботу/воскресенье
                if i[0].weekday() not in (5, 6):
                    date_list.add(i[0])

            now = datetime.date.today()

            tmp_d = d1.date()
            for i in date_list:  # отнять праздники
                if tmp_d <= i and now >= i:
                    days -= 1

        # cur.execute(f"select Срок_обновление_не_более from Настройки_прайса_поставщика where Код_прайса = '{file_name_}'")
        req = select(SupplierPriceSettings.update_time).where(SupplierPriceSettings.price_code == price_code)
        days2 = sess.execute(req).scalar()
        if not days2:  # нет срока обновления
            # logger.info(f"Для прайса {file_name_} нет срока обновления")
            return 0
        if days > days2:
            # logger.info(f"{file_name_} не подходит по сроку обновления")
            return 0
        return 1

    def get_setting_id(self, sess, price_table_settings, frmt, path_to_price, price_code):
        id_settig = None
        rc_dict = dict()
        new_frmt = None
        reason = ''
        for sett in price_table_settings:
            # print(sett.id)
            rc_dict = {"key1_s": [sett.r_key_s, sett.c_key_s, sett.name_key_s],
                       "article_s": [sett.r_article_s, sett.c_article_s, sett.name_article_s],
                       "brand_s": [sett.r_brand_s, sett.c_brand_s, sett.name_brand_s],
                       "name_s": [sett.r_name_s, sett.c_name_s, sett.name_name_s],
                       "count_s": [sett.r_count_s, sett.c_count_s, sett.name_count_s],
                       "price_s": [sett.r_price_s, sett.c_price_s, sett.name_price_s],
                       "mult_s": [sett.r_mult_s, sett.c_mult_s, sett.name_mult_s],
                       "notice_s": [sett.r_notice_s, sett.c_notice_s, sett.name_notice_s],
                       "currency_s": [sett.r_currency_s, sett.c_currency_s, sett.name_currency_s],
                       "tnved": [sett.r_tnved, sett.c_tnved, sett.name_tnved],
                       "okpd2": [sett.r_okpd2, sett.c_okpd2, sett.name_okpd2],
                       "ref": [sett.r_ref, sett.c_ref, sett.name_ref],
                       }

            cols = []
            rows = []
            del_from_dict = []
            for k in rc_dict:
                if rc_dict[k][0] != None:
                    rows.append(rc_dict[k][0])
                    cols.append(rc_dict[k][1])
                else:
                    del_from_dict.append(k)
                # if rc_dict[k][1]:
            for d in del_from_dict:
                del rc_dict[d]
            # print(f"{rc_dict=}")

            if not rows:
                # print('cnt', rows)
                continue

            max_col = int(max(cols))
            max_row = int(max(rows)) or 1
            # print(f"{max_row=} {max_col=}")

            table = pd.DataFrame
            if frmt in ('xls', 'xlsx'):
                pandas_monkeypatch()
                try:
                    table = pd.read_excel(path_to_price, header=None, engine='openpyxl', nrows=max_row)
                except Exception as read_ex:
                    pass
                if table.empty:
                    try:
                        table = pd.read_excel(path_to_price, header=None, nrows=max_row)
                    except Exception as read_ex_2:
                        pass
                if table.empty:
                    try:
                        table = pd.read_excel(path_to_price, header=None, engine='calamine', nrows=max_row)
                    except Exception as read_ex_3:
                        pass
                # print(f"{table=}")
            elif frmt == 'csv':
                mails = sess.execute(select(FileSettings.email).where(FileSettings.price_code == price_code)).scalars().all()
                if 'mailer@portal.abstd.ru' in mails:
                # if re.match(r'A[\d]{3}', price_code) or price_code[1:] == 'PRD':  # для ABS
                    table = pd.read_csv(path_to_price, header=None, sep=';', nrows=max_row, encoding_errors='ignore')
                else:
                    table = pd.read_csv(path_to_price, header=None, sep=';', encoding='windows-1251', nrows=max_row,
                                        encoding_errors='ignore')
            elif frmt == 'html':
                try:
                    mails = sess.execute(select(FileSettings.email).where(FileSettings.price_code==price_code)).scalars().all()
                    if 'weichaibux@yandex.ru' in mails:
                        df = pd.read_html(path_to_price)
                        write_mode = 'w'
                        for d in df:
                            d.to_csv(f'tmp_{self.file_size_type}.csv', mode=write_mode, sep=';', decimal=',',
                                     encoding="windows-1251", index=False, errors='ignore', header=None)
                            write_mode = 'a'

                        table = pd.read_csv(f'tmp_{self.file_size_type}.csv', header=None, sep=';', encoding='windows-1251',
                                            nrows=max_row, encoding_errors='ignore')
                        new_frmt = 'tmp_csv'
                except:
                    pass

            # для XML
            if table.empty and frmt in ('xls', 'xml'):
                try:
                    tree = ET.parse(path_to_price)
                    root = tree.getroot()
                    header = []
                    for i in root.findall('{urn:schemas-microsoft-com:office:spreadsheet}Worksheet/{urn:schemas-microsoft-com:office:spreadsheet}Table/{urn:schemas-microsoft-com:office:spreadsheet}Row'):
                        header = [j.text for j in i.findall('{urn:schemas-microsoft-com:office:spreadsheet}Cell/{urn:schemas-microsoft-com:office:spreadsheet}Data')]
                        break

                    if len(header) < max_col:
                        continue

                    brk = False
                    for r, c, name in rc_dict.values():
                        if not name:
                            continue
                        if name not in str(header[c-1]):
                            brk = True
                            break

                    if not brk:
                        id_settig = sett.id
                        new_frmt = 'xml'
                        break
                    else:
                        continue
                except Exception as read_xml_ex:
                    pass

            if table.empty:
                # print(f"Неизвестный формат")
                reason = "Неизвестный формат"
                break

            if len(table.columns) < max_col:
                continue

            brk = False
            for r, c, name in rc_dict.values():
                if not name:
                    continue
                # print(r, c, name, name in table.loc[r-1, c -1])  # encode('iso-8859-1').decode('windows-1251')
                enc_name = None
                try:
                    enc_name = str(table.loc[r - 1, c - 1]).encode('iso-8859-1').decode('windows-1251')
                except:
                    pass

                if name not in str(table.loc[r - 1, c - 1]):
                    if enc_name:
                        if name not in enc_name:
                            reason = name
                            brk = True
                            break
                    else:
                        reason = name
                        brk = True
                        break

            if not brk:
                id_settig = sett.id

                break

        return id_settig, rc_dict, new_frmt, reason

    def load_data_to_db(self, sett, rc_dict, frmt, path_to_price, price_code, sess):
        try:
            loaded_rows = sett.pass_up  # пропускаются указанное кол-во строк
            r_limit = CHUNKSIZE
            method = None
            # print(f"{rc_dict}")
            cols = [int(i[1] - 1) for i in rc_dict.values()]
            # print(f"{cols=}")
            # cols_len_1 = len(cols)
            cols = set(cols)
            # cols_len_2 = len(cols)
            # if cols_len_1 != cols_len_2:
            #     return False

            # print(f"{rc_dict=}")
            dup_cols = dict()
            new_cols_name = dict() #{rc_dict[k][1] - 1: k for k in rc_dict}
            for k in rc_dict:
                if not new_cols_name.get(rc_dict[k][1]-1, None):
                    new_cols_name[rc_dict[k][1]-1] = k
                else:
                    dup_cols[k] = rc_dict[k][1]-1

            # print(f"{new_cols_name=}")
            # print(f"{dup_cols=}")
            while True:
                table = pd.DataFrame
                if frmt in ('xls', 'xlsx'):
                    pandas_monkeypatch()

                    try:
                        table = pd.read_excel(path_to_price, usecols=[*cols], header=None,
                                              nrows=r_limit, skiprows=loaded_rows, engine='openpyxl', na_filter=False)
                        method = 1
                    except Exception as ex1:
                        # print(ex1)
                        pass
                    try:
                        if table.empty and not method:
                            table = pd.read_excel(path_to_price, usecols=[*cols], header=None, nrows=r_limit, skiprows=loaded_rows,
                                                  na_filter=False)
                            method = 2
                    except Exception as ex2:
                        # print(ex2)
                        pass

                    if table.empty and not method:
                        table = pd.read_excel(path_to_price, usecols=[*cols], header=None, nrows=r_limit, skiprows=loaded_rows,
                                              na_filter=False, engine='calamine')
                elif frmt == 'csv':
                    try:
                        try:
                            table = pd.read_csv(path_to_price, header=None, sep=';', encoding='UTF8', usecols=[*cols],
                                                nrows=r_limit, skiprows=loaded_rows, na_filter=False)
                        except Exception as read_csv_utf_ex:
                            table = pd.read_csv(path_to_price, header=None, sep=';', encoding='windows-1251',
                                                usecols=[*cols], nrows=r_limit, skiprows=loaded_rows, encoding_errors='ignore', na_filter=False)
                    except pd.errors.EmptyDataError:
                        break

                if table.empty:
                    break
                table_size = len(table)

                loaded_rows += table_size

                # удаление последний строк в соотвествии с параметром "Пропуск снизу" (skipF)
                if table_size == r_limit:
                    if frmt in ('xls', 'xlsx'):
                        pandas_monkeypatch()
                        last = pd.DataFrame
                        if method == 1:
                            last = pd.read_excel(path_to_price, usecols=[*cols], header=None,
                                                 nrows=sett.pass_down, skiprows=loaded_rows, engine='openpyxl', na_filter=False)
                        elif method == 2:
                            if last.empty:
                                last = pd.read_excel(path_to_price, usecols=[*cols], header=None,
                                                     nrows=sett.pass_down, skiprows=loaded_rows, na_filter=False)
                        if last.empty:
                            last = pd.read_excel(path_to_price, usecols=[*cols], header=None, engine='calamine',
                                                 nrows=sett.pass_down, skiprows=loaded_rows, na_filter=False)

                        last = len(last)
                    elif frmt == 'csv':
                        last = 0
                        try:
                            last_t = pd.read_csv(path_to_price, header=None, sep=';', encoding='windows-1251', usecols=[*cols],
                                                 nrows=sett.pass_down, skiprows=loaded_rows, encoding_errors='ignore', na_filter=False)
                            last = len(last_t)
                        except pd.errors.EmptyDataError:
                            pass

                    if last < sett.pass_down:
                        n = sett.pass_down - last
                        table = table[:-n]
                elif sett.pass_down:
                    table = table[:-sett.pass_down]

                # print(f"{new_cols_name=}")
                table = table.rename(columns=new_cols_name)
                table['_07supplier_code'] = [price_code] * len(table)

                empty_cols_dict = {k: 1 for k in rc_dict}
                for i in dup_cols:
                    empty_cols_dict.pop(i)
                # print(f"{empty_cols_dict=}")
                # print(f"{table['article_s']=}")
                table = self.get_correct_df(table, empty_cols_dict, sess.connection(), price_code)
                for i in dup_cols:
                    table[i] = table[new_cols_name[dup_cols[i]]]
                # print(f"2 {table=}")

                table.to_sql(name=self.TmpPrice_1.__tablename__, con=sess.connection(), if_exists='append', index=False)
            return True
        except KeyError as ke:
            # print(ke)
            raise ke
            # return False

    def load_data_from_xml_to_db(self, rc_dict, path_to_price, price_code, sess):
        try:
            cols_count = len(rc_dict)
            use_cols = [rc_dict[k][1]-1 for k in rc_dict]
            tree = ET.parse(path_to_price)
            root = tree.getroot()
            arr = np.array([])
            for i in root.findall('{urn:schemas-microsoft-com:office:spreadsheet}Worksheet/{urn:schemas-microsoft-com:office:spreadsheet}Table/{urn:schemas-microsoft-com:office:spreadsheet}Row')[1:]:
                row = np.array([j.text for j in i.findall('{urn:schemas-microsoft-com:office:spreadsheet}Cell/{urn:schemas-microsoft-com:office:spreadsheet}Data')])
                row = row[use_cols]
                arr = np.append(arr, row)

            arr.shape = -1, cols_count
            df = pd.DataFrame(arr, columns=use_cols)
            new_cols_name = {rc_dict[k][1] - 1: k for k in rc_dict}
            df = df.rename(columns=new_cols_name)
            df['_07supplier_code'] = [price_code] * len(df)

            empty_cols_dict = {k: 1 for k in rc_dict}
            df = self.get_correct_df(df, empty_cols_dict, sess.connection(), price_code)

            df.to_sql(name=self.TmpPrice_1.__tablename__, con=sess.connection(), if_exists='append', index=False)
            # print(df)

            return True
        except KeyError:
            return False

    def get_correct_df(self, df, cols, con, price_code):
        '''for varchar(x), real, numeric, integer'''
        pk = []
        # берутся столбцы из таблицы: название столбца, максимальная длина его поля
        select()
        res = con.execute(text(
            f"SELECT column_name, character_maximum_length FROM information_schema.columns WHERE table_name = '{self.TmpPrice_1.__tablename__}' "
            f"and column_name != 'id'")).all()
        for i in res:
            if cols.get(i[0], None):
                # print(f'append {i[0]} {i[1]}')
                cols[i[0]] = i[1]
        res = con.execute(text(
            f"SELECT column_name FROM information_schema.columns WHERE table_name = '{self.TmpPrice_1.__tablename__}' and is_nullable = 'NO' "
            f"and column_name != 'id'")).all()
        pk = [i[0] for i in res]

        # df = pd.read_excel(path_to_file, usecols=[cols[c][0] for c in cols], na_filter=False, sheet_name=sheet_name)
        # df = df.rename(columns={cols[c][0]: c for c in cols})
        # print(df.columns)
        # print(f"{cols=}")
        for c in cols:
            char_limit = cols[c]
            if char_limit:  # str
                if price_code == 'TKTZ':
                    df[c] = df[c].apply(lambda x: str(x)[:char_limit].encode('latin1').decode('windows-1251') or None)
                else:
                    df[c] = df[c].apply(lambda x: str(x)[:char_limit] or None)
            elif c in ('count_s', 'mult_s'):  # float/int
                df[c] = df[c].apply(to_int)
            elif c == 'price_s':
                df[c] = df[c].apply(to_numeric)
                # df[c] = df[c].replace('', 0)
                # df = df[df[c].apply(is_float)]
                # df[c] = np.float64(df[c])
            if c in pk:  # для PK
                df = df[df[c].notna()]
        # print(df['count_s'])
        # df.to_csv('test.csv', sep=';', decimal=',', encoding="windows-1251", index=False)
        return df
        # df.to_sql(name=table_name, con=con, if_exists='append', index=False, index_label=False, chunksize=CHUNKSIZE)


    def check_ru_name(self, sess, price_code):
        now_dt = datetime.datetime.now()
        sess.execute(update(self.TmpPrice_1).values(ru_chars=self.TmpPrice_1._03name.regexp_replace('[^а-яА-ЯёЁ]', '', 'g')))
        # names_smtp = select(self.TmpPrice_1._01article_comp, func.lower(self.TmpPrice_1._14brand_filled_in), self.TmpPrice_1._03name).where(
        #     and_(self.TmpPrice_1._01article_comp != None, func.lowerself.TmpPrice_1._14brand_filled_in != None))
        # smtp1 = p_insert(RuDictionary).from_select([RuDictionary.article_comp, RuDictionary.brand_low, RuDictionary.name], names_smtp)
        # smtp = smtp1.on_conflict_do_update(
        #     index_elements=[RuDictionary.article_comp, RuDictionary.brand_low],
        #     set_={
        #         RuDictionary.name: smtp1.excluded.name,
        #         RuDictionary.ru_chars_len: func.length(smtp1.excluded.name.regexp_replace('[^а-яА-ЯёЁ]', '', 'g')),
        #         RuDictionary.updated_at: now_dt,
        #     },
        #     where=RuDictionary.ru_chars_len > func.length(smtp1.excluded.name.regexp_replace('[^а-яА-ЯёЁ]', '', 'g')),
        # )
        # sess.execute(smtp)
        # updated_names = sess.execute(update(self.TmpPrice_1).where(or_(
        #             and_(not_(func.regexp_like(self.TmpPrice_1._03name, '[а-яА-ЯёЁ]{3}')),
        #                 self.TmpPrice_1._14brand_filled_in==RuDictionary.brand_upper,
        #                 self.TmpPrice_1._01article_comp==RuDictionary.article_comp,
        #                 func.length(self.TmpPrice_1._03name.regexp_replace('[^а-яА-ЯёЁ]', '', 'g')).cast(Integer) < RuDictionary.ru_chars_len),
        #         func.lower(self.TmpPrice_1._03name.regexp_replace('[^а-яА-ЯёЁ]', '', 'g')).in_(select(CommonWordExclusions.name))
        #                                            )).values(_03name=RuDictionary.name)).rowcount

        updated_names = sess.execute(update(self.TmpPrice_1).where(and_(
                        and_(self.TmpPrice_1._14brand_filled_in==RuDictionary.brand_upper,
                                self.TmpPrice_1._01article_comp==RuDictionary.article_comp),
                        or_(
                            and_(not_(func.regexp_like(self.TmpPrice_1._03name, '[а-яА-ЯёЁ]{3}')),
                                 func.length(self.TmpPrice_1.ru_chars).cast(Integer) < RuDictionary.ru_chars_len),

                            func.lower(self.TmpPrice_1.ru_chars).in_(select(CommonWordExclusions.name)),
                            self.TmpPrice_1._03name == None)
                        )).values(_03name=RuDictionary.name)).rowcount

        if updated_names:
            self.add_log(self.file_size_type, price_code, f"Изменено {updated_names} названий в прайсе")


        cur_name_set_priority = sess.execute(select(SupplierPriceSettings.use_ru_dictionary).where(SupplierPriceSettings.price_code==price_code)).scalar()

        if str(cur_name_set_priority).lower() == 'да':
            priority_name_set_prices = select(SupplierPriceSettings.price_code).where(func.lower(SupplierPriceSettings.use_ru_dictionary) == 'да')
            updated_dict_names = sess.execute(update(RuDictionary).where(
                and_(self.TmpPrice_1._14brand_filled_in == RuDictionary.brand_upper,
                     self.TmpPrice_1._01article_comp == RuDictionary.article_comp,
                     RuDictionary.price_code.notin_(priority_name_set_prices),
                     func.lower(self.TmpPrice_1.ru_chars).notin_(select(CommonWordExclusions.name))
                     )).values(name=self.TmpPrice_1._03name,
                               ru_chars_len=func.length(self.TmpPrice_1.ru_chars).cast(Integer),
                               price_code=self.TmpPrice_1._07supplier_code,
                               updated_at=now_dt)).rowcount
            if updated_dict_names:
                self.add_log(self.file_size_type, price_code, f"Изменено {updated_dict_names} названий в справочнике")

        elif not cur_name_set_priority or str(cur_name_set_priority).replace(' ', '') == '':
            priority_name_set_prices = select(SupplierPriceSettings.price_code).where(func.lower(SupplierPriceSettings.use_ru_dictionary) == 'да')
            updated_dict_names = sess.execute(update(RuDictionary).where(
                and_(self.TmpPrice_1._14brand_filled_in == RuDictionary.brand_upper,
                     self.TmpPrice_1._01article_comp == RuDictionary.article_comp,
                     RuDictionary.price_code.notin_(priority_name_set_prices),
                     func.length(self.TmpPrice_1.ru_chars).cast(Integer) > RuDictionary.ru_chars_len,
                     func.lower(self.TmpPrice_1.ru_chars).notin_(select(CommonWordExclusions.name))
                     )).values(name=self.TmpPrice_1._03name,
                               ru_chars_len=func.length(self.TmpPrice_1.ru_chars).cast(Integer),
                               price_code=self.TmpPrice_1._07supplier_code,
                               updated_at=now_dt)).rowcount
            if updated_dict_names:
                self.add_log(self.file_size_type, price_code, f"Изменено {updated_dict_names} названий в справочнике")


        if str(cur_name_set_priority).lower() != 'нет':
            rn = func.row_number().over(partition_by=(self.TmpPrice_1._01article_comp, self.TmpPrice_1._14brand_filled_in),
                                        order_by=func.length(self.TmpPrice_1.ru_chars).cast(Integer).desc()).label('rn')
            subq = select(self.TmpPrice_1, rn).where(and_(func.regexp_like(self.TmpPrice_1._03name, '[а-яА-ЯёЁ]{3}'),
                                                          func.lower(self.TmpPrice_1.ru_chars).notin_(select(CommonWordExclusions.name)),
                                                          self.TmpPrice_1._01article_comp!=None, self.TmpPrice_1._01article_comp!='',
                                                          self.TmpPrice_1.brand_s != None, self.TmpPrice_1.brand_s != '',
                                                          self.TmpPrice_1._14brand_filled_in!=None, self.TmpPrice_1._14brand_filled_in!='')).subquery()
            cur_rows = select(subq.c._01article_comp, subq.c._14brand_filled_in, subq.c._03name, subq.c._07supplier_code, subq.c.ru_chars).where(subq.c.rn==1)

            # total_dict_rows = select(RuDictionary.article_comp, RuDictionary.brand_upper)
            # new_rows = except_(cur_rows, total_dict_rows)
            new_rows = select(cur_rows.c._01article_comp, cur_rows.c._14brand_filled_in, cur_rows.c._03name, cur_rows.c._07supplier_code,
                              func.length(cur_rows.c.ru_chars).cast(Integer), literal_column(f"now()")).where(~select(1).where(and_(
                cur_rows.c._01article_comp == RuDictionary.article_comp, cur_rows.c._14brand_filled_in == RuDictionary.brand_upper
            )).exists())

            cols_to_ru_dict = [RuDictionary.article_comp, RuDictionary.brand_upper, RuDictionary.name, RuDictionary.price_code,
                               RuDictionary.ru_chars_len, RuDictionary.updated_at]
            cols_to_ru_dict = [cl.__dict__['name'] for cl in cols_to_ru_dict]

            inserted_rows = sess.execute(insert(RuDictionary).from_select(cols_to_ru_dict, new_rows)).rowcount
            if inserted_rows:
                self.add_log(self.file_size_type, price_code, f"Добавлено {inserted_rows} названий")

    def suppliers_goods_compare(self, price_code, sett, sess):
        key_conditions = and_(SupplierGoodsFix.import_setting == price_code, func.lower(self.TmpPrice_1.key1_s) == func.lower(SupplierGoodsFix.key1))
        article_brand_conditions = and_(SupplierGoodsFix.import_setting == price_code, func.lower(self.TmpPrice_1.article_s) == func.lower(SupplierGoodsFix.article_s),
                                        func.lower(self.TmpPrice_1.brand_s) == func.lower(SupplierGoodsFix.brand_s))
        article_name_conditions = and_(SupplierGoodsFix.import_setting == price_code, func.lower(self.TmpPrice_1.article_s) == func.lower(SupplierGoodsFix.article_s),
                                       func.lower(self.TmpPrice_1.name_s) == func.lower(SupplierGoodsFix.name_s))
        compare_vars = {"Ключ": key_conditions, "Артикул + Бренд": article_brand_conditions,
                        "Артикул + НаименованиеП": article_name_conditions}

        if sett.compare in compare_vars.keys():
            # req = update(Price_1).where(compare_vars[sett.compare]
            #                             ).values(_01article=SupplierGoodsFix.article, _02brand=SupplierGoodsFix.brand,
            #                                      _03name=SupplierGoodsFix.name, _04count=SupplierGoodsFix.put_away_count,
            #                                      _05price=SupplierGoodsFix.price_s, _06mult=SupplierGoodsFix.mult_s,
            #                                      _20exclude=SupplierGoodsFix.sales_ban)
            # sess.execute(req)
            # if '_01article' in compare_col_list:
            sess.execute(update(self.TmpPrice_1).where(and_(compare_vars[sett.compare], SupplierGoodsFix.article != None)).values(_01article=SupplierGoodsFix.article))
            sess.execute(update(self.TmpPrice_1).where(and_(compare_vars[sett.compare], SupplierGoodsFix.brand != None)).values(_02brand=SupplierGoodsFix.brand))
            sess.execute(update(self.TmpPrice_1).where(and_(compare_vars[sett.compare], SupplierGoodsFix.name != None)).values(_03name=SupplierGoodsFix.name))
            sess.execute(update(self.TmpPrice_1).where(and_(compare_vars[sett.compare], SupplierGoodsFix.put_away_count != 0)).values(_04count=SupplierGoodsFix.put_away_count))
            sess.execute(update(self.TmpPrice_1).where(and_(compare_vars[sett.compare], SupplierGoodsFix.price_s != 0)).values(price_s=SupplierGoodsFix.price_s, _05price=SupplierGoodsFix.price_s))
            sess.execute(update(self.TmpPrice_1).where(and_(compare_vars[sett.compare], SupplierGoodsFix.mult_s != 0)).values(_06mult=SupplierGoodsFix.mult_s))
            sess.execute(update(self.TmpPrice_1).where(and_(compare_vars[sett.compare], SupplierGoodsFix.sales_ban != None)).values(_20exclude=SupplierGoodsFix.sales_ban))


    def cols_fix(self, price_code, sess, keys):
        cols_name_find = {"Ключ1 поставщика": self.TmpPrice_1.key1_s, "Артикул поставщика": self.TmpPrice_1.article_s,
                     "Производитель поставщика": self.TmpPrice_1.brand_s,
                     "Наименование поставщика": self.TmpPrice_1.name_s, "Валюта поставщика": self.TmpPrice_1.currency_s,
                     "Примечание поставщика": self.TmpPrice_1.notice_s, "01Артикул": self.TmpPrice_1._01article,
                     "02Производитель": self.TmpPrice_1._02brand, "14Производитель заполнен": self.TmpPrice_1._14brand_filled_in,
                     "03Наименование": self.TmpPrice_1._03name, "15КодТутОптТорг": self.TmpPrice_1._15code_optt,
                     }
        cols_name_set = {"01Артикул": self.TmpPrice_1._01article, "03Наименование": self.TmpPrice_1._03name,
                     "Примечание поставщика": self.TmpPrice_1.notice_s,
                     "15КодТутОптТорг": self.TmpPrice_1._15code_optt, "06Кратность": self.TmpPrice_1._06mult,
                     }
        cols_name_set = {k: cols_name_set[k] for k in keys}
        # print(cols_name_set)
        custom_cols = {"Ключ1 поставщика": self.TmpPrice_1.key1_s.__dict__['name'],
                       "Артикул поставщика": self.TmpPrice_1.article_s.__dict__['name'],
                       "Производитель поставщика": self.TmpPrice_1.brand_s.__dict__['name'],
                       "Наименование поставщика": self.TmpPrice_1.name_s.__dict__['name'],
                       "Количество поставщика": self.TmpPrice_1.count_s.__dict__['name'],
                       "Цена поставщика": self.TmpPrice_1.price_s.__dict__['name'],
                       "Валюта поставщика": self.TmpPrice_1.currency_s.__dict__['name'],
                       }
        change_types = {"Начинается с": [lambda tb, x: tb.startswith(x), r'^{}'],
                        "Содержит": [lambda tb, x: tb.contains(x), r'{}'],
                        "Заканчивается на": [lambda tb, x: tb.endswith(x), r'{}$'],
                        "Равно": [lambda tb, x: tb == x, r'{}$'],
                        "Не равно": [lambda tb, x: tb != x, r'{}$'],
                        "Добавить в конце": True,
                        "Добавить в начале": True,
                        }
        # supplier_code = select(SupplierPriceSettings.supplier_code).where(SupplierPriceSettings.price_code==price_code)
        # ColsFix.price_code == supplier_code
        req1 = select(ColsFix).where(and_(ColsFix.price_code == price_code, ColsFix.col_change.in_(cols_name_set.keys())))
        cols_settings = sess.execute(req1).scalars().all()  # Price_1.article_s

        for cs in cols_settings:
            # print(f"{cs.col_change}|{cs.change_type}|{cs.find}|{cs.set}|{cs.col_find}")#|{cols_name[cs.col_find]}")
            change_type = change_types.get(cs.change_type, None)
            set_col_name = cols_name_set.get(cs.col_change, None)
            find_col_name = cols_name_find.get(cs.col_find, None)
            # print(f"{change_type}|{set_col_name}|{find_col_name}")
            if change_type and set_col_name and find_col_name:  # Производитель поставщика: Цена поставщика р. (Количество поставщика шт.)
                # print(change_type, set_col_name, find_col_name)
                # for bad_char in ('(', ')', '_'):
                # cs_find = str(cs.find).replace('(',r"\(").replace(')',r"\)").replace('_',r"\_")
                # cs_find = str(cs.find).replace('(',r"[(]").replace(')',r"[)]").replace('_',r"[_]")
                # print(cs.find)
                # print(cs_find)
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

                    sess.execute(text(f"update {self.TmpPrice_1.__tablename__} set {set_col_name} = "
                                      f"CONCAT({add_order}) "
                                      f"where _07supplier_code = '{price_code}' {not_null_check}"))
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
                    req = update(self.TmpPrice_1).where(change_type[0](func.upper(find_col_name), cs.find)
                    ).values({set_col_name: 0 if not cs.set else int(cs.set)})
                    sess.execute(req)
                else:
                    # cnt = select(func.count()).select_from(self.TmpPrice_1).where(change_type[0](func.upper(find_col_name), cs.find))
                    # r = sess.execute(cnt).scalar()
                    # print(r)
                    # print(change_type[1].format(cs_find))
                    # print(change_type[1].format(cs.find))
                    # if cs.find == '(':
                    #     print(f'|{cs.find}|++++++++++++++')
                    #     x = r"("
                    #     req = update(self.TmpPrice_1).where(change_type[0](func.upper(find_col_name), cs.find)
                    #                                         ).values({set_col_name: find_col_name.regexp_replace(
                    #         change_type[1].format(re.escape(x)), "" if not cs.set else cs.set)})
                    #
                    # if cs.find == '_':
                    #     # pass
                    #     print(f'|{cs.find}|++++++++++++++')
                    #     # x = r"\_"
                    #     x = r"_"
                    #     req = update(self.TmpPrice_1).where(change_type[0](func.upper(find_col_name), cs.find)
                    #                                         ).values({set_col_name: find_col_name.regexp_replace(
                    #         change_type[1].format(re.escape(x)), "" if not cs.set else cs.set)})
                    # else:
                    #     x = cs.find
                    cs_find = str(cs.find).replace("\\", "\\\\").replace('_', r"\_").replace('%', r"\%")
                    req = update(self.TmpPrice_1).where(change_type[0](func.upper(find_col_name), cs_find)
                    ).values({set_col_name: find_col_name.regexp_replace(change_type[1].format(re.escape(cs.find)), "" if not cs.set else cs.set)})
                    # req = update(self.TmpPrice_1).where(self.TmpPrice_1.name_s.startswith('(')).values(_03name=self.TmpPrice_1.name_s.regexp_replace('^\(', ''))
                    # print(find_col_name, change_type[1].format(cs_find))
                    # print(req.compile(compile_kwargs={"literal_binds": True},))
                    sess.execute(req)

    def words_except(self, sess, price_code):
        cols_dict = {"Ключ1 поставщика": self.TmpPrice_1.key1_s, "Артикул поставщика": self.TmpPrice_1.article_s,
                     "Производитель поставщика": self.TmpPrice_1.brand_s,
                     "Наименование поставщика": self.TmpPrice_1.name_s, "Валюта поставщика": self.TmpPrice_1.currency_s,
                     "Примечание поставщика": self.TmpPrice_1.notice_s,
                     "Ключ1П": self.TmpPrice_1.key1_s, "АртикулП": self.TmpPrice_1.article_s, "ПроизводительП": self.TmpPrice_1.brand_s,
                     "НаименованиеП": self.TmpPrice_1.name_s, " ВалютаП": self.TmpPrice_1.currency_s, "ПримечаниеП": self.TmpPrice_1.notice_s,
                     "15КодТутОптТорг": self.TmpPrice_1._15code_optt,
                     }
        check_types = {"Начинается с": lambda col, x: col.ilike(f"{x}%"),  # '^{}'], startswith
                       "Содержит": lambda col, x: col.ilike(f"%{x}%"),  # '{}'],
                       "Не содержит": lambda col, x: not_(col.contains(x)),  # '{}'],
                       "Заканчивается на": lambda col, x: col.ilike(f"%{x}"),  # '{}$'], endswith
                       "Равно": lambda col, x: func.upper(col) == x,
                       "Не равно": lambda col, x: func.upper(col) != x,
                       }
        # supplier_code = select(SupplierPriceSettings.supplier_code).where(SupplierPriceSettings.price_code==price_code)
        # ColsFix.price_code == supplier_code
        words = sess.execute(select(ColsFix).where(and_(ColsFix.price_code == price_code,
                                                        ColsFix.col_change == '20ИсключитьИзПрайса'))).scalars().all()

        not_like = dict()
        for w in words:
            # print(f"{w.col_find}|{w.change_type}|{w.set}")
            check = check_types.get(f"{w.change_type}", None)
            col = cols_dict.get(w.col_find, None)
            # print(check, col)
            if check and col:
                if w.change_type == 'Не содержит':
                    # not_like.append([col, w.find])
                    if not_like.get(w.col_find, None):
                        not_like[w.col_find].append(w.find)
                    else:
                        not_like[w.col_find] = [w.find]
                    continue
                sess.execute(update(self.TmpPrice_1).where(and_(check(col, w.find), self.TmpPrice_1._20exclude==None))
                             .values(_20exclude=str(w.set)[:50]))

        if not_like:
            # print(not_like)
            for i in not_like:
                cond = []
                values = ''
                not_like_cols = set(not_like[i])
                for c in not_like_cols:
                    # print(c)
                    values += f"{c}, "
                    # cond.append(cols_dict[i].contains(c))
                    cond.append(cols_dict[i].ilike(f"%{c}%"))
                values = values[:-2]
                # print(cond)
                sess.execute(
                    update(self.TmpPrice_1).where(and_(not_(or_(*cond)), self.TmpPrice_1._20exclude == None))
                    .values(_20exclude=values[:50]))


    def apply_discount(self, sess, price_code):
        # supplier_code = select(SupplierPriceSettings.supplier_code).where(SupplierPriceSettings.price_code==price_code)
        # ColsFix.price_code == supplier_code
        discounts = sess.execute(select(ColsFix).where(and_(ColsFix.price_code == price_code, ColsFix.col_find.in_(['Производитель поставщика', '14Производитель заполнен']),
                                                            ColsFix.col_change.in_(['05Цена', 'Цена поставщика'])))).scalars().all()
        price_cols = {'05Цена': self.TmpPrice_1._05price, 'Цена поставщика': self.TmpPrice_1._05price} # price_s
        for dscnt in discounts:
            # print(dscnt.set, 1 + float(str(dscnt.set).replace(',', '.')), dscnt.col_change, dscnt.find)
            # {price_cols[dscnt.col_change]: price_cols[dscnt.col_change] * 1 ...}
            sess.execute(update(self.TmpPrice_1).where(self.TmpPrice_1._14brand_filled_in == dscnt.find).values(
                _05price= self.TmpPrice_1._05price * (1 + float(str(dscnt.set).replace(',', '.')))))

        req = update(self.TmpPrice_1).where(and_(ColsFix.price_code == price_code, ColsFix.col_find == '15КодТутОптТорг',
                                                        ColsFix.col_change == '05Цена', self.TmpPrice_1._15code_optt == ColsFix.find)
                   ).values(_05price=self.TmpPrice_1._05price * (1 + cast(ColsFix.set.regexp_replace(',', '.', 'g'), Numeric(12, 2))))
        # print(req.compile(compile_kwargs={"literal_binds": True},))
        sess.execute(req)

        req = update(self.TmpPrice_1).where(and_(ColsFix.price_code == price_code, ColsFix.col_find == '15КодТутОптТорг',
                                                        ColsFix.col_change == 'Цена поставщика', self.TmpPrice_1._15code_optt == ColsFix.find)
                   ).values(price_s=self.TmpPrice_1.price_s * (1 + cast(ColsFix.set.regexp_replace(',', '.', 'g'), Numeric(12, 2))))
        sess.execute(req)

    def del_duples(self, sess):
        # D для всех дублей
        duples = select(self.TmpPrice_1._15code_optt).group_by(self.TmpPrice_1._15code_optt).having(func.count(self.TmpPrice_1.id) > 1)
        sess.execute(update(self.TmpPrice_1).where(self.TmpPrice_1._15code_optt==duples.c._15code_optt).values(_20exclude='D'))

        # D1 не с мин. ценой среди D
        min_p_table = (select(self.TmpPrice_1._15code_optt, func.min(self.TmpPrice_1._05price).label('min_p')).
                       where(self.TmpPrice_1._20exclude=='D').group_by(self.TmpPrice_1._15code_optt))
        sess.execute(update(self.TmpPrice_1).where(and_(self.TmpPrice_1._15code_optt==min_p_table.c._15code_optt,
                                                   self.TmpPrice_1._05price==min_p_table.c.min_p)).values(_20exclude='D1'))

        # D2 не с макс. кол-вом среди D1
        max_c_table = (select(self.TmpPrice_1._15code_optt, func.max(self.TmpPrice_1._04count).label('max_c')).where(self.TmpPrice_1._20exclude == 'D1').
                       group_by(self.TmpPrice_1._15code_optt))
        sess.execute(update(self.TmpPrice_1).where(and_(self.TmpPrice_1._15code_optt==max_c_table.c._15code_optt,
                                                   self.TmpPrice_1._04count==max_c_table.c.max_c)).values(_20exclude='D2'))

        # D3 не с макс. id среди D2
        max_id_table = (select(self.TmpPrice_1._15code_optt, func.max(self.TmpPrice_1.id).label('max_id')).where(self.TmpPrice_1._20exclude == 'D2').
                        group_by(self.TmpPrice_1._15code_optt))
        sess.execute(update(self.TmpPrice_1).where(self.TmpPrice_1.id==max_id_table.c.max_id).values(_20exclude='D3'))


        sess.execute(update(self.TmpPrice_1).where(self.TmpPrice_1._20exclude=='D3').values(_20exclude=None))
        dup_del = sess.query(self.TmpPrice_1).where(self.TmpPrice_1._20exclude != None).delete()

        return dup_del

    def create_csv(self, sess, price_code, csv_cols_dict, start_calc_price_time, new_update_time):
        self.UpdatePriceStatusTableSignal.emit(self.file_size_type, price_code, "Формирование csv...", False)

        try:
            df = pd.DataFrame(columns=csv_cols_dict.keys())
            df.to_csv(fr"{settings_data['exit_1_dir']}/{price_code}.csv", sep=';', decimal=',',
                      encoding="windows-1251", index=False, errors='ignore')

            limit = CHUNKSIZE
            loaded = 0
            while True:
                req = select(*[csv_cols_dict[k].label(k) for k in csv_cols_dict]).order_by(self.TmpPrice_1.id).offset(
                    loaded).limit(limit)
                df = pd.read_sql_query(req, sess.connection(), index_col=None)
                df_len = len(df)

                if not df_len:
                    break
                df.to_csv(fr"{settings_data['exit_1_dir']}/{price_code}.csv", mode='a',
                          sep=';', decimal=',', encoding="windows-1251", index=False, header=False, errors='ignore')
                loaded += df_len

            cnt = sess.execute(select(func.count()).select_from(self.TmpPrice_1)).scalar()
            cnt_wo_article = sess.execute(select(func.count()).select_from(self.TmpPrice_1).where(self.TmpPrice_1._01article == None)).scalar()
            sess.execute(update(PriceReport).where(PriceReport.price_code == price_code)
                         .values(info_message="Ок", updated_at=new_update_time, row_count=cnt, row_wo_article=cnt_wo_article,
                                 last_notification=None, del_dupl=self.del_dupl))  # last_notification - прайс обновился после уведомления на почту
            return True
        except PermissionError:
            self.log.add(LOG_ID,
                         f"Не удалось сформировать прайс {price_code} ({self.cur_file_count}/{self.total_file_count})",
                         f"<span style='color:{colors.orange_log_color};'>Не удалось сформировать прайс</span> "
                         f"<span style='background-color:hsl({self.color[0]}, {self.color[1]}%, {self.color[2]}%);'>"
                         f"{price_code}</span> ({self.cur_file_count}/{self.total_file_count})")
            return False

    def update_price_compare_catalog(self, sess, price_code):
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
                           ).where(and_(TotalPrice_1._15code_optt==self.TmpPrice_1._15code_optt,
                                        TotalPrice_1._07supplier_code.in_(price_codes_for_price_compare))).group_by(TotalPrice_1._15code_optt)
        self.added_rows_1 = sess.execute(update(PriceCompareCatalog).where(PriceCompareCatalog._15code_optt == cnt_price.c._15code_optt
                                              ).values(suppliers_count=cnt_price.c.cnt, price=0)).rowcount

        new_rows = select(self.TmpPrice_1._15code_optt, self.TmpPrice_1._07supplier_code, self.TmpPrice_1.price_s,
                          self.TmpPrice_1._05price, literal_column(f"now()")).where(
            ~select(1).where(PriceCompareCatalog._15code_optt == self.TmpPrice_1._15code_optt).exists())

        cols_to_price_comp = ['_15code_optt', 'price_code', 'price_s', 'old_price', 'updated_at']
        self.added_rows_2 = sess.execute(insert(PriceCompareCatalog).from_select(cols_to_price_comp, new_rows)).rowcount
        self.added_rows = self.added_rows_1 + self.added_rows_2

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

    # def apply_discounts_pcc_old(self, sess):
    #     # Скидки int
    #     # PriceCompareCatalog._15code_optt == self.TmpPrice_1._15code_optt,
    #     discount_conditions = [
    #         (PriceCompareCatalog.old_price <= 500, PriceCompareCatalog.old_price * (1 + PriceCompareDiscount.less_500)),
    #         (PriceCompareCatalog.old_price <= 1000, PriceCompareCatalog.old_price * (1 + PriceCompareDiscount.more_500)),
    #         (PriceCompareCatalog.old_price <= 5000, PriceCompareCatalog.old_price * (1 + PriceCompareDiscount.more_1000)),
    #         (PriceCompareCatalog.old_price <= 15000, PriceCompareCatalog.old_price * (1 + PriceCompareDiscount.more_5000)),
    #         (PriceCompareCatalog.old_price <= 30000, PriceCompareCatalog.old_price * (1 + PriceCompareDiscount.more_15000)),
    #         (PriceCompareCatalog.old_price > 30000, PriceCompareCatalog.old_price * (1 + PriceCompareDiscount.more_30000)),
    #     ]
    #     sess.execute(update(PriceCompareCatalog).where(and_(PriceCompareCatalog.price == 0,
    #                                                PriceCompareDiscount.suppliers_count.op("~")(r"^\d+$"),
    #                                                PriceCompareCatalog.suppliers_count == cast(
    #                                                    PriceCompareDiscount.suppliers_count, Integer))
    #                                           ).values(price=case(*discount_conditions)))
    #             # price=PriceCompareCatalog.old_price * (1 + PriceCompareDiscount.discount)))
    #
    #     # Скидки вида: >15
    #     custom_suppliers_counts = sess.execute(select(PriceCompareDiscount).where(
    #         PriceCompareDiscount.suppliers_count.op("~")("^[><]"))).scalars().all()
    #     # print(custom_suppliers_counts)
    #     for csc in custom_suppliers_counts:
    #         csc_conditions = [
    #             (PriceCompareCatalog.old_price <= 500, PriceCompareCatalog.old_price * (1 + csc.less_500)),
    #             (PriceCompareCatalog.old_price <= 1000, PriceCompareCatalog.old_price * (1 + csc.more_500)),
    #             (PriceCompareCatalog.old_price <= 5000, PriceCompareCatalog.old_price * (1 + csc.more_1000)),
    #             (PriceCompareCatalog.old_price <= 15000, PriceCompareCatalog.old_price * (1 + csc.more_5000)),
    #             (PriceCompareCatalog.old_price <= 30000, PriceCompareCatalog.old_price * (1 + csc.more_15000)),
    #             (PriceCompareCatalog.old_price > 30000, PriceCompareCatalog.old_price * (1 + csc.more_30000)),
    #         ]
    #         if '>' in csc.suppliers_count:
    #             count_filter = int(''.join([i if i.isdigit() else '' for i in csc.suppliers_count]))
    #             # PriceCompareCatalog._15code_optt == self.TmpPrice_1._15code_optt,
    #             sess.execute(update(PriceCompareCatalog).where(
    #                 and_(PriceCompareCatalog.price == 0,
    #                      PriceCompareCatalog.suppliers_count > count_filter)).values(
    #                 price=case(*csc_conditions)))
    #                 # price=(PriceCompareCatalog.old_price * (1 + csc.discount))))
    #         if '<' in csc.suppliers_count:
    #             count_filter = int(''.join([i if i.isdigit() else '' for i in csc.suppliers_count]))
    #             # PriceCompareCatalog._15code_optt == self.TmpPrice_1._15code_optt,
    #             sess.execute(update(PriceCompareCatalog).where(
    #                 and_(PriceCompareCatalog.price == 0,
    #                      PriceCompareCatalog.suppliers_count < count_filter)).values(
    #                 price=case(*csc_conditions)))
    #                 # price=(PriceCompareCatalog.old_price * (1 + csc.discount))))

    def add_log(self, row_id, price_code, msg, cur_time=None, new_row=False):
        # лог с выводом этапа в таблицу
        if cur_time:
            log_text = "{}{price}{} {log_main_text} [{time_spent}]"
            self.log.add(LOG_ID, log_text.format('', '', price=price_code, log_main_text=msg,
                                                                time_spent=str(datetime.datetime.now() - cur_time)[:7]),
                         log_text.format(f"<span style='background-color:hsl({self.color[0]}, {self.color[1]}%, {self.color[2]}%);'>",
                                         '</span>',
                                         price=price_code, log_main_text=msg,
                                         time_spent=str(datetime.datetime.now() - cur_time)[:7]))

            self.UpdatePriceStatusTableSignal.emit(row_id, price_code, msg, new_row)
        else:
            log_text = "{}{price}{} {log_main_text}"
            self.log.add(LOG_ID, log_text.format('', '', price=price_code, log_main_text=msg),
                         log_text.format(f"<span style='background-color:hsl({self.color[0]}, {self.color[1]}%, {self.color[2]}%);'>",
                                         '</span>', price=price_code, log_main_text=msg))

def to_int(x):
    try:
        x = int(re.search(r'\d+', f"{x}").group(0))
        if math.isnan(x) or math.isinf(x):
            return 0
        if -2147483648 < x < 2147483647:  # int
            return x
        return 0
    except:
        return 0

def to_numeric(x):
    try:
        # x = Decimal(str(x).replace(',', '.')).quantize(Decimal("1.00"), ROUND_FLOOR)
        x = float(str(x).replace(',', '.'))
        if math.isnan(x) or math.isinf(x):
            return 0
        if -9999999999 < x < 9999999999:  # numeric 12,2
            return x
        return 0
    except:
        return 0

class PriceReportUpdate(QThread):
    UpdateInfoTableSignal = Signal(list)
    UpdatePriceReportTime = Signal(str)

    def __init__(self, log=None, parent=None):
        self.log = log
        QThread.__init__(self, parent)
    def run(self):
        try:
            with session() as sess:
                reports = []
                req = select(PriceReport.price_code.label("Код прайса"), PriceReport.info_message.label("Статус"),
                                              PriceReport.updated_at.label("Время")).where(PriceReport.info_message!='Ок'
                                                                                           ).order_by(PriceReport.price_code)
                res = sess.execute(req).all()
                for r in res:
                    reports.append(r)
                req = select(PriceReport.price_code.label("Код прайса"), PriceReport.info_message.label("Статус"),
                                              PriceReport.updated_at.label("Время")).where(PriceReport.info_message=='Ок'
                                                                                           ).order_by(PriceReport.price_code)
                res = sess.execute(req).all()
                for r in res:
                    reports.append(r)
                for r in reports:
                    self.UpdateInfoTableSignal.emit(r)

                self.UpdatePriceReportTime.emit(str(datetime.datetime.now().strftime("%Y.%m.%d %H:%M:%S")))
                req = select(PriceReport.price_code.label("Код прайса"), PriceReport.info_message.label("Статус стандартизации"),
                             PriceReport.row_count.label("Кол-во позиций"), PriceReport.row_wo_article.label("Позиций с пустым артикулом"),
                             PriceReport.updated_at.label("Время (1)"), PriceReport.info_message2.label("Статус обработки"),
                             PriceReport.updated_at_2_step.label("Время (2)"), PriceReport.db_added.label("Время добавления в БД"),
                             PriceReport.row_count_2.label("Итоговое кол-во"),
                             PriceReport.del_art.label("Уд. 01Артикул"), PriceReport.del_brand.label("Уд. 14Производитель заполнен"),
                             PriceReport.del_price.label("Уд. 05Цена"), PriceReport.del_count.label("Уд. 04Количество "),
                             PriceReport.del_20.label("Уд. 20ИсключитьИзПрайса"), PriceReport.del_dupl.label("Уд. Дубли"),
                             ).order_by(PriceReport.price_code)
                # (func.round(PriceReport.del_pos / (PriceReport.row_count_2 + PriceReport.del_pos), 2)).label("Процент удалённых позиций"))
                df = pd.read_sql(req, engine)
                df.to_csv(fr"{settings_data['catalogs_dir']}/{REPORT_FILE}", sep=';', encoding="windows-1251",
                          index=False, header=True, errors='ignore')

        except Exception as ex:
            ex_text = traceback.format_exc()
            self.log.error(LOG_ID, "PriceReportUpdate Error", ex_text)


class PriceReportReset(QThread):
    def __init__(self, log=None, parent=None):
        self.log = log
        QThread.__init__(self, parent)
    def run(self):
        try:
            with session() as sess:
                sess.query(PriceReport).delete()
                sess.commit()
            self.log.add(LOG_ID, f"Отчёт обнулён", f"<span style='color:{colors.green_log_color};'>Отчёт обнулён</span>  ")

        except Exception as ex:
            ex_text = traceback.format_exc()
            self.log.error(LOG_ID, "PriceReportReset Error", ex_text)


class SaveMBVAlue(QThread):
    logs_id = [1, 3] # PriceReader, Calculate
    def __init__(self, module_id, var, log=None, parent=None):
        self.log = log
        self.module_id = module_id
        self.var = var
        QThread.__init__(self, parent)
    def run(self):
        try:
            with session() as sess:
                sess.execute(update(AppSettings).where(AppSettings.param == f"mb_limit_{self.module_id+1}").values(var=self.var))
                sess.commit()
            self.log.add(self.logs_id[self.module_id], f"Мин. лимит сохранён", f"<span style='color:{colors.green_log_color};'>Мин. лимит сохранён</span>  ")

        except Exception as ex:
            ex_text = traceback.format_exc()
            self.log.error(self.logs_id[self.module_id], "SaveMBVAlue Error", ex_text)