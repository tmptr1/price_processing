import uuid
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from sqlalchemy import REAL, NUMERIC, String, Uuid, Integer, Numeric, Index, Boolean, text
import datetime
from typing import Annotated

class Base(DeclarativeBase):
    pass

class Base1(DeclarativeBase):
    pass

class Base1_1(DeclarativeBase):
    pass

class Base1_2(DeclarativeBase):
    pass

class Base2(DeclarativeBase):
    pass

class Base2_1(DeclarativeBase):
    pass

class Base3(DeclarativeBase):
    pass

class Base3_1(DeclarativeBase):
    pass

class Base_compare(DeclarativeBase):
    pass

intpk = Annotated[int, mapped_column(primary_key=True)]
uuidpk = Annotated[uuid.UUID, mapped_column(Uuid, primary_key=True, server_default=text("gen_random_uuid()"))]
str_x = lambda x:Annotated[String, mapped_column(String(x), nullable=True)]
intgr = Annotated[int, mapped_column(Integer, nullable=True)]
real = Annotated[REAL, mapped_column(REAL, nullable=True)]
numeric = Annotated[Numeric, mapped_column(Numeric(12, 2), nullable=True)]

class SupplierPriceSettings(Base):
    __tablename__ = "supplier_price_settings"
    id: Mapped[intpk]
    # Издержки real,
    # costs: Mapped[real]
    # Код_поставщика varchar(10),
    supplier_code: Mapped[str_x(10)]
    # Можем_купить varchar(20),
    buy: Mapped[str_x(20)]
    # Работаем varchar(20),
    works: Mapped[str_x(20)]
    for_price_compare: Mapped[str_x(20)]
    for_price_compare_discount: Mapped[real]
    # Почта varchar(256),
    # email: Mapped[str_x(256)]
    # Условие_имени_файла varchar(20),
    # file_name_cond: Mapped[str_x(20)]
    # Срок_обновление_не_более real,
    update_time: Mapped[real]
    update_time_str: Mapped[str_x(50)]
    # Имя_файла varchar(256),
    # file_name: Mapped[str_x(256)]
    use_ru_dictionary: Mapped[str_x(20)]
    # Прайс_оптовый varchar(20),
    wholesale: Mapped[str_x(20)]
    # Цену_считать_базовой varchar(20),
    is_base_price: Mapped[str_x(20)]
    # В_прайс real,
    in_price: Mapped[real]
    # Краткое_наименование integer,
    # short_name: Mapped[intgr]
    # Закупка_для_оборотных_средств varchar(20),
    buy_for_working_capital: Mapped[real]
    # Разрешения_ПП varchar,
    access_pp: Mapped[str_x(500)]
    # Лот_поставщика real,
    supplier_lot: Mapped[real]
    # К_Превышения_базовой_цены real,
    over_base_price: Mapped[real]
    # Лот_удобный_нам real,
    convenient_lot: Mapped[real]
    # Обрабатываем varchar(20),
    calculate: Mapped[str_x(20)]
    # Стандартизируем varchar(20),
    standard: Mapped[str_x(20)]
    # Код_прайса varchar(10),
    price_code: Mapped[str_x(20)]
    # Наценка_мин real,
    min_markup: Mapped[real]
    # Наценка_опт real,
    markup_wholesale: Mapped[real]
    # Наценка_макс real,
    max_markup: Mapped[real]
    # Процент_отгрузки real,
    unload_percent: Mapped[real]
    # Отсрочка real,
    delay: Mapped[real]
    # Наценка_для_ОС real,
    # markup_os: Mapped[real]
    # Процент_изменения_строк real,
    row_change_percent: Mapped[real]
    # Процент_изменения_цены real,
    price_change_percent: Mapped[real]
    # Рейтинг_поставщика real
    supplier_rating: Mapped[real]

class MailReport(Base):
    __tablename__ = "mail_report"
    id: Mapped[uuidpk]
    price_code: Mapped[str_x(20)]
    # sender varchar(256),
    sender: Mapped[str_x(256)]
    # file_name varchar(256),
    file_name: Mapped[str_x(256)]
    info_message: Mapped[str_x(100)]
    # date varchar(256)
    # date: Mapped[str_x(256)]
    date: Mapped[datetime.datetime] = mapped_column(nullable=True)

class MailReportUnloaded(Base):
    __tablename__ = "mail_report_unloaded"
    id: Mapped[uuidpk]
    # sender varchar(256),
    sender: Mapped[str_x(256)]
    # file_name varchar(256),
    file_name: Mapped[str_x(256)]
    # date: Mapped[str_x(256)]
    date: Mapped[datetime.datetime] = mapped_column(nullable=True)

class SumTable(Base1):
    __tablename__ = "sum_table"
    # __table_args__ = (#Index("sum_table_id_compare_index", "id_compare"),
    #                     Index("sum_table_id_compare_index", "id_compare"),#, postgresql_using="hash"),
    #                   )
    __table_args__ = ({"prefixes": ['UNLOGGED'], },)
    # id: Mapped[uuidpk]
    id: Mapped[intpk]
    # id_compare: Mapped[uuid.UUID] = mapped_column(Uuid, server_default=text("gen_random_uuid()"))
    # id_compare: Mapped[intpk]
    price_code: Mapped[str_x(20)]
    # price: Mapped[real]
    prev_sum: Mapped[real]
    # grad: Mapped[intgr]

class SumTable2(Base1_1):
    __tablename__ = "sum_table_2"
    __table_args__ = ({"prefixes": ['UNLOGGED'], },)
    id: Mapped[intpk]
    price_code: Mapped[str_x(20)]
    # price: Mapped[real]
    prev_sum: Mapped[real]
    # grad: Mapped[intgr]
    #
class SumTable3(Base1_2):
    __tablename__ = "sum_table_3"
    __table_args__ = ({"prefixes": ['UNLOGGED'], },)
    id: Mapped[intpk]
    price_code: Mapped[str_x(20)]
    # price: Mapped[real]
    prev_sum: Mapped[real]
    # grad: Mapped[intgr]

class PriceCompareTmp(Base_compare):
    __tablename__ = "price_compare_tmp"
    __table_args__ = (Index("price_compare_tmp_15code_optt_index", "_15code_optt"),
                      {"prefixes": ['UNLOGGED'],},
                      )

    id: Mapped[intpk]
    price_s: Mapped[numeric]
    _05price: Mapped[numeric]
    _15code_optt: Mapped[str_x(256)]
    _07supplier_code: Mapped[str_x(20)]


class Price_1(Base1):
    __tablename__ = "price_1"
    __table_args__ = (Index("price_1_brand_s_low_index", "brand_s_low"),
                      # Index("price_1_id_compare_index", "id_compare"),# postgresql_using="hash"),
                      # Index('price_1_01article_re_index', "_01article",
                      #       postgresql_ops={"_01article": "gin_trgm_ops"},
                      #       postgresql_using='gin'),
                      # Index('price_1_article_s_g_index', 'article_s', postgresql_using='gist', postgresql_ops={'article_s': 'gist_trgm_ops'}),
                      # Index('price_1_article_s_g_index', 'article_s', postgresql_using='gist', postgresql_ops={'article_s': 'gist_trgm_ops'}),
                      # Index('price_1_brand_s_g_index', 'brand_s', postgresql_using='gist', postgresql_ops={'brand_s': 'gist_trgm_ops'}),
                      # Index('price_1_name_s_g_index', 'name_s', postgresql_using='gist', postgresql_ops={'name_s': 'gist_trgm_ops'}),
                      Index("price_1_key1_index", "key1_s"),
                      Index("price_1_05_price_index", "_05price"),
                      Index("price_1_07_index", "_07supplier_code"),
                      Index("price_1_article_brand_index", "article_s", "brand_s"),
                      Index("price_1_article_name_index", "article_s", "name_s"),
                      Index("price_1_article_comp_14brand_index", "_01article_comp", "_14brand_filled_in"),
                      Index("price_1_15code_optt_index", "_15code_optt"),
                      Index("price_1_art_brand_07_index", "art_brand_07"),
                      # Index("price_1_reg_name_index", text("lower(regexp_replace(_03name, '[^а-яА-ЯёЁ]', '', 'g'))")),
                      {"prefixes": ['UNLOGGED'],},
                      )
    #                   )
    id: Mapped[intpk]
    # id_compare: Mapped[uuid.UUID] = mapped_column(Uuid, server_default=text("gen_random_uuid()"))
    # id_compare: Mapped[intpk]
    # id: Mapped[intpk]
    # Ключ1_поставщика varchar(256),
    key1_s: Mapped[str_x(256)]
    # Артикул_поставщика varchar(256),
    article_s: Mapped[str_x(256)]
    # Производитель_поставщика varchar(256),
    brand_s: Mapped[str_x(256)]
    brand_s_low: Mapped[str_x(256)]
    # Наименование_поставщика varchar(256),
    name_s: Mapped[str_x(256)]
    # Количество_поставщика REAL,
    count_s: Mapped[intgr]
    # Цена_поставщика NUMERIC(12,2),
    price_s: Mapped[numeric]
    currency_s: Mapped[str_x(50)]
    # Кратность_поставщика REAL,
    mult_s: Mapped[intgr]
    # Примечание_поставщика varchar(1000),
    notice_s: Mapped[str_x(256)]
    # _01Артикул varchar(256),
    _01article: Mapped[str_x(256)]
    _01article_comp: Mapped[str_x(256)]
    art_brand_07: Mapped[str_x(516)]
    # _02Производитель varchar(256),
    _02brand: Mapped[str_x(256)]
    _14brand_filled_in: Mapped[str_x(256)]
    # _03Наименование varchar(500),
    _03name: Mapped[str_x(256)]
    ru_chars: Mapped[str_x(256)]
    # _04Количество REAL,
    _04count: Mapped[intgr]
    # _05Цена NUMERIC(12,2),
    _05price: Mapped[numeric]
    _05price_protected: Mapped[numeric]
    clear_price: Mapped[numeric]
    # _12sum: Mapped[numeric]
    # _06Кратность_ REAL,
    _06mult: Mapped[intgr]
    _15code_optt: Mapped[str_x(256)]
    # _07Код_поставщика varchar(150),
    _07supplier_code: Mapped[str_x(20)]
    # _20ИслючитьИзПрайса varchar(50),
    _20exclude: Mapped[str_x(50)]
    # _13Градация REAL,
    _13grad: Mapped[intgr]
    # _17КодУникальности varchar(500),
    _17code_unique: Mapped[str_x(256)]
    # _18КороткоеНаименование varchar(256),
    # _18short_name: Mapped[str_x(256)]
    tnved: Mapped[str_x(150)]
    okpd2: Mapped[str_x(150)]
    ref: Mapped[str_x(256)]

class Price_1_1(Base1_1):
    __tablename__ = "price_1_1"
    __table_args__ = (Index("price_1_1_brand_s_low_index", "brand_s_low"),
                      Index("price_1_1_key1_index", "key1_s"),
                      Index("price_1_1_05_price_index", "_05price"),
                      Index("price_1_1_07_index", "_07supplier_code"),
                      Index("price_1_1_article_brand_index", "article_s", "brand_s"),
                      Index("price_1_1_article_name_index", "article_s", "name_s"),
                      Index("price_1_1_article_comp_14brand_index", "_01article_comp", "_14brand_filled_in"),
                      Index("price_1_1_15code_optt_index", "_15code_optt"),
                      Index("price_1_1_art_brand_07_index", "art_brand_07"),
                      # Index("price_1_1_reg_name_index", text("lower(regexp_replace(_03name, '[^а-яА-ЯёЁ]', '', 'g'))")),
                      {"prefixes": ['UNLOGGED'], },
                      )

    id: Mapped[intpk]
    # Ключ1_поставщика varchar(256),
    key1_s: Mapped[str_x(256)]
    # Артикул_поставщика varchar(256),
    article_s: Mapped[str_x(256)]
    # Производитель_поставщика varchar(256),
    brand_s: Mapped[str_x(256)]
    brand_s_low: Mapped[str_x(256)]
    # Наименование_поставщика varchar(256),
    name_s: Mapped[str_x(256)]
    # Количество_поставщика REAL,
    count_s: Mapped[intgr]
    # Цена_поставщика NUMERIC(12,2),
    price_s: Mapped[numeric]
    currency_s: Mapped[str_x(50)]
    # Кратность_поставщика REAL,
    mult_s: Mapped[intgr]
    # Примечание_поставщика varchar(1000),
    notice_s: Mapped[str_x(256)]
    # _01Артикул varchar(256),
    _01article: Mapped[str_x(256)]
    _01article_comp: Mapped[str_x(256)]
    art_brand_07: Mapped[str_x(516)]
    # _02Производитель varchar(256),
    _02brand: Mapped[str_x(256)]
    _14brand_filled_in: Mapped[str_x(256)]
    # _03Наименование varchar(500),
    _03name: Mapped[str_x(256)]
    ru_chars: Mapped[str_x(256)]
    # _04Количество REAL,
    _04count: Mapped[intgr]
    # _05Цена NUMERIC(12,2),
    _05price: Mapped[numeric]
    _05price_protected: Mapped[numeric]
    clear_price: Mapped[numeric]
    # _12sum: Mapped[numeric]
    # _06Кратность_ REAL,
    _06mult: Mapped[intgr]
    _15code_optt: Mapped[str_x(256)]
    # _07Код_поставщика varchar(150),
    _07supplier_code: Mapped[str_x(20)]
    # _20ИслючитьИзПрайса varchar(50),
    _20exclude: Mapped[str_x(50)]
    # _13Градация REAL,
    _13grad: Mapped[intgr]
    # _17КодУникальности varchar(500),
    _17code_unique: Mapped[str_x(256)]
    # _18КороткоеНаименование varchar(256),
    # _18short_name: Mapped[str_x(256)]
    tnved: Mapped[str_x(150)]
    okpd2: Mapped[str_x(150)]
    ref: Mapped[str_x(256)]

class Price_1_2(Base1_2):
    __tablename__ = "price_1_2"
    __table_args__ = (Index("price_1_2_brand_s_low_index", "brand_s_low"),
                      Index("price_1_2_key1_index", "key1_s"),
                      Index("price_1_2_05_price_index", "_05price"),
                      Index("price_1_2_07_index", "_07supplier_code"),
                      Index("price_1_2_article_brand_index", "article_s", "brand_s"),
                      Index("price_1_2_article_name_index", "article_s", "name_s"),
                      Index("price_1_2_article_comp_14brand_index", "_01article_comp", "_14brand_filled_in"),
                      Index("price_1_2_15code_optt_index", "_15code_optt"),
                      Index("price_1_2_art_brand_07_index", "art_brand_07"),
                      # Index("price_1_1_reg_name_index", text("lower(regexp_replace(_03name, '[^а-яА-ЯёЁ]', '', 'g'))")),
                      {"prefixes": ['UNLOGGED'], },
                      )

    id: Mapped[intpk]
    # Ключ1_поставщика varchar(256),
    key1_s: Mapped[str_x(256)]
    # Артикул_поставщика varchar(256),
    article_s: Mapped[str_x(256)]
    # Производитель_поставщика varchar(256),
    brand_s: Mapped[str_x(256)]
    brand_s_low: Mapped[str_x(256)]
    # Наименование_поставщика varchar(256),
    name_s: Mapped[str_x(256)]
    # Количество_поставщика REAL,
    count_s: Mapped[intgr]
    # Цена_поставщика NUMERIC(12,2),
    price_s: Mapped[numeric]
    currency_s: Mapped[str_x(50)]
    # Кратность_поставщика REAL,
    mult_s: Mapped[intgr]
    # Примечание_поставщика varchar(1000),
    notice_s: Mapped[str_x(256)]
    # _01Артикул varchar(256),
    _01article: Mapped[str_x(256)]
    _01article_comp: Mapped[str_x(256)]
    art_brand_07: Mapped[str_x(516)]
    # _02Производитель varchar(256),
    _02brand: Mapped[str_x(256)]
    _14brand_filled_in: Mapped[str_x(256)]
    # _03Наименование varchar(500),
    _03name: Mapped[str_x(256)]
    ru_chars: Mapped[str_x(256)]
    # _04Количество REAL,
    _04count: Mapped[intgr]
    # _05Цена NUMERIC(12,2),
    _05price: Mapped[numeric]
    _05price_protected: Mapped[numeric]
    clear_price: Mapped[numeric]
    # _12sum: Mapped[numeric]
    # _06Кратность_ REAL,
    _06mult: Mapped[intgr]
    _15code_optt: Mapped[str_x(256)]
    # _07Код_поставщика varchar(150),
    _07supplier_code: Mapped[str_x(20)]
    # _20ИслючитьИзПрайса varchar(50),
    _20exclude: Mapped[str_x(50)]
    # _13Градация REAL,
    _13grad: Mapped[intgr]
    # _17КодУникальности varchar(500),
    _17code_unique: Mapped[str_x(256)]
    # _18КороткоеНаименование varchar(256),
    # _18short_name: Mapped[str_x(256)]
    tnved: Mapped[str_x(150)]
    okpd2: Mapped[str_x(150)]
    ref: Mapped[str_x(256)]

class TotalPrice_1(Base):
    __tablename__ = "total_price_1"

    __table_args__ = (Index("total_price_1_15code_optt_index", "_15code_optt"),)
    #                  Index("total_price_1_07_cur_14_code_index", "_07supplier_code", "currency_s", "_14brand_filled_in"),)
                        # Index("price_1_brand_s_low_index", "brand_s_low"),
    #                   Index("price_1_id_compare_hash_index", "id_compare", postgresql_using="hash"),
    #                   Index("price_1_key1_index", "key1_s"),
    #                   Index("price_1_05_price_index", "_05price"),
    #                   Index("price_1_07_index", "_07supplier_code"),
    #                   Index("price_1_article_brand_index", "article_s", "brand_s"),
    #                   Index("price_1_article_name_index", "article_s", "name_s"),
    #                   )
    id: Mapped[uuidpk]
    # id: Mapped[intpk]
    # Ключ1_поставщика varchar(256),
    key1_s: Mapped[str_x(256)]
    # Артикул_поставщика varchar(256),
    article_s: Mapped[str_x(256)]
    # Производитель_поставщика varchar(256),
    brand_s: Mapped[str_x(256)]
    # brand_s_low: Mapped[str_x(256)]
    # Наименование_поставщика varchar(256),
    name_s: Mapped[str_x(256)]
    # Количество_поставщика REAL,
    count_s: Mapped[intgr]
    # Цена_поставщика NUMERIC(12,2),
    price_s: Mapped[numeric]
    currency_s: Mapped[str_x(50)]
    # Кратность_поставщика REAL,
    mult_s: Mapped[intgr]
    # Примечание_поставщика varchar(1000),
    notice_s: Mapped[str_x(256)]
    # _01Артикул varchar(256),
    _01article: Mapped[str_x(256)]
    _01article_comp: Mapped[str_x(256)]
    # _02Производитель varchar(256),
    _02brand: Mapped[str_x(256)]
    _14brand_filled_in: Mapped[str_x(256)]
    # _03Наименование varchar(500),
    _03name: Mapped[str_x(256)]
    # _04Количество REAL,
    _04count: Mapped[intgr]
    # _05Цена NUMERIC(12,2),
    _05price: Mapped[numeric]
    _05price_protected: Mapped[numeric]
    clear_price: Mapped[numeric]
    # _12sum: Mapped[numeric]
    # _06Кратность_ REAL,
    _06mult: Mapped[intgr]
    _15code_optt: Mapped[str_x(256)]
    # _07Код_поставщика varchar(150),
    _07supplier_code: Mapped[str_x(20)]
    # _20ИслючитьИзПрайса varchar(50),
    _20exclude: Mapped[str_x(50)]
    # _13Градация REAL,
    _13grad: Mapped[intgr]
    # _17КодУникальности varchar(500),
    _17code_unique: Mapped[str_x(256)]
    # _18КороткоеНаименование varchar(256),
    # _18short_name: Mapped[str_x(256)]
    tnved: Mapped[str_x(150)]
    okpd2: Mapped[str_x(150)]
    ref: Mapped[str_x(256)]

class Price_2(Base2):
    __tablename__ = "price_2"
    __table_args__ = (Index("price_2_09code_supl_goods_index", "_09code_supl_goods"),
                      Index("price_2_01article_14brand_filled_in_index", "_01article_comp", "_14brand_filled_in"),
                      Index("price_2_07supplier_code_14brand_filled_in_index", "_07supplier_code", "_14brand_filled_in"),
                      # Index("price_2_15code_optt_index", "_15code_optt"),
                      {"prefixes": ['UNLOGGED'],},
                      )

    id: Mapped[intpk]
    # Ключ1_поставщика varchar(256),
    key1_s: Mapped[str_x(256)]
    # Артикул_поставщика varchar(256),
    article_s: Mapped[str_x(256)]
    # Производитель_поставщика varchar(256),
    brand_s: Mapped[str_x(256)]
    # Наименование_поставщика varchar(256),
    name_s: Mapped[str_x(256)]
    # Количество_поставщика REAL,
    count_s: Mapped[intgr]
    # Цена_поставщика NUMERIC(12,2),
    price_s: Mapped[numeric]
    currency_s: Mapped[str_x(50)]
    # Кратность_поставщика REAL,
    mult_s: Mapped[intgr]
    # Примечание_поставщика varchar(1000),
    notice_s: Mapped[str_x(256)]
    # _01Артикул varchar(256),
    _01article: Mapped[str_x(256)]
    _01article_comp: Mapped[str_x(256)]
    #   _02Производитель varchar(256),
    _02brand: Mapped[str_x(256)]
    # _03Наименование varchar(500),
    _03name: Mapped[str_x(256)]
    # _04Количество REAL,
    _04count: Mapped[intgr]
    # _05Цена NUMERIC(12,2),
    _05price: Mapped[numeric]
    _05price_protected: Mapped[numeric]
    clear_price: Mapped[numeric]
    # _06Кратность_ REAL,
    _06mult: Mapped[intgr]
    # _07Код_поставщика varchar(150),
    _07supplier_code: Mapped[str_x(20)]
    # _09Код_Поставщик_Товар varchar(500),
    _09code_supl_goods: Mapped[str_x(256)]
    alternative_article: Mapped[str_x(256)]
    # _10Оригинал varchar(30),
    # _10original: Mapped[str_x(30)]
    # _13Градация REAL,
    _13grad: Mapped[intgr]
    # _14Производитель_заполнен varchar(1000),
    _14brand_filled_in: Mapped[str_x(256)]
    # _14brand_filled_in_low: Mapped[str_x(256)]
    # _15КодТутОптТорг varchar(256),
    _15code_optt: Mapped[str_x(256)]
    # _17КодУникальности varchar(500),
    _17code_unique: Mapped[str_x(256)]
    # _18КороткоеНаименование varchar(256),
    # _18short_name: Mapped[str_x(256)]
    #   _19МинЦенаПоПрайсу varchar(50),
    # _19min_price: Mapped[str_x(50)]
    # _20ИслючитьИзПрайса varchar(50),
    _20exclude: Mapped[str_x(50)]
    # Название_файла varchar(50),
    file_name: Mapped[str_x(256)]
    # Отсрочка REAL,
    delay: Mapped[real]
    # В прайс
    to_price: Mapped[intgr]
    # Продаём_для_ОС varchar(20),
    sell_for_OS: Mapped[str_x(20)]
    # Наценка_для_ОС REAL,
    # markup_os: Mapped[real]
    # Макс_снижение_от_базовой_цены REAL,
    # max_decline: Mapped[real]
    # Наценка_на_праздники_1_02 REAL,
    markup_holidays: Mapped[real]
    # Наценка_Р REAL,
    markup_R: Mapped[real]
    # Мин_наценка REAL,
    min_markup: Mapped[real]
    # Мин опт наценка
    min_wholesale_markup: Mapped[real]
    # Наценка_на_оптовые_товары REAL,
    markup_wh_goods: Mapped[real]
    # Шаг_градаци REAL,
    grad_step: Mapped[real]
    # Шаг_опт REAL,
    wh_step: Mapped[real]
    # Разрешения_ПП varchar(3000),
    access_pp: Mapped[str_x(500)]
    # Процент_Отгрузки REAL,
    unload_percent: Mapped[real]
    # УбратьЗП varchar(3000),
    # put_away_zp: Mapped[str_x(500)]
    # Предложений_опт REAL,
    offers_wh: Mapped[intgr] = mapped_column(Integer, default=0)
    # ЦенаБ NUMERIC(12,2),
    price_b: Mapped[numeric]
    # Низкая_цена NUMERIC(12,2),
    # low_price: Mapped[numeric]
    # Кол_во REAL,
    count: Mapped[intgr]
    # Наценка_ПБ REAL,
    markup_pb: Mapped[real]
    # Код_ПБ_П varchar,
    # code_pb_p: Mapped[str_x(500)]
    # _06Кратность REAL,
    _06mult_new: Mapped[intgr]
    # Кратность_меньше varchar(25),
    mult_less: Mapped[str_x(20)]
    # _05Цена_плюс NUMERIC(12,2),
    _05price_plus: Mapped[numeric]
    # ШтР integer DEFAULT 0,
    # reserve_count: Mapped[intgr]
    # Количество_закупок REAL,
    buy_count: Mapped[real]
    #   ЦенаМин numeric(12,2),
    min_price: Mapped[numeric]
    #   ЦенаМинПоставщик varchar(20)
    min_supplier: Mapped[str_x(20)]
    tnved: Mapped[str_x(150)]
    okpd2: Mapped[str_x(150)]
    ref: Mapped[str_x(256)]

class Price_2_2(Base2_1):
    __tablename__ = "price_2_2"
    __table_args__ = (Index("price_2_2_09code_supl_goods_index", "_09code_supl_goods"),
                      Index("price_2_2_01article_14brand_filled_in_index", "_01article_comp", "_14brand_filled_in"),
                      Index("price_2_2_07supplier_code_14brand_filled_in_index", "_07supplier_code", "_14brand_filled_in"),
                      #Index("price_2_2_15code_optt_index", "_15code_optt"),
                      {"prefixes": ['UNLOGGED'],},
                      )

    id: Mapped[intpk]
    # Ключ1_поставщика varchar(256),
    key1_s: Mapped[str_x(256)]
    # Артикул_поставщика varchar(256),
    article_s: Mapped[str_x(256)]
    # Производитель_поставщика varchar(256),
    brand_s: Mapped[str_x(256)]
    # Наименование_поставщика varchar(256),
    name_s: Mapped[str_x(256)]
    # Количество_поставщика REAL,
    count_s: Mapped[intgr]
    # Цена_поставщика NUMERIC(12,2),
    price_s: Mapped[numeric]
    currency_s: Mapped[str_x(50)]
    # Кратность_поставщика REAL,
    mult_s: Mapped[intgr]
    # Примечание_поставщика varchar(1000),
    notice_s: Mapped[str_x(256)]
    # _01Артикул varchar(256),
    _01article: Mapped[str_x(256)]
    _01article_comp: Mapped[str_x(256)]
    #   _02Производитель varchar(256),
    _02brand: Mapped[str_x(256)]
    # _03Наименование varchar(500),
    _03name: Mapped[str_x(256)]
    # _04Количество REAL,
    _04count: Mapped[intgr]
    # _05Цена NUMERIC(12,2),
    _05price: Mapped[numeric]
    _05price_protected: Mapped[numeric]
    clear_price: Mapped[numeric]
    # _06Кратность_ REAL,
    _06mult: Mapped[intgr]
    # _07Код_поставщика varchar(150),
    _07supplier_code: Mapped[str_x(20)]
    # _09Код_Поставщик_Товар varchar(500),
    _09code_supl_goods: Mapped[str_x(256)]
    alternative_article: Mapped[str_x(256)]
    # _10Оригинал varchar(30),
    # _10original: Mapped[str_x(30)]
    # _13Градация REAL,
    _13grad: Mapped[intgr]
    # _14Производитель_заполнен varchar(1000),
    _14brand_filled_in: Mapped[str_x(256)]
    # _14brand_filled_in_low: Mapped[str_x(256)]
    # _15КодТутОптТорг varchar(256),
    _15code_optt: Mapped[str_x(256)]
    # _17КодУникальности varchar(500),
    _17code_unique: Mapped[str_x(256)]
    # _18КороткоеНаименование varchar(256),
    # _18short_name: Mapped[str_x(256)]
    #   _19МинЦенаПоПрайсу varchar(50),
    # _19min_price: Mapped[str_x(50)]
    # _20ИслючитьИзПрайса varchar(50),
    _20exclude: Mapped[str_x(50)]
    # Название_файла varchar(50),
    file_name: Mapped[str_x(256)]
    # Отсрочка REAL,
    delay: Mapped[real]
    # В прайс
    to_price: Mapped[intgr]
    # Продаём_для_ОС varchar(20),
    sell_for_OS: Mapped[str_x(20)]
    # Наценка_для_ОС REAL,
    # markup_os: Mapped[real]
    # Макс_снижение_от_базовой_цены REAL,
    # max_decline: Mapped[real]
    # Наценка_на_праздники_1_02 REAL,
    markup_holidays: Mapped[real]
    # Наценка_Р REAL,
    markup_R: Mapped[real]
    # Мин_наценка REAL,
    min_markup: Mapped[real]
    # Мин опт наценка
    min_wholesale_markup: Mapped[real]
    # Наценка_на_оптовые_товары REAL,
    markup_wh_goods: Mapped[real]
    # Шаг_градаци REAL,
    grad_step: Mapped[real]
    # Шаг_опт REAL,
    wh_step: Mapped[real]
    # Разрешения_ПП varchar(3000),
    access_pp: Mapped[str_x(500)]
    # Процент_Отгрузки REAL,
    unload_percent: Mapped[real]
    # УбратьЗП varchar(3000),
    # put_away_zp: Mapped[str_x(500)]
    # Предложений_опт REAL,
    offers_wh: Mapped[intgr] = mapped_column(Integer, default=0)
    # ЦенаБ NUMERIC(12,2),
    price_b: Mapped[numeric]
    # Низкая_цена NUMERIC(12,2),
    # low_price: Mapped[numeric]
    # Кол_во REAL,
    count: Mapped[intgr]
    # Наценка_ПБ REAL,
    markup_pb: Mapped[real]
    # Код_ПБ_П varchar,
    # code_pb_p: Mapped[str_x(500)]
    # _06Кратность REAL,
    _06mult_new: Mapped[intgr]
    # Кратность_меньше varchar(25),
    mult_less: Mapped[str_x(20)]
    # _05Цена_плюс NUMERIC(12,2),
    _05price_plus: Mapped[numeric]
    # ШтР integer DEFAULT 0,
    # reserve_count: Mapped[intgr]
    # Количество_закупок REAL,
    buy_count: Mapped[real]
    #   ЦенаМин numeric(12,2),
    min_price: Mapped[numeric]
    #   ЦенаМинПоставщик varchar(20)
    min_supplier: Mapped[str_x(20)]
    tnved: Mapped[str_x(150)]
    okpd2: Mapped[str_x(150)]
    ref: Mapped[str_x(256)]

class TotalPrice_2(Base):
    __tablename__ = "total_price_2"
    __table_args__ = (Index("total_price_2_15code_optt_index", "_15code_optt"),)
    #                   Index("total_price_2_09code_supl_goods_index", "_09code_supl_goods"),
    #                   Index("total_price_2_15code_optt_index", "_15code_optt"),
    #                   Index("total_price_2_07supplier_code_index", "_07supplier_code"),
    #                   Index("total_price_2_07_14_code_index", "_07supplier_code", "_14brand_filled_in"),
    #                   # Index("total_price_2_07_cur_14_code_index", "_07supplier_code", "currency_s", "_14brand_filled_in"),
    #                   )
    #                   Index("price_2_01article_14brand_filled_in_index", "_01article", "_14brand_filled_in"),
    #                   Index("price_2_07supplier_code_14brand_filled_in_low_index", "_07supplier_code", "_14brand_filled_in_low"),
    #                   Index("price_2_15code_optt_index", "_15code_optt"),)

    id: Mapped[uuidpk]
    # Ключ1_поставщика varchar(256),
    key1_s: Mapped[str_x(256)]
    # Артикул_поставщика varchar(256),
    article_s: Mapped[str_x(256)]
    # Производитель_поставщика varchar(256),
    brand_s: Mapped[str_x(256)]
    # Наименование_поставщика varchar(256),
    name_s: Mapped[str_x(256)]
    # Количество_поставщика REAL,
    count_s: Mapped[intgr]
    # Цена_поставщика NUMERIC(12,2),
    price_s: Mapped[numeric]
    currency_s: Mapped[str_x(50)]
    # Кратность_поставщика REAL,
    mult_s: Mapped[intgr]
    # Примечание_поставщика varchar(1000),
    notice_s: Mapped[str_x(256)]
    # _01Артикул varchar(256),
    _01article: Mapped[str_x(256)]
    _01article_comp: Mapped[str_x(256)]
    #   _02Производитель varchar(256),
    _02brand: Mapped[str_x(256)]
    # _03Наименование varchar(500),
    _03name: Mapped[str_x(256)]
    # _04Количество REAL,
    _04count: Mapped[intgr]
    # _05Цена NUMERIC(12,2),
    _05price: Mapped[numeric]
    _05price_protected: Mapped[numeric]
    clear_price: Mapped[numeric]
    # _06Кратность_ REAL,
    _06mult: Mapped[intgr]
    # _07Код_поставщика varchar(150),
    _07supplier_code: Mapped[str_x(20)]
    # _09Код_Поставщик_Товар varchar(500),
    _09code_supl_goods: Mapped[str_x(256)]
    alternative_article: Mapped[str_x(256)]
    # _10Оригинал varchar(30),
    # _10original: Mapped[str_x(30)]
    # _13Градация REAL,
    _13grad: Mapped[intgr]
    # _14Производитель_заполнен varchar(1000),
    _14brand_filled_in: Mapped[str_x(256)]
    # _14brand_filled_in_low: Mapped[str_x(256)]
    # _15КодТутОптТорг varchar(256),
    _15code_optt: Mapped[str_x(256)]
    # _17КодУникальности varchar(500),
    _17code_unique: Mapped[str_x(256)]
    # _18КороткоеНаименование varchar(256),
    # _18short_name: Mapped[str_x(256)]
    #   _19МинЦенаПоПрайсу varchar(50),
    # _19min_price: Mapped[str_x(50)]
    # _20ИслючитьИзПрайса varchar(50),
    _20exclude: Mapped[str_x(50)]
    # Название_файла varchar(50),
    # file_name: Mapped[str_x(256)]
    # Отсрочка REAL,
    delay: Mapped[real]
    # В прайс
    to_price: Mapped[intgr]
    # Продаём_для_ОС varchar(20),
    sell_for_OS: Mapped[str_x(20)]
    # Наценка_для_ОС REAL,
    # markup_os: Mapped[real]
    # Макс_снижение_от_базовой_цены REAL,
    # max_decline: Mapped[real]
    # Наценка_на_праздники_1_02 REAL,
    markup_holidays: Mapped[real]
    # Наценка_Р REAL,
    markup_R: Mapped[real]
    # Мин_наценка REAL,
    min_markup: Mapped[real]
    # Мин опт наценка
    min_wholesale_markup: Mapped[real]
    # Наценка_на_оптовые_товары REAL,
    markup_wh_goods: Mapped[real]
    # Шаг_градаци REAL,
    grad_step: Mapped[real]
    # Шаг_опт REAL,
    wh_step: Mapped[real]
    # Разрешения_ПП varchar(3000),
    access_pp: Mapped[str_x(500)]
    # Процент_Отгрузки REAL,
    unload_percent: Mapped[real]
    # УбратьЗП varchar(3000),
    # put_away_zp: Mapped[str_x(500)]
    # Предложений_опт REAL,
    offers_wh: Mapped[intgr]
    # ЦенаБ NUMERIC(12,2),
    price_b: Mapped[numeric]
    # Низкая_цена NUMERIC(12,2),
    # low_price: Mapped[numeric]
    # Кол_во REAL,
    count: Mapped[intgr]
    # Наценка_ПБ REAL,
    markup_pb: Mapped[real]
    # Код_ПБ_П varchar,
    # code_pb_p: Mapped[str_x(500)]
    # _06Кратность REAL,
    _06mult_new: Mapped[intgr]
    # Кратность_меньше varchar(25),
    mult_less: Mapped[str_x(20)]
    # _05Цена_плюс NUMERIC(12,2),
    _05price_plus: Mapped[numeric]
    # ШтР integer DEFAULT 0,
    # reserve_count: Mapped[intgr]
    # Количество_закупок REAL,
    buy_count: Mapped[real]
    #   ЦенаМин numeric(12,2),
    min_price: Mapped[numeric]
    #   ЦенаМинПоставщик varchar(20)
    min_supplier: Mapped[str_x(20)]
    tnved: Mapped[str_x(150)]
    okpd2: Mapped[str_x(150)]
    ref: Mapped[str_x(256)]

class Data07(Base):
    __tablename__ = "data07"

    id: Mapped[intpk]
    # Работаем varchar(20),
    works: Mapped[str_x(20)]
    # Период_обновления_не_более REAL,
    update_time: Mapped[real]
    # Настройка varchar(50),
    setting: Mapped[str_x(50)]
    # В прайс
    to_price: Mapped[intgr]
    # Отсрочка REAL,
    delay: Mapped[real]
    # Продаём_для_ОС varchar(20) DEFAULT null,
    sell_os: Mapped[str_x(20)]
    # Наценка_для_ОС REAL,
    # markup_os: Mapped[real]
    # Макс_снижение_от_базовой_цены REAL,
    # max_decline: Mapped[real]
    # Наценка_на_праздники_1_02 REAL,
    markup_holidays: Mapped[real]
    # Наценка_Р REAL,
    markup_R: Mapped[real]
    # Мин_наценка REAL,
    min_markup: Mapped[real]
    # Мин опт наценка
    min_wholesale_markup: Mapped[real]
    # Наценка_на_оптовые_товары REAL,
    markup_wholesale: Mapped[real]
    # Шаг_градаци REAL,
    grad_step: Mapped[real]
    # Шаг_опт REAL DEFAULT 0,
    wholesale_step: Mapped[real]
    # Разрешения_ПП varchar(3000),
    access_pp: Mapped[str_x(500)]
    # Процент_Отгрузки REAL
    unload_percent: Mapped[real]
#
class Data07_14(Base):
    __tablename__ = "data07_14"
    __table_args__ = (Index("data07_14_setting_correct_index", "setting", "correct"),)

    # id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, server_default=text("gen_random_uuid()"))
    id: Mapped[intpk]
    # Работаем varchar(20),
    works: Mapped[str_x(20)]
    # Период_обновления_не_более REAL,
    update_time: Mapped[real]
    # Настройка varchar(100),
    setting: Mapped[str_x(50)]
    # Макс_снижение_от_базовой_цены REAL,
    # max_decline: Mapped[real]
    # Правильное varchar(256),
    correct: Mapped[str_x(256)]
    # correct_low: Mapped[str_x(256)]
    # Наценка_ПБ REAL,
    markup_pb: Mapped[real]
    # Код_ПБ_П varchar)
    code_pb_p: Mapped[str_x(500)]
#
class Data15(Base):
    __tablename__ = "data15"
    id: Mapped[intpk]
    # _15 varchar(300),
    code_15: Mapped[str_x(500)]
    # Предложений_опт REAL,
    offers_wholesale: Mapped[intgr]
    # ЦенаБ REAL
    price_b: Mapped[numeric]
#
class Data09(Base):
    __tablename__ = "data09"
    __table_args__ = (Index("data09_code_09_index", "code_09"),)

    id: Mapped[intpk]
    # УбратьЗП varchar(3000),
    # put_away_zp: Mapped[str_x(500)]
    # ШтР REAL DEFAULT NULL,
    reserve_count: Mapped[intgr]
    # _09 varchar(300)
    code_09: Mapped[str_x(300)]
    # reason: Mapped[str_x(50)]
#
class Buy_for_OS(Base):
    __tablename__ = "buy_for_os"
    __table_args__ = (Index("buy_for_os_article_producer_index", "article_producer"),)

    id: Mapped[intpk]
    # Количество_закупок REAL,
    buy_count: Mapped[intgr]
    # АртикулПроизводитель varchar(300)
    article_producer: Mapped[str_x(300)]
#
# class Reserve(Base):
#     __tablename__ = "reserve"
#     __table_args__ = (Index("reserve_code_09_index", "code_09"),)
#
#     id: Mapped[intpk]
#     # _09 varchar(300)
#     code_09: Mapped[str_x(300)]
#     # ШтР REAL DEFAULT NULL,
#     reserve_count: Mapped[intgr]
#     # _07 (price_code) varchar(20)
#     code_07: Mapped[str_x(20)]

# class SaleDK(Base):
#     __tablename__ = "sale_dk"
#
#     id: Mapped[intpk]
#     price_code: Mapped[str_x(20)]
#     agr: Mapped[str_x(100)]
#     val: Mapped[str_x(100)]

# class Brands_3(Base):
#     __tablename__ = "brands_3"
#     # __table_args__ = (Index("brands_3_correct_index", "correct"),)
#
#     id: Mapped[intpk]
#     correct: Mapped[str_x(256)]
#     zp_brands_setting: Mapped[str_x(100)]
#     brand: Mapped[str_x(256)]
#     short_name: Mapped[str_x(20)]

class BuyersForm(Base):
    __tablename__ = "buyers_form"
    # __table_args__ = (Index("reserve_code_09_index", "code_09"),)

    id: Mapped[intpk]
    # Наименование
    name: Mapped[str_x(150)]
    # Наименование2
    name2: Mapped[str_x(150)]
    # Код покупателя
    buyer_code: Mapped[str_x(10)]
    # Имя прайса
    price_name: Mapped[str_x(150)]
    # Имя файла
    file_name: Mapped[str_x(150)]
    # Расширение файла
    file_extension: Mapped[str_x(20)]
    # Код прайса покупателя
    buyer_price_code: Mapped[str_x(20)]
    # Основной прайс
    main_price: Mapped[str_x(200)]
    # Настройка ЗП и Брендов
    zp_brands_setting: Mapped[str_x(30)]
    # Включен?
    included: Mapped[str_x(20)]
    # Срок
    period: Mapped[intgr]
    # УС по требованиям покупателя
    us_buyer_req: Mapped[real]
    # УС текущий
    us_current: Mapped[real]
    # УС была
    us_was: Mapped[real]
    # УС Изменения
    us_change: Mapped[real]
    # Уровень сервиса не ниже
    us_above: Mapped[real]
    # Установить УС
    # us_set: Mapped[real]
    # Динамика ВП
    # vp_dynamic: Mapped[real]
    # Динамика Вал
    # val_dynamic: Mapped[real]
    # Д Вал была
    # d_val_was: Mapped[real]
    # Д изменения
    # d_change: Mapped[real]
    # Доп наценка рост
    # rise_markup: Mapped[real]
    # Доп наценка
    markup: Mapped[real]
    # Издержки
    # costs: Mapped[real]
    # Итоговая наценка
    # final_markup: Mapped[real]
    # Наценка покупателя опт
    # markup_buyer_wh: Mapped[real]
    # Прохождение наименования
    name_check: Mapped[str_x(20)]
    # Короткое наименование
    # short_name: Mapped[str_x(20)]
    # Отсрочка дней
    delay: Mapped[intgr]
    # КБ цены
    # kb_price: Mapped[real]
    # Проценты за период
    percent: Mapped[real]
    base_price_tolerance_pct: Mapped[real]
    # Максимум строк
    max_rows: Mapped[intgr]
    # Максимальный рост
    max_rise: Mapped[real]
    # Максимальное снижение
    max_fall: Mapped[real]
    # Наценка качество приёма товара
    quality_markup: Mapped[real]
    # Продаём для К.ОС
    sell_for_kos: Mapped[str_x(20)]
    # Наценка для К.ОС
    # kos_markup: Mapped[real]
    # Адрес для прайсов
    emails: Mapped[str_x(300)]
    # Страница для прайсов
    price_site: Mapped[str_x(300)]
    # Логин
    login: Mapped[str_x(256)]
    # Пароль
    password: Mapped[str_x(256)]
    # Выбор на сайте
    choose_on_site: Mapped[str_x(500)]
    # Дни отправки
    send_days: Mapped[str_x(150)]
    # Время 1
    time1: Mapped[str_x(20)]
    # Время 2
    time2: Mapped[str_x(20)]
    # Время 3
    time3: Mapped[str_x(20)]
    # Время 4
    time4: Mapped[str_x(20)]
    # Время 5
    time5: Mapped[str_x(20)]
    # Время 6
    time6: Mapped[str_x(20)]
    for_send: Mapped[str_x(10)]
    col_1: Mapped[str_x(50)]
    col_2: Mapped[str_x(50)]
    col_3: Mapped[str_x(50)]
    col_4: Mapped[str_x(50)]
    col_5: Mapped[str_x(50)]
    col_6: Mapped[str_x(50)]
    col_7: Mapped[str_x(50)]
    col_8: Mapped[str_x(50)]
    col_9: Mapped[str_x(50)]
    col_10: Mapped[str_x(50)]


class PriceException(Base):
    __tablename__ = "price_exception"

    id: Mapped[intpk]
    price_code: Mapped[str_x(20)]
    condition: Mapped[str_x(50)]
    find: Mapped[str_x(150)]
    text: Mapped[str_x(300)]
    deny: Mapped[str_x(500)]
    extra: Mapped[str_x(150)]


class FinalPrice(Base3):
    __tablename__ = "final_price"
    __table_args__ = (#Index("final_price_15code_optt_index", "_15code_optt"),
                      Index("final_price_art_brand_index", "art_brand"),
                    #   Index("final_price_art_brand_07_index", "art_brand_07"),
                      Index("final_price_01_14_index", "_01article", "_14brand_filled_in"),
                      # Index("final_price_07_14_index", "_07supplier_code", "_14brand_filled_in"),
                      {"prefixes": ['UNLOGGED'], }, # ["TEMPORARY"],
                      )


    id: Mapped[intpk]
    # Ключ1_поставщика varchar(256),
    key1_s: Mapped[str_x(256)]
    # Артикул_поставщика varchar(256),
    article_s: Mapped[str_x(256)]
    # Производитель_поставщика varchar(256),
    brand_s: Mapped[str_x(256)]
    # Наименование_поставщика varchar(256),
    name_s: Mapped[str_x(256)]
    # Количество_поставщика REAL,
    count_s: Mapped[intgr]
    # Цена_поставщика NUMERIC(12,2),
    price_s: Mapped[numeric]
    currency_s: Mapped[str_x(50)]
    # Кратность_поставщика REAL,
    mult_s: Mapped[intgr]
    # Примечание_поставщика varchar(1000),
    notice_s: Mapped[str_x(256)]
    # _01Артикул varchar(256),
    _01article: Mapped[str_x(256)]
    # _01article_comp: Mapped[str_x(256)]
    _01article_comp: Mapped[str_x(256)]
    _02brand: Mapped[str_x(256)]
    brand: Mapped[str_x(256)]
    # _03Наименование varchar(500),
    _03name: Mapped[str_x(786)]  # 256 * 3 (_03name + _01article + brand)
    _03name_old: Mapped[str_x(256)]
    # _04Количество REAL,
    _04count: Mapped[intgr]
    # _05Цена NUMERIC(12,2),
    _05price: Mapped[numeric]
    # _05price_protected: Mapped[numeric]
    clear_price: Mapped[numeric]
    # _05Цена_плюс NUMERIC(12,2),
    _05price_plus: Mapped[numeric]
    # _06Кратность REAL,
    # _06mult: Mapped[intgr]
    _06mult_new: Mapped[intgr]
    # _07Код_поставщика varchar(150),
    _07supplier_code: Mapped[str_x(20)]
    _09code_supl_goods: Mapped[str_x(256)]
    alternative_article: Mapped[str_x(256)]
    # _13Градация REAL,
    _13grad: Mapped[intgr]
    # _14Производитель_заполнен varchar(1000),
    _14brand_filled_in: Mapped[str_x(256)]
    # _15КодТутОптТорг varchar(256),
    _15code_optt: Mapped[str_x(256)]
    art_brand: Mapped[str_x(512)]
    # art_brand_07: Mapped[str_x(516)]
    # _17КодУникальности varchar(500),
    _17code_unique: Mapped[str_x(256)]
    # _18КороткоеНаименование varchar(256),
    # _18short_name: Mapped[str_x(256)]
    # Отсрочка REAL,
    delay: Mapped[real]
    # Продаём_для_ОС varchar(20),
    sell_for_OS: Mapped[str_x(20)]
    # Наценка_для_ОС REAL,
    # markup_os: Mapped[real]
    # Наценка_Р REAL,
    markup_R: Mapped[real]
    # Наценка_ПБ REAL,
    markup_pb: Mapped[real]
    # Мин_наценка REAL,
    min_markup: Mapped[real]
    # Мин опт наценка
    min_wholesale_markup: Mapped[real]
    # Шаг_градаци REAL,
    grad_step: Mapped[real]
    # Шаг_опт REAL,
    wh_step: Mapped[real]
    # Разрешения_ПП varchar(3000),
    access_pp: Mapped[str_x(500)]
    # УбратьЗП varchar(3000),
    # put_away_zp: Mapped[str_x(500)]
    # Предложений_опт REAL,
    offers_wh: Mapped[intgr]
    # ЦенаБ NUMERIC(12,2),
    price_b: Mapped[numeric]
    # Кол_во REAL,
    count_old: Mapped[intgr]
    count: Mapped[intgr]
    # Цена NUMERIC(12,2),
    price: Mapped[numeric]
    # Код_ПБ_П varchar,
    # code_pb_p: Mapped[str_x(500)]
    # Кратность_меньше varchar(25),
    mult_less: Mapped[str_x(20)]
    # Количество_закупок REAL,
    buy_count: Mapped[real]
    # Процент_Отгрузки REAL,
    unload_percent: Mapped[real]
    #   ЦенаМин numeric(12,2),
    min_price: Mapped[numeric]
    # В прайс
    to_price: Mapped[intgr]
    # БазоваяНаценка
    base_markup: Mapped[real]
    # МножительПокупателя
    buyer_mult: Mapped[real]
    # ЦенаСНаценкой
    price_with_markup: Mapped[numeric]
    # ЦенаР
    price_r: Mapped[numeric]
    # ОбычнаяЦена
    default_price: Mapped[numeric]
    # Превышение базовой цены
    over_base_price: Mapped[bool] = mapped_column(Boolean, default=False)
    # рейтинг
    # rating: Mapped[real]
    floor_markup_pct: Mapped[real]
    direct_supplier_customer_markup_pct: Mapped[real]
    opt_starting_markup_pct: Mapped[real]
    opt_grad_step_pct: Mapped[real]
    unique_starting_markup_pct: Mapped[real]
    unique_grad_step_pct: Mapped[real]
    supplier_update_time: Mapped[datetime.datetime] = mapped_column(nullable=True)
    customer_brand_alias: Mapped[str_x(256)]
    customer_period_markup_pct: Mapped[real]
    supplier_customer_sales_share_pct: Mapped[real]
    customer_min_markup_pct: Mapped[real]
    tnved: Mapped[str_x(150)]
    okpd2: Mapped[str_x(150)]
    ref: Mapped[str_x(256)]
    price_formula: Mapped[String] = mapped_column(String(50), nullable=True, default='')

class FinalPrice_1(Base3_1):
    __tablename__ = "final_price_1"
    __table_args__ = (#Index("final_price_15code_optt_index", "_15code_optt"),
                      Index("final_price_art_brand_index_1", "art_brand"),
                    #   Index("final_price_art_brand_07_index_1", "art_brand_07"),
                      Index("final_price_01_14_index_1", "_01article", "_14brand_filled_in"),
                      # Index("final_price_07_14_index", "_07supplier_code", "_14brand_filled_in"),
                      {"prefixes": ['UNLOGGED'], }, # ["TEMPORARY"],
                      )


    id: Mapped[intpk]
    # Ключ1_поставщика varchar(256),
    key1_s: Mapped[str_x(256)]
    # Артикул_поставщика varchar(256),
    article_s: Mapped[str_x(256)]
    # Производитель_поставщика varchar(256),
    brand_s: Mapped[str_x(256)]
    # Наименование_поставщика varchar(256),
    name_s: Mapped[str_x(256)]
    # Количество_поставщика REAL,
    count_s: Mapped[intgr]
    # Цена_поставщика NUMERIC(12,2),
    price_s: Mapped[numeric]
    currency_s: Mapped[str_x(50)]
    # Кратность_поставщика REAL,
    mult_s: Mapped[intgr]
    # Примечание_поставщика varchar(1000),
    notice_s: Mapped[str_x(256)]
    # _01Артикул varchar(256),
    _01article: Mapped[str_x(256)]
    # _01article_comp: Mapped[str_x(256)]
    _01article_comp: Mapped[str_x(256)]
    _02brand: Mapped[str_x(256)]
    brand: Mapped[str_x(256)]
    # _03Наименование varchar(500),
    _03name: Mapped[str_x(786)]  # 256 * 3 (_03name + _01article + brand)
    _03name_old: Mapped[str_x(256)]
    # _04Количество REAL,
    _04count: Mapped[intgr]
    # _05Цена NUMERIC(12,2),
    _05price: Mapped[numeric]
    # _05price_protected: Mapped[numeric]
    clear_price: Mapped[numeric]
    # _05Цена_плюс NUMERIC(12,2),
    _05price_plus: Mapped[numeric]
    # _06Кратность REAL,
    # _06mult: Mapped[intgr]
    _06mult_new: Mapped[intgr]
    # _07Код_поставщика varchar(150),
    _07supplier_code: Mapped[str_x(20)]
    _09code_supl_goods: Mapped[str_x(256)]
    alternative_article: Mapped[str_x(256)]
    # _13Градация REAL,
    _13grad: Mapped[intgr]
    # _14Производитель_заполнен varchar(1000),
    _14brand_filled_in: Mapped[str_x(256)]
    # _15КодТутОптТорг varchar(256),
    _15code_optt: Mapped[str_x(256)]
    art_brand: Mapped[str_x(512)]
    # art_brand_07: Mapped[str_x(516)]
    # _17КодУникальности varchar(500),
    _17code_unique: Mapped[str_x(256)]
    # _18КороткоеНаименование varchar(256),
    # _18short_name: Mapped[str_x(256)]
    # Отсрочка REAL,
    delay: Mapped[real]
    # Продаём_для_ОС varchar(20),
    sell_for_OS: Mapped[str_x(20)]
    # Наценка_для_ОС REAL,
    # markup_os: Mapped[real]
    # Наценка_Р REAL,
    markup_R: Mapped[real]
    # Наценка_ПБ REAL,
    markup_pb: Mapped[real]
    # Мин_наценка REAL,
    min_markup: Mapped[real]
    # Мин опт наценка
    min_wholesale_markup: Mapped[real]
    # Шаг_градаци REAL,
    grad_step: Mapped[real]
    # Шаг_опт REAL,
    wh_step: Mapped[real]
    # Разрешения_ПП varchar(3000),
    access_pp: Mapped[str_x(500)]
    # УбратьЗП varchar(3000),
    # put_away_zp: Mapped[str_x(500)]
    # Предложений_опт REAL,
    offers_wh: Mapped[intgr]
    # ЦенаБ NUMERIC(12,2),
    price_b: Mapped[numeric]
    # Кол_во REAL,
    count_old: Mapped[intgr]
    count: Mapped[intgr]
    # Цена NUMERIC(12,2),
    price: Mapped[numeric]
    # Код_ПБ_П varchar,
    # code_pb_p: Mapped[str_x(500)]
    # Кратность_меньше varchar(25),
    mult_less: Mapped[str_x(20)]
    # Количество_закупок REAL,
    buy_count: Mapped[real]
    # Процент_Отгрузки REAL,
    unload_percent: Mapped[real]
    #   ЦенаМин numeric(12,2),
    min_price: Mapped[numeric]
    # В прайс
    to_price: Mapped[intgr]
    # БазоваяНаценка
    base_markup: Mapped[real]
    # МножительПокупателя
    buyer_mult: Mapped[real]
    # ЦенаСНаценкой
    price_with_markup: Mapped[numeric]
    # ЦенаР
    price_r: Mapped[numeric]
    # ОбычнаяЦена
    default_price: Mapped[numeric]
    # Превышение базовой цены
    over_base_price: Mapped[bool] = mapped_column(Boolean, default=False)
    # рейтинг
    # rating: Mapped[real]
    floor_markup_pct: Mapped[real]
    direct_supplier_customer_markup_pct: Mapped[real]
    opt_starting_markup_pct: Mapped[real]
    opt_grad_step_pct: Mapped[real]
    unique_starting_markup_pct: Mapped[real]
    unique_grad_step_pct: Mapped[real]
    supplier_update_time: Mapped[datetime.datetime] = mapped_column(nullable=True)
    customer_brand_alias: Mapped[str_x(256)]
    customer_period_markup_pct: Mapped[real]
    supplier_customer_sales_share_pct: Mapped[real]
    customer_min_markup_pct: Mapped[real]
    tnved: Mapped[str_x(150)]
    okpd2: Mapped[str_x(150)]
    ref: Mapped[str_x(256)]
    price_formula: Mapped[str_x(50)] = mapped_column(String(50), nullable=True, default='')


class FinalPriceHistory(Base):
    __tablename__ = "final_price_history"
    # __table_args__ = (Index("final_price_history_price_code_15_index", "price_code", "_15code_optt"),)
    __table_args__ = ({'postgresql_partition_by': 'RANGE (send_time)'},)

    id: Mapped[uuidpk]
    # info_id: Mapped[intgr]
    price_code: Mapped[str_x(20)]
    # Ключ1_поставщика varchar(256),
    key1_s: Mapped[str_x(256)]
    # Артикул_поставщика varchar(256),
    article_s: Mapped[str_x(256)]
    # Производитель_поставщика varchar(256),
    brand_s: Mapped[str_x(256)]
    # Наименование_поставщика varchar(256),
    name_s: Mapped[str_x(256)]
    # Количество_поставщика REAL,
    count_s: Mapped[intgr]
    # Цена_поставщика NUMERIC(12,2),
    price_s: Mapped[numeric]
    currency_s: Mapped[str_x(50)]
    # Кратность_поставщика REAL,
    mult_s: Mapped[intgr]
    # Примечание_поставщика varchar(1000),
    notice_s: Mapped[str_x(256)]
    # _01Артикул varchar(256),
    _01article: Mapped[str_x(256)]
    # _01article_comp: Mapped[str_x(256)]
    _01article_comp: Mapped[str_x(256)]
    _02brand: Mapped[str_x(256)]
    brand: Mapped[str_x(256)]
    # _03Наименование varchar(500),
    _03name: Mapped[str_x(786)]
    _03name_old: Mapped[str_x(256)]
    # _04Количество REAL,
    _04count: Mapped[intgr]
    # _05Цена NUMERIC(12,2),
    _05price: Mapped[numeric]
    # _05price_protected: Mapped[numeric]
    # clear_price: Mapped[numeric]
    # _05Цена_плюс NUMERIC(12,2),
    _05price_plus: Mapped[numeric]
    # _06Кратность REAL,
    _06mult_new: Mapped[intgr]
    # _07Код_поставщика varchar(150),
    _07supplier_code: Mapped[str_x(20)]
    alternative_article: Mapped[str_x(256)]
    # _14Производитель_заполнен varchar(1000),
    _14brand_filled_in: Mapped[str_x(256)]
    # _15КодТутОптТорг varchar(256),
    _15code_optt: Mapped[str_x(256)]
    # _17КодУникальности varchar(500),
    _17code_unique: Mapped[str_x(256)]
    # Кол_во REAL,
    count: Mapped[intgr]
    count_old: Mapped[intgr]
    # Цена NUMERIC(12,2),
    price: Mapped[numeric]
    tnved: Mapped[str_x(150)]
    okpd2: Mapped[str_x(150)]
    ref: Mapped[str_x(256)]
    price_formula: Mapped[str_x(50)]
    supplier_update_time: Mapped[datetime.datetime] = mapped_column(nullable=True)
    send_time: Mapped[datetime.datetime] = mapped_column(nullable=True, primary_key=True)

class FinalPriceHistoryDel(Base):
    __tablename__ = "final_price_history_del"
    # __table_args__ = (Index("final_price_history_price_code_15_index", "price_code", "_15code_optt"),)
    __table_args__ = ({'postgresql_partition_by': 'RANGE (send_time)'},)

    id: Mapped[uuidpk]
    # info_id: Mapped[intgr]
    price_code: Mapped[str_x(20)]
    # Ключ1_поставщика varchar(256),
    key1_s: Mapped[str_x(256)]
    # Артикул_поставщика varchar(256),
    article_s: Mapped[str_x(256)]
    # Производитель_поставщика varchar(256),
    brand_s: Mapped[str_x(256)]
    # Наименование_поставщика varchar(256),
    name_s: Mapped[str_x(256)]
    # Количество_поставщика REAL,
    count_s: Mapped[intgr]
    # Цена_поставщика NUMERIC(12,2),
    price_s: Mapped[numeric]
    currency_s: Mapped[str_x(50)]
    # Кратность_поставщика REAL,
    mult_s: Mapped[intgr]
    # Примечание_поставщика varchar(1000),
    notice_s: Mapped[str_x(256)]
    # _01Артикул varchar(256),
    _01article: Mapped[str_x(256)]
    # _01article_comp: Mapped[str_x(256)]
    _01article_comp: Mapped[str_x(256)]
    _02brand: Mapped[str_x(256)]
    brand: Mapped[str_x(256)]
    # _03Наименование varchar(500),
    _03name: Mapped[str_x(786)]
    _03name_old: Mapped[str_x(256)]
    # _04Количество REAL,
    _04count: Mapped[intgr]
    # _05Цена NUMERIC(12,2),
    _05price: Mapped[numeric]
    # _05price_protected: Mapped[numeric]
    # clear_price: Mapped[numeric]
    # _05Цена_плюс NUMERIC(12,2),
    _05price_plus: Mapped[numeric]
    # _06Кратность REAL,
    _06mult_new: Mapped[intgr]
    # _07Код_поставщика varchar(150),
    _07supplier_code: Mapped[str_x(20)]
    alternative_article: Mapped[str_x(256)]
    # _14Производитель_заполнен varchar(1000),
    _14brand_filled_in: Mapped[str_x(256)]
    # _15КодТутОптТорг varchar(256),
    _15code_optt: Mapped[str_x(256)]
    # _17КодУникальности varchar(500),
    _17code_unique: Mapped[str_x(256)]
    reason: Mapped[str_x(100)]
    # Кол_во REAL,
    count: Mapped[intgr]
    count_old: Mapped[intgr]
    # Цена NUMERIC(12,2),
    price: Mapped[numeric]
    tnved: Mapped[str_x(150)]
    okpd2: Mapped[str_x(150)]
    ref: Mapped[str_x(256)]
    price_formula: Mapped[str_x(50)]
    supplier_update_time: Mapped[datetime.datetime] = mapped_column(nullable=True)
    send_time: Mapped[datetime.datetime] = mapped_column(nullable=True, primary_key=True)


class FinalComparePrice(Base3):
    __tablename__ = "final_compare_price"
    # Index("final_compare_price_01_14_index", "_01article", "_14brand_filled_in"),
    __table_args__ = (Index("final_compare_price_15code_optt_index", "_15code_optt",),
                      {"prefixes": ['UNLOGGED'], }, # ["UNLOGGED"],
                      )

    id: Mapped[intpk]
    # _01Артикул varchar(256),
    # _01article: Mapped[str_x(256)]
    # _14Производитель_заполнен varchar(1000),
    # _14brand_filled_in: Mapped[str_x(256)]
    # _15КодТутОптТорг varchar(256),
    _15code_optt: Mapped[str_x(256)]
    # Цена NUMERIC(12,2),
    price: Mapped[numeric]
    # Срок
    # period: Mapped[intgr]

class FinalComparePrice_1(Base3_1):
    __tablename__ = "final_compare_price_1"
    __table_args__ = (Index("final_compare_price_1_15code_optt_index", "_15code_optt",),
                      {"prefixes": ['UNLOGGED'], }, # ["UNLOGGED"],
                      )

    id: Mapped[intpk]
    # _01Артикул varchar(256),
    # _01article: Mapped[str_x(256)]
    # _14Производитель_заполнен varchar(1000),
    # _14brand_filled_in: Mapped[str_x(256)]
    # _15КодТутОптТорг varchar(256),
    _15code_optt: Mapped[str_x(256)]
    # Цена NUMERIC(12,2),
    price: Mapped[numeric]
    # Срок
    # period: Mapped[intgr]

class LastPrice(Base):
    __tablename__ = "last_price"
    __table_args__ = (Index("last_price_art_brand_07_index", "art_brand_07"),)

    id: Mapped[uuidpk]
    art_brand_07: Mapped[str_x(516)]
    price_code: Mapped[str_x(10)]
    price: Mapped[numeric]
    diff: Mapped[real] = mapped_column(REAL, nullable=True, default=0)
    updated_at: Mapped[datetime.datetime] = mapped_column(nullable=True)

class PriceSendTime(Base):
    __tablename__ = "price_send_time"
    id: Mapped[uuidpk]
    price_code: Mapped[str_x(20)]
    # info_msg
    info_msg: Mapped[str_x(50)]
    # count
    count: Mapped[intgr]
    # кол-во после первого фильтра
    count_after_filter: Mapped[intgr]
    # Удал: ЦенаБ del_price_b
    del_price_b: Mapped[intgr]
    # Удал: словам исключения exception_words_del
    exception_words_del: Mapped[intgr]
    # Удал: кол-во, кратность count_mult_del
    count_mult_del: Mapped[intgr]
    # Удал: правильные бренды correct_brands_del
    correct_brands_del: Mapped[intgr]
    # Удал: Цена ноль price_del
    price_del: Mapped[intgr]
    # Удал: дубли dup_del
    dup_del: Mapped[intgr]
    # Удал: сравнение цен с осн. прайсом price_compare_del
    price_compare_del: Mapped[intgr]
    update_time: Mapped[datetime.datetime] = mapped_column(nullable=True)
    send_time: Mapped[datetime.datetime] = mapped_column(nullable=True)
    prices_count: Mapped[str_x(5000)]
    unused_prices: Mapped[str_x(5000)]

class PriceSendTimeHistory(Base):
    __tablename__ = "price_send_time_history"
    id: Mapped[uuidpk]
    price_code: Mapped[str_x(20)]
    # info_msg
    info_msg: Mapped[str_x(50)]
    # count
    count: Mapped[intgr]
    # кол-во после первого фильтра
    count_after_filter: Mapped[intgr]
    # Удал: ЦенаБ del_price_b
    del_price_b: Mapped[intgr]
    # Удал: словам исключения exception_words_del
    exception_words_del: Mapped[intgr]
    # Удал: кол-во, кратность count_mult_del
    count_mult_del: Mapped[intgr]
    # Удал: правильные бренды correct_brands_del
    correct_brands_del: Mapped[intgr]
    # Удал: Цена ноль price_del
    price_del: Mapped[intgr]
    # Удал: дубли dup_del
    dup_del: Mapped[intgr]
    # Удал: сравнение цен с осн. прайсом price_compare_del
    price_compare_del: Mapped[intgr]
    update_time: Mapped[datetime.datetime] = mapped_column(nullable=True)
    send_time: Mapped[datetime.datetime] = mapped_column(nullable=True)
    prices_count: Mapped[str_x(5000)]
    unused_prices: Mapped[str_x(5000)]

class FileSettings(Base):
    __tablename__ = "file_settings"
    # 	id UUID default gen_random_uuid(),
    id: Mapped[intpk]
    # 	Прайс varchar(20),
    price_code: Mapped[str_x(20)]
    parent_code: Mapped[str_x(10)]
    # Сохраняем varchar(20),
    save: Mapped[str_x(20)]
    email: Mapped[str_x(256)]
    mail_type: Mapped[str_x(50)]
    # Условие_имени_файла varchar(20),
    file_name_cond: Mapped[str_x(20)]
    # Имя_файла varchar(256),
    file_name: Mapped[str_x(256)]
    # 	Пропуск_сверху integer default 0,
    pass_up: Mapped[Integer] = mapped_column(Integer, nullable=True, default=0)
    # 	Пропуск_снизу integer default 0,
    pass_down: Mapped[Integer] = mapped_column(Integer, nullable=True, default=0)
    # Сопоставление_по varchar(100),
    compare: Mapped[str_x(100)]
    # 	Строка_КлючП integer,
    r_key_s: Mapped[intgr]
    # 	Столбец_КлючП integer,
    c_key_s: Mapped[intgr]
    # 	rc_КлючП varchar(50),
    rc_key_s: Mapped[str_x(50)]
    # 	Название_КлючП varchar(256),
    name_key_s: Mapped[str_x(256)]
    # 	Строка_АртикулП integer,
    r_article_s: Mapped[intgr]
    # 	Столбец_АртикулП integer,
    c_article_s: Mapped[intgr]
    # 	rc_АртикулП varchar(50),
    rc_article_s: Mapped[str_x(50)]
    # 	Название_АртикулП varchar(256),
    name_article_s: Mapped[str_x(256)]
    # 	Строка_БрендП integer,
    r_brand_s: Mapped[intgr]
    # 	Столбец_БрендП integer,
    replace_brand_s: Mapped[str_x(256)]
    c_brand_s: Mapped[intgr]
    # 	rc_БрендП varchar(50),
    rc_brand_s: Mapped[str_x(50)]
    # 	Название_БрендП varchar(256),
    name_brand_s: Mapped[str_x(256)]
    # 	Строка_НаименованиеП integer,
    r_name_s: Mapped[intgr]
    # 	Столбец_НаименованиеП integer,
    c_name_s: Mapped[intgr]
    # 	rc_НаименованиеП varchar(50),
    rc_name_s: Mapped[str_x(50)]
    # 	Название_НаименованиеП varchar(256),
    name_name_s: Mapped[str_x(256)]
    # 	Строка_КоличествоП integer,
    r_count_s: Mapped[intgr]
    # 	Столбец_КоличествоП integer,
    c_count_s: Mapped[intgr]
    # 	rc_КоличествоП varchar(50),
    rc_count_s: Mapped[str_x(50)]
    # 	Название_КоличествоП varchar(256),
    name_count_s: Mapped[str_x(256)]
    # 	Строка_ЦенаП integer,
    r_price_s: Mapped[intgr]
    # 	Столбец_ЦенаП integer,
    c_price_s: Mapped[intgr]
    # 	rc_ЦенаП varchar(50),
    rc_price_s: Mapped[str_x(50)]
    # 	Название_ЦенаП varchar(256),
    name_price_s: Mapped[str_x(256)]
    # 	Строка_КратностьП integer,
    r_mult_s: Mapped[intgr]
    # 	Столбец_КратностьП integer,
    c_mult_s: Mapped[intgr]
    # 	rc_КратностьП varchar(50),
    rc_mult_s: Mapped[str_x(50)]
    # 	Название_КратностьП varchar(256),
    name_mult_s: Mapped[str_x(256)]
    # 	Строка_ПримечаниеП integer,
    r_notice_s: Mapped[intgr]
    # 	Столбец_ПримечаниеП integer,
    c_notice_s: Mapped[intgr]
    # 	rc_ПримечаниеП varchar(50),
    rc_notice_s: Mapped[str_x(50)]
    # 	Название_ПримечаниеП varchar(256),
    name_notice_s: Mapped[str_x(256)]
    # 	Строка_Валюта integer,
    r_currency_s: Mapped[intgr]
    # 	Столбец_Валюта integer,
    c_currency_s: Mapped[intgr]
    # 	rc_Валюта varchar(50),
    rc_currency_s: Mapped[str_x(50)]
    # 	Название_Валюта varchar(256)
    name_currency_s: Mapped[str_x(256)]
    change_price_type: Mapped[str_x(50)]
    change_price_val: Mapped[str_x(50)]
    rc_tnved: Mapped[str_x(50)]
    r_tnved: Mapped[intgr]
    c_tnved: Mapped[intgr]
    name_tnved: Mapped[str_x(150)]
    rc_okpd2: Mapped[str_x(50)]
    r_okpd2: Mapped[intgr]
    c_okpd2: Mapped[intgr]
    name_okpd2: Mapped[str_x(150)]
    rc_ref: Mapped[str_x(50)]
    r_ref: Mapped[intgr]
    c_ref: Mapped[intgr]
    name_ref: Mapped[str_x(256)]

class ColsFix(Base):
    __tablename__ = "cols_fix"
    id: Mapped[intpk]
    price_code: Mapped[str_x(20)]
    col_find: Mapped[str_x(50)]
    find: Mapped[str_x(500)]
    change_type: Mapped[str_x(50)]
    col_change: Mapped[str_x(50)]
    set: Mapped[str_x(500)]

class LastColsFix(Base):
    __tablename__ = "last_cols_fix"
    id: Mapped[intpk]
    price_code: Mapped[str_x(20)]
    col_find: Mapped[str_x(50)]
    find: Mapped[str_x(500)]
    change_type: Mapped[str_x(50)]
    col_change: Mapped[str_x(50)]
    set: Mapped[str_x(500)]

class SuppliersForm(Base):
    __tablename__ = "suppliers_form"
    id: Mapped[intpk]
    rating: Mapped[real]
    supplier_min_lot_int: Mapped[real]
    supplier_weekend_min_lot_int: Mapped[real]
    price_age_for_notification_hours: Mapped[real]
    price_update_notification_emails: Mapped[str_x(150)]
    setting: Mapped[str_x(20)]
    # use_ru_dictionary: Mapped[str_x(20)]
    days: Mapped[str_x(150)]
    supplier_weekend_markup_pct: Mapped[real]
    max_price_drop_pct: Mapped[real]


class Brands(Base):
    __tablename__ = "brands"
    __table_args__ = (Index("brands_brand_low_index", "brand_low"),)
    id: Mapped[int] = mapped_column(primary_key=True)
    correct_brand: Mapped[str_x(500)]
    brand: Mapped[str_x(500)]
    brand_low: Mapped[str_x(500)]
    mass_offers: Mapped[str_x(10)]
    base_price: Mapped[str_x(10)]

class PriceCompareDiscount(Base):
    __tablename__ = "price_compare_discount"
    id: Mapped[intpk]
    suppliers_count: Mapped[str_x(20)]
    price_condition: Mapped[str_x(100)]
    price_mult: Mapped[real]
    # less_500: Mapped[real]
    # more_500: Mapped[real]
    # more_1000: Mapped[real]
    # more_5000: Mapped[real]
    # more_15000: Mapped[real]
    # more_30000: Mapped[real]


class PriceCompareCatalog(Base):
    __tablename__ = "price_compare_catalog"
    __table_args__ = (Index("price_compare_catalog_15code_optt_index", "_15code_optt"),
                      Index("price_compare_catalog_price_zero_index", "price", postgresql_where=text("price = 0")),)
    id: Mapped[uuidpk]
    _15code_optt: Mapped[str_x(256)]
    price_code: Mapped[str_x(20)]
    price_s: Mapped[numeric]
    old_price: Mapped[numeric]
    price: Mapped[Numeric] = mapped_column(Numeric(12, 2), nullable=True, default=0)
    # duple: Mapped[Boolean] = mapped_column(Boolean, default=False)
    suppliers_count: Mapped[int] = mapped_column(Integer, default=1)
    updated_at: Mapped[datetime.datetime]

class PriceCompareCatalogClear(Base):
    __tablename__ = "price_compare_catalog_clear"
    # __table_args__ = (Index("price_compare_catalog_15code_optt_index", "_15code_optt"),)
    id: Mapped[uuidpk]
    _15code_optt: Mapped[str_x(256)]
    price_code: Mapped[str_x(20)]
    price_s: Mapped[numeric]
    old_price: Mapped[numeric]
    price: Mapped[numeric]
    # duple: Mapped[Boolean] = mapped_column(Boolean, default=False)
    suppliers_count: Mapped[int] = mapped_column(Integer, default=1)
    updated_at: Mapped[datetime.datetime]


class SupplierGoodsFix(Base):
    __tablename__ = "supplier_goods_fix"
    __table_args__ = (Index("supplier_goods_fix_key1_index", "key1"),
                      Index("supplier_goods_fix_article_brand_index", "article_s", "brand_s"),
                      Index("supplier_goods_fix_article_name_index", "article_s", "name_s"),)
    id: Mapped[int] = mapped_column(primary_key=True)
    supplier: Mapped[str_x(500)]
    import_setting: Mapped[str_x(20)]
    key1: Mapped[str_x(256)]
    article_s: Mapped[str_x(256)]
    brand_s: Mapped[str_x(256)]
    name: Mapped[str_x(256)]
    brand: Mapped[str_x(256)]
    article: Mapped[str_x(256)]
    price_s: Mapped[numeric]
    sales_ban: Mapped[str_x(50)]
    original: Mapped[str_x(50)]
    marketable_appearance: Mapped[str_x(50)]
    put_away_percent: Mapped[real]
    put_away_count: Mapped[intgr]
    nomenclature: Mapped[str_x(500)]
    mult_s: Mapped[intgr]
    name_s: Mapped[str_x(500)]

class ExchangeRate(Base):
    __tablename__ = "exchange_rate"
    id: Mapped[uuidpk]
    code: Mapped[str_x(20)]
    rate: Mapped[real]

class AppSettings(Base):
    __tablename__ = "app_settings"
    id: Mapped[uuidpk]
    param: Mapped[str_x(100)]
    var: Mapped[str_x(100)]

class BasePrice(Base):
    __tablename__ = "base_price"
    __table_args__ = (Index("base_price_article_brand_index", "article", "brand"),)
    id: Mapped[intpk]
    # Артикул varchar(256),
    article: Mapped[str_x(256)]
    # Бренд varchar(256),
    brand: Mapped[str_x(256)]
    # brand_low: Mapped[str_x(256)]
    # ЦенаБ numeric(12,2),
    price_b: Mapped[numeric]
    duple: Mapped[Boolean] = mapped_column(Boolean, default=True)
    # ЦенаМин numeric(12,2),
    min_price: Mapped[numeric]
    # ЦенаМинПоставщик varchar(20)
    min_supplier: Mapped[str_x(20)]

class MassOffers(Base):
    __tablename__ = "mass_offers"
    __table_args__ = (Index("mass_offers_article_brand_index", "article", "brand"),
                      Index("mass_offers_article_brand_price_index", "article", "brand", "price_code"),)
    id: Mapped[intpk]
    # Артикул varchar(256),
    article: Mapped[str_x(256)]
    # Бренд varchar(256),
    brand: Mapped[str_x(256)]
    # brand_low: Mapped[str_x(256)]
    price_code: Mapped[str_x(20)]
    duple: Mapped[Boolean] = mapped_column(Boolean, default=False)
    # Предложений_в_опте integer
    offers_count: Mapped[int] = mapped_column(Integer, default=1)

class PriceReport(Base):
    __tablename__ = "price_report"
    # Полное_название varchar(256),
    id: Mapped[uuidpk]
    file_name: Mapped[str_x(256)] #= mapped_column(String(256), primary_key=True)
    # Название_файла varchar(256),
    price_code: Mapped[str_x(256)]
    # Время_изменения varchar(256)
    info_message: Mapped[str_x(256)]
    info_message2: Mapped[str_x(256)]
    row_count: Mapped[intgr]
    row_wo_article: Mapped[intgr]
    updated_at: Mapped[datetime.datetime] = mapped_column(nullable=True)
    updated_at_2_step: Mapped[datetime.datetime] = mapped_column(nullable=True)
    db_added: Mapped[datetime.datetime] = mapped_column(nullable=True)
    prices_compared_at: Mapped[datetime.datetime] = mapped_column(nullable=True)
    last_notification: Mapped[datetime.datetime] = mapped_column(nullable=True)
    row_count_2: Mapped[intgr]
    del_art: Mapped[intgr]
    del_brand: Mapped[intgr]
    del_price: Mapped[intgr]
    del_count: Mapped[intgr]
    del_20: Mapped[intgr]
    del_dupl: Mapped[intgr]

class CatalogUpdateTime(Base):
    __tablename__ = "catalog_update_time"
    catalog_name: Mapped[str] = mapped_column(String(100), primary_key=True)
    updated_at: Mapped[datetime.datetime]


class Orders(Base):
    __tablename__ = "orders"
    id: Mapped[uuidpk]
    # Заказ
    order_time: Mapped[str_x(30)]
    # Клиент
    client: Mapped[str_x(50)]
    # Автомат
    auto: Mapped[str_x(20)]
    # В ручную
    manually: Mapped[str_x(20)]
    # Для сортировки
    for_sort: Mapped[str_x(20)]
    # Проверка наценки
    check_markup: Mapped[str_x(50)]
    # У кого есть
    who_has_it: Mapped[str_x(256)]
    # Ключ1 в заказ
    key_1_ord: Mapped[str_x(256)]
    # Артикул в заказ
    article_ord: Mapped[str_x(256)]
    # Производитель в заказ
    brand_ord: Mapped[str_x(256)]
    # Заказ шт
    count_ord: Mapped[intgr]
    # Цена в заказ
    price_ord: Mapped[numeric]
    # В 1С Код наш
    code_1c: Mapped[str_x(256)]
    # В 1С Артикул наш
    article_1c: Mapped[str_x(30)]
    # Тех. Артикул
    article: Mapped[str_x(256)]
    # Тех.Производитель
    brand: Mapped[str_x(256)]
    # Тех. Кол-во
    count: Mapped[intgr]
    # Тех. Цена
    price: Mapped[numeric]
    # Тех. Наименование
    name: Mapped[str_x(256)]
    # Код ТутОптТорг
    code_optt: Mapped[str_x(256)]
    # Наш производитель
    our_brand: Mapped[str_x(256)]
    # 09Код
    code_09: Mapped[str_x(256)]
    # Предложений опт
    offers_wh: Mapped[intgr]
    # Отказано шт
    refuse: Mapped[intgr]
    # Заявка сумма
    ord_sum: Mapped[numeric]
    # Сумма в закупке
    buy_sum: Mapped[numeric]
    # ВП по подтверждённому
    vp_accept: Mapped[numeric]
    # Сумма подтверждённого
    sum_accept: Mapped[numeric]
    # Тип товара
    product_type: Mapped[str_x(30)]
    supplier_cost_pct: Mapped[real]
    customer_purchase_cost_pct: Mapped[real]
    customer_sale_cost_pct: Mapped[real]
    supplier_cost_sum: Mapped[numeric]
    customer_cost_sum: Mapped[numeric]
    total_cost_sum: Mapped[numeric]
    vp_excel: Mapped[real]
    profit_after_costs: Mapped[real]
    updated_at: Mapped[datetime.datetime] = mapped_column(nullable=True)

class CrossBrandTypeMarkupPct(Base):
    __tablename__ = "cross_brand_type_markup_pct"
    id: Mapped[intpk]
    customer_brand_alias: Mapped[str_x(256)]
    supplier_price_code: Mapped[str_x(20)]
    normalized_brand: Mapped[str_x(256)]
    customer_price_code: Mapped[str_x(20)]
    direct_supplier_customer_markup_pct: Mapped[real]
    # short_name: Mapped[str_x(20)]
    customer_brand: Mapped[str_x(256)]
    customer_period_markup_pct: Mapped[real]
    customer_min_markup_pct: Mapped[real]
    floor_markup_pct: Mapped[real]
    starting_markup_pct: Mapped[real]
    grad_step_pct: Mapped[real]
    unique_starting_markup_pct: Mapped[real]
    opt_starting_markup_pct: Mapped[real]
    supplier_customer_sales_share_pct: Mapped[real]
    unique_grad_step_pct: Mapped[real]
    opt_grad_step_pct: Mapped[real]

class PrevDynamicParts(Base):
    __tablename__ = "prev_dynamic_parts"
    __table_args__ = (Index("prev_dynamic_parts_code_optt_index", "code_optt"),)
    id: Mapped[intpk]
    code_optt: Mapped[str_x(256)]
    # parts_markup_pct: Mapped[real]
    store_price_rub: Mapped[numeric]


class RuDictionary(Base):
    __tablename__ = "ru_dictionary"
    # __table_args__ = (Index("ru_dictionary_art_brnd_index", "article_comp", "brand_low"),)
    article_comp: Mapped[str] = mapped_column(String(256), primary_key=True)
    brand_upper: Mapped[str] = mapped_column(String(256), primary_key=True)
    name: Mapped[str_x(256)]
    # ru_name: Mapped[str_x(256)]
    ru_chars_len: Mapped[intgr]
    price_code: Mapped[str_x(20)]
    updated_at: Mapped[datetime.datetime] = mapped_column(nullable=True)


class CommonWordExclusions(Base):
    __tablename__ = "common_word_exclusions"
    id: Mapped[intpk]
    name: Mapped[str_x(256)]

