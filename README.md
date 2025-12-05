Учебный проект по практике: Аналитика экспорта растениеводства России
Цель проекта

Создание сервиса для сбора, анализа и визуализации данных об экспортном потенциале и динамики цен российских агрохолдингов.
Описание

Проект содержит:

    Обзор российского экспорта растениеводства
    Детальный анализ агрохолдингов
    Региональный анализ экспортного потенциала
    Детальная экспортная статистика
    Динамика цен и объемов продаж

Структура


      #!/usr/bin/env python"""
    Агрегатор открытых данных о контрактах растениеводческой продукции.

    Основной источник: официальный портал ЕИС в сфере закупок (https://zakupki.gov.ru),
    который предоставляет публичный HTML-доступ к реестру контрактов (44‑ФЗ и 223‑ФЗ).
    Скрипт забирает карточки контрактов по ключевым словам и кодам ОКПД2,
    переходит в подробную карточку для извлечения сведений о поставщиках
    и объектах закупки, а затем формирует витрину с показателями:
    - какая компания (ИНН/название) поставляла товар;
    - какой продукт (название, ОКПД2, единица измерения);
    - объём поставки и цена (если доступны);
    - дата заключения контракта и цена контракта.

    Данные сохраняются в CSV/Parquet файлы, а также формируется рейтинг компаний.
    """

    from __future__ import annotations

    import argparse
    import dataclasses
    import json
    import logging
    import re
    import time
    from dataclasses import dataclass
    from pathlib import Path
    from typing import Iterable, Iterator, List, Optional

    import pandas as pd
    import requests
    from bs4 import BeautifulSoup, Tag
    from requests import Response, Session

    logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] %(levelname)s - %(message)s",
    )
    LOGGER = logging.getLogger("agro_collector")


    @dataclass(frozen=True)
    class CropProduct:
    """Описатель товарной группы."""
    name: str
    keyword: str
    okpd2: str


    @dataclass
    class ContractCard:
    """Минимальный набор данных с карточки списка контрактов."""

    product: CropProduct
    contract_number: str
    reestr_number: str
    customer_name: str
    customer_url: Optional[str]
    contract_price_rub: Optional[float]
    contract_date: Optional[str]
    updated_at: Optional[str]
    source_url: str


    @dataclass
    class OfferRecord:
    """Структура финальной строки витрины."""

    product_name: str
    okpd2_code: Optional[str]
    crop_group: str
    contract_number: str
    reestr_number: str
    supplier_name: str
    supplier_inn: Optional[str]
    supplier_kpp: Optional[str]
    customer_name: str
    contract_date: Optional[str]
    updated_at: Optional[str]
    quantity: Optional[float]
    unit: Optional[str]
    unit_price_rub: Optional[float]
    sum_rub: Optional[float]
    contract_price_rub: Optional[float]
    source_url: str


    DEFAULT_PRODUCTS: List[CropProduct] = [
    CropProduct("Пшеница (зерно)", "пшеница", "01.11.13"),
    CropProduct("Ячмень", "ячмень", "01.11.14"),
    CropProduct("Кукуруза", "кукуруза", "01.11.15"),
    CropProduct("Подсолнечник", "подсолнечник", "01.11.12"),
    CropProduct("Рапс", "рапс", "01.11.18"),
    CropProduct("Соя", "соя", "01.11.16"),
    CropProduct("Свекла сахарная", "свекла сахарная", "01.13.12"),
    CropProduct("Картофель столовый", "картофель", "01.13.41"),
    ]


    class ZakupkiClient:
    """
    Мини-клиент ЕИС (https://zakupki.gov.ru) с HTML-парсингом.

    Основные точки:
        * /epz/contract/search/results.html — выдача контрактов (список)
        * /epz/contract/contractCard/payment-info-and-target-of-order.html — поставщики + объекты закупки
    """

    BASE = "https://zakupki.gov.ru"

    def __init__(
        self,
        session: Optional[Session] = None,
        *,
        timeout: float = 45.0,
        rate_limit_sleep: float = 1.5,
        verify_tls: bool = True,
    ) -> None:
        self.session = session or requests.Session()
        self.session.headers.update(
            {
                "User-Agent": (
                    "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_5) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0 Safari/537.36"
                ),
                "Accept-Language": "ru,en;q=0.9",
            }
        )
        self.timeout = timeout
        self.rate_limit_sleep = rate_limit_sleep
        self.verify_tls = verify_tls

    def _request(self, url: str, **kwargs) -> Response:
        kwargs.setdefault("timeout", self.timeout)
        kwargs.setdefault("verify", self.verify_tls)
        response = self.session.get(url, **kwargs)
        response.raise_for_status()
        time.sleep(self.rate_limit_sleep)
        return response

    def fetch_contract_cards(
        self,
        product: CropProduct,
        *,
        pages: int,
        page_size: int = 20,
    ) -> Iterator[ContractCard]:
        for page in range(1, pages + 1):
            params = {
                "morphology": "on",
                "search-filter": "Дате+размещения",
                "pageNumber": page,
                "recordsPerPage": f"_{page_size}",
                "sortDirection": "false",
                "fz44": "on",
                "pc": "on",
                "currencyId": "1",
                "contractPriceCurrencyId": "1",
                "priceFromMinDelivery": "0",
                "priceFromGeneral": "0",
                "okpd2Ids": product.okpd2,
                "searchString": product.keyword,
            }
            url = f"{self.BASE}/epz/contract/search/results.html"
            LOGGER.info(
                "Загружаю список контрактов %s / страница %s",
                product.name,
                page,
            )
            html = self._request(url, params=params).text
            soup = BeautifulSoup(html, "html.parser")
            cards = soup.select(".search-registry-entry-block")
            if not cards:
                LOGGER.warning("Нет карточек для %s (страница %s)", product.name, page)
                break
            for card in cards:
                parsed = self._parse_contract_card(card, product)
                if parsed:
                    yield parsed

    @staticmethod
    def _clean_text(node: Optional[Tag]) -> str:
        if not node:
            return ""
        return " ".join(node.stripped_strings)

    def _parse_contract_card(self, block: Tag, product: CropProduct) -> Optional[ContractCard]:
        number_anchor = block.select_one(".registry-entry__header-mid__number a")
        if not number_anchor:
            return None
        contract_number = self._clean_text(number_anchor)
        reestr_number = number_anchor.get_text(strip=True).replace("№", "").strip()
        href = number_anchor.get("href")
        source_url = f"{self.BASE}{href}" if href else ""

        price_value = self._extract_money(block.select_one(".price-block__value"))

        data_block = block.select_one(".data-block")
        contract_date = None
        updated_at = None
        if data_block:
            for title in data_block.select(".data-block__title"):
                value_node = title.find_next_sibling("div", class_="data-block__value")
                title_text = title.get_text(strip=True)
                value_text = value_node.get_text(strip=True) if value_node else ""
                if title_text.startswith("Заключение"):
                    contract_date = value_text
                elif "Обновлен" in title_text:
                    updated_at = value_text

        customer_name = ""
        customer_url = None
        for body_block in block.select(".registry-entry__body-block"):
            title_text = self._clean_text(body_block.select_one(".registry-entry__body-title"))
            if title_text == "Заказчик":
                link = body_block.select_one("a")
                customer_name = self._clean_text(link) or self._clean_text(body_block)
                if link and link.get("href"):
                    customer_url = f"{self.BASE}{link.get('href')}"
                break

        return ContractCard(
            product=product,
            contract_number=contract_number,
            reestr_number=reestr_number,
            customer_name=customer_name,
            customer_url=customer_url,
            contract_price_rub=price_value,
            contract_date=contract_date,
            updated_at=updated_at,
            source_url=source_url,
        )

    @staticmethod
    def _extract_money(node: Optional[Tag]) -> Optional[float]:
        if not node:
            return None
        raw = "".join(node.stripped_strings)
        if not raw:
            return None
        digits = re.sub(r"[^\d,.-]", "", raw)
        digits = digits.replace("\xa0", "").replace(" ", "")
        digits = digits.replace(",", ".")
        try:
            return float(digits)
        except ValueError:
            return None

    @staticmethod
    def _extract_number(text: str) -> Optional[float]:
        text = text.replace("\xa0", " ").strip()
        if not text:
            return None
        digits = re.sub(r"[^\d,.-]", "", text).replace(",", ".")
        if not digits:
            return None
        try:
            return float(digits)
        except ValueError:
            return None

    SUPPLIER_RE = re.compile(r"ИНН:\s*(\d+).*?(?:КПП:\s*(\d+))?", re.IGNORECASE | re.DOTALL)

    def fetch_offer_records(self, card: ContractCard) -> List[OfferRecord]:
        detail_url = (
            f"{self.BASE}/epz/contract/contractCard/payment-info-and-target-of-order.html"
            f"?reestrNumber={card.reestr_number}"
        )
        LOGGER.debug("Загрузка карточки контракта %s", card.reestr_number)
        detail_html = self._request(detail_url).text
        soup = BeautifulSoup(detail_html, "html.parser")
        suppliers = self._parse_suppliers(soup)
        subjects = self._parse_subjects(soup)
        if not subjects:
            LOGGER.warning("Не удалось извлечь объекты закупки для %s", card.reestr_number)
            return []
        if not suppliers:
            suppliers = [
                {
                    "supplier_name": "Не указан",
                    "supplier_inn": None,
                    "supplier_kpp": None,
                }
            ]
        records: List[OfferRecord] = []
        for subj in subjects:
            for supplier in suppliers:
                records.append(
                    OfferRecord(
                        product_name=subj["product_name"],
                        okpd2_code=subj.get("okpd2"),
                        crop_group=card.product.name,
                        contract_number=card.contract_number,
                        reestr_number=card.reestr_number,
                        supplier_name=supplier["supplier_name"],
                        supplier_inn=supplier.get("supplier_inn"),
                        supplier_kpp=supplier.get("supplier_kpp"),
                        customer_name=card.customer_name,
                        contract_date=card.contract_date,
                        updated_at=card.updated_at,
                        quantity=subj.get("quantity"),
                        unit=subj.get("unit"),
                        unit_price_rub=subj.get("unit_price"),
                        sum_rub=subj.get("sum_rub"),
                        contract_price_rub=card.contract_price_rub,
                        source_url=card.source_url,
                    )
                )
        return records

    def _parse_suppliers(self, soup: BeautifulSoup) -> List[dict]:
        rows = soup.select("#_supplier tbody tr")
        suppliers = []
        for row in rows:
            cols = row.find_all("td")
            if not cols:
                continue
            header_text = "\n".join(cols[0].stripped_strings)
            match = self.SUPPLIER_RE.search(header_text)
            inn = match.group(1) if match else None
            kpp = match.group(2) if match and match.group(2) else None
            name = header_text.split("\n")[0].strip()
            suppliers.append(
                {
                    "supplier_name": name,
                    "supplier_inn": inn,
                    "supplier_kpp": kpp,
                }
            )
        return suppliers

    def _parse_subjects(self, soup: BeautifulSoup) -> List[dict]:
        subjects: List[dict] = []
        rows = soup.select("#contract_subjects tbody tr.tableBlock__row")
        for row in rows:
            if "hidden" in row.get("class", []):
                continue
            if row.get("id", "").startswith("ktru-tr"):
                continue
            cols = row.find_all("td")
            # Need at least 7 columns (0-6) to access cols[6]
            if len(cols) < 7:
                LOGGER.debug("Пропущена строка с недостаточным количеством столбцов: %s", len(cols))
                continue
            name = self._clean_text(cols[1])
            okpd_block = cols[2].get_text(" ", strip=True)
            okpd_match = re.search(r"\(([\d\.]{4,})\)", okpd_block)
            okpd2 = okpd_match.group(1) if okpd_match else None
            unit = cols[4].get_text(" ", strip=True) if len(cols) > 4 else None

            price_col_html = cols[5].decode_contents() if len(cols) > 5 else ""
            price_text = cols[5].get_text(strip=True) if len(cols) > 5 else ""
            sum_text = cols[6].get_text(strip=True) if len(cols) > 6 else ""

            quantity = None
            unit_price = None
            sum_rub = None

            if len(cols) > 5:
                if "&#8381;" in price_col_html or "₽" in price_col_html:
                    unit_price = self._extract_money(cols[5])
                else:
                    quantity = self._extract_number(price_text)

            if len(cols) > 6:
                sum_col_html = cols[6].decode_contents()
                if "&#8381;" in sum_col_html or "₽" in sum_col_html:
                    sum_rub = self._extract_money(cols[6])
                else:
                    # если сумма не указана, попробуем трактовать столбец как цену,
                    # а количество взять из price_col
                    if unit_price is None and quantity is None:
                        quantity = self._extract_number(price_text)
                    if sum_text:
                        potential_price = self._extract_number(sum_text)
                        if unit_price is None:
                            unit_price = potential_price

            if sum_rub is None and quantity and unit_price:
                sum_rub = round(quantity * unit_price, 2)

            subjects.append(
                {
                    "product_name": name,
                    "okpd2": okpd2,
                    "unit": unit,
                    "quantity": quantity,
                    "unit_price": unit_price,
                    "sum_rub": sum_rub,
                }
            )
        return subjects


    class CropMarketCollector:
    """Оркестратор пайплайна."""

    def __init__(
        self,
        products: Iterable[CropProduct],
        *,
        pages_per_product: int,
        contracts_per_product: int,
        output_dir: Path,
        client: Optional[ZakupkiClient] = None,
    ) -> None:
        self.products = list(products)
        self.pages_per_product = pages_per_product
        self.contracts_per_product = contracts_per_product
        self.output_dir = output_dir
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.client = client or ZakupkiClient()

    def run(self) -> pd.DataFrame:
        all_records: List[OfferRecord] = []
        for product in self.products:
            collected = 0
            for card in self.client.fetch_contract_cards(product, pages=self.pages_per_product):
                offers = self.client.fetch_offer_records(card)
                if not offers:
                    continue
                all_records.extend(offers)
                collected += 1
                if collected >= self.contracts_per_product:
                    LOGGER.info(
                        "Достигнут лимит контрактов для %s (%s)",
                        product.name,
                        collected,
                    )
                    break
        if not all_records:
            return pd.DataFrame()
        df = pd.DataFrame(dataclasses.asdict(record) for record in all_records)
        df["sum_rub"] = pd.to_numeric(df["sum_rub"], errors="coerce")
        df["unit_price_rub"] = pd.to_numeric(df["unit_price_rub"], errors="coerce")
        df["quantity"] = pd.to_numeric(df["quantity"], errors="coerce")
        return df

    def persist_outputs(self, df: pd.DataFrame) -> dict:
        timestamp = int(time.time())
        offers_path = self.output_dir / f"offers_{timestamp}.parquet"
        csv_path = self.output_dir / f"offers_{timestamp}.csv"
        ranking_path = self.output_dir / f"company_ranking_{timestamp}.csv"

        df.to_parquet(offers_path, index=False)
        df.to_csv(csv_path, index=False)

        ranking = (
            df.groupby(["supplier_inn", "supplier_name"], dropna=False)
            .agg(
                contracts=("contract_number", "nunique"),
                total_sum_rub=("sum_rub", "sum"),
                total_qty=("quantity", "sum"),
                avg_unit_price=("unit_price_rub", "mean"),
                first_deal=("contract_date", "min"),
                last_update=("updated_at", "max"),
            )
            .sort_values("total_sum_rub", ascending=False)
        )
        ranking.reset_index().to_csv(ranking_path, index=False)

        LOGGER.info("Сохранены файлы: %s, %s, %s", offers_path, csv_path, ranking_path)
        return {
            "offers_parquet": offers_path,
            "offers_csv": csv_path,
            "ranking_csv": ranking_path,
        }


    def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Сбор открытых данных о поставках растениеводческой продукции (ЕИС закупок)."
    )
    parser.add_argument("--pages", type=int, default=1, help="Количество страниц выдачи на товар")
    parser.add_argument(
        "--contracts",
        type=int,
        default=10,
        help="Максимум контрактов на одну товарную группу",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("data/output"),
        help="Каталог для выгрузок",
    )
    parser.add_argument(
        "--products-config",
        type=Path,
        help="JSON-файл с пользовательским перечнем товаров (name/keyword/okpd2)",
    )
    parser.add_argument(
        "--sleep",
        type=float,
        default=1.5,
        help="Пауза между запросами к ЕИС (секунды)",
    )
    parser.add_argument(
        "--insecure",
        action="store_true",
        help="Отключить проверку TLS-сертификатов (использовать только при необходимости).",
    )
    return parser.parse_args()


    def load_products(products_config: Optional[Path]) -> List[CropProduct]:
    if not products_config:
        return DEFAULT_PRODUCTS
    payload = json.loads(products_config.read_text(encoding="utf-8"))
    products = []
    for item in payload:
        products.append(
            CropProduct(
                name=item["name"],
                keyword=item["keyword"],
                okpd2=item["okpd2"],
            )
        )
    return products


    def main() -> None:
    args = parse_args()
    products = load_products(args.products_config)
    LOGGER.info("Товарных групп к обработке: %s", len(products))
    client = ZakupkiClient(
        rate_limit_sleep=args.sleep,
        verify_tls=not args.insecure,
    )
    collector = CropMarketCollector(
        products,
        pages_per_product=args.pages,
        contracts_per_product=args.contracts,
        output_dir=args.output_dir,
        client=client,
    )
    df = collector.run()
    if df.empty:
        LOGGER.error("Не удалось собрать данные — проверьте параметры запроса.")
        return
    paths = collector.persist_outputs(df)
    LOGGER.info("Готово. Результаты: %s", paths)


if __name__ == "__main__":
    main()
