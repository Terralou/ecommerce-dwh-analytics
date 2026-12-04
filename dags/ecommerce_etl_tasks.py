import csv
import json
import os
import ssl
import urllib.request
from airflow.providers.postgres.hooks.postgres import PostgresHook


DATA_DIR = "/opt/airflow/data" if os.path.exists("/opt/airflow/data") else "/opt/airflow/dags/data"


def extract_oltp_orders(**context):
    """Забираем заказы из OLTP-базы за дату ds"""
    load_date = context["ds"]
    oltp = PostgresHook(postgres_conn_id="oltp_shop_postgres")
    dwh = PostgresHook(postgres_conn_id="ecommerce_postgres")

    orders = oltp.get_records(
        "SELECT order_id, customer_id, status, created_at, updated_at FROM public.orders WHERE DATE(updated_at) = %s;",
        parameters=(load_date,),
    )
    items = oltp.get_records(
        """
        SELECT oi.item_id, oi.order_id, oi.product_id, oi.quantity, oi.sale_price_rub
        FROM public.order_items oi
        JOIN public.orders o ON oi.order_id = o.order_id
        WHERE DATE(o.updated_at) = %s;
        """,
        parameters=(load_date,),
    )

    conn = dwh.get_conn()
    cur = conn.cursor()
    cur.execute("DELETE FROM raw.oltp_order_items WHERE load_date = %s;", (load_date,))
    cur.execute("DELETE FROM raw.oltp_orders WHERE load_date = %s;", (load_date,))

    for r in orders:
        cur.execute("INSERT INTO raw.oltp_orders VALUES (%s, %s, %s, %s, %s, %s);", (*r, load_date))
    for r in items:
        cur.execute("INSERT INTO raw.oltp_order_items VALUES (%s, %s, %s, %s, %s, %s);", (*r, load_date))

    conn.commit()
    cur.close()
    conn.close()


def extract_csv_catalog(**context):
    """Читаем справочник поставщика из CSV"""
    load_date = context["ds"]
    dwh = PostgresHook(postgres_conn_id="ecommerce_postgres")
    conn = dwh.get_conn()
    cur = conn.cursor()
    cur.execute("DELETE FROM raw.supplier_catalog WHERE load_date = %s;", (load_date,))

    with open(os.path.join(DATA_DIR, "supplier_catalog.csv"), mode="r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            cur.execute(
                "INSERT INTO raw.supplier_catalog VALUES (%s, %s, %s, %s, %s, %s, %s);",
                (
                    int(row["product_id"]),
                    row["sku"],
                    row["title"],
                    row["category"],
                    float(row["purchase_price_usd"]),
                    int(row["stock_qty"]),
                    load_date,
                ),
            )
    conn.commit()
    cur.close()
    conn.close()


def extract_json_events(**context):
    """Разбираем вложенный JSON веб-событий"""
    load_date = context["ds"]
    dwh = PostgresHook(postgres_conn_id="ecommerce_postgres")
    conn = dwh.get_conn()
    cur = conn.cursor()
    cur.execute("DELETE FROM raw.site_events WHERE load_date = %s;", (load_date,))

    with open(os.path.join(DATA_DIR, "site_events.json"), mode="r", encoding="utf-8") as f:
        events = json.load(f)

    for ev in events:
        if ev["event_date"] == load_date:
            cur.execute(
                "INSERT INTO raw.site_events VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb, %s);",
                (
                    ev["event_id"],
                    ev["event_date"],
                    ev["session"]["user_id"],
                    ev["session"]["device"],
                    ev["product_id"],
                    ev["event_type"],
                    json.dumps(ev, ensure_ascii=False),
                    load_date,
                ),
            )
    conn.commit()
    cur.close()
    conn.close()


def extract_cbr_rate(**context):
    """Получаем курс USD/RUB через JSON REST API ЦБ РФ"""
    load_date = context["ds"]
    usd_rate = None

    try:
        req = urllib.request.Request(
            "https://cbr-xml-daily.ru/daily_json.js",
            headers={"User-Agent": "Mozilla/5.0", "Accept": "application/json"},
        )
        ssl_ctx = ssl._create_unverified_context()
        with urllib.request.urlopen(req, timeout=10, context=ssl_ctx) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        usd_rate = float(data["Valute"]["USD"]["Value"])
    except Exception as e:
        print(f"ЦБ РФ недоступен ({e}), берем резервный курс 83.39")

    usd_rate = usd_rate or 83.39

    dwh = PostgresHook(postgres_conn_id="ecommerce_postgres")
    conn = dwh.get_conn()
    cur = conn.cursor()
    cur.execute("DELETE FROM raw.currency_rates WHERE rate_date = %s;", (load_date,))
    cur.execute("INSERT INTO raw.currency_rates VALUES (%s, %s);", (load_date, usd_rate))
    conn.commit()
    cur.close()
    conn.close()


def run_data_quality_checks(**context):
    """Проверяем качество данных"""
    load_date = context["ds"]
    dwh = PostgresHook(postgres_conn_id="ecommerce_postgres")
    conn = dwh.get_conn()
    cur = conn.cursor()
    cur.execute("DELETE FROM raw.dq_audit_log WHERE check_date = %s;", (load_date,))

    rules = [
        ("1_catalog_not_empty", "SELECT CASE WHEN COUNT(*) > 0 THEN 0 ELSE 1 END FROM raw.supplier_catalog WHERE load_date = %s;"),
        ("2_valid_prices_stock", "SELECT COUNT(*) FROM raw.supplier_catalog WHERE load_date = %s AND (purchase_price_usd <= 0 OR stock_qty < 0);"),
        ("3_valid_cbr_rate", "SELECT CASE WHEN COALESCE(MAX(usd_to_rub), 0) > 0 THEN 0 ELSE 1 END FROM raw.currency_rates WHERE rate_date = %s;"),
        ("4_orders_fk_integrity", "SELECT COUNT(*) FROM raw.oltp_order_items oi LEFT JOIN raw.supplier_catalog c ON oi.product_id = c.product_id AND oi.load_date = c.load_date WHERE oi.load_date = %s AND c.product_id IS NULL;"),
    ]

    failed = []
    for name, sql in rules:
        cur.execute(sql, (load_date,))
        err_cnt = cur.fetchone()[0]
        status = "PASSED" if err_cnt == 0 else "FAILED"
        cur.execute(
            "INSERT INTO raw.dq_audit_log (check_date, rule_name, status, details) VALUES (%s, %s, %s, %s);",
            (load_date, name, status, f"Ошибок: {err_cnt}"),
        )
        if status == "FAILED":
            failed.append(f"{name} (ошибок: {err_cnt})")

    conn.commit()
    cur.close()
    conn.close()

    if failed:
        raise ValueError(f"Провал Data Quality: {', '.join(failed)}")
