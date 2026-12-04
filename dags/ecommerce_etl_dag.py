from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator

from ecommerce_etl_tasks import (
    extract_oltp_orders,
    extract_csv_catalog,
    extract_json_events,
    extract_cbr_rate,
    run_data_quality_checks,
)

default_args = {
    "owner": "dwh_engineer",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="ecommerce_dwh_pipeline",
    default_args=default_args,
    schedule_interval="@daily",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    tags=["ecommerce", "dwh", "dds", "dq"],
) as dag:

    t_oltp = PythonOperator(task_id="extract_oltp_orders", python_callable=extract_oltp_orders)
    t_csv = PythonOperator(task_id="extract_csv_catalog", python_callable=extract_csv_catalog)
    t_json = PythonOperator(task_id="extract_json_events", python_callable=extract_json_events)
    t_cbr = PythonOperator(task_id="extract_cbr_rate", python_callable=extract_cbr_rate)
    t_dq = PythonOperator(task_id="data_quality_checks", python_callable=run_data_quality_checks)

    t_dds = PostgresOperator(
        task_id="build_dds_layer",
        postgres_conn_id="ecommerce_postgres",
        sql="""
        -- 1. Справочник товаров
        UPDATE dds.dim_products_scd2 d
        SET valid_to = ('{{ ds }}'::date - INTERVAL '1 day')::date, is_current = FALSE
        FROM raw.supplier_catalog c
        JOIN raw.currency_rates r ON c.load_date = r.rate_date
        WHERE d.product_id = c.product_id AND d.is_current = TRUE AND c.load_date = '{{ ds }}'
          AND d.purchase_price_rub <> ROUND(c.purchase_price_usd * r.usd_to_rub, 2);

        INSERT INTO dds.dim_products_scd2 (
            product_id, sku, title, category, purchase_price_usd, purchase_price_rub, valid_from, valid_to, is_current
        )
        SELECT c.product_id, c.sku, c.title, c.category, c.purchase_price_usd,
               ROUND(c.purchase_price_usd * r.usd_to_rub, 2), '{{ ds }}'::date, '2999-12-31'::date, TRUE
        FROM raw.supplier_catalog c
        JOIN raw.currency_rates r ON c.load_date = r.rate_date
        LEFT JOIN dds.dim_products_scd2 d ON c.product_id = d.product_id AND d.is_current = TRUE
        WHERE c.load_date = '{{ ds }}' AND d.product_id IS NULL;

        -- 2. Факты продаж с маржой
        DELETE FROM dds.fct_order_items WHERE order_date = '{{ ds }}';
        INSERT INTO dds.fct_order_items
        SELECT oi.item_id, o.order_id, o.load_date, o.customer_id, o.status, oi.product_id, oi.quantity,
               oi.sale_price_rub, ROUND(c.purchase_price_usd * r.usd_to_rub, 2),
               (oi.sale_price_rub - ROUND(c.purchase_price_usd * r.usd_to_rub, 2)) * oi.quantity
        FROM raw.oltp_order_items oi
        JOIN raw.oltp_orders o ON oi.order_id = o.order_id AND oi.load_date = o.load_date
        JOIN raw.supplier_catalog c ON oi.product_id = c.product_id AND oi.load_date = c.load_date
        JOIN raw.currency_rates r ON o.load_date = r.rate_date
        WHERE o.load_date = '{{ ds }}';

        -- 3. Чистые события сайта
        DELETE FROM dds.fct_site_events WHERE event_date = '{{ ds }}';
        INSERT INTO dds.fct_site_events
        SELECT event_id, event_date, user_id, device, product_id, event_type
        FROM raw.site_events WHERE load_date = '{{ ds }}';
        """,
    )

    t_mart = PostgresOperator(
        task_id="build_mart_layer",
        postgres_conn_id="ecommerce_postgres",
        sql="""
        DELETE FROM mart.sales_and_stock_daily WHERE report_date = '{{ ds }}';
        INSERT INTO mart.sales_and_stock_daily
        WITH events_agg AS (
            SELECT product_id,
                   COUNT(*) FILTER (WHERE event_type = 'view') AS views_count,
                   COUNT(*) FILTER (WHERE event_type = 'add_to_cart') AS add_to_cart_count
            FROM dds.fct_site_events WHERE event_date = '{{ ds }}' GROUP BY product_id
        ),
        sales_agg AS (
            SELECT product_id, COUNT(DISTINCT order_id) AS paid_orders_qty,
                   SUM(quantity) AS paid_units_sold, SUM(quantity * sale_price_rub) AS gross_revenue_rub,
                   SUM(margin_rub) AS gross_margin_rub
            FROM dds.fct_order_items WHERE order_date = '{{ ds }}' AND order_status = 'paid' GROUP BY product_id
        )
        SELECT c.load_date, c.product_id, c.sku, c.title, c.category, r.usd_to_rub,
               ROUND(c.purchase_price_usd * r.usd_to_rub, 2), c.stock_qty,
               COALESCE(e.views_count, 0), COALESCE(e.add_to_cart_count, 0),
               COALESCE(s.paid_orders_qty, 0), COALESCE(s.paid_units_sold, 0),
               COALESCE(s.gross_revenue_rub, 0), COALESCE(s.gross_margin_rub, 0),
               CASE WHEN c.stock_qty < 10 THEN 'Дефицит'
                    WHEN c.stock_qty > 50 THEN 'Излишек'
                    ELSE 'Норма' END
        FROM raw.supplier_catalog c
        JOIN raw.currency_rates r ON c.load_date = r.rate_date
        LEFT JOIN events_agg e ON c.product_id = e.product_id
        LEFT JOIN sales_agg s ON c.product_id = s.product_id
        WHERE c.load_date = '{{ ds }}';
        """,
    )

    [t_oltp, t_csv, t_json, t_cbr] >> t_dq >> t_dds >> t_mart

