import hashlib
import os
import random
from datetime import date, timedelta
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from sqlalchemy import create_engine, text

DB_URI = os.getenv(
    "WAREHOUSE_DB_URI",
    "postgresql+psycopg2://de_user:de_password@warehouse-db:5432/risk_dw",
)
RAW_DATA_DIR = os.getenv("RAW_DATA_DIR", "/opt/airflow/data/raw")


def mask_pii(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()[:16]


def generate_daily_mortgage_batch(batch_date: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    random.seed(42)
    states = ["GA", "TX", "FL", "NC", "NY", "CA"]
    yesterday_str = (date.today() - timedelta(days=1)).isoformat()

    borrowers = []
    for i in range(1, 51):
        base_score = 640 + (i * 3) % 180
        # Simulate credit score changes on the second day for SCD Type 2 testing
        score_drift = random.choice([-30, 0, 0, 0, 20]) if batch_date != yesterday_str else 0
        borrowers.append({
            "borrower_id": f"BRW-{1000 + i}",
            "borrower_name_hash": mask_pii(f"Customer_{i}"),
            "property_state": states[i % len(states)],
            "credit_score": max(500, min(850, base_score + score_drift)),
            "annual_income": 55000 + (i * 2500),
            "snapshot_date": batch_date,
        })

    payments = []
    for j in range(1, 201):
        brw_idx = random.randint(1, 50)
        scheduled = round(random.uniform(1200.0, 3800.0), 2)
        is_late = random.random() < 0.12
        actual = round(scheduled * random.uniform(0.0, 0.5), 2) if is_late else scheduled
        dpd = random.choice([15, 30, 60, 90]) if is_late else 0

        payments.append({
            "payment_id": f"PAY-{batch_date.replace('-', '')}-{j:04d}",
            "loan_id": f"LN-{2000 + brw_idx}",
            "borrower_id": f"BRW-{1000 + brw_idx}",
            "scheduled_amount": scheduled,
            "actual_amount": actual,
            "days_past_due": dpd,
            "payment_date": batch_date,
        })

    return pd.DataFrame(borrowers), pd.DataFrame(payments)


def save_to_parquet_lake(df: pd.DataFrame, table_name: str, batch_date: str) -> str:
    partition_dir = os.path.join(RAW_DATA_DIR, table_name, f"dt={batch_date}")
    os.makedirs(partition_dir, exist_ok=True)
    file_path = os.path.join(partition_dir, "data.parquet")
    pq.write_table(pa.Table.from_pandas(df), file_path)
    return file_path


def load_to_warehouse_idempotent(df: pd.DataFrame, table_name: str, date_col: str, batch_date: str):
    engine = create_engine(DB_URI)
    with engine.begin() as conn:
        conn.execute(text("CREATE SCHEMA IF NOT EXISTS raw;"))
        df.head(0).to_sql(table_name, conn, schema="raw", if_exists="append", index=False)
        conn.execute(
            text(f"DELETE FROM raw.{table_name} WHERE {date_col} = :dt"),
            {"dt": batch_date},
        )
        df.to_sql(table_name, conn, schema="raw", if_exists="append", index=False)


def run_ingestion(batch_date: str):
    df_borrowers, df_payments = generate_daily_mortgage_batch(batch_date)
    save_to_parquet_lake(df_borrowers, "borrowers", batch_date)
    save_to_parquet_lake(df_payments, "loan_payments", batch_date)

    load_to_warehouse_idempotent(df_borrowers, "borrowers", "snapshot_date", batch_date)
    load_to_warehouse_idempotent(df_payments, "loan_payments", "payment_date", batch_date)
    print(f"[{batch_date}] Ingested {len(df_borrowers)} borrowers & {len(df_payments)} payments.")


if __name__ == "__main__":
    yesterday = (date.today() - timedelta(days=1)).isoformat()
    today = date.today().isoformat()
    run_ingestion(yesterday)
    run_ingestion(today)
