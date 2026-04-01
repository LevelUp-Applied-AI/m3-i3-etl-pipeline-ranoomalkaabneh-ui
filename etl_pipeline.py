"""ETL Pipeline — Amman Digital Market Customer Analytics

Extracts data from PostgreSQL, transforms it into customer-level summaries,
validates data quality, and loads results to a database table and CSV file.
"""
from sqlalchemy import create_engine
import pandas as pd
import os


def extract(engine):
    tables = ["customers", "products", "orders", "order_items"]
    data_dict = {}

    for table in tables:
        query = f"SELECT * FROM {table}"
        data_dict[table] = pd.read_sql_query(query, engine)

    return data_dict


def transform(data_dict):
    customers = data_dict["customers"]
    products = data_dict["products"]
    orders = data_dict["orders"]
    order_items = data_dict["order_items"]

    df = (
        orders
        .merge(order_items, on="order_id")
        .merge(products, on="product_id")
        .merge(customers, on="customer_id")
    )

    df["line_total"] = df["quantity"] * df["unit_price"]

    df = df[
        (df["status"] != "cancelled") &
        (df["quantity"] <= 100)
    ].copy()

    customers_summary = (
        df.groupby("customer_id")
        .agg(
            total_orders=("order_id", "nunique"),
            total_revenue=("line_total", "sum")
        )
        .reset_index()
    )

    customers_summary["avg_order_value"] = (
        customers_summary["total_revenue"] / customers_summary["total_orders"]
    )

    cat_df = (
        df.groupby(["customer_id", "category"])["line_total"]
        .sum()
        .reset_index()
    )

    top_cat = (
        cat_df.sort_values(["customer_id", "line_total"], ascending=[True, False])
        .drop_duplicates("customer_id")[["customer_id", "category"]]
        .rename(columns={"category": "top_category"})
    )

    customer_info = customers[["customer_id", "customer_name", "city"]].drop_duplicates()

    final_df = (
        customers_summary
        .merge(top_cat, on="customer_id", how="left")
        .merge(customer_info, on="customer_id", how="left")
    )

    final_df = final_df[
        ["customer_id", "customer_name", "city", "total_orders", "total_revenue", "avg_order_value", "top_category"]
    ]

    return final_df


def validate(df):
    checks = {
        "customer_id_not_null": df["customer_id"].notnull().all(),
        "customer_name_not_null": df["customer_name"].notnull().all(),
        "total_revenue_positive": (df["total_revenue"] > 0).all(),
        "customer_id_unique": ~df["customer_id"].duplicated().any(),
        "total_orders_positive": (df["total_orders"] > 0).all()
    }

    for check_name, result in checks.items():
        status = "PASS" if result else "FAIL"
        print(f"{check_name}: {status}")

    critical_checks = [
        "customer_id_not_null",
        "customer_name_not_null",
        "customer_id_unique"
    ]

    failed_checks = [check for check in critical_checks if not checks[check]]

    if failed_checks:
        raise ValueError(f"Critical validation failed: {failed_checks}")

    return checks


def load(df, engine, csv_path):
    df.to_sql(
        name="customer_analytics",
        con=engine,
        if_exists="replace",
        index=False
    )

    os.makedirs(os.path.dirname(csv_path), exist_ok=True)
    df.to_csv(csv_path, index=False)

    print(f"Loaded {len(df)} rows into customer_analytics table")
    print(f"Saved CSV to {csv_path}")


def main():
    db_url = "postgresql+psycopg2://postgres:postgres@localhost:5432/amman_market"
    csv_path = "output/customer_analytics.csv"

    engine = create_engine(db_url)

    print("Starting ETL pipeline...")

    print("Extracting data...")
    data_dict = extract(engine)
    for table_name, df in data_dict.items():
        print(f"{table_name}: {len(df)} rows")

    print("Transforming data...")
    transformed_df = transform(data_dict)
    print(f"Customer summary rows: {len(transformed_df)}")

    print("Validating data...")
    validate(transformed_df)

    print("Loading data...")
    load(transformed_df, engine, csv_path)

    print("ETL pipeline completed successfully.")


if __name__ == "__main__":
    main()