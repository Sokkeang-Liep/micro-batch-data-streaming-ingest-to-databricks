
import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

# ===================================
# 1. CONFIGURATION
# ===================================

WORKSPACE_DIR = Path(__file__).resolve().parents[1]
OUTPUT_DIR = WORKSPACE_DIR / "data" / "raw"

NUM_DAYS = 3
ROWS_PER_DAY = 100_000

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

random.seed(42)

# ===================================
# 2. DATA OPTIONS
# ===================================

products = {
    "Laptop": ("Electronics", 500, 1500),
    "Mouse": ("Accessories", 10, 50),
    "Keyboard": ("Accessories", 20, 100),
    "Phone": ("Electronics", 300, 1200),
    "Monitor": ("Electronics", 150, 600),
    "Headphones": ("Accessories", 30, 200),
    "Tablet": ("Electronics", 200, 800),
    "Chair": ("Furniture", 50, 300),
    "Desk": ("Furniture", 100, 500),
    "Printer": ("Electronics", 100, 400)
}

payment_methods = [
    "Cash",
    "Credit Card",
    "Debit Card",
    "ABA Pay",
    "ACLEDA"
]

cities = [
    "Phnom Penh",
    "Siem Reap",
    "Battambang",
    "Kampot",
    "Sihanoukville"
]

# ===================================
# 3. GENERATE DATA
# ===================================

columns = [
    "transaction_id",
    "transaction_date",
    "transaction_time",
    "product",
    "category",
    "quantity",
    "unit_price",
    "payment_method",
    "city",
    "customer_id"
]

start_date = datetime(2026, 12, 20)

for day in range(NUM_DAYS):

    current_date = start_date + timedelta(days=day)

    filename = f"sales_day_{day + 1:02d}.csv"
    filepath = OUTPUT_DIR / filename

    print(f"Generating {filename}...")

    with open(filepath, "w", newline="", encoding="utf-8") as file:

        writer = csv.writer(file)
        writer.writerow(columns)

        for i in range(ROWS_PER_DAY):

            transaction_id = (
                f"DAY{day + 1:02d}_TXN{i + 1:06d}"
            )

            product = random.choice(list(products.keys()))

            category, min_price, max_price = products[product]

            quantity = random.randint(1, 10)

            unit_price = round(
                random.uniform(min_price, max_price), 2
            )

            payment = random.choice(payment_methods)
            city = random.choice(cities)

            customer_id = f"CUST{random.randint(1, 20000):05d}"

            transaction_time = (
                datetime.min + timedelta(
                    seconds=random.randint(0, 86399)
                )
            ).strftime("%H:%M:%S")

            # Introduce a few data quality issues
            # for Spark cleaning demonstration

            if random.random() < 0.005:
                quantity = None

            if random.random() < 0.003:
                unit_price = None

            if random.random() < 0.002:
                quantity = -1

            writer.writerow([
                transaction_id,
                current_date.strftime("%Y-%m-%d"),
                transaction_time,
                product,
                category,
                quantity,
                unit_price,
                payment,
                city,
                customer_id
            ])

    print(f"Finished: {filepath}")

print("\n=================================")
print("DATA GENERATION COMPLETED!")
print(f"Total rows: {NUM_DAYS * ROWS_PER_DAY:,}")
print("=================================")
