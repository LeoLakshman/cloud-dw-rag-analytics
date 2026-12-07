"""Synthetic pharmaceutical commercial dataset generator with intentional DQ edge cases."""

from __future__ import annotations

import csv
import random
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any


CUSTOMERS_SEED = [
    ("CUST-001", "McKesson Specialty Health", "Wholesaler", "Northeast", "Schedule-II"),
    ("CUST-002", "AmerisourceBergen Biologics", "Wholesaler", "Midwest", "Schedule-II"),
    ("CUST-003", "Cardinal Health Distribution", "Wholesaler", "South", "Schedule-II"),
    ("CUST-004", "Mayo Clinic Pharmacy Services", "Hospital System", "Midwest", "Schedule-III"),
    ("CUST-005", "Cleveland Clinic Specialty", "Hospital System", "Midwest", "Schedule-II"),
    ("CUST-006", "MD Anderson Oncology Center", "Hospital System", "South", "Schedule-II"),
    ("CUST-007", "CVS Specialty Infusion", "Specialty Pharmacy", "Northeast", "Schedule-III"),
    ("CUST-008", "Walgreens AllianceRx", "Specialty Pharmacy", "West", "Schedule-III"),
    ("CUST-009", "Kaiser Permanente Regional Pharm", "Hospital System", "West", "Schedule-II"),
    ("CUST-010", "Johns Hopkins Outpatient Pharm", "Hospital System", "Northeast", "Schedule-II"),
    ("CUST-011", "OptumRx Specialty Care", "Specialty Pharmacy", "Midwest", "Schedule-III"),
    ("CUST-012", "UCSF Medical Center Pharmacy", "Hospital System", "West", "Schedule-II"),
    ("CUST-013", "Mass General Brigham Pharmacy", "Hospital System", "Northeast", "Schedule-II"),
    ("CUST-014", "AdventHealth Infusion Network", "Clinic Network", "South", "Schedule-IV"),
    ("CUST-015", "Texas Oncology Pharmacy", "Clinic Network", "South", "Schedule-III"),
]

PRODUCTS_SEED = [
    ("PROD-101", "00074-4339-02", "HumiraPen 40mg/0.4mL", "Immunology", "Auto-Injector", 3150.00),
    ("PROD-102", "00006-3026-02", "Keytruda 100mg/4mL Vial", "Oncology", "IV Infusion", 5420.00),
    ("PROD-103", "59676-0560-01", "Darzalex Faspro 1800mg", "Oncology", "Subcutaneous", 4890.00),
    ("PROD-104", "50242-0056-01", "Ocrevus 300mg/10mL", "Neurology", "IV Infusion", 6750.00),
    ("PROD-105", "00078-0846-15", "Entresto 97mg/103mg", "Cardiology", "Oral Tablet", 645.00),
    ("PROD-106", "51144-0050-01", "Trikafta 100/50/75mg", "Rare Disease", "Oral Tablet", 8420.00),
    ("PROD-107", "00024-5918-01", "Dupixent 300mg/2mL", "Immunology", "Pre-Filled Syringe", 1890.00),
    ("PROD-108", "00310-0275-30", "Tagrisso 80mg", "Oncology", "Oral Tablet", 4120.00),
    ("PROD-109", "64406-0058-01", "Spinraza 12mg/5mL", "Rare Disease", "Intrathecal Vial", 12500.00),
    ("PROD-110", "00003-0894-21", "Eliquis 5mg", "Cardiology", "Oral Tablet", 560.00),
]

CARRIERS = ["FedEx Custom Critical", "UPS Healthcare Cold Chain", "World Courier", "DHL Medical Express"]


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, Any]]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    return len(rows)


def generate_enterprise_datasets(
    output_dir: str | Path = "data/raw",
    *,
    num_orders: int = 200,
    seed: int = 42,
) -> dict[str, Any]:
    """Generate synthetic pharma commercial CSVs containing intentional DQ & drift anomalies.

    Intentional edge cases injected:
    - Null business keys (customer_id, ndc_code, order_id)
    - Duplicate billing & order rows with distinct `updated_at` timestamps
    - Negative/corrupt order quantities
    - SCD Type 2 attribute history changes in customers and products
    - Schema drift columns (`legacy_promo_flag`, `erp_batch_note`, `cold_chain_sensor_v2`)
    """
    rng = random.Random(seed)
    out = Path(output_dir)
    out.mkdir(parents=True, exist_ok=True)

    # 1. Customers (with SCD Type 2 history + 1 null key + 1 exact duplicate)
    customer_rows: list[dict[str, Any]] = []
    for cid, name, seg, region, dea in CUSTOMERS_SEED:
        customer_rows.append(
            {
                "customer_id": cid,
                "customer_name": name,
                "segment": seg,
                "region": region,
                "dea_license_tier": dea,
                "updated_at": "2026-01-01T00:00:00Z",
            }
        )
    # SCD Type 2 update for CUST-001 (region realignment) and CUST-007 (segment upgrade)
    customer_rows.append(
        {
            "customer_id": "CUST-001",
            "customer_name": "McKesson Specialty Health",
            "segment": "National Wholesaler",
            "region": "Northeast",
            "dea_license_tier": "Schedule-II",
            "updated_at": "2026-06-01T08:00:00Z",
        }
    )
    customer_rows.append(
        {
            "customer_id": "CUST-007",
            "customer_name": "CVS Specialty Infusion",
            "segment": "Integrated Specialty",
            "region": "East",
            "dea_license_tier": "Schedule-II",
            "updated_at": "2026-07-15T10:30:00Z",
        }
    )
    # Intentional duplicate & null key
    customer_rows.append(dict(customer_rows[2]))
    customer_rows.append(
        {
            "customer_id": "",
            "customer_name": "Orphan Clinic Missing ID",
            "segment": "Clinic Network",
            "region": "South",
            "dea_license_tier": "Schedule-IV",
            "updated_at": "2026-08-01T12:00:00Z",
        }
    )

    # 2. Products (with SCD Type 2 WAC price revision + 1 null NDC)
    product_rows: list[dict[str, Any]] = []
    for pid, ndc, pname, ta, form, wac in PRODUCTS_SEED:
        product_rows.append(
            {
                "product_id": pid,
                "ndc_code": ndc,
                "product_name": pname,
                "therapeutic_area": ta,
                "dosage_form": form,
                "unit_wac_price": f"{wac:.2f}",
                "updated_at": "2026-01-01T00:00:00Z",
            }
        )
    # SCD Type 2 WAC update on PROD-102
    product_rows.append(
        {
            "product_id": "PROD-102",
            "ndc_code": "00006-3026-02",
            "product_name": "Keytruda 100mg/4mL Vial",
            "therapeutic_area": "Oncology",
            "dosage_form": "IV Infusion",
            "unit_wac_price": "5580.00",
            "updated_at": "2026-07-01T00:00:00Z",
        }
    )
    # Intentional null NDC edge case
    product_rows.append(
        {
            "product_id": "PROD-999",
            "ndc_code": "",
            "product_name": "Unregistered Trial Compound",
            "therapeutic_area": "Oncology",
            "dosage_form": "Vial",
            "unit_wac_price": "100.00",
            "updated_at": "2026-08-10T09:00:00Z",
        }
    )

    # 3. Orders, Billing, Shipments (with duplicates, null keys, negative qty, schema drift)
    order_rows: list[dict[str, Any]] = []
    billing_rows: list[dict[str, Any]] = []
    shipment_rows: list[dict[str, Any]] = []

    base_date = date(2026, 7, 1)
    valid_customers = [c[0] for c in CUSTOMERS_SEED]
    product_price_map = {p[0]: p[5] for p in PRODUCTS_SEED}
    valid_products = list(product_price_map.keys())

    for idx in range(1, num_orders + 1):
        order_id = f"ORD-{10000 + idx}"
        cust_id = rng.choice(valid_customers)
        prod_id = rng.choice(valid_products)
        ord_date = base_date + timedelta(days=rng.randint(0, 120))
        qty = rng.randint(2, 40)
        unit_price = product_price_map[prod_id]
        gross = round(qty * unit_price, 2)
        rebate_pct = rng.choice([0.05, 0.08, 0.12, 0.15, 0.18])
        rebate = round(gross * rebate_pct, 2)

        updated_dt = datetime(ord_date.year, ord_date.month, ord_date.day, 9, 0, 0)
        source_sys = rng.choice(["SAP_ERP", "EDI_850", "VEEVA_CRM"])

        order_rows.append(
            {
                "order_id": order_id,
                "order_date": ord_date.isoformat(),
                "customer_id": cust_id,
                "product_id": prod_id,
                "quantity": qty,
                "gross_amount": f"{gross:.2f}",
                "source_system": source_sys,
                "updated_at": updated_dt.isoformat() + "Z",
                "legacy_promo_flag": rng.choice(["N", "Y", ""]),  # Intentional schema drift column
            }
        )

        # Billing record
        billing_status = rng.choices(["Settled", "Invoiced", "Disputed"], weights=[0.78, 0.17, 0.05])[0]
        billing_date = ord_date + timedelta(days=rng.randint(1, 5))
        bill_updated = datetime(billing_date.year, billing_date.month, billing_date.day, 14, 0, 0)
        billing_rows.append(
            {
                "billing_id": f"BILL-{20000 + idx}",
                "order_id": order_id,
                "billing_date": billing_date.isoformat(),
                "billed_amount": f"{gross:.2f}",
                "rebate_discount": f"{rebate:.2f}",
                "billing_status": billing_status,
                "updated_at": bill_updated.isoformat() + "Z",
                "erp_batch_note": "AUTO_POST",  # Intentional schema drift column
            }
        )

        # Inject duplicate billing rows (~10% of orders) simulating EDI 810 retransmission
        if idx % 10 == 0:
            corrected_rebate = round(gross * (rebate_pct + 0.02), 2)
            later_dt = bill_updated + timedelta(hours=6)
            billing_rows.append(
                {
                    "billing_id": f"BILL-{20000 + idx}-REV",
                    "order_id": order_id,
                    "billing_date": billing_date.isoformat(),
                    "billed_amount": f"{gross:.2f}",
                    "rebate_discount": f"{corrected_rebate:.2f}",
                    "billing_status": "Settled",
                    "updated_at": later_dt.isoformat() + "Z",
                    "erp_batch_note": "EDI_810_REVISED",
                }
            )

        # Shipment record
        promised_days = rng.choice([2, 3, 4])
        actual_lead = rng.choices([1, 2, 3, 4, 6, 7], weights=[0.15, 0.35, 0.25, 0.12, 0.08, 0.05])[0]
        ship_date = ord_date + timedelta(days=1)
        delivery_date = ord_date + timedelta(days=actual_lead)
        ship_status = "Delayed" if actual_lead > promised_days else "Delivered"
        ship_updated = datetime(delivery_date.year, delivery_date.month, delivery_date.day, 16, 30, 0)
        shipment_rows.append(
            {
                "shipment_id": f"SHIP-{30000 + idx}",
                "order_id": order_id,
                "ship_date": ship_date.isoformat(),
                "delivery_date": delivery_date.isoformat(),
                "carrier": rng.choice(CARRIERS),
                "shipment_status": ship_status,
                "promised_days": promised_days,
                "updated_at": ship_updated.isoformat() + "Z",
                "cold_chain_sensor_v2": "2.4C-OK",  # Intentional schema drift column
            }
        )

    # Inject intentional order DQ edge cases:
    # 1) Duplicate order_id with newer timestamp
    dup_order = dict(order_rows[4])
    dup_order["updated_at"] = "2026-11-20T18:00:00Z"
    order_rows.append(dup_order)

    # 2) Null order_id
    order_rows.append(
        {
            "order_id": "",
            "order_date": "2026-09-10",
            "customer_id": "CUST-002",
            "product_id": "PROD-101",
            "quantity": 5,
            "gross_amount": "15750.00",
            "source_system": "EDI_850",
            "updated_at": "2026-09-10T10:00:00Z",
            "legacy_promo_flag": "N",
        }
    )

    # 3) Null customer_id
    order_rows.append(
        {
            "order_id": "ORD-99901",
            "order_date": "2026-09-11",
            "customer_id": "",
            "product_id": "PROD-103",
            "quantity": 3,
            "gross_amount": "14670.00",
            "source_system": "SAP_ERP",
            "updated_at": "2026-09-11T10:00:00Z",
            "legacy_promo_flag": "Y",
        }
    )

    # 4) Negative quantity corrupt row
    order_rows.append(
        {
            "order_id": "ORD-99902",
            "order_date": "2026-09-12",
            "customer_id": "CUST-003",
            "product_id": "PROD-104",
            "quantity": -4,
            "gross_amount": "-27000.00",
            "source_system": "SAP_ERP",
            "updated_at": "2026-09-12T10:00:00Z",
            "legacy_promo_flag": "N",
        }
    )

    # 5) Null order_id in billing
    billing_rows.append(
        {
            "billing_id": "BILL-99901",
            "order_id": "",
            "billing_date": "2026-09-12",
            "billed_amount": "500.00",
            "rebate_discount": "0.00",
            "billing_status": "Disputed",
            "updated_at": "2026-09-12T11:00:00Z",
            "erp_batch_note": "MISSING_ORDER_REF",
        }
    )

    counts = {
        "customers.csv": _write_csv(
            out / "customers.csv",
            ["customer_id", "customer_name", "segment", "region", "dea_license_tier", "updated_at"],
            customer_rows,
        ),
        "products.csv": _write_csv(
            out / "products.csv",
            [
                "product_id",
                "ndc_code",
                "product_name",
                "therapeutic_area",
                "dosage_form",
                "unit_wac_price",
                "updated_at",
            ],
            product_rows,
        ),
        "orders.csv": _write_csv(
            out / "orders.csv",
            [
                "order_id",
                "order_date",
                "customer_id",
                "product_id",
                "quantity",
                "gross_amount",
                "source_system",
                "updated_at",
                "legacy_promo_flag",
            ],
            order_rows,
        ),
        "billing.csv": _write_csv(
            out / "billing.csv",
            [
                "billing_id",
                "order_id",
                "billing_date",
                "billed_amount",
                "rebate_discount",
                "billing_status",
                "updated_at",
                "erp_batch_note",
            ],
            billing_rows,
        ),
        "shipments.csv": _write_csv(
            out / "shipments.csv",
            [
                "shipment_id",
                "order_id",
                "ship_date",
                "delivery_date",
                "carrier",
                "shipment_status",
                "promised_days",
                "updated_at",
                "cold_chain_sensor_v2",
            ],
            shipment_rows,
        ),
    }

    return {"output_dir": str(out), "row_counts": counts}
