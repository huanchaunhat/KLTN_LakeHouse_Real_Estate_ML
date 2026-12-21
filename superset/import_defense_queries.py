#!/usr/bin/env python3
"""Push defense verification queries as Saved Queries into a running Superset.

Usage:
    docker compose up -d superset spark-thrift-server
    python3 superset/import_defense_queries.py

Environment variables (optional):
    SUPERSET_URL       Default: http://localhost:8089
    SUPERSET_USER      Default: admin
    SUPERSET_PASSWORD  Default: admin
"""

import json
import os
import sys
import urllib.error
import urllib.request

URL = os.environ.get("SUPERSET_URL", "http://localhost:8089").rstrip("/")
USER = os.environ.get("SUPERSET_USER", "admin")
PASSWORD = os.environ.get("SUPERSET_PASSWORD", "admin")
TARGET_DB_NAME = "Lakehouse (Spark Thrift)"

QUERIES = [
    {
        "label": "[Demo 1] Pheu du lieu qua cac tang (Bronze -> Silver -> Gold)",
        "schema": "gold",
        "description": "So sanh so luong ban ghi qua tung tang de chung minh qua trinh loc, khu trung lap va chuan hoa.",
        "sql": """\
SELECT '1. Bronze - raw_properties (tong ban ghi tho)' AS layer, COUNT(*) AS row_count
FROM bronze.raw_properties
UNION ALL
SELECT '2. Silver - stg_nhatot_properties (da chuan hoa)', COUNT(*)
FROM silver.stg_nhatot_properties
UNION ALL
SELECT '3. Silver - listing_quarantine (bi cach ly do loi)', COUNT(*)
FROM silver.listing_quarantine
UNION ALL
SELECT '4. Silver - listing_current (tin hop le, moi nhat)', COUNT(*)
FROM silver.listing_current
UNION ALL
SELECT '5. Gold - fct_listing (fact chuan hoa cho BI)', COUNT(*)
FROM gold.fct_listing
UNION ALL
SELECT '6. Gold - ml_price_features (du chuan train ML)', COUNT(*)
FROM gold.ml_price_features;
""",
    },
    {
        "label": "[Demo 2] Thong ke ly do cach ly (Silver Quarantine)",
        "schema": "silver",
        "description": "Tong hop cac nhom loi chat luong du lieu bi chan lai o tang Silver, khong cho lot vao Gold.",
        "sql": """\
SELECT
    data_quality_flag,
    COUNT(*) AS error_count
FROM silver.listing_quarantine
GROUP BY data_quality_flag
ORDER BY error_count DESC;
""",
    },
    {
        "label": "[Demo 3] Mau ban ghi loi chi tiet (Silver Quarantine Sample)",
        "schema": "silver",
        "description": "Xem truc tiep cac tin dang bi loi va ly do bi cach ly trong silver.listing_quarantine.",
        "sql": """\
SELECT
    source_listing_id,
    data_quality_flag,
    quality_errors,
    price_vnd,
    area_m2,
    price_per_m2,
    crawl_date
FROM silver.listing_quarantine
ORDER BY crawl_date DESC
LIMIT 20;
""",
    },
    {
        "label": "[Demo 4] Truy vet 1 tin dang xuyen suot Bronze -> Silver -> Gold",
        "schema": "gold",
        "description": "Doi chieu cung 1 tin dang qua 3 tang de thay ro su bien doi tu du lieu tho sang Star Schema.",
        "sql": """\
WITH sample_listing AS (
    SELECT listing_key, source_listing_id
    FROM silver.listing_current
    WHERE is_market_eligible = true
    ORDER BY crawl_timestamp DESC
    LIMIT 1
)
SELECT
    '1. Bronze (tho)' AS layer,
    b.source_listing_id,
    CAST(NULL AS STRING) AS listing_key,
    CAST(b.crawl_timestamp AS STRING) AS thoi_diem,
    SUBSTRING(b.payload, 1, 120) AS noi_dung_hoac_gia,
    b.snapshot_id AS trang_thai_hoac_snapshot
FROM bronze.raw_properties b
INNER JOIN sample_listing s
    ON CAST(b.source_listing_id AS STRING) = s.source_listing_id

UNION ALL

SELECT
    '2. Silver (sach)' AS layer,
    c.source_listing_id,
    c.listing_key,
    CAST(c.crawl_timestamp AS STRING) AS thoi_diem,
    CONCAT('Gia: ', CAST(c.price_vnd AS STRING), ' VND | DT: ', CAST(c.area_m2 AS STRING), ' m2') AS noi_dung_hoac_gia,
    c.data_quality_flag AS trang_thai_hoac_snapshot
FROM silver.listing_current c
INNER JOIN sample_listing s
    ON c.listing_key = s.listing_key

UNION ALL

SELECT
    '3. Gold (Star Schema)' AS layer,
    s.source_listing_id,
    f.listing_key,
    CAST(f.last_seen_at AS STRING) AS thoi_diem,
    CONCAT('Gia: ', CAST(f.current_price_vnd AS STRING), ' VND | Don gia: ', CAST(ROUND(f.current_price_per_m2, 0) AS STRING), ' VND/m2') AS noi_dung_hoac_gia,
    CONCAT('location_key=', CAST(f.location_key AS STRING), ' | is_active=', CAST(f.is_active AS STRING)) AS trang_thai_hoac_snapshot
FROM gold.fct_listing f
INNER JOIN sample_listing s
    ON f.listing_key = s.listing_key;
""",
    },
    {
        "label": "[Demo 5] Lich su bien dong gia theo thoi gian (Silver History)",
        "schema": "silver",
        "description": "Chung minh Lakehouse luu duoc lich su thay doi gia cua cung 1 tin dang qua nhieu lan crawl.",
        "sql": """\
SELECT
    source_listing_id,
    COUNT(*) AS so_lan_ghi_nhan,
    MIN(price_vnd) AS gia_thap_nhat,
    MAX(price_vnd) AS gia_cao_nhat,
    MAX(price_vnd) - MIN(price_vnd) AS chenh_lech_vnd
FROM silver.listing_history
GROUP BY source_listing_id
HAVING COUNT(*) > 1 AND MIN(price_vnd) <> MAX(price_vnd)
ORDER BY so_lan_ghi_nhan DESC
LIMIT 20;
""",
    },
]


def api_request(method, path, body=None, token=None):
    """Send a JSON HTTP request to the Superset REST API."""
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(f"{URL}{path}", method=method, data=data, headers=headers)
    with urllib.request.urlopen(req, timeout=15) as resp:
        return json.loads(resp.read().decode("utf-8"))


def find_database_id(token):
    """Resolve the Spark Thrift database ID configured in Superset."""
    dbs = api_request("GET", "/api/v1/database/?q=(page_size:100)", token=token)["result"]
    for db in dbs:
        if db.get("database_name") == TARGET_DB_NAME:
            return db["id"], db["database_name"]
    if not dbs:
        raise RuntimeError("No databases configured in Superset yet.")
    return dbs[0]["id"], dbs[0]["database_name"]


def main():
    try:
        login = api_request(
            "POST",
            "/api/v1/security/login",
            {"username": USER, "password": PASSWORD, "provider": "db"},
        )
        token = login["access_token"]
    except urllib.error.URLError as exc:
        print(f"Cannot connect to Superset at {URL}: {exc}", file=sys.stderr)
        print("Start Superset first with: docker compose up -d superset", file=sys.stderr)
        sys.exit(1)

    db_id, db_name = find_database_id(token)
    print(f"Using Superset database: {db_name} (id={db_id})")

    existing = {
        q["label"]: q["id"]
        for q in api_request("GET", "/api/v1/saved_query/?q=(page_size:500)", token=token)["result"]
    }

    for item in QUERIES:
        payload = {
            "label": item["label"],
            "db_id": db_id,
            "schema": item["schema"],
            "description": item["description"],
            "sql": item["sql"],
        }
        if item["label"] in existing:
            qid = existing[item["label"]]
            api_request("PUT", f"/api/v1/saved_query/{qid}", payload, token=token)
            print(f"Updated: {item['label']} (id={qid})")
        else:
            res = api_request("POST", "/api/v1/saved_query/", payload, token=token)
            print(f"Created: {item['label']} (id={res.get('id')})")

    print(f"\nDone! Open {URL}/savedqueryview/list/ -> click 'Open in SQL Lab' on any query.")


if __name__ == "__main__":
    main()
