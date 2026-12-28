
import argparse
import json
import os
import re
import sys
import urllib.error
import urllib.request
from pathlib import Path

URL = os.environ.get("SUPERSET_URL", "http://localhost:8089").rstrip("/")
USER = os.environ.get("SUPERSET_USER", "admin")
PASSWORD = os.environ.get("SUPERSET_PASSWORD", "admin")
DATABASE_NAME = "Lakehouse (Spark Thrift)"
DEFAULT_FILE = Path(__file__).resolve().parent.parent / "docs" / "04_CAU_TRUY_VAN_SAN.sql"

HEADER = re.compile(r"^-- ([A-Z]\d+)\. (.+)$", re.MULTILINE)
LABEL_CODE = re.compile(r"^\[([A-Z]\d+)\] ")
PAGE_SIZE = 100


def read_queries(path):
    """Cắt file SQL thành từng câu theo dòng "-- A1. ..."."""
    text = path.read_text(encoding="utf-8")
    headers = list(HEADER.finditer(text))
    queries = {}
    for i, header in enumerate(headers):
        code, title = header.groups()
        end = headers[i + 1].start() if i + 1 < len(headers) else len(text)
        block = text[header.start():end]
        # Bỏ phần sau dấu ";" cuối câu (dòng kẻ của mục kế tiếp).
        body, semicolon, _ = block.rpartition(";")
        if not semicolon:
            sys.exit(f"Câu {code} thiếu dấu ; ở cuối")
        if code in queries:
            sys.exit(f"Mã câu {code} bị trùng trong {path}")
        notes = [
            line[2:].strip() for line in body.splitlines()[1:] if line.startswith("--")
        ]
        schema = re.search(r"\b(bronze|silver|gold)\.", body)
        queries[code] = {
            "label": f"[{code}] {title.strip()}",
            "description": " ".join(notes),
            "schema": schema.group(1) if schema else "gold",
            "sql": "\n".join(
                line for line in body.splitlines() if not line.startswith("--")
            ).strip(),
        }
    if not queries:
        sys.exit(f"Không tìm thấy câu nào dạng '-- A1. ...' trong {path}")
    return queries


def api(method, path, body=None, token=None):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    data = None if body is None else json.dumps(body).encode("utf-8")
    request = urllib.request.Request(URL + path, method=method, data=data, headers=headers)
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.loads(response.read())


def find_database(token):
    for db in api("GET", f"/api/v1/database/?q=(page_size:{PAGE_SIZE})", token=token)["result"]:
        if db["database_name"] == DATABASE_NAME:
            return db["id"]
    sys.exit(f"Superset chưa có database '{DATABASE_NAME}'")


def existing_queries(token):
    """Mã câu -> id của các câu đã import (đọc hết mọi trang)."""
    found, page = {}, 0
    while True:
        rows = api(
            "GET", f"/api/v1/saved_query/?q=(page:{page},page_size:{PAGE_SIZE})", token=token
        )["result"]
        for row in rows:
            match = LABEL_CODE.match(row["label"] or "")
            if match:
                found[match.group(1)] = row["id"]
        if len(rows) < PAGE_SIZE:
            return found
        page += 1


def main():
    parser = argparse.ArgumentParser(description="Import câu truy vấn vào Superset")
    parser.add_argument("sql_file", nargs="?", type=Path, default=DEFAULT_FILE)
    parser.add_argument("--dry-run", action="store_true", help="chỉ liệt kê, không ghi")
    args = parser.parse_args()
    if not args.sql_file.is_file():
        sys.exit(f"Không thấy file: {args.sql_file}")

    queries = read_queries(args.sql_file)
    print(f"Đọc được {len(queries)} câu từ {args.sql_file}")
    if args.dry_run:
        for query in queries.values():
            print(f"  {query['label']}  (schema {query['schema']})")
        return

    try:
        token = api(
            "POST", "/api/v1/security/login",
            {"username": USER, "password": PASSWORD, "provider": "db"},
        )["access_token"]
        database_id = find_database(token)
        existing = existing_queries(token)

        created = updated = 0
        for code, query in queries.items():
            payload = {**query, "db_id": database_id}
            if code in existing:
                api("PUT", f"/api/v1/saved_query/{existing[code]}", payload, token)
                updated += 1
            else:
                api("POST", "/api/v1/saved_query/", payload, token)
                created += 1
            print(f"  {'cập nhật' if code in existing else 'tạo mới '}  {query['label']}")
    except urllib.error.HTTPError as exc:
        sys.exit(f"Superset báo lỗi HTTP {exc.code}: {exc.read().decode('utf-8', 'replace')[:300]}")
    except OSError as exc:
        sys.exit(f"Không kết nối được Superset ở {URL}: {exc}\n"
                 "Bật lên bằng: docker compose up -d superset spark-thrift-server")

    print(f"Xong: tạo mới {created}, cập nhật {updated}. Mở {URL}/savedqueryview/list/")


if __name__ == "__main__":
    main()
