"""Замер времени обслуживания запроса в двух вариантах облачного сервиса.

Запрос: «k (по умолчанию 20) крупнейших заказов региона за 90 дней со строками», ответ в JSON.
  Вариант A (антипаттерн Busy Database): БД сама собирает и форматирует JSON.
  Вариант B (исправленный): БД возвращает плоские строки, JSON собирает приложение.

Эксперименты:
  service — последовательные прогоны, время каждого этапа (законы распределения);
  explain — время выполнения на сервере БД по EXPLAIN ANALYZE (без передачи по сети);
  size    — зависимость времени этапов от объёма ответа (k = 5…160 заказов);
  load    — нагрузочный тест: k параллельных клиентов, пропускная способность и отклик.
"""

import argparse
import os
import csv
import gc
import json
import multiprocessing as mp
import random
import statistics
import time
from datetime import date, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

import psycopg

DSN = f"host={os.environ.get('DB_HOST', '127.0.0.1')} port={os.environ.get('DB_PORT', '5432')} dbname=bench user=bench password=bench"
RESULTS = Path(os.environ.get("RESULTS_DIR", Path(__file__).parent / "results"))

DATE_FROM = date(2023, 1, 1)
DATE_SPAN_DAYS = 1000 - 90  # начало окна выбирается так, чтобы окно целиком попадало в данные
TERRITORIES = 10

TOP_ORDERS_CTE = """
WITH top_orders AS (
    SELECT o.id, o.order_date, o.status, o.total_due, c.name AS customer_name
    FROM sales_order o
    JOIN customer c ON c.id = o.customer_id
    WHERE o.territory_id = %(t)s
      AND o.order_date BETWEEN %(d)s AND %(d)s::date + 90
    ORDER BY o.total_due DESC, o.id
    LIMIT %(k)s
)
"""

# Вариант A: выборка + бизнес-логика + форматирование внутри БД
SQL_A = TOP_ORDERS_CTE + """
SELECT json_build_object(
    'territory', (SELECT name FROM territory WHERE id = %(t)s),
    'period', to_char(%(d)s::date, 'DD.MM.YYYY') || ' - ' || to_char(%(d)s::date + 90, 'DD.MM.YYYY'),
    'orders', json_agg(json_build_object(
        'id', 'SO-' || lpad(t.id::text, 8, '0'),
        'date', to_char(t.order_date, 'DD.MM.YYYY'),
        'customer', upper(t.customer_name),
        'status', CASE t.status WHEN 1 THEN 'Новый' WHEN 2 THEN 'Оплачен'
                                WHEN 3 THEN 'Отгружен' ELSE 'Доставлен' END,
        'total', to_char(t.total_due, 'FM999G999G990D00'),
        'lines', (SELECT json_agg(json_build_object(
                          'no', l.line_no,
                          'product', p.name || ' (' || p.category || ')',
                          'qty', l.qty,
                          'price', to_char(l.unit_price, 'FM999G999G990D00'),
                          'discount', to_char(l.discount * 100, 'FM990') || '%%',
                          'sum', to_char(l.qty * l.unit_price * (1 - l.discount), 'FM999G999G990D00'))
                        ORDER BY l.line_no)
                  FROM order_line l
                  JOIN product p ON p.id = l.product_id
                  WHERE l.order_id = t.id))
        ORDER BY t.total_due DESC, t.id))::text
FROM top_orders t
"""

# Вариант B: только выборка данных
SQL_B = TOP_ORDERS_CTE + """
SELECT t.id, t.order_date, t.status, t.total_due, t.customer_name,
       l.line_no, p.name, p.category, l.qty, l.unit_price, l.discount
FROM top_orders t
JOIN order_line l ON l.order_id = t.id
JOIN product p ON p.id = l.product_id
ORDER BY t.total_due DESC, t.id, l.line_no
"""

STATUS = {1: "Новый", 2: "Оплачен", 3: "Отгружен", 4: "Доставлен"}
CENT = Decimal("0.01")
ONE = Decimal("1")


def money(x):
    return f"{x.quantize(CENT, ROUND_HALF_UP):,.2f}"


def fmt_date(d):
    return d.strftime("%d.%m.%Y")


def format_response(t, d, rows, territories):
    """Та же бизнес-логика и форматирование, что в SQL_A, но на уровне приложения."""
    orders = []
    last_id = None
    for oid, odate, status, total, cname, line_no, pname, pcat, qty, price, disc in rows:
        if oid != last_id:
            order = {
                "id": f"SO-{oid:08d}",
                "date": fmt_date(odate),
                "customer": cname.upper(),
                "status": STATUS.get(status, "Доставлен"),
                "total": money(total),
                "lines": [],
            }
            orders.append(order)
            last_id = oid
        order["lines"].append({
            "no": line_no,
            "product": f"{pname} ({pcat})",
            "qty": qty,
            "price": money(price),
            "discount": f"{(disc * 100).quantize(ONE, ROUND_HALF_UP)}%",
            "sum": money(qty * price * (1 - disc)),
        })
    resp = {
        "territory": territories[t],
        "period": f"{fmt_date(d)} - {fmt_date(d + timedelta(days=90))}",
        "orders": orders,
    }
    return json.dumps(resp, ensure_ascii=False)


def random_params(rng, k=20):
    return {"t": rng.randint(1, TERRITORIES), "d": DATE_FROM + timedelta(days=rng.randint(0, DATE_SPAN_DAYS)), "k": k}


def rows_text_size(rows):
    """Оценка объёма результата варианта B в текстовом протоколе PostgreSQL, байт."""
    return sum(len(str(v).encode()) for row in rows for v in row)


def load_territories(conn):
    return dict(conn.execute("SELECT id, name FROM territory").fetchall())


def run_a(conn, p):
    t0 = time.perf_counter()
    body = conn.execute(SQL_A, p).fetchone()[0]
    return time.perf_counter() - t0, body


def run_b(conn, p, territories):
    t0 = time.perf_counter()
    rows = conn.execute(SQL_B, p).fetchall()
    t1 = time.perf_counter()
    body = format_response(p["t"], p["d"], rows, territories)
    t2 = time.perf_counter()
    return t1 - t0, t2 - t1, rows, body


def exp_service(n, warmup, seed):
    rng = random.Random(seed)
    out = RESULTS / "service_times.csv"
    with psycopg.connect(DSN, autocommit=True) as conn:
        territories = load_territories(conn)
        conn.execute(SQL_A, random_params(rng))  # подготовка плана
        records = []
        checked = 0
        gc.disable()
        for i in range(warmup + n):
            p = random_params(rng)
            a_first = rng.random() < 0.5  # порядок вариантов случайный, чтобы не было систематики кэша
            if a_first:
                t_a, body_a = run_a(conn, p)
                t_bq, t_bapp, rows, body_b = run_b(conn, p, territories)
            else:
                t_bq, t_bapp, rows, body_b = run_b(conn, p, territories)
                t_a, body_a = run_a(conn, p)
            if checked < 200:
                assert json.loads(body_a) == json.loads(body_b), f"ответы вариантов различаются: {p}"
                checked += 1
            if i >= warmup:
                records.append({
                    "i": i - warmup,
                    "territory": p["t"],
                    "date_from": p["d"].isoformat(),
                    "a_first": int(a_first),
                    "t_a_ms": t_a * 1e3,
                    "t_b_query_ms": t_bq * 1e3,
                    "t_b_app_ms": t_bapp * 1e3,
                    "rows_b": len(rows),
                    "bytes_a": len(body_a.encode()),
                    "bytes_b_rows": rows_text_size(rows),
                    "bytes_response": len(body_b.encode()),
                })
            gc.collect()
        gc.enable()
    write_csv(out, records)
    print(f"service: {len(records)} прогонов, ответы A и B совпали в {checked} проверках -> {out}")
    for k in ("t_a_ms", "t_b_query_ms", "t_b_app_ms"):
        v = [r[k] for r in records]
        print(f"  {k}: mean={statistics.mean(v):.3f} median={statistics.median(v):.3f} ms")


def exp_explain(n, seed):
    rng = random.Random(seed)
    out = RESULTS / "explain_times.csv"
    records = []
    with psycopg.connect(DSN, autocommit=True) as conn:
        for i in range(n):
            p = random_params(rng)
            row = {"i": i, "territory": p["t"], "date_from": p["d"].isoformat()}
            for name, sql in (("a", SQL_A), ("b", SQL_B)):
                plan = conn.execute("EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) " + sql, p).fetchone()[0][0]
                row[f"exec_{name}_ms"] = plan["Execution Time"]
                row[f"plan_{name}_ms"] = plan["Planning Time"]
            records.append(row)
    write_csv(out, records)
    print(f"explain: {n} пар -> {out}")
    for k in ("exec_a_ms", "exec_b_ms"):
        v = [r[k] for r in records]
        print(f"  {k}: mean={statistics.mean(v):.3f} median={statistics.median(v):.3f} ms")


def exp_size(levels, reps, seed):
    rng = random.Random(seed)
    out = RESULTS / "size_times.csv"
    records = []
    with psycopg.connect(DSN, autocommit=True) as conn:
        territories = load_territories(conn)
        conn.execute(SQL_A, random_params(rng))
        gc.disable()
        for k in levels:
            for i in range(reps + 10):  # первые 10 прогонов уровня — прогрев
                p = random_params(rng, k)
                t_a, body_a = run_a(conn, p)
                t_bq, t_bapp, rows, body_b = run_b(conn, p, territories)
                if i >= 10:
                    records.append({
                        "k": k, "rows_b": len(rows), "t_a_ms": t_a * 1e3, "t_b_query_ms": t_bq * 1e3,
                        "t_b_app_ms": t_bapp * 1e3, "bytes_response": len(body_b.encode()),
                    })
                gc.collect()
        gc.enable()
    write_csv(out, records)
    print(f"size: {len(records)} прогонов по уровням {levels} -> {out}")


def load_worker(variant, duration, warm, seed):
    """Один клиент = один экземпляр приложения с собственным соединением."""
    rng = random.Random(seed)
    lat, db_lat = [], []
    with psycopg.connect(DSN, autocommit=True) as conn:
        territories = load_territories(conn)
        start = time.perf_counter()
        t_measure, t_end = start + warm, start + warm + duration
        while True:
            now = time.perf_counter()
            if now >= t_end:
                break
            p = random_params(rng)
            if variant == "A":
                t_db, _ = run_a(conn, p)
                t_total = t_db
            else:
                t_db, t_app, _, _ = run_b(conn, p, territories)
                t_total = t_db + t_app
            if now >= t_measure:
                lat.append(t_total)
                db_lat.append(t_db)
    return lat, db_lat


def exp_load(levels, duration, warm, seed):
    out = RESULTS / "load_test.csv"
    ctx = mp.get_context("spawn")
    records = []
    for variant in ("A", "B"):
        for k in levels:
            with ctx.Pool(k) as pool:
                res = pool.starmap(load_worker, [(variant, duration, warm, seed + j) for j in range(k)])
            lat = sorted(x for r in res for x in r[0])
            db_lat = [x for r in res for x in r[1]]
            rec = {
                "variant": variant,
                "clients": k,
                "requests": len(lat),
                "throughput_rps": len(lat) / duration,
                "mean_ms": statistics.mean(lat) * 1e3,
                "p50_ms": lat[len(lat) // 2] * 1e3,
                "p95_ms": lat[int(len(lat) * 0.95)] * 1e3,
                "mean_db_ms": statistics.mean(db_lat) * 1e3,
            }
            records.append(rec)
            print(f"  {variant} k={k:>2}: {rec['throughput_rps']:7.1f} req/s, "
                  f"mean={rec['mean_ms']:7.2f} ms, p95={rec['p95_ms']:7.2f} ms")
    write_csv(out, records)
    print(f"load -> {out}")


def write_csv(path, records):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(records[0].keys()))
        w.writeheader()
        w.writerows(records)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("experiment", choices=["service", "explain", "size", "load", "all"])
    ap.add_argument("--n", type=int, default=1000, help="число прогонов в service")
    ap.add_argument("--warmup", type=int, default=100)
    ap.add_argument("--explain-n", type=int, default=300)
    ap.add_argument("--sizes", default="5,10,20,40,80,160", help="число заказов в ответе в size")
    ap.add_argument("--size-reps", type=int, default=100)
    ap.add_argument("--levels", default="1,2,4,8,16,32", help="число параллельных клиентов в load")
    ap.add_argument("--duration", type=float, default=10.0, help="секунд измерения на уровень нагрузки")
    ap.add_argument("--warm", type=float, default=2.0, help="секунд прогрева на уровень нагрузки")
    ap.add_argument("--seed", type=int, default=2026)
    args = ap.parse_args()

    if args.experiment in ("service", "all"):
        exp_service(args.n, args.warmup, args.seed)
    if args.experiment in ("explain", "all"):
        exp_explain(args.explain_n, args.seed + 1)
    if args.experiment in ("size", "all"):
        exp_size([int(x) for x in args.sizes.split(",")], args.size_reps, args.seed + 2)
    if args.experiment in ("load", "all"):
        exp_load([int(x) for x in args.levels.split(",")], args.duration, args.warm, args.seed + 100)


if __name__ == "__main__":
    main()
