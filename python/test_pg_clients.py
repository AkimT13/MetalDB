"""
test_pg_clients.py — `mdb pgserve` against real PostgreSQL drivers.

Starts the server from the given build directory and exercises psycopg 3 (extended
query protocol: server-side parameter binding, binary results, prepared statements,
named cursors) and psycopg2 (simple query protocol with client-side quoting). Each
driver is skipped if it is not installed.

    python3 python/test_pg_clients.py src/build-cpu      # or src/ for the Metal build
"""
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time

_failed = 0


def check(cond, msg):
    global _failed
    if not cond:
        print(f"  FAIL  {msg}", file=sys.stderr)
        _failed += 1


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_for(port, timeout=5.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError("server did not start")


def run_psycopg3(port):
    try:
        import psycopg
    except ImportError:
        print("SKIP psycopg 3 not installed")
        return
    conn = psycopg.connect(host="127.0.0.1", port=port, user="app", dbname="x", autocommit=True)
    cur = conn.cursor()
    cur.execute("CREATE TABLE people (UINT32, STRING, DOUBLE, INT64)")
    cur.executemany("INSERT INTO people VALUES (%s, %s, %s, %s)",
                    [(i, f"name{i}", i * 1.5, -i * 10_000_000_000) for i in range(1, 51)])
    cur.execute("INSERT INTO people VALUES (%s, %s, %s, %s)", (99, "O'Hara", 0.1, 0))
    check(cur.rowcount == 1, "psycopg3 rowcount")

    cur.execute("SELECT c0, c1, c2, c3 FROM people WHERE c0 BETWEEN %s AND %s ORDER BY c0", (2, 3))
    check([d.type_code for d in cur.description] == [20, 25, 701, 20], "psycopg3 column OIDs")
    check(cur.fetchall() == [(2, "name2", 3.0, -20_000_000_000), (3, "name3", 4.5, -30_000_000_000)],
          "psycopg3 typed rows")

    cur.execute("SELECT c1 FROM people WHERE c1 = %s", ("O'Hara",))
    check(cur.fetchall() == [("O'Hara",)], "psycopg3 string parameter with quote")

    bcur = conn.cursor(binary=True)
    bcur.execute("SELECT c0, c2, count(*) FROM people WHERE c0 <= %s GROUP BY c0, c2 ORDER BY c0", (2,))
    check(bcur.fetchall() == [(1, 1.5, 1), (2, 3.0, 1)], "psycopg3 binary results")

    for i in range(3):
        cur.execute("SELECT count(*) FROM people WHERE c0 > %s", (i,), prepare=True)
        check(cur.fetchone() == (51 - i,), f"psycopg3 prepared statement run {i}")

    with conn.cursor(name="stream") as sc:
        sc.itersize = 7
        sc.execute("SELECT c0 FROM people WHERE c0 <= %s ORDER BY c0", (20,))
        check([r[0] for r in sc] == list(range(1, 21)), "psycopg3 named cursor")

    # Catalog introspection through bound parameters (extended protocol).
    cur.execute("SELECT column_name, data_type FROM information_schema.columns WHERE table_name = %s", ("people",))
    check(cur.fetchall() == [("c0", "bigint"), ("c1", "text"), ("c2", "double precision"), ("c3", "bigint")],
          "psycopg3 information_schema.columns")
    cur.execute("SELECT version()")
    check("MetalDB" in cur.fetchone()[0], "psycopg3 version()")

    # Joins through the extended protocol: describe, bound parameters, typed columns.
    cur.execute("CREATE TABLE pets (UINT32, STRING)")
    cur.execute("INSERT INTO pets VALUES (1, 'rex'), (2, 'tom'), (2, 'kit'), (77, 'nobody')")
    cur.execute("SELECT p.c1, o.c1, p.c2 FROM people p JOIN pets o ON p.c0 = o.c0 "
                "WHERE p.c0 <= %s ORDER BY o.c1", (2,))
    check([d.name for d in cur.description] == ["p.c1", "o.c1", "p.c2"], "psycopg3 join column names")
    check([d.type_code for d in cur.description] == [25, 25, 701], "psycopg3 join column OIDs")
    check(cur.fetchall() == [("name2", "kit", 3.0), ("name1", "rex", 1.5), ("name2", "tom", 3.0)],
          "psycopg3 join rows")
    try:
        cur.execute("SELECT c1 FROM people p JOIN pets o ON p.c0 = o.c0")
        check(False, "psycopg3 ambiguous column should raise")
    except psycopg.Error as ex:
        check(ex.sqlstate == "42702", "psycopg3 ambiguous column SQLSTATE")

    # NULLs: bound None parameters, NULL results in text and binary format.
    cur.execute("CREATE TABLE maybe (UINT32, STRING, DOUBLE)")
    cur.executemany("INSERT INTO maybe VALUES (%s, %s, %s)", [(1, None, 2.5), (None, "x", None), (3, "", None)])
    cur.execute("SELECT c0, c1, c2 FROM maybe ORDER BY c0")
    check(cur.fetchall() == [(1, None, 2.5), (3, "", None), (None, "x", None)], "psycopg3 NULL results")
    cur.execute("SELECT count(*) FROM maybe WHERE c1 IS NULL OR c2 = %s", (None,))
    check(cur.fetchone() == (1,), "psycopg3 = NULL parameter matches nothing")
    bcur = conn.cursor(binary=True)
    bcur.execute("SELECT c0, c2, sum(c2) FROM maybe WHERE c0 IS NULL OR c0 = %s GROUP BY c0, c2 ORDER BY c0", (3,))
    check(bcur.fetchall() == [(3, None, None), (None, None, None)], "psycopg3 binary NULLs")
    cur.execute("CREATE TABLE strict (c0 UINT32 NOT NULL, c1 STRING)")
    cur.execute("SELECT column_name, is_nullable FROM information_schema.columns WHERE table_name = %s", ("strict",))
    check(cur.fetchall() == [("c0", "NO"), ("c1", "YES")], "psycopg3 is_nullable reflects NOT NULL")
    try:
        cur.execute("INSERT INTO strict VALUES (%s, %s)", (None, "x"))
        check(False, "psycopg3 NOT NULL violation should raise")
    except psycopg.Error as ex:
        check(ex.sqlstate == "23502", "psycopg3 not_null_violation SQLSTATE")
    cur.execute("SELECT p.c0, o.c1 FROM people p LEFT JOIN pets o ON p.c0 = o.c0 WHERE p.c0 BETWEEN %s AND %s "
                "ORDER BY p.c0, o.c1", (2, 3))
    check(cur.fetchall() == [(2, "kit"), (2, "tom"), (3, None)], "psycopg3 LEFT JOIN NULLs")
    cur.execute("SELECT c0 * 2 AS dbl, c2 / 2, c1 || '!' FROM people WHERE c0 = %s", (4,))
    check([d.name for d in cur.description] == ["dbl", "c2 / 2", "c1 || '!'"], "psycopg3 expression column names")
    check([d.type_code for d in cur.description] == [20, 701, 25], "psycopg3 expression column OIDs")
    check(cur.fetchall() == [(8, 3.0, "name4!")], "psycopg3 expression values")
    cur.execute("SELECT c0 %% 2 AS p, count(*) FROM people WHERE c0 <= %s GROUP BY p ORDER BY p", (4,))
    check(cur.fetchall() == [(0, 2), (1, 2)], "psycopg3 GROUP BY alias")
    cur.execute("SELECT c0 %% 2, count(*) FROM people GROUP BY 1 HAVING count(*) > %s ORDER BY 1", (25,))
    check(cur.fetchall() == [(1, 26)], "psycopg3 HAVING with a parameter")
    cur.execute("UPDATE maybe SET c1 = %s WHERE c0 = %s", (None, 3))
    cur.execute("SELECT count(c1) FROM maybe")
    check(cur.fetchone() == (1,), "psycopg3 UPDATE to NULL parameter")

    try:
        cur.execute("SELECT * FROM missing WHERE c0 = %s", (1,))
        check(False, "psycopg3 missing table should raise")
    except psycopg.Error as ex:
        check(ex.sqlstate == "42P01", "psycopg3 SQLSTATE")
    conn.close()
    print("PASS psycopg 3")


def run_psycopg2(port):
    try:
        import psycopg2
    except ImportError:
        print("SKIP psycopg2 not installed")
        return
    conn = psycopg2.connect(host="127.0.0.1", port=port, user="app", dbname="x")
    cur = conn.cursor()
    cur.execute("SELECT count(*), sum(c0) FROM people WHERE c1 != %s", ("O'Hara",))
    check(cur.fetchone() == (50, 1275), "psycopg2 aggregate")
    cur.execute("CREATE TABLE maybe2 (UINT32, STRING)")
    cur.execute("INSERT INTO maybe2 VALUES (%s, %s), (%s, %s)", (None, "x", 2, None))
    cur.execute("SELECT c0, c1 FROM maybe2 ORDER BY c0")
    check(cur.fetchall() == [(2, None), (None, "x")], "psycopg2 NULL parameters and results")
    conn.commit()

    # psycopg2 runs every statement inside BEGIN (autocommit off): real transactions now.
    cur.execute("DELETE FROM people WHERE c0 <= %s", (10,))
    cur.execute("SELECT count(*) FROM people")
    check(cur.fetchone() == (41,), "psycopg2 sees its uncommitted delete")
    other = psycopg2.connect(host="127.0.0.1", port=port, user="app", dbname="x")
    other.autocommit = True
    ocur = other.cursor()
    ocur.execute("SELECT count(*) FROM people")
    check(ocur.fetchone() == (51,), "psycopg2 other connection does not see it")
    conn.rollback()
    cur.execute("SELECT count(*) FROM people")
    check(cur.fetchone() == (51,), "psycopg2 rollback restores rows")
    cur.execute("UPDATE people SET c1 = %s WHERE c0 = %s", ("renamed", 1))
    conn.commit()
    ocur.execute("SELECT c1 FROM people WHERE c0 = 1")
    check(ocur.fetchone() == ("renamed",), "psycopg2 commit is visible to others")
    other.close()
    conn.close()
    print("PASS psycopg2")


def main():
    build_dir = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(__file__), "..", "src")
    mdb = os.path.abspath(os.path.join(build_dir, "mdb"))
    data = tempfile.mkdtemp(prefix="mdb_pgclients_")
    port = free_port()
    server = subprocess.Popen([mdb, "pgserve", str(port), "--data-dir", data], stdout=subprocess.DEVNULL)
    try:
        wait_for(port)
        run_psycopg3(port)
        run_psycopg2(port)
    finally:
        server.terminate()
        code = server.wait(timeout=10)
        check(code == 0, f"server exit code {code}")
        shutil.rmtree(data, ignore_errors=True)
    if _failed:
        print(f"\n{_failed} check(s) FAILED", file=sys.stderr)
        sys.exit(1)
    print("All PostgreSQL client tests passed.")


if __name__ == "__main__":
    main()
