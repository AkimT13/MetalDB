// Scalar expressions: arithmetic, ||, functions, constant folding, and their use in
// WHERE (table scans, transactions, joins), UPDATE ... SET, and INSERT ... VALUES.
#include "../Engine.hpp"
#include "../MiniSQL.hpp"
#include "../Session.hpp"

#include <cstdio>
#include <cstdlib>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

const char* kDir = "/tmp/mdb_test_sql_expr";

using Rows = std::vector<std::vector<std::string>>;

int failures = 0;
void check(bool ok, const std::string& what) {
    if (!ok) {
        std::fprintf(stderr, "FAIL: %s\n", what.c_str());
        ++failures;
    }
}

MiniSQLResult run(Engine& e, const std::string& sql, const sql::Params* p = nullptr) { return executeMiniSQL(e, sql, p); }

// "NULL" in `want` marks a NULL cell.
void expect(Engine& e, const std::string& sql, const Rows& want, const sql::Params* p = nullptr) {
    MiniSQLResult r;
    try {
        r = run(e, sql, p);
    } catch (const std::exception& ex) {
        check(false, sql + " threw: " + ex.what());
        return;
    }
    bool ok = r.rows.size() == want.size();
    for (size_t i = 0; ok && i < want.size(); ++i) {
        ok = r.rows[i].size() == want[i].size();
        for (size_t c = 0; ok && c < want[i].size(); ++c)
            ok = want[i][c] == "NULL" ? r.isNull(i, c) : (!r.isNull(i, c) && r.rows[i][c] == want[i][c]);
    }
    if (!ok) {
        std::string got;
        for (size_t i = 0; i < r.rows.size(); ++i) {
            got += "  [";
            for (size_t c = 0; c < r.rows[i].size(); ++c) got += (c ? ", " : "") + (r.isNull(i, c) ? "NULL" : r.rows[i][c]);
            got += "]\n";
        }
        check(false, sql + "\n got:\n" + got);
    }
}

void expectError(Engine& e, const std::string& sql, const std::string& needle) {
    try {
        run(e, sql);
        check(false, sql + " should fail with '" + needle + "'");
    } catch (const std::invalid_argument& ex) {
        check(std::string(ex.what()).find(needle) != std::string::npos, sql + ": error '" + ex.what() + "'");
    }
}

bool planHas(Engine& e, const std::string& sql, const std::string& needle) {
    for (const auto& row : run(e, "EXPLAIN " + sql).rows)
        if (row[0].find(needle) != std::string::npos) return true;
    return false;
}

Rows ids(std::initializer_list<const char*> v) {
    Rows r;
    for (const char* s : v) r.push_back({s});
    return r;
}

void setup(Engine& e) {
    std::system((std::string("rm -rf ") + kDir + " && mkdir -p " + kDir).c_str());
    e.setDataDir(kDir);
    run(e, "CREATE TABLE t (c0 UINT32, c1 INT64, c2 STRING, c3 DOUBLE)");
    run(e, "INSERT INTO t VALUES (1, 10, 'ada', 1.5), (2, -3, 'bob', -2.25), (3, NULL, 'cy', 2.5),"
           " (4, 7, NULL, NULL), (5, 0, 'eve', 0.4)");
}

void testWhere(Engine& e) {
    const std::string q = "SELECT c0 FROM t WHERE ";
    expect(e, q + "c0 + c1 > 10 ORDER BY c0", ids({"1", "4"}));
    expect(e, q + "c1 * 2 = -6", ids({"2"}));
    expect(e, q + "-c0 < -2 ORDER BY c0", ids({"3", "4", "5"}));
    expect(e, q + "c0 % 2 = 0 ORDER BY c0", ids({"2", "4"}));
    expect(e, q + "(c0 + 1) * 2 > 7 ORDER BY c0", ids({"3", "4", "5"}));
    expect(e, q + "c0 + 1 * 2 = 3", ids({"1"}));  // precedence: c0 + (1 * 2)
    expect(e, q + "c2 || 'x' = 'adax'", ids({"1"}));
    expect(e, q + "length(c2) = 3 ORDER BY c0", ids({"1", "2", "5"}));
    expect(e, q + "upper(c2) = 'BOB' AND lower(upper(c2)) = c2", ids({"2"}));
    expect(e, q + "coalesce(c1, 0) = 0 ORDER BY c0", ids({"3", "5"}));
    expect(e, q + "abs(c3) > 2 ORDER BY c0", ids({"2", "3"}));
    expect(e, q + "round(c3) = 3", ids({"3"}));  // 2.5 rounds away from zero
    expect(e, q + "round(c3 * 10, -1) = 20", ids({"1"}));
    expect(e, q + "nullif(c1, 0) IS NULL ORDER BY c0", ids({"3", "5"}));
    expect(e, q + "c1 + c0 IS NOT NULL AND c3 IS NULL", ids({"4"}));
    // Three-valued logic: NULL arithmetic is UNKNOWN, NOT keeps it UNKNOWN.
    expect(e, q + "NOT (c1 + 1 > 5) ORDER BY c0", ids({"2", "5"}));
    // BETWEEN / IN with expressions.
    expect(e, q + "c0 BETWEEN c1 AND c1 + 5 ORDER BY c0", ids({"2", "5"}));
    expect(e, q + "c0 * 2 IN (4, 8) ORDER BY c0", ids({"2", "4"}));
    expect(e, q + "c0 * 2 NOT IN (4, 8) ORDER BY c0", ids({"1", "3", "5"}));
    expect(e, q + "c0 < c1 / 2 ORDER BY c0", ids({"1"}));  // integer division: 10 / 2 = 5, 7 / 2 = 3
    // Tokens: "c0 -1" is subtraction, "= -1" a negative literal.
    expect(e, q + "c0 -1 = 1", ids({"2"}));
    expect(e, q + "c1=-3", ids({"2"}));
    expect(e, q + "c0 - -1 = 2", ids({"1"}));
    // Constant expressions fold to literals and keep the fast scan paths.
    expect(e, "SELECT COUNT(*) FROM t WHERE 2 + 3 * 4 = 14", {{"5"}});
    check(planHas(e, q + "c0 > 10 * 2 - 18", "c0 > 2: range scan"), "folded comparison keeps the range scan");
    check(planHas(e, q + "c0 BETWEEN 1 + 1 AND 2 * 2", "c0 BETWEEN 2 AND 4: range scan"), "folded BETWEEN");
    check(planHas(e, q + "c0 + c1 > 10", "c0 + c1 > 10: CPU scan evaluating the expression per row"),
          "expression access path");
    expect(e, "SELECT c0 FROM t WHERE (c0 = 1 OR c0 = 2) AND (c0 + 0) * 1 >= 2", ids({"2"}));
    // Bound parameters take their type from the other side.
    const sql::Params p1 = {std::string("1"), std::string("5")};
    expect(e, q + "c0 + $1 >= $2 ORDER BY c0", ids({"4", "5"}), &p1);
    const sql::Params p2 = {std::string("BOB")};
    expect(e, q + "upper(c2) = $1", ids({"2"}), &p2);
    // DELETE takes expressions too (checked inside a rolled-back transaction).
    Session s(e);
    s.execute("BEGIN");
    s.execute("DELETE FROM t WHERE c0 * 10 > c1 * 2 + 25");
    check(s.execute("SELECT COUNT(*) FROM t").rows == Rows({{"2"}}), "DELETE with an expression");
    s.execute("ROLLBACK");
}

void testErrors(Engine& e) {
    expectError(e, "SELECT c0 FROM t WHERE c1 / (c0 - 1) > 0", "division by zero");
    expectError(e, "SELECT c0 FROM t WHERE 1 / 0 = 1", "division by zero");
    expectError(e, "SELECT c0 FROM t WHERE c1 * 9223372036854775807 > 0", "bigint out of range");
    expectError(e, "SELECT c0 FROM t WHERE c2 + 1 > 0", "operator + needs numbers");
    expectError(e, "SELECT c0 FROM t WHERE c2 || 'a' > 5", "cannot compare");
    expectError(e, "SELECT c0 FROM t WHERE count(*) > 1", "aggregate functions are not allowed in WHERE");
    expectError(e, "SELECT c0 FROM t WHERE foo(c0) = 1", "unknown function: foo");
    expectError(e, "SELECT c0 FROM t WHERE abs(c0, 1) = 1", "wrong number of arguments to abs()");
    expectError(e, "SELECT c0 FROM t WHERE length(c0) = 1", "length() needs text");
    expectError(e, "SELECT c0 FROM t WHERE c9 + 1 = 1", "out of bounds");
    expectError(e, "SELECT c0 FROM t WHERE c0 + = 1", "expected an expression");
}

void testUpdateInsert(Engine& e) {
    run(e, "UPDATE t SET c1 = c1 * 2 + 1, c2 = c2 || '!' WHERE c0 <= 2");
    expect(e, "SELECT c1, c2 FROM t WHERE c0 <= 2 ORDER BY c0", {{"21", "ada!"}, {"-5", "bob!"}});
    run(e, "UPDATE t SET c3 = c3 * 2 WHERE c0 = 3");
    expect(e, "SELECT c3 FROM t WHERE c0 = 3", {{"5"}});
    run(e, "UPDATE t SET c1 = c1 + NULL WHERE c0 = 4");  // NULL propagates
    expect(e, "SELECT c1 FROM t WHERE c0 = 4", {{"NULL"}});

    run(e, "CREATE TABLE u (c0 UINT32, c1 INT64, c2 DOUBLE)");
    run(e, "INSERT INTO u VALUES (1 + 2, -(3), 10 / 4.0), (7 / 2, 2 * -4, 1.5 * 2)");
    expect(e, "SELECT * FROM u ORDER BY c0", {{"3", "-3", "2.5"}, {"3", "-8", "3"}});
    run(e, "DELETE FROM u WHERE c1 = -8");
    run(e, "UPDATE u SET c1 = c2 + 0.1");  // DOUBLE → INT64 rounds: 2.6 → 3
    expect(e, "SELECT c1 FROM u", {{"3"}});
    run(e, "UPDATE u SET c1 = (c0 - 10) % 3, c2 = c0 / 2");  // -7 % 3 = -1; 3 / 2 = 1 (integer)
    expect(e, "SELECT c1, c2 FROM u", {{"-1", "1"}});
    expectError(e, "UPDATE u SET c0 = c1 - 10", "value out of UINT32 range for column c0");
    expectError(e, "UPDATE t SET c2 = c0 + 1 WHERE c0 = 999", "column c2 is STRING but the expression is INT64");
    expectError(e, "UPDATE t SET c1 = count(*)", "aggregate functions are not allowed in UPDATE");
    expectError(e, "INSERT INTO u VALUES (c0, 1, 1)", "VALUES must be constants");
    expect(e, "SELECT COUNT(*) FROM u", {{"1"}});

    // UPDATE expressions inside a transaction read pending values.
    Session s(e);
    s.execute("BEGIN");
    s.execute("UPDATE u SET c1 = c1 + 100");
    s.execute("UPDATE u SET c1 = c1 * 2");
    check(s.execute("SELECT c1 FROM u").rows == Rows({{"198"}}), "UPDATE sees pending values");
    s.execute("ROLLBACK");
    expect(e, "SELECT c1 FROM u", {{"-1"}});
}

void testJoins(Engine& e) {
    run(e, "CREATE TABLE a (c0 UINT32, c1 UINT32)");
    run(e, "CREATE TABLE b (c0 UINT32, c1 UINT32)");
    run(e, "INSERT INTO a VALUES (1, 5), (2, 6), (3, 9)");
    run(e, "INSERT INTO b VALUES (1, 1), (2, 10), (3, 0)");
    expect(e, "SELECT a.c0 FROM a JOIN b ON a.c0 = b.c0 WHERE a.c1 + b.c1 > 7 ORDER BY 1", ids({"2", "3"}));
    const std::string pushed = "SELECT a.c0 FROM a JOIN b ON a.c0 = b.c0 WHERE a.c1 * 2 > 11 AND b.c1 - a.c0 >= 0";
    expect(e, pushed, ids({"2"}));
    check(planHas(e, pushed, "Filter: c1 * 2 > 11"), "single-table expression pushed into the scan");
    check(planHas(e, pushed, "Filter (joined rows): b.c1 - a.c0 >= 0"), "cross-table expression after the join");
    run(e, "INSERT INTO a VALUES (4, 1)");
    expect(e, "SELECT a.c0, b.c0 FROM a LEFT JOIN b ON a.c0 = b.c0 WHERE coalesce(b.c1, 99) = 99", {{"4", "NULL"}});
}

}  // namespace

int main() {
    {
        Engine e;
        setup(e);
        testWhere(e);
        testErrors(e);
        testUpdateInsert(e);
        testJoins(e);
    }
    if (failures) {
        std::fprintf(stderr, "test_sql_expr: %d failure(s)\n", failures);
        return 1;
    }
    std::system((std::string("rm -rf ") + kDir).c_str());
    std::printf("test_sql_expr: passed\n");
    return 0;
}
