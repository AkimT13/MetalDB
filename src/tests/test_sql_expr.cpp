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

void expectHeaders(Engine& e, const std::string& sql, const std::vector<std::string>& headers,
                   const std::vector<ColType>& types) {
    const auto r = run(e, sql);
    check(r.headers == headers, "headers of " + sql);
    check(r.types == types, "types of " + sql);
    const auto d = describeMiniSQL(e, sql);
    check(d.headers == headers && d.types == types, "describe of " + sql);
}

void testSelect(Engine& e) {
    expect(e, "SELECT c0, c0 + c1, c1 * 2 AS dbl, c2 || '!' FROM t ORDER BY c0",
           {{"1", "11", "20", "ada!"}, {"2", "-1", "-6", "bob!"}, {"3", "NULL", "NULL", "cy!"},
            {"4", "11", "14", "NULL"}, {"5", "5", "0", "eve!"}});
    expectHeaders(e, "SELECT c0, c0 + c1, c1 * 2 AS dbl, c2 || '!' FROM t", {"c0", "c0 + c1", "dbl", "c2 || '!'"},
                  {ColType::UINT32, ColType::INT64, ColType::INT64, ColType::STRING});
    expect(e, "SELECT c0 / 2, c0 / 2.0, c0 % 3, -c0, abs(c3), round(c3, 1) FROM t WHERE c0 = 5",
           {{"2", "2.5", "2", "-5", "0.4", "0.4"}});
    expect(e, "SELECT 1 + 2 AS three, 'a' || 'b' AS ab, coalesce(c1, -1) FROM t WHERE c0 = 3", {{"3", "ab", "-1"}});
    expect(e, "SELECT *, c0 * 10 FROM t WHERE c0 = 1", {{"1", "10", "ada", "1.5", "10"}});
    // ORDER BY an expression that is not selected, an alias, and an alias on the simple path.
    expect(e, "SELECT c0 FROM t ORDER BY c3 * -1", ids({"3", "1", "5", "2", "4"}));
    expect(e, "SELECT c0, c0 * c0 AS sq FROM t ORDER BY sq DESC LIMIT 2", {{"5", "25"}, {"4", "16"}});
    expect(e, "SELECT c0 AS id FROM t ORDER BY id DESC LIMIT 2", ids({"5", "4"}));
    expectHeaders(e, "SELECT c0 AS id, c2 name FROM t", {"id", "name"}, {ColType::UINT32, ColType::STRING});
    expect(e, "SELECT DISTINCT c0 % 2 FROM t", ids({"0", "1"}));
    // Aggregates of expressions and expressions of aggregates.
    expect(e, "SELECT SUM(c0 * 2), AVG(c0 + 0.5), MAX(length(c2)), COUNT(c1 + 1) FROM t", {{"30", "3.5", "3", "4"}});
    expect(e, "SELECT SUM(c0) / COUNT(*), SUM(c1) * 1.0 / COUNT(c1), MAX(c0) - MIN(c0) FROM t", {{"3", "3.5", "4"}});
    expectHeaders(e, "SELECT SUM(c0) / COUNT(*) AS mean FROM t", {"mean"}, {ColType::INT64});
    // GROUP BY an expression, a position, or an alias; expressions over group keys.
    const Rows parity = {{"0", "2", "6"}, {"1", "3", "9"}};
    expect(e, "SELECT c0 % 2 AS parity, COUNT(*), SUM(c0) FROM t GROUP BY c0 % 2", parity);
    expect(e, "SELECT c0 % 2, COUNT(*), SUM(c0) FROM t GROUP BY 1", parity);
    expect(e, "SELECT c0 % 2 AS p, COUNT(*), SUM(c0) FROM t GROUP BY p", parity);
    expect(e, "SELECT (c0 % 2) * 10, COUNT(*) FROM t GROUP BY c0 % 2", {{"0", "2"}, {"10", "3"}});
    expect(e, "SELECT c1 + 1, COUNT(*) FROM t GROUP BY c1 + 1",
           {{"-2", "1"}, {"1", "1"}, {"8", "1"}, {"11", "1"}, {"NULL", "1"}});
    expect(e, "SELECT c0 * 2 FROM t GROUP BY c0 ORDER BY 1 DESC LIMIT 1", ids({"10"}));
    // ORDER BY an aggregate that is not selected.
    expect(e, "SELECT c2 FROM t WHERE c2 IS NOT NULL GROUP BY c2 ORDER BY COUNT(*) DESC, c2",
           ids({"ada", "bob", "cy", "eve"}));
    check(planHas(e, "SELECT c0 % 2, COUNT(*) FROM t GROUP BY c0 % 2", "Aggregate: CPU hash aggregation on (c0 % 2)"),
          "EXPLAIN group-by expression");
    // COPY of an expression query; a transaction's pending rows feed expressions.
    run(e, "COPY (SELECT c0, c0 * 1.5 AS x FROM t WHERE c0 <= 2 ORDER BY c0) TO 'expr.csv' WITH HEADER");
    Session s(e);
    s.execute("BEGIN");
    s.execute("INSERT INTO t VALUES (6, 1, 'x', 1)");
    check(s.execute("SELECT SUM(c0 * 2) FROM t").rows == Rows({{"42"}}), "SELECT expression over pending rows");
    s.execute("ROLLBACK");

    expectError(e, "SELECT c1 + 1, COUNT(*) FROM t", "column c1 must appear in GROUP BY");
    expectError(e, "SELECT DISTINCT c0 + 1, COUNT(*) FROM t", "SELECT DISTINCT cannot be combined");
    expectError(e, "SELECT c2 + 1 FROM t", "operator + needs numbers");
    expectError(e, "SELECT c0 FROM t ORDER BY nosuch", "column \"nosuch\" does not exist");
    expectError(e, "SELECT c0 FROM t GROUP BY 9", "GROUP BY position 9 is not in select list");
    expectError(e, "SELECT SUM(COUNT(*)) FROM t", "cannot be nested");
    expectError(e, "SELECT c0 FROM t GROUP BY COUNT(*)", "aggregate functions are not allowed in GROUP BY");
}

void testHaving(Engine& e) {
    expect(e, "SELECT c0 % 2, COUNT(*) FROM t GROUP BY c0 % 2 HAVING COUNT(*) > 2", {{"1", "3"}});
    expect(e, "SELECT c0 % 2 AS p FROM t GROUP BY p HAVING SUM(c0) >= 6 AND MIN(c0) > 1", ids({"0"}));
    expect(e, "SELECT c1 FROM t GROUP BY c1 HAVING c1 > 0 ORDER BY 1", ids({"7", "10"}));  // on a group key
    expect(e, "SELECT c0 % 2 FROM t GROUP BY c0 % 2 HAVING MAX(c0) - MIN(c0) = 2", ids({"0"}));  // not selected
    // Without GROUP BY the whole table is one group.
    expect(e, "SELECT COUNT(*) FROM t HAVING COUNT(*) > 10", {});
    expect(e, "SELECT COUNT(*) FROM t HAVING COUNT(*) > 1", {{"5"}});
    // Three-valued logic: SUM over only NULLs is NULL, so NOT (... > 0) is UNKNOWN there.
    expect(e, "SELECT c1 + 1 AS k, COUNT(*) FROM t GROUP BY c1 + 1 HAVING NOT (SUM(c3) > 0)", {{"-2", "1"}});
    expect(e, "SELECT c1 + 1 AS k FROM t GROUP BY c1 + 1 HAVING SUM(c3) IS NULL", ids({"8"}));
    expect(e, "SELECT c0 % 3 AS m, SUM(c0) FROM t GROUP BY m HAVING SUM(c0) BETWEEN 5 AND 7", {{"1", "5"}, {"2", "7"}});
    expect(e, "SELECT c0 % 3 AS m, SUM(c0) FROM t GROUP BY m HAVING COUNT(*) IN (1) OR c0 % 3 = 2",
           {{"0", "3"}, {"2", "7"}});
    expect(e, "SELECT c0 % 2, COUNT(*) FROM t GROUP BY c0 % 2 HAVING COUNT(*) > 1 ORDER BY 2 DESC LIMIT 1", {{"1", "3"}});
    check(planHas(e, "SELECT c0 % 2 FROM t GROUP BY c0 % 2 HAVING COUNT(*) > 2", "2 groups, 1 kept by HAVING"),
          "EXPLAIN reports HAVING");
    expectError(e, "SELECT c0 FROM t GROUP BY c0 HAVING c1 > 1", "column c1 must appear in GROUP BY");
    expectError(e, "SELECT c0 % 2 AS p FROM t GROUP BY p HAVING p > 0", "expected column reference like c0");
    expectError(e, "SELECT c0 FROM t GROUP BY c0 HAVING SUM(c2) > 1", "sum(c2) requires a numeric column");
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
    expect(e, "SELECT a.c0, a.c1 + b.c1 AS total FROM a JOIN b ON a.c0 = b.c0 ORDER BY total DESC",
           {{"2", "16"}, {"3", "9"}, {"1", "6"}});
    expectHeaders(e, "SELECT a.c0 + b.c0, COUNT(*) FROM a JOIN b ON a.c0 = b.c0 GROUP BY a.c0 + b.c0",
                  {"a.c0 + b.c0", "count(*)"}, {ColType::INT64, ColType::INT64});
    expect(e, "SELECT a.c0 + b.c0, COUNT(*) FROM a JOIN b ON a.c0 = b.c0 GROUP BY a.c0 + b.c0",
           {{"2", "1"}, {"4", "1"}, {"6", "1"}});
    expect(e, "SELECT a.c0 % 2, SUM(b.c1) FROM a JOIN b ON a.c0 = b.c0 GROUP BY a.c0 % 2 HAVING SUM(b.c1) > 5",
           {{"0", "10"}});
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
        testSelect(e);
        testHaving(e);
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
