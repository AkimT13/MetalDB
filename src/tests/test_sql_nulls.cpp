// SQL NULL semantics: the NULL literal, IS [NOT] NULL, three-valued WHERE logic
// (checked against an independent reference evaluator over random predicate
// trees, on the CPU and the forced GPU scan path), aggregates ignoring NULLs,
// NULL group keys, ORDER BY null placement, DISTINCT, joins, transactions, and
// persistence.
#include "../Engine.hpp"
#include "../MiniSQL.hpp"
#include "../QuerySession.hpp"
#include "../Session.hpp"
#include "../Table.hpp"
#include "../TableTools.hpp"

#include <fstream>

#include <cstdio>
#include <cstdlib>
#include <functional>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

const char* kDir = "/tmp/mdb_test_sql_nulls";

using Rows = std::vector<std::vector<std::string>>;
using Nulls = std::vector<std::vector<bool>>;

int failures = 0;
void check(bool ok, const std::string& what) {
    if (!ok) {
        std::fprintf(stderr, "FAIL: %s\n", what.c_str());
        ++failures;
    }
}

std::string show(const MiniSQLResult& r) {
    std::string out;
    for (size_t i = 0; i < r.rows.size(); ++i) {
        out += "  [";
        for (size_t c = 0; c < r.rows[i].size(); ++c) out += (c ? ", " : "") + (r.isNull(i, c) ? "NULL" : r.rows[i][c]);
        out += "]\n";
    }
    return out;
}

MiniSQLResult run(Engine& e, const std::string& sql) { return executeMiniSQL(e, sql); }

// Expected rows where "NULL" marks a NULL cell (no test value is the text NULL).
void expect(Engine& e, const std::string& sql, const Rows& want) {
    MiniSQLResult r;
    try {
        r = run(e, sql);
    } catch (const std::exception& ex) {
        check(false, sql + " threw: " + ex.what());
        return;
    }
    bool ok = r.rows.size() == want.size();
    for (size_t i = 0; ok && i < want.size(); ++i) {
        ok = r.rows[i].size() == want[i].size();
        for (size_t c = 0; ok && c < want[i].size(); ++c) {
            const bool wantNull = want[i][c] == "NULL";
            ok = r.isNull(i, c) == wantNull && (wantNull ? r.rows[i][c].empty() : r.rows[i][c] == want[i][c]);
        }
    }
    if (!ok) {
        std::string w;
        for (const auto& row : want) {
            w += "  [";
            for (size_t c = 0; c < row.size(); ++c) w += (c ? ", " : "") + row[c];
            w += "]\n";
        }
        check(false, sql + "\n got:\n" + show(r) + " want:\n" + w);
    }
}

bool planHas(Engine& e, const std::string& sql, const std::string& needle) {
    for (const auto& row : run(e, "EXPLAIN " + sql).rows)
        if (row[0].find(needle) != std::string::npos) return true;
    return false;
}

void setup(Engine& e) {
    std::system((std::string("rm -rf ") + kDir + " && mkdir -p " + kDir).c_str());
    e.setDataDir(kDir);
    run(e, "CREATE TABLE t (c0 UINT32, c1 UINT32, c2 STRING, c3 DOUBLE)");
    run(e, "INSERT INTO t VALUES (1, 10, 'a', 1.5), (2, NULL, 'b', NULL), (3, 30, NULL, 3.5),"
           " (4, NULL, NULL, NULL), (5, 10, 'a', 0)");
}

void testBasics(Engine& e) {
    expect(e, "SELECT * FROM t ORDER BY c0",
           {{"1", "10", "a", "1.5"}, {"2", "NULL", "b", "NULL"}, {"3", "30", "NULL", "3.5"},
            {"4", "NULL", "NULL", "NULL"}, {"5", "10", "a", "0"}});
    expect(e, "SELECT c0 FROM t WHERE c1 IS NULL ORDER BY c0", {{"2"}, {"4"}});
    expect(e, "SELECT c0 FROM t WHERE c2 IS NOT NULL ORDER BY c0", {{"1"}, {"2"}, {"5"}});
    expect(e, "SELECT c0 FROM t WHERE c3 IS NULL AND c2 IS NOT NULL", {{"2"}});
    // Comparisons never match NULL: =, !=, <, BETWEEN, IN, and their negations.
    expect(e, "SELECT c0 FROM t WHERE c1 != 10 ORDER BY c0", {{"3"}});
    expect(e, "SELECT c0 FROM t WHERE c2 <> 'a' ORDER BY c0", {{"2"}});
    expect(e, "SELECT c0 FROM t WHERE NOT (c1 = 10) ORDER BY c0", {{"3"}});
    expect(e, "SELECT c0 FROM t WHERE c1 NOT BETWEEN 0 AND 15 ORDER BY c0", {{"3"}});
    expect(e, "SELECT c0 FROM t WHERE c1 NOT IN (30) ORDER BY c0", {{"1"}, {"5"}});
    expect(e, "SELECT c0 FROM t WHERE c3 < 2 ORDER BY c0", {{"1"}, {"5"}});
    // NOT (a AND b) is TRUE when either side is FALSE, even if the other is NULL.
    expect(e, "SELECT c0 FROM t WHERE NOT (c1 = 10 AND c2 = 'zzz') ORDER BY c0", {{"1"}, {"2"}, {"3"}, {"5"}});
    expect(e, "SELECT c0 FROM t WHERE NOT (c1 = 30 AND c2 = 'b') ORDER BY c0", {{"1"}, {"5"}});
    expect(e, "SELECT c0 FROM t WHERE NOT (c1 = 30 OR c2 = 'b') ORDER BY c0", {{"1"}, {"5"}});
    // Comparing with the NULL literal is UNKNOWN; IN keeps its non-NULL members.
    expect(e, "SELECT c0 FROM t WHERE c1 = NULL", {});
    expect(e, "SELECT c0 FROM t WHERE NOT (c1 = NULL)", {});
    expect(e, "SELECT c0 FROM t WHERE c1 IN (30, NULL)", {{"3"}});
    expect(e, "SELECT c0 FROM t WHERE c1 NOT IN (30, NULL)", {});
    // Column-to-column comparisons with a NULL side are UNKNOWN.
    expect(e, "SELECT c0 FROM t WHERE c3 < c1 ORDER BY c0", {{"1"}, {"3"}, {"5"}});
    expect(e, "SELECT c0 FROM t WHERE NOT (c3 < c1) ORDER BY c0", {});
    check(planHas(e, "SELECT c0 FROM t WHERE c1 IS NULL", "c1 IS NULL: row-index scan for NULL slots"),
          "EXPLAIN IS NULL access path");
    // CLI / REPL / line-server text: NULL prints as NULL, the empty string as nothing.
    run(e, "CREATE TABLE txt (c0 STRING)");
    run(e, "INSERT INTO txt VALUES (NULL), ('')");
    check(formatMiniSQLResult(run(e, "SELECT c0 FROM txt")) == "c0\nNULL\n\n", "text output of NULL");
    // $n parameters bound to NULL.
    const sql::Params p = {std::nullopt, std::string("b")};
    check(executeMiniSQL(e, "SELECT c0 FROM t WHERE c1 = $1 OR c2 = $2", &p).rows == Rows({{"2"}}), "NULL parameter");
    // UPDATE ... SET NULL and back.
    run(e, "UPDATE t SET c2 = NULL WHERE c0 = 1");
    expect(e, "SELECT c2, c3 FROM t WHERE c0 = 1", {{"NULL", "1.5"}});
    run(e, "UPDATE t SET c2 = 'a' WHERE c0 = 1");
    expect(e, "SELECT c0 FROM t WHERE c2 = 'a' ORDER BY c0", {{"1"}, {"5"}});
}

void testAggregates(Engine& e) {
    expect(e, "SELECT COUNT(*), COUNT(c1), COUNT(c2), SUM(c1), MIN(c2), MAX(c3), AVG(c1) FROM t",
           {{"5", "3", "3", "50", "a", "3.5", "16.666666666666668"}});
    expect(e, "SELECT COUNT(c1), SUM(c1), MIN(c1), AVG(c3) FROM t WHERE c1 IS NULL", {{"0", "NULL", "NULL", "NULL"}});
    // NULL keys form one group, which sorts last.
    expect(e, "SELECT c1, COUNT(*), COUNT(c2), SUM(c3) FROM t GROUP BY c1",
           {{"10", "2", "2", "1.5"}, {"30", "1", "0", "3.5"}, {"NULL", "2", "1", "NULL"}});
    expect(e, "SELECT c2, c1 FROM t GROUP BY c2, c1",
           {{"a", "10"}, {"b", "NULL"}, {"NULL", "30"}, {"NULL", "NULL"}});
    expect(e, "SELECT DISTINCT c1 FROM t", {{"10"}, {"30"}, {"NULL"}});
    // The GPU group-by fast path skips NULLs, so a NULL key / value uses the CPU path.
    check(planHas(e, "SELECT c1, COUNT(*) FROM t GROUP BY c1", "CPU hash aggregation"),
          "NULL key takes the generic group-by");
    check(planHas(e, "SELECT c0, COUNT(*) FROM t GROUP BY c0", "GPU-capable group-by"),
          "no NULLs: fast path still used");
    check(planHas(e, "SELECT c0, AVG(c1) FROM t GROUP BY c0", "CPU hash aggregation"),
          "NULL values take the generic group-by");
}

void testOrdering(Engine& e) {
    expect(e, "SELECT c0, c1 FROM t ORDER BY c1, c0", {{"1", "10"}, {"5", "10"}, {"3", "30"}, {"2", "NULL"}, {"4", "NULL"}});
    expect(e, "SELECT c0 FROM t ORDER BY c1 DESC, c0", {{"2"}, {"4"}, {"3"}, {"1"}, {"5"}});
    expect(e, "SELECT c0 FROM t ORDER BY c1 NULLS FIRST, c0", {{"2"}, {"4"}, {"1"}, {"5"}, {"3"}});
    expect(e, "SELECT c0 FROM t ORDER BY c2 DESC NULLS LAST, c0", {{"2"}, {"1"}, {"5"}, {"3"}, {"4"}});
    // NULL marks travel with their rows through ORDER BY + LIMIT / OFFSET.
    expect(e, "SELECT c2, c0 FROM t ORDER BY c0 DESC LIMIT 3 OFFSET 1", {{"NULL", "4"}, {"NULL", "3"}, {"b", "2"}});
    // ORDER BY a column that is not selected keeps the NULL marks aligned.
    expect(e, "SELECT c3 FROM t ORDER BY c0", {{"1.5"}, {"NULL"}, {"3.5"}, {"NULL"}, {"0"}});
    expect(e, "SELECT c1, SUM(c3) FROM t GROUP BY c1 ORDER BY 2 NULLS FIRST", {{"NULL", "NULL"}, {"10", "1.5"}, {"30", "3.5"}});
}

void testJoinsAndTransactions(Engine& e) {
    run(e, "CREATE TABLE u (c0 UINT32, c1 STRING)");
    run(e, "INSERT INTO u VALUES (10, 'ten'), (NULL, 'nothing'), (30, NULL)");
    // NULL keys never match, not even each other.
    expect(e, "SELECT t.c0, u.c1 FROM t JOIN u ON t.c1 = u.c0 ORDER BY t.c0", {{"1", "ten"}, {"3", "NULL"}, {"5", "ten"}});
    expect(e, "SELECT COUNT(*) FROM t JOIN u ON t.c1 = u.c0 WHERE u.c1 IS NULL OR t.c2 = 'zzz'", {{"1"}});
    // Residual filter on joined rows uses three-valued logic too.
    expect(e, "SELECT t.c0 FROM t JOIN u ON t.c1 = u.c0 WHERE NOT (u.c1 = 'ten' OR t.c2 = 'q')", {});

    Session s(e);
    s.execute("BEGIN");
    s.execute("INSERT INTO t VALUES (6, NULL, 'z', NULL)");
    s.execute("UPDATE t SET c1 = NULL WHERE c0 = 5");
    const auto r = s.execute("SELECT c0 FROM t WHERE c1 IS NULL ORDER BY c0");
    check(r.rows == Rows({{"2"}, {"4"}, {"5"}, {"6"}}), "IS NULL sees pending rows: " + show(r));
    check(s.execute("SELECT c0 FROM t WHERE NOT (c1 = 10) ORDER BY c0").rows == Rows({{"3"}}),
          "three-valued NOT on pending rows");
    s.execute("ROLLBACK");
    expect(e, "SELECT COUNT(c1) FROM t", {{"3"}});
}

void expectError(Engine& e, const std::string& sql, const std::string& needle) {
    try {
        run(e, sql);
        check(false, sql + " should fail with '" + needle + "'");
    } catch (const std::invalid_argument& ex) {
        check(std::string(ex.what()).find(needle) != std::string::npos, sql + ": error '" + ex.what() + "'");
    }
}

void testNotNull(Engine& e) {
    run(e, "CREATE TABLE nn (c0 UINT32 NOT NULL, c1 STRING NULL, c2 DOUBLE)");
    run(e, "CREATE TABLE nn2 (STRING NOT NULL, INT64)");
    expect(e, "DESCRIBE nn", {{"c0", "UINT32 NOT NULL"}, {"c1", "STRING"}, {"c2", "DOUBLE"}});
    expect(e, "DESCRIBE nn2", {{"c0", "STRING NOT NULL"}, {"c1", "INT64"}});
    run(e, "INSERT INTO nn VALUES (1, NULL, NULL)");
    const std::string violation = "null value in column c0 violates not-null constraint";
    expectError(e, "INSERT INTO nn VALUES (2, 'x', 1), (NULL, 'y', 2)", violation);
    expect(e, "SELECT COUNT(*) FROM nn", {{"1"}});  // the whole statement was rejected
    expectError(e, "UPDATE nn SET c0 = NULL", violation);
    expect(e, "SELECT c0 FROM nn", {{"1"}});
    run(e, "UPDATE nn SET c1 = NULL, c2 = NULL");
    expectError(e, "INSERT INTO nn2 VALUES (NULL, 5)", violation);
    // CSV: an empty field in a NOT NULL column rejects the whole file.
    {
        std::ofstream(std::string(kDir) + "/nn.csv") << "3,a,1\n,b,2\n";
    }
    expectError(e, "COPY nn FROM 'nn.csv'", violation);
    expect(e, "SELECT COUNT(*) FROM nn", {{"1"}});
    // Inside a transaction the violation fails the transaction.
    Session s(e);
    s.execute("BEGIN");
    s.execute("INSERT INTO nn VALUES (4, 'ok', 1)");
    bool threw = false;
    try {
        s.execute("INSERT INTO nn VALUES (NULL, 'bad', 1)");
    } catch (const std::invalid_argument&) {
        threw = true;
    }
    check(threw && s.status() == Session::Status::Failed, "NOT NULL violation fails the transaction");
    s.execute("ROLLBACK");
    expect(e, "SELECT COUNT(*) FROM nn", {{"1"}});
}

void testNotNullPersists() {
    Engine e;  // the constraint lives in the table file: survives reopen and compact
    e.setDataDir(kDir);
    expectError(e, "INSERT INTO nn VALUES (NULL, 'z', 1)", "violates not-null constraint");
    check(tools::compactTable(std::string(kDir) + "/nn") == 1, "compact nn");
    Engine e2;
    e2.setDataDir(kDir);
    expectError(e2, "INSERT INTO nn VALUES (NULL, 'z', 1)", "violates not-null constraint");
    expect(e2, "DESCRIBE nn", {{"c0", "UINT32 NOT NULL"}, {"c1", "STRING"}, {"c2", "DOUBLE"}});
    run(e2, "INSERT INTO nn VALUES (9, NULL, NULL)");
    expect(e2, "SELECT COUNT(*) FROM nn WHERE c1 IS NULL", {{"2"}});
}

// Reference three-valued evaluation over random predicate trees.
struct RefRow {
    std::optional<uint32_t> a;
    std::optional<int64_t> b;
    std::optional<std::string> s;
};

struct Pred {
    std::string sql;
    std::function<std::optional<bool>(const RefRow&)> eval;
};

Pred randomPred(std::mt19937& rng, int depth) {
    const int pick = static_cast<int>(rng() % (depth > 0 ? 9 : 6));
    if (pick >= 6) {
        Pred l = randomPred(rng, depth - 1), r = randomPred(rng, depth - 1);
        if (pick == 8) {
            return {"NOT (" + l.sql + ")", [l](const RefRow& x) -> std::optional<bool> {
                        auto v = l.eval(x);
                        if (!v) return std::nullopt;
                        return !*v;
                    }};
        }
        const bool isAnd = pick == 6;
        return {"(" + l.sql + (isAnd ? " AND " : " OR ") + r.sql + ")", [l, r, isAnd](const RefRow& x) -> std::optional<bool> {
                    auto p = l.eval(x), q = r.eval(x);
                    if (isAnd) {
                        if ((p && !*p) || (q && !*q)) return false;
                        if (!p || !q) return std::nullopt;
                        return true;
                    }
                    if ((p && *p) || (q && *q)) return true;
                    if (!p || !q) return std::nullopt;
                    return false;
                }};
    }
    const uint32_t k = rng() % 6;
    switch (pick) {
        case 0: return {"c0 IS NULL", [](const RefRow& x) -> std::optional<bool> { return !x.a; }};
        case 1: return {"c1 IS NOT NULL", [](const RefRow& x) -> std::optional<bool> { return x.b.has_value(); }};
        case 2:
            return {"c0 = " + std::to_string(k), [k](const RefRow& x) -> std::optional<bool> {
                        if (!x.a) return std::nullopt;
                        return *x.a == k;
                    }};
        case 3:
            return {"c0 != " + std::to_string(k), [k](const RefRow& x) -> std::optional<bool> {
                        if (!x.a) return std::nullopt;
                        return *x.a != k;
                    }};
        case 4:
            return {"c1 < " + std::to_string(k), [k](const RefRow& x) -> std::optional<bool> {
                        if (!x.b) return std::nullopt;
                        return *x.b < static_cast<int64_t>(k);
                    }};
        default: {
            const std::string v = "s" + std::to_string(k % 3);
            return {"c2 = '" + v + "'", [v](const RefRow& x) -> std::optional<bool> {
                        if (!x.s) return std::nullopt;
                        return *x.s == v;
                    }};
        }
    }
}

void testRandomized(Engine& e) {
    run(e, "CREATE TABLE r (c0 UINT32, c1 INT64, c2 STRING)");
    std::mt19937 rng(7);
    std::vector<RefRow> ref;
    std::string sql = "INSERT INTO r VALUES ";
    for (int i = 0; i < 3000; ++i) {
        RefRow x;
        if (rng() % 4) x.a = rng() % 6;
        if (rng() % 4) x.b = static_cast<int64_t>(rng() % 6);
        if (rng() % 4) x.s = "s" + std::to_string(rng() % 3);
        ref.push_back(x);
        sql += std::string(i ? "," : "") + "(" + (x.a ? std::to_string(*x.a) : "NULL") + "," +
               (x.b ? std::to_string(*x.b) : "NULL") + "," + (x.s ? "'" + *x.s + "'" : "NULL") + ")";
    }
    run(e, sql);
    Table& table = e.openTable("r");
    table.setGPUThreshold(0);
    for (int iter = 0; iter < 300; ++iter) {
        const Pred p = randomPred(rng, 3);
        size_t want = 0;
        for (const auto& x : ref) {
            auto v = p.eval(x);
            want += v && *v;
        }
        table.setUseGPU(iter % 2 == 0);
        const auto got = run(e, "SELECT COUNT(*) FROM r WHERE " + p.sql).rows;
        if (got != Rows({{std::to_string(want)}})) {
            check(false, "random predicate " + p.sql + ": got " + got[0][0] + ", want " + std::to_string(want));
            if (failures > 5) return;
        }
    }
}

}  // namespace

int main() {
    {
        Engine e;
        setup(e);
        testBasics(e);
        testAggregates(e);
        testOrdering(e);
        testJoinsAndTransactions(e);
        testRandomized(e);
        testNotNull(e);
    }
    testNotNullPersists();
    {
        Engine e;  // NULLs survive reopening the tables
        e.setDataDir(kDir);
        expect(e, "SELECT c0 FROM t WHERE c1 IS NULL ORDER BY c0", {{"2"}, {"4"}});
        expect(e, "SELECT COUNT(c1), COUNT(*) FROM t", {{"3", "5"}});
    }
    if (failures) {
        std::fprintf(stderr, "test_sql_nulls: %d failure(s)\n", failures);
        return 1;
    }
    std::system((std::string("rm -rf ") + kDir).c_str());
    std::printf("test_sql_nulls: passed\n");
    return 0;
}
