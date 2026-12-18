// NULL cells at the storage layer: a NULL is a reserved slot ID (kNullSlot) in the
// row index with no stored value. Covers insert / fetch / delete, WAL replay and
// checkpoints, the scans and aggregates skipping NULLs (with the hybrid paths
// forced to the GPU, which the CPU-only build runs on the CPU), group-by key /
// value alignment when NULLs sit in different rows, zone-map min / max, verify,
// stats, and compact.
#include "../Engine.hpp"
#include "../GroupBy.hpp"
#include "../Table.hpp"
#include "../TableTools.hpp"

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <map>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

const std::string kBase = "/tmp/mdb_test_nulls";

int failures = 0;
void check(bool ok, const std::string& what) {
    if (!ok) {
        std::fprintf(stderr, "FAIL: %s\n", what.c_str());
        ++failures;
    }
}

void cleanup() {
    for (const auto& f : tools::tableFiles(kBase)) std::remove(f.c_str());
}

ColValue u(uint32_t v) { return ColValue(v); }
ColValue s(const std::string& v) { return ColValue(v); }
ColValue nul(ColType t) { return ColValue::Null(t); }

// Row i: c0 = i, c1 = i % 10 (NULL when i % 7 == 0), c2 = "s<i%5>" (NULL when i % 4 == 0),
// c3 = i * 1.5 as DOUBLE (NULL when i % 3 == 0).
std::vector<ColValue> rowFor(uint32_t i) {
    return {u(i), i % 7 == 0 ? nul(ColType::UINT32) : u(i % 10),
            i % 4 == 0 ? nul(ColType::STRING) : s("s" + std::to_string(i % 5)),
            i % 3 == 0 ? nul(ColType::DOUBLE) : ColValue(i * 1.5)};
}

const std::vector<ColType> kTypes = {ColType::UINT32, ColType::UINT32, ColType::STRING, ColType::DOUBLE};
constexpr uint32_t kRows = 5000;

void checkContents(Table& t, const std::string& when) {
    size_t mismatches = 0;
    for (uint32_t i = 0; i < kRows; ++i) {
        const auto want = rowFor(i);
        const auto got = t.fetchTypedRow(i);
        for (size_t c = 0; c < want.size(); ++c) {
            if (!got[c] || got[c]->null != want[c].null || got[c]->type != want[c].type ||
                (!want[c].null && !(*got[c] == want[c])))
                ++mismatches;
        }
        auto cell = t.fetchTypedValue(i, 1);
        if (!cell || cell->null != (i % 7 == 0)) ++mismatches;
    }
    check(mismatches == 0, when + ": " + std::to_string(mismatches) + " mismatched cells");
    check(t.nullCount(1) == (kRows + 6) / 7, when + ": nullCount(c1)");
    check(t.nullCount(0) == 0, when + ": nullCount(c0)");
}

void checkScans(Table& t, const std::string& when) {
    for (int gpu = 0; gpu < 2; ++gpu) {
        t.setUseGPU(gpu == 1);
        t.setGPUThreshold(0);
        const std::string tag = when + (gpu ? " (GPU path)" : " (CPU)");
        size_t wantEq = 0, wantRange = 0, wantStr = 0;
        uint64_t wantSum = 0;
        std::map<uint32_t, uint64_t> wantCount, wantGroupSum;
        for (uint32_t i = 0; i < kRows; ++i) {
            const bool c1null = i % 7 == 0;
            if (!c1null && i % 10 == 0) ++wantEq;
            if (!c1null && i % 10 <= 2) ++wantRange;
            if (i % 4 != 0 && i % 5 == 3) ++wantStr;
            if (!c1null) {
                wantSum += i % 10;
                ++wantCount[i % 10];
            }
            // GROUP BY c1 SUM(c0): key NULL rows drop out. Use c0 as a value column
            // with NULLs elsewhere via a second pass below.
        }
        check(t.scanEquals(1, 0).size() == wantEq, tag + ": scanEquals skips NULL (0 is the payload of NULL)");
        check(t.whereBetween(1, 0, 2).size() == wantRange, tag + ": whereBetween skips NULL");
        check(t.scanEqualsString(2, "s3").size() == wantStr, tag + ": scanEqualsString skips NULL");
        check(t.scanEqualsString(2, "").empty(), tag + ": NULL string is not ''");
        check(t.sumColumn64(1) == wantSum, tag + ": sumColumn64 skips NULL");
        check(t.minColumn(1) == 0 && t.maxColumn(1) == 9, tag + ": zone-map min / max");

        auto counts = GroupBy::countByKey(t, 1, gpu == 1, 0);
        check(std::map<uint32_t, uint64_t>(counts.begin(), counts.end()) == wantCount, tag + ": countByKey");
    }
}

// Group-by alignment: key and value columns with NULLs in different rows.
void testGroupAlignment() {
    const std::string base = kBase + "_grp";
    for (const auto& f : tools::tableFiles(base)) std::remove(f.c_str());
    Table t(base + ".mdb", 4096, std::vector<ColType>{ColType::UINT32, ColType::UINT32});
    std::vector<std::vector<ColValue>> rows;
    std::map<uint32_t, uint64_t> want;
    for (uint32_t i = 0; i < 10000; ++i) {
        const bool keyNull = i % 5 == 1, valNull = i % 3 == 2;
        rows.push_back({keyNull ? nul(ColType::UINT32) : u(i % 4), valNull ? nul(ColType::UINT32) : u(i)});
        if (!keyNull && !valNull) want[i % 4] += i;
    }
    t.applyAtomic({}, rows);
    for (int gpu = 0; gpu < 2; ++gpu) {
        auto got = GroupBy::sumByKey(t, 0, 1, gpu == 1, 0);
        check(std::map<uint32_t, uint64_t>(got.begin(), got.end()) == want,
              std::string("sumByKey aligns keys and values with NULLs") + (gpu ? " (GPU path)" : ""));
    }
    for (const auto& f : tools::tableFiles(base)) std::remove(f.c_str());
}

}  // namespace

int main() {
    cleanup();
    {
        Table t(kBase + ".mdb", 4096, kTypes);
        std::vector<std::vector<ColValue>> rows;
        for (uint32_t i = 0; i < kRows; ++i) rows.push_back(rowFor(i));
        t.applyAtomic({}, {rows.begin(), rows.begin() + 100});
        for (uint32_t i = 100; i < 200; ++i) t.insertTypedRow(rows[i]);
        t.applyAtomic({}, {rows.begin() + 200, rows.end()});
        checkContents(t, "fresh");
        checkScans(t, "fresh");
        // Type of a NULL must still match its column.
        bool threw = false;
        try {
            t.validateRow({u(1), nul(ColType::STRING), s("x"), ColValue(1.0)});
        } catch (const std::invalid_argument&) {
            threw = true;
        }
        check(threw, "NULL of the wrong type is rejected");
        // No checkpoint: the reopen below replays the WAL, NULL flags included.
    }
    {
        Table t(kBase + ".mdb");
        checkContents(t, "after WAL replay");
        t.flushDurable();
    }
    {
        Table t(kBase + ".mdb");
        checkContents(t, "after checkpoint");
        checkScans(t, "after checkpoint");
        // Deleting rows with NULL cells frees only their real slots.
        t.applyAtomic({0, 7, 14, 21}, {});
        check(t.rowCount() == kRows - 4, "delete rows with NULLs");
        t.applyAtomic({}, {rowFor(0), rowFor(7), rowFor(14), rowFor(21)});
        t.flushDurable();
    }
    {
        auto rep = tools::verifyTable(kBase);
        for (const auto& e : rep.errors) std::fprintf(stderr, "verify: %s\n", e.c_str());
        check(rep.ok(), "verify with NULL cells");
        bool sawNulls = false;
        for (const auto& [k, v] : tools::tableStats(kBase))
            if (k == "c1" && v.find(std::to_string((kRows + 6) / 7) + " NULL") != std::string::npos) sawNulls = true;
        check(sawNulls, "stats reports NULL counts");
        check(tools::compactTable(kBase) == kRows, "compact keeps every row");
        Table t(kBase + ".mdb");
        check(t.nullCount(1) == (kRows + 6) / 7 && t.nullCount(2) == kRows / 4, "compact preserves NULLs");
        check(tools::verifyTable(kBase).ok(), "verify after compact");
    }
    testGroupAlignment();
    cleanup();
    if (failures) {
        std::fprintf(stderr, "test_nulls: %d failure(s)\n", failures);
        return 1;
    }
    std::printf("test_nulls: passed\n");
    return 0;
}
