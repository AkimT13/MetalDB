#include "GroupBy.hpp"
#include "gpu_groupby.h"

extern "C" bool metalIsAvailable();

// Initial GPU hash-table size hint; gpuGroupByCountSum grows it on overflow, so
// this only needs to be cheap for the common low-cardinality case.
static uint32_t chooseBuckets(size_t n) {
    uint32_t b = 1024u;
    while (b < (1u << 16) && uint64_t(b) < uint64_t(n) * 2u) b <<= 1u;
    return b;
}

// ── CPU helpers ──────────────────────────────────────────────────────────────

static std::unordered_map<ValueType, uint64_t>
cpuCountByKey(Table& t, uint16_t keyCol) {
    std::unordered_map<ValueType, uint64_t> agg;
    t.rowIndexForEachLive([&](uint32_t, const std::vector<uint32_t>& slots){
        auto v = t.columnFile(keyCol).fetchSlot(slots[keyCol]);
        if (v) agg[*v] += 1;
    });
    return agg;
}

static void cpuCountSumByKey(Table& t, uint16_t keyCol, uint16_t valCol,
                              std::unordered_map<ValueType, uint64_t>& cnt,
                              std::unordered_map<ValueType, uint64_t>& sum) {
    t.rowIndexForEachLive([&](uint32_t, const std::vector<uint32_t>& slots){
        auto k = t.columnFile(keyCol).fetchSlot(slots[keyCol]);
        auto v = t.columnFile(valCol).fetchSlot(slots[valCol]);
        if (k && v) { cnt[*k]++; sum[*k] += *v; }
    });
}

// ── Public API ───────────────────────────────────────────────────────────────

std::unordered_map<ValueType, uint64_t>
GroupBy::countByKey(Table& t, uint16_t keyCol, bool useGPU, size_t gpuThreshold) {
    if (t.columnFile(keyCol).colType() == ColType::STRING) useGPU = false;

    // Materialize key column to decide GPU vs CPU and obtain data.
    auto m = t.materializeColumnWithRowIDs(keyCol);
    const size_t n = m.values.size();

    if (useGPU && n >= gpuThreshold && metalIsAvailable()) {
        std::unordered_map<uint32_t, uint64_t> cnt, sum;
        // Dummy value column (all zeros) — we only need counts.
        std::vector<uint32_t> dummy(n, 0u);
        if (gpuGroupByCountSum(m.values, dummy, chooseBuckets(n), cnt, sum))
            return cnt;
    }

    // CPU fallback
    return cpuCountByKey(t, keyCol);
}

std::unordered_map<ValueType, uint64_t>
GroupBy::sumByKey(Table& t, uint16_t keyCol, uint16_t valCol,
                  bool useGPU, size_t gpuThreshold) {
    if (t.columnFile(keyCol).colType() == ColType::STRING ||
        t.columnFile(valCol).colType() == ColType::STRING) useGPU = false;

    auto mk = t.materializeColumnWithRowIDs(keyCol);
    const size_t n = mk.values.size();

    if (useGPU && n >= gpuThreshold && metalIsAvailable()) {
        // Key and value arrays must line up row for row: rows where either cell is
        // NULL are absent from one of the materializations, so keep only rows
        // present in both (row IDs come out ascending).
        auto mv = t.materializeColumnWithRowIDs(valCol);
        std::vector<uint32_t> keys, vals;
        if (mk.rowIDs == mv.rowIDs) {
            keys = std::move(mk.values);
            vals = std::move(mv.values);
        } else {
            for (size_t i = 0, j = 0; i < mk.rowIDs.size() && j < mv.rowIDs.size();) {
                if (mk.rowIDs[i] < mv.rowIDs[j]) ++i;
                else if (mv.rowIDs[j] < mk.rowIDs[i]) ++j;
                else {
                    keys.push_back(mk.values[i++]);
                    vals.push_back(mv.values[j++]);
                }
            }
        }
        std::unordered_map<uint32_t, uint64_t> cnt, sum;
        if (gpuGroupByCountSum(keys, vals, chooseBuckets(keys.size()), cnt, sum))
            return sum;
    }

    // CPU fallback
    std::unordered_map<ValueType, uint64_t> agg;
    t.rowIndexForEachLive([&](uint32_t, const std::vector<uint32_t>& slots){
        auto k = t.columnFile(keyCol).fetchSlot(slots[keyCol]);
        auto v = t.columnFile(valCol).fetchSlot(slots[valCol]);
        if (k && v) agg[*k] += *v;
    });
    return agg;
}

std::unordered_map<ValueType, double>
GroupBy::avgByKey(Table& t, uint16_t keyCol, uint16_t valCol) {
    std::unordered_map<ValueType, uint64_t> sum, cnt;
    cpuCountSumByKey(t, keyCol, valCol, cnt, sum);
    std::unordered_map<ValueType, double> out;
    for (auto& [k, s] : sum) out[k] = double(s) / double(cnt[k]);
    return out;
}

std::unordered_map<ValueType, ValueType>
GroupBy::minByKey(Table& t, uint16_t keyCol, uint16_t valCol) {
    std::unordered_map<ValueType, ValueType> agg;
    t.rowIndexForEachLive([&](uint32_t, const std::vector<uint32_t>& slots){
        auto k = t.columnFile(keyCol).fetchSlot(slots[keyCol]);
        auto v = t.columnFile(valCol).fetchSlot(slots[valCol]);
        if (k && v) {
            auto it = agg.find(*k);
            if (it == agg.end() || *v < it->second) agg[*k] = *v;
        }
    });
    return agg;
}

std::unordered_map<ValueType, ValueType>
GroupBy::maxByKey(Table& t, uint16_t keyCol, uint16_t valCol) {
    std::unordered_map<ValueType, ValueType> agg;
    t.rowIndexForEachLive([&](uint32_t, const std::vector<uint32_t>& slots){
        auto k = t.columnFile(keyCol).fetchSlot(slots[keyCol]);
        auto v = t.columnFile(valCol).fetchSlot(slots[valCol]);
        if (k && v) {
            auto it = agg.find(*k);
            if (it == agg.end() || *v > it->second) agg[*k] = *v;
        }
    });
    return agg;
}
