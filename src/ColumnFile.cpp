// ColumnFile.cpp
#include "ColumnFile.hpp"
#include "ValueTypes.hpp"
#include <cerrno>
#include <stdexcept>
#include <string>
#include <fcntl.h>
#include <unistd.h>
#include <cassert>
#include <sys/stat.h>
#include <cstdio>
#include <vector>
#include <cstring>
#include <limits>

// On-disk layout (little-endian):
//   [0..1]   uint16_t pageID
//   [2..3]   uint16_t capacity
//   [4..5]   uint16_t count
//   [6..7]   uint16_t nextFreePage
//   [8..11]  uint32_t minValue (low 32 bits of zone-map min, legacy compat)
//   [12..15] uint32_t maxValue (low 32 bits of zone-map max, legacy compat)
//   [16 .. 16 + cap*valueBytes - 1]                values[] (typed)
//   [16 + cap*valueBytes .. + cap - 1]              tombstone bytes (1 per slot)
//
// valueBytes is derived from the column's ColType stored in MasterPage.

#pragma pack(push, 1)
struct DiskPageHeader {
    uint16_t pageID;
    uint16_t capacity;
    uint16_t count;
    uint16_t nextFreePage;
    uint32_t minValue;
    uint32_t maxValue;
};
#pragma pack(pop)
static_assert(sizeof(DiskPageHeader) == 16, "DiskPageHeader must be 16 bytes");

static uint16_t computeCapacity(uint16_t pageSize, uint16_t vbytes) {
    if (pageSize < sizeof(DiskPageHeader)) return 0;
    const uint32_t usable = pageSize - uint32_t(sizeof(DiskPageHeader));
    const uint32_t per    = uint32_t(vbytes) + 1u; // value bytes + 1 tombstone byte
    const uint32_t cap    = per ? (usable / per) : 0u;
    return static_cast<uint16_t>(cap > 0xFFFF ? 0xFFFF : cap);
}

uint64_t ColumnFile::heapBytes() const {
    if (heapFd_ < 0) return 0;
    struct stat st{};
    if (fstat(heapFd_, &st) != 0) return 0;
    return static_cast<uint64_t>(st.st_size);
}

uint64_t ColumnFile::freeSlots() const {
    uint64_t total = 0;
    uint16_t pid = headPageID();
    for (uint32_t steps = 0; pid != UINT16_MAX && steps < 65536; ++steps) {
        const ColumnPage& page = pageRef(pid);
        total += page.capacity - page.count;
        pid = page.nextFreePage;
    }
    return total;
}

uint16_t ColumnFile::slotsPerPage() const {
    return computeCapacity(pageSize_, valueBytes_);
}

uint16_t ColumnFile::pageCount() const {
    struct stat st{};
    if (fstat(fd_, &st) != 0) return 0;
    if (st.st_size <= 0) return 0;
    return static_cast<uint16_t>(st.st_size / pageSize_);
}

std::pair<ValueType, ValueType> ColumnFile::zoneMap(uint16_t pageID) const {
    DiskPageHeader hdr{};
    const off_t base = off_t(pageID) * off_t(pageSize_);
    if (pread(fd_, &hdr, sizeof(hdr), base) != ssize_t(sizeof(hdr))) {
        return { std::numeric_limits<ValueType>::max(),
                 std::numeric_limits<ValueType>::min() };
    }
    return { static_cast<ValueType>(hdr.minValue), static_cast<ValueType>(hdr.maxValue) };
}

ColumnFile::ColumnFile(const std::string &path, MasterPage &mp, uint16_t colIdx)
  : fd_(-1), mp_(mp), colIdx_(colIdx), pageSize_(mp.pageSize)
{
    // Determine column type from MasterPage (defaults UINT32 for old files)
    if (colIdx < mp.colTypes.size())
        colType_ = mp.colTypes[colIdx];
    else
        colType_ = ColType::UINT32;

    valueBytes_ = colValueBytes(colType_);

    fd_ = open(path.c_str(), O_RDWR | O_CREAT, 0666);
    assert(fd_ >= 0);

    if (colType_ == ColType::STRING) {
        heapPath_ = path + "." + std::to_string(colIdx_) + ".str";
        heapFd_ = open(heapPath_.c_str(), O_RDWR | O_CREAT, 0666);
        assert(heapFd_ >= 0);
    }
}

ColumnFile::~ColumnFile() {
    if (fd_ >= 0) close(fd_);
    if (heapFd_ >= 0) close(heapFd_);
}

uint16_t ColumnFile::allocateOrFetchPage() {
    uint16_t pid = headPageID();
    if (pid == UINT16_MAX) {
        off_t end = lseek(fd_, 0, SEEK_END);
        if (end < 0)
            throw std::runtime_error(std::string("ColumnFile: seek failed: ") + std::strerror(errno));
        // Page IDs are 16-bit and UINT16_MAX is the free-list sentinel, so a table
        // holds at most 65535 pages (page 0 = master). Without this check the ID
        // silently wrapped to 0 and the next flush overwrote the master page.
        const off_t nextPid = end / pageSize_;
        if (nextPid >= off_t(UINT16_MAX))
            throw std::runtime_error("table is full: 65535-page limit reached (recreate it with a larger page size)");
        pid = static_cast<uint16_t>(nextPid);

        if (ftruncate(fd_, end + pageSize_) == -1)
            throw std::runtime_error(std::string("ColumnFile: extending file failed: ") + std::strerror(errno));

        const uint16_t cap = computeCapacity(pageSize_, valueBytes_);
        ColumnPage page(pid, cap, valueBytes_);
        page.nextFreePage = UINT16_MAX;
        flushPage(page);

        setHeadPageID(pid);
        flushMaster();
    }
    return pid;
}

ColumnPage ColumnFile::loadPage(uint16_t pageID) const {
    // Cache hit — return a copy of the cached page
    auto it = pageCache_.find(pageID);
    if (it != pageCache_.end()) return it->second;

    // Cache miss — read from disk
    const off_t base = off_t(pageID) * off_t(pageSize_);

    DiskPageHeader hdr{};
    if (pread(fd_, &hdr, sizeof(hdr), base) != ssize_t(sizeof(hdr))) {
        std::perror("ColumnFile::loadPage pread(header)");
        const uint16_t cap = computeCapacity(pageSize_, valueBytes_);
        ColumnPage page(pageID, cap, valueBytes_);
        page.count = 0;
        page.nextFreePage = UINT16_MAX;
        pageCache_.emplace(pageID, page);
        return page;
    }

    const uint16_t maxCap = computeCapacity(pageSize_, valueBytes_);
    const uint16_t cap    = (hdr.capacity > maxCap) ? maxCap : hdr.capacity;

    ColumnPage page(pageID, cap, valueBytes_);
    page.count        = (hdr.count > cap) ? cap : hdr.count;
    page.nextFreePage = hdr.nextFreePage;

    const size_t valuesBytes = size_t(cap) * valueBytes_;
    const off_t  valuesOff   = base + sizeof(DiskPageHeader);
    if (valuesBytes) {
        if (pread(fd_, page.rawValues.data(), valuesBytes, valuesOff)
                != ssize_t(valuesBytes))
            std::perror("ColumnFile::loadPage pread(values)");
    }

    const size_t tombBytes = size_t(cap);
    const off_t  tombOff   = valuesOff + off_t(valuesBytes);
    if (tombBytes) {
        std::vector<uint8_t> tmp(tombBytes, 0);
        if (pread(fd_, tmp.data(), tombBytes, tombOff) != ssize_t(tombBytes))
            std::perror("ColumnFile::loadPage pread(tombstone)");
        for (size_t i = 0; i < cap; ++i)
            page.tombstone[i] = (tmp[i] != 0);
    }

    page.minValue   = static_cast<ValueType>(hdr.minValue);
    page.maxValue   = static_cast<ValueType>(hdr.maxValue);
    page.minValue64 = static_cast<int64_t>(hdr.minValue);
    page.maxValue64 = static_cast<int64_t>(hdr.maxValue);

    if (page.count == 0 || page.minValue > page.maxValue)
        page.recomputeMinMax();

    pageCache_.emplace(pageID, page);
    return page;
}

void ColumnFile::flushPage(const ColumnPage &page) {
    const off_t base = off_t(page.pageID) * off_t(pageSize_);

    ColumnPage copy = page;
    copy.recomputeMinMax();

    DiskPageHeader hdr{};
    hdr.pageID       = copy.pageID;
    hdr.capacity     = copy.capacity;
    hdr.count        = copy.count;
    hdr.nextFreePage = copy.nextFreePage;
    hdr.minValue     = static_cast<uint32_t>(copy.minValue);
    hdr.maxValue     = static_cast<uint32_t>(copy.maxValue);

    if (pwrite(fd_, &hdr, sizeof(hdr), base) != ssize_t(sizeof(hdr)))
        throw std::runtime_error(std::string("ColumnFile::flushPage header write failed: ") + std::strerror(errno));

    const size_t valuesBytes = size_t(copy.capacity) * valueBytes_;
    const off_t  valuesOff   = base + sizeof(DiskPageHeader);
    if (valuesBytes) {
        if (pwrite(fd_, copy.rawValues.data(), valuesBytes, valuesOff)
                != ssize_t(valuesBytes)) {
            throw std::runtime_error(std::string("ColumnFile::flushPage values write failed: ") + std::strerror(errno));
        }
    }

    const size_t tombBytes = size_t(copy.capacity);
    const off_t  tombOff   = valuesOff + off_t(valuesBytes);
    if (tombBytes) {
        std::vector<uint8_t> tmp(tombBytes, 0);
        for (size_t i = 0; i < copy.capacity; ++i)
            tmp[i] = copy.tombstone[i] ? 1u : 0u;
        if (pwrite(fd_, tmp.data(), tombBytes, tombOff) != ssize_t(tombBytes))
            throw std::runtime_error(std::string("ColumnFile::flushPage tombstone write failed: ") + std::strerror(errno));
    }

    // Keep the in-memory cache in sync with what was just written
    pageCache_.insert_or_assign(page.pageID, page);
}

// ── Legacy UINT32 API ────────────────────────────────────────────────────────

uint32_t ColumnFile::allocSlot(ValueType val) {
    ColValue cv(val);
    return allocTypedSlot(cv);
}

std::optional<ValueType> ColumnFile::fetchSlot(uint32_t id) {
    if (id == kNullSlot) return std::nullopt;
    auto cv = fetchTypedSlot(id);
    if (!cv) return std::nullopt;
    return cv->asU32();
}

// ── Typed API ────────────────────────────────────────────────────────────────

ColumnPage& ColumnFile::cachedPage(uint16_t pid) {
    auto it = pageCache_.find(pid);
    if (it == pageCache_.end()) {
        loadPage(pid);  // populates pageCache_
        it = pageCache_.find(pid);
    }
    return it->second;
}

void ColumnFile::writeHeader(const ColumnPage& page) {
    DiskPageHeader hdr{};
    hdr.pageID       = page.pageID;
    hdr.capacity     = page.capacity;
    hdr.count        = page.count;
    hdr.nextFreePage = page.nextFreePage;
    hdr.minValue     = static_cast<uint32_t>(page.minValue);
    hdr.maxValue     = static_cast<uint32_t>(page.maxValue);
    const off_t base = off_t(page.pageID) * off_t(pageSize_);
    if (pwrite(fd_, &hdr, sizeof(hdr), base) != ssize_t(sizeof(hdr)))
        throw std::runtime_error(std::string("ColumnFile: header write failed: ") + std::strerror(errno));
}

void ColumnFile::writeSlot(const ColumnPage& page, uint16_t slot) {
    const off_t base      = off_t(page.pageID) * off_t(pageSize_);
    const off_t valuesOff = base + off_t(sizeof(DiskPageHeader));
    const off_t valueOff  = valuesOff + off_t(slot) * valueBytes_;
    if (pwrite(fd_, page.rawValues.data() + size_t(slot) * valueBytes_, valueBytes_, valueOff) != ssize_t(valueBytes_))
        throw std::runtime_error(std::string("ColumnFile: value write failed: ") + std::strerror(errno));
    const uint8_t used = page.tombstone[slot] ? 1u : 0u;
    const off_t tombOff = valuesOff + off_t(page.capacity) * valueBytes_ + slot;
    if (pwrite(fd_, &used, 1, tombOff) != 1)
        throw std::runtime_error(std::string("ColumnFile: tombstone write failed: ") + std::strerror(errno));
}

uint32_t ColumnFile::allocTypedSlot(const ColValue& val) {
    const uint16_t pid = allocateOrFetchPage();

    ColumnPage& page = cachedPage(pid);
    int16_t slot = page.findFreeSlot();
    if (slot < 0) throw std::runtime_error("ColumnFile: free-list page has no free slot (run `mdb verify`)");

    // Write the right number of bytes based on colType_
    switch (colType_) {
        case ColType::UINT32: { uint32_t v = val.asU32();        page.writeRaw(slot, &v, 4); break; }
        case ColType::INT64:  { int64_t  v = val.i64;            page.writeRaw(slot, &v, 8); break; }
        case ColType::FLOAT:  { float    v = val.f32;            page.writeRaw(slot, &v, 4); break; }
        case ColType::DOUBLE: { double   v = val.f64;            page.writeRaw(slot, &v, 8); break; }
        case ColType::STRING: {
            off_t end = lseek(heapFd_, 0, SEEK_END);
            // Slots store (offset:u32, length:u32); refuse to wrap past 4 GiB.
            if (end < 0 || uint64_t(end) + val.str.size() > UINT32_MAX)
                throw std::runtime_error("string heap is full: 4 GiB per-column limit (run `mdb compact`)");
            uint32_t heapOff = static_cast<uint32_t>(end);
            uint32_t len     = static_cast<uint32_t>(val.str.size());
            if (len > 0 && pwrite(heapFd_, val.str.data(), len, end) != ssize_t(len))
                throw std::runtime_error(std::string("string heap write failed: ") + std::strerror(errno));
            uint32_t pair[2] = { heapOff, len };
            page.writeRaw(slot, pair, 8);
            break;
        }
    }
    page.markUsed(slot);

    // Widen the zone map incrementally (same raw-bytes-as-int64 view that
    // ColumnPage::recomputeMinMax uses).
    int64_t v64 = 0;
    std::memcpy(&v64, page.rawValues.data() + size_t(slot) * valueBytes_, valueBytes_);
    if (page.count == 1 || v64 < page.minValue64) page.minValue64 = v64;
    if (page.count == 1 || v64 > page.maxValue64) page.maxValue64 = v64;
    page.minValue = static_cast<ValueType>(page.minValue64);
    page.maxValue = static_cast<ValueType>(page.maxValue64);

    // Page just filled up: pop it off this column's free-page list.
    if (page.count == page.capacity) {
        setHeadPageID(page.nextFreePage);
        page.nextFreePage = UINT16_MAX;
        flushMaster();
    }
    writeSlot(page, static_cast<uint16_t>(slot));
    writeHeader(page);
    return (uint32_t(pid) << 16) | uint32_t(slot);
}

const ColumnPage& ColumnFile::pageRef(uint16_t pid) const {
    auto it = pageCache_.find(pid);
    if (it != pageCache_.end()) return it->second;
    loadPage(pid); // populates pageCache_
    return pageCache_.at(pid);
}

std::optional<ColValue> ColumnFile::fetchTypedSlot(uint32_t id) const {
    if (id == kNullSlot) return ColValue::Null(colType_);
    const uint16_t pid  = pageIdFromSlotId(id);
    const uint16_t slot = slotIdxFromSlotId(id);
    const ColumnPage& page = pageRef(pid);  // no copy — reference into cache
    if (slot >= page.capacity) return std::nullopt;
    if (!page.tombstone[slot]) return std::nullopt;

    switch (colType_) {
        case ColType::UINT32: { uint32_t v; page.readRaw(slot, &v, 4); return ColValue(v); }
        case ColType::INT64:  { int64_t  v; page.readRaw(slot, &v, 8); return ColValue(v); }
        case ColType::FLOAT:  { float    v; page.readRaw(slot, &v, 4); return ColValue(v); }
        case ColType::DOUBLE: { double   v; page.readRaw(slot, &v, 8); return ColValue(v); }
        case ColType::STRING: {
            uint32_t pair[2] = {0, 0};
            page.readRaw(slot, pair, 8);
            uint32_t off = pair[0], len = pair[1];
            std::string s(len, '\0');
            if (len > 0 && pread(heapFd_, s.data(), len, off) != ssize_t(len))
                throw std::runtime_error("string heap read failed (truncated or corrupt heap)");
            return ColValue(std::move(s));
        }
    }
    return std::nullopt;
}

void ColumnFile::deleteSlot(uint32_t id) {
    if (id == kNullSlot) return;
    const uint16_t pid  = pageIdFromSlotId(id);
    const uint16_t slot = slotIdxFromSlotId(id);
    ColumnPage& page = cachedPage(pid);
    if (slot >= page.capacity) return;

    // For STRING columns the heap bytes are orphaned on deletion (no compaction).
    const bool wasFull = (page.count == page.capacity);
    if (page.tombstone[slot]) page.markDeleted(slot);

    // A full page regained space: push it onto the free-page list, linking the
    // previous head so that page's free slots are not forgotten (they previously
    // were, leaking space until the table was rebuilt).
    if (wasFull && page.count < page.capacity) {
        page.nextFreePage = headPageID();
        setHeadPageID(pid);
        flushMaster();
    }
    // Keep zone maps tight after deletes (CPU-only rescan; wider would still be
    // correct, just prune less).
    page.recomputeMinMax();
    writeSlot(page, slot);
    writeHeader(page);
}

void ColumnFile::flushMaster() {
    mp_.flush(fd_);
}

void ColumnFile::syncData() const {
    if (fd_ >= 0) fsync(fd_);
    if (heapFd_ >= 0) fsync(heapFd_);
}

void ColumnFile::packStringsForGPU(const std::vector<uint32_t>& slotIDs,
                                    std::vector<char>&            outChars,
                                    std::vector<int32_t>&         outOffsets) const
{
    assert(colType_ == ColType::STRING);
    const size_t n = slotIDs.size();

    // Read the entire heap file in one shot to avoid per-string pread syscalls.
    off_t heapSize = (heapFd_ >= 0) ? lseek(heapFd_, 0, SEEK_END) : 0;
    std::vector<char> heap(heapSize > 0 ? heapSize : 0);
    if (heapSize > 0 && pread(heapFd_, heap.data(), static_cast<size_t>(heapSize), 0) != ssize_t(heapSize))
        throw std::runtime_error("string heap read failed");

    outChars.clear();
    outOffsets.resize(n + 1);
    int32_t cursor = 0;
    outOffsets[0] = 0;

    for (size_t i = 0; i < n; ++i) {
        const uint16_t pid  = pageIdFromSlotId(slotIDs[i]);
        const uint16_t slot = slotIdxFromSlotId(slotIDs[i]);
        const ColumnPage& page = pageRef(pid);

        uint32_t pair[2] = {0, 0};
        page.readRaw(slot, pair, 8);
        const uint32_t off = pair[0];
        const uint32_t len = pair[1];

        if (len > 0 && off + len <= static_cast<uint32_t>(heap.size()))
            outChars.insert(outChars.end(), heap.data() + off, heap.data() + off + len);

        cursor += static_cast<int32_t>(len);
        outOffsets[i + 1] = cursor;
    }
}
