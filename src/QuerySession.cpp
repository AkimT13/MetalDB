#include "QuerySession.hpp"

#include <cstdio>
#include <string>

#include "Engine.hpp"
#include "Session.hpp"
#include "MiniSQL.hpp"

std::string formatMiniSQLResult(const MiniSQLResult& result) {
    std::string out;
    for (size_t i = 0; i < result.headers.size(); ++i) {
        if (i) out += '\t';
        out += result.headers[i];
    }
    out += '\n';
    // NULL cells print as NULL (an empty cell is the empty string).
    for (size_t r = 0; r < result.rows.size(); ++r) {
        const auto& row = result.rows[r];
        for (size_t i = 0; i < row.size(); ++i) {
            if (i) out += '\t';
            out += result.isNull(r, i) ? std::string("NULL") : row[i];
        }
        out += '\n';
    }
    return out;
}

bool executeMiniSQLToStream(Session& session, const std::string& sql, const char* errorPrefix) {
    try {
        const MiniSQLResult result = session.execute(sql);
        for (const auto& n : result.notices) std::fprintf(stderr, "notice: %s\n", n.c_str());
        const std::string rendered = formatMiniSQLResult(result);
        std::fwrite(rendered.data(), 1, rendered.size(), stdout);
        return true;
    } catch (const std::exception& ex) {
        std::fprintf(stderr, "%s error: %s\n", errorPrefix, ex.what());
        return false;
    }
}
