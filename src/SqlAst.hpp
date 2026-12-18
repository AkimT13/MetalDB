#pragma once
// Mini-SQL abstract syntax tree shared by the parser (SqlParser), the WHERE
// evaluator (WhereEval), and the executor (MiniSQL).

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "ValueTypes.hpp"

namespace sql {

// Values bound to $1..$n placeholders, as text; nullopt binds SQL NULL.
using Params = std::vector<std::optional<std::string>>;

enum class TokenKind {
    Identifier,
    QuotedIdent,  // "name" — table names only
    Number,
    String,
    Param,        // $1, $2, ... (replaced by Untyped when parameters are bound)
    Untyped,      // bound parameter value: acts as a number or a string depending on
                  // the column it is compared with / assigned to (Postgres "unknown")
    Null,         // the NULL literal (also a NULL bound parameter)
    Dot,
    Comma,
    Star,
    LParen,
    RParen,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Semicolon,
    End,
};

struct Token {
    TokenKind kind = TokenKind::End;
    std::string text;
};

struct ColumnRef {
    uint16_t index = 0;
    std::string text;       // normalized "cN"; "alias.cN" once resolved in a join
    std::string qualifier;  // table name / alias written before the column ("" if none)
};

struct SelectItem {
    enum class Kind {
        Column,
        Star,       // * (or alias.* — column.qualifier holds the alias)
        CountStar,
        Count,   // COUNT(cN)
        Sum,
        Min,
        Max,
        Avg,
    };

    Kind kind = Kind::Column;
    ColumnRef column;

    bool isAggregate() const { return kind != Kind::Column && kind != Kind::Star; }
    // Output header, e.g. "c1", "count(*)", "sum(c2)".
    std::string header() const;
};

// Boolean WHERE expression tree.
struct WhereExpr {
    enum class Kind {
        Compare,  // column <op> literal
        ColumnCompare,  // column <op> column (rhs)
        IsNull,   // column IS NULL (negated: IS NOT NULL)
        Between,  // column BETWEEN lo AND hi   (literals[0], literals[1])
        In,       // column IN (literals...)
        And,
        Or,
        Not,
    };
    enum class Op { Eq, Ne, Lt, Le, Gt, Ge };

    Kind kind = Kind::Compare;
    Op op = Op::Eq;
    ColumnRef column;
    ColumnRef rhs;                 // ColumnCompare only
    bool negated = false;          // IsNull only: IS NOT NULL
    std::vector<Token> literals;
    std::vector<std::shared_ptr<WhereExpr>> children;
};

struct OrderKey {
    std::string header;   // output column header to sort on (e.g. "c1", "count(*)")
    size_t position = 0;  // 1-based output position when ordered by number; 0 otherwise
    bool descending = false;
    int nulls = 0;        // 0: default (last for ASC, first for DESC); 1: NULLS FIRST; 2: NULLS LAST
    SelectItem item;      // the expression ordered by (when position == 0)
};

// [INNER | LEFT | RIGHT | FULL [OUTER]] JOIN <table> [[AS] alias] ON l = r [AND l = r]*
struct JoinClause {
    enum class Type { Inner, Left, Right, Full };
    Type type = Type::Inner;
    std::string tableName;
    std::string alias;  // defaults to the table name
    std::vector<std::pair<ColumnRef, ColumnRef>> on;
};

struct ParsedQuery {
    std::string tableName;
    std::string alias;                 // FROM table's alias (defaults to the table name)
    std::vector<JoinClause> joins;     // empty for single-table queries
    std::vector<SelectItem> selectItems;
    bool distinct = false;             // SELECT DISTINCT
    std::shared_ptr<WhereExpr> where;  // null when there is no WHERE clause
    std::vector<ColumnRef> groupBy;    // empty when there is no GROUP BY
    std::vector<OrderKey> orderBy;
    bool hasLimit = false;
    uint64_t limit = 0;
    uint64_t offset = 0;
};

struct Assignment {
    ColumnRef column;
    Token literal;
};

struct ParsedStatement {
    enum class Kind {
        Select,
        CreateTable,
        Insert,
        Delete,
        Update,
        Describe,
        Copy,
        Begin,     // BEGIN / START TRANSACTION
        Commit,    // COMMIT / END
        Rollback,  // ROLLBACK / ABORT
    };

    bool isTransactionControl() const {
        return kind == Kind::Begin || kind == Kind::Commit || kind == Kind::Rollback;
    }

    Kind kind = Kind::Select;
    bool explain = false;                       // EXPLAIN <statement>
    ParsedQuery query;                          // Select; tableName/where also used by Delete/Update
    std::vector<ColType> columnTypes;           // CreateTable
    std::vector<bool> columnNotNull;            // CreateTable: NOT NULL per column
    std::vector<std::vector<Token>> insertRows; // Insert: literal tokens, coerced at execution time
    std::vector<Assignment> assignments;        // Update

    // Copy: COPY '<table>' FROM|TO '<file>'  or  COPY (SELECT ...) TO '<file>'
    bool copyFrom = false;       // true: import file into table; false: export
    bool copyQuery = false;      // export the SELECT in `query` instead of the whole table
    bool copyHeader = false;     // WITH HEADER: first CSV line holds column names
    std::string copyFile;
};

bool equalsIgnoreCase(const std::string& lhs, const char* rhs);
const char* colTypeName(ColType type);

}  // namespace sql
