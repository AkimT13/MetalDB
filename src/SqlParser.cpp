#include "SqlParser.hpp"
#include "SqlExpr.hpp"

#include <algorithm>
#include <cctype>
#include <functional>
#include <stdexcept>
#include <utility>

namespace sql {

bool equalsIgnoreCase(const std::string& lhs, const char* rhs) {
    size_t i = 0;
    for (; i < lhs.size() && rhs[i]; ++i) {
        if (std::toupper(static_cast<unsigned char>(lhs[i])) !=
            std::toupper(static_cast<unsigned char>(rhs[i]))) {
            return false;
        }
    }
    return i == lhs.size() && rhs[i] == '\0';
}

const char* colTypeName(ColType type) {
    switch (type) {
        case ColType::UINT32: return "UINT32";
        case ColType::INT64: return "INT64";
        case ColType::FLOAT: return "FLOAT";
        case ColType::DOUBLE: return "DOUBLE";
        case ColType::STRING: return "STRING";
    }
    return "UNKNOWN";
}

std::string SelectItem::header() const {
    switch (kind) {
        case Kind::Column: return column.text;
        case Kind::Star: return "*";
        case Kind::CountStar: return "count(*)";
        case Kind::Count: return "count(" + column.text + ")";
        case Kind::Sum: return "sum(" + column.text + ")";
        case Kind::Min: return "min(" + column.text + ")";
        case Kind::Max: return "max(" + column.text + ")";
        case Kind::Avg: return "avg(" + column.text + ")";
        case Kind::Expr: return exprToString(*expr);
    }
    return "";
}

namespace {

// ── Lexer ────────────────────────────────────────────────────────────────────

class Tokenizer {
public:
    explicit Tokenizer(const std::string& input) : input_(input) {}

    std::vector<Token> run() {
        std::vector<Token> tokens;
        while (true) {
            skipWhitespaceAndComments();
            if (pos_ >= input_.size()) {
                tokens.push_back({TokenKind::End, ""});
                return tokens;
            }

            const char ch = input_[pos_];
            if (std::isalpha(static_cast<unsigned char>(ch)) || ch == '_') {
                tokens.push_back(readIdentifier());
                continue;
            }
            // '-' starts a negative number only where no operand precedes it
            // (`c0 = -1`), so `c0 -1` lexes as c0 minus 1.
            const bool afterOperand =
                !tokens.empty() && (tokens.back().kind == TokenKind::Identifier ||
                                    tokens.back().kind == TokenKind::QuotedIdent ||
                                    tokens.back().kind == TokenKind::Number || tokens.back().kind == TokenKind::String ||
                                    tokens.back().kind == TokenKind::Param || tokens.back().kind == TokenKind::RParen);
            if (std::isdigit(static_cast<unsigned char>(ch)) ||
                (((ch == '-' && !afterOperand) || ch == '.') && pos_ + 1 < input_.size() &&
                 std::isdigit(static_cast<unsigned char>(input_[pos_ + 1])))) {
                tokens.push_back(readNumber());
                continue;
            }
            if (ch == '\'') {
                tokens.push_back(readString());
                continue;
            }
            if (ch == '"') {
                tokens.push_back(readQuotedIdent());
                continue;
            }
            if (ch == '$' && pos_ + 1 < input_.size() && std::isdigit(static_cast<unsigned char>(input_[pos_ + 1]))) {
                const size_t start = ++pos_;
                while (pos_ < input_.size() && std::isdigit(static_cast<unsigned char>(input_[pos_]))) ++pos_;
                tokens.push_back({TokenKind::Param, input_.substr(start, pos_ - start)});
                continue;
            }

            ++pos_;
            const char next = pos_ < input_.size() ? input_[pos_] : '\0';
            switch (ch) {
                case ',': tokens.push_back({TokenKind::Comma, ","}); break;
                case '*': tokens.push_back({TokenKind::Star, "*"}); break;
                case '(': tokens.push_back({TokenKind::LParen, "("}); break;
                case ')': tokens.push_back({TokenKind::RParen, ")"}); break;
                case ';': tokens.push_back({TokenKind::Semicolon, ";"}); break;
                case '.': tokens.push_back({TokenKind::Dot, "."}); break;
                case '=': tokens.push_back({TokenKind::Eq, "="}); break;
                case '+': tokens.push_back({TokenKind::Plus, "+"}); break;
                case '-': tokens.push_back({TokenKind::Minus, "-"}); break;
                case '/': tokens.push_back({TokenKind::Slash, "/"}); break;
                case '%': tokens.push_back({TokenKind::Percent, "%"}); break;
                case '|':
                    if (next != '|') throw std::invalid_argument("unexpected character: |");
                    ++pos_;
                    tokens.push_back({TokenKind::Concat, "||"});
                    break;
                case '!':
                    if (next != '=') throw std::invalid_argument("unexpected character: !");
                    ++pos_;
                    tokens.push_back({TokenKind::Ne, "!="});
                    break;
                case '<':
                    if (next == '=') {
                        ++pos_;
                        tokens.push_back({TokenKind::Le, "<="});
                    } else if (next == '>') {
                        ++pos_;
                        tokens.push_back({TokenKind::Ne, "<>"});
                    } else {
                        tokens.push_back({TokenKind::Lt, "<"});
                    }
                    break;
                case '>':
                    if (next == '=') {
                        ++pos_;
                        tokens.push_back({TokenKind::Ge, ">="});
                    } else {
                        tokens.push_back({TokenKind::Gt, ">"});
                    }
                    break;
                default:
                    throw std::invalid_argument(std::string("unexpected character: ") + ch);
            }
        }
    }

private:
    Token readIdentifier() {
        const size_t start = pos_;
        while (pos_ < input_.size()) {
            const char ch = input_[pos_];
            if (!std::isalnum(static_cast<unsigned char>(ch)) && ch != '_') break;
            ++pos_;
        }
        return {TokenKind::Identifier, input_.substr(start, pos_ - start)};
    }

    // Accepts an optional leading '-', digits, an optional fraction and exponent.
    // Callers decide which shapes are valid for the target column type.
    Token readNumber() {
        const size_t start = pos_;
        if (input_[pos_] == '-') ++pos_;
        auto digits = [&] {
            while (pos_ < input_.size() && std::isdigit(static_cast<unsigned char>(input_[pos_]))) ++pos_;
        };
        digits();
        if (pos_ < input_.size() && input_[pos_] == '.') {
            ++pos_;
            digits();
        }
        if (pos_ < input_.size() && (input_[pos_] == 'e' || input_[pos_] == 'E')) {
            size_t p = pos_ + 1;
            if (p < input_.size() && (input_[p] == '+' || input_[p] == '-')) ++p;
            if (p < input_.size() && std::isdigit(static_cast<unsigned char>(input_[p]))) {
                pos_ = p;
                digits();
            }
        }
        return {TokenKind::Number, input_.substr(start, pos_ - start)};
    }

    Token readString() {
        ++pos_;
        std::string value;
        while (pos_ < input_.size()) {
            const char ch = input_[pos_++];
            if (ch == '\'') {
                // '' inside a literal is an escaped single quote
                if (pos_ < input_.size() && input_[pos_] == '\'') {
                    value.push_back('\'');
                    ++pos_;
                    continue;
                }
                return {TokenKind::String, value};
            }
            value.push_back(ch);
        }
        throw std::invalid_argument("unterminated string literal");
    }

    Token readQuotedIdent() {
        ++pos_;
        std::string value;
        while (pos_ < input_.size()) {
            const char ch = input_[pos_++];
            if (ch == '"') {
                if (pos_ < input_.size() && input_[pos_] == '"') {  // "" escapes a quote
                    value.push_back('"');
                    ++pos_;
                    continue;
                }
                return {TokenKind::QuotedIdent, value};
            }
            value.push_back(ch);
        }
        throw std::invalid_argument("unterminated quoted identifier");
    }

    // Whitespace and `-- line comments`.
    void skipWhitespaceAndComments() {
        while (pos_ < input_.size()) {
            if (std::isspace(static_cast<unsigned char>(input_[pos_]))) {
                ++pos_;
            } else if (input_[pos_] == '-' && pos_ + 1 < input_.size() && input_[pos_ + 1] == '-') {
                while (pos_ < input_.size() && input_[pos_] != '\n') ++pos_;
            } else {
                return;
            }
        }
    }

    const std::string& input_;
    size_t pos_ = 0;
};

// ── Parser ───────────────────────────────────────────────────────────────────

class Parser {
public:
    explicit Parser(const std::vector<Token>& tokens) : tokens_(tokens) {}

    ParsedStatement parse() {
        ParsedStatement stmt;
        // Transaction control. Trailing options (WORK, TRANSACTION, ISOLATION LEVEL ...,
        // READ WRITE, AND NO CHAIN) are accepted and ignored: MetalDB runs every
        // transaction at READ COMMITTED with table-level write locks.
        if (matchKeyword("BEGIN")) {
            stmt.kind = ParsedStatement::Kind::Begin;
            skipTransactionOptions();
            return stmt;
        }
        if (matchKeyword("START")) {
            expectKeyword("TRANSACTION");
            stmt.kind = ParsedStatement::Kind::Begin;
            skipTransactionOptions();
            return stmt;
        }
        if (matchKeyword("COMMIT") || matchKeyword("END")) {
            stmt.kind = ParsedStatement::Kind::Commit;
            skipTransactionOptions();
            return stmt;
        }
        if (matchKeyword("ROLLBACK") || matchKeyword("ABORT")) {
            stmt.kind = ParsedStatement::Kind::Rollback;
            if (isKeyword("TO")) throw std::invalid_argument("savepoints are not supported");
            skipTransactionOptions();
            return stmt;
        }
        if (isKeyword("SAVEPOINT") || isKeyword("RELEASE")) throw std::invalid_argument("savepoints are not supported");

        stmt.explain = matchKeyword("EXPLAIN");
        if (matchKeyword("CREATE")) {
            stmt.kind = ParsedStatement::Kind::CreateTable;
            parseCreateTable(stmt);
        } else if (matchKeyword("INSERT")) {
            stmt.kind = ParsedStatement::Kind::Insert;
            parseInsert(stmt);
        } else if (matchKeyword("DELETE")) {
            stmt.kind = ParsedStatement::Kind::Delete;
            parseDelete(stmt);
        } else if (matchKeyword("UPDATE")) {
            stmt.kind = ParsedStatement::Kind::Update;
            parseUpdate(stmt);
        } else if (matchKeyword("COPY")) {
            stmt.kind = ParsedStatement::Kind::Copy;
            parseCopy(stmt);
        } else if (matchKeyword("DESCRIBE")) {
            stmt.kind = ParsedStatement::Kind::Describe;
            stmt.query.tableName = expectTablePath();
        } else {
            stmt.kind = ParsedStatement::Kind::Select;
            stmt.query = parseSelect();
        }

        if (peek().kind == TokenKind::Semicolon) ++pos_;
        expect(TokenKind::End, "end of query");
        return stmt;
    }

private:
    ParsedQuery parseSelect() {
        ParsedQuery query;
        expectKeyword("SELECT");
        query.distinct = matchKeyword("DISTINCT");
        query.selectItems = parseSelectList();
        expectKeyword("FROM");
        query.tableName = expectTablePath();
        query.alias = parseAlias(query.tableName);
        parseJoins(query);

        if (matchKeyword("WHERE")) query.where = parseOr();

        if (matchKeyword("GROUP")) {
            expectKeyword("BY");
            allowNames_ = true;
            do {
                ExprPtr key;
                if (atPosition()) {
                    key = std::make_shared<Expr>();
                    key->literal = tokens_[pos_++];
                } else {
                    key = parseFoldedExpr();
                    if (exprHasAggregate(*key)) throw std::invalid_argument("aggregate functions are not allowed in GROUP BY");
                }
                query.groupItems.push_back(key);
            } while (match(TokenKind::Comma));
            allowNames_ = false;
            if (std::all_of(query.groupItems.begin(), query.groupItems.end(), isColumn))
                for (const auto& k : query.groupItems) query.groupBy.push_back(k->column);
        }

        if (matchKeyword("HAVING")) {  // a predicate over groups: aggregates allowed
            allowAggregates_ = true;
            query.having = parseOr();
            allowAggregates_ = false;
        }

        if (matchKeyword("ORDER")) {
            expectKeyword("BY");
            do {
                query.orderBy.push_back(parseOrderKey());
            } while (match(TokenKind::Comma));
        }

        if (matchKeyword("LIMIT")) {
            query.hasLimit = true;
            query.limit = parseCount(expectNumeric("LIMIT count"));
            if (matchKeyword("OFFSET"))
                query.offset = parseCount(expectNumeric("OFFSET count"));
        }
        if (query.joins.empty()) stripQualifiers(query);
        return query;
    }

    // Words that end a table reference instead of naming its alias.
    bool atClauseKeyword() const {
        static const char* const kWords[] = {"WHERE", "GROUP", "ORDER", "LIMIT", "OFFSET", "JOIN", "INNER",
                                             "LEFT", "RIGHT", "FULL", "CROSS", "NATURAL", "ON", "USING", "SET",
                                             "VALUES", "TO", "FROM", "WITH", "HAVING"};
        for (const char* w : kWords)
            if (isKeyword(w)) return true;
        return false;
    }

    // [AS] alias after a table reference; defaults to the table name.
    std::string parseAlias(const std::string& tableName) {
        if (matchKeyword("AS")) {
            if (peek().kind != TokenKind::Identifier && peek().kind != TokenKind::QuotedIdent)
                throw std::invalid_argument("expected alias after AS");
            return tokens_[pos_++].text;
        }
        if ((peek().kind == TokenKind::Identifier && !atClauseKeyword()) || peek().kind == TokenKind::QuotedIdent)
            return tokens_[pos_++].text;
        return tableName;
    }

    // { [INNER] JOIN <table> [[AS] alias] ON a.cN = b.cM [AND ...] }*
    void parseJoins(ParsedQuery& query) {
        while (true) {
            if (isKeyword("CROSS") || isKeyword("NATURAL"))
                throw std::invalid_argument("CROSS / NATURAL joins are not supported; use JOIN ... ON");
            if (peek().kind == TokenKind::Comma)
                throw std::invalid_argument("comma-separated FROM lists are not supported; use JOIN ... ON");
            JoinClause join;
            if (matchKeyword("INNER")) {
                expectKeyword("JOIN");
            } else if (isKeyword("LEFT") || isKeyword("RIGHT") || isKeyword("FULL")) {
                join.type = matchKeyword("LEFT") ? JoinClause::Type::Left
                            : matchKeyword("RIGHT") ? JoinClause::Type::Right
                                                    : (++pos_, JoinClause::Type::Full);
                (void)matchKeyword("OUTER");
                expectKeyword("JOIN");
            } else if (!matchKeyword("JOIN")) {
                return;
            }

            join.tableName = expectTablePath();
            join.alias = parseAlias(join.tableName);
            if (isKeyword("USING")) throw std::invalid_argument("JOIN ... USING is not supported; use ON");
            expectKeyword("ON");
            const bool paren = match(TokenKind::LParen);
            do {
                ColumnRef lhs = parseColumn(expect(TokenKind::Identifier, "join column"));
                expect(TokenKind::Eq, "= (joins compare columns for equality)");
                ColumnRef rhs = parseColumn(expect(TokenKind::Identifier, "join column"));
                join.on.emplace_back(std::move(lhs), std::move(rhs));
            } while (matchKeyword("AND"));
            if (paren) expect(TokenKind::RParen, ")");
            query.joins.push_back(std::move(join));
        }
    }

    // Single-table statements accept "alias.cN"; check the alias and drop it, so
    // the executor (and output headers) only ever see "cN".
    static void stripQualifiers(ParsedQuery& query, std::vector<Assignment>* assignments = nullptr) {
        const std::string& alias = query.alias.empty() ? query.tableName : query.alias;
        auto fix = [&](ColumnRef& ref) {
            if (ref.qualifier.empty()) return;
            if (ref.qualifier != alias)
                throw std::invalid_argument("missing FROM-clause entry for table \"" + ref.qualifier + "\"");
            ref.qualifier.clear();
            ref.text = "c" + std::to_string(ref.index);
        };
        auto fixExpr = [&](const ExprPtr& e) {
            if (e) forEachExprColumn(*e, fix);
        };
        std::function<void(WhereExpr&)> walk = [&](WhereExpr& e) {
            fix(e.column);
            if (e.kind == WhereExpr::Kind::ColumnCompare) fix(e.rhs);
            fixExpr(e.lhsExpr);
            fixExpr(e.rhsExpr);
            for (auto& c : e.children) walk(*c);
        };
        for (auto& item : query.selectItems) {
            fix(item.column);
            fixExpr(item.expr);
        }
        if (query.where) walk(*query.where);
        if (query.having) walk(*query.having);
        for (auto& key : query.groupBy) fix(key);
        for (auto& key : query.groupItems) fixExpr(key);
        for (auto& key : query.orderBy) {
            if (key.position != 0) continue;
            fix(key.item.column);
            fixExpr(key.item.expr);
            key.header = key.item.header();
        }
        if (assignments)
            for (auto& a : *assignments) fixExpr(a.expr);
    }

    void skipTransactionOptions() {
        while (peek().kind == TokenKind::Identifier || peek().kind == TokenKind::Comma) ++pos_;
        if (peek().kind == TokenKind::Semicolon) ++pos_;
        expect(TokenKind::End, "end of statement");
    }

    // CREATE TABLE '<path>' (UINT32, STRING, ...)   or   (c0 UINT32, c1 STRING, ...);
    // any column may be followed by NOT NULL (or NULL, the default).
    void parseCreateTable(ParsedStatement& stmt) {
        expectKeyword("TABLE");
        stmt.query.tableName = expectTablePath();
        expect(TokenKind::LParen, "(");
        do {
            Token token = expect(TokenKind::Identifier, "column type");
            if (peek().kind == TokenKind::Identifier && !isKeyword("NOT") && !isKeyword("NULL")) {  // cN TYPE
                const ColumnRef ref = parseColumnRef(token);
                if (ref.index != stmt.columnTypes.size())
                    throw std::invalid_argument("CREATE TABLE columns must be named c0, c1, ... in order");
                token = expect(TokenKind::Identifier, "column type");
            }
            stmt.columnTypes.push_back(parseColType(token));
            bool notNull = false;
            if (matchKeyword("NOT")) {
                expectKeyword("NULL");
                notNull = true;
            } else {
                (void)matchKeyword("NULL");
            }
            stmt.columnNotNull.push_back(notNull);
        } while (match(TokenKind::Comma));
        expect(TokenKind::RParen, ")");
        if (stmt.columnTypes.size() > 0xFFFFu)
            throw std::invalid_argument("too many columns");
    }

    // INSERT INTO '<path>' VALUES (v0, v1, ...) [, (...)]*
    void parseInsert(ParsedStatement& stmt) {
        expectKeyword("INTO");
        stmt.query.tableName = expectTablePath();
        expectKeyword("VALUES");
        do {
            expect(TokenKind::LParen, "(");
            std::vector<Token> row;
            do {
                const ExprPtr v = parseFoldedExpr();
                if (!isLiteral(v))
                    throw std::invalid_argument("VALUES must be constants (columns and aggregates are not allowed)");
                row.push_back(v->literal);
            } while (match(TokenKind::Comma));
            expect(TokenKind::RParen, ")");
            stmt.insertRows.push_back(std::move(row));
        } while (match(TokenKind::Comma));
    }

    // DELETE FROM '<path>' [WHERE ...]
    void parseDelete(ParsedStatement& stmt) {
        expectKeyword("FROM");
        stmt.query.tableName = expectTablePath();
        if (matchKeyword("WHERE")) stmt.query.where = parseOr();
        stripQualifiers(stmt.query);
    }

    // UPDATE '<path>' SET cN = literal [, cM = literal]* [WHERE ...]
    void parseUpdate(ParsedStatement& stmt) {
        stmt.query.tableName = expectTablePath();
        expectKeyword("SET");
        do {
            Assignment a;
            a.column = parseColumnRef(expect(TokenKind::Identifier, "column to SET"));
            expect(TokenKind::Eq, "=");
            a.expr = parseFoldedExpr();
            if (exprHasAggregate(*a.expr)) throw std::invalid_argument("aggregate functions are not allowed in UPDATE");
            if (isLiteral(a.expr)) a.literal = a.expr->literal;
            for (const auto& prev : stmt.assignments)
                if (prev.column.index == a.column.index)
                    throw std::invalid_argument("column " + a.column.text + " assigned twice");
            stmt.assignments.push_back(std::move(a));
        } while (match(TokenKind::Comma));
        if (matchKeyword("WHERE")) stmt.query.where = parseOr();
        stripQualifiers(stmt.query, &stmt.assignments);
    }

    // COPY '<table>' FROM '<file>' [WITH HEADER]
    // COPY '<table>' TO '<file>' [WITH HEADER]
    // COPY (SELECT ...) TO '<file>' [WITH HEADER]
    void parseCopy(ParsedStatement& stmt) {
        if (match(TokenKind::LParen)) {
            stmt.copyQuery = true;
            stmt.query = parseSelect();
            expect(TokenKind::RParen, ")");
        } else {
            stmt.query.tableName = expectTablePath();
        }
        if (matchKeyword("FROM")) {
            if (stmt.copyQuery) throw std::invalid_argument("COPY (SELECT ...) only supports TO");
            stmt.copyFrom = true;
        } else {
            expectKeyword("TO");
        }
        if (peek().kind != TokenKind::String && peek().kind != TokenKind::Untyped)
            throw std::invalid_argument("expected file path string literal");
        stmt.copyFile = tokens_[pos_++].text;
        if (matchKeyword("WITH")) {
            expectKeyword("HEADER");
            stmt.copyHeader = true;
        }
    }

    // ── WHERE grammar ────────────────────────────────────────────────────────
    //   or      := and (OR and)*
    //   and     := not (AND not)*
    //   not     := NOT not | primary
    //   primary := '(' or ')'
    //            | col op literal
    //            | col [NOT] BETWEEN literal AND literal
    //            | col [NOT] IN '(' literal (',' literal)* ')'
    std::shared_ptr<WhereExpr> parseOr() {
        auto lhs = parseAnd();
        if (!isKeyword("OR")) return lhs;
        auto node = std::make_shared<WhereExpr>();
        node->kind = WhereExpr::Kind::Or;
        node->children.push_back(std::move(lhs));
        while (matchKeyword("OR")) node->children.push_back(parseAnd());
        return node;
    }

    std::shared_ptr<WhereExpr> parseAnd() {
        auto lhs = parseNot();
        if (!isKeyword("AND")) return lhs;
        auto node = std::make_shared<WhereExpr>();
        node->kind = WhereExpr::Kind::And;
        node->children.push_back(std::move(lhs));
        while (matchKeyword("AND")) node->children.push_back(parseNot());
        return node;
    }

    std::shared_ptr<WhereExpr> parseNot() {
        if (matchKeyword("NOT")) return negate(parseNot());
        return parsePrimary();
    }

    std::shared_ptr<WhereExpr> parsePrimary() {
        if (peek().kind == TokenKind::LParen) {
            // "(c0 + 1) * 2 > 5" or "(c0 = 1 OR c1 = 2)": try the predicate first.
            const size_t save = pos_;
            try {
                return parsePredicate();
            } catch (const std::invalid_argument&) {
                pos_ = save;
            }
            ++pos_;
            auto inner = parseOr();
            expect(TokenKind::RParen, ")");
            return inner;
        }
        return parsePredicate();
    }

    //   expr IS [NOT] NULL | expr [NOT] BETWEEN expr AND expr
    //   expr [NOT] IN (expr, ...) | expr <op> expr
    std::shared_ptr<WhereExpr> parsePredicate() {
        ExprPtr lhs = parseFoldedExpr();
        checkNoAggregate(lhs);

        if (matchKeyword("IS")) {
            auto leaf = std::make_shared<WhereExpr>();
            leaf->negated = matchKeyword("NOT");
            expectKeyword("NULL");
            if (isColumn(lhs)) {
                leaf->kind = WhereExpr::Kind::IsNull;
                leaf->column = lhs->column;
            } else {
                leaf->kind = WhereExpr::Kind::ExprIsNull;
                leaf->lhsExpr = lhs;
            }
            return leaf;
        }

        const bool negated = matchKeyword("NOT");
        if (matchKeyword("BETWEEN")) {
            ExprPtr lo = parseFoldedExpr();
            expectKeyword("AND");
            ExprPtr hi = parseFoldedExpr();
            checkNoAggregate(lo);
            checkNoAggregate(hi);
            std::shared_ptr<WhereExpr> node;
            if (isColumn(lhs) && isLiteral(lo) && isLiteral(hi)) {
                node = std::make_shared<WhereExpr>();
                node->kind = WhereExpr::Kind::Between;
                node->column = lhs->column;
                node->literals = {lo->literal, hi->literal};
            } else {
                node = combine(WhereExpr::Kind::And,
                               {makeCompare(lhs, WhereExpr::Op::Ge, lo), makeCompare(lhs, WhereExpr::Op::Le, hi)});
            }
            return negated ? negate(node) : node;
        }
        if (matchKeyword("IN")) {
            expect(TokenKind::LParen, "(");
            std::vector<ExprPtr> items;
            do {
                items.push_back(parseFoldedExpr());
                checkNoAggregate(items.back());
            } while (match(TokenKind::Comma));
            expect(TokenKind::RParen, ")");
            std::shared_ptr<WhereExpr> node;
            if (isColumn(lhs) && std::all_of(items.begin(), items.end(), isLiteral)) {
                node = std::make_shared<WhereExpr>();
                node->kind = WhereExpr::Kind::In;
                node->column = lhs->column;
                for (const auto& it : items) node->literals.push_back(it->literal);
            } else {  // x IN (a, b) is x = a OR x = b, NULLs included
                std::vector<std::shared_ptr<WhereExpr>> parts;
                for (const auto& it : items) parts.push_back(makeCompare(lhs, WhereExpr::Op::Eq, it));
                node = combine(WhereExpr::Kind::Or, std::move(parts));
            }
            return negated ? negate(node) : node;
        }
        if (negated) throw std::invalid_argument("expected BETWEEN or IN after NOT");

        WhereExpr::Op op;
        switch (peek().kind) {
            case TokenKind::Eq: op = WhereExpr::Op::Eq; break;
            case TokenKind::Ne: op = WhereExpr::Op::Ne; break;
            case TokenKind::Lt: op = WhereExpr::Op::Lt; break;
            case TokenKind::Le: op = WhereExpr::Op::Le; break;
            case TokenKind::Gt: op = WhereExpr::Op::Gt; break;
            case TokenKind::Ge: op = WhereExpr::Op::Ge; break;
            default:
                throw std::invalid_argument("expected comparison operator, BETWEEN, or IN");
        }
        ++pos_;
        ExprPtr rhs = parseFoldedExpr();
        checkNoAggregate(rhs);
        return makeCompare(lhs, op, rhs);
    }

    static std::shared_ptr<WhereExpr> negate(std::shared_ptr<WhereExpr> inner) {
        auto node = std::make_shared<WhereExpr>();
        node->kind = WhereExpr::Kind::Not;
        node->children.push_back(std::move(inner));
        return node;
    }


    // ── expressions ──────────────────────────────────────────────────────────
    //   expr     := additive ('||' additive)*
    //   additive := term (('+' | '-') term)*
    //   term     := unary (('*' | '/' | '%') unary)*
    //   unary    := ('-' | '+') unary | primary
    //   primary  := literal | NULL | '(' expr ')' | column | function '(' args ')'
    static ExprPtr binary(Expr::Op op, ExprPtr l, ExprPtr r) {
        auto e = std::make_shared<Expr>();
        e->kind = Expr::Kind::Binary;
        e->op = op;
        e->args = {std::move(l), std::move(r)};
        return e;
    }

    ExprPtr parseExpr() {
        auto lhs = parseAdditive();
        while (match(TokenKind::Concat)) lhs = binary(Expr::Op::Concat, lhs, parseAdditive());
        return lhs;
    }

    ExprPtr parseAdditive() {
        auto lhs = parseTerm();
        while (true) {
            if (match(TokenKind::Plus)) lhs = binary(Expr::Op::Add, lhs, parseTerm());
            else if (match(TokenKind::Minus)) lhs = binary(Expr::Op::Sub, lhs, parseTerm());
            else return lhs;
        }
    }

    ExprPtr parseTerm() {
        auto lhs = parseUnary();
        while (true) {
            if (match(TokenKind::Star)) lhs = binary(Expr::Op::Mul, lhs, parseUnary());
            else if (match(TokenKind::Slash)) lhs = binary(Expr::Op::Div, lhs, parseUnary());
            else if (match(TokenKind::Percent)) lhs = binary(Expr::Op::Mod, lhs, parseUnary());
            else return lhs;
        }
    }

    ExprPtr parseUnary() {
        if (match(TokenKind::Minus)) {
            auto e = std::make_shared<Expr>();
            e->kind = Expr::Kind::Negate;
            e->args.push_back(parseUnary());
            return e;
        }
        if (match(TokenKind::Plus)) return parseUnary();
        return parseExprPrimary();
    }

    static bool isColumnName(const std::string& text) {
        return text.size() >= 2 && (text[0] == 'c' || text[0] == 'C') &&
               std::all_of(text.begin() + 1, text.end(), [](char ch) { return std::isdigit(static_cast<unsigned char>(ch)); });
    }

    ExprPtr parseExprPrimary() {
        auto e = std::make_shared<Expr>();
        if (match(TokenKind::LParen)) {
            e = parseExpr();
            expect(TokenKind::RParen, ")");
            return e;
        }
        if (matchKeyword("NULL")) {
            e->literal = {TokenKind::Null, "NULL"};
            return e;
        }
        const TokenKind k = peek().kind;
        if (k == TokenKind::Number || k == TokenKind::String || k == TokenKind::Untyped || k == TokenKind::Null) {
            e->literal = tokens_[pos_++];
            return e;
        }
        if (k != TokenKind::Identifier) {
            const std::string got = k == TokenKind::End ? "end of input" : "'" + peek().text + "'";
            throw std::invalid_argument("expected an expression, got " + got);
        }
        const Token tok = tokens_[pos_++];
        if (peek().kind == TokenKind::LParen) return parseCall(tok);
        if (peek().kind == TokenKind::Dot || isColumnName(tok.text) || !allowNames_) {
            e->kind = Expr::Kind::Column;
            e->column = parseColumn(tok);
            return e;
        }
        e->kind = Expr::Kind::Name;  // an output alias (GROUP BY / ORDER BY)
        e->name = tok.text;
        return e;
    }

    ExprPtr parseCall(const Token& nameTok) {
        expect(TokenKind::LParen, "(");
        std::string name = nameTok.text;
        for (char& ch : name) ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
        auto e = std::make_shared<Expr>();
        e->name = name;
        if (name == "count" || name == "sum" || name == "min" || name == "max" || name == "avg") {
            e->kind = Expr::Kind::Aggregate;
            if (name == "count" && match(TokenKind::Star)) {
                e->star = true;
            } else {
                auto arg = parseExpr();
                if (exprHasAggregate(*arg)) throw std::invalid_argument("aggregate function calls cannot be nested");
                e->args.push_back(std::move(arg));
            }
            expect(TokenKind::RParen, ")");
            return e;
        }
        static const char* const kFuncs[] = {"coalesce", "nullif", "abs", "round", "length", "upper", "lower"};
        if (std::none_of(std::begin(kFuncs), std::end(kFuncs), [&](const char* f) { return name == f; }))
            throw std::invalid_argument("unknown function: " + nameTok.text);
        e->kind = Expr::Kind::Func;
        if (!match(TokenKind::RParen)) {
            do {
                e->args.push_back(parseExpr());
            } while (match(TokenKind::Comma));
            expect(TokenKind::RParen, ")");
        }
        return e;
    }

    // Replaces constant subexpressions (no columns, names, or aggregates) by their value.
    static void fold(ExprPtr& e) {
        for (auto& a : e->args) fold(a);
        if (e->kind == Expr::Kind::Literal || e->kind == Expr::Kind::Column || e->kind == Expr::Kind::Name ||
            exprHasColumns(*e) || exprHasAggregate(*e))
            return;
        inferExprType(*e, {});
        auto lit = std::make_shared<Expr>();
        lit->literal = valueToLiteral(evalExpr(*e, {}));
        e = lit;
    }

    ExprPtr parseFoldedExpr() {
        auto e = parseExpr();
        fold(e);
        return e;
    }

    static bool isLiteral(const ExprPtr& e) { return e->kind == Expr::Kind::Literal; }
    static bool isColumn(const ExprPtr& e) { return e->kind == Expr::Kind::Column; }

    void checkNoAggregate(const ExprPtr& e) const {
        if (!allowAggregates_ && exprHasAggregate(*e))
            throw std::invalid_argument("aggregate functions are not allowed in WHERE");
    }

    // lhs <op> rhs as the cheapest leaf: column vs literal, column vs column, or a
    // general expression comparison.
    static std::shared_ptr<WhereExpr> makeCompare(ExprPtr lhs, WhereExpr::Op op, ExprPtr rhs) {
        auto leaf = std::make_shared<WhereExpr>();
        leaf->op = op;
        if (isLiteral(lhs) && isColumn(rhs)) {
            std::swap(lhs, rhs);
            switch (op) {
                case WhereExpr::Op::Lt: leaf->op = WhereExpr::Op::Gt; break;
                case WhereExpr::Op::Le: leaf->op = WhereExpr::Op::Ge; break;
                case WhereExpr::Op::Gt: leaf->op = WhereExpr::Op::Lt; break;
                case WhereExpr::Op::Ge: leaf->op = WhereExpr::Op::Le; break;
                default: break;
            }
        }
        if (isColumn(lhs) && isLiteral(rhs)) {
            leaf->kind = WhereExpr::Kind::Compare;
            leaf->column = lhs->column;
            leaf->literals.push_back(rhs->literal);
        } else if (isColumn(lhs) && isColumn(rhs)) {
            leaf->kind = WhereExpr::Kind::ColumnCompare;
            leaf->column = lhs->column;
            leaf->rhs = rhs->column;
        } else {
            leaf->kind = WhereExpr::Kind::ExprCompare;
            leaf->lhsExpr = std::move(lhs);
            leaf->rhsExpr = std::move(rhs);
        }
        return leaf;
    }

    static std::shared_ptr<WhereExpr> combine(WhereExpr::Kind kind, std::vector<std::shared_ptr<WhereExpr>> parts) {
        if (parts.size() == 1) return parts.front();
        auto node = std::make_shared<WhereExpr>();
        node->kind = kind;
        node->children = std::move(parts);
        return node;
    }

    // SelectItem for an expression: the classic kinds when it is a plain column /
    // aggregate of a column, Kind::Expr otherwise.
    static SelectItem itemFromExpr(const ExprPtr& e) {
        SelectItem item;
        if (e->kind == Expr::Kind::Column) {
            item.kind = SelectItem::Kind::Column;
            item.column = e->column;
            return item;
        }
        if (e->kind == Expr::Kind::Aggregate && (e->star || isColumn(e->args[0]))) {
            if (e->star) {
                item.kind = SelectItem::Kind::CountStar;
                return item;
            }
            item.column = e->args[0]->column;
            item.kind = e->name == "count" ? SelectItem::Kind::Count
                        : e->name == "sum" ? SelectItem::Kind::Sum
                        : e->name == "min" ? SelectItem::Kind::Min
                        : e->name == "max" ? SelectItem::Kind::Max
                                           : SelectItem::Kind::Avg;
            return item;
        }
        item.kind = SelectItem::Kind::Expr;
        item.expr = e;
        return item;
    }

    // A bare integer (an output position) rather than the start of an expression.
    bool atPosition() const {
        if (peek().kind != TokenKind::Number && peek().kind != TokenKind::Untyped) return false;
        const TokenKind next = tokens_[pos_ + 1].kind;
        return next != TokenKind::Plus && next != TokenKind::Minus && next != TokenKind::Star &&
               next != TokenKind::Slash && next != TokenKind::Percent && next != TokenKind::Concat;
    }

    bool allowNames_ = false;       // identifiers other than cN parse as alias names
    bool allowAggregates_ = false;  // aggregates allowed in predicates (HAVING)

    // ── helpers ──────────────────────────────────────────────────────────────

    std::vector<SelectItem> parseSelectList() {
        std::vector<SelectItem> items;
        do {
            items.push_back(parseSelectItem());
        } while (match(TokenKind::Comma));
        return items;
    }

    // *, alias.*, or an expression with an optional [AS] alias.
    SelectItem parseSelectItem(bool allowAlias = true) {
        if (match(TokenKind::Star)) {
            SelectItem item;
            item.kind = SelectItem::Kind::Star;
            return item;
        }
        if (peek().kind == TokenKind::Identifier && tokens_[pos_ + 1].kind == TokenKind::Dot &&
            tokens_[pos_ + 2].kind == TokenKind::Star) {  // alias.*
            SelectItem item;
            item.kind = SelectItem::Kind::Star;
            item.column.qualifier = tokens_[pos_].text;
            pos_ += 3;
            return item;
        }
        SelectItem item = itemFromExpr(parseFoldedExpr());
        if (!allowAlias) return item;
        if (matchKeyword("AS")) {
            if (peek().kind != TokenKind::Identifier && peek().kind != TokenKind::QuotedIdent)
                throw std::invalid_argument("expected alias after AS");
            item.alias = tokens_[pos_++].text;
        } else if ((peek().kind == TokenKind::Identifier && !atClauseKeyword()) ||
                   peek().kind == TokenKind::QuotedIdent) {
            item.alias = tokens_[pos_++].text;
        }
        return item;
    }

    OrderKey parseOrderKey() {
        OrderKey key;
        if (atPosition()) {
            key.position = parseCount(tokens_[pos_++]);
            if (key.position == 0) throw std::invalid_argument("ORDER BY position must be >= 1");
        } else {
            allowNames_ = true;
            key.item = parseSelectItem(/*allowAlias=*/false);
            allowNames_ = false;
            if (key.item.kind == SelectItem::Kind::Star)
                throw std::invalid_argument("ORDER BY * is not supported");
            key.header = key.item.header();
        }
        if (matchKeyword("DESC")) key.descending = true;
        else (void)matchKeyword("ASC");
        if (matchKeyword("NULLS")) {
            if (matchKeyword("FIRST")) key.nulls = 1;
            else if (matchKeyword("LAST")) key.nulls = 2;
            else throw std::invalid_argument("expected FIRST or LAST after NULLS");
        }
        return key;
    }

    // Table reference: 'path', "name", name, or public.name.
    std::string expectTablePath() {
        std::string path;
        if (peek().kind == TokenKind::String || peek().kind == TokenKind::QuotedIdent) {
            path = tokens_[pos_++].text;
        } else if (peek().kind == TokenKind::Identifier) {
            path = tokens_[pos_++].text;
            if (match(TokenKind::Dot)) {
                if (!equalsIgnoreCase(path, "public"))
                    throw std::invalid_argument("schema '" + path + "' does not exist (only public)");
                if (peek().kind != TokenKind::Identifier && peek().kind != TokenKind::QuotedIdent)
                    throw std::invalid_argument("expected table name after '.'");
                path = tokens_[pos_++].text;
            }
        } else {
            expect(TokenKind::String, "table name");
        }
        if (path.empty()) throw std::invalid_argument("table path must not be empty");
        return path;
    }

    Token expectLiteral(const char* where) {
        if (matchKeyword("NULL")) return {TokenKind::Null, "NULL"};
        if (peek().kind != TokenKind::Number && peek().kind != TokenKind::String &&
            peek().kind != TokenKind::Untyped && peek().kind != TokenKind::Null)
            throw std::invalid_argument(std::string("expected numeric or string literal ") + where);
        return tokens_[pos_++];
    }

    Token expectNumeric(const char* what) {
        if (peek().kind == TokenKind::Untyped) return tokens_[pos_++];
        return expect(TokenKind::Number, what);
    }

    static ColType parseColType(const Token& token) {
        if (equalsIgnoreCase(token.text, "UINT32")) return ColType::UINT32;
        if (equalsIgnoreCase(token.text, "INT64")) return ColType::INT64;
        if (equalsIgnoreCase(token.text, "FLOAT")) return ColType::FLOAT;
        if (equalsIgnoreCase(token.text, "DOUBLE")) return ColType::DOUBLE;
        if (equalsIgnoreCase(token.text, "STRING")) return ColType::STRING;
        throw std::invalid_argument("unknown column type: " + token.text);
    }

    // cN or qualifier.cN, starting at an already-consumed identifier.
    ColumnRef parseColumn(const Token& first) {
        if (peek().kind != TokenKind::Dot) return parseColumnRef(first);
        ++pos_;
        ColumnRef ref = parseColumnRef(expect(TokenKind::Identifier, "column after '.'"));
        ref.qualifier = first.text;
        ref.text = first.text + "." + ref.text;
        return ref;
    }

    static ColumnRef parseColumnRef(const Token& token) {
        if (token.kind != TokenKind::Identifier || token.text.size() < 2 ||
            (token.text[0] != 'c' && token.text[0] != 'C')) {
            throw std::invalid_argument("expected column reference like c0");
        }
        const std::string digits = token.text.substr(1);
        if (!std::all_of(digits.begin(), digits.end(),
                         [](char ch) { return std::isdigit(static_cast<unsigned char>(ch)); })) {
            throw std::invalid_argument("expected column reference like c0");
        }
        if (digits.size() > 5 || std::stoul(digits) > 0xFFFFul)
            throw std::invalid_argument("column index out of range");
        const unsigned long index = std::stoul(digits);
        return {static_cast<uint16_t>(index), "c" + std::to_string(index), ""};
    }

    static uint64_t parseCount(const Token& token) {
        if (token.text.empty() ||
            !std::all_of(token.text.begin(), token.text.end(),
                         [](char ch) { return std::isdigit(static_cast<unsigned char>(ch)); }))
            throw std::invalid_argument("expected non-negative integer, got " + token.text);
        try {
            return std::stoull(token.text);
        } catch (const std::out_of_range&) {
            throw std::invalid_argument("integer out of range: " + token.text);
        }
    }

    bool match(TokenKind kind) {
        if (peek().kind != kind) return false;
        ++pos_;
        return true;
    }

    bool isKeyword(const char* keyword) const {
        return peek().kind == TokenKind::Identifier && equalsIgnoreCase(peek().text, keyword);
    }

    bool matchKeyword(const char* keyword) {
        if (!isKeyword(keyword)) return false;
        ++pos_;
        return true;
    }

    Token expect(TokenKind kind, const char* what) {
        if (peek().kind != kind) {
            const std::string got = peek().kind == TokenKind::End ? "end of input" : "'" + peek().text + "'";
            throw std::invalid_argument(std::string("expected ") + what + ", got " + got);
        }
        return tokens_[pos_++];
    }

    void expectKeyword(const char* keyword) {
        if (!matchKeyword(keyword)) {
            const std::string got = peek().kind == TokenKind::End ? "end of input" : "'" + peek().text + "'";
            throw std::invalid_argument(std::string("expected keyword ") + keyword + ", got " + got);
        }
    }

    const Token& peek() const { return tokens_[pos_]; }

    const std::vector<Token>& tokens_;
    size_t pos_ = 0;
};

}  // namespace

std::vector<Token> tokenize(const std::string& input) {
    return Tokenizer(input).run();
}

ParsedStatement parse(const std::string& input, const Params* params) {
    auto tokens = tokenize(input);
    for (auto& tok : tokens) {
        if (tok.kind != TokenKind::Param) continue;
        const unsigned long idx = tok.text.size() > 5 ? 0 : std::stoul(tok.text);
        if (idx == 0) throw std::invalid_argument("invalid parameter $" + tok.text);
        if (!params)
            throw std::invalid_argument("statement has parameters ($" + tok.text +
                                        "); bind values through a prepared statement");
        if (idx > params->size())
            throw std::invalid_argument("no value supplied for parameter $" + tok.text);
        const auto& value = (*params)[idx - 1];
        tok = value ? Token{TokenKind::Untyped, *value} : Token{TokenKind::Null, "NULL"};
    }
    return Parser(tokens).parse();
}

size_t countParams(const std::string& input) {
    size_t n = 0;
    for (const auto& tok : tokenize(input))
        if (tok.kind == TokenKind::Param && tok.text.size() <= 5) n = std::max<size_t>(n, std::stoul(tok.text));
    return n;
}

}  // namespace sql
