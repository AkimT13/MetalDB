#include "SqlExpr.hpp"

#include <cctype>
#include <cerrno>
#include <climits>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <stdexcept>

namespace sql {

namespace {

bool isInt(ColType t) { return t == ColType::UINT32 || t == ColType::INT64; }
bool isNumeric(ColType t) { return t != ColType::STRING; }

int64_t asInt(const ColValue& v) { return v.type == ColType::UINT32 ? static_cast<int64_t>(v.u32) : v.i64; }
double asDouble(const ColValue& v) {
    switch (v.type) {
        case ColType::UINT32: return v.u32;
        case ColType::INT64: return static_cast<double>(v.i64);
        case ColType::FLOAT: return v.f32;
        case ColType::DOUBLE: return v.f64;
        case ColType::STRING: break;
    }
    return 0;
}

const char* opName(Expr::Op op) {
    switch (op) {
        case Expr::Op::Add: return "+";
        case Expr::Op::Sub: return "-";
        case Expr::Op::Mul: return "*";
        case Expr::Op::Div: return "/";
        case Expr::Op::Mod: return "%";
        case Expr::Op::Concat: return "||";
    }
    return "?";
}

int precedence(const Expr& e) {
    if (e.kind == Expr::Kind::Negate) return 4;
    if (e.kind != Expr::Kind::Binary) return 5;
    switch (e.op) {
        case Expr::Op::Concat: return 1;
        case Expr::Op::Add:
        case Expr::Op::Sub: return 2;
        default: return 3;
    }
}

std::string literalString(const Token& t) {
    if (t.kind == TokenKind::Number) return t.text;
    if (t.kind == TokenKind::Null) return "NULL";
    std::string out = "'";
    for (char ch : t.text) {
        if (ch == '\'') out += "''";
        else out.push_back(ch);
    }
    return out + "'";
}

[[noreturn]] void outOfRange() { throw std::invalid_argument("bigint out of range"); }
[[noreturn]] void divByZero() { throw std::invalid_argument("division by zero"); }

std::string typeName(std::optional<ColType> t) {
    if (!t) return "NULL";
    switch (*t) {
        case ColType::UINT32: return "UINT32";
        case ColType::INT64: return "INT64";
        case ColType::FLOAT: return "FLOAT";
        case ColType::DOUBLE: return "DOUBLE";
        case ColType::STRING: return "STRING";
    }
    return "?";
}

// Common type of COALESCE arguments.
std::optional<ColType> commonType(const std::vector<std::optional<ColType>>& ts, const std::string& fn) {
    std::optional<ColType> out;
    for (const auto& t : ts) {
        if (!t) continue;
        if (!out) {
            out = isInt(*t) ? ColType::INT64 : (*t == ColType::FLOAT ? ColType::DOUBLE : *t);
            continue;
        }
        if ((*out == ColType::STRING) != (*t == ColType::STRING))
            throw std::invalid_argument(fn + " types " + typeName(out) + " and " + typeName(t) + " cannot be matched");
        if (*out != ColType::STRING && !isInt(*t)) out = ColType::DOUBLE;
    }
    return out;
}

ColValue toType(const ColValue& v, std::optional<ColType> t) {
    if (v.null || !t || v.type == *t) return v;
    if (*t == ColType::DOUBLE && v.type != ColType::STRING) return ColValue(asDouble(v));
    if (*t == ColType::INT64 && v.type == ColType::UINT32) return ColValue(static_cast<int64_t>(v.u32));
    return v;
}

size_t utf8Length(const std::string& s) {
    size_t n = 0;
    for (unsigned char ch : s) n += (ch & 0xC0) != 0x80;
    return n;
}

}  // namespace

std::string formatDouble(double v) {
    char buf[64];
    for (int precision = 15; precision <= 17; ++precision) {
        std::snprintf(buf, sizeof(buf), "%.*g", precision, v);
        if (precision == 17 || std::strtod(buf, nullptr) == v) break;
    }
    return buf;
}

std::string formatValue(const ColValue& value) {
    if (value.null) return "";
    switch (value.type) {
        case ColType::UINT32: return std::to_string(value.u32);
        case ColType::INT64: return std::to_string(value.i64);
        case ColType::FLOAT: {
            char buf[64];
            for (int precision = 6; precision <= 9; ++precision) {
                std::snprintf(buf, sizeof(buf), "%.*g", precision, static_cast<double>(value.f32));
                if (precision == 9 || std::strtof(buf, nullptr) == value.f32) break;
            }
            return buf;
        }
        case ColType::DOUBLE: return formatDouble(value.f64);
        case ColType::STRING: return value.str;
    }
    return "";
}

int compareValues(const ColValue& a, const ColValue& b) {
    if ((a.type == ColType::STRING) != (b.type == ColType::STRING))
        throw std::invalid_argument("cannot compare " + typeName(a.type) + " with " + typeName(b.type));
    if (a.type == ColType::STRING) {
        const int c = a.str.compare(b.str);
        return c < 0 ? -1 : (c > 0 ? 1 : 0);
    }
    if (isInt(a.type) && isInt(b.type)) {
        const int64_t x = asInt(a), y = asInt(b);
        return x < y ? -1 : (x > y ? 1 : 0);
    }
    const long double x = a.type == ColType::INT64 ? static_cast<long double>(a.i64) : asDouble(a);
    const long double y = b.type == ColType::INT64 ? static_cast<long double>(b.i64) : asDouble(b);
    if (x < y) return -1;
    if (x > y) return 1;
    if (x == y) return 0;
    return 2;
}

bool exprHasAggregate(const Expr& e) {
    if (e.kind == Expr::Kind::Aggregate) return true;
    for (const auto& a : e.args)
        if (exprHasAggregate(*a)) return true;
    return false;
}

bool exprHasColumns(const Expr& e) {
    if (e.kind == Expr::Kind::Column || e.kind == Expr::Kind::Name) return true;
    for (const auto& a : e.args)
        if (exprHasColumns(*a)) return true;
    return false;
}

std::string exprToString(const Expr& e) {
    switch (e.kind) {
        case Expr::Kind::Column: return e.column.text;
        case Expr::Kind::Literal: return literalString(e.literal);
        case Expr::Kind::Name: return e.name;
        case Expr::Kind::Negate: {
            const std::string inner = exprToString(*e.args[0]);
            return precedence(*e.args[0]) < 4 ? "-(" + inner + ")" : "-" + inner;
        }
        case Expr::Kind::Binary: {
            const int p = precedence(e);
            std::string l = exprToString(*e.args[0]), r = exprToString(*e.args[1]);
            if (precedence(*e.args[0]) < p) l = "(" + l + ")";
            if (precedence(*e.args[1]) <= p) r = "(" + r + ")";
            return l + " " + opName(e.op) + " " + r;
        }
        case Expr::Kind::Func:
        case Expr::Kind::Aggregate: {
            if (e.star) return e.name + "(*)";
            std::string out = e.name + "(";
            for (size_t i = 0; i < e.args.size(); ++i) out += (i ? ", " : "") + exprToString(*e.args[i]);
            return out + ")";
        }
    }
    return "";
}

ColValue literalValue(const Token& t) {
    switch (t.kind) {
        case TokenKind::Null: {
            return ColValue::Null(ColType::INT64);
        }
        case TokenKind::String: return ColValue(t.text);
        case TokenKind::Number:
        case TokenKind::Untyped: {
            const std::string& s = t.text;
            if (!s.empty() && s.find_first_of(".eE") == std::string::npos) {
                errno = 0;
                char* end = nullptr;
                const long long v = std::strtoll(s.c_str(), &end, 10);
                if (end == s.c_str() + s.size() && errno != ERANGE) return ColValue(static_cast<int64_t>(v));
            }
            char* end = nullptr;
            const double d = std::strtod(s.c_str(), &end);
            if (!s.empty() && end == s.c_str() + s.size()) return ColValue(d);
            if (t.kind == TokenKind::Untyped) return ColValue(s);
            throw std::invalid_argument("invalid numeric literal: " + s);
        }
        default: break;
    }
    throw std::invalid_argument("not a literal: " + t.text);
}

ColValue literalAs(const Token& tok, ColType t) {
    if (tok.kind != TokenKind::Untyped) return literalValue(tok);
    if (t == ColType::STRING) return ColValue(tok.text);
    ColValue v = literalValue(tok);
    if (v.type == ColType::STRING) throw std::invalid_argument("invalid numeric value '" + tok.text + "'");
    return v;
}

Token valueToLiteral(const ColValue& v) {
    if (v.null) return {TokenKind::Null, "NULL"};
    if (v.type == ColType::STRING) return {TokenKind::String, v.str};
    std::string text = formatValue(v);
    if (!isInt(v.type) && text.find_first_of(".eEni") == std::string::npos) text += ".0";  // stays DOUBLE
    return {TokenKind::Number, text};
}

std::optional<ColType> inferExprType(const Expr& e, const std::vector<ColType>& types) {
    std::optional<ColType> t;
    switch (e.kind) {
        case Expr::Kind::Column:
            if (e.column.index >= types.size()) throw std::invalid_argument("column " + e.column.text + " out of bounds");
            t = types[e.column.index];
            break;
        case Expr::Kind::Literal:
            if (e.literal.kind != TokenKind::Null) t = literalValue(e.literal).type;
            break;
        case Expr::Kind::Name:
            throw std::invalid_argument("column \"" + e.name + "\" does not exist");
        case Expr::Kind::Negate: {
            const auto a = inferExprType(*e.args[0], types);
            if (a && !isNumeric(*a)) throw std::invalid_argument("cannot negate " + typeName(a));
            if (a) t = isInt(*a) ? ColType::INT64 : ColType::DOUBLE;
            break;
        }
        case Expr::Kind::Binary: {
            const auto a = inferExprType(*e.args[0], types);
            const auto b = inferExprType(*e.args[1], types);
            if (e.op == Expr::Op::Concat) {
                t = ColType::STRING;
                break;
            }
            for (const auto* side : {&a, &b})
                if (*side && !isNumeric(**side))
                    throw std::invalid_argument(std::string("operator ") + opName(e.op) + " needs numbers, got " +
                                                typeName(a) + " " + opName(e.op) + " " + typeName(b) +
                                                " (use || to concatenate text)");
            if (!a && !b) break;
            t = (a && !isInt(*a)) || (b && !isInt(*b)) ? ColType::DOUBLE : ColType::INT64;
            break;
        }
        case Expr::Kind::Func: {
            std::vector<std::optional<ColType>> args;
            for (auto& a : e.args) args.push_back(inferExprType(*a, types));
            auto arity = [&](size_t lo, size_t hi) {
                if (args.size() < lo || args.size() > hi)
                    throw std::invalid_argument("wrong number of arguments to " + e.name + "()");
            };
            auto numericArg = [&](size_t i) {
                if (args[i] && !isNumeric(*args[i]))
                    throw std::invalid_argument(e.name + "() needs a number, got " + typeName(args[i]));
            };
            auto textArg = [&](size_t i) {
                if (args[i] && *args[i] != ColType::STRING)
                    throw std::invalid_argument(e.name + "() needs text, got " + typeName(args[i]));
            };
            if (e.name == "coalesce") {
                arity(1, SIZE_MAX);
                t = commonType(args, "COALESCE");
            } else if (e.name == "nullif") {
                arity(2, 2);
                (void)commonType(args, "NULLIF");
                t = args[0] && isInt(*args[0]) ? ColType::INT64 : args[0];
                if (t == ColType::FLOAT) t = ColType::DOUBLE;
            } else if (e.name == "abs") {
                arity(1, 1);
                numericArg(0);
                if (args[0]) t = isInt(*args[0]) ? ColType::INT64 : ColType::DOUBLE;
            } else if (e.name == "round") {
                arity(1, 2);
                numericArg(0);
                if (args.size() == 2 && args[1] && !isInt(*args[1]))
                    throw std::invalid_argument("round() decimal places must be an integer");
                if (args[0]) t = isInt(*args[0]) && args.size() == 1 ? ColType::INT64 : ColType::DOUBLE;
            } else if (e.name == "length") {
                arity(1, 1);
                textArg(0);
                t = ColType::INT64;
            } else if (e.name == "upper" || e.name == "lower") {
                arity(1, 1);
                textArg(0);
                t = ColType::STRING;
            } else {
                throw std::invalid_argument("unknown function: " + e.name);
            }
            break;
        }
        case Expr::Kind::Aggregate: {
            if (e.star) {
                t = ColType::INT64;
                break;
            }
            const auto a = inferExprType(*e.args[0], types);
            if (e.name == "count") t = ColType::INT64;
            else if (e.name == "avg" || e.name == "sum") {
                if (a && !isNumeric(*a)) throw std::invalid_argument(exprToString(e) + " requires a numeric column");
                t = e.name == "avg" ? ColType::DOUBLE : (a && !isInt(*a) ? ColType::DOUBLE : ColType::INT64);
            } else {
                t = a;  // min / max
            }
            break;
        }
    }
    e.type = t;
    return t;
}

ColValue evalExpr(const Expr& e, const std::vector<ColValue>& row) {
    switch (e.kind) {
        case Expr::Kind::Column: return row.at(e.column.index);
        case Expr::Kind::Literal: return literalValue(e.literal);
        case Expr::Kind::Name: throw std::invalid_argument("column \"" + e.name + "\" does not exist");
        case Expr::Kind::Aggregate: throw std::invalid_argument("aggregate " + exprToString(e) + " is not allowed here");
        case Expr::Kind::Negate: {
            const ColValue a = evalExpr(*e.args[0], row);
            if (a.null) return ColValue::Null(ColType::INT64);
            if (a.type == ColType::STRING) throw std::invalid_argument("cannot negate text");
            if (isInt(a.type)) {
                const int64_t x = asInt(a);
                if (x == INT64_MIN) outOfRange();
                return ColValue(static_cast<int64_t>(-x));
            }
            return ColValue(-asDouble(a));
        }
        case Expr::Kind::Binary: {
            if (e.op == Expr::Op::Concat) {
                auto text = [&](const Expr& side) -> ColValue {
                    if (side.kind == Expr::Kind::Literal && side.literal.kind == TokenKind::Untyped)
                        return ColValue(side.literal.text);
                    return evalExpr(side, row);
                };
                const ColValue a = text(*e.args[0]), b = text(*e.args[1]);
                if (a.null || b.null) return ColValue::Null(ColType::STRING);
                return ColValue(formatValue(a) + formatValue(b));
            }
            const ColValue a = evalExpr(*e.args[0], row), b = evalExpr(*e.args[1], row);
            if (a.null || b.null) return ColValue::Null(e.type.value_or(ColType::INT64));
            if (a.type == ColType::STRING || b.type == ColType::STRING)
                throw std::invalid_argument(std::string("operator ") + opName(e.op) + " needs numbers (use || for text)");
            if (isInt(a.type) && isInt(b.type)) {
                const int64_t x = asInt(a), y = asInt(b);
                int64_t r = 0;
                switch (e.op) {
                    case Expr::Op::Add:
                        if (__builtin_add_overflow(x, y, &r)) outOfRange();
                        break;
                    case Expr::Op::Sub:
                        if (__builtin_sub_overflow(x, y, &r)) outOfRange();
                        break;
                    case Expr::Op::Mul:
                        if (__builtin_mul_overflow(x, y, &r)) outOfRange();
                        break;
                    case Expr::Op::Div:
                        if (y == 0) divByZero();
                        if (x == INT64_MIN && y == -1) outOfRange();
                        r = x / y;
                        break;
                    case Expr::Op::Mod:
                        if (y == 0) divByZero();
                        r = y == -1 ? 0 : x % y;
                        break;
                    case Expr::Op::Concat: break;
                }
                return ColValue(r);
            }
            const double x = asDouble(a), y = asDouble(b);
            switch (e.op) {
                case Expr::Op::Add: return ColValue(x + y);
                case Expr::Op::Sub: return ColValue(x - y);
                case Expr::Op::Mul: return ColValue(x * y);
                case Expr::Op::Div:
                    if (y == 0) divByZero();
                    return ColValue(x / y);
                case Expr::Op::Mod:
                    if (y == 0) divByZero();
                    return ColValue(std::fmod(x, y));
                case Expr::Op::Concat: break;
            }
            return ColValue(0.0);
        }
        case Expr::Kind::Func: {
            if (e.name == "coalesce") {
                for (const auto& a : e.args) {
                    const ColValue v = evalExpr(*a, row);
                    if (!v.null) return toType(v, e.type);
                }
                return ColValue::Null(e.type.value_or(ColType::STRING));
            }
            const ColValue a = evalExpr(*e.args[0], row);
            if (e.name == "nullif") {
                if (a.null) return a;
                ColValue b = e.args[1]->kind == Expr::Kind::Literal ? literalAs(e.args[1]->literal, a.type)
                                                                    : evalExpr(*e.args[1], row);
                if (!b.null && compareValues(a, b) == 0) return ColValue::Null(e.type.value_or(a.type));
                return toType(a, e.type);
            }
            if (a.null) return ColValue::Null(e.type.value_or(ColType::INT64));
            if (e.name == "abs") {
                if (isInt(a.type)) {
                    const int64_t x = asInt(a);
                    if (x == INT64_MIN) outOfRange();
                    return ColValue(static_cast<int64_t>(x < 0 ? -x : x));
                }
                return ColValue(std::fabs(asDouble(a)));
            }
            if (e.name == "round") {
                int64_t places = 0;
                if (e.args.size() == 2) {
                    const ColValue p = evalExpr(*e.args[1], row);
                    if (p.null) return ColValue::Null(ColType::DOUBLE);
                    places = asInt(p);
                }
                if (e.args.size() == 1 && isInt(a.type)) return ColValue(asInt(a));
                // Ties round away from zero; scale by an exact power of ten either way.
                const double scale = std::pow(10.0, static_cast<double>(places < 0 ? -places : places));
                if (places < 0) return ColValue(std::round(asDouble(a) / scale) * scale);
                return ColValue(std::round(asDouble(a) * scale) / scale);
            }
            if (e.name == "length") return ColValue(static_cast<int64_t>(utf8Length(a.str)));
            if (e.name == "upper" || e.name == "lower") {
                std::string s = a.str;
                for (char& ch : s)
                    ch = e.name == "upper" ? static_cast<char>(std::toupper(static_cast<unsigned char>(ch)))
                                           : static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
                return ColValue(std::move(s));
            }
            throw std::invalid_argument("unknown function: " + e.name);
        }
    }
    return ColValue::Null(ColType::INT64);
}

ColValue castForAssignment(const ColValue& v, ColType target, size_t colIdx) {
    const std::string where = " for column c" + std::to_string(colIdx);
    if (v.null) return ColValue::Null(target);
    if (target == ColType::STRING) {
        if (v.type != ColType::STRING) throw std::invalid_argument("expected text" + where + ", got " + typeName(v.type));
        return v;
    }
    if (v.type == ColType::STRING) throw std::invalid_argument("expected a number" + where + ", got text");
    switch (target) {
        case ColType::UINT32:
        case ColType::INT64: {
            long double x = isInt(v.type) ? static_cast<long double>(asInt(v)) : std::nearbyint(asDouble(v));
            if (std::isnan(static_cast<double>(x))) throw std::invalid_argument("NaN cannot be stored" + where);
            if (target == ColType::UINT32) {
                if (x < 0 || x > 4294967295.0L) throw std::invalid_argument("value out of UINT32 range" + where);
                return ColValue(static_cast<uint32_t>(x));
            }
            if (isInt(v.type)) return ColValue(asInt(v));
            if (x < -9223372036854775808.0L || x >= 9223372036854775808.0L)
                throw std::invalid_argument("value out of INT64 range" + where);
            return ColValue(static_cast<int64_t>(x));
        }
        case ColType::FLOAT: return ColValue(static_cast<float>(asDouble(v)));
        case ColType::DOUBLE: return ColValue(asDouble(v));
        case ColType::STRING: break;
    }
    return v;
}

}  // namespace sql
