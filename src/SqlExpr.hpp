#pragma once
// Scalar expressions (sql::Expr): type inference, evaluation, rendering.
//
// Semantics follow PostgreSQL: integer arithmetic is 64-bit (UINT32 / INT64
// operands promote to INT64) and fails on overflow ("bigint out of range");
// integer division truncates toward zero; any FLOAT / DOUBLE operand makes the
// result DOUBLE; division or modulo by zero fails ("division by zero"); NULL in,
// NULL out (COALESCE / NULLIF aside); `||` concatenates text (numbers are
// formatted as they print).

#include <optional>
#include <string>
#include <vector>

#include "SqlAst.hpp"

namespace sql {

// Calls fn(ColumnRef&) for every column referenced by `e`.
template <class E, class F>
void forEachExprColumn(E& e, F&& fn) {
    if (e.kind == Expr::Kind::Column) fn(e.column);
    for (auto& a : e.args) forEachExprColumn(*a, fn);
}

bool exprHasAggregate(const Expr& e);
bool exprHasColumns(const Expr& e);  // columns or unresolved names

// Result type, annotating every node's `type`; nullopt for a bare NULL. Throws
// std::invalid_argument for type errors, unknown names, or out-of-range columns.
std::optional<ColType> inferExprType(const Expr& e, const std::vector<ColType>& columnTypes);

// Evaluates `e` over `row` (indexed by ColumnRef::index). Aggregate / Name nodes
// must have been rewritten away. Run inferExprType first.
ColValue evalExpr(const Expr& e, const std::vector<ColValue>& row);

// Value of a literal token: integer → INT64, decimal → DOUBLE, string → STRING,
// NULL → NULL; an untyped bound parameter is numeric when it parses as a number.
ColValue literalValue(const Token& t);
// A literal token compared with / combined with a value of type `t`: an untyped
// bound parameter takes that type, other literals keep their own.
ColValue literalAs(const Token& t, ColType type);
// A value as a literal token (constant folding).
Token valueToLiteral(const ColValue& v);

// Converts a computed value to a column's type for UPDATE ... SET: numbers convert
// between numeric types (rounding to integers, range-checked); STRING only from text.
ColValue castForAssignment(const ColValue& v, ColType target, size_t colIdx);

// Three-way compare of two non-NULL values of compatible types (both text or both
// numeric); 2 when unordered (NaN). Throws on text vs number.
int compareValues(const ColValue& a, const ColValue& b);

// Text of a value as query results print it (shortest round-trip for floats).
std::string formatValue(const ColValue& v);
std::string formatDouble(double v);

}  // namespace sql
