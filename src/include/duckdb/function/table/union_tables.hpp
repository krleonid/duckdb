//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/table/union_tables.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/function/table_function_decl.hpp"
#include "duckdb/function/built_in_functions.hpp"

namespace duckdb {

//! Scans a list of base tables with one operator, as a UNION ALL of the tables would
struct UnionTablesFunction {
	static void RegisterFunction(BuiltinFunctions &set);
	static TableFunction GetFunction();
};

} // namespace duckdb
