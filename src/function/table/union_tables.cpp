#include "duckdb/function/table/union_tables.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/dependency_list.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/insertion_order_preserving_map.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/execution/execution_context.hpp"
#include "duckdb/function/table/table_scan.hpp"
#include "duckdb/function/table_function_input.hpp"
#include "duckdb/parser/qualified_name.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"
#include "duckdb/storage/statistics/node_statistics.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"
#include "duckdb/transaction/local_storage.hpp"

namespace duckdb {

//! The statistics of the scanned tables together, computed once per bind
struct UnionTablesStatistics {
	mutex lock;
	//! The merged statistics of every table column, empty if not computed yet
	vector<unique_ptr<BaseStatistics>> column_stats;
	vector<bool> column_stats_loaded;
	optional_idx cardinality;
};

struct UnionTablesBindData : public TableFunctionData {
	//! The tables to scan, in the order they are scanned
	vector<reference<TableCatalogEntry>> tables;
	//! The number of columns that are read from the tables
	idx_t table_column_count = 0;
	//! The types of the columns that are read from the tables
	vector<LogicalType> table_column_types;
	//! For every table, the column of the table that holds each of the table columns
	vector<column_t> table_columns;
	//! The value of the table_id column for every table, empty if there is no such column
	vector<int64_t> table_ids;
	shared_ptr<UnionTablesStatistics> statistics = make_shared_ptr<UnionTablesStatistics>();

public:
	bool HasTableId() const {
		return !table_ids.empty();
	}
	//! The table_id column follows the table columns
	bool IsTableId(idx_t column) const {
		return HasTableId() && column == table_column_count;
	}
	column_t GetTableColumn(idx_t table_idx, idx_t column) const {
		return table_columns[table_idx * table_column_count + column];
	}

	unique_ptr<FunctionData> Copy() const override {
		auto result = make_uniq<UnionTablesBindData>();
		result->tables = tables;
		result->table_column_count = table_column_count;
		result->table_column_types = table_column_types;
		result->table_columns = table_columns;
		result->table_ids = table_ids;
		result->column_ids = column_ids;
		result->statistics = statistics;
		return std::move(result);
	}

	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<UnionTablesBindData>();
		if (tables.size() != other.tables.size() || table_columns != other.table_columns ||
		    table_ids != other.table_ids) {
			return false;
		}
		for (idx_t i = 0; i < tables.size(); i++) {
			if (!RefersToSameObject(tables[i].get(), other.tables[i].get())) {
				return false;
			}
		}
		return true;
	}
};

struct UnionTablesGlobalState : public GlobalTableFunctionState {
	UnionTablesGlobalState(const UnionTablesBindData &bind_data, TableFunctionInitInput &input)
	    : scan_function(TableScanFunction::GetFunction()), column_ids(input.column_ids),
	      projection_ids(input.projection_ids), op(input.op), table_count(bind_data.tables.size()) {
		if (input.filters && input.filters->HasFilters()) {
			filters = input.filters;
		}
		// the scan of a table only projects when it removes columns, any other projection happens after the scan
		if (!input.projection_ids.empty() && !input.CanRemoveFilterColumns()) {
			output_columns = input.projection_ids;
			for (auto &column : column_ids) {
				if (bind_data.IsTableId(column) || IsVirtualColumn(column)) {
					scan_types.emplace_back(LogicalType::ROW_TYPE);
				} else {
					scan_types.push_back(bind_data.table_column_types[column]);
				}
			}
		} else {
			scan_projection_ids = input.projection_ids;
		}
		for (idx_t i = 0; i < column_ids.size(); i++) {
			if (!bind_data.IsTableId(column_ids[i])) {
				continue;
			}
			// the scan of a table produces its row ids in the place of the table_id
			table_id_column = i;
			if (projection_ids.empty()) {
				table_id_output = i;
			}
			for (idx_t output_idx = 0; output_idx < projection_ids.size(); output_idx++) {
				if (projection_ids[output_idx] == i) {
					table_id_output = output_idx;
				}
			}
		}
	}

	//! The scan of a single table
	TableFunction scan_function;
	const vector<column_t> column_ids;
	const vector<idx_t> projection_ids;
	//! The projection of the scan of a table
	vector<idx_t> scan_projection_ids;
	//! The scanned column of every output column and the types of the scanned columns, if projected after the scan
	vector<column_t> output_columns;
	vector<LogicalType> scan_types;
	optional_ptr<TableFilterSet> filters;
	optional_ptr<const PhysicalOperator> op;
	//! The position of the table_id in the scanned columns and in the output, if it is scanned
	optional_idx table_id_column;
	optional_idx table_id_output;
	const idx_t table_count;
	//! The next table to scan
	atomic<idx_t> next_table {0};
	//! The number of tables that are scanned completely
	atomic<idx_t> finished_tables {0};

public:
	idx_t MaxThreads() const override {
		return table_count;
	}
};

struct UnionTablesLocalState : public LocalTableFunctionState {
	explicit UnionTablesLocalState(ExecutionContext &context) : context(context) {
	}

	ExecutionContext &context;
	//! The table this thread scans, if any
	optional_idx table_idx;
	unique_ptr<FunctionData> scan_bind_data;
	unique_ptr<GlobalTableFunctionState> scan_global_state;
	unique_ptr<LocalTableFunctionState> scan_local_state;
	//! The scanned columns, if they are projected after the scan
	DataChunk scan_chunk;

public:
	void OpenTable(ClientContext &client, const UnionTablesBindData &bind_data, UnionTablesGlobalState &gstate,
	               idx_t new_table_idx) {
		vector<column_t> scan_columns;
		scan_columns.reserve(gstate.column_ids.size());
		for (auto &column : gstate.column_ids) {
			if (bind_data.IsTableId(column)) {
				scan_columns.push_back(COLUMN_IDENTIFIER_ROW_ID);
			} else if (IsVirtualColumn(column)) {
				scan_columns.push_back(column);
			} else {
				scan_columns.push_back(bind_data.GetTableColumn(new_table_idx, column));
			}
		}
		scan_bind_data = make_uniq<TableScanBindData>(bind_data.tables[new_table_idx].get());
		TableFunctionInitInput scan_input(scan_bind_data.get(), std::move(scan_columns), gstate.scan_projection_ids,
		                                  gstate.filters, nullptr, gstate.op);
		scan_global_state = gstate.scan_function.init_global(client, scan_input);
		scan_local_state = gstate.scan_function.init_local(context, scan_input, scan_global_state.get());
		table_idx = new_table_idx;
	}

	void CloseTable() {
		scan_local_state.reset();
		scan_global_state.reset();
		scan_bind_data.reset();
		table_idx = optional_idx();
	}
};

static vector<Value> GetListArgument(const Value &value, const char *name) {
	if (value.IsNull()) {
		throw BinderException("union_tables: \"%s\" cannot be NULL", name);
	}
	auto &children = ListValue::GetChildren(value);
	for (auto &child : children) {
		if (child.IsNull()) {
			throw BinderException("union_tables: \"%s\" cannot contain NULL", name);
		}
	}
	return children;
}

static unique_ptr<FunctionData> UnionTablesBind(ClientContext &context, TableFunctionBindInput &input,
                                                vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto result = make_uniq<UnionTablesBindData>();
	auto table_names = GetListArgument(input.inputs[0], "tables");
	if (table_names.empty()) {
		throw BinderException("union_tables: at least one table is required");
	}
	CatalogEntryRetriever retriever(context);
	for (auto &table_name : table_names) {
		QualifiedName qname;
		string error;
		if (!QualifiedName::TryParse(table_name.GetValue<string>(), qname, error)) {
			throw ParserException(error);
		}
		qname = Binder::BindTableName(retriever, qname);
		auto &table = Catalog::GetEntry<TableCatalogEntry>(context, qname);
		if (!table.IsDuckTable()) {
			throw BinderException("union_tables: \"%s\" is not a DuckDB table", table_name.GetValue<string>());
		}
		Binder::RegisterEntryRead(input.binder, context, table);
		result->tables.push_back(table);
	}

	// the columns default to the columns of the first table
	auto &first_table = result->tables[0].get();
	auto columns_entry = input.named_parameters.find("columns");
	if (columns_entry != input.named_parameters.end()) {
		for (auto &column_name : GetListArgument(columns_entry->second, "columns")) {
			Identifier name(column_name.GetValue<string>());
			if (!first_table.ColumnExists(name)) {
				throw BinderException("union_tables: table \"%s\" does not have a column named \"%s\"",
				                      first_table.name.GetIdentifierName(), name.GetIdentifierName());
			}
			names.push_back(first_table.GetColumns().GetColumn(name).Name());
		}
	} else {
		for (auto &column : first_table.GetColumns().Logical()) {
			names.push_back(column.Name());
		}
	}
	for (auto &name : names) {
		return_types.push_back(first_table.GetColumns().GetColumn(name).Type());
	}
	result->table_column_count = names.size();
	result->table_column_types = return_types;

	result->table_columns.reserve(result->tables.size() * names.size());
	for (auto &table_ref : result->tables) {
		auto &table = table_ref.get();
		auto &columns = table.GetColumns();
		for (idx_t i = 0; i < names.size(); i++) {
			if (!columns.ColumnExists(names[i])) {
				throw BinderException("union_tables: table \"%s\" does not have a column named \"%s\"",
				                      table.name.GetIdentifierName(), names[i].GetIdentifierName());
			}
			auto &column = columns.GetColumn(names[i]);
			if (column.Generated()) {
				throw BinderException("union_tables: column \"%s\" of table \"%s\" is a generated column",
				                      names[i].GetIdentifierName(), table.name.GetIdentifierName());
			}
			if (column.Type() != return_types[i]) {
				throw BinderException("union_tables: column \"%s\" has type %s in table \"%s\", but type %s in table "
				                      "\"%s\"",
				                      names[i].GetIdentifierName(), column.Type().ToString(),
				                      table.name.GetIdentifierName(), return_types[i].ToString(),
				                      first_table.name.GetIdentifierName());
			}
			result->table_columns.push_back(column.Logical().index);
		}
	}

	auto table_ids_entry = input.named_parameters.find("table_ids");
	if (table_ids_entry != input.named_parameters.end()) {
		auto table_ids = GetListArgument(table_ids_entry->second, "table_ids");
		if (table_ids.size() != result->tables.size()) {
			throw BinderException("union_tables: got %llu tables, but %llu table_ids", result->tables.size(),
			                      table_ids.size());
		}
		for (auto &table_id : table_ids) {
			result->table_ids.push_back(table_id.GetValue<int64_t>());
		}
		names.emplace_back("table_id");
		return_types.push_back(LogicalType::BIGINT);
	}
	return std::move(result);
}

static unique_ptr<GlobalTableFunctionState> UnionTablesInitGlobal(ClientContext &context,
                                                                  TableFunctionInitInput &input) {
	return make_uniq<UnionTablesGlobalState>(input.bind_data->Cast<UnionTablesBindData>(), input);
}

static unique_ptr<LocalTableFunctionState>
UnionTablesInitLocal(ExecutionContext &context, TableFunctionInitInput &input, GlobalTableFunctionState *global_state) {
	auto &gstate = global_state->Cast<UnionTablesGlobalState>();
	auto result = make_uniq<UnionTablesLocalState>(context);
	if (!gstate.output_columns.empty()) {
		result->scan_chunk.Initialize(context.client, gstate.scan_types);
	}
	return std::move(result);
}

static void UnionTablesScan(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &bind_data = data.bind_data->Cast<UnionTablesBindData>();
	auto &gstate = data.global_state->Cast<UnionTablesGlobalState>();
	auto &lstate = data.local_state->Cast<UnionTablesLocalState>();
	while (true) {
		if (!lstate.table_idx.IsValid()) {
			auto table_idx = gstate.next_table++;
			if (table_idx >= gstate.table_count) {
				return;
			}
			lstate.OpenTable(context, bind_data, gstate, table_idx);
		}
		TableFunctionInput scan_data(lstate.scan_bind_data.get(), lstate.scan_local_state.get(),
		                             lstate.scan_global_state.get());
		if (gstate.output_columns.empty()) {
			gstate.scan_function.function(context, scan_data, output);
		} else {
			lstate.scan_chunk.Reset();
			gstate.scan_function.function(context, scan_data, lstate.scan_chunk);
			output.ReferenceColumns(lstate.scan_chunk, gstate.output_columns);
		}
		if (output.size() == 0) {
			lstate.CloseTable();
			gstate.finished_tables++;
			continue;
		}
		if (gstate.table_id_output.IsValid()) {
			auto table_id = bind_data.table_ids[lstate.table_idx.GetIndex()];
			output.data[gstate.table_id_output.GetIndex()].Reference(Value::BIGINT(table_id), count_t(output.size()));
		}
		return;
	}
}

static unique_ptr<BaseStatistics> MergeColumnStatistics(ClientContext &context, const UnionTablesBindData &bind_data,
                                                        idx_t column) {
	unique_ptr<BaseStatistics> result;
	for (idx_t table_idx = 0; table_idx < bind_data.tables.size(); table_idx++) {
		auto &table = bind_data.tables[table_idx].get().Cast<DuckTableEntry>();
		auto stats = table.GetStatistics(context, bind_data.GetTableColumn(table_idx, column));
		if (!stats) {
			return nullptr;
		}
		if (!result) {
			result = std::move(stats);
		} else {
			result->Merge(*stats);
		}
	}
	return result;
}

static unique_ptr<BaseStatistics> UnionTablesGetStatistics(ClientContext &context,
                                                           TableFunctionGetStatisticsInput &input) {
	auto &bind_data = input.bind_data->Cast<UnionTablesBindData>();
	if (!input.column_index.HasPrimaryIndex() || input.column_index.HasChildren()) {
		return nullptr;
	}
	auto column = input.column_index.GetPrimaryIndex();
	if (bind_data.IsTableId(column)) {
		auto stats = NumericStats::CreateEmpty(LogicalType::BIGINT);
		NumericStats::SetMin(stats, *std::min_element(bind_data.table_ids.begin(), bind_data.table_ids.end()));
		NumericStats::SetMax(stats, *std::max_element(bind_data.table_ids.begin(), bind_data.table_ids.end()));
		stats.SetHasNoNull();
		return stats.ToUnique();
	}
	if (column >= bind_data.table_column_count) {
		return nullptr;
	}
	auto &statistics = *bind_data.statistics;
	lock_guard<mutex> guard(statistics.lock);
	if (statistics.column_stats_loaded.empty()) {
		statistics.column_stats.resize(bind_data.table_column_count);
		statistics.column_stats_loaded.resize(bind_data.table_column_count, false);
	}
	if (!statistics.column_stats_loaded[column]) {
		statistics.column_stats[column] = MergeColumnStatistics(context, bind_data, column);
		statistics.column_stats_loaded[column] = true;
	}
	auto &stats = statistics.column_stats[column];
	return stats ? stats->ToUnique() : nullptr;
}

static unique_ptr<NodeStatistics> UnionTablesCardinality(ClientContext &context, const FunctionData *bind_data_p) {
	auto &bind_data = bind_data_p->Cast<UnionTablesBindData>();
	auto &statistics = *bind_data.statistics;
	lock_guard<mutex> guard(statistics.lock);
	if (!statistics.cardinality.IsValid()) {
		idx_t cardinality = 0;
		for (auto &table_ref : bind_data.tables) {
			auto &table = table_ref.get().Cast<DuckTableEntry>();
			auto &storage = table.GetStorage();
			cardinality += storage.GetTotalRows() + LocalStorage::Get(context, table.catalog).AddedRows(storage);
		}
		statistics.cardinality = cardinality;
	}
	return make_uniq<NodeStatistics>(statistics.cardinality.GetIndex());
}

//! A table counts half when its scan starts and half when its scan ends
static double UnionTablesProgress(ClientContext &context, const FunctionData *bind_data,
                                  const GlobalTableFunctionState *global_state) {
	auto &gstate = global_state->Cast<UnionTablesGlobalState>();
	auto started_tables = MinValue<idx_t>(gstate.next_table, gstate.table_count);
	auto scanned = static_cast<double>(started_tables + gstate.finished_tables);
	return 100 * scanned / static_cast<double>(2 * gstate.table_count);
}

static void UnionTablesDependency(LogicalDependencyList &entries, const FunctionData *bind_data_p) {
	auto &bind_data = bind_data_p->Cast<UnionTablesBindData>();
	for (auto &table : bind_data.tables) {
		entries.AddDependency(table.get());
	}
}

static InsertionOrderPreservingMap<string> UnionTablesToString(TableFunctionToStringInput &input) {
	InsertionOrderPreservingMap<string> result;
	auto &bind_data = input.bind_data->Cast<UnionTablesBindData>();
	result["Tables"] = to_string(bind_data.tables.size());
	return result;
}

//! The scan of a table cannot filter on the table_id: it scans row ids in its place
static bool UnionTablesSupportsPushdownType(const FunctionData &bind_data_p, idx_t column) {
	return !bind_data_p.Cast<UnionTablesBindData>().IsTableId(column);
}

static bool UnionTablesPushdownExpression(ClientContext &context, const LogicalGet &get, Expression &expression) {
	return true;
}

//! A copy of the scan reads the same tables, so it shares their statistics
static void UnionTablesCopyPushdown(const LogicalGet &source, LogicalGet &copy) {
	auto &source_data = source.bind_data->Cast<UnionTablesBindData>();
	auto &copy_data = copy.bind_data.write().Cast<UnionTablesBindData>();
	if (source_data.Equals(copy_data)) {
		copy_data.statistics = source_data.statistics;
	}
}

TableFunction UnionTablesFunction::GetFunction() {
	TableFunction union_tables("union_tables",
	                           FunctionSignature().AddPositionalOnly("tables", LogicalType::LIST(LogicalType::VARCHAR)),
	                           UnionTablesScan, UnionTablesBind, UnionTablesInitGlobal, UnionTablesInitLocal);
	union_tables.GetSignature().WithTypedKwargs("options", [](TypedKwargs &options) {
		options.Add("columns", LogicalType::LIST(LogicalType::VARCHAR))
		    .Add("table_ids", LogicalType::LIST(LogicalType::BIGINT));
	});
	union_tables.statistics_extended = UnionTablesGetStatistics;
	union_tables.cardinality = UnionTablesCardinality;
	union_tables.dependency = UnionTablesDependency;
	union_tables.to_string = UnionTablesToString;
	union_tables.table_scan_progress = UnionTablesProgress;
	union_tables.supports_pushdown_type = UnionTablesSupportsPushdownType;
	union_tables.pushdown_expression = UnionTablesPushdownExpression;
	union_tables.copy_pushdown = UnionTablesCopyPushdown;
	union_tables.projection_pushdown = true;
	union_tables.filter_pushdown = true;
	union_tables.filter_prune = true;
	return union_tables;
}

void UnionTablesFunction::RegisterFunction(BuiltinFunctions &set) {
	set.AddFunction(GetFunction());
}

} // namespace duckdb
