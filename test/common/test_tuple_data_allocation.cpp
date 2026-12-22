#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/common/types/row/integer_partitioned_tuple_data.hpp"
#include "duckdb/common/types/row/tuple_data_collection.hpp"
#include "duckdb/common/types/row/tuple_data_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/storage/arena_allocator.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "test_helpers.hpp"

namespace duckdb {

TEST_CASE("Merged tuple data parts do not accumulate arena allocations", "[tuple_data_allocation]") {
	if (STANDARD_VECTOR_SIZE < 8) {
		return;
	}
	const vector<Value> payloads {Value::BIGINT(42), Value("inline"), Value(string(32, 'x')),
	                              Value(LogicalType::VARCHAR)};
	for (const auto &payload : payloads) {
		DYNAMIC_SECTION(payload.ToString()) {
			DuckDB db(nullptr);
			Connection con(db);
			auto &buffer_manager = BufferManager::GetBufferManager(*con.context);
			auto arena = make_shared_ptr<ArenaAllocator>(buffer_manager.GetBufferAllocator());
			vector<LogicalType> types {LogicalType::BIGINT, payload.type()};
			// A destructor keeps every append on the slow path, including fixed-size rows.
			AggregateFunction function({}, LogicalType::BIGINT, nullptr, nullptr, nullptr, nullptr, nullptr,
			                           AggregateFunction::NoClusterUpdate(), AggregateFunction::NoBind(),
			                           [](Vector &, AggregateInputData &, idx_t) {});
			vector<AggregateObject> aggregates;
			aggregates.emplace_back(BoundAggregateFunction(function), nullptr, 0, sizeof(uint64_t),
			                        AggregateType::NON_DISTINCT, PhysicalType::INT64);
			auto layout = make_shared_ptr<TupleDataLayout>();
			layout->Initialize(types, std::move(aggregates), TupleDataValidityType::CAN_HAVE_NULL_VALUES);
			TupleDataCollection collection(buffer_manager, layout, MemoryTag::HASH_TABLE, arena, *con.context);
			DataChunk input;
			input.Initialize(Allocator::DefaultAllocator(), types);
			const auto row_count = MinValue<idx_t>(64, STANDARD_VECTOR_SIZE - 3);

			for (idx_t round = 0; round < 2; round++) {
				TupleDataAppendState append_state;
				collection.InitializeAppend(append_state, TupleDataPinProperties::KEEP_EVERYTHING_PINNED);
				idx_t next_row = 0;
				auto append = [&](idx_t count) {
					input.Reset();
					{
						auto keys = FlatVector::Writer<int64_t>(input.data[0], count);
						for (idx_t i = 0; i < count; i++) {
							keys.WriteValue(NumericCast<int64_t>(next_row++));
						}
					}
					input.data[1].Reference(payload, count_t(count));
					collection.Append(append_state, input);
				};
				append(1);
				append(1);
				const auto arena_size = arena->SizeInBytes();
				for (idx_t i = 2; i < row_count; i++) {
					append(1);
				}
				REQUIRE(arena->SizeInBytes() == arena_size);

				// Cross a chunk boundary, leaving a merged-away part before the last part in the array.
				append(STANDARD_VECTOR_SIZE);
				append(1);
				const auto second_chunk_arena_size = arena->SizeInBytes();
				append(1);
				REQUIRE(arena->SizeInBytes() == second_chunk_arena_size);
				collection.FinalizePinState(append_state.pin_state);
				collection.Unpin();

				TupleDataCollection combined(buffer_manager, layout, MemoryTag::HASH_TABLE, nullptr, *con.context);
				combined.Combine(collection);
				// Reusing the source must not overwrite metadata transferred with the segment.
				collection.InitializeAppend(append_state, TupleDataPinProperties::KEEP_EVERYTHING_PINNED);
				append(1);
				append(1);
				append(1);
				collection.FinalizePinState(append_state.pin_state);
				collection.Reset();

				TupleDataScanState scan_state;
				combined.InitializeScan(scan_state);
				DataChunk output;
				output.Initialize(Allocator::DefaultAllocator(), types);
				idx_t scanned = 0;
				while (combined.Scan(scan_state, output)) {
					for (idx_t i = 0; i < output.size(); i++) {
						REQUIRE(output.GetValue(0, i) == Value::BIGINT(NumericCast<int64_t>(scanned++)));
						REQUIRE(Value::NotDistinctFrom(output.GetValue(1, i), payload));
					}
				}
				REQUIRE(scanned == row_count + STANDARD_VECTOR_SIZE + 2);
			}
		}
	}
}

TEST_CASE("Integer-partitioned row append respects the source selection", "[tuple_data_allocation]") {
	if (STANDARD_VECTOR_SIZE < 6) {
		return;
	}
	DuckDB db(nullptr);
	Connection con(db);
	auto &buffer_manager = BufferManager::GetBufferManager(*con.context);
	vector<LogicalType> types {LogicalType::BIGINT};
	auto layout = make_shared_ptr<TupleDataLayout>();
	layout->Initialize(types, TupleDataValidityType::CAN_HAVE_NULL_VALUES);
	TupleDataCollection source(buffer_manager, layout, MemoryTag::ORDER_BY, nullptr, *con.context);
	TupleDataAppendState source_state;
	source.InitializeAppend(source_state, TupleDataPinProperties::KEEP_EVERYTHING_PINNED);
	DataChunk chunk;
	chunk.Initialize(Allocator::DefaultAllocator(), types);
	{
		auto keys = FlatVector::Writer<int64_t>(chunk.data[0], 6);
		keys.WriteValue(0);
		keys.WriteValue(1);
		keys.WriteValue(2);
		keys.WriteNull();
		keys.WriteValue(99);
		keys.WriteValue(-1);
	}
	source.Append(source_state, chunk);

	IntegerPartitionedTupleData target(buffer_manager, layout, MemoryTag::ORDER_BY, 0, Value::BIGINT(0), 3,
	                                   *con.context);
	PartitionedTupleDataAppendState target_state;
	target.InitializeAppendState(target_state);
	SelectionVector selection(5);
	const idx_t selected_rows[] = {4, 2, 3, 5, 2};
	for (idx_t i = 0; i < 5; i++) {
		selection.set_index(i, selected_rows[i]);
	}
	target.Append(target_state, source_state.chunk_state, 5, selection);
	target.FlushAppendState(target_state);
	REQUIRE(target.Count() == 5);

	vector<vector<Value>> expected {{},
	                                {},
	                                {Value::BIGINT(2), Value::BIGINT(2)},
	                                {Value(LogicalType::BIGINT)},
	                                {Value::BIGINT(99), Value::BIGINT(-1)}};
	for (idx_t i = 0; i < expected.size(); i++) {
		auto &partition = *target.GetPartitions()[i];
		REQUIRE(partition.Count() == expected[i].size());
		TupleDataScanState scan;
		partition.InitializeScan(scan);
		idx_t row = 0;
		while (partition.Scan(scan, chunk)) {
			for (idx_t j = 0; j < chunk.size(); j++) {
				REQUIRE(Value::NotDistinctFrom(chunk.GetValue(0, j), expected[i][row++]));
			}
		}
		REQUIRE(row == expected[i].size());
	}
}

TEST_CASE("Tuple data allocation accounting follows retained blocks", "[tuple_data_allocation]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &buffer_manager = BufferManager::GetBufferManager(*con.context);
	vector<LogicalType> types {LogicalType::BIGINT, LogicalType::VARCHAR};
	auto layout = make_shared_ptr<TupleDataLayout>();
	layout->Initialize(types, TupleDataValidityType::CAN_HAVE_NULL_VALUES);
	TupleDataCollection first(buffer_manager, layout, MemoryTag::HASH_TABLE, nullptr, *con.context);
	TupleDataCollection second(buffer_manager, layout, MemoryTag::HASH_TABLE, nullptr, *con.context);
	REQUIRE(first.GetBlockAllocationSize() == 0);

	DataChunk chunk;
	chunk.Initialize(Allocator::DefaultAllocator(), types);
	{
		auto keys = FlatVector::Writer<int64_t>(chunk.data[0], STANDARD_VECTOR_SIZE);
		auto strings = FlatVector::Writer<string_t>(chunk.data[1], STANDARD_VECTOR_SIZE);
		const string payload(4096, 'x');
		for (idx_t i = 0; i < STANDARD_VECTOR_SIZE; i++) {
			keys.WriteValue(NumericCast<int64_t>(i));
			strings.WriteValue(string_t(payload));
		}
	}
	chunk.CheckCardinality(STANDARD_VECTOR_SIZE);
	first.Append(chunk);
	const auto first_size = first.GetBlockAllocationSize();
	REQUIRE(first_size >= STANDARD_VECTOR_SIZE * (4096 + layout->GetRowWidth()));
	first.Unpin();
	REQUIRE(first.GetBlockAllocationSize() == first_size);

	second.Append(chunk);
	const auto second_size = second.GetBlockAllocationSize();
	first.Combine(second);
	REQUIRE(first.GetBlockAllocationSize() == first_size + second_size);
	REQUIRE(second.GetBlockAllocationSize() == 0);

	// Reusing the source must not release allocations transferred to the destination.
	second.Append(chunk);
	second.Reset();
	REQUIRE(second.GetBlockAllocationSize() == 0);
	REQUIRE(first.GetBlockAllocationSize() == first_size + second_size);

	{
		TupleDataChunkIterator iterator(first, TupleDataPinProperties::DESTROY_AFTER_DONE, true);
		while (!iterator.Done()) {
			iterator.Next();
		}
	}
	REQUIRE(first.GetBlockAllocationSize() == 0);
	first.Reset();
	first.Append(chunk);
	REQUIRE(first.GetBlockAllocationSize() == first_size);
	first.Reset();
	REQUIRE(first.GetBlockAllocationSize() == 0);
}

TEST_CASE("Tuple data chunk ranges visit the same chunks as chunk indices", "[tuple_data_allocation]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &buffer_manager = BufferManager::GetBufferManager(*con.context);
	vector<LogicalType> types {LogicalType::BIGINT};
	auto layout = make_shared_ptr<TupleDataLayout>();
	layout->Initialize(types, TupleDataValidityType::CAN_HAVE_NULL_VALUES);
	TupleDataCollection collection(buffer_manager, layout, MemoryTag::HASH_TABLE, nullptr, *con.context);

	// One segment per source, each with its own chunk count and one of two partition indices
	const vector<idx_t> segment_chunk_counts {1, 3, 1, 2, 1, 1, 4};
	const idx_t partition_count = 2;
	DataChunk chunk;
	chunk.Initialize(Allocator::DefaultAllocator(), types);
	vector<idx_t> chunk_partitions;
	int64_t next_key = 0;
	for (idx_t segment_idx = 0; segment_idx < segment_chunk_counts.size(); segment_idx++) {
		TupleDataCollection source(buffer_manager, layout, MemoryTag::HASH_TABLE, nullptr, *con.context);
		source.SetPartitionIndex(segment_idx % partition_count);
		for (idx_t i = 0; i < segment_chunk_counts[segment_idx]; i++) {
			chunk.Reset();
			{
				auto keys = FlatVector::Writer<int64_t>(chunk.data[0], STANDARD_VECTOR_SIZE);
				for (idx_t row = 0; row < STANDARD_VECTOR_SIZE; row++) {
					keys.WriteValue(next_key++);
				}
			}
			chunk.CheckCardinality(STANDARD_VECTOR_SIZE);
			source.Append(chunk);
			chunk_partitions.push_back(segment_idx % partition_count);
		}
		collection.Combine(source);
	}
	const auto chunk_count = collection.ChunkCount();
	REQUIRE(chunk_count == chunk_partitions.size());

	// The first key of every chunk identifies it
	const auto key_offset = layout->GetOffsets()[0];
	auto scan = [&](TupleDataChunkIterator &iterator) {
		vector<int64_t> first_keys;
		do {
			first_keys.push_back(Load<int64_t>(iterator.GetRowLocations()[0] + key_offset));
		} while (iterator.Next());
		REQUIRE(iterator.Done());
		return first_keys;
	};

	vector<TupleDataChunkPosition> positions;
	TupleDataChunkCursor cursor(collection);
	while (cursor.Next()) {
		positions.push_back(cursor.Position());
	}
	REQUIRE(positions.size() == chunk_count);
	// The position past the last chunk
	positions.push_back(cursor.Position());

	const auto properties = TupleDataPinProperties::UNPIN_AFTER_DONE;
	for (idx_t from = 0; from < chunk_count; from++) {
		for (idx_t to = from + 1; to <= chunk_count; to++) {
			TupleDataChunkIterator by_index(collection, properties, from, to, false);
			const auto expected = scan(by_index);
			REQUIRE(expected.size() == to - from);

			TupleDataChunkIterator by_range(collection, properties,
			                                TupleDataChunkRange {positions[from], positions[to]}, false);
			REQUIRE(scan(by_range) == expected);

			// The end may also be given as the end of the segment holding the last chunk
			const auto &last = positions[to - 1];
			TupleDataChunkIterator by_segment_end(
			    collection, properties,
			    TupleDataChunkRange {positions[from], {last.segment_index, last.chunk_index + 1}}, false);
			REQUIRE(scan(by_segment_end) == expected);
		}
	}

	TupleDataChunkIterator all_by_index(collection, properties, false);
	const auto all_keys = scan(all_by_index);
	TupleDataChunkIterator all_by_range(collection, properties, collection.GetChunkRange(), false);
	REQUIRE(scan(all_by_range) == all_keys);

	// The per-partition ranges cover every chunk of their partition once, in order
	for (idx_t max_chunks_per_range = 1; max_chunks_per_range <= 5; max_chunks_per_range++) {
		const auto ranges = collection.GetChunkRangesPerPartition(partition_count, max_chunks_per_range);
		REQUIRE(ranges.size() == partition_count);
		for (idx_t partition_idx = 0; partition_idx < partition_count; partition_idx++) {
			vector<int64_t> expected;
			for (idx_t chunk_idx = 0; chunk_idx < chunk_count; chunk_idx++) {
				if (chunk_partitions[chunk_idx] == partition_idx) {
					expected.push_back(all_keys[chunk_idx]);
				}
			}
			vector<int64_t> actual;
			for (const auto &range : ranges[partition_idx]) {
				TupleDataChunkIterator iterator(collection, properties, range, false);
				const auto range_keys = scan(iterator);
				REQUIRE(range_keys.size() <= max_chunks_per_range);
				actual.insert(actual.end(), range_keys.begin(), range_keys.end());
			}
			REQUIRE(actual == expected);
		}
	}
}

TEST_CASE("Tuple data heap reclamation crosses chunks without heap references", "[tuple_data_allocation]") {
	struct ReclamationCase {
		string name;
		vector<idx_t> string_lengths;
		idx_t begin;
		idx_t end;
		bool releases_heap;
	};
	vector<ReclamationCase> cases {
	    {"empty boundaries", {0, 1024, 0, 32}, 0, 2, true},
	    {"empty begin", {0, 1024, 32}, 0, 2, true},
	    {"empty end", {1024, 0, 0, 32}, 0, 1, true},
	    {"trailing empty chunks", {0, 1024, 0}, 0, 2, true},
	    {"later incremental range", {32, 0, 1024, 0, 32}, 1, 3, true},
	    {"all-empty range", {0, 0, 32}, 0, 2, false},
	    {"shared heap across a gap", {32, 0, 32, 0}, 0, 2, false},
	};
	vector<idx_t> long_gap(64, 0);
	long_gap.front() = 1024;
	long_gap.back() = 32;
	cases.push_back({"long empty gap", std::move(long_gap), 0, 1, true});

	for (const auto &test_case : cases) {
		DYNAMIC_SECTION(test_case.name) {
			DuckDB db(nullptr);
			Connection con(db);
			auto &buffer_manager = BufferManager::GetBufferManager(*con.context);
			vector<LogicalType> types {LogicalType::VARCHAR};
			auto layout = make_shared_ptr<TupleDataLayout>();
			layout->Initialize(types, TupleDataValidityType::CAN_HAVE_NULL_VALUES);
			TupleDataCollection collection(buffer_manager, layout, MemoryTag::ORDER_BY, nullptr, *con.context);
			const auto large_string_size =
			    MaxValue<idx_t>(1024, 4 * buffer_manager.GetBlockSize() / STANDARD_VECTOR_SIZE);
			auto payload_for_chunk = [&](idx_t chunk_idx) {
				const auto length = test_case.string_lengths[chunk_idx];
				return length ? string(length == 1024 ? large_string_size : length,
				                       static_cast<char>('a' + chunk_idx % 26))
				              : "inline";
			};
			TupleDataAppendState append_state;
			collection.InitializeAppend(append_state, TupleDataPinProperties::KEEP_EVERYTHING_PINNED);
			DataChunk chunk;
			chunk.Initialize(Allocator::DefaultAllocator(), types);
			for (idx_t chunk_idx = 0; chunk_idx < test_case.string_lengths.size(); chunk_idx++) {
				chunk.Reset();
				const auto length = test_case.string_lengths[chunk_idx];
				const auto payload = payload_for_chunk(chunk_idx);
				{
					auto writer = FlatVector::Writer<string_t>(chunk.data[0], STANDARD_VECTOR_SIZE);
					for (idx_t i = 0; i < STANDARD_VECTOR_SIZE; i++) {
						// One small heap value keeps sharing independent of the configured vector size.
						if (!length || (length == 32 && i != 0)) {
							if (i % 2 == 0) {
								writer.WriteNull();
							} else {
								writer.WriteValue(string_t("inline"));
							}
						} else {
							writer.WriteValue(string_t(payload));
						}
					}
				}
				collection.Append(append_state, chunk);
			}
			collection.FinalizePinState(append_state.pin_state);
			REQUIRE(collection.ChunkCount() == test_case.string_lengths.size());
			// Releasing more than all row memory before the end boundary proves that heap memory was released.
			const auto max_row_memory = (test_case.end * STANDARD_VECTOR_SIZE / collection.TuplesPerBlock() + 1) *
			                            buffer_manager.GetBlockAllocSize();
			if (test_case.begin) {
				collection.DestroyChunks(0, test_case.begin);
			}
			const auto before = buffer_manager.GetUsedMemory();
			collection.DestroyChunks(test_case.begin, test_case.end);
			collection.Unpin();
			const auto after = buffer_manager.GetUsedMemory();
			REQUIRE(after <= before);
			if (test_case.releases_heap) {
				REQUIRE(before - after > max_row_memory);
			} else {
				REQUIRE(before - after <= max_row_memory);
			}

			// Fresh pins must still work for later chunks, including a heap shared across an empty gap.
			TupleDataScanState scan_state;
			collection.InitializeScan(scan_state);
			collection.Seek(scan_state, test_case.end);
			idx_t chunk_idx = test_case.end;
			while (collection.Scan(scan_state, chunk)) {
				const auto length = test_case.string_lengths[chunk_idx];
				const auto expected = payload_for_chunk(chunk_idx);
				idx_t row_idx = 0;
				for (auto value : chunk.data[0].Values<string_t>()) {
					const auto inline_row = !length || (length == 32 && row_idx != 0);
					if (inline_row && row_idx % 2 == 0) {
						REQUIRE_FALSE(value.IsValid());
					} else {
						REQUIRE(value.IsValid());
						REQUIRE(value.GetValue().GetString() == (inline_row ? "inline" : expected));
					}
					row_idx++;
				}
				REQUIRE(row_idx == STANDARD_VECTOR_SIZE);
				chunk_idx++;
			}
			REQUIRE(chunk_idx == test_case.string_lengths.size());
		}
	}
}

TEST_CASE("Out-of-memory pin during append does not leave counted rows", "[tuple_data_allocation]") {
	DuckDB db(nullptr);
	Connection con(db);
	// Unpinned blocks can be evicted, and the fillers below can reach the limit
	REQUIRE_NO_FAIL(con.Query("SET temp_directory='" + TestCreatePath("tuple_data_allocation_oom") + "'"));
	REQUIRE_NO_FAIL(con.Query("SET memory_limit='2MB'"));
	auto &buffer_manager = BufferManager::GetBufferManager(*con.context);

	// With an aggregate destructor, appends re-pin the row block to zero the states
	AggregateFunction function({}, LogicalType::BIGINT, nullptr, nullptr, nullptr, nullptr, nullptr,
	                           AggregateFunction::NoClusterUpdate(), AggregateFunction::NoBind(),
	                           [](Vector &, AggregateInputData &, idx_t) {});
	vector<AggregateObject> aggregates;
	aggregates.emplace_back(BoundAggregateFunction(function), nullptr, 0, sizeof(uint64_t), AggregateType::NON_DISTINCT,
	                        PhysicalType::INT64);
	vector<LogicalType> types {LogicalType::BIGINT};
	auto layout = make_shared_ptr<TupleDataLayout>();
	layout->Initialize(types, std::move(aggregates), TupleDataValidityType::CAN_HAVE_NULL_VALUES);
	TupleDataCollection collection(buffer_manager, layout, MemoryTag::HASH_TABLE, nullptr, *con.context);
	DataChunk chunk;
	chunk.Initialize(Allocator::DefaultAllocator(), types);
	chunk.data[0].Sequence(0, 1, STANDARD_VECTOR_SIZE);
	chunk.CheckCardinality(STANDARD_VECTOR_SIZE);
	// Leaves room in the row block, which is unpinned afterwards
	collection.Append(chunk);

	// Evict the row block and pin all remaining memory
	vector<BufferHandle> fillers;
	auto exhaust_memory = [&]() {
		while (true) {
			fillers.push_back(buffer_manager.Allocate(MemoryTag::EXTENSION, buffer_manager.GetBlockSize()));
		}
	};
	REQUIRE_THROWS_WITH(exhaust_memory(), Catch::Contains("could not allocate block"));
	REQUIRE_THROWS_WITH(collection.Append(chunk), Catch::Contains("failed to pin block"));
	REQUIRE(collection.ChunkCount() == 1);
}

} // namespace duckdb
