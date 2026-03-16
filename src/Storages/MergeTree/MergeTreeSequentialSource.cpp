#include <Storages/MergeTree/MergeTreeSequentialSource.h>
#include <Storages/MergeTree/MergeTreeBlockReadUtils.h>
#include <Storages/MergeTree/LoadedMergeTreeDataPartInfoForReader.h>
#include <Storages/MergeTree/MergeTreeDataSelectExecutor.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <Processors/Transforms/FilterTransform.h>
#include <Processors/QueryPlan/ISourceStep.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <QueryPipeline/Pipe.h>
#include <Interpreters/Context.h>
#include <Processors/Chunk.h>
#include <Processors/Sources/NullSource.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Common/logger_useful.h>
#include <Processors/Merges/Algorithms/MergeTreePartLevelInfo.h>
#include <Core/Settings.h>
#include <Storages/MergeTree/MergeTreeReadersChain.h>
#include <Storages/MergeTree/PatchParts/MergeTreePatchReader.h>
#include <Storages/MergeTree/MergeTreeReadTask.h>
#include <Storages/MergeTree/PatchParts/RangesInPatchParts.h>
#include <Storages/MergeTree/checkDataPart.h>

namespace DB
{


namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

/// Lightweight (in terms of logic) stream for reading single part from
/// MergeTree, used for merges and mutations.
///
/// NOTE:
///  It doesn't filter out rows that are deleted with lightweight deletes.
///  Use createMergeTreeSequentialSource filter out those rows.
class MergeTreeSequentialSource : public ISource
{
public:
    MergeTreeSequentialSource(
        Block result_header,
        MergeTreeSequentialSourceType type,
        const MergeTreeData & storage_,
        StorageSnapshotPtr storage_snapshot_,
        MergeTreeReadTaskInfoPtr read_task_info_,
        std::optional<MarkRanges> mark_ranges_,
        bool read_with_direct_io_,
        bool prefetch,
        bool from_lwd_mutation_ = false);

    ~MergeTreeSequentialSource() override;

    String getName() const override { return "MergeTreeSequentialSource"; }

    size_t getCurrentMark() const { return current_mark; }

protected:
    Chunk generate() override;

private:
    void updateRowsToRead(size_t mark_number);

    const MergeTreeData & storage;
    StorageSnapshotPtr storage_snapshot;
    MergeTreeReadTaskInfoPtr read_task_info;

    LoggerPtr log = getLogger("MergeTreeSequentialSource");

    MarkRanges mark_ranges;
    std::vector<MarkRanges> patch_ranges;
    std::shared_ptr<MarkCache> mark_cache;

    MergeTreeReadTask::Readers readers;
    MergeTreeReadersChain readers_chain;

    /// Should read using direct IO
    bool read_with_direct_io;

    /// Current mark at which we stop reading
    size_t current_mark = 0;

    /// Number of rows to read from current mark
    size_t current_rows_to_read = 0;

    /// Use max_block_size in optimized lightweight delete
    bool from_lwd_mutation = false;

    /// Max rows to read at a time, use for LWD
    size_t max_rows_to_read = 0;

    /// Number of marks to read from current mark, use for LWD
    size_t num_marks_to_read = 0;

    /// Closes readers and unlock part locks
    void finish();
};

MergeTreeSequentialSource::MergeTreeSequentialSource(
    Block result_header,
    MergeTreeSequentialSourceType type,
    const MergeTreeData & storage_,
    StorageSnapshotPtr storage_snapshot_,
    MergeTreeReadTaskInfoPtr read_task_info_,
    std::optional<MarkRanges> mark_ranges_,
    bool read_with_direct_io_,
    bool prefetch,
    bool from_lwd_mutation_)
    : ISource(std::move(result_header))
    , storage(storage_)
    , storage_snapshot(std::move(storage_snapshot_))
    , read_task_info(std::move(read_task_info_))
    , mark_ranges(std::move(mark_ranges_).value_or(MarkRanges{MarkRange(0, read_task_info->data_part->getMarksCount())}))
    , mark_cache(storage.getContext()->getMarkCache())
    , read_with_direct_io(read_with_direct_io_)
    , from_lwd_mutation(from_lwd_mutation_)
{
    const auto & data_part = read_task_info->data_part;
    const auto & columns_to_read = read_task_info->task_columns.columns;

    /// Print column name but don't pollute logs in case of many columns.
    if (columns_to_read.size() == 1)
        LOG_DEBUG(log, "Reading {} marks from part {}, total {} rows starting from the beginning of the part, column {}",
            data_part->getMarksCount(), data_part->name, data_part->rows_count, columns_to_read.front().name);
    else
        LOG_DEBUG(log, "Reading {} marks from part {}, total {} rows starting from the beginning of the part",
            data_part->getMarksCount(), data_part->name, data_part->rows_count);


    size_t merge_tree_min_read_task_size = storage.getContext()->getSettingsRef().merge_tree_min_read_task_size;
    RangesInPatchParts ranges_in_patch_parts(merge_tree_min_read_task_size);

    ranges_in_patch_parts.addPart(data_part, read_task_info->patch_parts, mark_ranges);
    ranges_in_patch_parts.optimize();
    patch_ranges = ranges_in_patch_parts.getRanges(data_part, read_task_info->patch_parts, mark_ranges);

    const auto & context = storage.getContext();
    ReadSettings read_settings = context->getReadSettings();
    read_settings.read_from_filesystem_cache_if_exists_otherwise_bypass_cache = !storage.getSettings()->force_read_through_cache_for_merges;

    /// It does not make sense to use pthread_threadpool for background merges/mutations
    /// And also to preserve backward compatibility
    read_settings.local_fs_method = LocalFSReadMethod::pread;
    if (read_with_direct_io)
        read_settings.direct_io_threshold = 1;

    /// Configure throttling
    switch (type)
    {
        case Mutation:
            read_settings.local_throttler = context->getMutationsThrottler();
            break;
        case Merge:
            read_settings.local_throttler = context->getMergesThrottler();
            break;
    }
    read_settings.remote_throttler = read_settings.local_throttler;

    MergeTreeReaderSettings reader_settings =
    {
        .read_settings = read_settings,
        .save_marks_in_cache = false,
        .can_read_part_without_marks = true,
    };

    MergeTreeReadTask::Extras extras =
    {
        .mark_cache = mark_cache.get(),
        .reader_settings = reader_settings,
        .storage_snapshot = storage_snapshot,
    };

    readers = MergeTreeReadTask::createReaders(read_task_info, extras, mark_ranges, patch_ranges);

    if (!readers.prewhere.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Sequential source doesn't support PREWHERE");

    if (prefetch && !data_part->isEmpty())
        readers.main->prefetchBeginOfRange(Priority{});

    MergeTreeRangeReader range_reader(readers.main.get(), {}, nullptr,true);
    readers_chain = MergeTreeReadersChain{{std::move(range_reader)}, readers.patches};

    /// Try to read many marks at once in a readRows() to speed up the sequential read for LWD mutation.
    if (from_lwd_mutation)
    {
        size_t sequential_read_max_rows = storage.getContext()->getSettingsRef().max_block_size;

        /// Enabled when index_granuality * 2 is small than global default index_granularity and rows count in part is larger than it.
        const auto & data_settings = storage.getSettings();
        if (data_settings->index_granularity * 2 < sequential_read_max_rows && data_part->rows_count > sequential_read_max_rows)
            max_rows_to_read = sequential_read_max_rows;

        LOG_DEBUG(log, "max_rows_to_read = {}, sequential_read_max_rows = {}", max_rows_to_read, sequential_read_max_rows);
    }

    updateRowsToRead(0);
}

void MergeTreeSequentialSource::updateRowsToRead(size_t mark_number)
{
    const auto & index_granularity = read_task_info->data_part->index_granularity;
    if (mark_number < index_granularity.getMarksCountWithoutFinal())
        current_rows_to_read = index_granularity.getMarkRows(mark_number);

    /// Try to read many marks at a time in cases when index_granularity is small
    if (max_rows_to_read)
    {
        num_marks_to_read = 1;

        size_t num_marks_in_part = index_granularity.getMarksCountWithoutFinal();
        size_t next_mark_number = mark_number + num_marks_to_read;
        while (current_rows_to_read < max_rows_to_read && next_mark_number < num_marks_in_part)
        {
            size_t next_mark_rows = index_granularity.getMarkRows(next_mark_number);

            /// Read rows no more than max_rows_to_read
            if (next_mark_rows == 0 || current_rows_to_read + next_mark_rows > max_rows_to_read)
                break;

            /// Add next mark rows and num_marks_to_read
            current_rows_to_read += next_mark_rows;
            ++num_marks_to_read;
        }
    }
}

Chunk MergeTreeSequentialSource::generate()
try
{
    const auto & index_granularity = read_task_info->data_part->index_granularity;
    if (current_mark >= index_granularity.getMarksCountWithoutFinal())
    {
        finish();
        return {};
    }

    if (isCancelled())
        return {};

    auto read_result = readers_chain.read(current_rows_to_read, mark_ranges, patch_ranges);
    if (!read_result.num_rows)
        return {};

    if (read_result.num_rows > current_rows_to_read)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Read {} rows, more than requested to read: {}", read_result.num_rows, current_rows_to_read);

    current_rows_to_read -= read_result.num_rows;

    if (!current_rows_to_read)
    {
        /// Add more marks in LWD mutation
        if (max_rows_to_read)
            current_mark += num_marks_to_read;
        else
            ++current_mark;

        updateRowsToRead(current_mark);
    }

    const auto & result_header = getPort().getHeader();
    const auto & reader_header = readers_chain.getSampleBlock();

    Columns result_columns;
    result_columns.reserve(result_header.columns());

    for (size_t i = 0; i < result_header.columns(); ++i)
    {
        auto pos = reader_header.getPositionByName(result_header.safeGetByPosition(i).name);
        auto & result_column = result_columns.emplace_back(std::move(read_result.columns[pos]));
        result_column->assumeMutableRef().shrinkToFit();
    }

    auto result = Chunk(std::move(result_columns), read_result.num_rows);
    /// Part level is useful for next step for merging non-merge tree table
    bool add_part_level = storage.merging_params.mode != MergeTreeData::MergingParams::Ordinary;

    if (add_part_level)
        result.getChunkInfos().add(std::make_shared<MergeTreePartLevelInfo>(read_task_info->data_part->info.level));

    return result;
}
catch (...)
{
    /// Suspicion of the broken part. A part is added to the queue for verification.
    if (!isRetryableException(std::current_exception()))
        storage.reportBrokenPart(read_task_info->data_part);
    throw;
}

void MergeTreeSequentialSource::finish()
{
    /** Close the files (before destroying the object).
     * When many sources are created, but simultaneously reading only a few of them,
     * buffers don't waste memory.
     */
    readers = {};
    read_task_info.reset();
}

MergeTreeSequentialSource::~MergeTreeSequentialSource() = default;


Pipe createMergeTreeSequentialSource(
    MergeTreeSequentialSourceType type,
    const MergeTreeData & storage,
    const StorageSnapshotPtr & storage_snapshot,
    MergeTreeData::DataPartPtr data_part,
    AlterConversionsPtr alter_conversions,
    Names columns_to_read,
    std::optional<MarkRanges> mark_ranges,
    std::shared_ptr<std::atomic<size_t>> filtered_rows_count,
    bool apply_deleted_mask,
    bool read_with_direct_io,
    bool prefetch,
    bool from_lwd_mutation)
{
    auto info = std::make_shared<MergeTreeReadTaskInfo>();
    info->data_part = data_part;
    info->alter_conversions = alter_conversions;

    /// The part might have some rows masked by lightweight deletes
    bool has_lightweight_delete = info->data_part->hasLightweightDelete() || info->alter_conversions->hasLightweightDelete();
    const bool need_to_filter_deleted_rows = apply_deleted_mask && has_lightweight_delete && !info->data_part->info.isPatch();
    const bool has_filter_column = std::ranges::find(columns_to_read, RowExistsColumn::name) != columns_to_read.end();

    if (need_to_filter_deleted_rows)
    {
        if (!has_filter_column)
            columns_to_read.push_back(RowExistsColumn::name);

        info->mutation_steps.push_back(createLightweightDeleteStep(!has_filter_column));
    }

    auto result_header = storage_snapshot->getSampleBlockForColumns(columns_to_read);
    LoadedMergeTreeDataPartInfoForReader info_for_reader(info->data_part, info->alter_conversions);

    info->task_columns = getReadTaskColumnsForMerge(info_for_reader, storage_snapshot, columns_to_read, info->mutation_steps);
    info->task_columns.moveAllColumnsFromPrewhere();

    if (info->alter_conversions->hasPatches())
    {
        auto options = GetColumnsOptions(GetColumnsOptions::AllPhysical).withVirtuals().withSubcolumns();
        auto all_read_columns = info->task_columns.getAllColumnNames();
        auto all_read_columns_list = storage_snapshot->getColumnsByNames(options, all_read_columns);
        info->patch_parts = info->alter_conversions->getPatchesForColumns(all_read_columns_list, need_to_filter_deleted_rows);

        addPatchPartsColumns(
            info->task_columns,
            storage_snapshot,
            options,
            info->patch_parts,
            all_read_columns,
            need_to_filter_deleted_rows);
    }

    auto column_part_source = std::make_shared<MergeTreeSequentialSource>(
        std::move(result_header),
        type,
        storage,
        storage_snapshot,
        std::move(info),
        std::move(mark_ranges),
        read_with_direct_io,
        prefetch,
        from_lwd_mutation);

    Pipe pipe(std::move(column_part_source));

    /// Add filtering step that discards deleted rows
    if (need_to_filter_deleted_rows)
    {
        pipe.addSimpleTransform([filtered_rows_count, has_filter_column](const Block & header)
        {
            return std::make_shared<FilterTransform>(
                header, nullptr, RowExistsColumn::name, !has_filter_column, false, filtered_rows_count);
        });
    }

    return pipe;
}

/// A Query Plan step to read from a single Merge Tree part
/// using Merge Tree Sequential Source (which reads strictly sequentially in a single thread).
/// This step is used for mutations because the usual reading is too tricky.
/// Previously, sequential reading was achieved by changing some settings like max_threads,
/// however, this approach lead to data corruption after some new settings were introduced.
class ReadFromPart final : public ISourceStep
{
public:
    ReadFromPart(
        MergeTreeSequentialSourceType type_,
        const MergeTreeData & storage_,
        const StorageSnapshotPtr & storage_snapshot_,
        MergeTreeData::DataPartPtr data_part_,
        AlterConversionsPtr alter_conversions_,
        Names columns_to_read_,
        bool apply_deleted_mask_,
        bool from_lwd_mutation_,
        std::optional<ActionsDAG> filter_,
        ContextPtr context_,
        LoggerPtr log_)
        : ISourceStep(DataStream{.header = storage_snapshot_->getSampleBlockForColumns(columns_to_read_)})
        , type(type_)
        , storage(storage_)
        , storage_snapshot(storage_snapshot_)
        , data_part(std::move(data_part_))
        , alter_conversions(std::move(alter_conversions_))
        , columns_to_read(std::move(columns_to_read_))
        , apply_deleted_mask(apply_deleted_mask_)
        , from_lwd_mutation(from_lwd_mutation_)
        , filter(std::move(filter_))
        , context(std::move(context_))
        , log(log_)
    {
    }

    String getName() const override { return fmt::format("ReadFromPart({})", data_part->name); }

    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override
    {
        std::optional<MarkRanges> mark_ranges;

        const auto & metadata_snapshot = storage_snapshot->metadata;
        if (filter && metadata_snapshot->hasPrimaryKey())
        {
            const auto & primary_key = storage_snapshot->metadata->getPrimaryKey();
            const Names & primary_key_column_names = primary_key.column_names;
            KeyCondition key_condition(&*filter, context, primary_key_column_names, primary_key.expression);
            LOG_DEBUG(log, "Key condition: {}", key_condition.toString());

            if (!key_condition.alwaysFalse())
                mark_ranges = MergeTreeDataSelectExecutor::markRangesFromPKRange(
                    data_part,
                    metadata_snapshot,
                    key_condition,
                    /*part_offset_condition=*/{},
                    /*exact_ranges=*/nullptr,
                    context->getSettingsRef(),
                    log);

            if (mark_ranges && mark_ranges->empty())
            {
                pipeline.init(Pipe(std::make_unique<NullSource>(output_stream->header)));
                return;
            }
        }

        auto source = createMergeTreeSequentialSource(type,
            storage,
            storage_snapshot,
            data_part,
            alter_conversions,
            columns_to_read,
            std::move(mark_ranges),
            /*filtered_rows_count=*/ nullptr,
            apply_deleted_mask,
            /*read_with_direct_io=*/ false,
            /*prefetch=*/ false,
            from_lwd_mutation);

        pipeline.init(Pipe(std::move(source)));
    }

private:
    MergeTreeSequentialSourceType type;
    const MergeTreeData & storage;
    StorageSnapshotPtr storage_snapshot;
    MergeTreeData::DataPartPtr data_part;
    const AlterConversionsPtr alter_conversions;
    Names columns_to_read;
    const std::shared_ptr<std::atomic<size_t>> filtered_rows_count;
    bool apply_deleted_mask;
    bool from_lwd_mutation;
    std::optional<ActionsDAG> filter;
    ContextPtr context;
    LoggerPtr log;
};

void createReadFromPartStep(
    MergeTreeSequentialSourceType type,
    QueryPlan & plan,
    const MergeTreeData & storage,
    const StorageSnapshotPtr & storage_snapshot,
    MergeTreeData::DataPartPtr data_part,
    AlterConversionsPtr alter_conversions,
    Names columns_to_read,
    bool apply_deleted_mask,
    bool from_lwd_mutation,
    std::optional<ActionsDAG> filter,
    ContextPtr context,
    LoggerPtr log)
{
    auto reading = std::make_unique<ReadFromPart>(type,
        storage, storage_snapshot,
        std::move(data_part), std::move(alter_conversions),
        std::move(columns_to_read), apply_deleted_mask, from_lwd_mutation,
        std::move(filter), std::move(context), log);

    plan.addStep(std::move(reading));
}

}
