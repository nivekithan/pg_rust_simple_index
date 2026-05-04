use pgrx::prelude::*;
use pgrx::{pg_sys, PgBox};
use std::ffi::{c_void, CStr};
use std::ptr;

::pgrx::pg_module_magic!(name, version);

struct AjTextBuildState {
    index_tuples: f64,
}

struct AjTextScanState {
    query: pg_sys::Datum,
    has_query: bool,
    current_block: pg_sys::BlockNumber,
    current_offset: pg_sys::OffsetNumber,
}

#[pg_extern(sql = "
    CREATE OR REPLACE FUNCTION ajtext_handler(internal)
    RETURNS index_am_handler
    PARALLEL SAFE IMMUTABLE STRICT
    LANGUAGE c AS 'MODULE_PATHNAME', '@FUNCTION_NAME@';

    CREATE ACCESS METHOD ajtext TYPE INDEX HANDLER ajtext_handler;

    CREATE OPERATOR CLASS ajtext_ops
    DEFAULT FOR TYPE text USING ajtext AS
        OPERATOR 1 = (text, text);
")]
fn ajtext_handler(_fcinfo: pg_sys::FunctionCallInfo) -> PgBox<pg_sys::IndexAmRoutine> {
    let mut amroutine =
        unsafe { PgBox::<pg_sys::IndexAmRoutine>::alloc_node(pg_sys::NodeTag::T_IndexAmRoutine) };

    amroutine.amstrategies = 1;
    amroutine.amsupport = 0;
    amroutine.amoptsprocnum = 0;
    amroutine.amcanorder = false;
    amroutine.amcanorderbyop = false;
    amroutine.amcanhash = false;
    amroutine.amconsistentequality = false; // We should set it true soon
    amroutine.amconsistentordering = false;
    amroutine.amcanbackward = false;
    amroutine.amcanunique = false;
    amroutine.amcanmulticol = false;
    amroutine.amoptionalkey = false;
    amroutine.amsearcharray = false;
    amroutine.amsearchnulls = false;
    amroutine.amstorage = false;
    amroutine.amclusterable = false;
    amroutine.ampredlocks = false;
    amroutine.amcanparallel = false;
    amroutine.amcanbuildparallel = false;
    amroutine.amcaninclude = false;
    amroutine.amusemaintenanceworkmem = false;
    amroutine.amsummarizing = false;
    amroutine.amparallelvacuumoptions = 0;
    amroutine.amkeytype = pg_sys::InvalidOid;

    amroutine.ambuild = Some(ajtext_build);
    amroutine.ambuildempty = Some(ajtext_build_empty);
    amroutine.aminsert = Some(ajtext_insert);
    amroutine.aminsertcleanup = None;
    amroutine.ambulkdelete = Some(ajtext_bulk_delete);
    amroutine.amvacuumcleanup = Some(ajtext_vacuum_cleanup);
    amroutine.amcanreturn = None;
    amroutine.amcostestimate = Some(ajtext_cost_estimate);
    amroutine.amgettreeheight = None;
    amroutine.amoptions = Some(ajtext_options);
    amroutine.amproperty = None;
    amroutine.ambuildphasename = None;
    amroutine.amvalidate = Some(ajtext_validate);
    amroutine.amadjustmembers = None;
    amroutine.ambeginscan = Some(ajtext_begin_scan);
    amroutine.amrescan = Some(ajtext_rescan);
    amroutine.amgettuple = Some(ajtext_get_tuple);
    amroutine.amgetbitmap = None;
    amroutine.amendscan = Some(ajtext_end_scan);
    amroutine.ammarkpos = None;
    amroutine.amrestrpos = None;
    amroutine.amestimateparallelscan = None;
    amroutine.aminitparallelscan = None;
    amroutine.amparallelrescan = None;
    amroutine.amtranslatestrategy = None;
    amroutine.amtranslatecmptype = None;

    amroutine.into_pg_boxed()
}

#[pg_guard]
unsafe extern "C-unwind" fn ajtext_build(
    heap_relation: pg_sys::Relation,
    index_relation: pg_sys::Relation,
    index_info: *mut pg_sys::IndexInfo,
) -> *mut pg_sys::IndexBuildResult {
    let blocks = pg_sys::RelationGetNumberOfBlocksInFork(
        index_relation,
        pg_sys::ForkNumber::MAIN_FORKNUM,
    );

    if blocks != 0 {
        let relname_ptr = pg_sys::SPI_getrelname(index_relation);
        let relname = CStr::from_ptr(relname_ptr).to_string_lossy();

        pgrx::error!("index \"{}\" already contains data", relname);
    }

    let mut state = AjTextBuildState { index_tuples: 0.0 };

    let heap_tuples = pg_sys::table_index_build_scan(
        heap_relation,
        index_relation,
        index_info,
        true,
        true,
        Some(ajtext_build_callback),
        (&mut state as *mut AjTextBuildState).cast(),
        ptr::null_mut(),
    );

    let result = pg_sys::palloc(std::mem::size_of::<pg_sys::IndexBuildResult>())
        as *mut pg_sys::IndexBuildResult;

    (*result).heap_tuples = heap_tuples;
    (*result).index_tuples = state.index_tuples;

    result
}

#[pg_guard]
unsafe extern "C-unwind" fn ajtext_build_callback(
    index_relation: pg_sys::Relation,
    heap_tid: pg_sys::ItemPointer,
    values: *mut pg_sys::Datum,
    isnull: *mut bool,
    tuple_is_alive: bool,
    state: *mut c_void,
) {
    if !tuple_is_alive || *isnull.add(0) {
        return;
    }

    let build_state = &mut *(state as *mut AjTextBuildState);
    let text_ptr = (*values.add(0)).cast_mut_ptr::<pg_sys::text>();
    let cstring = pg_sys::text_to_cstring(text_ptr);
    let text_value = CStr::from_ptr(cstring).to_string_lossy();

    pgrx::notice!("ajtext build value: {}", text_value);

    let itup = pg_sys::index_form_tuple((*index_relation).rd_att, values, isnull);
    (*itup).t_tid = *heap_tid;

    ajtext_insert_index_tuple(index_relation, itup);

    // TODO: wrap temporary IndexTuple ownership in a safe Rust abstraction so callers do not need manual pfree.
    pg_sys::pfree(itup.cast());

    build_state.index_tuples += 1.0;
}

unsafe fn ajtext_insert_index_tuple(
    index_relation: pg_sys::Relation,
    itup: pg_sys::IndexTuple,
) {
    let item_size = pg_sys::IndexTupleSize(itup);
    let block_count = pg_sys::RelationGetNumberOfBlocksInFork(
        index_relation,
        pg_sys::ForkNumber::MAIN_FORKNUM,
    );

    let buffer = if block_count == 0 {
        ajtext_extend_index(index_relation)
    } else {
        let buffer = pg_sys::ReadBuffer(index_relation, block_count - 1);
        pg_sys::LockBuffer(buffer, pg_sys::BUFFER_LOCK_EXCLUSIVE as i32);

        let page = pg_sys::BufferGetPage(buffer);
        if pg_sys::PageGetFreeSpace(page) >= item_size {
            buffer
        } else {
            pg_sys::UnlockReleaseBuffer(buffer);
            ajtext_extend_index(index_relation)
        }
    };

    let page = pg_sys::BufferGetPage(buffer);
    if pg_sys::PageGetFreeSpace(page) < item_size {
        pg_sys::UnlockReleaseBuffer(buffer);
        pgrx::error!("index tuple is too large for ajtext page");
    }

    let offset = pg_sys::PageAddItemExtended(page, itup.cast(), item_size, 0, 0);
    if offset == 0 {
        pg_sys::UnlockReleaseBuffer(buffer);
        pgrx::error!("failed to add tuple to ajtext index page");
    }

    pg_sys::MarkBufferDirty(buffer);
    pg_sys::UnlockReleaseBuffer(buffer);
}

unsafe fn ajtext_extend_index(index_relation: pg_sys::Relation) -> pg_sys::Buffer {
    let buffer = pg_sys::ReadBuffer(index_relation, u32::MAX);
    pg_sys::LockBuffer(buffer, pg_sys::BUFFER_LOCK_EXCLUSIVE as i32);

    let page = pg_sys::BufferGetPage(buffer);
    pg_sys::PageInit(page, pg_sys::BLCKSZ as usize, 0);
    pg_sys::MarkBufferDirty(buffer);

    buffer
}

#[pg_guard]
unsafe extern "C-unwind" fn ajtext_build_empty(index_relation: pg_sys::Relation) {
    let buffer = ajtext_extend_index(index_relation);
    pg_sys::UnlockReleaseBuffer(buffer);
}

#[pg_guard]
unsafe extern "C-unwind" fn ajtext_insert(
    index_relation: pg_sys::Relation,
    values: *mut pg_sys::Datum,
    isnull: *mut bool,
    heap_tid: pg_sys::ItemPointer,
    _heap_relation: pg_sys::Relation,
    _check_unique: pg_sys::IndexUniqueCheck::Type,
    _index_unchanged: bool,
    _index_info: *mut pg_sys::IndexInfo,
) -> bool {
    if *isnull.add(0) {
        return false;
    }

    let itup = pg_sys::index_form_tuple((*index_relation).rd_att, values, isnull);
    (*itup).t_tid = *heap_tid;

    ajtext_insert_index_tuple(index_relation, itup);

    pg_sys::pfree(itup.cast());

    false
}

#[pg_guard]
unsafe extern "C-unwind" fn ajtext_bulk_delete(
    info: *mut pg_sys::IndexVacuumInfo,
    stats: *mut pg_sys::IndexBulkDeleteResult,
    callback: pg_sys::IndexBulkDeleteCallback,
    callback_state: *mut c_void,
) -> *mut pg_sys::IndexBulkDeleteResult {
    let stats = if stats.is_null() {
        pg_sys::palloc0(std::mem::size_of::<pg_sys::IndexBulkDeleteResult>())
            as *mut pg_sys::IndexBulkDeleteResult
    } else {
        stats
    };

    let index_relation = (*info).index;
    let block_count = pg_sys::RelationGetNumberOfBlocksInFork(
        index_relation,
        pg_sys::ForkNumber::MAIN_FORKNUM,
    );

    let mut num_index_tuples = 0.0;
    let mut tuples_removed = 0.0;

    for block_number in 0..block_count {
        let buffer = pg_sys::ReadBuffer(index_relation, block_number);
        pg_sys::LockBuffer(buffer, pg_sys::BUFFER_LOCK_EXCLUSIVE as i32);

        let page = pg_sys::BufferGetPage(buffer);
        let mut offset = 1;
        let mut max_offset = pg_sys::PageGetMaxOffsetNumber(page);
        let mut removed_on_page = false;

        while offset <= max_offset {
            let item_id = pg_sys::PageGetItemId(page, offset);
            let itup = pg_sys::PageGetItem(page, item_id).cast::<pg_sys::IndexTupleData>();

            if let Some(callback) = callback {
                if callback(&mut (*itup).t_tid, callback_state) {
                    pg_sys::PageIndexTupleDelete(page, offset);
                    tuples_removed += 1.0;
                    max_offset -= 1;
                    removed_on_page = true;
                    continue;
                }
            }

            num_index_tuples += 1.0;
            offset += 1;
        }

        if removed_on_page {
            pg_sys::MarkBufferDirty(buffer);
        }

        pg_sys::UnlockReleaseBuffer(buffer);
    }

    (*stats).num_pages = block_count;
    (*stats).estimated_count = false;
    (*stats).num_index_tuples = num_index_tuples;
    (*stats).tuples_removed += tuples_removed;

    stats
}

#[pg_guard]
unsafe extern "C-unwind" fn ajtext_vacuum_cleanup(
    info: *mut pg_sys::IndexVacuumInfo,
    stats: *mut pg_sys::IndexBulkDeleteResult,
) -> *mut pg_sys::IndexBulkDeleteResult {
    if stats.is_null() {
        return ptr::null_mut();
    }

    (*stats).num_pages = pg_sys::RelationGetNumberOfBlocksInFork(
        (*info).index,
        pg_sys::ForkNumber::MAIN_FORKNUM,
    );

    stats
}

#[pg_guard]
unsafe extern "C-unwind" fn ajtext_cost_estimate(
    _root: *mut pg_sys::PlannerInfo,
    _path: *mut pg_sys::IndexPath,
    _loop_count: f64,
    index_startup_cost: *mut pg_sys::Cost,
    index_total_cost: *mut pg_sys::Cost,
    index_selectivity: *mut pg_sys::Selectivity,
    index_correlation: *mut f64,
    index_pages: *mut f64,
) {
    *index_startup_cost = 1.0e10;
    *index_total_cost = 1.0e10;
    *index_selectivity = 1.0;
    *index_correlation = 0.0;
    *index_pages = 1.0;
}

#[pg_guard]
unsafe extern "C-unwind" fn ajtext_options(
    _reloptions: pg_sys::Datum,
    _validate: bool,
) -> *mut pg_sys::bytea {
    ptr::null_mut()
}

#[pg_guard]
unsafe extern "C-unwind" fn ajtext_validate(_opclassoid: pg_sys::Oid) -> bool {
    true
}

#[pg_guard]
unsafe extern "C-unwind" fn ajtext_begin_scan(
    index_relation: pg_sys::Relation,
    nkeys: std::ffi::c_int,
    norderbys: std::ffi::c_int,
) -> pg_sys::IndexScanDesc {
    let scan = pg_sys::RelationGetIndexScan(index_relation, nkeys, norderbys);
    let state = pg_sys::palloc0(std::mem::size_of::<AjTextScanState>()) as *mut AjTextScanState;

    (*state).current_offset = 1;
    (*scan).opaque = state.cast();

    scan
}

#[pg_guard]
unsafe extern "C-unwind" fn ajtext_rescan(
    scan: pg_sys::IndexScanDesc,
    keys: pg_sys::ScanKey,
    nkeys: std::ffi::c_int,
    _orderbys: pg_sys::ScanKey,
    _norderbys: std::ffi::c_int,
) {
    let state = &mut *((*scan).opaque as *mut AjTextScanState);

    state.has_query = false;
    state.query = pg_sys::Datum::from(0);
    state.current_block = 0;
    state.current_offset = 1;

    if nkeys <= 0 || keys.is_null() {
        return;
    }

    let key = &*keys;
    if key.sk_strategy != 1 || (key.sk_flags as u32 & pg_sys::SK_ISNULL) != 0 {
        return;
    }

    state.query = key.sk_argument;
    state.has_query = true;
}

#[pg_guard]
unsafe extern "C-unwind" fn ajtext_get_tuple(
    scan: pg_sys::IndexScanDesc,
    direction: pg_sys::ScanDirection::Type,
) -> bool {
    if direction != pg_sys::ScanDirection::ForwardScanDirection {
        pgrx::error!("ajtext only supports forward index scans");
    }

    let state = &mut *((*scan).opaque as *mut AjTextScanState);
    if !state.has_query {
        return false;
    }

    (*scan).xs_recheck = false;

    let index_relation = (*scan).indexRelation;
    let block_count = pg_sys::RelationGetNumberOfBlocksInFork(
        index_relation,
        pg_sys::ForkNumber::MAIN_FORKNUM,
    );

    while state.current_block < block_count {
        let buffer = pg_sys::ReadBuffer(index_relation, state.current_block);
        pg_sys::LockBuffer(buffer, pg_sys::BUFFER_LOCK_SHARE as i32);

        let page = pg_sys::BufferGetPage(buffer);
        let max_offset = pg_sys::PageGetMaxOffsetNumber(page);

        while state.current_offset <= max_offset {
            let offset = state.current_offset;
            state.current_offset += 1;

            let item_id = pg_sys::PageGetItemId(page, offset);
            let itup = pg_sys::PageGetItem(page, item_id).cast::<pg_sys::IndexTupleData>();

            if ajtext_index_tuple_matches(index_relation, itup, state.query) {
                (*scan).xs_heaptid = (*itup).t_tid;
                pg_sys::UnlockReleaseBuffer(buffer);
                return true;
            }
        }

        pg_sys::UnlockReleaseBuffer(buffer);
        state.current_block += 1;
        state.current_offset = 1;
    }

    false
}

#[pg_guard]
unsafe extern "C-unwind" fn ajtext_end_scan(scan: pg_sys::IndexScanDesc) {
    if !(*scan).opaque.is_null() {
        pg_sys::pfree((*scan).opaque);
        (*scan).opaque = ptr::null_mut();
    }
}

unsafe fn ajtext_index_tuple_matches(
    index_relation: pg_sys::Relation,
    itup: pg_sys::IndexTuple,
    query: pg_sys::Datum,
) -> bool {
    let mut isnull = false;
    let value = pg_sys::index_getattr(itup, 1, (*index_relation).rd_att, &mut isnull);
    if isnull {
        return false;
    }

    let value_cstring = pg_sys::text_to_cstring(value.cast_mut_ptr::<pg_sys::text>());
    let query_cstring = pg_sys::text_to_cstring(query.cast_mut_ptr::<pg_sys::text>());

    let matches = CStr::from_ptr(value_cstring).to_bytes() == CStr::from_ptr(query_cstring).to_bytes();

    pg_sys::pfree(value_cstring.cast());
    pg_sys::pfree(query_cstring.cast());

    matches
}
