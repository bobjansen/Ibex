#define R_NO_REMAP

#include <R_ext/Rdynload.h>
#include <Rinternals.h>

void ibex_shutdown_runtime_for_unload(void);

SEXP ibex_c_eval_file(SEXP path_sexp, SEXP plugin_paths_sexp, SEXP tables_sexp, SEXP scalars_sexp);
SEXP ibex_c_eval_ibex(SEXP query_sexp, SEXP plugin_paths_sexp, SEXP tables_sexp, SEXP scalars_sexp);
SEXP ibex_c_arrow_buffer_addresses(SEXP array_sexp);
SEXP ibex_c_int64_precision_risk(SEXP column_sexp);
SEXP ibex_c_result_columns(SEXP array_sexp, SEXP schema_sexp);
SEXP ibex_c_create_session(SEXP plugin_paths_sexp);
SEXP ibex_c_reset_session(SEXP session_sexp);
SEXP ibex_c_session_eval_ibex(SEXP session_sexp, SEXP query_sexp, SEXP tables_sexp,
                              SEXP scalars_sexp);
SEXP ibex_c_session_eval_file(SEXP session_sexp, SEXP path_sexp, SEXP tables_sexp,
                              SEXP scalars_sexp);
SEXP ibex_c_session_table_info(SEXP session_sexp, SEXP name_sexp);
SEXP ibex_c_session_table_generation(SEXP session_sexp, SEXP name_sexp);
SEXP ibex_c_session_attach_columns(SEXP session_sexp, SEXP source_sexp, SEXP added_sexp,
                                   SEXP target_sexp);
SEXP ibex_c_session_erase(SEXP session_sexp, SEXP name_sexp);
SEXP ibex_c_session_join_repeats(SEXP session_sexp, SEXP name_sexp, SEXP left_sexp, SEXP right_sexp,
                                 SEXP both_sexp, SEXP rows_sexp);
SEXP ibex_c_session_join_broken_promise(SEXP session_sexp, SEXP name_sexp, SEXP left_sexp,
                                        SEXP right_sexp, SEXP promises_sexp);
SEXP ibex_c_session_infer_schema(SEXP session_sexp, SEXP query_sexp, SEXP scalars_sexp);
SEXP ibex_c_posixct_zone(SEXP value_sexp);
SEXP ibex_c_shutdown_runtime(void);

static const R_CallMethodDef call_methods[] = {
    {"ibex_c_arrow_buffer_addresses", (DL_FUNC)&ibex_c_arrow_buffer_addresses, 1},
    {"ibex_c_create_session", (DL_FUNC)&ibex_c_create_session, 1},
    {"ibex_c_eval_file", (DL_FUNC)&ibex_c_eval_file, 4},
    {"ibex_c_eval_ibex", (DL_FUNC)&ibex_c_eval_ibex, 4},
    {"ibex_c_int64_precision_risk", (DL_FUNC)&ibex_c_int64_precision_risk, 1},
    {"ibex_c_result_columns", (DL_FUNC)&ibex_c_result_columns, 2},
    {"ibex_c_reset_session", (DL_FUNC)&ibex_c_reset_session, 1},
    {"ibex_c_session_eval_file", (DL_FUNC)&ibex_c_session_eval_file, 4},
    {"ibex_c_session_eval_ibex", (DL_FUNC)&ibex_c_session_eval_ibex, 4},
    {"ibex_c_session_attach_columns", (DL_FUNC)&ibex_c_session_attach_columns, 4},
    {"ibex_c_session_erase", (DL_FUNC)&ibex_c_session_erase, 2},
    {"ibex_c_session_join_repeats", (DL_FUNC)&ibex_c_session_join_repeats, 6},
    {"ibex_c_session_join_broken_promise", (DL_FUNC)&ibex_c_session_join_broken_promise, 5},
    {"ibex_c_session_infer_schema", (DL_FUNC)&ibex_c_session_infer_schema, 3},
    {"ibex_c_posixct_zone", (DL_FUNC)&ibex_c_posixct_zone, 1},
    {"ibex_c_session_table_generation", (DL_FUNC)&ibex_c_session_table_generation, 2},
    {"ibex_c_session_table_info", (DL_FUNC)&ibex_c_session_table_info, 2},
    {"ibex_c_shutdown_runtime", (DL_FUNC)&ibex_c_shutdown_runtime, 0},
    {NULL, NULL, 0},
};

void R_init_ibex(DllInfo* dll) {
    R_registerRoutines(dll, NULL, call_methods, NULL, NULL);
    R_useDynamicSymbols(dll, FALSE);
}

// R invokes this hook immediately before unloading ibex.so.  Keep it native:
// at this point R's namespace bookkeeping may already be part-way through its
// own teardown, but joining C++ workers does not require the R API.
void R_unload_ibex(DllInfo* dll) {
    (void)dll;
    ibex_shutdown_runtime_for_unload();
}
