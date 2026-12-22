#include <assert.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "libtreedb.h"

int main(int argc, char** argv) {
    assert(argc == 2);
    assert(treedb_abi_version() == 1);
    const char* ver = treedb_engine_version();
    assert(ver != NULL && strlen(ver) > 0);

    char opts[1024];
    snprintf(opts, sizeof(opts),
             "{\"dir\":\"%s\",\"profile\":\"command_wal_durable\",\"sizing\":\"embedded\"}",
             argv[1]);

    uint64_t db = 0;
    char* err = NULL;
    assert(treedb_db_open(opts, &db, &err) == 0);
    assert(db != 0 && err == NULL);

    // Missing key returns ERR_NOT_FOUND (2)
    uint8_t* val = NULL;
    size_t val_len = 0;
    int32_t rc = treedb_kv_get(db, (uint8_t*)"missing", 7, &val, &val_len, &err);
    assert(rc == 2 && val == NULL && val_len == 0);
    treedb_free_string(err);
    err = NULL;

    // Empty value returns OK (0) with val=NULL, val_len=0
    assert(treedb_kv_set(db, (uint8_t*)"empty", 5, NULL, 0, &err) == 0);
    assert(treedb_kv_get(db, (uint8_t*)"empty", 5, &val, &val_len, &err) == 0);
    assert(val_len == 0);
    treedb_free_bytes(val, val_len);

    // Round-trip key/value + close + reopen
    assert(treedb_kv_set(db, (uint8_t*)"hello", 5, (uint8_t*)"treedb", 6, &err) == 0);
    assert(treedb_kv_get(db, (uint8_t*)"hello", 5, &val, &val_len, &err) == 0);
    assert(val_len == 6 && memcmp(val, "treedb", 6) == 0);
    treedb_free_bytes(val, val_len);

    assert(treedb_db_checkpoint(db, &err) == 0);
    assert(treedb_db_close(db, &err) == 0);

    // Reopen
    db = 0;
    assert(treedb_db_open(opts, &db, &err) == 0);
    assert(treedb_kv_get(db, (uint8_t*)"hello", 5, &val, &val_len, &err) == 0);
    assert(val_len == 6 && memcmp(val, "treedb", 6) == 0);
    treedb_free_bytes(val, val_len);

    // SQL C ABI round-trip + error statuses
    char* json = NULL;
    rc = treedb_sql_exec_json(
        db,
        (char*)"CREATE TABLE smoke_events (_id TEXT PRIMARY KEY, n BIGINT NOT NULL) ENGINE = row;",
        (char*)"[]",
        &json,
        &err);
    assert(rc == 0 && json != NULL && err == NULL);
    treedb_free_string(json);
    json = NULL;

    rc = treedb_sql_exec_json(
        db,
        (char*)"INSERT INTO smoke_events (_id, n) VALUES ($1, $2)",
        (char*)"[{\"t\":\"string\",\"v\":\"e1\"},{\"t\":\"int64\",\"v\":42}]",
        &json,
        &err);
    assert(rc == 0 && json != NULL && err == NULL);
    treedb_free_string(json);
    json = NULL;

    rc = treedb_sql_query_json(
        db,
        (char*)"SELECT _id, n FROM smoke_events WHERE n = $1",
        (char*)"[{\"t\":\"int64\",\"v\":42}]",
        &json,
        &err);
    assert(rc == 0 && json != NULL && err == NULL);
    assert(strstr(json, "\"e1\"") != NULL && strstr(json, "42") != NULL);
    treedb_free_string(json);
    json = NULL;

    // Malformed parameter returns ERR_INVALID_ARG (1)
    rc = treedb_sql_query_json(
        db,
        (char*)"SELECT 1",
        (char*)"[{\"t\":\"int64\",\"v\":null}]",
        &json,
        &err);
    assert(rc == 1 && json == NULL && err != NULL);
    treedb_free_string(err);
    err = NULL;

    // Top-level JSON null params returns ERR_INVALID_ARG (1)
    rc = treedb_sql_query_json(
        db,
        (char*)"SELECT 1",
        (char*)"null",
        &json,
        &err);
    assert(rc == 1 && json == NULL && err != NULL);
    treedb_free_string(err);
    err = NULL;

    // Invalid SQL returns ERR_SQL (8)
    rc = treedb_sql_exec_json(
        db,
        (char*)"NOT VALID SQL",
        (char*)"[]",
        &json,
        &err);
    assert(rc == 8 && json == NULL && err != NULL);
    treedb_free_string(err);
    err = NULL;

    // Standalone transaction control returns ERR_UNSUPPORTED (5)
    rc = treedb_sql_exec_json(
        db,
        (char*)"BEGIN",
        (char*)"[]",
        &json,
        &err);
    assert(rc == 5 && json == NULL && err != NULL);
    treedb_free_string(err);
    err = NULL;

    assert(treedb_db_close(db, &err) == 0);

    printf("C smoke test PASSED (abi=%u, engine=%s)\n", treedb_abi_version(), ver);
    return 0;
}
