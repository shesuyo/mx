package mx

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"log"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestSQLPreviewPlaceholders(t *testing.T) {
	for _, tt := range []struct {
		name  string
		query string
		args  []any
		want  string
	}{
		{"参数含问号", "SELECT ?, ?", []any{"a?b", 7}, "SELECT 'a?b', 7"},
		{"引号和标识符", "SELECT '?', \"?\", `a``?`, ?", []any{7}, "SELECT '?', \"?\", `a``?`, 7"},
		{"成对引号", "SELECT 'it''s ?', \"a\"\"?b\", ?", []any{7}, "SELECT 'it''s ?', \"a\"\"?b\", 7"},
		{"反斜杠引号", "SELECT 'it\\'s ?', ?, 'a\\\\', ?", []any{1, 2}, "SELECT 'it\\'s ?', 1, 'a\\\\', 2"},
		{"注释", "SELECT ? -- ?\r\n, /* ? */ ? # ?\n, ? -- ?", []any{1, 2, 3, 4}, "SELECT 1 -- ?\r\n, /* ? */ 2 # ?\n, 3 -- ?"},
		{"双减号表达式", "SELECT 1--?, ?", []any{2, 3}, "SELECT 1--2, 3"},
		{"未闭合", "SELECT ?, /* ?", []any{1, 2}, "SELECT 1, /* ?"},
		{"参数不足", "SELECT ?, ?", []any{7}, "SELECT 7, ?"},
		{"多余参数", "SELECT '?', ?", []any{7, 8}, "SELECT '?', 7"},
		{"没有可替换的问号", "SELECT '?', $1, @name", []any{7}, "SELECT '?', $1, @name"},
		{"没有参数", "SELECT ?", nil, "SELECT ?"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := GetFullSQL(tt.query, tt.args...); got != tt.want {
				t.Fatalf("GetFullSQL() = %q，期望 %q", got, tt.want)
			}
		})
	}
}

type previewValuer struct{ calls int }

func (v *previewValuer) Value() (driver.Value, error) {
	v.calls++
	return int64(42), nil
}

func TestSQLPreviewValues(t *testing.T) {
	type orderID uint64
	valuer := &previewValuer{}
	id := orderID(math.MaxUint64)
	tm := time.Date(2025, 1, 2, 3, 4, 5, 678000000, time.UTC)
	for _, tt := range []struct {
		value any
		want  string
	}{
		{nil, "NULL"}, {(*int)(nil), "NULL"}, {[]byte(nil), "NULL"},
		{true, "1"}, {false, "0"}, {int8(-4), "-4"}, {uint(3), "3"}, {&id, "18446744073709551615"},
		{float32(1.25), "1.25"}, {float64(-2.75), "-2.75"}, {math.NaN(), "?"},
		{"O'Reilly\\path?\n\r\x00", "'O''Reilly\\\\path?\\n\\r\\0'"},
		{[]byte{}, "X''"}, {[]byte{0x00, 0x3f, 0xff}, "X'003fff'"},
		{tm, "'2025-01-02 03:04:05.678'"}, {time.Time{}, "'0000-00-00'"},
		{json.RawMessage(`{"name":"?"}`), `'{"name":"?"}'`}, {json.RawMessage(nil), "NULL"},
		{sql.Named("id", 7), "7"}, {valuer, "?"}, {struct{}{}, "?"},
	} {
		if got := GetFullSQL("?", tt.value); got != tt.want {
			t.Errorf("%T 预览 %q，期望 %q", tt.value, got, tt.want)
		}
	}
	if valuer.calls != 0 {
		t.Fatalf("生成日志时调用了 Value %d 次", valuer.calls)
	}
}

func TestSQLPreviewReuseAcrossOutputs(t *testing.T) {
	for _, name := range []string{"Query", "Exec"} {
		t.Run(name, func(t *testing.T) {
			value := 7
			valuer := &previewValuer{}
			args := []any{&value, valuer}
			query := "SELECT ?, ?"
			way := QueryWay
			if name == "Exec" {
				query = "UPDATE t SET n=? WHERE id=?"
				way = ExecWay
			}
			wantPreview := GetFullSQL(query, args...)
			wantErr := errors.New("驱动错误")
			checkDriver := func(q string, got []driver.NamedValue) {
				if q != query || len(got) != 2 || got[0].Value != int64(7) || got[1].Value != int64(42) {
					t.Errorf("驱动收到 %q, %v", q, got)
				}
				value = 99 // 再次展开会得到不同的预览
			}
			var db *DataBase
			if way == QueryWay {
				db = newTestDBV2(t, func(_ context.Context, q string, got []driver.NamedValue) (driver.Rows, error) {
					checkDriver(q, got)
					return nil, wantErr
				})
			} else {
				db = resetCRUDStubDB(t)
				crudMu.Lock()
				crudExecFunc = func(_ context.Context, q string, got []driver.NamedValue) (driver.Result, error) {
					checkDriver(q, got)
					return nil, wantErr
				}
				crudMu.Unlock()
			}
			logger := &extraLogger{}
			db.log = logger
			var errorLog bytes.Buffer
			previous := log.Writer()
			log.SetOutput(&errorLog)
			t.Cleanup(func() { log.SetOutput(previous) })
			ctx := WithDebug(t.Context())
			stdout := captureStdout(t, func() {
				var err error
				if way == QueryWay {
					err = db.QueryContext(ctx, query, args...).Err()
				} else {
					err = db.ExecContext(ctx, query, args...).Err()
				}
				if !errors.Is(err, wantErr) {
					t.Errorf("执行错误 %v", err)
				}
			})
			checkDebugSQL(t, stdout, wantPreview)
			if valuer.calls != 1 || !strings.Contains(stdout, "[ERROR] "+wantErr.Error()+"\n") || !strings.Contains(errorLog.String(), "\n"+wantPreview+"\n") {
				t.Fatalf("Value 调用 %d 次，标准输出 %q，错误日志 %q", valuer.calls, stdout, errorLog.String())
			}
			if len(logger.errs) != 1 || len(logger.logs) != 1 {
				t.Fatalf("ErrSql 调用 %d 次，LogSql 调用 %d 次", len(logger.errs), len(logger.logs))
			}
			for _, event := range []LogSqlData{logger.errs[0], logger.logs[0]} {
				if event.Sql != wantPreview || event.Query != query || !reflect.DeepEqual(event.Args, args) || event.Way != way || !errors.Is(event.Err, wantErr) {
					t.Fatalf("日志回调 %#v", event)
				}
			}
			args[0] = nil
			if logger.logs[0].Args[0] != &value {
				t.Fatal("Logger 参数切片仍指向调用方的切片")
			}
		})
	}
}

func TestSQLPreviewLazyAndExplain(t *testing.T) {
	value := 7
	p := sqlPreview{query: "SELECT ?", args: []any{&value}}
	db := newTestDBV2(t, func(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
		value = 99
		return sampleTestRowsV2(), nil
	})
	rows := db.query(&p)
	if rows.err != nil {
		t.Fatal(rows.err)
	}
	if err := rows.rows.Close(); err != nil || p.ready {
		t.Fatalf("普通成功查询不应展开预览，错误 %v", err)
	}
	value = 7
	stdout := captureStdout(t, func() {
		db.WithContext(WithDebug(t.Context())).Table("user").Where("id = ?", &value).Explain(true)
	})
	want := "SELECT * FROM `user` WHERE id = 7\n"
	if !strings.HasPrefix(stdout, "[MX][QUERY][") || !strings.Contains(stdout, "\nEXPLAIN "+want) || !strings.HasSuffix(stdout, want) {
		t.Fatalf("EXPLAIN 的预览未复用，输出 %q", stdout)
	}
}

func TestSQLPreviewNativePlaceholders(t *testing.T) {
	for _, tt := range []struct{ driver, query string }{
		{"postgres", "SELECT payload ? $1 FROM records"},
		{"sqlserver", "SELECT [?], @p1 FROM records"},
	} {
		db := newTestDBV2(t, func(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
			return sampleTestRowsV2(), nil
		})
		db.Driver = tt.driver
		logger := &extraLogger{}
		db.log = logger
		output := captureStdout(t, func() {
			_, err := db.QueryContext(WithDebug(t.Context()), tt.query, "key").RowMap()
			if err != nil {
				t.Error(err)
			}
		})
		checkDebugSQL(t, output, tt.query)
		if len(logger.logs) != 1 || logger.logs[0].Sql != tt.query || !reflect.DeepEqual(logger.logs[0].Args, []any{"key"}) {
			t.Errorf("%s 原生 SQL 预览 %q，日志 %v", tt.driver, output, logger.logs)
		}
	}
}
