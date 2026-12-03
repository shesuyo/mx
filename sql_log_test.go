package mx

import (
	"bytes"
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// checkDebugSQL 核对单行 SQL 的输出顺序，忽略每次执行不同的耗时和调用位置。
func checkDebugSQL(t *testing.T, output string, want ...string) {
	t.Helper()
	rest := output
	for _, query := range want {
		header, tail, ok := strings.Cut(rest, "\n")
		if !ok || (!strings.HasPrefix(header, "[MX][QUERY][") && !strings.HasPrefix(header, "[MX][EXEC][")) {
			t.Fatalf("缺少调试信息，输出 %q", output)
		}
		rest, ok = strings.CutPrefix(tail, query+"\n")
		if !ok {
			t.Fatalf("应输出 %q，实际输出 %q", query, output)
		}
	}
	if rest != "" {
		t.Fatalf("多余的调试输出 %q", rest)
	}
}

func TestDebugDuration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		value := 7
		var out bytes.Buffer
		db := newTestDBV2(t, func(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
			if out.Len() != 0 {
				t.Errorf("执行返回前不应输出调试记录，得到 %q", out.String())
			}
			time.Sleep(3 * time.Millisecond)
			value = 99
			rows := sampleTestRowsV2()
			rows.wait = func() { time.Sleep(2 * time.Millisecond) }
			return rows, nil
		})
		ctx := WithDebugWriter(t.Context(), &out)
		rows := db.QueryContext(ctx, "SELECT ?", &value)
		if out.Len() != 0 {
			t.Fatalf("读取前已输出 %q", out.String())
		}
		time.Sleep(time.Second)
		if _, err := rows.RowMap(); err != nil {
			t.Fatal(err)
		}
		got := out.String()
		if !strings.HasPrefix(got, "[MX][QUERY][3ms][read 2ms][1 row][") || !strings.HasSuffix(got, "]\nSELECT 7\n") {
			t.Fatalf("执行与读取应分别计时，保留执行前的参数并排除等待消费的时间，得到 %q", got)
		}
	})
}

func TestDebugReadResults(t *testing.T) {
	db := newTestDBV2(t, func(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
		rows := sampleTestRowsV2()
		switch query {
		case "empty":
			rows.values = nil
		case "partial":
			rows.failAt, rows.nextErr = 1, errors.New("读取中断")
		case "close":
			rows.closeErr = errors.New("关闭失败")
		}
		return rows, nil
	})
	var out bytes.Buffer
	db = db.WithContext(WithDebugWriter(t.Context(), &out))
	logger := &extraLogger{}
	db.log = logger
	for _, v2 := range []bool{false, true} {
		for _, tt := range []struct{ query, count, failure string }{
			{"empty", "0 rows", ""},
			{"list", "2 rows", ""},
			{"partial", "1 row", "读取中断"},
			{"close", "2 rows", "关闭失败"},
		} {
			out.Reset()
			n := len(logger.logs)
			var read func()
			if v2 {
				rows := db.QueryV2(tt.query)
				read = func() {
					_, err := rows.RowsMap()
					if (err != nil) != (tt.failure != "") {
						t.Fatalf("%s 读取错误 %v", tt.query, err)
					}
					_ = rows.Close()
				}
			} else {
				rows := db.Query(tt.query)
				read = func() {
					rows.RowsMap()
					_ = rows.Close()
				}
			}
			if out.Len() != 0 || len(logger.logs) != n+1 {
				t.Fatal("查询返回时应已调用 Logger，调试输出应等待读取结束")
			}
			read()
			got := out.String()
			checkDebugSQL(t, got, tt.query)
			if !strings.Contains(got, "[read ") || !strings.Contains(got, "]["+tt.count+"]") ||
				strings.Contains(got, "alice") || strings.Contains(got, "bobby") ||
				strings.Contains(got, "[ERROR]") != (tt.failure != "") || !strings.Contains(got, tt.failure) {
				t.Fatalf("v2=%v 查询 %s 的调试输出 %q", v2, tt.query, got)
			}
			if len(logger.logs) != n+1 || len(logger.errs) != 0 {
				t.Fatal("读取结果不应重复触发执行日志")
			}
		}
	}
}

func TestDebugUnreadClose(t *testing.T) {
	var source *testRowsV2
	db := newTestDBV2(t, func(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
		source = sampleTestRowsV2()
		return source, nil
	})
	var out bytes.Buffer
	db = db.WithContext(WithDebugWriter(t.Context(), &out))
	for _, v2 := range []bool{false, true} {
		out.Reset()
		var closeRows func() error
		if v2 {
			closeRows = db.QueryV2("SELECT 1").Close
		} else {
			closeRows = db.Query("SELECT 1").Close
		}
		for range 2 {
			if err := closeRows(); err != nil {
				t.Fatal(err)
			}
		}
		checkDebugSQL(t, out.String(), "SELECT 1")
		if !strings.Contains(out.String(), "[unread]") || source.idx != 0 || source.closed.Load() != 1 {
			t.Fatalf("未读取的结果应只关闭并输出一次，得到 %q", out.String())
		}
	}
}

func TestDebugReadConversions(t *testing.T) {
	db := newTestDBV2(t, func(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
		return sampleTestRowsV2(), nil
	})
	var out bytes.Buffer
	db = db.WithContext(WithDebugWriter(t.Context(), &out))
	type invalid struct{ Name int }
	if err := db.QueryV2("v2").Struct(&invalid{}); err == nil {
		t.Fatal("字段转换应失败")
	}
	if err := db.Query("legacy").ToStruct(&invalid{}); err == nil {
		t.Fatal("旧版转换应失败")
	}
	var value int
	if err := db.Query("scan").Scan(&value); err == nil {
		t.Fatal("两列扫描到一个变量应失败")
	}
	if err := db.Table("user").Struct(&invalid{}); err != nil {
		t.Fatalf("旧版 Struct 应保留字段转换失败时的返回行为，得到 %v", err)
	}
	checkDebugSQL(t, out.String(), "v2", "legacy", "scan", "SELECT * FROM `user`")
	if strings.Contains(out.String(), "alice") {
		t.Fatalf("数值转换错误不应输出原始字段值，得到 %q", out.String())
	}
	lines := strings.Split(out.String(), "\n")
	for i, count := range []string{"[1 row]", "[2 rows]", "[0 rows]", "[1 row]"} {
		if !strings.Contains(lines[2*i], count) || !strings.Contains(lines[2*i], "[ERROR]") {
			t.Fatalf("转换失败时应保留已扫描行数，得到 %q", lines[2*i])
		}
	}
}

type debugAffectedResult struct {
	sqlResultStub
	calls int
	err   error
}

func (r *debugAffectedResult) RowsAffected() (int64, error) {
	r.calls++
	return r.rows, r.err
}

func TestDebugRowsAffected(t *testing.T) {
	db := resetCRUDStubDB(t)
	for _, countErr := range []error{nil, errors.New("不支持影响行数")} {
		source := &debugAffectedResult{sqlResultStub: sqlResultStub{id: 17}, err: countErr}
		crudMu.Lock()
		crudExecFunc = func(context.Context, string, []driver.NamedValue) (driver.Result, error) {
			return source, nil
		}
		crudMu.Unlock()
		var out bytes.Buffer
		result := db.ExecContext(WithDebugWriter(t.Context(), &out), "UPDATE user SET id=1")
		checkDebugSQL(t, out.String(), "UPDATE user SET id=1")
		if result.Err() != nil || strings.Contains(out.String(), "affected") != (countErr == nil) ||
			(countErr == nil && !strings.Contains(out.String(), "[0 affected]")) || strings.Contains(out.String(), "[ERROR]") {
			t.Fatalf("影响行数输出 %q，执行错误 %v", out.String(), result.Err())
		}
		if id, err := result.LastInsertId(); id != 17 || err != nil {
			t.Fatalf("新增 ID 为 %d，错误 %v", id, err)
		}
		if n, err := result.RowsAffected(); n != 0 || err != countErr || source.calls != 1 {
			t.Fatalf("影响行数 %d，错误 %v，驱动调用 %d 次", n, err, source.calls)
		}
	}
}

func TestDebugCopies(t *testing.T) {
	db, _ := txTestDatabase(t)
	base := db.Table("user").WhereID(7)
	output := captureStdout(t, func() {
		if _, err := db.Debug().QueryV2("SELECT ?", 1).RowMap(); err != nil {
			t.Error(err)
		}
		if _, err := base.Debug().RowMapE(); err != nil {
			t.Error(err)
		}
		db.Log("原数据库不应开启调试")
		if _, err := base.RowMapE(); err != nil {
			t.Error(err)
		}
	})
	checkDebugSQL(t, output, "SELECT 1", "SELECT * FROM `user` WHERE user.id = 7")

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var out bytes.Buffer
	bound := db.WithContext(WithDebugWriter(ctx, &out)).Debug()
	table := bound.Table("user").Debug().WhereID(8)
	if _, err := table.RowMapE(); err != nil {
		t.Fatal(err)
	}
	checkDebugSQL(t, out.String(), "SELECT * FROM `user` WHERE user.id = 8")
	cancel()
	if _, err := table.RowMapE(); !errors.Is(err, context.Canceled) {
		t.Fatalf("调试副本应继承请求取消，得到 %v", err)
	}
}

func TestDebugWriter(t *testing.T) {
	db, _ := txTestDatabase(t)
	var parentOut, childOut bytes.Buffer
	ctx := WithDebugWriter(t.Context(), &parentOut)
	child := WithDebugWriter(ctx, &childOut)
	stdout := captureStdout(t, func() {
		bound := db.WithContext(WithDebug(ctx))
		bound.Log("用户", 7)
		bound.LogSQL("SELECT ?", 7)
		bound.Table("user").WhereID(7).Explain(true)
		if err := db.TransactionContext(child, func(tx *Tx) error {
			if err := tx.Exec("UPDATE user SET name=?", "alice").Err(); err != nil {
				return err
			}
			_, err := db.Table("user").WithTx(tx).WhereID(7).RowMap()
			return err
		}); err != nil {
			t.Error(err)
		}
		bound.Log("结束")
		db.WithContext(WithDebugWriter(ctx, nil)).Log("标准输出")
	})
	if stdout != "标准输出\n" {
		t.Fatalf("请求输出混入标准输出 %q", stdout)
	}
	if got := parentOut.String(); !strings.HasPrefix(got, "用户 7\nSELECT 7\n[MX][QUERY][") ||
		!strings.Contains(got, "\nEXPLAIN ") || !strings.Contains(got, "\n[7]\n") ||
		!strings.HasSuffix(got, "\n结束\n") || strings.Count(got, "[MX]") != 1 {
		t.Fatalf("父上下文调试输出 %q", got)
	}
	if got := childOut.String(); strings.Count(got, "[MX]") != 2 || !strings.HasPrefix(got, "[MX][EXEC][") ||
		!strings.Contains(got, "[2 affected]") || !strings.Contains(got, "[1 row]") ||
		!strings.Contains(got, "\nUPDATE user SET name='alice'\n[MX][QUERY][") {
		t.Fatalf("事务调试输出 %q", got)
	}
}

func TestDebugWriterConcurrentRequests(t *testing.T) {
	db, _ := txTestDatabase(t)
	var outputs [2]bytes.Buffer
	var wg sync.WaitGroup
	for i := range outputs {
		ctx := WithDebugWriter(t.Context(), &outputs[i])
		for j := range 32 {
			wg.Go(func() {
				child, cancel := context.WithCancel(ctx)
				defer cancel()
				if _, err := db.QueryContext(child, "SELECT ?, ?", i, j).RowMap(); err != nil {
					t.Error(err)
				}
			})
		}
	}
	wg.Wait()
	for i := range outputs {
		got := outputs[i].String()
		if strings.Count(got, "[MX][QUERY][") != 32 || strings.Count(got, "\n") != 64 {
			t.Fatalf("请求 %d 的调试记录不符 %q", i, got)
		}
		for j := range 32 {
			if strings.Count(got, fmt.Sprintf("SELECT %d, %d\n", i, j)) != 1 {
				t.Fatalf("请求 %d 调试输出缺失或混入其他请求 %q", i, got)
			}
		}
	}
}

func TestLogOptions(t *testing.T) {
	const threshold = 10 * time.Millisecond
	lean := LogOptions{SkipPreview: true, SkipArgs: true, SkipCallers: true}
	for _, tt := range []struct {
		name     string
		opts     LogOptions
		duration time.Duration
		record   bool
	}{
		{"默认", LogOptions{}, 0, true},
		{"只保留模板", lean, 0, true},
		{"跳过参数", LogOptions{SkipArgs: true}, 0, true},
		{"跳过预览", LogOptions{SkipPreview: true}, 0, true},
		{"跳过调用链", LogOptions{SkipCallers: true}, 0, true},
		{"低于阈值", LogOptions{SlowThreshold: threshold}, threshold - 1, false},
		{"达到阈值", LogOptions{SlowThreshold: threshold}, threshold, true},
		{"仅错误优先", LogOptions{ErrorsOnly: true, SlowThreshold: threshold}, threshold * 2, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			logger := &extraLogger{}
			db := &DataBase{log: logger, logOptions: tt.opts}
			p := db.newSQLPreview("SELECT ?", []any{7})
			db.logSQLResult(sqlDebug{}, tt.duration, p, QueryWay, nil, nil)
			if p.ready != (tt.record && !tt.opts.SkipPreview) {
				t.Fatalf("预览展开状态 %v", p.ready)
			}
			if !tt.record {
				if len(logger.logs)+len(logger.errs) != 0 {
					t.Fatalf("被过滤的 SQL 触发了回调 %#v", logger)
				}
				return
			}
			if len(logger.logs) != 1 || len(logger.errs) != 0 {
				t.Fatalf("日志回调次数不符 %#v", logger)
			}
			got := logger.logs[0]
			if got.Query != p.query || got.Duration != tt.duration || got.Way != QueryWay ||
				(got.Sql == "") != tt.opts.SkipPreview || (got.Args == nil) != tt.opts.SkipArgs || (got.Callers == nil) != tt.opts.SkipCallers {
				t.Fatalf("日志字段不符 %#v", got)
			}
		})
	}
}

func TestLogOptionsIndependentOfDebugAndErrors(t *testing.T) {
	db, stub := txTestDatabase(t)
	logger := &extraLogger{}
	db.log = logger
	db.logOptions = LogOptions{SlowThreshold: time.Hour, ErrorsOnly: true, SkipPreview: true, SkipArgs: true, SkipCallers: true}
	var out bytes.Buffer
	ctx := WithDebugWriter(t.Context(), &out)
	if _, err := db.QueryContext(ctx, "SELECT ?", 1).RowMap(); err != nil {
		t.Fatal(err)
	}
	stub.execErr = errors.New("写入失败")
	if err := db.ExecContext(ctx, "UPDATE user SET id=?", 2).Err(); !errors.Is(err, stub.execErr) {
		t.Fatalf("写入错误 %v", err)
	}
	if got := out.String(); !strings.Contains(got, "\nSELECT 1\n") || !strings.Contains(got, "[ERROR] 写入失败\nUPDATE user SET id=2\n") {
		t.Fatalf("Logger 配置影响了调试输出 %q", got)
	}
	if len(logger.logs) != 1 || len(logger.errs) != 1 {
		t.Fatalf("错误回调不符 %#v", logger)
	}
	if logger.logs[0].Duration != logger.errs[0].Duration {
		t.Fatalf("两次回调的耗时不一致 %v 和 %v", logger.logs[0].Duration, logger.errs[0].Duration)
	}
	for _, got := range []LogSqlData{logger.logs[0], logger.errs[0]} {
		if got.Way != ExecWay || got.Query != "UPDATE user SET id=?" || got.Sql != "" ||
			got.Args != nil || got.Callers != nil || !errors.Is(got.Err, stub.execErr) {
			t.Fatalf("错误日志字段不符 %#v", got)
		}
	}
}
