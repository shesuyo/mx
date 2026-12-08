package mx

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

const crudDBDriverName = "mx_crud_stub_test"

var (
	crudMu         sync.Mutex
	crudQueries    []string
	crudExecs      []string
	crudCountValue = "0"
	crudQueryErr   error
	crudExecErr    error
	crudExecFunc   func(context.Context, string, []driver.NamedValue) (driver.Result, error)
)

func init() {
	sql.Register(crudDBDriverName, crudDriver{})
}

type crudDriver struct{}

func (crudDriver) Open(name string) (driver.Conn, error) {
	return crudConn{}, nil
}

type crudConn struct{}

func (crudConn) Prepare(query string) (driver.Stmt, error) {
	return nil, errors.New("not supported")
}

func (crudConn) Close() error { return nil }

func (crudConn) Begin() (driver.Tx, error) {
	return nil, errors.New("not supported")
}

func (crudConn) Ping(ctx context.Context) error { return nil }

func (crudConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	crudMu.Lock()
	crudQueries = append(crudQueries, query)
	count := crudCountValue
	queryErr := crudQueryErr
	crudMu.Unlock()

	if queryErr != nil {
		return nil, queryErr
	}

	lower := strings.ToLower(query)
	switch {
	case strings.HasPrefix(lower, "explain "):
		return crudRowsFor(
			[]string{"id", "select_type", "table", "partitions", "type", "possible_keys", "key", "key_len", "ref", "rows", "filtered", "extra"},
			[]driver.Value{[]byte("1"), []byte("SIMPLE"), []byte("user"), nil, []byte("const"), []byte("PRIMARY"), []byte("PRIMARY"), []byte("4"), []byte("const"), []byte("1"), []byte("100"), []byte("Using index")},
		), nil
	case strings.HasPrefix(lower, "show index"):
		return crudRowsFromValues(
			[]string{"table", "Non_unique", "Key_name", "Seq_in_index", "Column_name", "Collation", "Cardinality", "Sub_part", "Packed", "Null", "Index_type", "Comment", "Index_comment", "Visible", "Expression"},
			[][]driver.Value{
				{[]byte("user"), []byte("0"), []byte("PRIMARY"), []byte("1"), []byte("id"), []byte("A"), []byte("2"), nil, nil, []byte(""), []byte("BTREE"), []byte(""), []byte(""), []byte("YES"), nil},
				{[]byte("user"), []byte("1"), []byte("idx_name"), []byte("2"), []byte("age"), []byte("A"), []byte("2"), nil, nil, []byte("YES"), []byte("BTREE"), []byte(""), []byte(""), []byte("YES"), nil},
				{[]byte("user"), []byte("1"), []byte("idx_name"), []byte("1"), []byte("name"), []byte("A"), []byte("2"), nil, nil, []byte("YES"), []byte("BTREE"), []byte(""), []byte(""), []byte("YES"), nil},
			},
		), nil
	case strings.Contains(lower, "update_time"):
		return crudRowsFor([]string{"UPDATE_TIME"}, []driver.Value{[]byte("2026-05-13 12:00:00")}), nil
	case strings.Contains(lower, "auto_increment"):
		return crudRowsFor([]string{"AUTO_INCREMENT"}, []driver.Value{[]byte("12")}), nil
	case strings.Contains(lower, "ifnull(max(id)"):
		return crudRowsFor([]string{"id"}, []driver.Value{[]byte("99")}), nil
	case strings.Contains(lower, "select `user`.`age`"):
		return crudRowsFromValues(
			[]string{"age"},
			[][]driver.Value{{[]byte("30")}, {[]byte("40")}},
		), nil
	case strings.Contains(lower, "select `user`.`amount`"):
		return crudRowsFromValues(
			[]string{"amount"},
			[][]driver.Value{{[]byte("2.5")}, {[]byte("3.5")}},
		), nil
	case strings.Contains(lower, "count(*)"):
		return crudRowsFor([]string{"total"}, []driver.Value{[]byte(count)}), nil
	case strings.Contains(lower, "from empty"), strings.Contains(lower, "from `empty`"):
		return crudRowsFromValues([]string{"id", "name"}, nil), nil
	case strings.Contains(lower, "from `bad_user`"):
		if strings.Contains(lower, "id = ?") {
			return crudRowsFromValues(
				[]string{"id", "name", "age", "status"},
				[][]driver.Value{{[]byte("2"), []byte("bad"), []byte("not-int"), []byte("enabled")}},
			), nil
		}
		return crudRowsFromValues(
			[]string{"id", "name", "age", "status"},
			[][]driver.Value{
				{[]byte("1"), []byte("alice"), []byte("30"), []byte("ok")},
				{[]byte("2"), []byte("bad"), []byte("not-int"), []byte("enabled")},
				{[]byte("3"), []byte("carol"), []byte("40"), []byte("ok")},
			},
		), nil
	default:
		return crudUserRows(), nil
	}
}

func (crudConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	crudMu.Lock()
	crudExecs = append(crudExecs, query)
	exec, err := crudExecFunc, crudExecErr
	crudMu.Unlock()
	if exec != nil {
		return exec(ctx, query, args)
	}
	if err != nil {
		return nil, err
	}
	return sqlResultStub{id: 17, rows: 2}, nil
}

type crudRows struct {
	cols []string
	rows [][]driver.Value
	idx  int
}

func crudRowsFor(cols []string, row []driver.Value) *crudRows {
	return crudRowsFromValues(cols, [][]driver.Value{row})
}

func crudRowsFromValues(cols []string, rows [][]driver.Value) *crudRows {
	return &crudRows{cols: cols, rows: rows}
}

func crudUserRows() *crudRows {
	return crudRowsFromValues(
		[]string{"id", "name", "age", "active", "amount"},
		[][]driver.Value{
			{[]byte("1"), []byte("alice"), []byte("30"), []byte("1"), []byte("2.5")},
			{[]byte("2"), []byte("bob"), []byte("40"), []byte("0"), []byte("3.5")},
		},
	)
}

func (r *crudRows) Columns() []string { return r.cols }
func (r *crudRows) Close() error      { return nil }
func (r *crudRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.idx])
	r.idx++
	return nil
}

func resetCRUDStubDB(t *testing.T) *DataBase {
	t.Helper()
	crudMu.Lock()
	crudQueries = nil
	crudExecs = nil
	crudCountValue = "0"
	crudQueryErr = nil
	crudExecErr = nil
	crudExecFunc = nil
	crudMu.Unlock()

	raw, err := sql.Open(crudDBDriverName, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		raw.Close()
		crudMu.Lock()
		crudQueryErr = nil
		crudExecErr = nil
		crudExecFunc = nil
		crudCountValue = "0"
		crudMu.Unlock()
	})

	userCols := Columns{
		"id":         {Name: "id"},
		"name":       {Name: "name"},
		"age":        {Name: "age"},
		"status":     {Name: "status"},
		"active":     {Name: "active"},
		"amount":     {Name: "amount"},
		"created_at": {Name: "created_at", DataType: "datetime"},
		"is_deleted": {Name: "is_deleted"},
		"deleted_at": {Name: "deleted_at", DataType: "datetime"},
	}
	return &DataBase{
		Schema: "unit_schema",
		db:     raw,
		tableColumns: map[string]Columns{
			"user":     userCols,
			"bad_user": userCols,
		},
		mm: new(sync.RWMutex),
	}
}

func captureStdout(t *testing.T, f func()) string {
	t.Helper()
	old := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = w
	defer func() {
		os.Stdout = old
	}()

	f()
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	buf := bytes.Buffer{}
	if _, err := io.Copy(&buf, r); err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.String()
}

type crudSaveModel struct {
	ID                int    `mx:"id"`
	Name              string `mx:"name"`
	Age               int    `mx:"age"`
	CreatedAt         string `mx:"created_at"`
	BeforeCreateCount int    `mx:"-"`
	AfterCreateCount  int    `mx:"-"`
	BeforeUpdateCount int    `mx:"-"`
	AfterUpdateCount  int    `mx:"-"`
}

func (crudSaveModel) DBName() string { return "user" }

func (m *crudSaveModel) BeforeCreate() error {
	m.BeforeCreateCount++
	return nil
}

func (m *crudSaveModel) AfterCreate() error {
	m.AfterCreateCount++
	return nil
}

func (m *crudSaveModel) BeforeUpdate() error {
	m.BeforeUpdateCount++
	return nil
}

func (m *crudSaveModel) AfterUpdate() error {
	m.AfterUpdateCount++
	return nil
}

type crudInt64IDModel struct {
	ID   int64  `mx:"id"`
	Name string `mx:"name"`
}

func (crudInt64IDModel) DBName() string { return "user" }

type crudAfterCreateErrModel struct {
	ID   int    `mx:"id"`
	Name string `mx:"name"`
}

func (crudAfterCreateErrModel) DBName() string { return "user" }

func (m *crudAfterCreateErrModel) AfterCreate() error {
	return errors.New("after create failed")
}

type crudBadIDModel struct {
	ID   bool   `mx:"id"`
	Name string `mx:"name"`
}

func (crudBadIDModel) DBName() string { return "user" }

type crudDBHookModel struct {
	ID                int    `mx:"id"`
	Name              string `mx:"name"`
	FailBeforeCreate  bool   `mx:"-"`
	AfterCreateCount  int    `mx:"-"`
	BeforeDeleteCount int    `mx:"-"`
	AfterDeleteCount  int    `mx:"-"`
}

func (crudDBHookModel) DBName() string { return "user" }

func (m *crudDBHookModel) BeforeCreate() error {
	if m.FailBeforeCreate {
		return errors.New("before create failed")
	}
	return nil
}

func (m *crudDBHookModel) AfterCreate() error {
	m.AfterCreateCount++
	return errors.New("after create failed")
}

func (m *crudDBHookModel) BeforeDelete() error {
	m.BeforeDeleteCount++
	return nil
}

func (m *crudDBHookModel) AfterDelete() error {
	m.AfterDeleteCount++
	return nil
}

func TestDataBaseQueryExecAndTableMetadataWithStub(t *testing.T) {
	db := resetCRUDStubDB(t)
	table := db.Table("user")

	if got := table.UpdateTime(); got != "2026-05-13 12:00:00" {
		t.Fatalf("UpdateTime() = %q", got)
	}
	if got := table.AutoIncrement(); got != 12 {
		t.Fatalf("AutoIncrement() = %d, want 12", got)
	}
	if got := table.MaxID(); got != 99 {
		t.Fatalf("MaxID() = %d, want 99", got)
	}
	if err := table.SetAutoIncrement(50); err != nil {
		t.Fatalf("SetAutoIncrement() error = %v", err)
	}

	if rows := table.IDIn(); len(rows.RowsMap()) != 0 {
		t.Fatalf("IDIn empty = %#v, want empty", rows.RowsMap())
	}
	if rows := table.IDIn(1, 2).RowsMap(); len(rows) != 2 {
		t.Fatalf("IDIn rows = %#v", rows)
	}
	if row := table.IDRow(1); row["name"] != "alice" {
		t.Fatalf("IDRow(1) = %#v", row)
	}

	indexes := table.Indexs()
	if indexes["idx_name"][0].ColumnName != "name" || indexes["idx_name"][1].ColumnName != "age" {
		t.Fatalf("Indexs idx_name not sorted by Seq_in_index: %#v", indexes["idx_name"])
	}
	if again := table.Indexs(); !reflect.DeepEqual(again, indexes) {
		t.Fatalf("Indexs cache changed: %#v vs %#v", again, indexes)
	}

	gotRows := db.Query("SELECT * FROM user").RowsMap()
	if len(gotRows) != 2 || gotRows[0]["name"] != "alice" {
		t.Fatalf("DataBase.Query rows = %#v", gotRows)
	}
	affected, err := db.Exec("UPDATE user SET name=?", "alice").RowsAffected()
	if err != nil || affected != 2 {
		t.Fatalf("DataBase.Exec RowsAffected = %d, %v", affected, err)
	}
}

type slowDebugContext struct{ context.Context }

func (ctx slowDebugContext) Value(key any) any {
	if key == (debugContextKey{}) {
		// 用虚拟时间模拟调试开销，避免测试依赖机器速度。
		time.Sleep(time.Second)
	}
	return ctx.Context.Value(key)
}

func TestSQLDuration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := slowDebugContext{WithDebug(t.Context())}
		logger := &extraLogger{}
		db := newTestDBV2(t, func(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
			time.Sleep(3 * time.Millisecond)
			rows := sampleTestRowsV2()
			rows.wait = func() { time.Sleep(time.Second) }
			return rows, nil
		})
		db.log = logger
		if _, err := db.QueryContext(ctx, "SELECT ?", 1).RowsMap(); err != nil {
			t.Fatal(err)
		}

		db = resetCRUDStubDB(t)
		db.log = logger
		wantErr := errors.New("写入失败")
		crudMu.Lock()
		crudExecFunc = func(context.Context, string, []driver.NamedValue) (driver.Result, error) {
			time.Sleep(5 * time.Millisecond)
			return nil, wantErr
		}
		crudMu.Unlock()
		if err := db.ExecContext(ctx, "UPDATE user SET name=?", "alice").Err(); !errors.Is(err, wantErr) {
			t.Fatal(err)
		}
		if len(logger.logs) != 2 || len(logger.errs) != 1 {
			t.Fatalf("日志回调次数不符，得到 %#v", logger)
		}
		if got := logger.logs[0].Duration; got != 3*time.Millisecond {
			t.Errorf("查询耗时 %v，应排除调试和读取结果的耗时", got)
		}
		if got, failed := logger.logs[1].Duration, logger.errs[0].Duration; got != 5*time.Millisecond || failed != got {
			t.Errorf("写入耗时 LogSql=%v，ErrSql=%v，均应为 5ms", got, failed)
		}
	})
}

func TestExecContextPropagationAndLogging(t *testing.T) {
	for _, name := range []string{"database", "table"} {
		t.Run(name, func(t *testing.T) {
			db := resetCRUDStubDB(t)
			log := &extraLogger{}
			db.log = log
			execute := db.ExecContext
			if name == "table" {
				execute = db.Table("user").ExecContext
			}

			type contextKey struct{}
			ctx := WithDebug(context.WithValue(t.Context(), contextKey{}, "request"))
			query := "UPDATE user SET name=? WHERE id=?"
			wantSQL := "UPDATE user SET name='alice' WHERE id=7"
			wantArgs := []driver.NamedValue{
				{Ordinal: 1, Value: "alice"},
				{Ordinal: 2, Value: int64(7)},
			}
			calls := 0
			crudMu.Lock()
			crudExecFunc = func(got context.Context, gotQuery string, args []driver.NamedValue) (driver.Result, error) {
				calls++
				if got != ctx || gotQuery != query || !reflect.DeepEqual(args, wantArgs) {
					t.Errorf("context/query/arguments not propagated: %v, %q, %#v", got, gotQuery, args)
				}
				return sqlResultStub{id: 17, rows: 2}, nil
			}
			crudMu.Unlock()

			var result *SQLResult
			output := captureStdout(t, func() {
				result = execute(ctx, query, "alice", 7)
			})
			if result.Err() != nil || calls != 1 {
				t.Fatalf("ExecContext Err() = %v, calls = %d", result.Err(), calls)
			}
			if id, err := result.LastInsertId(); err != nil || id != 17 {
				t.Fatalf("LastInsertId() = %d, %v", id, err)
			}
			if rows, err := result.RowsAffected(); err != nil || rows != 2 {
				t.Fatalf("RowsAffected() = %d, %v", rows, err)
			}
			if !strings.HasPrefix(output, "[MX][EXEC][") || strings.Count(output, wantSQL) != 1 {
				t.Fatalf("debug output = %q, want SQL once", output)
			}
			if len(log.logs) != 1 || len(log.errs) != 0 || log.logs[0].Sql != wantSQL || log.logs[0].Way != ExecWay || log.logs[0].Err != nil {
				t.Fatalf("exec logs = %#v, errors = %#v", log.logs, log.errs)
			}
		})
	}
}

func TestDebugHTTPRequestsAreIsolated(t *testing.T) {
	db, driver := txTestDatabase(t)
	db.tableColumns["audit"] = Columns{"id": {Name: "id"}}
	users, audit := db.Table("user"), db.Table("audit")
	output := captureStdout(t, func() {
		var ready, done sync.WaitGroup
		start := make(chan struct{})
		for _, tag := range []string{"traced", "quiet"} {
			ready.Add(1)
			done.Go(func() {
				req := httptest.NewRequestWithContext(t.Context(), "GET", "/"+tag, nil)
				ctx := req.Context()
				if tag == "traced" {
					ctx = WithDebug(ctx)
				}
				ctx, cancel := context.WithCancel(ctx)
				defer cancel()
				bound := users.WithContext(ctx)
				ready.Done()
				<-start
				if _, err := db.QueryContext(ctx, "SELECT ?", tag).RowMap(); err != nil {
					t.Error(err)
				}
				if _, err := audit.Where("kind = ?", tag).RowsMapContext(ctx); err != nil {
					t.Error(err)
				}
				if _, err := bound.Update(map[string]any{
					"id":   1,
					"name": tag,
				}); err != nil {
					t.Error(err)
				}
				if err := db.WithContext(ctx).Transaction(func(tx *Tx) error {
					if err := tx.Exec("UPDATE audit SET kind=?", tag).Err(); err != nil {
						return err
					}
					_, err := users.WithTx(tx).Where("name = ?", tag).RowMap()
					return err
				}); err != nil {
					t.Error(err)
				}
			})
		}
		ready.Wait()
		close(start)
		done.Wait()
	})
	if len(driver.calls) != 14 || strings.Count(output, "[MX][QUERY][") != 3 || strings.Count(output, "[MX][EXEC][") != 2 ||
		strings.Count(output, "'traced'") != 5 || strings.Contains(output, "quiet") {
		t.Fatalf("两次请求共执行 %d 次操作，调试输出 %q", len(driver.calls), output)
	}
	for _, sql := range []string{"SELECT 'traced'", "FROM `audit`", "UPDATE `user`", "UPDATE audit", "FROM `user`"} {
		if strings.Count(output, sql) != 1 {
			t.Errorf("调试输出应恰好包含一次 %q，得到 %q", sql, output)
		}
	}
}

func TestDebugExplicitContextIncludesColumnLookup(t *testing.T) {
	db, driver := txTestDatabase(t)
	db.Driver = "mysql"
	ctx := WithDebug(t.Context())
	table := db.Table("uncached").Fields("id")
	bound := table.WithContext(ctx)
	output := captureStdout(t, func() {
		if _, err := table.RowMapContext(ctx); err != nil {
			t.Error(err)
		}
		if _, err := bound.WhereID(3).RowsMapE(); err != nil {
			t.Error(err)
		}
		var result struct{ ID int }
		if err := bound.StructContext(t.Context(), &result); err != nil {
			t.Error(err)
		}
	})
	query := "SELECT `uncached`.`id` FROM `uncached`"
	checkDebugSQL(t, output, GetFullSQL(columnsQuery, db.Schema, "uncached"), query, query+" WHERE uncached.id = 3")
	if len(driver.calls) != 4 || driver.calls[0].ctx != ctx || driver.calls[1].ctx != ctx || driver.calls[2].ctx != ctx || driver.calls[3].ctx != t.Context() {
		t.Fatalf("字段查询及业务查询的上下文或输出不符，SQL %q，调用 %v", output, driver.calls)
	}
}

func TestCanceledRequestLeavesSharedColumnCacheIntact(t *testing.T) {
	db, driver := txTestDatabase(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	bound := db.WithContext(ctx)
	if err := bound.Exec("UPDATE canceled").Err(); !errors.Is(err, context.Canceled) {
		t.Fatalf("取消请求的写入返回 %v", err)
	}
	if cols := bound.getColumns("retry"); cols != nil || db.HaveTable("retry") {
		t.Fatal("取消的请求写入了字段缓存")
	}
	if cols := db.getColumns("retry"); !cols.HaveColumn("id") || len(driver.calls) != 1 {
		t.Fatalf("后续请求未能重新加载字段，列 %v，调用 %v", cols, driver.calls)
	}
}

func TestExecContextErrorsAndCancellation(t *testing.T) {
	driverErr := errors.New("exec failed")
	for _, name := range []string{"database", "table"} {
		for _, tc := range []struct {
			name string
			err  error
		}{
			{name: "canceled", err: context.Canceled},
			{name: "deadline", err: context.DeadlineExceeded},
			{name: "driver", err: driverErr},
		} {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				db := resetCRUDStubDB(t)
				log := &extraLogger{}
				db.log = log
				execute := db.ExecContext
				if name == "table" {
					execute = db.Table("user").ExecContext
				}
				calls := 0
				crudMu.Lock()
				crudExecFunc = func(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Result, error) {
					calls++
					if tc.name == "deadline" {
						select {
						case <-ctx.Done():
							return nil, ctx.Err()
						case <-time.After(time.Second):
							return nil, errors.New("execution context did not expire")
						}
					}
					return nil, driverErr
				}
				crudMu.Unlock()

				ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
				defer cancel()
				if tc.name == "canceled" {
					cancel()
				}
				result := execute(ctx, "UPDATE user SET name=?", "alice")
				if !errors.Is(result.Err(), tc.err) {
					t.Fatalf("Err() = %v, want %v", result.Err(), tc.err)
				}
				if id, err := result.LastInsertId(); id != 0 || !errors.Is(err, tc.err) {
					t.Fatalf("LastInsertId() = %d, %v; want 0, %v", id, err, tc.err)
				}
				if rows, err := result.RowsAffected(); rows != 0 || !errors.Is(err, tc.err) {
					t.Fatalf("RowsAffected() = %d, %v; want 0, %v", rows, err, tc.err)
				}
				wantCalls := 1
				if tc.name == "canceled" {
					wantCalls = 0
				}
				if calls != wantCalls {
					t.Fatalf("driver calls = %d, want %d", calls, wantCalls)
				}
				if len(log.logs) != 1 || len(log.errs) != 1 || log.logs[0].Way != ExecWay || log.logs[0].Sql != "UPDATE user SET name='alice'" || !errors.Is(log.logs[0].Err, tc.err) || !errors.Is(log.errs[0].Err, tc.err) {
					t.Fatalf("exec logs = %#v, errors = %#v", log.logs, log.errs)
				}
				if len(log.errs[0].Callers) == 0 || !reflect.DeepEqual(log.errs[0].Callers, log.logs[0].Callers) {
					t.Fatalf("两次日志回调都应保留调用链，得到 %#v", log)
				}
			})
		}
	}
}

func TestTableUpsertContext(t *testing.T) {
	db := resetCRUDStubDB(t)
	db.Driver = "mysql"
	table := db.Table("order`detail")
	ctx := t.Context()
	row := map[string]any{
		"code":         "A'1",
		"id":           17,
		"display`name": "",
		"times":        0,
	}
	wantSQL := "INSERT INTO `order``detail` (`code`, `display``name`, `id`, `times`) VALUES (?,?,?,?) ON DUPLICATE KEY UPDATE `times` = ?, `display``name` = ?"
	wantArgs := []driver.NamedValue{
		{Ordinal: 1, Value: "A'1"}, {Ordinal: 2, Value: ""}, {Ordinal: 3, Value: int64(17)},
		{Ordinal: 4, Value: int64(0)}, {Ordinal: 5, Value: int64(0)}, {Ordinal: 6, Value: ""},
	}
	crudMu.Lock()
	crudExecFunc = func(got context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
		if got != ctx || query != wantSQL || !reflect.DeepEqual(args, wantArgs) {
			t.Errorf("UpsertContext got ctx=%v, sql=%q, args=%#v", got, query, args)
		}
		return driver.ResultNoRows, nil
	}
	crudMu.Unlock()
	if err := table.UpsertContext(ctx, row, "times", "display`name"); err != nil {
		t.Fatal(err)
	}
	crudMu.Lock()
	defer crudMu.Unlock()
	if len(crudQueries) != 0 || len(crudExecs) != 1 {
		t.Fatalf("UpsertContext queries=%v, execs=%v", crudQueries, crudExecs)
	}
}

func TestTableUpsertValidation(t *testing.T) {
	db := resetCRUDStubDB(t)
	table := db.Table("user")
	row := map[string]any{
		"ID":   1,
		"name": "alice",
	}
	for _, tc := range []struct {
		name   string
		table  *Table
		row    map[string]any
		fields []string
	}{
		{"empty row", table, nil, []string{"name"}},
		{"no updates", table, row, nil},
		{"missing field", table, row, []string{"age"}},
		{"duplicate field", table, row, []string{"name", "name"}},
		{"update ID", table, row, []string{"ID"}},
		{"where", table.Where("cid = ?", 5), row, []string{"name"}},
		{"empty MustIn", table.MustIn("id", []int{}), row, []string{"name"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.table.Upsert(tc.row, tc.fields...); !errors.Is(err, ErrArgs) {
				t.Fatalf("Upsert error = %v, want ErrArgs", err)
			}
		})
	}
	db.Driver = "postgres"
	if err := table.Upsert(row, "name"); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("Upsert error = %v, want ErrUnsupported", err)
	}
	crudMu.Lock()
	defer crudMu.Unlock()
	if len(crudQueries) != 0 || len(crudExecs) != 0 {
		t.Fatalf("invalid Upsert queries=%v, execs=%v", crudQueries, crudExecs)
	}
}

func TestTableUpsertErrors(t *testing.T) {
	table := resetCRUDStubDB(t).Table("user")
	row := map[string]any{
		"name": "alice",
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := table.UpsertContext(ctx, row, "name"); err != context.Canceled {
		t.Fatalf("UpsertContext error = %v, want context.Canceled", err)
	}
	wantErr := errors.New("write failed")
	crudMu.Lock()
	crudExecErr = wantErr
	crudMu.Unlock()
	if err := table.Upsert(row, "name"); err != wantErr {
		t.Fatalf("Upsert error = %v, want original driver error", err)
	}
}

func TestCreateStopsOnCheckFailure(t *testing.T) {
	db, d := txTestDatabase(t)
	table := db.Table("user")
	row := map[string]any{
		"name": "alice",
		"age":  30,
	}
	failure := errors.New("查重失败")
	d.queryErr = failure
	if err := table.CreateOrUpdate(row, "name"); !errors.Is(err, failure) {
		t.Errorf("CreateOrUpdate 未返回查重错误，得到 %v", err)
	}
	d.queryErr = nil
	d.count = "bad"
	if id, err := table.Create(row, "name"); id != 0 || err == nil || errors.Is(err, ErrInsertRepeat) {
		t.Errorf("查重结果无效，Create 返回 %d, %v", id, err)
	}
	if d.committed != 0 || len(d.calls) != 2 {
		t.Fatalf("查重失败后仍执行了其他 SQL，调用记录 %v", d.calls)
	}
}

func TestCreateRejectsIncompleteCount(t *testing.T) {
	failure := errors.New("读取查重结果失败")
	zero := [][]driver.Value{{int64(0)}}
	for _, tc := range []struct {
		name string
		rows *testRowsV2
		want error
	}{
		{"empty", &testRowsV2{}, sql.ErrNoRows},
		{"iteration", &testRowsV2{values: zero, failAt: 1, nextErr: failure}, failure},
		{"close", &testRowsV2{values: zero, closeErr: failure}, failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.rows.cols = []string{"total"}
			db := newTestDBV2(t, func(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
				return tc.rows, nil
			})
			id, err := db.Table("user").Create(map[string]any{
				"name": "alice",
			}, "name")
			if id != 0 || !errors.Is(err, tc.want) || tc.rows.closed.Load() != 1 {
				t.Fatalf("Create 返回 %d, %v，期望 %v，关闭次数 %d", id, err, tc.want, tc.rows.closed.Load())
			}
		})
	}
}

func TestTableCRUDHelpersWithStub(t *testing.T) {
	db := resetCRUDStubDB(t)
	table := db.Table("user")

	id, err := table.Create(map[string]any{"name": "alice", "age": 30}, "name")
	if err != nil || id != 17 {
		t.Fatalf("Create() = %d, %v; want 17, nil", id, err)
	}

	crudMu.Lock()
	crudCountValue = "1"
	crudMu.Unlock()
	if _, err := table.Create(map[string]any{"name": "alice"}, "name"); !errors.Is(err, ErrInsertRepeat) {
		t.Fatalf("Create repeat error = %v, want ErrInsertRepeat", err)
	}

	if got, err := table.Creates(nil); err != nil || got != 0 {
		t.Fatalf("Creates nil = %d, %v; want 0, nil", got, err)
	}
	crudMu.Lock()
	crudCountValue = "0"
	crudMu.Unlock()
	if got, err := table.Creates([]map[string]any{{"name": "a"}, {"name": "b"}}); err != nil || got != 2 {
		t.Fatalf("Creates two = %d, %v; want 2, nil", got, err)
	}

	if got, err := table.DeleteID(1); err != nil || got != 2 {
		t.Fatalf("DeleteID() = %d, %v; want 2, nil", got, err)
	}
	if got, err := table.DeleteIDs(); err != nil || got != 0 {
		t.Fatalf("DeleteIDs empty = %d, %v; want 0, nil", got, err)
	}
	if got, err := table.DeleteIDs([]int{}); err != nil || got != 0 {
		t.Fatalf("DeleteIDs empty slice = %d, %v; want 0, nil", got, err)
	}
	if got, err := table.DeleteIDs([]int{1, 2}); err != nil || got != 2 {
		t.Fatalf("DeleteIDs slice = %d, %v; want 2, nil", got, err)
	}
	if got, err := table.Delete(map[string]any{}); !errors.Is(err, ErrNoDeleteKey) || got != 0 {
		t.Fatalf("Delete empty = %d, %v; want ErrNoDeleteKey", got, err)
	}
	if got, err := table.Delete(map[string]any{"id": 1}); err != nil || got != 2 {
		t.Fatalf("Delete id = %d, %v; want 2, nil", got, err)
	}

	if got, err := table.Update(map[string]any{"name": "no id"}); !errors.Is(err, ErrNoUpdateKey) || got != 0 {
		t.Fatalf("Update missing id = %d, %v; want ErrNoUpdateKey", got, err)
	}
	if got, err := table.Update(map[string]any{"id;drop": 1, "name": "x"}, "id;drop"); !errors.Is(err, ErrMayBeAttack) || got != 0 {
		t.Fatalf("Update attack key = %d, %v; want ErrMayBeAttack", got, err)
	}
	updateMap := map[string]any{"id": 1, "name": "new"}
	if got, err := table.Update(updateMap); err != nil || got != 2 || updateMap["id"] != 1 {
		t.Fatalf("Update success = %d, %v, map %#v", got, err, updateMap)
	}
	updateByNameMap := map[string]any{"name": "alice", "age": 31}
	if got, err := table.Update(updateByNameMap, "name"); err != nil || got != 2 {
		t.Fatalf("Update by name = %d, %v", got, err)
	}
	if !reflect.DeepEqual(updateByNameMap, map[string]any{"name": "alice", "age": 31}) {
		t.Fatalf("Update mutated input map: %#v", updateByNameMap)
	}

	crudMu.Lock()
	crudExecErr = errors.New("exec failed")
	crudMu.Unlock()
	if _, err := table.Create(map[string]any{"name": "bad"}); !errors.Is(err, ErrExec) {
		t.Fatalf("Create exec error = %v, want ErrExec", err)
	}
	if _, err := table.Update(map[string]any{"id": 1, "name": "bad"}); !errors.Is(err, ErrExec) {
		t.Fatalf("Update exec error = %v, want ErrExec", err)
	}
	crudMu.Lock()
	crudExecErr = nil
	crudCountValue = "1"
	crudMu.Unlock()

	if err := table.CreateOrUpdate(map[string]any{"name": "same"}, "name"); err != nil {
		t.Fatalf("CreateOrUpdate repeat with no update fields error = %v", err)
	}
	if err := table.CreateOrUpdate(map[string]any{"name": "same", "age": 31}, "name"); err != nil {
		t.Fatalf("CreateOrUpdate repeat with update error = %v", err)
	}

	if row := table.Read(map[string]any{"id": 1}); row["name"] != "alice" {
		t.Fatalf("Read() = %#v", row)
	}
	readMap := map[string]any{"id": 1}
	if rows := table.Reads(readMap); len(rows) != 2 || !reflect.DeepEqual(readMap, map[string]any{"id": 1}) {
		t.Fatalf("Reads() rows=%#v readMap=%#v", rows, readMap)
	}
	crudMu.Lock()
	lastReadQuery := crudQueries[len(crudQueries)-1]
	crudMu.Unlock()
	if strings.Contains(lastReadQuery, "is_deleted") {
		t.Fatalf("Reads() query = %q, should not filter is_deleted", lastReadQuery)
	}
}

func TestTableSaveBatchOmitFields(t *testing.T) {
	for _, kind := range []string{"values", "pointers"} {
		t.Run(kind, func(t *testing.T) {
			db, d := txTestDatabase(t)
			table := db.Table("user")
			table.Columns["age"] = Column{Name: "age"}
			table.Columns["created_at"] = Column{Name: "created_at", DataType: "datetime"}
			models := []crudSaveModel{
				{Name: "alice", Age: 30, CreatedAt: "2026-01-01 10:00:00"},
				{ID: 8, Name: "bob", Age: 40, CreatedAt: "2026-01-02 10:00:00"},
			}
			var batch any = &models
			if kind == "pointers" {
				batch = &[]*crudSaveModel{&models[0], &models[1]}
			}
			rsp, err := table.Save(batch, OmitFields{"age"}, OmitFields{"created_at"})
			if err != nil || *rsp != (SaveResp{}) {
				t.Fatalf("批量保存返回 %#v, %v", rsp, err)
			}
			if len(d.calls) != 2 {
				t.Fatalf("应执行一次新增和一次更新，实际调用 %v", d.calls)
			}
			for i, op := range []string{"INSERT", "UPDATE"} {
				q := d.calls[i].query
				if !strings.HasPrefix(q, op) || !strings.Contains(q, "`name`") ||
					strings.Contains(q, "`age`") || strings.Contains(q, "`created_at`") {
					t.Errorf("批量保存字段错误 %s", q)
				}
			}
			if models[0].ID != 17 || models[0].BeforeCreateCount != 1 || models[0].AfterCreateCount != 1 ||
				models[1].ID != 8 || models[1].BeforeUpdateCount != 1 || models[1].AfterUpdateCount != 1 {
				t.Fatalf("主键回填或钩子调用异常 %#v", models)
			}
		})
	}
}

func TestTableSaveBatchStopsAtNil(t *testing.T) {
	db, d := txTestDatabase(t)
	models := []*crudSaveModel{{Name: "alice"}, nil, {Name: "bob"}}
	_, err := db.Table("user").Save(&models)
	if !errors.Is(err, ErrMustBeAddr) || len(d.calls) != 1 || models[0].ID != 17 || models[2].ID != 0 {
		t.Fatalf("遇到空指针后应停止保存，错误 %v，调用记录 %v", err, d.calls)
	}
}

func TestTableSaveAndDataBaseStructCRUDWithStub(t *testing.T) {
	db := resetCRUDStubDB(t)
	table := db.Table("user")

	if _, err := table.Save(crudSaveModel{}); !errors.Is(err, ErrMustBeAddr) {
		t.Fatalf("Save non-pointer error = %v, want ErrMustBeAddr", err)
	}
	empty := []crudSaveModel{}
	if rsp, err := table.Save(&empty); err != nil || rsp.ID != 0 {
		t.Fatalf("Save empty slice = %#v, %v", rsp, err)
	}

	model := crudSaveModel{Name: "alice", Age: 30}
	rsp, err := table.Save(&model, OmitFields{"age"})
	if err != nil || rsp.ID != 17 || model.ID != 17 {
		t.Fatalf("Save create rsp=%#v model=%#v err=%v", rsp, model, err)
	}
	if model.BeforeCreateCount != 1 || model.AfterCreateCount != 1 {
		t.Fatalf("Save create hooks not called: %#v", model)
	}

	model.Name = "updated"
	rsp, err = table.Save(&model)
	if err != nil || rsp.RowsAffect != 2 {
		t.Fatalf("Save update rsp=%#v err=%v", rsp, err)
	}
	if model.BeforeUpdateCount != 1 || model.AfterUpdateCount != 1 {
		t.Fatalf("Save update hooks not called: %#v", model)
	}

	models := []crudSaveModel{{Name: "a"}, {Name: "b"}}
	if _, err := table.Save(&models); err != nil {
		t.Fatalf("Save slice error = %v", err)
	}

	afterCreateBad := crudAfterCreateErrModel{Name: "after create"}
	if rsp, err := table.Save(&afterCreateBad); err == nil || rsp.ID != 17 || afterCreateBad.ID != 17 {
		t.Fatalf("Save should return AfterCreate error rsp=%#v model=%#v err=%v", rsp, afterCreateBad, err)
	}

	badID := crudBadIDModel{Name: "bad id"}
	if _, err := table.Save(&badID); err == nil {
		t.Fatalf("Save bool ID conversion error = nil")
	}

	if _, err := db.Create(crudSaveModel{}); !errors.Is(err, ErrMustBeAddr) {
		t.Fatalf("DataBase.Create non-pointer error = %v", err)
	}
	if _, err := db.Create(&crudDBHookModel{Name: "bad", FailBeforeCreate: true}); err == nil {
		t.Fatalf("DataBase.Create before hook error = nil")
	}
	dbHookModel := crudDBHookModel{Name: "db hook"}
	if id, err := db.Create(&dbHookModel); err == nil || id != 17 || dbHookModel.AfterCreateCount != 1 {
		t.Fatalf("DataBase.Create should return AfterCreate error id=%d model=%#v err=%v", id, dbHookModel, err)
	}
	dbModel := crudSaveModel{Name: "db create"}
	if id, err := db.Create(&dbModel); err != nil || id != 17 || dbModel.ID != 17 {
		t.Fatalf("DataBase.Create = %d, %#v, %v", id, dbModel, err)
	}
	int64IDModel := crudInt64IDModel{Name: "db create int64"}
	if id, err := db.Create(&int64IDModel); err != nil || id != 17 || int64IDModel.ID != 17 {
		t.Fatalf("DataBase.Create int64 ID = %d, %#v, %v", id, int64IDModel, err)
	}
	if _, err := db.Creates(crudSaveModel{}); !errors.Is(err, ErrMustBeAddr) {
		t.Fatalf("DataBase.Creates non-pointer error = %v", err)
	}
	if _, err := db.Creates(&crudSaveModel{}); !errors.Is(err, ErrMustBeSlice) {
		t.Fatalf("DataBase.Creates non-slice error = %v", err)
	}
	dbModels := []crudSaveModel{{Name: "a"}, {Name: "b"}}
	if ids, err := db.Creates(&dbModels); err != nil || !reflect.DeepEqual(ids, []int{17, 17}) {
		t.Fatalf("DataBase.Creates ids=%#v err=%v", ids, err)
	}
	if dbModels[0].BeforeCreateCount != 1 || dbModels[0].AfterCreateCount != 1 || dbModels[1].BeforeCreateCount != 1 || dbModels[1].AfterCreateCount != 1 {
		t.Fatalf("DataBase.Creates hook counts = %#v", dbModels)
	}

	if _, err := db.Delete(crudSaveModel{}); !errors.Is(err, ErrMustBeAddr) {
		t.Fatalf("DataBase.Delete non-pointer error = %v", err)
	}
	if _, err := db.Delete(&crudSaveModel{}); !errors.Is(err, ErrMustNeedID) {
		t.Fatalf("DataBase.Delete no ID error = %v", err)
	}
	deleteHookModel := crudDBHookModel{ID: 1}
	if got, err := db.Delete(&deleteHookModel); err != nil || got != 2 || deleteHookModel.BeforeDeleteCount != 1 || deleteHookModel.AfterDeleteCount != 1 {
		t.Fatalf("DataBase.Delete hooks got=%d model=%#v err=%v", got, deleteHookModel, err)
	}
	crudMu.Lock()
	crudExecErr = errors.New("delete failed")
	crudMu.Unlock()
	deleteErrHookModel := crudDBHookModel{ID: 1}
	if got, err := db.Delete(&deleteErrHookModel); err == nil || got != 0 || deleteErrHookModel.AfterDeleteCount != 0 {
		t.Fatalf("DataBase.Delete exec error hooks got=%d model=%#v err=%v", got, deleteErrHookModel, err)
	}
	crudMu.Lock()
	crudExecErr = nil
	crudMu.Unlock()
	if got, err := db.Delete(&crudSaveModel{ID: 1}); err != nil || got != 2 {
		t.Fatalf("DataBase.Delete = %d, %v", got, err)
	}
	if got, err := db.Deletes(crudSaveModel{}); !errors.Is(err, ErrMustBeAddr) || got != 0 {
		t.Fatalf("DataBase.Deletes non-pointer = %d, %v", got, err)
	}
	if got, err := db.Deletes(&crudSaveModel{}); !errors.Is(err, ErrMustBeSlice) || got != 0 {
		t.Fatalf("DataBase.Deletes non-slice = %d, %v", got, err)
	}
	if got, err := db.Deletes(&[]crudSaveModel{{ID: 1}, {ID: 2}}); err != nil || got != 4 {
		t.Fatalf("DataBase.Deletes return = %d, %v", got, err)
	}

	if err := db.Update(crudSaveModel{}); !errors.Is(err, ErrMustBeAddr) {
		t.Fatalf("DataBase.Update non-pointer error = %v", err)
	}
	if err := db.Update(&crudSaveModel{ID: 1, Name: "updated"}); err != nil {
		t.Fatalf("DataBase.Update error = %v", err)
	}
	if got, err := db.Updates(crudSaveModel{}); !errors.Is(err, ErrMustBeAddr) || got != 0 {
		t.Fatalf("DataBase.Updates non-pointer = %d, %v", got, err)
	}
	if got, err := db.Updates(&crudSaveModel{}); !errors.Is(err, ErrMustBeSlice) || got != 0 {
		t.Fatalf("DataBase.Updates non-slice = %d, %v", got, err)
	}
	if got, err := db.Updates(&[]crudSaveModel{{ID: 1}, {ID: 2}}); err != nil || got != 2 {
		t.Fatalf("DataBase.Updates slice = %d, %v", got, err)
	}
}

func TestSearchResultHelpersWithStub(t *testing.T) {
	db := resetCRUDStubDB(t)
	table := db.Table("user")

	if row := table.WhereID(1).RowMap(); row["name"] != "alice" {
		t.Fatalf("Search.RowMap() = %#v", row)
	}
	if row := table.WhereID(1).RowMapInterface(); row.String("name") != "alice" {
		t.Fatalf("Search.RowMapInterface() = %#v", row)
	}
	if rows := table.Where("age > ?", 20).RowsMapInterface(); len(rows) != 2 {
		t.Fatalf("Search.RowsMapInterface() = %#v", rows)
	}
	if rows := table.Where("age > ?", 20).RowsMapNull(); len(rows) != 2 || rows[0]["name"] != "alice" {
		t.Fatalf("Search.RowsMapNull() = %#v", rows)
	}
	if cols, rows := table.Where("age > ?", 20).DoubleSlice(); cols["name"] != 1 || len(rows) != 2 {
		t.Fatalf("Search.DoubleSlice() cols=%#v rows=%#v", cols, rows)
	}
	if got := table.Fields("COUNT(*) AS total").Int("total"); got != 0 {
		t.Fatalf("Search.Int(total) = %d, want 0 from stub count", got)
	}
	crudMu.Lock()
	crudCountValue = "1"
	crudMu.Unlock()
	if got := table.Fields("COUNT(*) AS total").Bool("total"); !got {
		t.Fatalf("Search.Bool(total) = false, want true")
	}
	if got := table.Fields("name").String("name"); got != "alice" {
		t.Fatalf("Search.String(name) = %q", got)
	}
	if got := db.Table("empty").Fields("name").String(); got != "" {
		t.Fatalf("Search.String empty rows = %q, want empty", got)
	}
	if got := table.Fields("amount").Float("amount"); got != 2.5 {
		t.Fatalf("Search.Float(amount) = %v", got)
	}

	explain := table.WhereID(1).Explain(false)
	if explain.ID != 1 || explain.Table != "user" || explain.Key != "PRIMARY" {
		t.Fatalf("Explain() = %#v", explain)
	}
	if !strings.Contains(explain.String(), "PRIMARY") {
		t.Fatalf("Explain.String() = %q", explain.String())
	}

	var found []crudSaveModel
	if err := table.Where("age > ?", 20).Finds(&found); err != nil {
		t.Fatalf("Search.Finds() error = %v", err)
	}
	if len(found) != 2 || found[0].Name != "alice" {
		t.Fatalf("Search.Finds() = %#v", found)
	}
}

func TestDataBaseFindErrorAndNoHookSliceBranches(t *testing.T) {
	db := resetCRUDStubDB(t)

	if err := db.Find(crudSaveModel{}); !errors.Is(err, ErrMustBeAddr) {
		t.Fatalf("Find non-pointer error = %v, want ErrMustBeAddr", err)
	}
	if err := db.Find((*crudSaveModel)(nil)); !errors.Is(err, ErrMustBeAddr) {
		t.Fatalf("Find nil pointer error = %v, want ErrMustBeAddr", err)
	}

	crudMu.Lock()
	crudQueryErr = errors.New("find failed")
	crudMu.Unlock()
	var rawOne crudSaveModel
	if err := db.Find(&rawOne, "SELECT * FROM user WHERE id=?", 1); err != nil {
		t.Fatalf("Find raw SQL currently suppresses query error = %v", err)
	}
	var byID crudSaveModel
	if err := db.Find(&byID, 1); err != nil {
		t.Fatalf("Find generated query currently suppresses query error = %v", err)
	}
	crudMu.Lock()
	lastFindQuery := crudQueries[len(crudQueries)-1]
	crudMu.Unlock()
	if strings.Contains(lastFindQuery, "is_deleted") {
		t.Fatalf("Find generated query = %q, should not filter is_deleted", lastFindQuery)
	}
	crudMu.Lock()
	crudQueryErr = nil
	crudMu.Unlock()

	type noAfterFindModel struct {
		ID   int    `json:"id"`
		Name string `json:"name"`
	}
	var rows []noAfterFindModel
	if err := db.Find(&rows, "age > ?", 18); err != nil {
		t.Fatalf("Find slice without AfterFind error = %v", err)
	}
	if len(rows) != 2 || rows[0].Name != "alice" {
		t.Fatalf("Find slice without AfterFind = %#v", rows)
	}
}

type afterFindModel struct {
	ID    int    `json:"id"`
	Name  string `json:"name"`
	Calls int    `mx:"-"`
}

func (m *afterFindModel) AfterFind() error {
	m.Calls++
	return nil
}

type afterFindErrModel struct {
	ID int `json:"id"`
}

func (m *afterFindErrModel) AfterFind() error {
	return errEdgeHook
}

func TestModelStructSetStructAndTableStructWithStub(t *testing.T) {
	db := resetCRUDStubDB(t)
	table := db.Table("user")

	model := afterFindModel{}
	ms, err := NewModelStruct(&model)
	if err != nil {
		t.Fatalf("NewModelStruct() error = %v", err)
	}
	cols := map[string]int{"id": 0, "name": 1}
	data := [][]byte{[]byte("7"), []byte("alice")}
	if err := ms.SetStruct(table, cols, data, false); err != nil {
		t.Fatalf("SetStruct() error = %v", err)
	}
	if model.ID != 7 || model.Name != "alice" || model.Calls != 1 {
		t.Fatalf("SetStruct() model = %#v", model)
	}

	var tableModel afterFindModel
	if err := table.WhereID(1).Struct(&tableModel); err != nil {
		t.Fatalf("Table.Struct() error = %v", err)
	}
	if tableModel.Name != "alice" || tableModel.Calls != 1 {
		t.Fatalf("Table.Struct() model = %#v", tableModel)
	}

	var tableStructModels []afterFindModel
	if err := table.Where("age > ?", 20).Struct(&tableStructModels); err != nil {
		t.Fatalf("Table.Struct slice error = %v", err)
	}
	if len(tableStructModels) != 2 || tableStructModels[0].Name != "alice" || tableStructModels[0].Calls != 1 || tableStructModels[1].Calls != 1 {
		t.Fatalf("Table.Struct slice = %#v", tableStructModels)
	}

	var tableModels []afterFindModel
	if err := table.Where("age > ?", 20).ToStruct(&tableModels); err != nil {
		t.Fatalf("Table.ToStruct slice error = %v", err)
	}
	if len(tableModels) != 2 || tableModels[0].Name != "alice" || tableModels[0].Calls != 1 {
		t.Fatalf("Table.ToStruct slice = %#v", tableModels)
	}
	if err := table.Where("age > ?", 20).ToStruct(new(int)); err == nil {
		t.Fatalf("Table.ToStruct unsupported error = nil")
	}
	for _, dst := range []any{new(int), new([]int), new([]*afterFindModel), new(*afterFindModel)} {
		if err := table.Struct(dst); !errors.Is(err, ErrNotSupportType) {
			t.Fatalf("Table.Struct(%T) = %v, want ErrNotSupportType", dst, err)
		}
	}

	var errModel afterFindErrModel
	if err := table.WhereID(1).Struct(&errModel); !errors.Is(err, errEdgeHook) {
		t.Fatalf("Table.Struct AfterFind error = %v, want %v", err, errEdgeHook)
	}
	var errStructModels []afterFindErrModel
	if err := table.Where("age > ?", 20).Struct(&errStructModels); !errors.Is(err, errEdgeHook) {
		t.Fatalf("Table.Struct slice AfterFind error = %v, want %v", err, errEdgeHook)
	}
	var errModels []afterFindErrModel
	if err := table.Where("age > ?", 20).ToStruct(&errModels); !errors.Is(err, errEdgeHook) {
		t.Fatalf("Table.ToStruct slice AfterFind error = %v, want %v", err, errEdgeHook)
	}

	noQuery := table.MustIn("id")
	if err := noQuery.Struct(new([]*afterFindModel)); !errors.Is(err, ErrNotSupportType) {
		t.Fatalf("Struct noNeedQuery pointer slice error = %v", err)
	}
	if err := noQuery.Struct(&tableModel); err != nil {
		t.Fatalf("Struct noNeedQuery error = %v", err)
	}
	if err := noQuery.ToStruct(&tableModel); err != nil {
		t.Fatalf("ToStruct noNeedQuery error = %v", err)
	}
}

type badUserModel struct {
	ID     int    `json:"id"`
	Name   string `json:"name"`
	Age    int    `json:"age"`
	Status string `json:"status"`
}

func TestTableStructAndToStructContinueOnParseError(t *testing.T) {
	db := resetCRUDStubDB(t)
	table := db.Table("bad_user")

	var structRows []badUserModel
	structOutput := captureStdout(t, func() {
		if err := table.Where("id > ?", 0).Struct(&structRows); err != nil {
			t.Fatalf("Table.Struct parse error = %v", err)
		}
	})
	if len(structRows) != 3 || structRows[1].Name != "bad" || structRows[1].Age != 0 || structRows[1].Status != "enabled" {
		t.Fatalf("Table.Struct rows = %#v", structRows)
	}
	for _, want := range []string{"Struct 解析结构体失败", "struct=mx.badUserModel", "field=Age", "strconv.ParseInt", "not-int"} {
		if !strings.Contains(structOutput, want) {
			t.Fatalf("Struct output %q missing %q", structOutput, want)
		}
	}

	var toStructRows []badUserModel
	toStructOutput := captureStdout(t, func() {
		if err := table.Where("id > ?", 0).ToStruct(&toStructRows); err != nil {
			t.Fatalf("Table.ToStruct parse error = %v", err)
		}
	})
	if len(toStructRows) != 3 || toStructRows[1].Name != "bad" || toStructRows[1].Age != 0 || toStructRows[1].Status != "enabled" {
		t.Fatalf("Table.ToStruct rows = %#v", toStructRows)
	}
	for _, want := range []string{"ToStruct 解析结构体失败", "struct=mx.badUserModel", "field=Age", "strconv.ParseInt", "not-int"} {
		if !strings.Contains(toStructOutput, want) {
			t.Fatalf("ToStruct output %q missing %q", toStructOutput, want)
		}
	}
}

func TestTableStructAndToStructSingleParseErrorOutput(t *testing.T) {
	db := resetCRUDStubDB(t)
	table := db.Table("bad_user").Fields("id", "name", "age", "status").Where("id = ?", 2)

	var structRow badUserModel
	structOutput := captureStdout(t, func() {
		if err := table.Struct(&structRow); err != nil {
			t.Fatalf("Table.Struct single parse error = %v", err)
		}
	})
	if structRow.ID != 2 || structRow.Name != "bad" || structRow.Age != 0 || structRow.Status != "enabled" {
		t.Fatalf("Table.Struct single row = %#v", structRow)
	}
	for _, want := range []string{"Struct 解析结构体失败", "struct=mx.badUserModel", "field=Age", "strconv.ParseInt", "not-int"} {
		if !strings.Contains(structOutput, want) {
			t.Fatalf("Struct single output %q missing %q", structOutput, want)
		}
	}

	var toStructRow badUserModel
	toStructOutput := captureStdout(t, func() {
		if err := table.ToStruct(&toStructRow); err != nil {
			t.Fatalf("Table.ToStruct single parse error = %v", err)
		}
	})
	if toStructRow.ID != 2 || toStructRow.Name != "bad" || toStructRow.Age != 0 || toStructRow.Status != "enabled" {
		t.Fatalf("Table.ToStruct single row = %#v", toStructRow)
	}
	for _, want := range []string{"ToStruct 解析结构体失败", "struct=mx.badUserModel", "field=Age", "strconv.ParseInt", "not-int"} {
		if !strings.Contains(toStructOutput, want) {
			t.Fatalf("ToStruct single output %q missing %q", toStructOutput, want)
		}
	}
}
