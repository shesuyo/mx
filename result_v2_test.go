package mx

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type queryFuncV2 func(context.Context, string, []driver.NamedValue) (driver.Rows, error)

type testConnectorV2 struct{ query queryFuncV2 }

func (c testConnectorV2) Connect(context.Context) (driver.Conn, error) {
	return testConnV2(c), nil
}
func (c testConnectorV2) Driver() driver.Driver { return testDriverV2(c) }

type testDriverV2 struct{ query queryFuncV2 }

func (d testDriverV2) Open(string) (driver.Conn, error) { return testConnV2(d), nil }

type testConnV2 struct{ query queryFuncV2 }

func (c testConnV2) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("not supported")
}
func (c testConnV2) Begin() (driver.Tx, error) { return nil, errors.New("not supported") }
func (c testConnV2) Close() error              { return nil }
func (c testConnV2) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	return c.query(ctx, query, args)
}

type testRowsV2 struct {
	cols     []string
	values   [][]driver.Value
	idx      int
	nextErr  error
	failAt   int
	closeErr error
	closed   atomic.Int32
	borrowed [][]byte
	wait     func()
}

func (r *testRowsV2) Columns() []string { return r.cols }
func (r *testRowsV2) Close() error {
	r.closed.Add(1)
	// 模拟驱动归还缓冲，检查结果在关闭后是否仍然稳定。
	for _, b := range r.borrowed {
		for i := range b {
			b[i] = 'x'
		}
	}
	return r.closeErr
}
func (r *testRowsV2) Next(dest []driver.Value) error {
	if r.wait != nil && r.idx == r.failAt {
		r.wait()
	}
	if r.nextErr != nil && r.idx == r.failAt {
		return r.nextErr
	}
	if r.idx >= len(r.values) {
		return io.EOF
	}
	if r.borrowed == nil {
		r.borrowed = make([][]byte, len(r.cols))
	}
	for i, value := range r.values[r.idx] {
		if b, ok := value.([]byte); ok {
			r.borrowed[i] = append(r.borrowed[i][:0], b...)
			if r.borrowed[i] == nil && b != nil {
				r.borrowed[i] = []byte{}
			}
			dest[i] = r.borrowed[i]
		} else {
			dest[i] = value
		}
	}
	r.idx++
	return nil
}

func newTestDBV2(t *testing.T, query queryFuncV2) *DataBase {
	t.Helper()
	raw := sql.OpenDB(testConnectorV2{query: query})
	t.Cleanup(func() { _ = raw.Close() })
	return &DataBase{
		db: raw,
		tableColumns: map[string]Columns{
			"user": {
				"id":   {Name: "id"},
				"name": {Name: "name"},
			},
		},
		mm: new(sync.RWMutex),
	}
}

func queryTestRowsV2(t *testing.T, rows *testRowsV2) *SQLRowsV2 {
	t.Helper()
	db := newTestDBV2(t, func(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
		return rows, nil
	})
	return db.QueryV2("SELECT stub")
}

func sampleTestRowsV2() *testRowsV2 {
	return &testRowsV2{
		cols: []string{"id", "name"},
		values: [][]driver.Value{
			{[]byte("7"), []byte("alice")},
			{nil, []byte("bobby")},
		},
	}
}

func TestSQLRowsV2MapsOwnDataAndClose(t *testing.T) {
	for _, single := range []bool{true, false} {
		t.Run(strconv.FormatBool(single), func(t *testing.T) {
			source := sampleTestRowsV2()
			result := queryTestRowsV2(t, source)
			if single {
				row, err := result.RowMap()
				want := RowMap{
					"id":   "7",
					"name": "alice",
				}
				if err != nil || !reflect.DeepEqual(row, want) || source.idx != 1 {
					t.Fatalf("RowMap() = %#v, %v; read %d rows", row, err, source.idx)
				}
			} else {
				rows, err := result.RowsMap()
				want := RowsMap{
					{
						"id":   "7",
						"name": "alice",
					},
					{
						"id":   "",
						"name": "bobby",
					},
				}
				if err != nil || !reflect.DeepEqual(rows, want) {
					t.Fatalf("RowsMap() = %#v, %v", rows, err)
				}
			}
			if result.Err() != nil || source.closed.Load() != 1 {
				t.Fatalf("Err() = %v, closes = %d", result.Err(), source.closed.Load())
			}
			if err := result.Close(); err != nil || source.closed.Load() != 1 {
				t.Fatalf("second Close() = %v, closes = %d", err, source.closed.Load())
			}
			if _, err := result.RowMap(); err == nil {
				t.Fatal("reusing consumed rows succeeded")
			}
		})
	}
}

type basicModelV2 struct {
	ID   int
	Name string
}

func TestSQLRowsV2EmptyAndSkippedResults(t *testing.T) {
	empty := func() *SQLRowsV2 {
		return queryTestRowsV2(t, &testRowsV2{cols: []string{"id", "name"}})
	}
	if row, err := empty().RowMap(); err != nil || row == nil || len(row) != 0 {
		t.Fatalf("empty RowMap() = %#v, %v", row, err)
	}
	if rows, err := empty().RowsMap(); err != nil || rows == nil || len(rows) != 0 {
		t.Fatalf("empty RowsMap() = %#v, %v", rows, err)
	}
	one := basicModelV2{ID: 99}
	if err := empty().Struct(&one); err != nil || one.ID != 99 {
		t.Fatalf("empty Struct() = %#v, %v", one, err)
	}
	lis := []basicModelV2{{ID: 99}}
	if err := empty().Struct(&lis); err != nil || lis == nil || len(lis) != 0 {
		t.Fatalf("empty Struct slice = %#v, %v", lis, err)
	}
	if row, err := (&SQLRowsV2{}).RowMap(); err != nil || row == nil {
		t.Fatalf("zero result RowMap() = %#v, %v", row, err)
	}
	table := newUnitTable("user", "id", "name").MustIn("id", []int{})
	if rows, err := table.RowsMapE(); err != nil || rows == nil || len(rows) != 0 {
		t.Fatalf("MustIn RowsMapE() = %#v, %v", rows, err)
	}
	if row, err := table.RowMapE(); err != nil || row == nil || len(row) != 0 {
		t.Fatalf("MustIn RowMapE() = %#v, %v", row, err)
	}
	lis = nil
	if err := table.StructContext(context.Background(), &lis); err != nil || lis == nil {
		t.Fatalf("MustIn StructContext() = %#v, %v", lis, err)
	}
	if err := table.StructContext(context.Background(), new([]*basicModelV2)); !errors.Is(err, ErrNotSupportType) {
		t.Fatalf("MustIn StructContext pointer slice error = %v", err)
	}
}

func TestSQLRowsV2ErrorsDiscardPartialResults(t *testing.T) {
	want := errors.New("driver failure")
	consumers := []struct {
		name string
		run  func(*testing.T, *SQLRowsV2) error
	}{
		{"RowMap", func(t *testing.T, rows *SQLRowsV2) error {
			row, err := rows.RowMap()
			if row != nil {
				t.Fatalf("failed RowMap returned %#v", row)
			}
			return err
		}},
		{"RowsMap", func(t *testing.T, rows *SQLRowsV2) error {
			lis, err := rows.RowsMap()
			if lis != nil {
				t.Fatalf("failed RowsMap returned %#v", lis)
			}
			return err
		}},
		{"Struct", func(t *testing.T, rows *SQLRowsV2) error {
			one := basicModelV2{ID: 99}
			err := rows.Struct(&one)
			if one != (basicModelV2{ID: 99}) {
				t.Fatalf("failed Struct changed target: %#v", one)
			}
			return err
		}},
		{"StructSlice", func(t *testing.T, rows *SQLRowsV2) error {
			lis := []basicModelV2{{ID: 99}}
			err := rows.Struct(&lis)
			if !reflect.DeepEqual(lis, []basicModelV2{{ID: 99}}) {
				t.Fatalf("failed Struct changed slice: %#v", lis)
			}
			return err
		}},
	}
	for _, consumer := range consumers {
		t.Run(consumer.name, func(t *testing.T) {
			if err := consumer.run(t, &SQLRowsV2{err: want}); !errors.Is(err, want) {
				t.Fatalf("query error = %v", err)
			}
			for _, failure := range []string{"next", "scan", "close", "columns"} {
				t.Run(failure, func(t *testing.T) {
					source := sampleTestRowsV2()
					switch failure {
					case "next":
						source.nextErr = want
					case "scan":
						source.values[0][0] = struct{}{}
					case "close":
						source.closeErr = want
					}
					rows := queryTestRowsV2(t, source)
					if failure == "columns" {
						_ = rows.rows.Close()
					}
					err := consumer.run(t, rows)
					if err == nil || rows.Err() == nil || source.closed.Load() != 1 {
						t.Fatalf("error = %v, Err() = %v, closes = %d", err, rows.Err(), source.closed.Load())
					}
					if (failure == "next" || failure == "close") && !errors.Is(err, want) {
						t.Fatalf("lost driver error: %v", err)
					}
				})
			}
			if consumer.name == "RowsMap" || consumer.name == "StructSlice" {
				source := sampleTestRowsV2()
				source.nextErr, source.failAt = want, 1
				if err := consumer.run(t, queryTestRowsV2(t, source)); !errors.Is(err, want) {
					t.Fatalf("late next error = %v", err)
				}
			}
		})
	}
	source := sampleTestRowsV2()
	source.values[0][0] = []byte("bad-int")
	source.closeErr = want
	err := queryTestRowsV2(t, source).Struct(&basicModelV2{})
	if !errors.Is(err, want) || !errors.Is(err, strconv.ErrSyntax) {
		t.Fatalf("combined scan/close error = %v", err)
	}
}

type EmbeddedV2 struct{ ID int }
type textValueV2 string

func (s *textValueV2) UnmarshalText(raw []byte) error {
	*s = textValueV2("text:" + string(raw))
	return nil
}

type scannerValueV2 struct{ raw []byte }

func (s *scannerValueV2) Scan(src any) error {
	if src == nil {
		s.raw = nil
		return nil
	}
	s.raw = src.([]byte)
	return nil
}

type richModelV2 struct {
	*EmbeddedV2
	Name    string `mx:"alias" json:"ignored_name"`
	Age     int8   `json:"age,omitempty"`
	Uint    uint16
	Float   float32
	Flag    bool
	Ptr     *int
	Empty   int
	Bytes   []byte
	Payload struct{ OK bool }
	List    []int
	Dict    map[string]int
	When    time.Time
	Null    sql.NullString
	NullAt  sql.NullTime
	Text    textValueV2
	Custom  scannerValueV2
	Ignored string `mx:"-"`
	Calls   int    `mx:"-"`
}

func (m *richModelV2) AfterFind() error {
	m.Calls++
	return nil
}

func TestSQLRowsV2StructMappingAndOwnedValues(t *testing.T) {
	newRows := func() *testRowsV2 {
		return &testRowsV2{
			cols: []string{"id", "alias", "age", "uint", "float", "flag", "ptr", "empty", "bytes", "payload", "list", "dict", "when", "null", "null_at", "text", "custom", "ignored", "unknown"},
			values: [][]driver.Value{{
				[]byte("7"), []byte("alice"), []byte(" 12 "), []byte("65535"), []byte("1.25"), []byte("1"), []byte("9"), nil,
				[]byte("bytes"), []byte(`{"OK":true}`), []byte(`[1,2]`), []byte(`{"x":3}`), []byte("2026-11-11 12:13:14"),
				[]byte("nullable"), []byte("2026-11-11"), []byte("abc"), []byte("custom"), []byte("skip"), []byte("unknown"),
			}},
		}
	}
	one := richModelV2{Ignored: "old"}
	if err := queryTestRowsV2(t, newRows()).Struct(&one); err != nil {
		t.Fatal(err)
	}
	if one.EmbeddedV2 == nil || one.ID != 7 || one.Name != "alice" || one.Age != 12 || one.Uint != 65535 || one.Float != 1.25 || !one.Flag || one.Ptr == nil || *one.Ptr != 9 || one.Empty != 0 {
		t.Fatalf("primitive fields = %#v", one)
	}
	if string(one.Bytes) != "bytes" || !one.Payload.OK || !reflect.DeepEqual(one.List, []int{1, 2}) || one.Dict["x"] != 3 || one.When.Format(time.DateTime) != "2026-11-11 12:13:14" || !one.Null.Valid || one.Null.String != "nullable" || !one.NullAt.Valid || one.Text != "text:abc" || string(one.Custom.raw) != "custom" || one.Ignored != "" || one.Calls != 1 {
		t.Fatalf("complex fields = %#v", one)
	}
	type models []richModelV2
	var many models
	if err := queryTestRowsV2(t, newRows()).Struct(&many); err != nil || !reflect.DeepEqual(many, models{one}) {
		t.Fatalf("named slice = %#v, %v", many, err)
	}
	var list []basicModelV2
	if err := queryTestRowsV2(t, sampleTestRowsV2()).Struct(&list); err != nil || !reflect.DeepEqual(list, []basicModelV2{{ID: 7, Name: "alice"}, {Name: "bobby"}}) {
		t.Fatalf("reused buffers in struct slice = %#v, %v", list, err)
	}
	reversed := &testRowsV2{cols: []string{"name", "id"}, values: [][]driver.Value{{[]byte("carol"), []byte("8")}}}
	if err := queryTestRowsV2(t, reversed).Struct(&list); err != nil || !reflect.DeepEqual(list, []basicModelV2{{ID: 8, Name: "carol"}}) {
		t.Fatalf("reordered columns = %#v, %v", list, err)
	}
	aliasRows := &testRowsV2{cols: []string{"id", "id"}, values: [][]driver.Value{{[]byte("1"), []byte("2")}}}
	var duplicate basicModelV2
	if err := queryTestRowsV2(t, aliasRows).Struct(&duplicate); err != nil || duplicate.ID != 2 {
		t.Fatalf("duplicate columns = %#v, %v", duplicate, err)
	}
}

var errHookV2 = errors.New("after find failure")

type hookModelV2 struct{ ID int }

func (*hookModelV2) AfterFind() error { return errHookV2 }

func TestSQLRowsV2StructValidationAndConversionErrors(t *testing.T) {
	original := &basicModelV2{ID: 99}
	pointers := []*basicModelV2{original}
	for _, tt := range []struct {
		dst  any
		want error
	}{
		{nil, ErrMustBeAddr},
		{basicModelV2{}, ErrMustBeAddr},
		{(*basicModelV2)(nil), ErrMustBeAddr},
		{new(int), ErrNotSupportType},
		{new([]int), ErrNotSupportType},
		{new(*basicModelV2), ErrNotSupportType},
		{&pointers, ErrNotSupportType},
	} {
		source := sampleTestRowsV2()
		result := queryTestRowsV2(t, source)
		if err := result.Struct(tt.dst); !errors.Is(err, tt.want) || !errors.Is(result.Err(), tt.want) || source.closed.Load() != 1 {
			t.Fatalf("Struct(%T) = %v, Err = %v, want %v, closes = %d", tt.dst, err, result.Err(), tt.want, source.closed.Load())
		}
	}
	if len(pointers) != 1 || pointers[0] != original || original.ID != 99 {
		t.Fatalf("rejected pointer slice changed: %#v", pointers)
	}
	for _, bad := range []struct {
		col string
		val string
	}{
		{"id", "bad"}, {"age", "128"}, {"uint", "-1"}, {"float", "bad"}, {"flag", "bad"}, {"payload", "{"},
	} {
		t.Run(bad.col, func(t *testing.T) {
			rows := &testRowsV2{cols: []string{bad.col}, values: [][]driver.Value{{[]byte(bad.val)}}}
			err := queryTestRowsV2(t, rows).Struct(&richModelV2{})
			if err == nil || !strings.Contains(err.Error(), bad.col) {
				t.Fatalf("conversion error = %v", err)
			}
		})
	}
	one := hookModelV2{ID: 99}
	if err := queryTestRowsV2(t, sampleTestRowsV2()).Struct(&one); !errors.Is(err, errHookV2) || one.ID != 99 {
		t.Fatalf("hook failure = %#v, %v", one, err)
	}
	lis := []basicModelV2{{ID: 99}}
	source := sampleTestRowsV2()
	source.values[1][0] = []byte("bad")
	err := queryTestRowsV2(t, source).Struct(&lis)
	if !errors.Is(err, strconv.ErrSyntax) || !reflect.DeepEqual(lis, []basicModelV2{{ID: 99}}) {
		t.Fatalf("late conversion = %#v, %v", lis, err)
	}
}

func TestSQLRowsV2ContextPropagationAndCancellation(t *testing.T) {
	type contextKey struct{}
	ctx := context.WithValue(context.Background(), contextKey{}, "request")
	var queries []string
	db := newTestDBV2(t, func(got context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
		if got.Value(contextKey{}) != "request" || len(args) != 1 || args[0].Value != int64(7) {
			t.Errorf("context/arguments not propagated: %#v", args)
		}
		queries = append(queries, query)
		return sampleTestRowsV2(), nil
	})
	table := db.Table("user").WhereID(7)
	if row, err := table.RowMapContext(ctx); err != nil || row.Int("id") != 7 {
		t.Fatalf("RowMapContext() = %#v, %v", row, err)
	}
	if rows, err := table.RowsMapContext(ctx); err != nil || len(rows) != 2 {
		t.Fatalf("RowsMapContext() = %#v, %v", rows, err)
	}
	var lis []basicModelV2
	if err := table.StructContext(ctx, &lis); err != nil || len(lis) != 2 {
		t.Fatalf("StructContext() = %#v, %v", lis, err)
	}
	if len(queries) != 3 || queries[0] != queries[1] || queries[1] != queries[2] {
		t.Fatalf("query parse changed across reads: %#v", queries)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := table.RowMapContext(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled RowMapContext = %v", err)
	}
	if _, err := table.RowsMapContext(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled RowsMapContext = %v", err)
	}
	if err := table.StructContext(canceled, &lis); !errors.Is(err, context.Canceled) || len(queries) != 3 {
		t.Fatalf("pre-canceled StructContext = %v, queries = %d", err, len(queries))
	}
	blocked := newTestDBV2(t, func(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Rows, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	timeout, stop := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer stop()
	result := blocked.QueryContext(timeout, "SELECT blocked")
	if _, err := result.RowMap(); !errors.Is(err, context.DeadlineExceeded) || !errors.Is(result.Err(), context.DeadlineExceeded) {
		t.Fatalf("query timeout = %v, Err() = %v", err, result.Err())
	}
	for _, asStruct := range []bool{false, true} {
		reading, cancelRead := context.WithCancel(context.Background())
		source := sampleTestRowsV2()
		source.failAt, source.nextErr = 1, context.Canceled
		source.wait = func() {
			cancelRead()
			<-reading.Done()
		}
		streamDB := newTestDBV2(t, func(context.Context, string, []driver.NamedValue) (driver.Rows, error) { return source, nil })
		result := streamDB.QueryContext(reading, "SELECT streaming")
		var err error
		if asStruct {
			var target []basicModelV2
			err = result.Struct(&target)
			if target != nil {
				t.Fatalf("canceled struct returned partial rows: %#v", target)
			}
		} else {
			_, err = result.RowsMap()
		}
		cancelRead()
		if !errors.Is(err, context.Canceled) || source.closed.Load() != 1 {
			t.Fatalf("reading cancellation = %v, closes = %d", err, source.closed.Load())
		}
	}
}

func TestSQLRowsV2UsesDriverColumnNamesAndTimes(t *testing.T) {
	raw, err := sql.Open(dmRowsDriverName, "")
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	db := &DataBase{db: raw, Driver: "dm"}
	createdAt := time.Date(2026, 5, 14, 8, 9, 10, 0, time.Local)
	birthday := time.Date(2026, 5, 14, 0, 0, 0, 0, time.Local)
	want := RowMap{
		"ID":         "7",
		"CREATED_AT": createdAt.Format(time.RFC3339Nano),
		"BIRTHDAY":   birthday.Format(time.RFC3339Nano),
		"NAME":       "alice",
		"EMPTY_AT":   "",
	}
	row, err := db.QueryV2("SELECT dm").RowMap()
	if err != nil || !reflect.DeepEqual(row, want) {
		t.Fatalf("RowMap() = %#v, %v, want %#v", row, err, want)
	}
	rows, err := db.QueryV2("SELECT dm").RowsMap()
	if err != nil || !reflect.DeepEqual(rows, RowsMap{want}) {
		t.Fatalf("RowsMap() = %#v, %v, want one row %#v", rows, err, want)
	}
	var one struct {
		ID        int          `mx:"ID"`
		CreatedAt string       `mx:"CREATED_AT"`
		Birthday  time.Time    `mx:"BIRTHDAY"`
		EmptyAt   sql.NullTime `mx:"EMPTY_AT"`
	}
	if err := db.QueryV2("SELECT dm").Struct(&one); err != nil || one.ID != 7 || one.CreatedAt != want["CREATED_AT"] || one.Birthday != birthday || one.EmptyAt.Valid {
		t.Fatalf("Struct() = %#v, %v", one, err)
	}
}

func TestSQLRowsV2AndLegacyEntryPoints(t *testing.T) {
	unitDB := newTestDBV2(t, func(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
		return sampleTestRowsV2(), nil
	})
	table := unitDB.Table("user")
	if row, err := table.QueryV2("SELECT stub").RowMap(); err != nil || row.Int("id") != 7 {
		t.Fatalf("Table.QueryV2() = %#v, %v", row, err)
	}
	if row, err := table.RowMapE(); err != nil || row.Int("id") != 7 {
		t.Fatalf("RowMapE() = %#v, %v", row, err)
	}
	if rows, err := table.RowsMapE(); err != nil || len(rows) != 2 {
		t.Fatalf("RowsMapE() = %#v, %v", rows, err)
	}
	var err error
	output := captureStdout(t, func() {
		_, err = table.QueryContext(WithDebug(t.Context()), "SELECT ?", 7).RowMap()
	})
	if err != nil || !strings.Contains(output, "SELECT 7") {
		t.Fatalf("table debug = %q, %v", output, err)
	}
	var legacy *SQLRows = unitDB.Query("SELECT stub")
	if row := legacy.RowMap(); row.Int("id") != 7 {
		t.Fatalf("legacy Query() = %#v", row)
	}
}

func TestSQLRowsV2ConcurrentTypeCache(t *testing.T) {
	db := newTestDBV2(t, func(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
		return sampleTestRowsV2(), nil
	})
	type concurrentModel struct {
		ID   int
		Name string
	}
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			var lis []concurrentModel
			if err := db.QueryV2("SELECT stub").Struct(&lis); err != nil || len(lis) != 2 || lis[0].Name != "alice" {
				t.Errorf("concurrent Struct() = %#v, %v", lis, err)
			}
		})
	}
	wg.Wait()
}

func TestSQLRowsV2NullAndEmptyStructValues(t *testing.T) {
	for _, raw := range []driver.Value{nil, []byte{}, []byte(" ")} {
		source := &testRowsV2{
			cols:   []string{"id", "name", "null", "ptr"},
			values: [][]driver.Value{{raw, raw, raw, raw}},
		}
		var model struct {
			ID   int
			Name string
			Null sql.NullString
			Ptr  *int
		}
		if err := queryTestRowsV2(t, source).Struct(&model); err != nil {
			t.Fatal(err)
		}
		if model.ID != 0 || model.Null.Valid != (raw != nil) || (model.Ptr != nil) != (raw != nil) {
			t.Fatalf("nullable value %v = %#v", raw, model)
		}
	}
}

type loggerV2 struct {
	queries []LogSqlData
	errors  []LogSqlData
}

func (l *loggerV2) LogSql(data LogSqlData) { l.queries = append(l.queries, data) }
func (l *loggerV2) ErrSql(data LogSqlData) { l.errors = append(l.errors, data) }

func TestSQLRowsV2QueryErrorsLoggingAndUnusedClose(t *testing.T) {
	want := errors.New("query failed")
	source := sampleTestRowsV2()
	db := newTestDBV2(t, func(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
		if query == "SELECT failure" {
			return nil, want
		}
		return source, nil
	})
	log := &loggerV2{}
	db.log = log
	failed := db.QueryV2("SELECT failure")
	if !errors.Is(failed.Err(), want) {
		t.Fatalf("query Err() = %v", failed.Err())
	}
	if row, err := failed.RowMap(); row != nil || !errors.Is(err, want) {
		t.Fatalf("query RowMap() = %#v, %v", row, err)
	}
	unused := db.QueryContext(context.Background(), "SELECT ?", 7)
	if err := unused.Close(); err != nil || unused.Err() != nil || source.idx != 0 || source.closed.Load() != 1 {
		t.Fatalf("unused close = %v, Err() = %v, reads = %d, closes = %d", err, unused.Err(), source.idx, source.closed.Load())
	}
	if _, err := unused.RowsMap(); err == nil {
		t.Fatal("reading manually closed result succeeded")
	}
	if len(log.queries) != 2 || len(log.errors) != 1 || log.queries[1].Sql != "SELECT 7" || log.queries[1].Way != QueryWay || !errors.Is(log.errors[0].Err, want) {
		t.Fatalf("query logs = %#v, errors = %#v", log.queries, log.errors)
	}
}

type recursivePointerV2 *recursivePointerV2
type recursiveFirstV2 *recursiveSecondV2
type recursiveSecondV2 *recursiveFirstV2

func TestSQLRowsV2RecursivePointerFields(t *testing.T) {
	targets := []any{
		&struct {
			ID   int
			Loop recursivePointerV2
		}{ID: 99},
		&struct {
			ID   int
			Loop recursiveFirstV2
		}{ID: 99},
	}
	for _, target := range targets {
		source := &testRowsV2{cols: []string{"id"}, values: [][]driver.Value{{[]byte("7")}}}
		if err := queryTestRowsV2(t, source).Struct(target); err != nil {
			t.Fatalf("unselected recursive field: %v", err)
		}
		value := reflect.ValueOf(target).Elem()
		if value.FieldByName("ID").Int() != 7 || !value.FieldByName("Loop").IsNil() || source.closed.Load() != 1 {
			t.Fatalf("unselected recursive field result: %#v", target)
		}
		source = &testRowsV2{cols: []string{"id", "loop"}, values: [][]driver.Value{{[]byte("8"), []byte("1")}}}
		err := queryTestRowsV2(t, source).Struct(target)
		if !errors.Is(err, ErrNotSupportType) || !strings.Contains(err.Error(), "Loop") || value.FieldByName("ID").Int() != 7 || source.closed.Load() != 1 {
			t.Fatalf("selected recursive field: %#v, %v", target, err)
		}
		source = &testRowsV2{cols: []string{"loop"}, values: [][]driver.Value{{nil}}}
		if err := queryTestRowsV2(t, source).Struct(target); err != nil || !value.FieldByName("Loop").IsNil() {
			t.Fatalf("NULL recursive pointer: %#v, %v", target, err)
		}
	}
}

func TestSQLRowsV2PreservesNativeTimes(t *testing.T) {
	type timeModel struct {
		Text    string              `mx:"stamp"`
		Stamp   time.Time           `mx:"stamp"`
		Pointer *time.Time          `mx:"stamp"`
		Null    sql.NullTime        `mx:"stamp"`
		Generic sql.Null[time.Time] `mx:"stamp"`
	}
	for _, zone := range []*time.Location{time.UTC, time.FixedZone("UTC+0530", 330*60)} {
		for _, want := range []time.Time{
			time.Date(2026, 11, 11, 0, 0, 0, 0, zone),
			time.Date(2026, 11, 11, 12, 13, 14, 123456789, zone),
		} {
			t.Run(want.Format(time.RFC3339Nano), func(t *testing.T) {
				db := newTestDBV2(t, func(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
					return &testRowsV2{cols: []string{"stamp"}, values: [][]driver.Value{{want}}}, nil
				})
				var got timeModel
				if err := db.QueryV2("SELECT stamp").Struct(&got); err != nil {
					t.Fatal(err)
				}
				if got.Stamp != want || got.Pointer == nil || *got.Pointer != want || !got.Null.Valid || got.Null.Time != want || !got.Generic.Valid || got.Generic.V != want {
					t.Fatalf("native time changed: %#v, want %s", got, want.Format(time.RFC3339Nano))
				}
				row, err := db.QueryV2("SELECT stamp").RowMap()
				if err != nil || got.Text != want.Format(time.RFC3339Nano) || row["stamp"] != got.Text {
					t.Fatalf("time text changed: struct=%q, map=%#v, %v", got.Text, row, err)
				}
				var onlyTime struct{ Stamp time.Time }
				if err := db.QueryV2("SELECT stamp").Struct(&onlyTime); err != nil || onlyTime.Stamp != want {
					t.Fatalf("time-only result = %#v, %v", onlyTime, err)
				}
			})
		}
	}
	source := &testRowsV2{cols: []string{"stamp"}, values: [][]driver.Value{{nil}}}
	var empty timeModel
	if err := queryTestRowsV2(t, source).Struct(&empty); err != nil || !empty.Stamp.IsZero() || empty.Pointer != nil || empty.Null.Valid || empty.Generic.Valid || empty.Text != "" {
		t.Fatalf("NULL time = %#v, %v", empty, err)
	}
}

func TestSQLRowsV2TextTimesAndNulls(t *testing.T) {
	type timeModel struct {
		Stamp   time.Time    `mx:"stamp"`
		Pointer *time.Time   `mx:"stamp"`
		Null    sql.NullTime `mx:"stamp"`
	}
	want := time.Date(2026, 11, 11, 12, 13, 14, 123456789, time.Local)
	for _, test := range []struct {
		name  string
		value driver.Value
		want  time.Time
		valid bool
	}{
		{name: "null"},
		{name: "nil bytes", value: []byte(nil)},
		{name: "empty bytes", value: []byte{}, valid: true},
		{name: "empty string", value: "", valid: true},
		{name: "zero date", value: []byte("0000-00-00 00:00:00"), valid: true},
		{name: "bytes", value: []byte("2026-11-11 12:13:14.123456789"), want: want, valid: true},
		{name: "string", value: "2026-11-11 12:13:14.123456789", want: want, valid: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			source := &testRowsV2{cols: []string{"stamp"}, values: [][]driver.Value{{test.value}}}
			var got timeModel
			if err := queryTestRowsV2(t, source).Struct(&got); err != nil {
				t.Fatal(err)
			}
			if !got.Stamp.Equal(test.want) || !got.Null.Time.Equal(test.want) || got.Null.Valid != test.valid {
				t.Fatalf("text time = %#v, want %v, valid=%t", got, test.want, test.valid)
			}
			if (got.Pointer != nil) != test.valid || (got.Pointer != nil && !got.Pointer.Equal(test.want)) || source.closed.Load() != 1 {
				t.Fatalf("time pointer = %v, closes = %d", got.Pointer, source.closed.Load())
			}
		})
	}
	got := timeModel{Stamp: want}
	source := &testRowsV2{cols: []string{"stamp"}, values: [][]driver.Value{{"invalid-time"}}}
	err := queryTestRowsV2(t, source).Struct(&got)
	var parseError *time.ParseError
	if !errors.As(err, &parseError) || !strings.Contains(err.Error(), "Stamp") || got.Stamp != want || source.closed.Load() != 1 {
		t.Fatalf("time conversion error = %v, target = %#v, closes = %d", err, got, source.closed.Load())
	}
}

type nativeValueScannerV2 struct{ Value any }

func (s *nativeValueScannerV2) Scan(value any) error {
	s.Value = value
	return nil
}

var errNativeScannerV2 = errors.New("native scanner failed")

type nativeErrorScannerV2 struct{}

func (*nativeErrorScannerV2) Scan(any) error { return errNativeScannerV2 }

func TestSQLRowsV2ScannersReceiveNativeValues(t *testing.T) {
	wantTime := time.Date(2026, 11, 11, 12, 13, 14, 123456789, time.UTC)
	for _, want := range []driver.Value{nil, []byte("bytes"), "text", int64(7), uint64(1<<64 - 1), float32(1.25), float64(1.25), true, wantTime} {
		source := &testRowsV2{cols: []string{"value"}, values: [][]driver.Value{{want}}}
		var got struct {
			Value   nativeValueScannerV2  `mx:"value"`
			Pointer *nativeValueScannerV2 `mx:"value"`
			Text    string                `mx:"value"`
		}
		if err := queryTestRowsV2(t, source).Struct(&got); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got.Value.Value, want) || source.closed.Load() != 1 {
			t.Fatalf("Scanner received %T(%v), want %T(%v)", got.Value.Value, got.Value.Value, want, want)
		}
		if want == nil {
			if got.Pointer != nil || got.Text != "" {
				t.Fatalf("NULL Scanner fields = %#v", got)
			}
		} else {
			if got.Pointer == nil || !reflect.DeepEqual(got.Pointer.Value, want) {
				t.Fatalf("pointer Scanner result = %#v", got.Pointer)
			}
			text := String(want)
			if stamp, ok := want.(time.Time); ok {
				text = stamp.Format(time.RFC3339Nano)
			}
			if got.Text != text {
				t.Fatalf("shared text = %q, want %q", got.Text, text)
			}
		}
	}
	var target struct{ Value nativeErrorScannerV2 }
	source := &testRowsV2{cols: []string{"value"}, values: [][]driver.Value{{int64(7)}}}
	err := queryTestRowsV2(t, source).Struct(&target)
	if !errors.Is(err, errNativeScannerV2) || !strings.Contains(err.Error(), "Value") || source.closed.Load() != 1 {
		t.Fatalf("Scanner error = %v, closes = %d", err, source.closed.Load())
	}
}

func TestSQLRowsV2ScannerBytesSurviveLaterRows(t *testing.T) {
	// 首行预留足够长度，确保后续文本转换会触发已有缓冲的复用。
	first := strings.Repeat("original", 8)
	stamp := time.Date(2026, 11, 11, 12, 13, 14, 123456789, time.UTC)
	for _, test := range []struct {
		name string
		next driver.Value
		text string
	}{
		{"string", "changed!", "changed!"},
		{"time", stamp, "2026-11-11T12:13:14.123456789Z"},
		{"integer", int64(42), "42"},
		{"unsigned integer", uint64(1<<64 - 1), "18446744073709551615"},
		{"float32", float32(1.25), "1.25"},
		{"float", float64(1.25), "1.25"},
		{"boolean", true, "true"},
		{"bytes", []byte("changed!"), "changed!"},
		{"empty bytes", []byte{}, ""},
		{"empty string", "", ""},
		{"null", nil, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			source := &testRowsV2{
				cols:   []string{"value"},
				values: [][]driver.Value{{[]byte(first)}, {test.next}, {[]byte("last")}},
			}
			var got []struct {
				Value nativeValueScannerV2 `mx:"value"`
				Text  string               `mx:"value"`
			}
			if err := queryTestRowsV2(t, source).Struct(&got); err != nil {
				t.Fatal(err)
			}
			if len(got) != len(source.values) || source.closed.Load() != 1 {
				t.Fatalf("rows = %d, closes = %d", len(got), source.closed.Load())
			}
			wantText := []string{first, test.text, "last"}
			for i, row := range got {
				if !reflect.DeepEqual(row.Value.Value, source.values[i][0]) || row.Text != wantText[i] {
					t.Fatalf("row %d changed after later rows and Close: scanner=%T(%v), text=%q; want scanner=%T(%v), text=%q",
						i, row.Value.Value, row.Value.Value, row.Text, source.values[i][0], source.values[i][0], wantText[i])
				}
			}
		})
	}
}

func TestSQLRowsV2IntegersMatchLegacyConversions(t *testing.T) {
	values := []driver.Value{
		nil, []byte(nil), []byte{}, []byte("  +127  "), []byte("-1"), []byte("128"), "18446744073709551615", "bad",
		int64(-1 << 63), int64(-129), int64(-128), int64(127), int64(128), int64(1<<63 - 1),
		uint64(0), uint64(255), uint64(256), uint64(1 << 63), uint64(1<<64 - 1),
		float32(1), float32(1.25), float64(1), float64(1.25), true, time.Date(2026, 11, 11, 0, 0, 0, 0, time.UTC),
	}
	for _, driverName := range []string{"", "mysql", "postgres", "sqlserver", "db2"} {
		for _, initial := range []any{int(7), int8(7), int16(7), int32(7), int64(7), uint(7), uint8(7), uint16(7), uint32(7), uint64(7), uintptr(7)} {
			t.Run(driverName+"/"+reflect.TypeOf(initial).String(), func(t *testing.T) {
				model := reflect.StructOf([]reflect.StructField{{Name: "Value", Type: reflect.TypeOf(initial)}})
				for _, value := range values {
					database := newTestDBV2(t, func(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
						return &testRowsV2{cols: []string{"value"}, values: [][]driver.Value{{value}}}, nil
					})
					database.Driver = driverName
					old, current := reflect.New(model), reflect.New(model)
					old.Elem().Field(0).Set(reflect.ValueOf(initial))
					current.Elem().Field(0).Set(reflect.ValueOf(initial))
					oldErr := database.Query("SELECT value").ToStruct(old.Interface())
					err := database.QueryV2("SELECT value").Struct(current.Interface())
					if (oldErr == nil) != (err == nil) || !reflect.DeepEqual(old.Interface(), current.Interface()) {
						t.Fatalf("%T(%v): old=%v (%v), V2=%v (%v)", value, value, old.Elem(), oldErr, current.Elem(), err)
					}
					if err != nil {
						var oldNumber, number *strconv.NumError
						if !errors.As(oldErr, &oldNumber) || !errors.As(err, &number) ||
							oldNumber.Func != number.Func || oldNumber.Num != number.Num ||
							!errors.Is(number.Err, oldNumber.Err) || !strings.Contains(err.Error(), "Value (value)") {
							t.Fatalf("%T(%v): incompatible errors: old=%v, V2=%v", value, value, oldErr, err)
						}
					}
				}
			})
		}
	}
}

type integerTextV2 int

func TestSQLRowsV2IntegerFallbackPreservesErrorOrderAndValues(t *testing.T) {
	source := &testRowsV2{
		cols:   []string{"first", "number"},
		values: [][]driver.Value{{int64(7), "bad"}},
	}
	var ordered struct {
		First  nativeErrorScannerV2
		Number int
	}
	if err := queryTestRowsV2(t, source).Struct(&ordered); !errors.Is(err, errNativeScannerV2) || errors.Is(err, strconv.ErrSyntax) {
		t.Fatalf("integer parsing changed field error order: %v", err)
	}
	source = &testRowsV2{
		cols: []string{"value"},
		values: [][]driver.Value{
			{nil}, {int64(7)}, {[]byte("8")}, {int64(9)}, {nil}, {"10"}, {int64(-1)},
		},
	}
	var changing []struct{ Value int }
	if err := queryTestRowsV2(t, source).Struct(&changing); err != nil {
		t.Fatal(err)
	}
	for i, want := range []int{0, 7, 8, 9, 0, 10, -1} {
		if changing[i].Value != want {
			t.Fatalf("driver value type change at row %d: %d, want %d", i, changing[i].Value, want)
		}
	}
}

func (n *integerTextV2) UnmarshalText(raw []byte) error {
	value, err := strconv.Atoi(string(raw))
	*n = integerTextV2(value + 100)
	return err
}

type retainingBytesTextV2 []byte

func (v *retainingBytesTextV2) UnmarshalText(raw []byte) error {
	*v = raw
	return nil
}

func TestSQLRowsV2SpecializedFieldsPreserveCustomDecoders(t *testing.T) {
	type bytesAlias []byte
	source := &testRowsV2{
		cols: []string{"value", "bytes"},
		values: [][]driver.Value{
			{int64(7), []byte("original")}, {int64(8), []byte("replaced")}, {nil, nil}, {int64(0), []byte{}},
		},
	}
	var got []struct {
		Value integerTextV2
		Bytes []byte
		Alias bytesAlias           `mx:"bytes"`
		Text  retainingBytesTextV2 `mx:"bytes"`
	}
	if err := queryTestRowsV2(t, source).Struct(&got); err != nil {
		t.Fatal(err)
	}
	for i, want := range []string{"original", "replaced", "", ""} {
		if string(got[i].Bytes) != want || string(got[i].Alias) != want || string(got[i].Text) != want {
			t.Fatalf("row %d changed after later rows or Close: %#v", i, got[i])
		}
	}
	if got[0].Value != 107 || got[1].Value != 108 || got[2].Value != 0 || got[3].Value != 100 || got[2].Bytes != nil || got[3].Bytes != nil {
		t.Fatalf("decoder or NULL/empty byte semantics changed: %#v", got)
	}
}

func TestSQLRowsV2ResultCapacityIgnoresLimit(t *testing.T) {
	database := newTestDBV2(t, func(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
		return sampleTestRowsV2(), nil
	})
	table := database.Table("user")
	limited := table.Limit(1 << 20)

	baseMaps, err := table.RowsMapE()
	if err != nil {
		t.Fatal(err)
	}
	maps, err := limited.RowsMapE()
	if err != nil || len(maps) != 2 || cap(maps) != cap(baseMaps) {
		t.Errorf("RowsMapE: len=%d, cap=%d, want cap=%d, err=%v", len(maps), cap(maps), cap(baseMaps), err)
	}

	type model struct{ ID int }
	var baseRows, rows []model
	if err := table.StructContext(t.Context(), &baseRows); err != nil {
		t.Fatal(err)
	}
	if err := limited.StructContext(t.Context(), &rows); err != nil || len(rows) != 2 || cap(rows) != cap(baseRows) {
		t.Errorf("StructContext: len=%d, cap=%d, want cap=%d, err=%v", len(rows), cap(rows), cap(baseRows), err)
	}
}

func TestSQLRowsV2StructSliceOnErrorAndEmptyResult(t *testing.T) {
	type model struct{ ID int }
	backing := []model{{ID: 91}, {ID: 92}, {ID: 93}}
	target := backing[:1]
	result := queryTestRowsV2(t, &testRowsV2{cols: []string{"id"}, values: [][]driver.Value{{int64(7)}, {"bad"}}})
	if err := result.Struct(&target); !errors.Is(err, strconv.ErrSyntax) || !reflect.DeepEqual(backing, []model{{ID: 91}, {ID: 92}, {ID: 93}}) || len(target) != 1 {
		t.Fatalf("failed read modified caller backing storage: %#v, %v", backing, err)
	}
	result = queryTestRowsV2(t, &testRowsV2{cols: []string{"id"}})
	if err := result.Struct(&target); err != nil || target == nil || len(target) != 0 || cap(target) != 0 {
		t.Fatalf("empty read unnecessarily reserved capacity: %#v, %v", target, err)
	}
}
