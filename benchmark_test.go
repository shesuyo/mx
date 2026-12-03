package mx

import (
	"context"
	"database/sql"
	"database/sql/driver"
	_ "embed"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

var (
	benchmarkStringSink string
	benchmarkBytesSink  []byte
	benchmarkIntSink    int
	benchmarkAnySink    any
)

func BenchmarkGetFullSQL(b *testing.B) {
	for _, n := range []int{1, 128} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			query := "SELECT id FROM t WHERE id IN (" + strings.Repeat("?,", n-1) + "?)"
			args := make([]any, n)
			for i := range args {
				args[i] = 1000 + i
			}
			b.ReportAllocs()
			for b.Loop() {
				benchmarkStringSink = GetFullSQL(query, args...)
			}
		})
	}
}

// go test -run=^$ -bench "^(BenchmarkReflectFunc|BenchmarkAssertionFunc)$" -benchmem -count=5
// goos: windows
// goarch: amd64
// pkg: github.com/shesuyo/mx
// cpu: 13th Gen Intel(R) Core(TM) i7-13700K
// BenchmarkReflectFunc-24          4350504               281.6 ns/op           136 B/op          5 allocs/op
// BenchmarkReflectFunc-24          4272934               281.9 ns/op           136 B/op          5 allocs/op
// BenchmarkReflectFunc-24          4390539               278.7 ns/op           136 B/op          5 allocs/op
// BenchmarkReflectFunc-24          4406395               275.7 ns/op           136 B/op          5 allocs/op
// BenchmarkReflectFunc-24          4313017               278.6 ns/op           136 B/op          5 allocs/op
// BenchmarkAssertionFunc-24     1000000000                 0.8620 ns/op          0 B/op          0 allocs/op
// BenchmarkAssertionFunc-24     1000000000                 0.8652 ns/op          0 B/op          0 allocs/op
// BenchmarkAssertionFunc-24     1000000000                 0.8759 ns/op          0 B/op          0 allocs/op
// BenchmarkAssertionFunc-24     1000000000                 0.8607 ns/op          0 B/op          0 allocs/op
// BenchmarkAssertionFunc-24     1000000000                 0.8632 ns/op          0 B/op          0 allocs/op
// avg: reflect 279.3 ns/op, assertion 0.8654 ns/op
// PASS
// ok      github.com/shesuyo/mx   11.051s

func BenchmarkReflectFunc(b *testing.B) {
	u := reflect.ValueOf(&User{})

	for b.Loop() {
		if af := u.MethodByName(AfterFind); af.IsValid() {
			af.Call(nil)
		}
	}
}

func BenchmarkAssertionFunc(b *testing.B) {
	var u any = &User{}

	for b.Loop() {
		if af, ok := u.(AfterFinder); ok {
			af.AfterFind()
		}
	}
}

// go test -benchmem -bench "^(BenchmarkMapGet)|(BenchmarkSliceGet.{1,2})$"
// goos: windows
// goarch: amd64
// pkg: github.com/shesuyo/mx
// BenchmarkMapGet-16              100000000               11.1 ns/op             0 B/op          0 allocs/op
// BenchmarkSliceGet0-16           2000000000               0.84 ns/op            0 B/op          0 allocs/op
// BenchmarkSliceGet10-16          300000000                5.05 ns/op            0 B/op          0 allocs/op
// BenchmarkSliceGet19-16          100000000               11.8 ns/op             0 B/op          0 allocs/op
// PASS
// ok      github.com/shesuyo/mx   6.167s

func BenchmarkMapGet(b *testing.B) {
	m := make(map[string]Columns)
	for i := range 20 {
		m["field"+strconv.Itoa(i)] = Columns{}
	}

	for b.Loop() {
		_ = m["field19"]
	}
}

type KeyWithColumns struct {
	key  string
	cols Columns
}

func BenchmarkSliceGet0(b *testing.B) {
	m := []KeyWithColumns{}
	for i := range 20 {
		m = append(m, KeyWithColumns{key: "field" + strconv.Itoa(i), cols: Columns{}})
	}

	for b.Loop() {
		for j := range 20 {
			if m[j].key == "field0" {
				break
			}
		}
	}
}

func BenchmarkSliceGet10(b *testing.B) {
	m := []KeyWithColumns{}
	for i := range 20 {
		m = append(m, KeyWithColumns{key: "field" + strconv.Itoa(i), cols: Columns{}})
	}
	for b.Loop() {
		for j := range 20 {
			if m[j].key == "field10" {
				break
			}
		}
	}
}
func BenchmarkSliceGet19(b *testing.B) {
	m := []KeyWithColumns{}
	for i := range 20 {
		m = append(m, KeyWithColumns{key: "field" + strconv.Itoa(i), cols: Columns{}})
	}
	for b.Loop() {
		for j := range 20 {
			if m[j].key == "field19" {
				break
			}
		}
	}
}

func BenchmarkParseWideTable(b *testing.B) {
	cols := make([]string, 100)
	for i := range cols {
		cols[i] = fmt.Sprintf("col_%d", i)
	}
	q := newUnitTable("user", cols...).Fields(cols[:12]...).WhereID(1)
	b.ReportAllocs()
	for b.Loop() {
		q.Parse()
	}
}

func BenchmarkClone(b *testing.B) {
	requireIntegrationUserTable(b)
	for b.Loop() {
		_ = UserTable.Clone()
	}
}

// 1s 1_000ms 1_000_000us 1_000_000_000ns

// BenchmarkQuery-16    	   10000	    109262 ns/op	    1624 B/op	      41 allocs/op
func BenchmarkQuery(b *testing.B) {
	requireIntegrationUserTable(b)
	for b.Loop() {
		sr := UserTable.Query("SELECT * FROM user WHERE id = ?", 2)
		for sr.rows.Next() {
			vals := make([]*sql.RawBytes, 7)
			for i := range 7 {
				vals[i] = &sql.RawBytes{}
			}
			sr.Scan(&vals)
		}
	}
}

// BenchmarkReflectAStruct-16    	    3122	    383770 ns/op	   15140 B/op	     389 allocs/op 加载一个结构体和一个slice
// BenchmarkReflectAStruct-16    	    9615	    117831 ns/op	    3676 B/op	      98 allocs/op
func BenchmarkReflectAStruct(b *testing.B) {
	requireIntegrationUserTable(b)
	for b.Loop() {
		_ = UserTable.Where("id = ?", 2).ToStruct(&User{})
	}
}

// has one
// has many
// many to many

const (
	queryPathBenchDriverName = "mx_query_path_bench_stub"
	queryPathBenchTableName  = "query_path_bench"
	queryPathBenchRowCount   = 128
)

var (
	queryPathBenchColumns = []string{
		"id",
		"name",
		"age",
		"uid",
		"phone",
		"amount",
		"status",
		"ctime",
	}
	queryPathBenchRows [][]driver.Value
	queryPathBenchOnce sync.Once
)

func init() {
	sql.Register(queryPathBenchDriverName, queryPathBenchDriver{})
}

type queryPathBenchDriver struct{}

func (queryPathBenchDriver) Open(name string) (driver.Conn, error) {
	return queryPathBenchConn{}, nil
}

type queryPathBenchConn struct{}

func (queryPathBenchConn) Prepare(query string) (driver.Stmt, error) {
	return nil, errors.New("not supported")
}

func (queryPathBenchConn) Close() error { return nil }

func (queryPathBenchConn) Begin() (driver.Tx, error) {
	return nil, errors.New("not supported")
}

func (queryPathBenchConn) Ping(ctx context.Context) error { return nil }

func (queryPathBenchConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	queryPathBenchOnce.Do(initQueryPathBenchRows)
	rows := queryPathBenchRows
	if strings.Contains(strings.ToLower(query), "limit") && len(rows) > 0 {
		rows = rows[:1]
	}
	return &queryPathBenchRowsStub{
		cols: queryPathBenchColumns,
		rows: rows,
	}, nil
}

type queryPathBenchRowsStub struct {
	cols []string
	rows [][]driver.Value
	idx  int
}

func (r *queryPathBenchRowsStub) Columns() []string { return r.cols }
func (r *queryPathBenchRowsStub) Close() error      { return nil }
func (r *queryPathBenchRowsStub) Next(dest []driver.Value) error {
	if r.idx >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.idx])
	r.idx++
	return nil
}

func initQueryPathBenchRows() {
	queryPathBenchRows = make([][]driver.Value, queryPathBenchRowCount)
	for i := range queryPathBenchRows {
		queryPathBenchRows[i] = []driver.Value{
			[]byte(strconv.Itoa(i + 1)),
			[]byte("name_" + strconv.Itoa(i+1)),
			[]byte(strconv.Itoa(20 + i%50)),
			[]byte(strconv.Itoa(1000 + i)),
			[]byte("1380000" + strconv.Itoa(1000+i)),
			[]byte(strconv.FormatFloat(float64(i)*1.25, 'f', 2, 64)),
			[]byte(strconv.Itoa(i % 3)),
			[]byte("2026-06-30 12:00:00"),
		}
		if i%16 == 0 {
			queryPathBenchRows[i][4] = nil
		}
	}
}

type queryPathBenchModel struct {
	ID     int     `json:"id"`
	Name   string  `json:"name"`
	Age    int     `json:"age"`
	UID    int     `json:"uid"`
	Phone  string  `json:"phone"`
	Amount float64 `json:"amount"`
	Status int     `json:"status"`
	Ctime  string  `json:"ctime"`
}

func (queryPathBenchModel) DBName() string { return queryPathBenchTableName }

func newQueryPathBenchRawDB(b *testing.B) *sql.DB {
	b.Helper()
	raw, err := sql.Open(queryPathBenchDriverName, "")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := raw.Close(); err != nil {
			b.Fatal(err)
		}
	})
	return raw
}

func newQueryPathBenchDB(b *testing.B) *DataBase {
	b.Helper()
	raw := newQueryPathBenchRawDB(b)
	cols := make(Columns, len(queryPathBenchColumns))
	for _, col := range queryPathBenchColumns {
		cols[col] = Column{Name: col}
	}
	return &DataBase{
		Schema: "bench_schema",
		db:     raw,
		tableColumns: map[string]Columns{
			queryPathBenchTableName: cols,
		},
		mm: new(sync.RWMutex),
	}
}

func newQueryPathBenchRows(b *testing.B, raw *sql.DB, limitOne bool) *SQLRows {
	b.Helper()
	query := "SELECT * FROM " + queryPathBenchTableName
	if limitOne {
		query += " LIMIT 1"
	}
	rows, err := raw.Query(query)
	if err != nil {
		b.Fatal(err)
	}
	return &SQLRows{rows: rows}
}

func BenchmarkQueryPathStubRawScan(b *testing.B) {
	raw := newQueryPathBenchRawDB(b)
	b.ReportAllocs()
	for b.Loop() {
		rows, err := raw.Query("SELECT * FROM " + queryPathBenchTableName)
		if err != nil {
			b.Fatal(err)
		}
		var total int
		containers := make([]any, len(queryPathBenchColumns))
		for i := range containers {
			containers[i] = &sql.RawBytes{}
		}
		for rows.Next() {
			if err := rows.Scan(containers...); err != nil {
				_ = rows.Close()
				b.Fatal(err)
			}
			for _, container := range containers {
				total += len(*container.(*sql.RawBytes))
			}
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			b.Fatal(err)
		}
		if err := rows.Close(); err != nil {
			b.Fatal(err)
		}
		benchmarkIntSink = total
	}
}

func BenchmarkQueryPathStubSQLRowsRowMap(b *testing.B) {
	raw := newQueryPathBenchRawDB(b)
	b.ReportAllocs()
	for b.Loop() {
		benchmarkAnySink = newQueryPathBenchRows(b, raw, true).RowMap()
	}
}

func BenchmarkQueryPathStubSQLRowsRowsMap(b *testing.B) {
	raw := newQueryPathBenchRawDB(b)
	b.ReportAllocs()
	for b.Loop() {
		benchmarkAnySink = newQueryPathBenchRows(b, raw, false).RowsMap()
	}
}

func BenchmarkQueryPathStubSQLRowsRowsMapInterface(b *testing.B) {
	raw := newQueryPathBenchRawDB(b)
	b.ReportAllocs()
	for b.Loop() {
		benchmarkAnySink = newQueryPathBenchRows(b, raw, false).RowsMapInterface()
	}
}

func BenchmarkQueryPathStubSQLRowsRowsMapNull(b *testing.B) {
	raw := newQueryPathBenchRawDB(b)
	b.ReportAllocs()
	for b.Loop() {
		benchmarkAnySink = newQueryPathBenchRows(b, raw, false).RowsMapNull()
	}
}

func BenchmarkQueryPathStubSQLRowsDoubleSlice(b *testing.B) {
	raw := newQueryPathBenchRawDB(b)
	b.ReportAllocs()
	for b.Loop() {
		cols, data := newQueryPathBenchRows(b, raw, false).DoubleSlice()
		benchmarkIntSink = len(cols) + len(data)
	}
}

func BenchmarkQueryPathStubSQLRowsTripleByte(b *testing.B) {
	raw := newQueryPathBenchRawDB(b)
	b.ReportAllocs()
	for b.Loop() {
		cols, data := newQueryPathBenchRows(b, raw, false).TripleByte()
		benchmarkIntSink = len(cols) + len(data)
	}
}

func BenchmarkQueryPathStubSQLRowsToStruct(b *testing.B) {
	raw := newQueryPathBenchRawDB(b)
	b.ReportAllocs()
	for b.Loop() {
		var lis []queryPathBenchModel
		if err := newQueryPathBenchRows(b, raw, false).ToStruct(&lis); err != nil {
			b.Fatal(err)
		}
		benchmarkIntSink = len(lis)
	}
}

func BenchmarkQueryPathStubTableStruct(b *testing.B) {
	table := newQueryPathBenchDB(b).Table(queryPathBenchTableName)
	b.ReportAllocs()
	for b.Loop() {
		var lis []queryPathBenchModel
		if err := table.Struct(&lis); err != nil {
			b.Fatal(err)
		}
		benchmarkIntSink = len(lis)
	}
}

func newQueryPathBenchRowsV2(b *testing.B, raw *sql.DB, limitOne bool) *SQLRowsV2 {
	b.Helper()
	query := "SELECT * FROM " + queryPathBenchTableName
	if limitOne {
		query += " LIMIT 1"
	}
	rows, err := raw.Query(query)
	if err != nil {
		b.Fatal(err)
	}
	return &SQLRowsV2{rows: rows}
}

func BenchmarkQueryPathStubSQLRowsV2RowMap(b *testing.B) {
	raw := newQueryPathBenchRawDB(b)
	b.ReportAllocs()
	for b.Loop() {
		row, err := newQueryPathBenchRowsV2(b, raw, true).RowMap()
		if err != nil {
			b.Fatal(err)
		}
		benchmarkAnySink = row
	}
}

func BenchmarkQueryPathStubSQLRowsV2RowsMap(b *testing.B) {
	raw := newQueryPathBenchRawDB(b)
	b.ReportAllocs()
	for b.Loop() {
		rows, err := newQueryPathBenchRowsV2(b, raw, false).RowsMap()
		if err != nil {
			b.Fatal(err)
		}
		benchmarkAnySink = rows
	}
}

func BenchmarkQueryPathStubSQLRowsV2Struct(b *testing.B) {
	raw := newQueryPathBenchRawDB(b)
	b.ReportAllocs()
	for b.Loop() {
		var lis []queryPathBenchModel
		if err := newQueryPathBenchRowsV2(b, raw, false).Struct(&lis); err != nil {
			b.Fatal(err)
		}
		benchmarkIntSink = len(lis)
	}
}

func BenchmarkQueryPathStubTableStructContext(b *testing.B) {
	table := newQueryPathBenchDB(b).Table(queryPathBenchTableName)
	b.ReportAllocs()
	for b.Loop() {
		var lis []queryPathBenchModel
		if err := table.StructContext(context.Background(), &lis); err != nil {
			b.Fatal(err)
		}
		benchmarkIntSink = len(lis)
	}
}

func BenchmarkIntegrationQueryPathRawScan(b *testing.B) {
	table := requireIntegrationUserTable(b)
	b.ReportAllocs()
	for b.Loop() {
		rows, err := table.DataBase.DB().Query("SELECT * FROM user")
		if err != nil {
			b.Fatal(err)
		}
		cols, err := rows.Columns()
		if err != nil {
			_ = rows.Close()
			b.Fatal(err)
		}
		containers := make([]any, len(cols))
		for i := range containers {
			containers[i] = &sql.RawBytes{}
		}
		count := 0
		for rows.Next() {
			if err := rows.Scan(containers...); err != nil {
				_ = rows.Close()
				b.Fatal(err)
			}
			count++
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			b.Fatal(err)
		}
		if err := rows.Close(); err != nil {
			b.Fatal(err)
		}
		benchmarkIntSink = count
	}
}

func BenchmarkIntegrationQueryPathRowMap(b *testing.B) {
	table := requireIntegrationUserTable(b)
	b.ReportAllocs()
	for b.Loop() {
		benchmarkAnySink = table.Limit(1).RowMap()
	}
}

func BenchmarkIntegrationQueryPathRowsMap(b *testing.B) {
	table := requireIntegrationUserTable(b)
	b.ReportAllocs()
	for b.Loop() {
		benchmarkAnySink = table.RowsMap()
	}
}

func BenchmarkIntegrationQueryPathRowsMapInterface(b *testing.B) {
	table := requireIntegrationUserTable(b)
	b.ReportAllocs()
	for b.Loop() {
		benchmarkAnySink = table.RowsMapInterface()
	}
}

func BenchmarkIntegrationQueryPathRowsMapNull(b *testing.B) {
	table := requireIntegrationUserTable(b)
	b.ReportAllocs()
	for b.Loop() {
		benchmarkAnySink = table.RowsMapNull()
	}
}

func BenchmarkIntegrationQueryPathDoubleSlice(b *testing.B) {
	table := requireIntegrationUserTable(b)
	b.ReportAllocs()
	for b.Loop() {
		cols, data := table.DoubleSlice()
		benchmarkIntSink = len(cols) + len(data)
	}
}

func BenchmarkIntegrationQueryPathTripleByte(b *testing.B) {
	table := requireIntegrationUserTable(b)
	b.ReportAllocs()
	for b.Loop() {
		cols, data := table.Query("SELECT * FROM user").TripleByte()
		benchmarkIntSink = len(cols) + len(data)
	}
}

func BenchmarkIntegrationQueryPathStruct(b *testing.B) {
	table := requireIntegrationUserTable(b)
	b.ReportAllocs()
	for b.Loop() {
		var lis []User
		if err := table.Struct(&lis); err != nil {
			b.Fatal(err)
		}
		benchmarkIntSink = len(lis)
	}
}

type mysqlQueryPathBenchModel struct {
	ID        int
	Name      string
	Age       int
	UID       int
	Ctime     string
	Utime     string
	IsDeleted int
}

// 新旧路径使用相同 SQL、列和行数。
func BenchmarkMySQLQueryPath(b *testing.B) {
	mode := os.Getenv("MX_MYSQL_BENCH")
	if mode != "1" && mode != "generated" {
		b.Skip("set MX_MYSQL_BENCH=1 or generated, and MX_DSN to run read-only MySQL benchmarks")
	}
	dsn := os.Getenv("MX_DSN")
	if dsn == "" {
		b.Fatal("MX_DSN is not set")
	}
	database, err := NewDataBase(dsn, Config{MaxIdleConns: 1, MaxOpenConns: 1, Timeout: 5 * time.Second})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := database.DB().Close(); err != nil {
			b.Error(err)
		}
	})
	fields := []string{"id", "name", "age", "uid", "ctime", "utime", "is_deleted"}
	var table *Table
	availableCount, source := 1024, "Generated"
	if mode == "1" {
		source = "Existing"
		if !database.HaveTable("user") {
			b.Fatal("MySQL benchmark requires an existing user table; use MX_MYSQL_BENCH=generated for server-generated data")
		}
		base := database.Table("user")
		for _, field := range fields {
			if !base.HaveColumn(field) {
				b.Fatalf("user table is missing column %s", field)
			}
		}
		table = base.Fields(fields...).OrderBy("id")
		available, err := table.Limit(1024).RowsMapE()
		if err != nil {
			b.Fatal(err)
		}
		availableCount = len(available)
		if availableCount == 0 {
			b.Fatal("MySQL benchmark requires at least one row")
		}
	}
	ctx := context.Background()
	var version string
	if err := database.DB().QueryRow("SELECT VERSION()").Scan(&version); err != nil {
		b.Fatal(err)
	}
	b.Logf("MySQL %s; source=%s; %d columns; up to %d rows; one reused connection", version, source, len(fields), availableCount)
	previous := 0
	for _, limit := range []int{1, 128, 1024} {
		count := min(limit, availableCount)
		if count == previous {
			continue
		}
		previous = count
		var query *Table
		if mode == "generated" {
			query = &Table{DataBase: database}
			query.Search = &Search{table: query, raw: true, query: mysqlGeneratedBenchQuery(count)}
		} else {
			query = table.Limit(count)
		}
		// 计时前检查结果一致，避免旧接口吞掉查询错误后得到虚假的快结果。
		legacyRows := query.RowsMap()
		newRows, err := query.RowsMapE()
		if err != nil || len(legacyRows) != count || !reflect.DeepEqual(legacyRows, newRows) {
			b.Fatalf("MySQL map results differ or query failed: %v", err)
		}
		var legacyModels, newModels []mysqlQueryPathBenchModel
		if err := query.Struct(&legacyModels); err != nil {
			b.Fatal(err)
		}
		if err := query.StructContext(ctx, &newModels); err != nil {
			b.Fatal(err)
		}
		if len(legacyModels) != count || !reflect.DeepEqual(legacyModels, newModels) {
			b.Fatal("MySQL struct results differ")
		}
		b.Run(source+"/Rows"+strconv.Itoa(count), func(b *testing.B) {
			if count == 1 {
				b.Run("RowMap/Legacy", func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						row := query.RowMap()
						if len(row) != len(fields) {
							b.Fatal("legacy RowMap returned an incomplete row")
						}
						benchmarkAnySink = row
					}
				})
				b.Run("RowMap/V2", func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						row, err := query.RowMapE()
						if err != nil || len(row) != len(fields) {
							b.Fatalf("V2 RowMap failed: %v", err)
						}
						benchmarkAnySink = row
					}
				})
			}
			b.Run("RowsMap/Legacy", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					rows := query.RowsMap()
					if len(rows) != count {
						b.Fatal("legacy RowsMap returned an unexpected row count")
					}
					benchmarkAnySink = rows
				}
			})
			b.Run("RowsMap/V2", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					rows, err := query.RowsMapE()
					if err != nil || len(rows) != count {
						b.Fatalf("V2 RowsMap failed: %v", err)
					}
					benchmarkAnySink = rows
				}
			})
			b.Run("Struct/Legacy", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					var rows []mysqlQueryPathBenchModel
					if err := query.Struct(&rows); err != nil || len(rows) != count {
						b.Fatalf("legacy Struct failed: %v", err)
					}
					benchmarkIntSink = len(rows)
				}
			})
			b.Run("Struct/V2", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					var rows []mysqlQueryPathBenchModel
					if err := query.StructContext(ctx, &rows); err != nil || len(rows) != count {
						b.Fatalf("V2 Struct failed: %v", err)
					}
					benchmarkIntSink = len(rows)
				}
			})
		})
	}
}

//go:embed testdata/mysql_generated_benchmark.sql.tmpl
var mysqlGeneratedBenchSQL string

func mysqlGeneratedBenchQuery(count int) string {
	terms := []string{"1"}
	var tables []string
	for bit, weight := 0, 1; weight < count; bit, weight = bit+1, weight*2 {
		alias := "d" + strconv.Itoa(bit)
		terms = append(terms, strconv.Itoa(weight)+"*"+alias+".n")
		tables = append(tables, "(SELECT 0 AS n UNION ALL SELECT 1) AS "+alias)
	}
	numbers := "SELECT " + strings.Join(terms, "+") + " AS id"
	if len(tables) > 0 {
		numbers += " FROM " + strings.Join(tables, " CROSS JOIN ")
	}
	return fmt.Sprintf(mysqlGeneratedBenchSQL, numbers, count)
}

type mysqlIntegerBenchV2 struct {
	A int64
	B uint64
	C int16
	D int32
	E uint8
	F uint64
}

type mysqlTextBenchV2 struct{ A, B, C string }

type mysqlBytesBenchV2 struct {
	ID      int
	Payload []byte
}

type mysqlMixedBenchV2 struct {
	ID       int
	Document struct {
		ID   int    `json:"id"`
		Name string `json:"name"`
	}
	Retained nativeValueScannerV2
	Text     string `mx:"retained"`
	Payload  []byte
}

// 使用现有 user 表构造不同负载，连接插值开关分别覆盖文本和预处理协议。
func BenchmarkMySQLV2ReadWorkloads(b *testing.B) {
	if os.Getenv("MX_MYSQL_BENCH") != "1" {
		b.Skip("set MX_MYSQL_BENCH=1 and MX_DSN to run MySQL workload benchmarks")
	}
	if os.Getenv("MX_DSN") == "" {
		b.Fatal("MX_DSN is not set")
	}
	for _, protocol := range []string{"Text", "Prepared"} {
		b.Run(protocol, func(b *testing.B) {
			cfg, err := mysql.ParseDSN(os.Getenv("MX_DSN"))
			if err != nil {
				b.Fatal("invalid MX_DSN")
			}
			cfg.InterpolateParams = protocol == "Text"
			database, err := NewDataBase(cfg.FormatDSN(), Config{MaxIdleConns: 1, MaxOpenConns: 1, Timeout: 5 * time.Second})
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = database.DB().Close() })
			if !database.HaveTable("user") {
				b.Fatal("MySQL workload benchmark requires the existing user fixture")
			}
			b.Run("Integers", func(b *testing.B) {
				benchmarkMySQLWorkloadV2[mysqlIntegerBenchV2](b, database, []string{"id AS a", "uid AS b", "age AS c", "id AS d", "is_deleted AS e", "id+9223372036854775808 AS f"})
			})
			b.Run("Text", func(b *testing.B) {
				benchmarkMySQLWorkloadV2[mysqlTextBenchV2](b, database, []string{"name AS a", "REPEAT(name,8) AS b", "REPEAT(name,32) AS c"})
			})
			b.Run("Bytes", func(b *testing.B) {
				benchmarkMySQLWorkloadV2[mysqlBytesBenchV2](b, database, []string{"id", "REPEAT(name,128) AS payload"})
			})
			b.Run("Mixed", func(b *testing.B) {
				benchmarkMySQLWorkloadV2[mysqlMixedBenchV2](b, database, []string{"id", "JSON_OBJECT('id',id,'name',name) AS document", "name AS retained", "REPEAT(name,16) AS payload"})
			})
		})
	}
}

func benchmarkMySQLWorkloadV2[T any](b *testing.B, database *DataBase, fields []string) {
	for _, count := range []int{1, 128, 1024} {
		b.Run("Rows"+strconv.Itoa(count), func(b *testing.B) {
			query := database.Table("user").Fields(fields...).OrderBy("id").Limit(count)
			oldMaps := query.RowsMap()
			newMaps, err := query.RowsMapE()
			if err != nil || len(newMaps) != count || !reflect.DeepEqual(oldMaps, newMaps) {
				b.Fatalf("map correctness check failed: %v", err)
			}
			var oldModels, newModels []T
			if err := query.Struct(&oldModels); err != nil {
				b.Fatal(err)
			}
			if err := query.StructContext(context.Background(), &newModels); err != nil || len(newModels) != count || !reflect.DeepEqual(oldModels, newModels) {
				b.Fatalf("struct correctness check failed: %v", err)
			}
			b.Run("RowsMap", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					rows, err := query.RowsMapE()
					if err != nil || len(rows) != count {
						b.Fatalf("RowsMap: %v", err)
					}
					benchmarkAnySink = rows
				}
			})
			b.Run("Struct", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					var rows []T
					if err := query.StructContext(context.Background(), &rows); err != nil || len(rows) != count {
						b.Fatalf("Struct: %v", err)
					}
					benchmarkIntSink = len(rows)
				}
			})
		})
	}
}

func BenchmarkIsSlice(b *testing.B) {
	args := []any{}
	for b.Loop() {
		isSlice(args)
	}
}

// 运行命令：go test -run=^$ -bench "Benchmark(Unsafe|Safe)(ByteString|StringByte|RowsByteToString)$" -benchmem -count=5
// 本机环境 windows/amd64、i7-13700K、count=5 的平均结果：
//
//	UnsafeByteString        ~0.40 ns/op, 0 B/op, 0 allocs/op
//	SafeByteString         ~15.57 ns/op, 64 B/op, 1 alloc/op
//	UnsafeStringByte        ~1.17 ns/op, 0 B/op, 0 allocs/op
//	SafeStringByte         ~41.20 ns/op, 64 B/op, 1 alloc/op
//	UnsafeRowsByteToString  ~2.20 us/op, 0 B/op, 0 allocs/op
//	SafeRowsByteToString   ~36.70 us/op, 16 KB/op, 1024 allocs/op
func BenchmarkUnsafeByteString(b *testing.B) {
	raw := []byte("mx benchmark payload for unsafe byte slice to string conversion")
	b.ReportAllocs()
	for b.Loop() {
		benchmarkStringSink = byteString(raw)
	}
}

func BenchmarkSafeByteString(b *testing.B) {
	raw := []byte("mx benchmark payload for safe byte slice to string conversion")
	b.ReportAllocs()
	for b.Loop() {
		benchmarkStringSink = string(raw)
	}
}

func BenchmarkUnsafeStringByte(b *testing.B) {
	raw := "mx benchmark payload for unsafe string to byte slice conversion"
	b.ReportAllocs()
	for b.Loop() {
		benchmarkBytesSink = stringByte(raw)
	}
}

func BenchmarkSafeStringByte(b *testing.B) {
	raw := "mx benchmark payload for safe string to byte slice conversion"
	b.ReportAllocs()
	for b.Loop() {
		benchmarkBytesSink = []byte(raw)
	}
}

func BenchmarkUnsafeRowsByteToString(b *testing.B) {
	rawRows := make([][][]byte, 128)
	rows := make([][]string, len(rawRows))
	for i := range rawRows {
		rawRows[i] = make([][]byte, 8)
		rows[i] = make([]string, len(rawRows[i]))
		for j := range rawRows[i] {
			rawRows[i][j] = []byte("row_" + strconv.Itoa(i) + "_field_" + strconv.Itoa(j))
		}
	}

	b.ReportAllocs()
	for b.Loop() {
		total := 0
		for i, rawRow := range rawRows {
			for j, raw := range rawRow {
				rows[i][j] = byteString(raw)
				total += len(rows[i][j])
			}
		}
		benchmarkIntSink = total
	}
}

func BenchmarkSafeRowsByteToString(b *testing.B) {
	rawRows := make([][][]byte, 128)
	rows := make([][]string, len(rawRows))
	for i := range rawRows {
		rawRows[i] = make([][]byte, 8)
		rows[i] = make([]string, len(rawRows[i]))
		for j := range rawRows[i] {
			rawRows[i][j] = []byte("row_" + strconv.Itoa(i) + "_field_" + strconv.Itoa(j))
		}
	}

	b.ReportAllocs()
	for b.Loop() {
		total := 0
		for i, rawRow := range rawRows {
			for j, raw := range rawRow {
				rows[i][j] = string(raw)
				total += len(rows[i][j])
			}
		}
		benchmarkIntSink = total
	}
}
