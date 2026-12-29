package mx

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func newUnitTable(tableName string, columns ...string) *Table {
	cols := make(Columns, len(columns))
	for _, column := range columns {
		cols[column] = Column{Name: column}
	}
	db := &DataBase{
		tableColumns: map[string]Columns{
			tableName: cols,
		},
		mm: new(sync.RWMutex),
	}
	table := &Table{
		DataBase:  db,
		tableName: tableName,
		Columns:   cols,
	}
	table.Search = &Search{
		table:     table,
		tableName: tableName,
	}
	return table
}

func TestSearchParseBuildsExpectedSQL(t *testing.T) {
	table := newUnitTable("user", "id", "name", "age")

	query, args := table.
		Fields("id", "name").
		Where("age > ?", 18).
		In("id", []int{1, 2}).
		OrderBy("age", true).
		Limit(10).
		Offset(20).
		Parse()

	wantQuery := "SELECT `user`.`id`,`user`.`name` FROM `user` WHERE (age > ?) AND (id IN (?,?)) ORDER BY age DESC LIMIT ? OFFSET ?"
	wantArgs := []any{18, 1, 2, 10, 20}
	if query != wantQuery {
		t.Fatalf("Parse query = %q, want %q", query, wantQuery)
	}
	if !reflect.DeepEqual(args, wantArgs) {
		t.Fatalf("Parse args = %#v, want %#v", args, wantArgs)
	}

}

func TestSearchParseGroupsConditions(t *testing.T) {
	table := newUnitTable("user", "id", "cid", "name", "phone")
	lookup := table.Where("name = ? OR phone = ?", "alice", "123")
	assertParsed(t, lookup.In("cid", 7, 9),
		"SELECT * FROM `user` WHERE (name = ? OR phone = ?) AND (cid IN (?,?))",
		[]any{"alice", "123", 7, 9})
	assertParsed(t, table.MustIn("cid", 7, 9).Where("name = ? OR phone = ?", "alice", "123"),
		"SELECT * FROM `user` WHERE (cid IN (?,?)) AND (name = ? OR phone = ?)",
		[]any{7, 9, "alice", "123"})

	grouped := lookup.Where("(cid = ?)", 7).Group("cid").
		Having("COUNT(*) > ? OR MAX(id) > ?", 2, 30).
		Having("MIN(id) > ?", 5).Page(10, 2)
	assertParsed(t, grouped,
		"SELECT * FROM `user` WHERE (name = ? OR phone = ?) AND ((cid = ?)) GROUP BY cid HAVING (COUNT(*) > ? OR MAX(id) > ?) AND (MIN(id) > ?) LIMIT ? OFFSET ?",
		[]any{"alice", "123", 7, 2, 30, 5, 10, 10})

	assertParsed(t, lookup.In("cid", []int{}),
		"SELECT * FROM `user` WHERE name = ? OR phone = ?", []any{"alice", "123"})
	assertParsed(t, table.Where("cid = ? ORDER BY id DESC LIMIT 1", 7),
		"SELECT * FROM `user` WHERE cid = ? ORDER BY id DESC LIMIT 1", []any{7})
}

func TestSearchParseDoesNotFilterIsDeleted(t *testing.T) {
	table := newUnitTable("user", "id", "is_deleted")

	query, args := table.WhereID(7).Parse()

	wantQuery := "SELECT * FROM `user` WHERE user.id = ?"
	wantArgs := []any{7}
	if query != wantQuery {
		t.Fatalf("Parse query = %q, want %q", query, wantQuery)
	}
	if !reflect.DeepEqual(args, wantArgs) {
		t.Fatalf("Parse args = %#v, want %#v", args, wantArgs)
	}

	assertParsed(
		t,
		table.Where("is_deleted = ?", 1),
		"SELECT * FROM `user` WHERE is_deleted = ?",
		[]any{1},
	)
	assertParsed(t, table.Fields("is_deleted"), "SELECT `user`.`is_deleted` FROM `user`", nil)
}

func TestSearchParseIsStableAcrossCalls(t *testing.T) {
	table := newUnitTable("user", "id", "is_deleted")
	search := table.Where("id = ?", 7).Search

	query1, args1 := search.Parse()
	query2, args2 := search.Parse()

	wantQuery := "SELECT * FROM `user` WHERE id = ?"
	wantArgs := []any{7}
	if query1 != wantQuery {
		t.Fatalf("first Parse query = %q, want %q", query1, wantQuery)
	}
	if query2 != wantQuery {
		t.Fatalf("second Parse query = %q, want %q", query2, wantQuery)
	}
	if !reflect.DeepEqual(args1, wantArgs) {
		t.Fatalf("first Parse args = %#v, want %#v", args1, wantArgs)
	}
	if !reflect.DeepEqual(args2, wantArgs) {
		t.Fatalf("second Parse args = %#v, want %#v", args2, wantArgs)
	}
}

func TestSearchInAndNotInIgnoreEmptyArgs(t *testing.T) {
	table := newUnitTable("user", "id")

	query, args := table.In("id").NotIn("id", []int{}).Parse()

	wantQuery := "SELECT * FROM `user`"
	if query != wantQuery {
		t.Fatalf("Parse query = %q, want %q", query, wantQuery)
	}
	if len(args) != 0 {
		t.Fatalf("Parse args = %#v, want empty", args)
	}
}

func TestSearchMustInShortCircuitsEmptyArgs(t *testing.T) {
	tests := []struct {
		name string
		args []any
	}{
		{name: "no args"},
		{name: "empty int slice", args: []any{[]int{}}},
		{name: "nil arg", args: []any{nil}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			table := newUnitTable("user", "id")

			got := table.MustIn("id", tt.args...)
			if !got.noNeedQuery {
				t.Fatal("MustIn should mark empty inputs as noNeedQuery")
			}
			if err := got.Err(); err != nil {
				t.Fatalf("空 MustIn 不应产生构造错误 %v", err)
			}
			if rows := got.RowsMap(); len(rows) != 0 {
				t.Fatalf("RowsMap length = %d, want 0", len(rows))
			}

			query, args := got.Parse()
			if query != "" {
				t.Fatalf("Parse query = %q, want empty", query)
			}
			if len(args) != 0 {
				t.Fatalf("Parse args = %#v, want empty", args)
			}
		})
	}
}

func TestSearchNoNeedQueryResultHelpersShortCircuit(t *testing.T) {
	table := newUnitTable("user", "id").MustIn("id")

	if got := table.Count(); got != 0 {
		t.Fatalf("Count() = %d, want 0", got)
	}
	if got := table.Explain(false); got != (Explain{}) {
		t.Fatalf("Explain() = %#v, want zero value", got)
	}

	var rows []struct {
		ID int
	}
	if err := table.Finds(&rows); err != nil {
		t.Fatalf("Finds() error = %v", err)
	}
	if len(rows) != 0 {
		t.Fatalf("Finds() rows = %#v, want empty", rows)
	}
}

func TestSearchMustInExpandsNonEmptySlice(t *testing.T) {
	table := newUnitTable("user", "id")

	got := table.MustIn("id", []int{1, 2, 3})
	if got.noNeedQuery {
		t.Fatal("MustIn should query when slice has values")
	}

	query, args := got.Parse()
	wantQuery := "SELECT * FROM `user` WHERE id IN (?,?,?)"
	wantArgs := []any{1, 2, 3}
	if query != wantQuery {
		t.Fatalf("Parse query = %q, want %q", query, wantQuery)
	}
	if !reflect.DeepEqual(args, wantArgs) {
		t.Fatalf("Parse args = %#v, want %#v", args, wantArgs)
	}
}

func TestInBatchExpandsBeforeSplitting(t *testing.T) {
	db := newTestDBV2(t, func(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
		if len(args) == 0 || strings.Count(query, "?") != len(args) {
			t.Errorf("query = %q, args = %v", query, args)
			return nil, errors.New("分批查询参数异常")
		}
		return crudRowsFor([]string{"first", "last", "size"}, []driver.Value{
			args[0].Value, args[len(args)-1].Value, int64(len(args)),
		}), nil
	})
	table := db.Table("user")
	want := RowsMap{
		{
			"first": "1",
			"last":  "2",
			"size":  "2",
		},
		{
			"first": "3",
			"last":  "4",
			"size":  "2",
		},
		{
			"first": "5",
			"last":  "5",
			"size":  "1",
		},
	}
	for _, args := range [][]any{
		{[]int{1, 2, 3, 4, 5}},
		{[]string{"1", "2", "3", "4", "5"}},
		{[]any{1, 2, 3, 4, 5}},
		{1, 2, 3, 4, 5},
	} {
		if got := table.InBatch(2, "id", args...); !reflect.DeepEqual(got, want) {
			t.Errorf("InBatch(%v) = %v, want %v", args, got, want)
		}
	}
	if got := table.InBatch(2, "id", []int{}); got == nil || len(got) != 0 {
		t.Fatalf("InBatch(empty) = %#v", got)
	}
	if got := table.InBatch(2, "id", []any{1, 2, nil}); len(got) != 2 || got[1].Int("size") != 1 || got[1]["first"] != "" {
		t.Fatalf("InBatch(nil) = %v", got)
	}
	if got := table.InAuto("id", make([]int, 701)); len(got) != 2 || got[0].Int("size") != 700 || got[1].Int("size") != 1 {
		t.Fatalf("InAuto(701) = %v", got)
	}
}

func TestSearchScalarsUseColumnOrder(t *testing.T) {
	db := newTestDBV2(t, func(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
		return &testRowsV2{
			cols: []string{"id", "amount", "id", "empty"},
			values: [][]driver.Value{
				{[]byte("1"), []byte("2.5"), []byte("7"), nil},
				{[]byte("0"), []byte("3.5"), []byte("8"), nil},
			},
		}, nil
	})
	q := db.Table("user")
	if q.Int() != 1 || q.String() != "1" || q.Float() != 1 || !q.Bool() {
		t.Fatal("未指定字段时应读取第一行第一列")
	}
	if q.Int("id") != 7 || q.String("id") != "7" || q.Float("amount") != 2.5 || q.Bool("id") {
		t.Fatal("按列名读取时，同名列应沿用 RowMap 的最后一列")
	}
	if q.String("empty") != "" || q.Int("missing") != 0 || q.MustIn("id").Bool() {
		t.Fatal("空值、缺失字段或跳过查询时应返回零值")
	}
}

func TestTableCloneKeepsSearchStateIndependent(t *testing.T) {
	table := newUnitTable("user", "id")

	filtered := table.Where("id = ?", 1)
	baseQuery, baseArgs := table.Parse()
	filteredQuery, filteredArgs := filtered.Parse()

	if baseQuery != "SELECT * FROM `user`" {
		t.Fatalf("base Parse query = %q, want unchanged base query", baseQuery)
	}
	if len(baseArgs) != 0 {
		t.Fatalf("base Parse args = %#v, want empty", baseArgs)
	}
	if filteredQuery != "SELECT * FROM `user` WHERE id = ?" {
		t.Fatalf("filtered Parse query = %q, want filtered query", filteredQuery)
	}
	if !reflect.DeepEqual(filteredArgs, []any{1}) {
		t.Fatalf("filtered Parse args = %#v, want %#v", filteredArgs, []any{1})
	}
}

func TestTableCloneDeepCopiesSearchSlices(t *testing.T) {
	table := newUnitTable("user", "id", "name", "age")
	base := table.Where("id > ?", 0)

	first := base.Where("name = ?", "alice")
	second := base.Where("age > ?", 18)

	assertParsed(t, first, "SELECT * FROM `user` WHERE (id > ?) AND (name = ?)", []any{0, "alice"})
	assertParsed(t, second, "SELECT * FROM `user` WHERE (id > ?) AND (age > ?)", []any{0, 18})
	assertParsed(t, base, "SELECT * FROM `user` WHERE id > ?", []any{0})
}

func newUnitDB(tables map[string][]string) *DataBase {
	tableColumns := make(map[string]Columns, len(tables))
	for tableName, names := range tables {
		cols := make(Columns, len(names))
		for _, name := range names {
			cols[name] = Column{Name: name}
		}
		tableColumns[tableName] = cols
	}
	return &DataBase{
		Schema:       "test_schema",
		tableColumns: tableColumns,
		mm:           new(sync.RWMutex),
	}
}

func newUnitTableWithDB(tableName string, tables map[string][]string) *Table {
	db := newUnitDB(tables)
	return db.Table(tableName)
}

func assertParsed(t *testing.T, table *Table, wantQuery string, wantArgs []any) {
	t.Helper()
	gotQuery, gotArgs := table.Parse()
	if gotQuery != wantQuery {
		t.Fatalf("Parse query = %q, want %q", gotQuery, wantQuery)
	}
	if wantArgs == nil && len(gotArgs) == 0 {
		return
	}
	if !reflect.DeepEqual(gotArgs, wantArgs) {
		t.Fatalf("Parse args = %#v, want %#v", gotArgs, wantArgs)
	}
}

func TestJoinConsHaveTable(t *testing.T) {
	joins := JoinCons{{TableName: "weapon"}, {TableName: "gem"}}
	if !joins.HaveTable("weapon") || joins.HaveTable("user") {
		t.Fatalf("HaveTable returned unexpected values")
	}
}

func TestSearchFieldsGroupHavingAndWarping(t *testing.T) {
	table := newUnitTableWithDB("user", map[string][]string{
		"user":   {"id", "name", "weapon_id", "created_at"},
		"weapon": {"id", "name"},
	})

	got := table.
		Fields("$C", "DISTINCT user.name AS user_name", "weapon.name AS weapon_name", "COUNT(*) AS total", "DATE_FORMAT(user.created_at,'%Y-%m-%d') AS dt").
		Group("user.name").
		Having("COUNT(*) > ?", 1).
		OrderBy("user.name").
		Limit(5)

	wantQuery := "SELECT COUNT(*) AS total,DISTINCT `user`.`name` AS user_name,`weapon`.`name` AS weapon_name,COUNT(*) AS total,DATE_FORMAT(user.created_at,'%Y-%m-%d') AS dt FROM `user` LEFT JOIN weapon ON user.weapon_id = weapon.id GROUP BY user.name HAVING COUNT(*) > ? ORDER BY user.name ASC LIMIT ?"
	wantArgs := []any{1, 5}
	assertParsed(t, got, wantQuery, wantArgs)
}

func TestSearchFieldsPreservesExpressions(t *testing.T) {
	table := newUnitTable("user", "id", "name", "age", "created_at")
	for _, field := range []string{
		"CASE WHEN age >= 18 THEN 'adult' ELSE 'minor' END",
		"LAST_DAY(created_at) + INTERVAL 1 DAY",
		"CAST(id AS CHAR) AS name",
		"CASE WHEN age > 0 THEN 'a  b' ELSE 'c' END AS name",
		"age + id",
		"CONCAT('a  b', name) AS label",
	} {
		t.Run(field, func(t *testing.T) {
			assertParsed(t, table.Fields("id", field), "SELECT `user`.`id`,"+field+" FROM `user`", nil)
		})
	}
}

func TestSearchFieldsAliasPreservesAutomaticJoin(t *testing.T) {
	table := newUnitTableWithDB("user", map[string][]string{
		"user":   {"id", "name", "weapon_id"},
		"weapon": {"id", "name"},
	})
	for _, tc := range []struct{ name, sep string }{
		{"uppercase", " AS "},
		{"lowercase", " as "},
		{"mixed case with spaces", "  As  "},
		{"tabs", "\tAS\t"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := table.Fields("weapon.name" + tc.sep + "name")
			want := "SELECT `weapon`.`name`" + tc.sep + "name FROM `user` LEFT JOIN weapon ON user.weapon_id = weapon.id"
			assertParsed(t, query, want, nil)
		})
	}
	assertParsed(t, table.Fields("distinct  id as uid"), "SELECT distinct  `user`.`id` as uid FROM `user`", nil)
}

func TestSearchJoinsAutoDetectsRelationshipDirections(t *testing.T) {
	tests := []struct {
		name      string
		tables    map[string][]string
		wantQuery string
	}{
		{
			name: "join table has compact foreign key",
			tables: map[string][]string{
				"user":   {"id"},
				"weapon": {"id", "userid"},
			},
			wantQuery: "SELECT * FROM `user` LEFT JOIN weapon ON weapon.userid = user.id",
		},
		{
			name: "join table has underscored foreign key",
			tables: map[string][]string{
				"user":   {"id"},
				"weapon": {"id", "user_id"},
			},
			wantQuery: "SELECT * FROM `user` LEFT JOIN weapon ON weapon.user_id = user.id",
		},
		{
			name: "base table has compact foreign key",
			tables: map[string][]string{
				"user":   {"id", "weaponid"},
				"weapon": {"id"},
			},
			wantQuery: "SELECT * FROM `user` LEFT JOIN weapon ON user.weaponid = weapon.id",
		},
		{
			name: "base table has underscored foreign key",
			tables: map[string][]string{
				"user":   {"id", "weapon_id"},
				"weapon": {"id"},
			},
			wantQuery: "SELECT * FROM `user` LEFT JOIN weapon ON user.weapon_id = weapon.id",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			table := newUnitTableWithDB("user", tt.tables)
			assertParsed(t, table.Joins("weapon"), tt.wantQuery, nil)
		})
	}
}

func TestSearchExplicitJoinTableNameAndFieldWrapping(t *testing.T) {
	table := newUnitTableWithDB("user", map[string][]string{
		"user":   {"id", "name"},
		"weapon": {"id", "name"},
	})

	table.TableName("member")
	if table.Search.tableName != "member" {
		t.Fatalf("TableName did not update search table name")
	}
	table.TableName("user")

	assertParsed(
		t,
		table.Joins("weapon", "weapon.user_id = user.id").Fields("`user`.`id`", ".name", "weapon.", "missing.field", "COUNT(1)", "name alias"),
		"SELECT `user`.`id`,`user`.`name`,weapon.,missing.field,COUNT(1),name alias FROM `user` LEFT JOIN weapon ON weapon.user_id = user.id",
		nil,
	)
}

func TestInvalidTimeFilters(t *testing.T) {
	db, driver := txTestDatabase(t)
	base := db.Table("user").Where("cid = ?", 7)
	const long = "2026-12-08T12:00:00Z"
	for _, query := range []*Table{
		base.WhereDay("ctime", ""),
		base.WhereMonth("ctime", "2026-13"),
		base.WhereDay("ctime", long),
		base.WhereMonth("ctime", long),
		base.WherePeriod("ctime", long, ""),
		base.WherePeriod("ctime", "2026-12", long),
		base.WherePeriod("ctime", "2026-02-01", "2026-02-30"),
		base.WherePeriod("ctime", "2026", "2026-12"),
	} {
		query = query.WhereID(1)
		want := query.Err()
		if !query.noNeedQuery || !errors.Is(want, ErrArgs) || !strings.Contains(want.Error(), "ctime") {
			t.Fatalf("无效时间应跳过查询并报告字段名和参数错误，实际 %v", want)
		}
		assertParsed(t, query, "", nil)
		if query.Count() != 0 || len(query.RowMap()) != 0 || len(query.RowsMap()) != 0 {
			t.Fatal("旧接口应返回空结果")
		}
		if row, err := query.RowMapE(); err != want || row != nil {
			t.Fatalf("RowMapE 返回 %v，错误 %v", row, err)
		}
		if rows, err := query.RowsMapE(); err != want || rows != nil {
			t.Fatalf("RowsMapE 返回 %v，错误 %v", rows, err)
		}
		dst := []User{{ID: 7}}
		for _, err := range []error{query.Struct(&dst), query.StructContext(t.Context(), &dst), query.ToStruct(&dst), query.Finds(&dst)} {
			if err != want || len(dst) != 1 || dst[0].ID != 7 {
				t.Fatalf("结构体查询应保留目标并返回构造错误，实际 %v，%v", dst, err)
			}
		}
	}
	if len(driver.calls) != 0 {
		t.Fatalf("无效时间不应执行 SQL，实际调用 %v", driver.calls)
	}
	empty := base.WherePeriod("ctime", "", "")
	if err := empty.Err(); err != nil {
		t.Fatalf("空时间范围不应报错 %v", err)
	}
	assertParsed(t, empty, "SELECT * FROM `user` WHERE cid = ?", []any{7})
}

func TestTimeFilterErrorDetails(t *testing.T) {
	table := newUnitTable("orders", "ctime", "utime")
	for _, tt := range []struct {
		query *Table
		want  string
	}{
		{table.WhereDay("ctime", ""), `WhereDay 字段 "ctime"，day=""`},
		{table.WhereDay("ctime", "2026-02-30"), `WhereDay 字段 "ctime"，day="2026-02-30"`},
		{table.WhereMonth("utime", "2026-13"), `WhereMonth 字段 "utime"，month="2026-13"`},
		{table.WhereMonth("utime", "2026-05\n"), `WhereMonth 字段 "utime"，month="2026-05\n"`},
		{table.WherePeriod("ctime", "bad", ""), `WherePeriod 字段 "ctime"，st="bad"，et=""，起始时间解析失败`},
		{table.WherePeriod("ctime", "2026-05", "bad"), `WherePeriod 字段 "ctime"，st="2026-05"，et="bad"，结束时间解析失败`},
		{table.WherePeriod("ctime", "2026", "2026-05"), `WherePeriod 字段 "ctime"，st="2026"，et="2026-05"，时间格式错误，起止时间精度不一致`},
	} {
		_, err := tt.query.RowsMapE()
		if !errors.Is(err, ErrArgs) || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("错误信息 %v 应包含 %q", err, tt.want)
		}
	}
}

func TestSearchKeepsFirstBuildError(t *testing.T) {
	db, driver := txTestDatabase(t)
	base := db.Table("user")
	invalid := base.WherePeriod("ctime", "2026-02-01", "2026-02-30")
	want := invalid.Err()
	var parseErr *time.ParseError
	if !errors.Is(want, ErrArgs) || !errors.As(want, &parseErr) || !strings.Contains(want.Error(), "结束时间") {
		t.Fatalf("未保留结束时间的解析错误 %v", want)
	}
	query := invalid.MustIn("id").WhereMonth("utime", "bad").WithContext(t.Context())
	if query.Err() != want || base.Err() != nil {
		t.Fatalf("派生查询应保留第一次错误，原查询不受影响 %v，%v", query.Err(), base.Err())
	}
	if err := base.MustIn("id").WhereDay("ctime", "bad").Err(); !errors.Is(err, ErrArgs) {
		t.Fatalf("空 MustIn 不应掩盖后续构造错误 %v", err)
	}
	if _, err := query.RowMapContext(t.Context()); err != want {
		t.Fatalf("RowMapContext 返回 %v", err)
	}
	if _, err := query.RowsMapContext(t.Context()); err != want {
		t.Fatalf("RowsMapContext 返回 %v", err)
	}
	driver.queryErr = errors.New("模拟查询失败")
	if _, err := base.RowMapE(); err != driver.queryErr || base.Err() != nil {
		t.Fatalf("执行错误不应写入查询条件，执行错误 %v，构造错误 %v", err, base.Err())
	}
}

func TestTransactionInvalidTimeFilter(t *testing.T) {
	db, driver := txTestDatabase(t)
	query := db.Table("user").WhereDay("ctime", "2026-02-30")
	want := query.Err()
	err := db.Transaction(func(tx *Tx) error {
		bound := query.WithTx(tx).WhereID(1)
		if row, err := bound.RowMap(); err != want || row != nil {
			t.Fatalf("事务 RowMap 返回 %v，错误 %v", row, err)
		}
		if rows, err := bound.RowsMap(); err != want || rows != nil {
			t.Fatalf("事务 RowsMap 返回 %v，错误 %v", rows, err)
		}
		return bound.Struct(&User{})
	})
	if err != want || !errors.Is(err, ErrArgs) || len(driver.calls) != 2 || driver.calls[0].query != "BEGIN" || driver.calls[1].query != "ROLLBACK" {
		t.Fatalf("事务回调返回构造错误时应直接回滚，实际调用 %v，错误 %v", driver.calls, err)
	}
}

func TestTableWhereHelpersBuildExpectedSQL(t *testing.T) {
	table := newUnitTableWithDB("user", map[string][]string{
		"user": {"id", "name", "created_at", "age", "is_deleted"},
	})

	tests := []struct {
		name      string
		table     *Table
		wantQuery string
		wantArgs  []any
	}{
		{
			name:      "WhereNotEmpty empty keeps original",
			table:     table.WhereNotEmpty("name = ?", ""),
			wantQuery: "SELECT * FROM `user`",
			wantArgs:  nil,
		},
		{
			name:      "WhereNotEmpty value",
			table:     table.WhereNotEmpty("name = ?", "alice"),
			wantQuery: "SELECT * FROM `user` WHERE name = ?",
			wantArgs:  []any{"alice"},
		},
		{
			name:      "WhereTime empty",
			table:     table.WhereTime("created_at", Time{}),
			wantQuery: "SELECT * FROM `user`",
			wantArgs:  nil,
		},
		{
			name:      "WhereTime day and time",
			table:     table.WhereTime("created_at", Time{Day: "2026-05-13", Stime: "08:00", Etime: "10:00"}),
			wantQuery: "SELECT * FROM `user` WHERE (created_at >= ? AND created_at <= ?) AND (DATE_FORMAT(created_at,'%H:%i') >= ? AND DATE_FORMAT(created_at,'%H:%i') <= ?)",
			wantArgs:  []any{"2026-05-13 00:00:00", "2026-05-13 23:59:59", "08:00", "10:00"},
		},
		{
			name:      "WherePeriod valid",
			table:     table.WherePeriod("created_at", "2026-05", ""),
			wantQuery: "SELECT * FROM `user` WHERE created_at >= ? AND created_at < ?",
			wantArgs:  []any{"2026-05-01 00:00:00", "2026-06-01 00:00:00"},
		},
		{
			name:      "WherePeriod empty",
			table:     table.WherePeriod("created_at", "", ""),
			wantQuery: "SELECT * FROM `user`",
			wantArgs:  nil,
		},
		{
			name:      "WhereStartEndDay",
			table:     table.WhereStartEndDay("created_at", "2026-05-13", ""),
			wantQuery: "SELECT * FROM `user` WHERE created_at >= ? AND created_at <= ?",
			wantArgs:  []any{"2026-05-13 00:00:00", "2026-05-13 23:59:59"},
		},
		{
			name:      "WhereStartEndMonth",
			table:     table.WhereStartEndMonth("created_at", "2026-05", ""),
			wantQuery: "SELECT * FROM `user` WHERE DATE_FORMAT(created_at,'%Y-%m') >= ? AND DATE_FORMAT(created_at,'%Y-%m') <= ?",
			wantArgs:  []any{"2026-05", "2026-05"},
		},
		{
			name:      "WhereStartEndTime",
			table:     table.WhereStartEndTime("created_at", "08:30", ""),
			wantQuery: "SELECT * FROM `user` WHERE DATE_FORMAT(created_at,'%H:%i') >= ? AND DATE_FORMAT(created_at,'%H:%i') <= ?",
			wantArgs:  []any{"08:30", "08:30"},
		},
		{
			name:      "WhereDay",
			table:     table.WhereDay("created_at", "2026-05-13"),
			wantQuery: "SELECT * FROM `user` WHERE (created_at >= '2026-05-13 00:00:00' AND created_at < '2026-05-14 00:00:00')",
			wantArgs:  nil,
		},
		{
			name:      "WhereMonth",
			table:     table.WhereMonth("created_at", "2026-05"),
			wantQuery: "SELECT * FROM `user` WHERE (created_at >= '2026-05-01 00:00:00' AND created_at < '2026-06-01 00:00:00')",
			wantArgs:  nil,
		},
		{
			name:      "WhereLike empty",
			table:     table.WhereLike("name", ""),
			wantQuery: "SELECT * FROM `user`",
			wantArgs:  nil,
		},
		{
			name:      "WhereLike",
			table:     table.WhereLike("name", "ali"),
			wantQuery: "SELECT * FROM `user` WHERE name LIKE ?",
			wantArgs:  []any{"%ali%"},
		},
		{
			name:      "WhereLikeLeft",
			table:     table.WhereLikeLeft("name", "ali"),
			wantQuery: "SELECT * FROM `user` WHERE name LIKE ?",
			wantArgs:  []any{"%ali"},
		},
		{
			name:      "WhereLikeRight",
			table:     table.WhereLikeRight("name", "ali"),
			wantQuery: "SELECT * FROM `user` WHERE name LIKE ?",
			wantArgs:  []any{"ali%"},
		},
		{
			name:      "InWhere",
			table:     table.InWhere("age", 9, 3, 7),
			wantQuery: "SELECT * FROM `user` WHERE age >=? AND age <=?",
			wantArgs:  []any{3, 9},
		},
		{
			name:      "Page clamps negative offset",
			table:     table.Page(20, 0),
			wantQuery: "SELECT * FROM `user` LIMIT ? OFFSET ?",
			wantArgs:  []any{20, 0},
		},
		{
			name:      "FieldCount custom alias first token",
			table:     table.FieldCount("num ignored"),
			wantQuery: "SELECT COUNT(*) AS num FROM `user`",
			wantArgs:  nil,
		},
		{
			name:      "Group Having",
			table:     table.Fields("age").Group("age").Having("COUNT(*) > ?", 2),
			wantQuery: "SELECT `user`.`age` FROM `user` GROUP BY age HAVING COUNT(*) > ?",
			wantArgs:  []any{2},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertParsed(t, tt.table, tt.wantQuery, tt.wantArgs)
		})
	}
}

func TestTableSimpleHelpersAndDatabaseMetadata(t *testing.T) {
	db := newUnitDB(map[string][]string{
		"user": {"id", "name"},
	})

	if !db.HaveTable("user") || db.HaveTable("missing") {
		t.Fatalf("HaveTable returned unexpected values")
	}
	if !db.haveTablename("user") || db.haveTablename("missing") {
		t.Fatalf("haveTablename returned unexpected values")
	}
	if got := db.getColumns("user"); !got.HaveColumn("name") {
		t.Fatalf("getColumns cached user columns = %#v", got)
	}
	if got := db.Table("user"); got.Name() != "user" || !got.HaveColumn("id") || got.table != got {
		t.Fatalf("Table(user) = %#v", got)
	}
	output := captureStdout(t, func() {
		bound := db.WithContext(WithDebug(t.Context()))
		bound.Log("covered")
		bound.LogSQL("SELECT ?", 1)
		db.Log("quiet")
		db.LogSQL("SELECT ?", 2)
	})
	if output != "covered\nSELECT 1\n" {
		t.Fatalf("请求调试消息 %q", output)
	}

	idxs := Indexs{{NonUnique: 1}, {NonUnique: 0}}
	if idxs.IsUnique() {
		t.Fatalf("IsUnique with mixed indexes = true, want false because first index is non-unique")
	}
	if !(Indexs{{NonUnique: 0}, {NonUnique: 1}}).IsUnique() {
		t.Fatalf("IsUnique returns based on first index; expected true")
	}
	if (Indexs{}).IsUnique() {
		t.Fatalf("empty IsUnique = true, want false")
	}
}

type customDBNameForTest struct {
	ID int64
}

func (customDBNameForTest) DBName() string {
	return "custom_table"
}

func TestGetStructDBNameAndID(t *testing.T) {
	type PlainUser struct {
		ID int64
	}
	custom := customDBNameForTest{ID: 99}
	if got := getStructDBName(reflect.ValueOf(custom)); got != "custom_table" {
		t.Fatalf("getStructDBName custom = %q, want custom_table", got)
	}
	if got := getStructDBName(reflect.ValueOf(PlainUser{})); got != "plain_user" {
		t.Fatalf("getStructDBName plain = %q, want plain_user", got)
	}
	if got := getStructID(reflect.ValueOf(&custom)); got != 99 {
		t.Fatalf("getStructID custom = %d, want 99", got)
	}
	if got := getStructID(reflect.ValueOf(struct{ Name string }{})); got != 0 {
		t.Fatalf("getStructID missing = %d, want 0", got)
	}
}

const miniDBDriverName = "mx_minidb_stub_test"

func init() {
	sql.Register(miniDBDriverName, miniDBDriver{})
}

type miniDBDriver struct{}

func (miniDBDriver) Open(name string) (driver.Conn, error) {
	return miniDBConn{}, nil
}

type miniDBConn struct{}

func (miniDBConn) Prepare(query string) (driver.Stmt, error) {
	return nil, errors.New("not supported")
}
func (miniDBConn) Close() error { return nil }
func (miniDBConn) Begin() (driver.Tx, error) {
	return nil, errors.New("not supported")
}
func (miniDBConn) Ping(ctx context.Context) error {
	return nil
}
func (miniDBConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	switch {
	case query == "SELECT DATABASE()":
		return &miniRows{cols: []string{"DATABASE()"}, rows: [][]driver.Value{{[]byte("unit_schema")}}}, nil
	case strings.Contains(query, "information_schema.`COLUMNS`"):
		return &miniRows{cols: []string{"TABLE_SCHEMA", "TABLE_NAME", "COLUMN_NAME", "COLUMN_COMMENT", "COLUMN_TYPE", "DATA_TYPE", "IS_NULLABLE"}, rows: [][]driver.Value{
			{[]byte("unit_schema"), []byte("user"), []byte("id"), []byte(""), []byte("int"), []byte("int"), []byte("NO")},
			{[]byte("unit_schema"), []byte("user"), []byte("name"), []byte(""), []byte("varchar(20)"), []byte("varchar"), []byte("YES")},
		}}, nil
	default:
		return &miniRows{cols: []string{"v"}, rows: [][]driver.Value{{[]byte("1")}}}, nil
	}
}

type miniRows struct {
	cols []string
	rows [][]driver.Value
	idx  int
}

func (r *miniRows) Columns() []string { return r.cols }
func (r *miniRows) Close() error      { return nil }
func (r *miniRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.idx])
	r.idx++
	return nil
}

func TestCheckDBInitAndDBAccessor(t *testing.T) {
	raw, err := sql.Open(miniDBDriverName, "")
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()

	conf := Config{Timeout: time.Second, MaxIdleConns: 2, MaxOpenConns: 3}
	if err := checkDBInit(raw, conf); err != nil {
		t.Fatalf("checkDBInit() error = %v", err)
	}
	if err := checkDBInitContext(raw, conf); err != nil {
		t.Fatalf("checkDBInitContext() error = %v", err)
	}

	db := &DataBase{db: raw}
	if db.DB() != raw {
		t.Fatalf("DB() did not return raw handle")
	}
}
