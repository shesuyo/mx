package mx

import (
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
)

var (
	fixtureOnce sync.Once
	testDBErr   error
	UserTable   *Table
)

func integrationEnabled() bool {
	mode := os.Getenv("MX_MYSQL_BENCH")
	return os.Getenv("MX_INTEGRATION") == "1" && mode != "1" && mode != "generated" && os.Getenv("MX_MYSQL_TYPES") != "1"
}

func requireIntegrationDSN(tb testing.TB) string {
	tb.Helper()
	if !integrationEnabled() {
		tb.Skip("未启用集成测试，或正在运行只读基准、字段类型测试")
	}
	dsn := os.Getenv("MX_DSN")
	if dsn == "" {
		tb.Fatal("集成测试需要设置 MX_DSN")
	}
	return dsn
}

func checkIntegrationFixtureReset() error {
	if !integrationEnabled() || os.Getenv("MX_FIXTURE_RESET") != "1" {
		return errors.New("拒绝重建集成测试表。仅在确认 MX_DSN 指向可清空的专用测试库后设置 MX_INTEGRATION=1 和 MX_FIXTURE_RESET=1")
	}
	return nil
}

func setupIntegrationUserTable(dsn string) (*Table, error) {
	if err := checkIntegrationFixtureReset(); err != nil {
		return nil, err
	}
	db, err := NewDataBase(dsn)
	if err != nil {
		return nil, err
	}
	setupErr := prepareIntegrationFixture(db)
	if err := errors.Join(setupErr, db.DB().Close()); err != nil {
		return nil, err
	}
	// 重建后重新加载表结构。
	db, err = NewDataBase(dsn)
	if err != nil {
		return nil, err
	}
	if !db.HaveTable("user") {
		_ = db.DB().Close()
		return nil, errors.New("重建后未读取到 user 表结构")
	}
	return db.Table("user"), nil
}

func requireIntegrationUserTable(tb testing.TB) *Table {
	tb.Helper()
	dsn := requireIntegrationDSN(tb)
	// 只有实际运行依赖这些表的用例时才重建，同一测试进程只执行一次。
	fixtureOnce.Do(func() {
		UserTable, testDBErr = setupIntegrationUserTable(dsn)
	})
	if testDBErr != nil {
		tb.Fatalf("集成测试初始化失败：%v", testDBErr)
	}
	return UserTable
}

func requireUserColumns(tb testing.TB, columns ...string) *Table {
	tb.Helper()
	table := requireIntegrationUserTable(tb)
	missing := []string{}
	for _, column := range columns {
		if !table.HaveColumn(column) {
			missing = append(missing, column)
		}
	}
	if len(missing) > 0 {
		tb.Fatalf("集成测试 user 表缺少字段 %v", missing)
	}
	return table
}

//go:embed testdata/integration_fixture.sql
var integrationFixtureSQL string

func prepareIntegrationFixture(db *DataBase) error {
	if err := checkIntegrationFixtureReset(); err != nil {
		return err
	}
	if db == nil || db.DB() == nil || db.Schema == "" {
		return errors.New("未确认集成测试目标数据库，拒绝重建表")
	}

	for _, query := range splitFixtureSQL(integrationFixtureSQL) {
		if _, err := db.DB().Exec(query); err != nil {
			return fmt.Errorf("重建集成测试表失败：%w，SQL：%s", err, query)
		}
	}
	return nil
}

func splitFixtureSQL(sql string) []string {
	parts := strings.Split(sql, ";")
	statements := make([]string, 0, len(parts))
	for _, part := range parts {
		statement := strings.TrimSpace(part)
		if statement != "" {
			statements = append(statements, statement)
		}
	}
	return statements
}

func TestIntegrationFixtureResetGuard(t *testing.T) {
	for _, tt := range []struct {
		name, schema, integration, reset, bench, types string
	}{
		{"未授权测试库", "mx_test", "1", "", "", ""},
		{"库名包含test", "contest", "1", "0", "", ""},
		{"非精确开关", "mx_test", "1", "true", "", ""},
		{"未开启集成测试", "mx_test", "", "1", "", ""},
		{"未选择数据库", "", "1", "1", "", ""},
		{"只读基准", "mx_test", "1", "1", "1", ""},
		{"生成数据基准", "mx_test", "1", "1", "generated", ""},
		{"字段类型测试", "mx_test", "1", "1", "", "1"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("MX_INTEGRATION", tt.integration)
			t.Setenv("MX_FIXTURE_RESET", tt.reset)
			t.Setenv("MX_MYSQL_BENCH", tt.bench)
			t.Setenv("MX_MYSQL_TYPES", tt.types)
			db := resetCRUDStubDB(t)
			db.Schema = tt.schema
			if err := prepareIntegrationFixture(db); err == nil {
				t.Fatal("应拒绝重建测试表")
			}
			if len(crudQueries) != 0 || len(crudExecs) != 0 {
				t.Fatalf("拒绝重建时执行了 SQL %v %v", crudQueries, crudExecs)
			}
		})
	}
}

func TestIntegrationFixtureExplicitReset(t *testing.T) {
	t.Setenv("MX_INTEGRATION", "1")
	t.Setenv("MX_FIXTURE_RESET", "1")
	t.Setenv("MX_MYSQL_BENCH", "")
	t.Setenv("MX_MYSQL_TYPES", "")
	db := resetCRUDStubDB(t)
	if err := prepareIntegrationFixture(db); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(crudExecs, splitFixtureSQL(integrationFixtureSQL)) {
		t.Fatalf("重建语句与测试脚本不一致 %v", crudExecs)
	}

	crudExecs = nil
	crudExecErr = errors.New("模拟执行失败")
	if err := prepareIntegrationFixture(db); !errors.Is(err, crudExecErr) || len(crudExecs) != 1 {
		t.Fatalf("重建失败后应立即停止并返回原错误，执行次数 %d，错误 %v", len(crudExecs), err)
	}
}

func TestQuery1(t *testing.T) {
	requireIntegrationUserTable(t)
	sr := UserTable.Query("SELECT * FROM user WHERE id = ?", 2)
	for sr.rows.Next() {
		vals := make([]*sql.RawBytes, 7)
		for i := range 7 {
			vals[i] = &sql.RawBytes{}
		}
		t.Log(sr.Scan(&vals))
		t.Log(vals)
		for _, val := range vals {
			t.Log(val)
		}
	}
}

func TestQuery2(t *testing.T) {
	requireIntegrationUserTable(t)
	sr := UserTable.Query("SELECT * FROM user WHERE id IN (?,?,?)", 1, 2, 3)
	for sr.rows.Next() {
		cols, err := sr.rows.Columns()
		if err != nil {
			t.Fatal(err)
		}
		t.Log(cols)
		cts, err := sr.rows.ColumnTypes()
		if err != nil {
			t.Fatal(err)
		}
		for _, ct := range cts {
			length, _ := ct.Length()
			t.Log(ct.Name(), ct.DatabaseTypeName(), ct.ScanType().Name(), length)
		}
		vals := make([]*sql.RawBytes, len(cols))
		for i := range cols {
			vals[i] = &sql.RawBytes{}
		}
		t.Log(sr.Scan(&vals))
		t.Log(vals)
		for _, val := range vals {
			t.Log(val)
		}
	}
}

func TestQuery(t *testing.T) {
	requireIntegrationUserTable(t)
	sr := UserTable.Query("SELECT * FROM user WHERE id = ?", 2)
	for sr.rows.Next() {
		vals := make([]*sql.RawBytes, 7)
		for i := range 7 {
			vals[i] = &sql.RawBytes{}
		}
		t.Log(sr.Scan(&vals))
		t.Log(vals)
	}
}

func TestNewModelStruct(t *testing.T) {
	v := User{}
	ms, err := NewModelStruct(v)
	t.Log(ms, err)

	tests := []any{
		User{},
	}

	for _, test := range tests {
		_ = test
	}
}

func TestTableToStruct(t *testing.T) {
	requireIntegrationUserTable(t)
	u := User{}
	UserTable.Where("id = ?", 2).ToStruct(&u)
	if u.AfterFindCount != 1 {
		t.Fatal("AfterFind Err")
	}
}

func TestToStructSliceNested(t *testing.T) {
	requireIntegrationUserTable(t)
	us := []User{}
	UserTable.WithContext(WithDebug(t.Context())).Where("id IN(1,2)").ToStruct(&us)
	t.Log("user len:", len(us))

	for _, u := range us {
		t.Log(u.ID, u.Name, u.Weapon.Name)
		t.Log("gems len:", len(u.Gems))
	}
}

// TestToStruct 测试 ToStruct 方法（单个结构体）
func TestToStruct(t *testing.T) {
	requireIntegrationUserTable(t)
	var user User
	err := UserTable.Where("id = ?", 1).ToStruct(&user)
	if err != nil {
		t.Errorf("ToStruct failed: %v", err)
		return
	}
	t.Logf("ToStruct found user: %s (age: %d)", user.Name, user.Age)
}

// TestToStructSlice 测试 ToStruct 方法（切片）
func TestToStructSlice(t *testing.T) {
	requireUserColumns(t, "age")
	var users []User
	err := UserTable.Where("age > ?", 18).Limit(5).ToStruct(&users)
	if err != nil {
		t.Errorf("ToStruct slice failed: %v", err)
		return
	}
	t.Logf("ToStruct found %d users", len(users))
}

// TestWhere 测试 Where 方法
func TestWhere(t *testing.T) {
	requireUserColumns(t, "age")
	users := UserTable.Where("age > ?", 18).RowsMap()
	t.Logf("Found %d users with age > 18", len(users))
}

// TestIn 测试 In 方法
func TestIn(t *testing.T) {
	requireIntegrationUserTable(t)
	users := UserTable.In("id", 1, 2, 3).RowsMap()
	t.Logf("Found %d users with id IN (1,2,3)", len(users))
}

// TestNotIn 测试 NotIn 方法
func TestNotIn(t *testing.T) {
	requireIntegrationUserTable(t)
	users := UserTable.NotIn("id", 1, 2).RowsMap()
	t.Logf("Found %d users with id NOT IN (1,2)", len(users))
}

// TestOrderBy 测试 OrderBy 方法
func TestOrderBy(t *testing.T) {
	requireUserColumns(t, "age")
	users := UserTable.OrderBy("age", true).Limit(5).RowsMap()
	if len(users) > 0 {
		t.Logf("First user age: %s", users[0]["age"])
	}
}

// TestLimitOffset 测试 Limit 和 Offset 方法
func TestLimitOffset(t *testing.T) {
	requireIntegrationUserTable(t)
	users := UserTable.Limit(5).Offset(2).RowsMap()
	t.Logf("Found %d users with LIMIT 5 OFFSET 2", len(users))
}

// TestPage 测试 Page 方法
func TestPage(t *testing.T) {
	requireIntegrationUserTable(t)
	users := UserTable.Page(10, 2).RowsMap()
	t.Logf("Found %d users on page 2 with limit 10", len(users))
}

// TestFields 测试 Fields 方法
func TestFields(t *testing.T) {
	requireUserColumns(t, "id", "name", "age")
	users := UserTable.Fields("id", "name", "age").Limit(3).RowsMap()
	if len(users) > 0 {
		// 验证只返回了指定的字段
		for k := range users[0] {
			if k != "id" && k != "name" && k != "age" {
				t.Errorf("Unexpected field: %s", k)
			}
		}
	}
}

// TestCount 测试 Count 方法
func TestCount(t *testing.T) {
	requireIntegrationUserTable(t)
	count := UserTable.Count()
	t.Logf("Total users: %d", count)
}

// TestGroupBy 测试 GroupBy 方法
func TestGroupBy(t *testing.T) {
	requireUserColumns(t, "age")
	results := UserTable.Fields("age", "COUNT(*) AS total").Group("age").RowsMap()
	t.Logf("Found %d age groups", len(results))
	for _, r := range results {
		t.Logf("Age: %s, Count: %s", r["age"], r["total"])
	}
}

// TestWhereLike 测试 WhereLike 方法
func TestWhereLike(t *testing.T) {
	requireUserColumns(t, "name")
	users := UserTable.WhereLike("name", "test").Limit(5).RowsMap()
	t.Logf("Found %d users with name containing 'test'", len(users))
}

// TestWhereLikeLeft 测试 WhereLikeLeft 方法
func TestWhereLikeLeft(t *testing.T) {
	requireUserColumns(t, "name")
	users := UserTable.WhereLikeLeft("name", "john").Limit(5).RowsMap()
	t.Logf("Found %d users with name ending with 'john'", len(users))
}

// TestWhereLikeRight 测试 WhereLikeRight 方法
func TestWhereLikeRight(t *testing.T) {
	requireUserColumns(t, "name")
	users := UserTable.WhereLikeRight("name", "john").Limit(5).RowsMap()
	t.Logf("Found %d users with name starting with 'john'", len(users))
}

// TestMustIn 测试 MustIn 方法（空参数应返回空结果）
func TestMustIn(t *testing.T) {
	requireIntegrationUserTable(t)
	users := UserTable.MustIn("id").RowsMap()
	if len(users) != 0 {
		t.Errorf("MustIn with empty args should return empty result, got %d", len(users))
	}
}

// TestJoins 测试 Joins 方法
func TestJoins(t *testing.T) {
	requireUserColumns(t, "id", "name")
	if !UserTable.HaveTable("weapon") {
		t.Fatal("缺少集成测试关联表")
	}
	// 假设有 weapon 表
	users := UserTable.Joins("weapon").Fields("user.id", "user.name", "weapon.name AS weapon_name").Limit(5).RowsMap()
	t.Logf("Found %d users with weapon join", len(users))
	for _, u := range users {
		t.Logf("User: %s, Weapon: %s", u["name"], u["weapon_name"])
	}
}

// TestParse 测试 Parse 方法
func TestParse(t *testing.T) {
	requireUserColumns(t, "age")
	query, args := UserTable.Where("age > ?", 18).Limit(5).Parse()
	t.Logf("Parsed query: %s", query)
	t.Logf("Parsed args: %v", args)
}

func TestIsDeletedIsOrdinaryField(t *testing.T) {
	table := requireUserColumns(t, "is_deleted")

	row := table.WhereID(6).RowMap()
	if row.NotFound() || row["is_deleted"] != "1" {
		t.Fatalf("query should not implicitly filter is_deleted: %#v", row)
	}

	conditions := map[string]any{"id": 6}
	row = table.Read(conditions)
	if row.NotFound() || row["is_deleted"] != "1" {
		t.Fatalf("Read should treat is_deleted as an ordinary field: %#v", row)
	}
	if _, ok := conditions["is_deleted"]; ok {
		t.Fatalf("Read mutated conditions with is_deleted: %#v", conditions)
	}
}

// TestExplain 测试 Explain 方法
func TestExplain(t *testing.T) {
	requireIntegrationUserTable(t)
	explain := UserTable.Where("id = ?", 1).Explain(false)
	t.Logf("Explain result: %+v", explain)
}

// TestCreate 测试 Create 方法
func TestCreate(t *testing.T) {
	requireUserColumns(t, "name", "age", "uid")
	data := map[string]any{
		"name": "test_user",
		"age":  25,
		"uid":  9999,
	}
	id, err := UserTable.Create(data)
	if err != nil {
		t.Errorf("Create failed: %v", err)
		return
	}
	t.Logf("Created user with ID: %d", id)

	// 清理测试数据
	UserTable.DeleteID(id)
}

func TestMySQLTableUpsert(t *testing.T) {
	testDSN := requireIntegrationDSN(t)
	// 独立连接池始终使用同一连接，关闭时自动释放临时表。
	database, err := NewDataBase(testDSN, Config{MaxIdleConns: 1, MaxOpenConns: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { database.DB().Close() })
	if err := database.Exec(`CREATE TEMPORARY TABLE mx_upsert_subscription (
		id BIGINT PRIMARY KEY AUTO_INCREMENT, cid INT NOT NULL, uid INT NOT NULL,
		times INT NOT NULL, source VARCHAR(20) NOT NULL, UNIQUE KEY (cid, uid)
	) ENGINE=InnoDB`).Err(); err != nil {
		t.Fatal(err)
	}
	table := database.Table("mx_upsert_subscription")
	row := map[string]any{
		"cid":    1,
		"uid":    2,
		"times":  1,
		"source": "first",
	}
	if err := table.Upsert(row, "times"); err != nil {
		t.Fatal(err)
	}
	var firstID int64
	if err := database.DB().QueryRow("SELECT id FROM mx_upsert_subscription").Scan(&firstID); err != nil {
		t.Fatal(err)
	}
	row["times"] = 0
	row["source"] = "later"
	for range 2 {
		if err := table.UpsertContext(t.Context(), row, "times"); err != nil {
			t.Fatal(err)
		}
	}
	var count, times int
	var id int64
	var source string
	if err := database.DB().QueryRow("SELECT COUNT(*), MIN(id), MIN(times), MIN(source) FROM mx_upsert_subscription").Scan(&count, &id, &times, &source); err != nil {
		t.Fatal(err)
	}
	if count != 1 || id != firstID || times != 0 || source != "first" {
		t.Fatalf("Upsert count=%d id=%d times=%d source=%q, first ID=%d", count, id, times, source, firstID)
	}
}

func TestMySQLTransaction(t *testing.T) {
	testDSN := requireIntegrationDSN(t)
	// MySQL 临时表只有创建它的连接能看到。测试只开一条连接，建表、执行事务和检查结果都用它。
	database, err := NewDataBase(testDSN, Config{MaxIdleConns: 1, MaxOpenConns: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { database.DB().Close() })
	if err := database.Exec(`CREATE TEMPORARY TABLE mx_tx_entry (
		id INT PRIMARY KEY AUTO_INCREMENT, code INT NOT NULL UNIQUE, label VARCHAR(30) NOT NULL
	) ENGINE=InnoDB`).Err(); err != nil {
		t.Fatal(err)
	}
	table := database.Table("mx_tx_entry")
	rollback := errors.New("撤销业务操作")
	for _, abort := range []bool{true, false} {
		err := database.TransactionContext(t.Context(), func(tx *Tx) error {
			entries := table.WithTx(tx)
			row := map[string]any{
				"code":  1,
				"label": "first",
			}
			id, err := entries.Create(row, "code")
			if err != nil {
				return err
			}
			if _, err = entries.Creates([]map[string]any{
				{
					"code":  2,
					"label": "second",
				},
			}); err != nil {
				return err
			}
			if _, err = entries.Update(map[string]any{
				"id":    id,
				"label": "updated",
			}); err != nil {
				return err
			}
			row["label"] = "upserted"
			if err = entries.Upsert(row, "label"); err != nil {
				return err
			}
			if _, err = entries.Delete(map[string]any{
				"code": 2,
			}); err != nil {
				return err
			}
			if err = tx.Exec("UPDATE mx_tx_entry SET label = CONCAT(label, ?) WHERE id = ?", "!", id).Err(); err != nil {
				return err
			}
			got, err := entries.Fields("id", "label").WhereID(id).RowMap()
			if err != nil || got["label"] != "upserted!" {
				t.Fatalf("事务内读表 %v, %v", got, err)
			}
			var count struct{ Total int }
			if err = tx.Query("SELECT COUNT(*) AS total FROM mx_tx_entry").Struct(&count); err != nil || count.Total != 1 {
				t.Fatalf("事务内原始 SQL %v, %v", count, err)
			}
			if abort {
				return rollback
			}
			return nil
		})
		if abort && err != rollback || !abort && err != nil {
			t.Fatalf("事务结束 abort=%v, err=%v", abort, err)
		}
		rows, err := table.RowsMapE()
		if err != nil || (abort && len(rows) != 0) || (!abort && (len(rows) != 1 || rows[0]["label"] != "upserted!")) {
			t.Fatalf("事务结束后 abort=%v, rows=%v, err=%v", abort, rows, err)
		}
	}
}

func TestMySQLTransactionUnboundTable(t *testing.T) {
	users := requireUserColumns(t, "id", "name")
	var plainID, boundID int
	t.Cleanup(func() {
		for _, id := range []int{plainID, boundID} {
			if id > 0 {
				if _, err := users.DeleteID(id); err != nil {
					t.Errorf("清理测试记录 %d 失败 %v", id, err)
				}
			}
		}
	})
	rollback := errors.New("仅撤销绑定到事务的写入")
	err := users.TransactionContext(t.Context(), func(tx *Tx) error {
		bound := users.WithTx(tx)
		var err error
		boundID, err = bound.Create(map[string]any{
			"name": "mx_tx_rollback",
		})
		if err != nil {
			return err
		}
		plainID, err = users.Create(map[string]any{
			"name": "mx_tx_keep",
		})
		if err != nil {
			return err
		}
		return rollback
	})
	if err != rollback {
		t.Fatal(err)
	}
	rows, err := users.In("id", plainID, boundID).RowsMapE()
	if err != nil || len(rows) != 1 || rows[0].Int("id") != plainID || rows[0]["name"] != "mx_tx_keep" {
		t.Fatalf("回滚后普通表应仅保留 %d，实际 %v, %v", plainID, rows, err)
	}
}

// TestUpdate 测试 Update 方法
func TestUpdate(t *testing.T) {
	requireUserColumns(t, "name", "age", "uid")
	// 先创建一个测试用户
	data := map[string]any{
		"name": "update_test",
		"age":  30,
		"uid":  9998,
	}
	id, err := UserTable.Create(data)
	if err != nil {
		t.Fatalf("创建测试用户失败：%v", err)
	}

	// 更新用户
	updateData := map[string]any{
		"id":   id,
		"name": "updated_user",
		"age":  35,
	}
	affected, err := UserTable.Update(updateData)
	if err != nil {
		t.Errorf("Update failed: %v", err)
	} else {
		t.Logf("Update affected %d rows", affected)
	}

	// 清理
	UserTable.DeleteID(id)
}

// TestDelete 测试 Delete 方法
func TestDelete(t *testing.T) {
	requireUserColumns(t, "name", "age", "uid")
	// 先创建一个测试用户
	data := map[string]any{
		"name": "delete_test",
		"age":  40,
		"uid":  9997,
	}
	id, err := UserTable.Create(data)
	if err != nil {
		t.Fatalf("创建测试用户失败：%v", err)
	}

	// 删除用户
	affected, err := UserTable.Delete(map[string]any{"id": id})
	if err != nil {
		t.Errorf("Delete failed: %v", err)
	} else {
		t.Logf("Delete affected %d rows", affected)
	}
	if remaining := UserTable.Query("SELECT COUNT(*) FROM `user` WHERE id = ?", id).Int(); remaining != 0 {
		t.Fatalf("Delete should physically remove the row, remaining=%d", remaining)
	}
}

// TestRead 测试 Read 方法
func TestRead(t *testing.T) {
	requireIntegrationUserTable(t)
	user := UserTable.Read(map[string]any{"id": 1})
	if user.HaveRecord() {
		t.Logf("Found user: %s", user["name"])
	} else {
		t.Log("No user found with id=1")
	}
}

// TestReads 测试 Reads 方法
func TestReads(t *testing.T) {
	requireUserColumns(t, "age")
	users := UserTable.Reads(map[string]any{"age": 25})
	t.Logf("Found %d users with age=25", len(users))
}

// TestIDIn 测试 IDIn 方法
func TestIDIn(t *testing.T) {
	requireIntegrationUserTable(t)
	sr := UserTable.IDIn(1, 2, 3)
	defer sr.rows.Close()

	count := 0
	for sr.rows.Next() {
		count++
	}
	t.Logf("IDIn found %d rows", count)
}

// TestIDRow 测试 IDRow 方法
func TestIDRow(t *testing.T) {
	requireIntegrationUserTable(t)
	user := UserTable.IDRow(1)
	if user.HaveRecord() {
		t.Logf("IDRow found user: %s", user["name"])
	} else {
		t.Log("IDRow: No user found with id=1")
	}
}

// TestMaxID 测试 MaxID 方法
func TestMaxID(t *testing.T) {
	requireIntegrationUserTable(t)
	maxID := UserTable.MaxID()
	t.Logf("Max ID in user table: %d", maxID)
}

// TestAutoIncrement 测试 AutoIncrement 方法
func TestAutoIncrement(t *testing.T) {
	requireIntegrationUserTable(t)
	autoInc := UserTable.AutoIncrement()
	t.Logf("Auto increment value: %d", autoInc)
}

// TestClone 测试 Clone 方法
func TestClone(t *testing.T) {
	requireIntegrationUserTable(t)
	cloned := UserTable.Clone()
	if cloned.Name() != UserTable.Name() {
		t.Error("Cloned table has different name")
	}
	cloned.Where("age > ?", 18)
	// 原表不应受到影响
	t.Log("Clone test passed")
}

// TestSaveCreate 测试 Save 方法（创建）
func TestSaveCreate(t *testing.T) {
	requireUserColumns(t, "name", "age", "uid")
	user := User{
		Name: "save_test_create",
		Age:  28,
		UID:  9996,
	}
	resp, err := UserTable.Save(&user)
	if err != nil {
		t.Errorf("Save create failed: %v", err)
		return
	}
	t.Logf("Save created user with ID: %d", resp.ID)

	// 清理
	UserTable.DeleteID(resp.ID)
}

// TestSaveUpdate 测试 Save 方法（更新）
func TestSaveUpdate(t *testing.T) {
	requireUserColumns(t, "name", "age", "uid")
	// 先创建一个用户
	user := User{
		Name: "save_test_update",
		Age:  29,
		UID:  9995,
	}
	if _, err := UserTable.Save(&user); err != nil {
		t.Fatalf("创建测试用户失败：%v", err)
	}

	// 更新用户
	user.Name = "updated_by_save"
	user.Age = 31
	resp, err := UserTable.Save(&user)
	if err != nil {
		t.Errorf("Save update failed: %v", err)
	} else {
		t.Logf("Save updated user, rows affected: %d", resp.RowsAffect)
	}

	// 清理
	UserTable.DeleteID(user.ID)
}

// TestSearchInt 测试 Int 方法
func TestSearchInt(t *testing.T) {
	requireIntegrationUserTable(t)
	count := UserTable.Fields("COUNT(*) AS total").Int()
	t.Logf("Count result: %d", count)
}

// TestSearchString 测试 String 方法
func TestSearchString(t *testing.T) {
	requireUserColumns(t, "name")
	name := UserTable.Where("id = ?", 1).Fields("name").String()
	t.Logf("String result: %s", name)
}

// TestFloat 测试 Float 方法
func TestFloat(t *testing.T) {
	requireUserColumns(t, "age")
	// 假设有一个 float 类型的字段
	avgAge := UserTable.Fields("AVG(age) AS avg_age").Float("avg_age")
	t.Logf("Average age: %f", avgAge)
}

// TestBool 测试 Bool 方法
func TestBool(t *testing.T) {
	requireIntegrationUserTable(t)
	hasUsers := UserTable.Fields("COUNT(*) AS total").Bool()
	t.Logf("Has users: %v", hasUsers)
}

// TestRowMap 测试 RowMap 方法
func TestRowMap(t *testing.T) {
	requireUserColumns(t, "id", "name", "age")
	row := UserTable.Where("id = ?", 1).Fields("id", "name", "age").RowMap()
	if row.HaveRecord() {
		t.Logf("RowMap: id=%s, name=%s, age=%s", row["id"], row["name"], row["age"])
	}
}

// TestRowsMap 测试 RowsMap 方法
func TestRowsMap(t *testing.T) {
	requireIntegrationUserTable(t)
	rows := UserTable.Limit(5).RowsMap()
	t.Logf("RowsMap found %d rows", len(rows))
}

// TestRowMapInterface 测试 RowMapInterface 方法
func TestRowMapInterface(t *testing.T) {
	requireIntegrationUserTable(t)
	row := UserTable.Where("id = ?", 1).RowMapInterface()
	t.Logf("RowMapInterface: %v", row)
}

// TestRowsMapInterface 测试 RowsMapInterface 方法
func TestRowsMapInterface(t *testing.T) {
	requireIntegrationUserTable(t)
	rows := UserTable.Limit(5).RowsMapInterface()
	t.Logf("RowsMapInterface found %d rows", len(rows))
}

// TestDoubleSlice 测试 DoubleSlice 方法
func TestDoubleSlice(t *testing.T) {
	requireIntegrationUserTable(t)
	cols, data := UserTable.Limit(5).DoubleSlice()
	t.Logf("DoubleSlice: %d columns, %d rows", len(cols), len(data))
}

// TestRowMapMethods 测试 RowMap 方法
func TestRowMapMethods(t *testing.T) {
	requireUserColumns(t, "name", "age")
	row := UserTable.Where("id = ?", 1).RowMap()

	// 测试 Int 方法
	age := row.Int("age")
	t.Logf("Age from Int(): %d", age)

	// 测试 Float64 方法
	ageFloat := row.Float64("age")
	t.Logf("Age from Float64(): %f", ageFloat)

	// 测试 HaveRecord 方法
	if row.HaveRecord() {
		t.Log("HaveRecord: true")
	}

	// 测试 NotFound 方法
	if !row.NotFound() {
		t.Log("NotFound: false")
	}

	// 测试 Copy 方法
	copied := row.Copy()
	t.Logf("Copied row has %d fields", len(copied))

	// 测试 FieldDefault 方法
	unknown := row.FieldDefault("unknown_field", "default_value")
	t.Logf("FieldDefault for unknown field: %s", unknown)
}

// TestRowsMapMethods 测试 RowsMap 方法
func TestRowsMapMethods(t *testing.T) {
	requireUserColumns(t, "name", "age")
	rows := UserTable.Limit(10).RowsMap()

	// 测试 Len 方法
	t.Logf("RowsMap Len: %d", rows.Len())

	// 测试 First 方法
	first := rows.First()
	if first.HaveRecord() {
		t.Logf("First row name: %s", first["name"])
	}

	// 测试 PluckInt 方法
	ages := rows.PluckInt("age")
	t.Logf("Plucked %d ages", len(ages))

	// 测试 PluckString 方法
	names := rows.PluckString("name")
	t.Logf("Plucked %d names", len(names))

	// 测试 Sum 方法
	totalAge := rows.Sum("age")
	t.Logf("Sum of ages: %d", totalAge)

	// 测试 MapIndex 方法
	byAge := rows.MapIndex("age")
	t.Logf("Grouped by age: %d groups", len(byAge))

	// 测试 Unique 方法
	uniqueNames := rows.Unique("name")
	t.Logf("Unique names: %d", len(uniqueNames))

	// 测试 Filter 方法
	filtered := rows.Filter("age", "25")
	t.Logf("Filtered by age=25: %d rows", len(filtered))
}

// TestRowsMapSort 测试 RowsMap 排序方法
func TestRowsMapSort(t *testing.T) {
	requireUserColumns(t, "name", "age")
	rows := UserTable.Limit(10).RowsMap()

	// 测试 Sort 方法
	sorted := rows.Sort("name", false)
	t.Logf("Sorted %d rows by name ASC", len(*sorted))

	// 测试 SortInt 方法
	sortedInt := rows.SortInt("age", true)
	t.Logf("Sorted %d rows by age DESC", len(*sortedInt))
}
