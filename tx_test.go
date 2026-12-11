package mx

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

type txTestCall struct {
	conn  *txTestConn
	inTx  bool
	ctx   context.Context
	query string
	args  []driver.NamedValue
}

// txTestDriver 统计成功写入的次数。事务里的写入先记在当前连接上，提交后其他连接才能查到。
type txTestDriver struct {
	sync.Mutex
	calls     []txTestCall
	committed int
	beginErr  error
	commitErr error
	queryErr  error
	execErr   error
	count     driver.Value
}

type txTestConn struct {
	d       *txTestDriver
	active  bool
	pending int
}

func txTestDatabase(t *testing.T) (*DataBase, *txTestDriver) {
	t.Helper()
	d := &txTestDriver{count: int64(0)}
	raw := sql.OpenDB(d)
	t.Cleanup(func() { _ = raw.Close() })
	return &DataBase{
		db:     raw,
		Schema: "unit_schema",
		mm:     new(sync.RWMutex),
		tableColumns: map[string]Columns{
			"user": {"id": {Name: "id"}, "name": {Name: "name"}},
		},
	}, d
}

func (d *txTestDriver) Driver() driver.Driver { return d }
func (d *txTestDriver) Open(string) (driver.Conn, error) {
	return &txTestConn{d: d}, nil
}
func (d *txTestDriver) Connect(context.Context) (driver.Conn, error) { return d.Open("") }
func (c *txTestConn) Close() error                                   { return nil }
func (c *txTestConn) Prepare(string) (driver.Stmt, error)            { return nil, driver.ErrSkip }
func (c *txTestConn) record(ctx context.Context, q string, args []driver.NamedValue) {
	c.d.calls = append(c.d.calls, txTestCall{c, c.active, ctx, q, args})
}
func (c *txTestConn) Begin() (driver.Tx, error) {
	c.d.Lock()
	defer c.d.Unlock()
	c.record(context.TODO(), "BEGIN", nil)
	if c.d.beginErr != nil {
		return nil, c.d.beginErr
	}
	c.active = true
	return c, nil
}
func (c *txTestConn) Commit() error {
	c.d.Lock()
	defer c.d.Unlock()
	c.record(context.TODO(), "COMMIT", nil)
	if c.d.commitErr == nil {
		c.d.committed += c.pending
	}
	c.active, c.pending = false, 0
	return c.d.commitErr
}
func (c *txTestConn) Rollback() error {
	c.d.Lock()
	defer c.d.Unlock()
	c.record(context.TODO(), "ROLLBACK", nil)
	c.active, c.pending = false, 0
	return nil
}
func (c *txTestConn) ExecContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	c.d.Lock()
	defer c.d.Unlock()
	c.record(ctx, q, args)
	if c.d.execErr != nil {
		return nil, c.d.execErr
	}
	if c.active {
		c.pending++
	} else {
		c.d.committed++
	}
	return sqlResultStub{id: 17, rows: 2}, nil
}
func (c *txTestConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	c.d.Lock()
	defer c.d.Unlock()
	c.record(ctx, q, args)
	if c.d.queryErr != nil {
		return nil, c.d.queryErr
	}
	switch {
	case q == columnsQuery:
		return crudRowsFromValues([]string{"COLUMN_NAME"}, [][]driver.Value{{"id"}, {"name"}}), nil
	case strings.Contains(q, "COUNT(*)"):
		return crudRowsFor([]string{"total"}, []driver.Value{c.d.count}), nil
	case q == "SELECT empty":
		return crudRowsFromValues([]string{"id"}, nil), nil
	}
	return crudRowsFor([]string{"id", "visible"}, []driver.Value{int64(17), int64(c.d.committed + c.pending)}), nil
}

func TestTransactionMixedTableAndSQL(t *testing.T) {
	db, d := txTestDatabase(t)
	logs := &loggerV2{}
	db.log = logs
	user := db.Table("user")
	base := user.Where("cid = ?", 7)
	ctx := t.Context()
	var saved *Tx
	var bound *TxTable
	err := db.TransactionContext(ctx, func(tx *Tx) error {
		saved = tx
		bound = base.WithTx(tx)
		row := map[string]any{
			"name": "alice",
		}
		if id, err := bound.Create(row, "name"); err != nil || id != 17 {
			t.Fatalf("Create = %d, %v", id, err)
		}
		if n, err := bound.Creates([]map[string]any{row, row}); err != nil || n != 2 {
			t.Fatalf("Creates = %d, %v", n, err)
		}
		update := map[string]any{
			"name": "bob",
			"code": 3,
		}
		if n, err := bound.Update(update, "code"); err != nil || n != 2 || update["code"] != 3 {
			t.Fatalf("Update = %d, %v, row=%v", n, err, update)
		}
		if n, err := bound.Delete(map[string]any{
			"id": 17,
		}); err != nil || n != 2 {
			t.Fatalf("Delete = %d, %v", n, err)
		}
		if err := user.WithTx(tx).Upsert(row, "name"); err != nil {
			return err
		}
		if n, err := tx.Exec("UPDATE audit SET id = ?", 17).RowsAffected(); err != nil || n != 2 {
			t.Fatalf("Exec = %d, %v", n, err)
		}
		if r, err := tx.Query("SELECT visible").RowMap(); err != nil || r["visible"] != "6" {
			t.Fatalf("Query = %v, %v", r, err)
		}
		branch := bound.Fields("id").WhereID(17).OrderBy("id", true).Limit(1)
		if r, err := branch.RowMap(); err != nil || r["visible"] != "6" {
			t.Fatalf("RowMap = %v, %v", r, err)
		}
		if rs, err := bound.RowsMap(); err != nil || len(rs) != 1 || rs[0]["visible"] != "6" {
			t.Fatalf("RowsMap = %v, %v", rs, err)
		}
		var dst struct{ Visible int }
		if err := bound.Struct(&dst); err != nil || dst.Visible != 6 {
			t.Fatalf("Struct = %v, %v", dst, err)
		}
		if err := bound.MustIn("id").Struct(new([]*struct{ Visible int })); !errors.Is(err, ErrNotSupportType) {
			t.Fatalf("TxTable.Struct pointer slice error = %v", err)
		}
		if r := base.RowMap(); r["visible"] != "0" {
			t.Fatalf("普通查询读到了未提交的数据 %v", r)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if r, err := base.RowMapE(); err != nil || r["visible"] != "6" {
		t.Fatalf("提交后 %v, %v", r, err)
	}
	if _, err := bound.MustIn("id").RowMap(); !errors.Is(err, sql.ErrTxDone) {
		t.Fatalf("回调后的空查询 %v", err)
	}
	if _, err := bound.Creates(nil); !errors.Is(err, sql.ErrTxDone) {
		t.Fatalf("回调后的空批次 %v", err)
	}
	if err := saved.Exec("UPDATE audit SET id = 9").Err(); !errors.Is(err, sql.ErrTxDone) {
		t.Fatalf("回调后的原始 SQL %v", err)
	}

	baseSQL := "SELECT * FROM `user` WHERE cid = ?"
	want := []string{
		"BEGIN", "SELECT COUNT(*) AS total FROM `user` WHERE `name` = ?",
		"INSERT INTO `user` ( `name`) VALUES (?)", "INSERT INTO `user` (`name`) VALUES (?),(?)",
		"UPDATE `user` SET  `name` = ?  WHERE `code` = ?  LIMIT 1", "DELETE FROM `user` WHERE  `id` = ?",
		"INSERT INTO `user` (`name`) VALUES (?) ON DUPLICATE KEY UPDATE `name` = ?",
		"UPDATE audit SET id = ?", "SELECT visible",
		"SELECT `user`.`id` FROM `user` WHERE (cid = ?) AND (user.id = ?) ORDER BY id DESC LIMIT ?",
		baseSQL, baseSQL, baseSQL, "COMMIT", baseSQL,
	}
	if len(d.calls) != len(want) || len(logs.queries) != len(want)-2 {
		t.Fatalf("SQL 调用 %v，日志 %d", d.calls, len(logs.queries))
	}
	for i, call := range d.calls {
		if strings.Join(strings.Fields(call.query), " ") != strings.Join(strings.Fields(want[i]), " ") {
			t.Errorf("SQL[%d] = %q, want %q", i, call.query, want[i])
		}
		if i >= 1 && i <= 11 && (!call.inTx || call.conn != d.calls[0].conn || call.ctx != ctx) {
			t.Errorf("SQL[%d] 未使用同一事务连接或上下文", i)
		}
		if (i == 12 || i == 14) && call.inTx {
			t.Errorf("普通查询 SQL[%d] 进入了事务", i)
		}
	}
	if got := d.calls[9].args; len(got) != 3 || got[0].Value != int64(7) || got[1].Value != int64(17) || got[2].Value != int64(1) {
		t.Errorf("派生查询参数 %v", got)
	}
}

func TestTransactionUnboundTable(t *testing.T) {
	db, d := txTestDatabase(t)
	table := db.Table("user")
	rollback := errors.New("撤销事务写入")
	err := db.Transaction(func(tx *Tx) error {
		bound := table.WithTx(tx)
		if _, err := bound.Create(map[string]any{
			"name": "回滚",
		}); err != nil {
			return err
		}
		if _, err := table.Create(map[string]any{
			"name": "保留",
		}); err != nil {
			return err
		}
		if row := table.RowMap(); row["visible"] != "1" {
			t.Fatalf("普通表读取 %v", row)
		}
		if row, err := bound.RowMap(); err != nil || row["visible"] != "2" {
			t.Fatalf("事务表读取 %v, %v", row, err)
		}
		return rollback
	})
	if err != rollback || d.committed != 1 {
		t.Fatalf("回滚后已提交 %d 笔，错误 %v", d.committed, err)
	}
	for _, call := range d.calls {
		if strings.HasPrefix(call.query, "INSERT") && call.inTx != (call.args[0].Value == "回滚") {
			t.Fatalf("写入使用了错误的连接 %#v", call)
		}
	}
	if row := table.RowMap(); row["visible"] != "1" {
		t.Fatalf("回滚后普通表读取 %v", row)
	}
}

func TestTransactionCreateErrors(t *testing.T) {
	db, d := txTestDatabase(t)
	table := db.Table("user")
	row := map[string]any{
		"name": "alice",
	}
	failure := errors.New("驱动错误")
	err := db.Transaction(func(tx *Tx) error {
		bound := table.WithTx(tx)
		d.queryErr = failure
		if id, err := table.Create(row, "name"); id != 0 || err != failure {
			t.Fatalf("普通表查重失败，返回 %d, %v", id, err)
		}
		if _, err := bound.Create(row, "name"); err != failure {
			t.Fatalf("事务查重未返回原错误 %v", err)
		}
		d.queryErr = nil
		d.execErr = failure
		if _, err := table.Create(row); err != ErrExec {
			t.Fatalf("普通表写入错误 %v", err)
		}
		_, err := bound.Create(row)
		return err
	})
	if err != failure || d.committed != 0 {
		t.Fatalf("查重或写入失败后已提交 %d 笔，错误 %v", d.committed, err)
	}
}

func TestTransactionLifecycle(t *testing.T) {
	want := errors.New("事务测试错误")
	t.Run("begin", func(t *testing.T) {
		db, d := txTestDatabase(t)
		d.beginErr = want
		if err := db.Transaction(func(*Tx) error { t.Fatal("不应进入回调"); return nil }); err != want {
			t.Fatalf("开启失败 %v", err)
		}
	})
	t.Run("callback", func(t *testing.T) {
		db, d := txTestDatabase(t)
		if err := db.Transaction(func(tx *Tx) error {
			if err := tx.Exec("first").Err(); err != nil {
				return err
			}
			d.execErr = want
			_, err := db.Table("user").WithTx(tx).Update(map[string]any{
				"id":   1,
				"name": "bob",
			})
			return err
		}); err != want || d.committed != 0 || d.calls[len(d.calls)-1].query != "ROLLBACK" {
			t.Fatalf("写入失败 %v, %v", err, d.calls)
		}
	})
	t.Run("panic", func(t *testing.T) {
		db, d := txTestDatabase(t)
		defer func() {
			if got := recover(); got != want || d.committed != 0 || d.calls[len(d.calls)-1].query != "ROLLBACK" {
				t.Fatalf("panic = %v, %v", got, d.calls)
			}
		}()
		_ = db.Transaction(func(tx *Tx) error {
			if err := tx.Exec("first").Err(); err != nil {
				return err
			}
			panic(want)
		})
	})
	t.Run("commit", func(t *testing.T) {
		db, d := txTestDatabase(t)
		d.commitErr = want
		if err := db.Transaction(func(tx *Tx) error { return tx.Exec("first").Err() }); err != want ||
			d.committed != 0 || d.calls[len(d.calls)-1].query != "COMMIT" {
			t.Fatalf("提交失败 %v, %v", err, d.calls)
		}
	})
	t.Run("cancel", func(t *testing.T) {
		db, _ := txTestDatabase(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		err := db.TransactionContext(ctx, func(tx *Tx) error {
			if err := tx.Exec("first").Err(); err != nil {
				return err
			}
			cancel()
			if err := tx.Exec("second").Err(); !errors.Is(err, context.Canceled) {
				t.Fatalf("已取消的写入 %v", err)
			}
			if _, err := db.Table("user").WithTx(tx).MustIn("id").RowsMap(); !errors.Is(err, context.Canceled) {
				t.Fatalf("已取消的空查询 %v", err)
			}
			return nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("已取消的事务 %v", err)
		}
	})
}

func TestTransactionBindingAndReadErrors(t *testing.T) {
	db, d := txTestDatabase(t)
	other, otherDriver := txTestDatabase(t)
	want := errors.New("查询失败")
	err := db.Transaction(func(tx *Tx) error {
		bad := other.Table("user").WithTx(tx)
		if _, err := bad.WhereID(1).RowMap(); !errors.Is(err, ErrArgs) {
			t.Fatalf("跨库查询 %v", err)
		}
		if _, err := bad.Create(nil); !errors.Is(err, ErrArgs) {
			t.Fatalf("跨库写入 %v", err)
		}
		if _, err := db.Table("user").WithTx(nil).Delete(nil); !errors.Is(err, ErrArgs) {
			t.Fatalf("空事务 %v", err)
		}
		user := db.Table("user").WithTx(tx)
		if _, ok := any(user).(interface{ RowMapE() (RowMap, error) }); ok {
			t.Fatal("事务表不应暴露 RowMapE")
		}
		if _, ok := any(user).(interface{ RowsMapE() (RowsMap, error) }); ok {
			t.Fatal("事务表不应暴露 RowsMapE")
		}
		if r, err := user.MustIn("id").RowMap(); err != nil || r == nil || len(r) != 0 {
			t.Fatalf("空查询 %v, %v", r, err)
		}
		if err := user.WhereID(1).Upsert(nil); !errors.Is(err, ErrArgs) {
			t.Fatalf("带 Where 的 Upsert %v", err)
		}
		if len(otherDriver.calls) != 0 || len(d.calls) != 1 {
			t.Fatalf("不应执行 SQL %v, %v", otherDriver.calls, d.calls)
		}
		if r, err := tx.Query("SELECT empty").RowMap(); err != nil || r == nil || len(r) != 0 {
			t.Fatalf("无记录 %v, %v", r, err)
		}
		d.count = int64(1)
		row := map[string]any{
			"name": "bob",
		}
		if _, err := user.Create(row, "name"); !errors.Is(err, ErrInsertRepeat) {
			t.Fatalf("重复写入 %v", err)
		}
		d.count = "bad"
		if _, err := user.Create(row, "name"); err == nil {
			t.Fatal("查重扫描应返回错误")
		}
		d.queryErr = want
		if _, err := user.RowsMap(); err != want {
			t.Fatalf("查询错误 %v", err)
		}
		_, err := user.Create(row, "name")
		return err
	})
	if err != want || d.committed != 0 || d.calls[len(d.calls)-1].query != "ROLLBACK" {
		t.Fatalf("查重失败 %v, %v", err, d.calls)
	}
	for _, call := range d.calls {
		if strings.HasPrefix(call.query, "INSERT") {
			t.Fatal("查重失败仍执行了 INSERT")
		}
	}
}

func TestTransactionColumnCacheMiss(t *testing.T) {
	db, d := txTestDatabase(t)
	db.Driver = "mysql"
	db.DB().SetMaxOpenConns(1)
	table := db.Table("uncached")
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	err := db.TransactionContext(ctx, func(tx *Tx) error {
		_, err := table.WithTx(tx).Fields("id", "id").RowMap()
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(d.calls) != 4 || d.calls[1].query != columnsQuery || !d.calls[1].inTx || d.calls[1].ctx != ctx ||
		len(d.calls[1].args) != 2 || d.calls[1].args[0].Value != db.Schema || d.calls[1].args[1].Value != "uncached" ||
		d.calls[2].query != "SELECT `uncached`.`id`,`uncached`.`id` FROM `uncached`" || db.HaveTable("uncached") {
		t.Fatalf("事务列信息查询 %v", d.calls)
	}
	want := errors.New("列信息读取失败")
	d.queryErr = want
	err = db.Transaction(func(tx *Tx) error {
		_, err := table.Fields("id").WithTx(tx).RowMap()
		return err
	})
	if err != want || len(d.calls) != 7 || d.calls[4].query != "BEGIN" || d.calls[5].query != columnsQuery || d.calls[6].query != "ROLLBACK" {
		t.Fatalf("列信息错误 %v, %v", err, d.calls)
	}
}

func TestTransactionKeepsOrdinaryAutoJoin(t *testing.T) {
	db, d := txTestDatabase(t)
	db.tableColumns["profile"] = Columns{"user_id": {Name: "user_id"}, "name": {Name: "name"}}
	list := db.Table("user").Fields("profile.name").Where("profile.name = ?", "A")
	const join = " LEFT JOIN profile ON profile.user_id = user.id"
	const filter = " WHERE profile.name = ?"
	const listSQL = "SELECT `profile`.`name` FROM `user`" + join + filter
	const countSQL = "SELECT COUNT(*) FROM `user`" + join + filter

	if err := db.Transaction(func(tx *Tx) error {
		_, err := list.WithTx(tx).RowsMap()
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if len(d.calls) != 3 || d.calls[1].query != listSQL || !d.calls[1].inTx || len(list.joinConditions) != 0 {
		t.Fatalf("事务查询生成的 SQL 或原查询的关联不符合预期，调用 %v，关联 %v", d.calls, list.joinConditions)
	}
	list.RowsMap()
	list.Count()
	if len(d.calls) != 5 || d.calls[3].query != listSQL || d.calls[4].query != countSQL {
		t.Fatalf("同一普通查询读列表再计数时应保留关联，实际 SQL 调用 %v", d.calls)
	}
}

func TestTransactionConcurrentBindings(t *testing.T) {
	db, _ := txTestDatabase(t)
	db.tableColumns["profile"] = Columns{"user_id": {Name: "user_id"}, "name": {Name: "name"}}
	base := db.Table("user").Fields("profile.name").Where("cid = ?", 7)
	start := make(chan struct{})
	results := make(chan error, 3)
	rollback := errors.New("撤销本次写入")
	for range 2 {
		go func() {
			<-start
			err := db.Transaction(func(tx *Tx) error {
				if err := tx.Exec("first").Err(); err != nil {
					return err
				}
				for range 16 {
					row, err := base.WithTx(tx).Fields("id").RowMap()
					if err != nil || row["visible"] != "1" {
						return fmt.Errorf("事务内的可见记录 %v, %v", row, err)
					}
				}
				return rollback
			})
			if err == rollback {
				err = nil
			}
			results <- err
		}()
	}
	go func() {
		<-start
		for range 16 {
			rows := base.RowsMap()
			if len(rows) != 1 || rows[0]["visible"] != "0" {
				results <- fmt.Errorf("事务外的可见记录 %v", rows)
				return
			}
		}
		results <- nil
	}()
	close(start)
	for range 3 {
		if err := <-results; err != nil {
			t.Error(err)
		}
	}
}
