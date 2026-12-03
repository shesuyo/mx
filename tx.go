package mx

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync/atomic"
)

// Tx 只能在事务回调执行期间使用。
// 表操作要先调用 WithTx(tx) 才会加入当前事务，原始 SQL 直接用 tx.Exec 或 tx.Query 执行。
type Tx struct {
	db   *DataBase
	raw  *sql.Tx
	ctx  context.Context
	done atomic.Bool
}

// Transaction 用数据库默认的隔离级别开启事务，再调用 fn。
func (db *DataBase) Transaction(fn func(*Tx) error) error {
	return db.TransactionContext(context.Background(), fn)
}

// TransactionContext 在事务中调用 fn。fn 返回 nil 时提交，返回错误或发生 panic 时回滚。
// 如果 ctx 在提交前被取消或超时，事务也会回滚。
func (db *DataBase) TransactionContext(ctx context.Context, fn func(*Tx) error) error {
	if ctx == nil || fn == nil {
		return fmt.Errorf("%w: 事务需要上下文和回调", ErrArgs)
	}
	raw, err := db.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	tx := &Tx{db: db, raw: raw, ctx: ctx}
	defer func() {
		tx.done.Store(true)
		_ = raw.Rollback() // 事务已经提交或回滚时，这里返回 sql.ErrTxDone
	}()
	if err := fn(tx); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return raw.Commit()
}

func (tx *Tx) check() error {
	if tx == nil || tx.raw == nil {
		return fmt.Errorf("%w: 需要有效的事务", ErrArgs)
	}
	if tx.done.Load() {
		return sql.ErrTxDone
	}
	return tx.ctx.Err()
}

// Exec 用事务的 ctx 执行 SQL。用返回值的 Err() 检查执行错误。
func (tx *Tx) Exec(query string, args ...any) *SQLResult {
	if err := tx.check(); err != nil {
		return &SQLResult{err: err}
	}
	return tx.db.execContext(tx.ctx, tx.raw, query, args...)
}

// Query 在事务中执行查询。查询出错时，读取结果的 RowMap、RowsMap 或 Struct 会返回错误。
func (tx *Tx) Query(query string, args ...any) *SQLRowsV2 {
	if err := tx.check(); err != nil {
		return &SQLRowsV2{err: err}
	}
	rows, err := tx.db.queryContext(tx.ctx, tx.raw, query, args...)
	return &SQLRowsV2{rows: rows, err: err}
}

// TxTable 通过 tx 读写表，读写失败时返回错误。
type TxTable struct {
	tx    *Tx
	table *Table // 用这份表副本生成 SQL
}

// WithTx 返回一个带有原查询条件的表副本，读写这个副本才会用到 tx。
// 原表和 tx 必须来自同一个连接池。
func (t *Table) WithTx(tx *Tx) *TxTable {
	return &TxTable{tx: tx, table: t.Clone()}
}

func (t *TxTable) check() error {
	if err := t.tx.check(); err != nil {
		return err
	}
	if t.table.DataBase.db != t.tx.db.db {
		return fmt.Errorf("%w: 表与事务不属于同一连接池", ErrArgs)
	}
	return nil
}

func (t *TxTable) logSQL(query string, args []any) {
	if t.table.Search.debug && !t.tx.db.debug {
		mxlog(getFullSQL(query, args...))
	}
}

func (t *TxTable) query(query string, args []any) *SQLRowsV2 {
	t.logSQL(query, args)
	return t.tx.Query(query, args...)
}

func (t *TxTable) exec(query string, args []any) *SQLResult {
	t.logSQL(query, args)
	return t.tx.Exec(query, args...)
}

func (t *TxTable) rows() *SQLRowsV2 {
	if err := t.check(); err != nil {
		return &SQLRowsV2{err: err}
	}
	if t.table.noNeedQuery {
		return &SQLRowsV2{}
	}
	// 先从缓存取表的字段信息。MySQL 表没有缓存时，用 tx 查字段，结果只在这次查询中使用。
	var cols Columns
	var err error
	search := *t.table.Search
	query, args := search.parse(func(name string) Columns {
		if cols == nil && err == nil {
			var ok bool
			if cols, ok = t.table.DataBase.cachedColumns(name); !ok && (t.table.Driver == "" || t.table.Driver == "mysql") {
				var rows RowsMap
				rows, err = t.tx.Query(columnsQuery, name).RowsMap()
				if err == nil {
					cols = columnsFromRows(rows)
				}
			}
		}
		return cols
	})
	if err != nil {
		return &SQLRowsV2{err: err}
	}
	return t.query(query, args)
}

// RowMap 返回第一行，查不到记录时返回空的 RowMap。
func (t *TxTable) RowMap() (RowMap, error) { return t.rows().RowMap() }

// RowsMap 返回所有行，查不到记录时返回空切片。
func (t *TxTable) RowsMap() (RowsMap, error) { return t.rows().RowsMap() }

// Struct 把查询结果写入 dst。传结构体指针读一行，传结构体切片指针读多行。
func (t *TxTable) Struct(dst any) error { return t.rows().Struct(dst) }

// Create 插入一条记录并返回新记录的 ID。传入 checks 时先查重，已有记录的这些字段值都相同就返回 ErrInsertRepeat。
func (t *TxTable) Create(row map[string]any, checks ...string) (int, error) {
	if err := t.check(); err != nil {
		return 0, err
	}
	if len(checks) > 0 {
		conditions := make([]string, len(checks))
		args := make([]any, len(checks))
		for i, key := range checks {
			conditions[i] = "`" + key + "` = ? "
			args[i] = row[key]
		}
		query := fmt.Sprintf("SELECT COUNT(*) AS total FROM `%s` WHERE %s", t.table.Name(), strings.Join(conditions, "AND "))
		var check struct{ Total int }
		if err := t.query(query, args).Struct(&check); err != nil {
			return 0, err
		}
		if check.Total > 0 {
			return 0, ErrInsertRepeat
		}
	}
	fields, args := ksvs(row)
	query := fmt.Sprintf("INSERT INTO `%s` (%s) VALUES (%s)", t.table.Name(), strings.Join(fields, ","), argslice(len(fields)))
	id, err := t.exec(query, args).LastInsertId()
	if err != nil {
		return 0, err
	}
	return int(id), nil
}

// Creates 一次插入多条记录，返回实际插入的行数。
func (t *TxTable) Creates(rows []map[string]any) (int, error) {
	if err := t.check(); err != nil {
		return 0, err
	}
	if len(rows) == 0 {
		return 0, nil
	}
	fields := slices.Collect(maps.Keys(rows[0]))
	columns := make([]string, len(fields))
	for i, field := range fields {
		columns[i] = "`" + field + "`"
	}
	group := "(" + argslice(len(fields)) + ")"
	groups := make([]string, len(rows))
	args := make([]any, 0, len(rows)*len(fields))
	for i, row := range rows {
		groups[i] = group
		for _, field := range fields {
			args = append(args, row[field])
		}
	}
	query := fmt.Sprintf("INSERT INTO `%s` (%s) VALUES %s ", t.table.Name(), strings.Join(columns, ","), strings.Join(groups, ","))
	n, err := t.exec(query, args).RowsAffected()
	return int(n), err
}

// Update 最多更新一条记录。默认按 row["id"] 查找，传入 keys 时按 row 中这些字段的值查找。
func (t *TxTable) Update(row map[string]any, keys ...string) (int, error) {
	if err := t.check(); err != nil {
		return 0, err
	}
	if len(keys) == 0 {
		keys = []string{"id"}
	}
	values := maps.Clone(row)
	conditions := make([]string, len(keys))
	keyArgs := make([]any, len(keys))
	for i, key := range keys {
		value, ok := values[key]
		if !ok {
			return 0, ErrNoUpdateKey
		}
		if strings.ContainsAny(key, " /\\;',") || strings.Contains(key, "--") {
			return 0, ErrMayBeAttack
		}
		conditions[i] = "`" + key + "` = ? "
		keyArgs[i] = value
		delete(values, key)
	}
	delete(values, "id")
	fields, args := ksvs(values, " = ? ")
	args = append(args, keyArgs...)
	query := fmt.Sprintf("UPDATE `%s` SET %s WHERE %s LIMIT 1", t.table.Name(), strings.Join(fields, ","), strings.Join(conditions, "AND"))
	n, err := t.exec(query, args).RowsAffected()
	if err != nil {
		return 0, err
	}
	return int(n), nil
}

// Delete 删除符合 conditions 中所有条件的记录，返回删除的行数。
func (t *TxTable) Delete(conditions map[string]any) (int, error) {
	if err := t.check(); err != nil {
		return 0, err
	}
	if len(conditions) == 0 {
		return 0, ErrNoDeleteKey
	}
	fields, args := ksvs(conditions, " = ? ")
	query := fmt.Sprintf("DELETE FROM `%s` WHERE %s", t.table.Name(), strings.Join(fields, "AND"))
	n, err := t.exec(query, args).RowsAffected()
	return int(n), err
}

// Upsert 在 MySQL 中插入一条记录。遇到重复的主键或唯一键时，只更新 updateFields 指定的字段。
func (t *TxTable) Upsert(row map[string]any, updateFields ...string) error {
	if err := t.check(); err != nil {
		return err
	}
	switch {
	case t.table.Driver != "" && t.table.Driver != "mysql":
		return fmt.Errorf("%w: Upsert 仅支持 MySQL，当前驱动为 %q", errors.ErrUnsupported, t.table.Driver)
	case len(t.table.whereConditions) > 0 || t.table.noNeedQuery:
		return fmt.Errorf("%w: Upsert 不支持 Where 条件", ErrArgs)
	case len(row) == 0 || len(updateFields) == 0:
		return fmt.Errorf("%w: Upsert 需要插入数据和至少一个更新列", ErrArgs)
	}
	columns := slices.Sorted(maps.Keys(row))
	args := make([]any, 0, len(columns)+len(updateFields))
	for i, field := range columns {
		if field == "" {
			return fmt.Errorf("%w: Upsert 列名为空", ErrArgs)
		}
		args = append(args, row[field])
		columns[i] = quoteMySQLIdentifier(field)
	}
	assignments := make([]string, len(updateFields))
	seen := make(map[string]bool, len(updateFields))
	for i, field := range updateFields {
		name := strings.ToLower(field)
		value, ok := row[field]
		switch {
		case name == "id":
			return fmt.Errorf("%w: Upsert 更新列不能包含 id", ErrArgs)
		case !ok:
			return fmt.Errorf("%w: Upsert 插入数据缺少更新列 %q", ErrArgs, field)
		case seen[name]:
			return fmt.Errorf("%w: Upsert 更新列 %q 重复", ErrArgs, field)
		}
		seen[name] = true
		assignments[i] = quoteMySQLIdentifier(field) + " = ?"
		args = append(args, value)
	}
	query := fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s) ON DUPLICATE KEY UPDATE %s",
		quoteMySQLIdentifier(t.table.Name()), strings.Join(columns, ","), placeholder(len(columns)), strings.Join(assignments, ", "))
	return t.exec(query, args).Err()
}

func (t *TxTable) withTable(table *Table) *TxTable {
	return &TxTable{tx: t.tx, table: table}
}

func (t *TxTable) Fields(fields ...string) *TxTable {
	return t.withTable(t.table.Fields(fields...))
}

func (t *TxTable) Where(query string, args ...any) *TxTable {
	return t.withTable(t.table.Where(query, args...))
}

func (t *TxTable) WhereID(id any) *TxTable { return t.withTable(t.table.WhereID(id)) }

func (t *TxTable) In(field string, args ...any) *TxTable {
	return t.withTable(t.table.In(field, args...))
}

func (t *TxTable) MustIn(field string, args ...any) *TxTable {
	return t.withTable(t.table.MustIn(field, args...))
}

func (t *TxTable) NotIn(field string, args ...any) *TxTable {
	return t.withTable(t.table.NotIn(field, args...))
}

func (t *TxTable) Joins(name string, condition ...string) *TxTable {
	return t.withTable(t.table.Joins(name, condition...))
}

func (t *TxTable) Group(fields ...string) *TxTable {
	return t.withTable(t.table.Group(fields...))
}

func (t *TxTable) Having(query string, args ...any) *TxTable {
	return t.withTable(t.table.Having(query, args...))
}

func (t *TxTable) OrderBy(field string, desc ...bool) *TxTable {
	return t.withTable(t.table.OrderBy(field, desc...))
}

func (t *TxTable) Limit(n any) *TxTable  { return t.withTable(t.table.Limit(n)) }
func (t *TxTable) Offset(n any) *TxTable { return t.withTable(t.table.Offset(n)) }
func (t *TxTable) Page(limit, page int) *TxTable {
	return t.withTable(t.table.Page(limit, page))
}
