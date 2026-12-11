package mx

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Table 表结构体
type Table struct {
	*DataBase
	*Search
	tableName string
	Columns   Columns // 与同表副本共享，首次补查期间请用 HaveColumn 判断字段。
	indexs    map[string]Indexs
}

// Name 返回名称
func (t *Table) Name() string {
	return t.tableName
}

// HaveColumn 是否有这个列
func (t *Table) HaveColumn(key string) bool {
	cols, _ := t.columns()
	return cols.HaveColumn(key)
}

func (t *Table) columns() (Columns, error) {
	if t.DataBase == nil || t.Schema == "" {
		return t.Columns, nil
	}
	return t.getColumnsContext(t.requestContext(), t.tableName)
}

// UpdateTime 查找表的更新时间
func (t *Table) UpdateTime() string {
	return t.Query("SELECT `UPDATE_TIME` FROM  INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?", t.Schema, t.tableName).String()

}

// AutoIncrement 查找表的自增ID的值
func (t *Table) AutoIncrement() int {
	return t.Query("SELECT `AUTO_INCREMENT` FROM  INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?", t.Schema, t.tableName).Int()
}

// SetAutoIncrement 设置自动增长ID
func (t *Table) SetAutoIncrement(id int) error {
	_, err := t.Exec("ALTER TABLE `" + t.tableName + "` AUTO_INCREMENT = " + strconv.Itoa(id)).RowsAffected()
	return err
}

// MaxID 查找表的最大ID，如果为NULL的话则为0
func (t *Table) MaxID() int {
	return t.Query("SELECT IFNULL(MAX(id), 0) as id FROM `" + t.tableName + "`").Int()

}

type Index struct {
	Table        string
	NonUnique    int
	KeyName      string
	SeqInIndex   int
	ColumnName   string
	Collation    string
	Cardinality  int
	Subpart      string // int default null
	Packed       string
	Null         string
	IndexType    string
	Comment      string
	IndexComment string
	Visible      string
	Expression   string
}
type Indexs []Index

func (idxs Indexs) IsUnique() bool {
	for _, idx := range idxs {
		return idx.NonUnique == 0
	}
	return false
}

func (t *Table) Indexs() map[string]Indexs {
	if t.indexs != nil {
		return t.indexs
	}
	indexs := make(map[string]Indexs, 0)
	ms := t.Query(fmt.Sprintf("SHOW INDEX FROM `%s`", t.tableName)).RowsMap().MapIndexs("Key_name")
	for name, rs := range ms {
		rs.SortInt("Seq_in_index", false)
		is := make([]Index, 0)
		for _, r := range rs {
			if r["Non_unique"] == "" {
				fmt.Println("Non_unique缺失")
			}
			is = append(is, Index{
				Table:        r["table"],
				NonUnique:    r.Int("Non_unique"),
				KeyName:      r["Key_name"],
				SeqInIndex:   r.Int("Seq_in_index"),
				ColumnName:   r["Column_name"],
				Collation:    r["Collation"],
				Cardinality:  r.Int("Cardinality"),
				Subpart:      r["Sub_part"],
				Packed:       r["Packed"],
				Null:         r["Null"],
				IndexType:    r["Index_type"],
				Comment:      r["Comment"],
				IndexComment: r["Index_comment"],
				Visible:      r["Visible"],
				Expression:   r["Expression"],
			})
		}
		indexs[name] = is
	}
	t.indexs = indexs
	return indexs
}

// IDIn 查找多个ID对应的列
func (t *Table) IDIn(ids ...any) *SQLRows {
	if len(ids) == 0 {
		return &SQLRows{}
	}
	return t.Query(fmt.Sprintf("SELECT * FROM `%s` WHERE id in (%s)", t.tableName, argslice(len(ids))), ids...)
}

// IDRow 根据ID返回RowMap
func (t *Table) IDRow(id any) RowMap {
	return t.Query(fmt.Sprintf("SELECT * FROM `%s` WHERE id=?", t.tableName), id).RowMap()
}

// SaveResp 是 [Table.Save] 的返回结果。
// 新增单条记录时，ID 为新记录的主键，
// 更新单条记录时，RowsAffect 为受影响的行数。
// 保存切片时，两个字段均为零。
type SaveResp struct {
	ID         int
	RowsAffect int
}

// OmitFields 指定 Save 时忽略的数据库列名
type OmitFields []string

// Save 保存结构体或逐条保存切片，遇到错误时停止。
func (t *Table) Save(obj any, args ...any) (rsp *SaveResp, err error) {
	rsp = &SaveResp{}
	v := reflect.ValueOf(obj)
	if v.Kind() != reflect.Pointer || v.IsNil() {
		return rsp, ErrMustBeAddr
	}
	switch v.Elem().Kind() {
	case reflect.Struct:
		rID := v.Elem().FieldByName("ID")
		isCreate := !rID.IsValid() || Int(rID.Interface()) == 0
		before := BeforeUpdate
		if isCreate {
			before = BeforeCreate
		}
		if err := callModelHook(v, before); err != nil {
			return rsp, err
		}
		omit := map[string]bool{}
		for _, arg := range args {
			fields, _ := arg.(OmitFields)
			for _, field := range fields {
				omit[field] = true
			}
		}
		m, err := structToMap(v, t, omit)
		if err != nil {
			return rsp, err
		}
		if isCreate {
			if m["id"] == "" || m["id"] == 0 {
				delete(m, "id")
			}
			id, err := t.Create(m)
			if err != nil {
				return rsp, err
			}
			if rID.IsValid() {
				if err := setReflectValue(rID, stringByte(strconv.Itoa(id))); err != nil {
					return rsp, err
				}
			}
			rsp.ID = id
			if err := callModelHook(v, AfterCreate); err != nil {
				return rsp, err
			}
		} else {
			ra, err := t.Update(m)
			if err != nil {
				return rsp, err
			}
			rsp.RowsAffect = ra
			if err := callModelHook(v, AfterUpdate); err != nil {
				return rsp, err
			}
		}
	case reflect.Slice:
		rows := v.Elem()
		for i := range rows.Len() {
			row := rows.Index(i)
			if row.Kind() != reflect.Pointer {
				row = row.Addr()
			} else if row.Type().Elem().Kind() != reflect.Struct {
				return rsp, ErrNotSupportType
			}
			if _, err := t.Save(row.Interface(), args...); err != nil {
				return rsp, err
			}
		}
	}

	return rsp, nil
}

func (t *Table) checkInsert(row map[string]any, checks []string, query func(string, ...any) *SQLRowsV2) error {
	if len(checks) == 0 {
		return nil
	}
	conditions := make([]string, len(checks))
	args := make([]any, len(checks))
	for i, key := range checks {
		conditions[i] = quoteMySQLIdentifier(key) + " = ?"
		args[i] = row[key]
	}
	q := fmt.Sprintf("SELECT COUNT(*) AS total FROM %s WHERE %s", quoteMySQLIdentifier(t.tableName), strings.Join(conditions, " AND "))
	count, err := query(q, args...).readCount()
	if err != nil {
		return err
	}
	if count > 0 {
		return ErrInsertRepeat
	}
	return nil
}

// Create 插入一条记录并返回 ID。指定查重字段时，重复返回 ErrInsertRepeat，查重失败直接返回错误。
func (t *Table) Create(m map[string]any, checks ...string) (int, error) {
	if err := t.checkInsert(m, checks, t.QueryV2); err != nil {
		return 0, err
	}
	ks, vs := ksvs(m)
	id, err := t.Exec(fmt.Sprintf("INSERT INTO `%s` (%s) VALUES (%s)", t.tableName, strings.Join(ks, ","), argslice(len(ks))), vs...).LastInsertId()
	if err != nil {
		return 0, ErrExec
	}
	return int(id), nil
}

// Creates 创建多条数据
func (t *Table) Creates(ms []map[string]any) (int, error) {
	if len(ms) == 0 {
		return 0, nil
	}
	// INSERT INTO `feedback` (`task_id`, `template_question_id`, `question_options_id`, `suggestion`, `member_id`) VALUES ('1', '1', '1', '1', '1'),('1', '1', '1', '1', '1')
	fields := []string{}
	args := []any{}
	sqlFields := []string{}
	sqlArgs := []string{}
	sqlArg := "(" + argslice(len(ms[0])) + ")"
	for range ms {
		sqlArgs = append(sqlArgs, sqlArg)
	}

	for k := range ms[0] {
		fields = append(fields, k)
		sqlFields = append(sqlFields, "`"+k+"`")
	}

	for _, v := range ms {
		for _, field := range fields {
			args = append(args, v[field])
		}
	}
	rows, err := t.Exec(fmt.Sprintf("INSERT INTO `%s` (%s) VALUES %s ", t.tableName, strings.Join(sqlFields, ","), strings.Join(sqlArgs, ",")), args...).RowsAffected()
	return int(rows), err
}

// DeleteID Delete(map[string]interface{}{"id": id})
func (t *Table) DeleteID(id any) (int, error) {
	return t.Delete(map[string]any{"id": id})
}

// DeleteIDs delete multi id
func (t *Table) DeleteIDs(args ...any) (int, error) {
	if len(args) == 0 {
		return 0, nil
	}
	if len(args) == 1 {
		args = expandSlice(args[0])
	}
	if len(args) == 0 {
		return 0, nil
	}
	af, err := t.Exec(fmt.Sprintf("DELETE FROM `%s` WHERE id IN(%s)", t.tableName, placeholder(len(args))), args...).RowsAffected()
	return int(af), err
}

// Delete 删除
// Delete和Update不同，会删除所有数据。
func (t *Table) Delete(m map[string]any) (int, error) {
	if len(m) == 0 {
		return 0, ErrNoDeleteKey
	}
	ks, vs := ksvs(m, " = ? ")
	af, err := t.Exec(fmt.Sprintf("DELETE FROM `%s` WHERE %s", t.tableName, strings.Join(ks, "AND")), vs...).RowsAffected()
	return int(af), err
}

// Update 更新
// 如果map里面有id的话会自动删除id，然后使用id来作为更新的条件。
// 为防止数据错误更新，Update只会更新一条数据。
func (t *Table) Update(m map[string]any, keys ...string) (int, error) {
	copied := make(map[string]any, len(m))
	maps.Copy(copied, m)
	m = copied
	if len(keys) == 0 {
		keys = append(keys, "id")
	}
	keysValue := []any{}
	whereks := []string{}
	for _, key := range keys {
		val, ok := m[key]
		if !ok {
			return 0, ErrNoUpdateKey
		}
		// 如果key有特殊字符，可能是构造的攻击
		if strings.Contains(key, " ") ||
			strings.Contains(key, "/") || strings.Contains(key, "\\") ||
			strings.Contains(key, ";") ||
			strings.Contains(key, "'") ||
			strings.Contains(key, ",") ||
			strings.Contains(key, "--") {
			return 0, ErrMayBeAttack
		}
		keysValue = append(keysValue, val)
		delete(m, key)
		whereks = append(whereks, "`"+key+"` = ? ")
	}
	// 因为在更新的时候最好不要更新id，而有时候又会将id传入进来，所以id每次都会被删除，如果要更新id的话使用Exec(),但强烈不推荐修改id！
	delete(m, "id")
	ks, vs := ksvs(m, " = ? ")
	vs = append(vs, keysValue...)
	ra, err := t.Exec(
		fmt.Sprintf("UPDATE `%s` SET %s WHERE %s LIMIT 1",
			t.tableName,
			strings.Join(ks, ","),
			strings.Join(whereks, "AND"),
		),
		vs...,
	).RowsAffected()
	if err != nil {
		fmt.Println(err)
		// 可能是语法，也可能是执行错误。
		return 0, ErrExec
	}
	return int(ra), err
}

// CreateOrUpdate 创建或者更新
func (t *Table) CreateOrUpdate(m map[string]any, keys ...string) error {
	_, err := t.Create(m, keys...)
	if err != nil {
		if err == ErrInsertRepeat {
			// 在len(map) <= len(keys)的时候可以不用执行更新操作，因为没有任何东西需要更新。
			if len(m) > len(keys) {
				_, err := t.Update(m, keys...)
				return err
			}
			return nil
		}
		return err
	}
	return nil
}

// Upsert 插入一行，遇到 MySQL 主键或唯一键冲突时，用 row 中的值覆盖指定列。
// 核心使用语法：ON DUPLICATE KEY UPDATE
func (t *Table) Upsert(row map[string]any, updateFields ...string) error {
	return t.UpsertContext(t.requestContext(), row, updateFields...)
}

// UpsertContext Upsert
func (t *Table) UpsertContext(ctx context.Context, row map[string]any, updateFields ...string) error {
	switch {
	case t.Driver != "" && t.Driver != "mysql":
		return fmt.Errorf("%w: Upsert 仅支持 MySQL，当前驱动为 %q", errors.ErrUnsupported, t.Driver)
	case ctx == nil:
		return fmt.Errorf("%w: UpsertContext 需要非空上下文", ErrArgs)
	case len(t.whereConditions) > 0 || t.noNeedQuery:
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

	assignments := make([]string, 0, len(updateFields))
	seen := make(map[string]bool, len(updateFields))
	for _, field := range updateFields {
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
		assignments = append(assignments, quoteMySQLIdentifier(field)+" = ?")
		args = append(args, value)
	}

	query := fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s) ON DUPLICATE KEY UPDATE %s",
		quoteMySQLIdentifier(t.tableName), strings.Join(columns, ", "), placeholder(len(columns)), strings.Join(assignments, ", "))
	return t.ExecContext(ctx, query, args...).Err()
}

func quoteMySQLIdentifier(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

// Read 查找单条数据
func (t *Table) Read(m map[string]any) RowMap {
	rs := t.Reads(m)
	if len(rs) > 0 {
		return rs[0]
	}
	return RowMap{}
}

// Reads 查找多条数据
func (t *Table) Reads(m map[string]any) RowsMap {
	//SELECT * FROM address WHERE id = 1 AND uid = 27
	ks, vs := ksvs(m, " = ? ")
	return t.Query(fmt.Sprintf("SELECT * FROM %s WHERE %s", t.tableName, strings.Join(ks, "AND")), vs...).RowsMap()
}

// Clone 克隆
// 克隆要保证状态在每个链式操作后都是独立的。
func (t *Table) Clone() *Table {
	newTable := &Table{
		DataBase:  t.DataBase,
		tableName: t.tableName,
		Columns:   t.Columns,
	}
	if t.Search == nil {
		newTable.Search = &Search{table: newTable, tableName: t.tableName}
	} else {
		newTable.Search = t.Search.Clone()
		newTable.table = newTable
	}
	return newTable
}

// WithContext 返回使用 ctx 的表副本，原表及其查询条件保持不变。
func (t *Table) WithContext(ctx context.Context) *Table {
	bound := t.Clone()
	bound.DataBase = t.DataBase.WithContext(ctx)
	return bound
}

// Where field = arg
func (t *Table) Where(query string, args ...any) *Table {
	return t.Clone().Search.Where(query, args...).table
}

// WhereNotEmpty if arg empty,will do nothing
func (t *Table) WhereNotEmpty(query, arg string) *Table {
	if arg == "" {
		return t
	}
	return t.Clone().Search.Where(query, arg).table
}

// WhereTime where time
func (t *Table) WhereTime(field string, tm Time) *Table {
	tm.Parse()
	if tm.St == "" && tm.Et == "" {
		return t
	}
	nt := t.Clone().Search.Where(fmt.Sprintf("%s >= ? AND %s <= ?", field, field), tm.St, tm.Et).table
	if tm.Stime != "" {
		nt = nt.WhereStartEndTime(field, tm.Stime, tm.Etime)
	}
	return nt
}

// WherePeriod  [st,et), st,et同时为空不处理
func (t *Table) WherePeriod(field, st, et string) *Table {
	if st == "" && et == "" {
		return t
	}
	sp, ep, err := periodParse(st, et)
	if err != nil {
		err = fmt.Errorf("%w：WherePeriod 字段 %q，st=%q，et=%q，%w", ErrArgs, field, st, et, err)
		return t.Clone().Search.skipQuery(err).table
	}
	return t.Where(fmt.Sprintf("%s >= ? AND %s < ?", field, field), sp, ep)
}

// WhereStartEndDay DATE_FORMAT(field, '%Y-%m-%d') >= startTime AND DATE_FORMAT(field, '%Y-%m-%d') <= endTime
// if startDay == "", will do nothing
// if endDay == "", endDay = startDay
// ”,” => return
// '2017-07-01', ” => '2017-07-01', '2017-07-01'
// ”, '2017-07-02' => ”,'2017-07-02' (TODO)
// '2017-07-01','2017-07-02' => '2017-07-02','2017-07-01'
func (t *Table) WhereStartEndDay(field, startDay, endDay string) *Table {
	if startDay == "" && endDay == "" {
		return t
	}
	if startDay != "" && endDay == "" {
		endDay = startDay
	}
	startDay += " 00:00:00"
	endDay += " 23:59:59"
	return t.Clone().Search.Where(fmt.Sprintf("%s >= ? AND %s <= ?", field, field), startDay, endDay).table
}

// WhereStartEndMonth DATE_FORMAT(field, '%Y-%m') >= startMonth AND DATE_FORMAT(field, '%Y-%m') <= endMonth
// if startMonth == "", will do nothing
// if endMonth == "", endMonth = startMonth
func (t *Table) WhereStartEndMonth(field, startMonth, endMonth string) *Table {
	if startMonth == "" && endMonth == "" {
		return t
	}
	if startMonth != "" && endMonth == "" {
		endMonth = startMonth
	}
	return t.Clone().Search.Where("DATE_FORMAT("+field+",'%Y-%m') >= ? AND DATE_FORMAT("+field+",'%Y-%m') <= ?", startMonth, endMonth).table
}

// WhereStartEndTime DATE_FORMAT(field, '%H:%i') >= startTime AND DATE_FORMAT(field, '%H:%i') <= endTime
// if startTime == "", will do nothing
// if endTime == "", endTime = startTime
func (t *Table) WhereStartEndTime(field, startTime, endTime string) *Table {
	if startTime == "" && endTime == "" {
		return t
	}
	if startTime != "" && endTime == "" {
		endTime = startTime
	}
	return t.Clone().Search.Where("DATE_FORMAT("+field+",'%H:%i') >= ? AND DATE_FORMAT("+field+",'%H:%i') <= ?", startTime, endTime).table
}

// WhereToday DATE_FORMAT(field, '%Y-%m-%d') = {today}
// (field >= '2017-01-01 00:00:00' AND %s < '2017-01-02 00:00:00' )
func (t *Table) WhereToday(field string) *Table {
	return t.WhereDay(field, time.Now().Format("2006-01-02"))
}

// WhereDay 按天筛选，时间无效时跳过查询。
func (t *Table) WhereDay(field, day string) *Table {
	query, err := timeCondition(field, day, 0, 0, 1)
	if err != nil {
		err = fmt.Errorf("%w：WhereDay 字段 %q，day=%q，%w", ErrArgs, field, day, err)
		return t.Clone().Search.skipQuery(err).table
	}
	return t.Where(query)
}

// WhereMonth 按月筛选，时间无效时跳过查询。
func (t *Table) WhereMonth(field, month string) *Table {
	query, err := timeCondition(field, month, 0, 1, 0)
	if err != nil {
		err = fmt.Errorf("%w：WhereMonth 字段 %q，month=%q，%w", ErrArgs, field, month, err)
		return t.Clone().Search.skipQuery(err).table
	}
	return t.Where(query)
}

// WhereBeforeToday DATE_FORMAT(field, '%Y-%m-%d') < {today}
func (t *Table) WhereBeforeToday(field string) *Table {
	return t.Clone().Search.Where("DATE_FORMAT("+field+",'%Y-%m-%d') < ?", time.Now().Format("2006-01-02")).table
}

// WhereLike field LIKE %like%
// If like == "", will do nothing.
func (t *Table) WhereLike(field, like string) *Table {
	if like == "" {
		return t
	}
	return t.Clone().Search.Where(field+" LIKE ?", "%"+like+"%").table
}

// WhereLikeLeft field LIKE %like
func (t *Table) WhereLikeLeft(field, like string) *Table {
	if like == "" {
		return t
	}
	return t.Clone().Search.Where(field+" LIKE ?", "%"+like).table
}

// WhereLikeRight field LIKE like%
func (t *Table) WhereLikeRight(field, like string) *Table {
	if like == "" {
		return t
	}
	return t.Clone().Search.Where(field+" LIKE ?", like+"%").table
}

// WhereID id = ?
func (t *Table) WhereID(id any) *Table {
	return t.Clone().Search.WhereID(id).table
}

// In In(field, a,b,c)
func (t *Table) In(field string, args ...any) *Table {
	return t.Clone().Search.In(field, args...).table
}

// InBatch 按参数个数分批查询，按批次顺序合并结果。
func (t *Table) InBatch(batchSize int, field string, args ...any) RowsMap {
	if batchSize <= 0 || len(args) == 0 || t.noNeedQuery {
		return RowsMap{}
	}
	if len(args) == 1 {
		args = expandSlice(args[0])
	}
	if len(args) == 0 {
		return RowsMap{}
	}
	if len(args) <= batchSize {
		return t.Clone().inValues(field, args).RowsMap()
	}

	batchCount := 1 + (len(args)-1)/batchSize
	batchRows := make([]RowsMap, batchCount)
	var wg sync.WaitGroup
	for i := range batchCount {
		start := i * batchSize
		end := min(start+batchSize, len(args))
		query := t.Clone().inValues(field, args[start:end])
		wg.Go(func() {
			batchRows[i] = query.RowsMap()
		})
	}
	wg.Wait()

	rs := RowsMap{}
	for _, rows := range batchRows {
		rs = append(rs, rows...)
	}
	return rs
}

// InAuto 每批最多查询 700 个值。
func (t *Table) InAuto(field string, args ...any) RowsMap {
	return t.InBatch(700, field, args...)
}

// InWhere In(field, 1,2,3) to Where("field >= min AND field <= max")
func (t *Table) InWhere(field string, args ...int) *Table {
	min := math.MaxInt
	max := math.MinInt
	for _, arg := range args {
		if arg < min {
			min = arg
		}
		if arg > max {
			max = arg
		}
	}
	return t.Clone().Search.Where(fmt.Sprintf("%s >=? AND %s <=?", field, field), min, max).table
}

// MustIn 强制搜索结果一定要包含args里面的数据，如果为空则返回空数据。
func (t *Table) MustIn(field string, args ...any) *Table {
	return t.Clone().Search.MustIn(field, args...).table
}

// NotIn not in
func (t *Table) NotIn(field string, args ...any) *Table {
	return t.Clone().Search.NotIn(field, args...).table
}

// Joins LEFT JOIN
// with auto join map
func (t *Table) Joins(query string, args ...string) *Table {
	return t.Clone().Search.Joins(query, args...).table
}

// OrderBy ORDER BY
func (t *Table) OrderBy(field string, isDESC ...bool) *Table {
	return t.Clone().Search.OrderBy(field, isDESC...).table
}

// Limit LIMIT
func (t *Table) Limit(n any) *Table {
	return t.Clone().Search.Limit(n).table
}

// Offset OFFSET
func (t *Table) Offset(n any) *Table {
	return t.Clone().Search.Offset(n).table
}

// Page page => limit & offset
func (t *Table) Page(limit, page int) *Table {
	offset := max((page-1)*limit, 0)
	return t.Clone().Search.Limit(limit).Offset(offset).table
}

// Fields fields
func (t *Table) Fields(args ...string) *Table {
	if len(args) == 0 {
		return t
	}
	return t.Clone().Search.Fields(args...).table
}

// FieldCount equal Fields("COUNT(*) AS total")
func (t *Table) FieldCount(as ...string) *Table {
	asWhat := "total"
	if len(as) > 0 {
		sp := strings.Split(as[0], " ")
		asWhat = sp[0]
	}
	return t.Clone().Search.Fields("COUNT(*) AS " + asWhat).table
}

// Group GROUP BY
func (t *Table) Group(fields ...string) *Table {
	return t.Clone().Search.Group(fields...).table
}

// Having Having
func (t *Table) Having(query string, args ...any) *Table {
	return t.Clone().Search.Having(query, args...).table
}

// Count count
func (t *Table) Count() int {
	if t.noNeedQuery {
		return 0
	}
	s := t.Clone().Search
	var count int
	s.fields = []string{"COUNT(*)"}
	query, args := s.Parse()
	s.table.Query(query, args...).Find(&count)
	return count
}

func setStruct(v reflect.Value, t reflect.Type, cols map[string]int, data [][]byte) (err error) {
	for i := 0; i < t.NumField(); i++ {
		var (
			dbFieldName string
			f           = t.Field(i)
			sn          = f.Name
			tagMx       = f.Tag.Get("mx")
		)
		if tagMx != "" {
			if tagMx == "-" {
				continue
			} else {
				dbFieldName = tagMx
			}
		}
		if f.Anonymous {
			embedV := v.FieldByName(sn)
			if err := setStruct(embedV, embedV.Type(), cols, data); err != nil {
				return err
			}
		} else {
			if dbFieldName == "" {
				tagJSON := f.Tag.Get("json")
				if tagJSON != "" {
					if strings.Contains(tagJSON, ",") {
						dbFieldName = strings.Split(tagJSON, ",")[0]
					} else {
						dbFieldName = tagJSON
					}
				} else {
					dbFieldName = toDBName(sn)
				}
			}
			if dataIdx, ok := cols[dbFieldName]; ok {
				if err := setReflectValue(v.FieldByName(sn), data[dataIdx]); err != nil {
					return err
				}
			}
		}
	}
	return
}

func setSlice(v reflect.Value, cols map[string]int, data [][][]byte) (err error) {
	t := v.Type().Elem()
	for k := range data {
		rnp := reflect.New(t)
		rn := rnp.Elem()
		for i := 0; i < t.NumField(); i++ {
			var (
				dbFieldName string
				f           = t.Field(i)
				sn          = f.Name
				tagMx       = f.Tag.Get("mx")
			)
			if tagMx != "" {
				if tagMx == "-" {
					continue
				} else {
					dbFieldName = tagMx
				}
			}
			if f.Anonymous {
				embedV := rn.FieldByName(sn)
				if err := setStruct(embedV, embedV.Type(), cols, data[k]); err != nil {
					return fmt.Errorf("%s: %s", embedV, err.Error())
				}
			} else {
				if dbFieldName == "" {
					tagJSON := f.Tag.Get("json")
					if tagJSON != "" {
						if strings.Contains(tagJSON, ",") {
							dbFieldName = strings.Split(tagJSON, ",")[0]
						} else {
							dbFieldName = tagJSON
						}
					} else {
						dbFieldName = toDBName(sn)
					}
				}
				if dataIdx, ok := cols[dbFieldName]; ok {
					if err := setReflectValue(rn.FieldByName(sn), data[k][dataIdx]); err != nil {
						return fmt.Errorf("%s: %s", dbFieldName, err.Error())
					}
				}
			}
		}
		v.Set(reflect.Append(v, rn))
	}
	return
}

func (ms *ModelStruct) setSlice(t *Table, cols map[string]int, datas [][][]byte, guess bool) (err error) {
	rt := ms.rv.Type().Elem()
	numField := rt.NumField()
	for j := range datas {
		rnp := reflect.New(rt)
		rn := rnp.Elem()
		for i := range numField {
			// mx json toDBName(fieldName)
			var (
				dbFieldName string
				f           = rt.Field(i)
				sn          = f.Name
				tagMx       = f.Tag.Get("mx")
			)
			if tagMx != "" && tagMx != "-" {
				dbFieldName = tagMx
			}
			if f.Anonymous {
				embedV := rn.FieldByName(sn)
				if err := setStruct(embedV, embedV.Type(), cols, datas[j]); err != nil {
					return err
				}
			} else {
				if dbFieldName == "" {
					tagJSON := f.Tag.Get("json")
					if tagJSON != "" {
						if strings.Contains(tagJSON, ",") {
							dbFieldName = strings.Split(tagJSON, ",")[0]
						} else {
							dbFieldName = tagJSON
						}
					} else {
						dbFieldName = toDBName(sn)
					}
				}
				if dataIdx, ok := cols[dbFieldName]; ok {
					if err := setReflectValue(rn.FieldByName(sn), datas[j][dataIdx]); err != nil {
						return err
					}
				} else if guess {
					unsetValue := rn.FieldByName(sn)
					if t.haveTablename(dbFieldName) {
						subTable := t.Table(dbFieldName)
						key := ""
						guessKey1 := t.tableName + "_id"
						guessKey2 := t.tableName + "id"
						if subTable.HaveColumn(guessKey1) {
							key = guessKey1
						} else if subTable.HaveColumn(guessKey2) {
							key = guessKey2
						}
						if key != "" {
							switch unsetValue.Kind() {
							case reflect.Struct:
								if err := t.Table(dbFieldName).Where(key+" = ?", Int(datas[j][cols["id"]])).Limit(1).ToStruct(unsetValue.Addr().Interface()); err != nil {
									return err
								}
							case reflect.Slice:
								if err := t.Table(dbFieldName).Where(key+" = ?", Int(datas[j][cols["id"]])).ToStruct(unsetValue.Addr().Interface()); err != nil {
									return err
								}
							}
						}
					}
				}
			}
		}
		if err := callModelHook(rnp, AfterFind); err != nil {
			return err
		}
		ms.rv.Set(reflect.Append(ms.rv, rn))
	}
	return nil
}

// Struct 只接受 *T 和 *[]T，T 为结构体，不自动查询关联。
func (t *Table) Struct(v any) error {
	if t.err != nil {
		return t.err
	}
	ms, err := NewModelStruct(v)
	if err != nil {
		fmt.Println("Struct 报错啦", err)
		return err
	}
	if err := t.structStream(ms); err != nil {
		fmt.Println("Struct 报错啦", err)
		return err
	}
	return nil
}

// StructContext 使用 V2 查询，只接受 *T 和 *[]T，T 为结构体。
func (t *Table) StructContext(ctx context.Context, v any) error {
	return t.queryRowsContext(ctx).Struct(v)
}

type structFieldPlan struct {
	fieldIndex []int
	colIndex   int
	fieldName  string
	columnName string
}

type structParseError struct {
	fieldName  string
	columnName string
	value      []byte
	err        error
}

func (e *structParseError) Error() string {
	return fmt.Sprintf("%s(%s=%q): %v", e.fieldName, e.columnName, String(e.value), e.err)
}

func (e *structParseError) Unwrap() error {
	return e.err
}

type structParseErrors []*structParseError

func (errs structParseErrors) Error() string {
	if len(errs) == 0 {
		return ""
	}
	if len(errs) == 1 {
		return errs[0].Error()
	}
	return fmt.Sprintf("%s and %d more errors", errs[0].Error(), len(errs)-1)
}

func structElemType(target reflect.Type) (reflect.Type, error) {
	elem := target
	if elem.Kind() == reflect.Slice {
		elem = elem.Elem()
	}
	if elem.Kind() != reflect.Struct {
		return nil, fmt.Errorf("%w: %s", ErrNotSupportType, target)
	}
	return elem, nil
}

func (t *Table) structStream(ms *ModelStruct) (err error) {
	elemType, err := structElemType(ms.rt)
	if err != nil {
		return err
	}
	if t.noNeedQuery {
		return nil
	}

	s := t.Search.Clone()
	query, args := s.Parse()
	sr := t.Query(query, args...)
	if sr.err != nil {
		return sr.err
	}
	if sr.rows == nil {
		return nil
	}
	defer func(q *queryDebug) { q.finish(err) }(sr.debug.begin())
	defer sr.closeRows()

	cols, err := sr.columns()
	if err != nil {
		return err
	}
	colIndex := make(map[string]int, len(cols))
	for i, col := range cols {
		colIndex[col] = i
	}

	plan := buildStructFieldPlan(elemType, colIndex)
	rawResult := make([][]byte, len(cols))
	dest := make([]any, len(cols))
	for i := range rawResult {
		dest[i] = &rawResult[i]
	}

	switch ms.rt.Kind() {
	case reflect.Struct:
		if sr.rows.Next() {
			if err := sr.scan(dest...); err != nil {
				return err
			}
			if err := setStructWithPlan(ms.rv, plan, rawResult); err != nil {
				if parseErrs, ok := err.(structParseErrors); ok {
					for _, parseErr := range parseErrs {
						sr.logStructParseError("Struct", elemType, parseErr)
					}
				} else {
					return err
				}
			}
			if af, ok := ms.v.(AfterFinder); ok {
				if err := af.AfterFind(); err != nil {
					return err
				}
			}
		}
	case reflect.Slice:
		for sr.rows.Next() {
			elem := reflect.New(elemType)
			if err := sr.scan(dest...); err != nil {
				return err
			}
			if err := setStructWithPlan(elem.Elem(), plan, rawResult); err != nil {
				if parseErrs, ok := err.(structParseErrors); ok {
					for _, parseErr := range parseErrs {
						sr.logStructParseError("Struct", elemType, parseErr)
					}
				} else {
					return err
				}
			}
			if err := callModelHook(elem, AfterFind); err != nil {
				return err
			}
			ms.rv.Set(reflect.Append(ms.rv, elem.Elem()))
		}
	}
	return sr.rows.Err()
}

func buildStructFieldPlan(rt reflect.Type, cols map[string]int) []structFieldPlan {
	plans := make([]structFieldPlan, 0, rt.NumField())
	appendStructFieldPlan(&plans, rt, nil, cols)
	return plans
}

func appendStructFieldPlan(plans *[]structFieldPlan, rt reflect.Type, parent []int, cols map[string]int) {
	for i := 0; i < rt.NumField(); i++ {
		field := rt.Field(i)
		if field.PkgPath != "" && !field.Anonymous {
			continue
		}
		if field.Tag.Get("mx") == "-" {
			continue
		}
		fieldIndex := append(append([]int(nil), parent...), field.Index...)
		if field.Anonymous {
			appendStructFieldPlan(plans, field.Type, fieldIndex, cols)
			continue
		}
		dbFieldName := structFieldDBName(field)
		if colIdx, ok := cols[dbFieldName]; ok {
			*plans = append(*plans, structFieldPlan{
				fieldIndex: fieldIndex,
				colIndex:   colIdx,
				fieldName:  field.Name,
				columnName: dbFieldName,
			})
		}
	}
}

func structFieldDBName(field reflect.StructField) string {
	if tagMx := field.Tag.Get("mx"); tagMx != "" {
		return tagMx
	}
	if tagJSON := field.Tag.Get("json"); tagJSON != "" {
		if strings.Contains(tagJSON, ",") {
			return strings.Split(tagJSON, ",")[0]
		}
		return tagJSON
	}
	return toDBName(field.Name)
}

func setStructWithPlan(v reflect.Value, plan []structFieldPlan, data [][]byte) error {
	errs := structParseErrors{}
	for _, item := range plan {
		if err := setReflectValue(v.FieldByIndex(item.fieldIndex), data[item.colIndex]); err != nil {
			errs = append(errs, &structParseError{
				fieldName:  item.fieldName,
				columnName: item.columnName,
				value:      data[item.colIndex],
				err:        err,
			})
		}
	}
	if len(errs) > 0 {
		return errs
	}
	return nil
}

func (r *SQLRows) logStructParseError(method string, rt reflect.Type, err *structParseError) {
	if r.debug != nil {
		if r.debug.err == nil {
			r.debug.note(fmt.Errorf("%s.%s (%s) 转换失败: %w", rt, err.fieldName, err.columnName, err.err))
		}
		return
	}
	mxlog(fmt.Sprintf("%s 解析结构体失败: struct=%s field=%s err=%v",
		method,
		rt.String(),
		err.fieldName,
		err.err,
	))
}

// Deprecated: 请将逻辑替换成Struct
// 自动加载表可能会造成一些性能影响，请使用Struct代替，手动控制子表查询
// ToStruct auto query
func (t *Table) ToStruct(v any) (err error) {
	if t.noNeedQuery {
		return t.err
	}
	s := t.Search.Clone()
	query, args := s.Parse()
	rows := t.Query(query, args...)
	if rows.err != nil {
		return rows.err
	}
	defer func(q *queryDebug) { q.finish(err) }(rows.debug.begin())
	cols, data := rows.TripleByte()
	ms, err := NewModelStruct(v)
	if err != nil {
		fmt.Println("ToStruct 报错啦", err)
		return err
	}
	switch ms.rt.Kind() {
	case reflect.Struct:
		if len(data) > 0 {
			if err := ms.SetStruct(t, cols, data[0], true); err != nil {
				if parseErrs, ok := err.(structParseErrors); ok {
					for _, parseErr := range parseErrs {
						rows.logStructParseError("ToStruct", ms.rt, parseErr)
					}
				} else {
					fmt.Println("ToStruct 报错啦", err)
					return err
				}
			}
		}
	case reflect.Slice:
		elemType := ms.rt.Elem()
		for _, item := range data {
			elem := reflect.New(elemType)
			elemMS, err := NewModelStruct(elem.Interface())
			if err != nil {
				fmt.Println("ToStruct 报错啦", err)
				return err
			}
			if err := elemMS.SetStruct(t, cols, item, true); err != nil {
				if parseErrs, ok := err.(structParseErrors); ok {
					for _, parseErr := range parseErrs {
						rows.logStructParseError("ToStruct", elemType, parseErr)
					}
				} else {
					fmt.Println("ToStruct 报错啦", err)
					return err
				}
			}
			ms.rv.Set(reflect.Append(ms.rv, elem.Elem()))
		}
	default:
		return errors.New("Unsupport Type " + ms.rt.Kind().String())
	}
	return nil
}

type ModelStruct struct {
	v   any
	rvp reflect.Value
	rv  reflect.Value
	rt  reflect.Type
}

func NewModelStruct(v any) (*ModelStruct, error) {
	ms := &ModelStruct{
		v: v,
	}
	ms.rvp = reflect.ValueOf(v)
	if ms.rvp.Kind() != reflect.Pointer {
		return nil, errors.New("value can't addr")
	}
	ms.rv = ms.rvp.Elem()
	if !ms.rv.CanAddr() {
		return nil, errors.New("value can't addr")
	}
	ms.rt = ms.rv.Type()
	return ms, nil
}

func (ms *ModelStruct) SetStruct(t *Table, cols map[string]int, data [][]byte, guess bool) error {
	errs := structParseErrors{}
	numField := ms.rt.NumField()
	for i := range numField {
		// mx json toDBName(fieldName)
		var (
			dbFieldName string
			f           = ms.rt.Field(i)
			sn          = f.Name
			tagMx       = f.Tag.Get("mx")
		)
		if tagMx != "" && tagMx != "-" {
			dbFieldName = tagMx
		} else {
			tagJSON := f.Tag.Get("json")
			if tagJSON != "" {
				if strings.Contains(tagJSON, ",") {
					dbFieldName = strings.Split(tagJSON, ",")[0]
				} else {
					dbFieldName = tagJSON
				}
			} else {
				dbFieldName = toDBName(sn)
			}
		}

		if f.Anonymous {
			embedV := ms.rv.FieldByName(sn)
			if err := setStruct(embedV, embedV.Type(), cols, data); err != nil {
				errs = append(errs, &structParseError{fieldName: sn, columnName: dbFieldName, err: err})
			}
		} else {
			if dataIdx, ok := cols[dbFieldName]; ok {
				// fmt.Println("SET:", sn, dbFieldName, string(data[cols[dbFieldName]]))
				if err := setReflectValue(ms.rv.FieldByName(sn), data[dataIdx]); err != nil {
					errs = append(errs, &structParseError{
						fieldName:  sn,
						columnName: dbFieldName,
						value:      data[dataIdx],
						err:        err,
					})
				}
			} else if guess {
				// reflect.Type.Type 是名字 例如 main.Weapon
				// reflect.Value.Kind() 是类型
				// nss: not set struct/slice
				// fmt.Println("NOT SET:", sn, f.Type, ms.rv.Kind() == reflect.Struct, dbFieldName)
				unsetValue := ms.rv.FieldByName(sn)
				if t.haveTablename(dbFieldName) {
					subTable := t.Table(dbFieldName)
					key := ""
					guessKey1 := t.tableName + "_id"
					guessKey2 := t.tableName + "id"
					if subTable.HaveColumn(guessKey1) {
						key = guessKey1
					} else if subTable.HaveColumn(guessKey2) {
						key = guessKey2
					}
					if key != "" {
						switch unsetValue.Kind() {
						case reflect.Struct:
							if err := t.Table(dbFieldName).Where(key+" = ?", Int(data[cols["id"]])).Limit(1).ToStruct(unsetValue.Addr().Interface()); err != nil {
								return err
							}
						case reflect.Slice:
							if err := t.Table(dbFieldName).Where(key+" = ?", Int(data[cols["id"]])).ToStruct(unsetValue.Addr().Interface()); err != nil {
								return err
							}
						}
					}
				}

			}
		}
	}
	if af, ok := ms.v.(AfterFinder); ok {
		if err := af.AfterFind(); err != nil {
			return err
		}
	}
	if len(errs) > 0 {
		return errs
	}
	return nil
}

type QueryFunc func(*Table)

func (t *Table) QueryFunc(f QueryFunc) *Table {
	f(t)
	return t
}
