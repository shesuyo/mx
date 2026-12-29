package mx

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// JoinCon join条件
type JoinCon struct {
	TableName string
	Condition string
}

// JoinCons join条件slice
type JoinCons []JoinCon

// HaveTable join条件中是否已经添加了这张表的join
func (jc JoinCons) HaveTable(tableName string) bool {
	for _, v := range jc {
		if v.TableName == tableName {
			return true
		}
	}
	return false
}

// WhereCon where条件
type WhereCon struct {
	Query string
	Args  []any
}

type exprSpec uint8

const (
	ExprNormal exprSpec = iota
	ExprAdd
)

// Expr 表达式
type Expr struct {
	State string
	Args  []any
	spec  exprSpec
}

var (
	ExprIncr = Expr{Args: []any{1}, spec: ExprAdd} // field + ? , 1
)

func ExprIncrNum(num any) Expr {
	return Expr{Args: []any{num}, spec: ExprAdd}
}

func NewExpr(state string, args ...any) Expr {
	return Expr{
		State: state,
		Args:  args,
	}
}

// Search 搜索结构体
type Search struct {
	table *Table

	fields            []string
	tableName         string
	joinConditions    JoinCons
	whereConditions   []WhereCon
	orderbyConditions []string
	groupConditions   []string
	havingConditions  []WhereCon
	limit             any
	offset            any

	query       string
	args        []any
	raw         bool
	noNeedQuery bool
	err         error
}

// Err 返回构造查询条件时遇到的第一个错误，不执行查询，也不记录执行阶段的错误。
func (s *Search) Err() error {
	return s.err
}

// snapshot 复制当前查询。指定了查询字段时，复制期间加读锁，避免 Parse 同时修改 JOIN 条件。
func (s *Search) snapshot() Search {
	if len(s.fields) > 0 && s.table != nil && s.table.DataBase != nil && s.table.mm != nil {
		s.table.mm.RLock()
		defer s.table.mm.RUnlock()
	}
	return *s
}

// Clone 复制查询条件和参数，原查询和副本可以分别添加条件。
func (s *Search) Clone() *Search {
	clone := s.snapshot()
	clone.fields = append([]string(nil), clone.fields...)
	clone.joinConditions = append(JoinCons(nil), clone.joinConditions...)
	clone.whereConditions = cloneWhereCons(clone.whereConditions)
	clone.orderbyConditions = append([]string(nil), clone.orderbyConditions...)
	clone.groupConditions = append([]string(nil), clone.groupConditions...)
	clone.havingConditions = cloneWhereCons(clone.havingConditions)
	clone.args = append([]any(nil), clone.args...)
	return &clone
}

func cloneWhereCons(cons []WhereCon) []WhereCon {
	out := append([]WhereCon(nil), cons...)
	for i := range out {
		out[i].Args = append([]any(nil), out[i].Args...)
	}
	return out
}

// Fields 添加需要查询的字段，支持 $C 或 $c 快捷写法表示 COUNT(*) AS total。
func (s *Search) Fields(args ...string) *Search {
	if len(args) == 0 {
		return s
	}
	for i := range args {
		switch args[i] {
		case "$C", "$c":
			args[i] = "COUNT(*) AS total"
		}
	}
	s.fields = append(s.fields, args...)
	return s
}

// Where 添加自定义 WHERE 条件和对应参数。
func (s *Search) Where(query string, values ...any) *Search {
	s.whereConditions = append(s.whereConditions, WhereCon{Query: query, Args: values})
	return s
}

// WhereID 添加当前表 id 等于指定值的 WHERE 条件。
func (s *Search) WhereID(id any) *Search {
	s.whereConditions = append(s.whereConditions, WhereCon{Query: s.tableName + ".id = ?", Args: []any{id}})
	return s
}

// inValues 接收已展开的非空参数，避免把只有一个值的批次再次展开。
func (s *Search) inValues(field string, args []any) *Search {
	return s.Where(fmt.Sprintf("%s IN (%s)", field, placeholder(len(args))), args...)
}

// In 添加 field IN (...) 条件，args 可传多个值或单个切片；空参数时不添加条件。
func (s *Search) In(field string, args ...any) *Search {
	if len(args) == 1 {
		args = expandSlice(args[0])
	}
	if len(args) == 0 {
		return s
	}
	return s.inValues(field, args)
}

func (s *Search) skipQuery(err error) *Search {
	s.noNeedQuery = true
	if s.err == nil {
		s.err = err
	}
	return s
}

// MustIn 添加 field IN (...) 条件，空参数或空切片时标记为无需查询。
func (s *Search) MustIn(field string, args ...any) *Search {
	if len(args) == 1 {
		args = expandSlice(args[0])
	}
	if len(args) == 0 {
		return s.skipQuery(nil)
	}
	return s.inValues(field, args)
}

// NotIn 添加 field NOT IN (...) 条件，args 可传多个值或单个切片；空参数时不添加条件。
func (s *Search) NotIn(field string, args ...any) *Search {
	if len(args) == 0 {
		return s
	}
	if len(args) == 1 {
		args = expandSlice(args[0])
	}
	if len(args) == 0 {
		return s
	}
	s.whereConditions = append(s.whereConditions, WhereCon{Query: fmt.Sprintf("%s NOT IN (%s)", field, placeholder(len(args))), Args: args})
	return s
}

// Joins 添加 LEFT JOIN 条件；未指定 condition 时按表字段关系自动生成关联条件。
func (s *Search) Joins(tablename string, condition ...string) *Search {
	if len(condition) == 1 {
		s.joinConditions = append(s.joinConditions, JoinCon{TableName: tablename, Condition: condition[0]})
	} else {
		joinCols, _ := s.table.cachedColumns(tablename)
		mainCols, _ := s.table.cachedColumns(s.tableName)
		if joinCols.HaveColumn(s.tableName + "id") {
			s.joinConditions = append(s.joinConditions, JoinCon{TableName: tablename, Condition: fmt.Sprintf("%s.%s = %s.id", tablename, s.tableName+"id", s.tableName)})
		} else if joinCols.HaveColumn(s.tableName + "_id") {
			s.joinConditions = append(s.joinConditions, JoinCon{TableName: tablename, Condition: fmt.Sprintf("%s.%s = %s.id", tablename, s.tableName+"_id", s.tableName)})
		} else if mainCols.HaveColumn(tablename + "id") {
			s.joinConditions = append(s.joinConditions, JoinCon{TableName: tablename, Condition: fmt.Sprintf("%s.%s = %s.id", s.tableName, tablename+"id", tablename)})
		} else if mainCols.HaveColumn(tablename + "_id") {
			s.joinConditions = append(s.joinConditions, JoinCon{TableName: tablename, Condition: fmt.Sprintf("%s.%s = %s.id", s.tableName, tablename+"_id", tablename)})
		}
	}
	return s
}

// OrderBy 添加排序条件，默认升序；isDESC 为 true 时使用降序。
func (s *Search) OrderBy(field string, isDESC ...bool) *Search {
	if len(isDESC) > 0 && isDESC[0] {
		s.orderbyConditions = append(s.orderbyConditions, field+" DESC")
	} else {
		s.orderbyConditions = append(s.orderbyConditions, field+" ASC")
	}
	return s
}

// TableName 设置当前查询使用的主表名。
func (s *Search) TableName(name string) *Search {
	s.tableName = name
	return s
}

// Limit 设置 SELECT 语句的 LIMIT 参数。
func (s *Search) Limit(limit any) *Search {
	s.limit = limit
	return s
}

// Offset 设置 SELECT 语句的 OFFSET 参数。
func (s *Search) Offset(offset any) *Search {
	s.offset = offset
	return s
}

// Group 添加 GROUP BY 字段。
func (s *Search) Group(field ...string) *Search {
	s.groupConditions = append(s.groupConditions, field...)
	return s
}

// Having 添加 HAVING 条件和对应参数。
func (s *Search) Having(query string, args ...any) *Search {
	s.havingConditions = append(s.havingConditions, WhereCon{Query: query, Args: args})
	return s
}

// Parse 返回要执行的 SQL 和参数。查询字段用到其他表时，会尝试自动补上 JOIN。
func (s *Search) Parse() (string, []any) {
	work := s.snapshot()
	previous := len(work.joinConditions)
	query, args := work.parse(nil)
	if len(work.joinConditions) > previous {
		// 把自动补上的 JOIN 存回原查询，后面调用 Count 时还能用同样的关联条件。
		s.table.mm.Lock()
		s.joinConditions = work.joinConditions
		s.table.mm.Unlock()
	}
	return query, args
}

// parseContext 在查询副本上生成 SQL，读取未缓存的字段时也使用本次请求的上下文。
func (s *Search) parseContext(ctx context.Context) (string, []any) {
	work := s.snapshot()
	return work.parse(func(name string) Columns {
		cols, _ := s.table.getColumnsContext(ctx, name)
		return cols
	})
}

// 单个条件保留原文，多个条件分别加括号，避免 OR 改变其他条件的作用范围。
func buildConditionClause(prefix string, conditions []WhereCon, args []any) (string, []any) {
	switch len(conditions) {
	case 0:
		return "", args
	case 1:
		return prefix + conditions[0].Query, append(args, conditions[0].Args...)
	}
	var b strings.Builder
	b.WriteString(prefix)
	for i, c := range conditions {
		if i > 0 {
			b.WriteString(" AND ")
		}
		b.WriteByte('(')
		b.WriteString(c.Query)
		b.WriteByte(')')
		args = append(args, c.Args...)
	}
	return b.String(), args
}

func (s *Search) parse(columns func(string) Columns) (string, []any) {
	if s.noNeedQuery {
		return "", []any{}
	}
	if s.raw {
		return s.query, s.args
	}
	// 让下一次追加 JOIN 时使用新数组，避免覆盖其他查询的 JOIN 条件。
	s.joinConditions = slices.Clip(s.joinConditions)
	var (
		fields  string
		joins   string
		groupby string
		orderby string
		limit   string
		offset  string
	)
	fieldList := append([]string(nil), s.fields...)
	if len(fieldList) == 0 {
		fields = "*"
	} else {
		// 同一次解析只补查一次主表字段
		var cols Columns
		loaded := false
		mainColumns := func() Columns {
			if !loaded {
				if columns == nil {
					columns = s.table.getColumns
				}
				cols = columns(s.tableName)
				loaded = true
			}
			return cols
		}
		for i := range fieldList {
			var tableName string
			fieldList[i], tableName, _ = s.warpField(fieldList[i], mainColumns)
			if tableName != s.tableName {
				if !s.joinConditions.HaveTable(tableName) {
					s.Joins(tableName)
				}
			}
		}
		fields = strings.Join(fieldList, ",")
	}
	for _, joincon := range s.joinConditions {
		joins += fmt.Sprintf(" LEFT JOIN %s ON %s", joincon.TableName, joincon.Condition)
	}
	where, args := buildConditionClause(" WHERE ", s.whereConditions, []any{})
	if len(s.groupConditions) > 0 {
		groupby = " GROUP BY " + strings.Join(s.groupConditions, ",")
	}
	having, args := buildConditionClause(" HAVING ", s.havingConditions, args)
	if len(s.orderbyConditions) > 0 {
		orderby = " ORDER BY " + strings.Join(s.orderbyConditions, ",")
	}
	if s.limit != nil {
		limit = " LIMIT ?"
		args = append(args, s.limit)
	}
	if s.offset != nil {
		offset = " OFFSET ?"
		args = append(args, s.offset)
	}
	query := fmt.Sprintf("SELECT %s FROM `%s`%s%s%s%s%s%s%s",
		fields,
		s.tableName,
		joins,
		where,
		groupby,
		having,
		orderby,
		limit,
		offset,
	)
	return query, args
}

// warpField 给能识别的字段加上反引号，并返回表名和字段名。
// 例如 DISTINCT user.id AS uid，只处理其中的 user.id。
func (s *Search) warpField(field string, columns func() Columns) (warpStr string, tablename string, fieldname string) {
	if !strings.ContainsAny(field, " \t\r\n") {
		return s.warpFieldSingle(field, columns)
	}

	// 只解析 [DISTINCT] 字段 [AS 别名]，不把 CASE、CAST 等表达式中的 AS 当成别名。
	parts := strings.Fields(field)
	start := 0
	if len(parts) > 1 && strings.EqualFold(parts[0], "DISTINCT") {
		start = strings.Index(field, parts[0]) + len(parts[0])
		parts = parts[1:]
	}
	if len(parts) == 0 || strings.Contains(parts[0], "(") {
		return field, s.tableName, ""
	}
	if len(parts) > 1 && (len(parts) < 3 || !strings.EqualFold(parts[1], "AS")) {
		return field, s.tableName, ""
	}

	// 只替换字段本身，保留原来的空白、别名和大小写。
	start += strings.Index(field[start:], parts[0])
	wrapped, tablename, fieldname := s.warpFieldSingle(parts[0], columns)
	return field[:start] + wrapped + field[start+len(parts[0]):], tablename, fieldname
}

// warpFieldSingle 给能识别的字段加上表名和反引号。COUNT(*) 这类表达式按原样使用。
func (s *Search) warpFieldSingle(field string, columns func() Columns) (warpStr string, tablename string, fieldname string) {
	if strings.Contains(field, ".") {
		sp := strings.Split(field, ".")
		tablename = sp[0]
		fieldname = sp[1]
		if tablename == "" {
			tablename = s.tableName
		}
		if fieldname == "" {
			fieldname = "*"
		}
		tablenameCombine := tablename
		fieldnameCombine := fieldname

		if !strings.Contains(tablename, "`") {
			tablenameCombine = "`" + tablename + "`"
		} else {
			tablename = strings.ReplaceAll(tablename, "`", "")
		}

		if !strings.Contains(fieldname, "`") && fieldname != "*" {
			fieldnameCombine = "`" + fieldname + "`"
		} else {
			fieldname = strings.ReplaceAll(fieldname, "`", "")
		}

		if cols, ok := s.table.cachedColumns(tablename); ok && cols.HaveColumn(fieldname) {
			warpStr = tablenameCombine + "." + fieldnameCombine
		} else {
			warpStr = field
		}

	} else {
		// 没写表名时，在当前表里查这个字段。
		tablename = s.tableName
		fieldname = field
		warpStr = field
		if columns().HaveColumn(field) {
			warpStr = "`" + tablename + "`.`" + field + "`"
		}
	}
	return
}

//结果展示

func (s *Search) queryRow() *SQLRows {
	if s.noNeedQuery {
		return &SQLRows{}
	}
	query, args := s.Clone().Parse()
	return s.table.Query(query, args...)
}

// RowMap 执行查询并返回第一行字符串键值映射；无需查询时返回空 RowMap。
func (s *Search) RowMap() RowMap {
	return s.queryRow().RowMap()
}

func (s *Search) queryRowsContext(ctx context.Context) *SQLRowsV2 {
	if err := ctx.Err(); err != nil {
		return &SQLRowsV2{err: err}
	}
	if s.noNeedQuery {
		return &SQLRowsV2{err: s.err}
	}
	query, args := s.parseContext(ctx)
	return s.table.QueryContext(ctx, query, args...)
}

// RowMapE 底层新版v2实现
func (s *Search) RowMapE() (RowMap, error) {
	return s.RowMapContext(s.table.requestContext())
}

// RowMapContext 底层新版v2实现
func (s *Search) RowMapContext(ctx context.Context) (RowMap, error) {
	return s.queryRowsContext(ctx).RowMap()
}

// Explain 执行 EXPLAIN 查询并返回解析后的执行计划；debug 为 true 时打印 SQL 信息。
func (s *Search) Explain(debug bool) Explain {
	if s.noNeedQuery {
		return Explain{}
	}
	query, args := s.Parse()
	p := s.table.newSQLPreview("EXPLAIN "+query, args)
	r := s.table.DataBase.query(p).RowMap()
	if debug {
		output := debugFrom(s.table.requestContext())
		output.println(fmt.Sprintf("%s\n%v\n%s", query, args, strings.TrimPrefix(p.String(), "EXPLAIN ")))
	}
	e := Explain{
		ID:           r.Int("id"),
		SelectType:   r["select_type"],
		Table:        r["table"],
		Partitions:   r["partitions"],
		Type:         r["type"],
		PossibleKeys: r["possible_keys"],
		Key:          r["key"],
		KeyLen:       r.Int("key_len"),
		Ref:          r["ref"],
		Rows:         r.Int("rows"),
		Filtered:     r.Int("filtered"),
		Extra:        r["extra"],
	}
	return e
}

// RowsMap 执行查询并返回多行字符串键值映射；无需查询时返回空 RowsMap。
func (s *Search) RowsMap() RowsMap {
	if s.noNeedQuery {
		return RowsMap{}
	}
	query, args := s.Parse()
	return s.table.Query(query, args...).RowsMap()
}

// RowsMapE 底层新版v2实现
func (s *Search) RowsMapE() (RowsMap, error) {
	return s.RowsMapContext(s.table.requestContext())
}

// RowsMapContext 底层新版v2实现；失败时不返回部分结果。
func (s *Search) RowsMapContext(ctx context.Context) (RowsMap, error) {
	return s.queryRowsContext(ctx).RowsMap()
}

// RowMapInterface 执行查询并返回第一行 interface 键值映射；无需查询时返回空 RowMapInterface。
func (s *Search) RowMapInterface() RowMapInterface {
	if s.noNeedQuery {
		return RowMapInterface{}
	}
	query, args := s.Parse()
	return s.table.Query(query, args...).RowMapInterface()
}

// RowsMapInterface 执行查询并返回多行 interface 键值映射；无需查询时返回空 RowsMapInterface。
func (s *Search) RowsMapInterface() RowsMapInterface {
	if s.noNeedQuery {
		return RowsMapInterface{}
	}
	query, args := s.Parse()
	return s.table.Query(query, args...).RowsMapInterface()
}

// RowsMapNull 执行查询并返回多行 interface 键值映射，NULL 值用 nil 替代而不是空字符串。
func (s *Search) RowsMapNull() RowsMapInterface {
	if s.noNeedQuery {
		return RowsMapInterface{}
	}
	query, args := s.Parse()
	return s.table.Query(query, args...).RowsMapNull()
}

// DoubleSlice 执行查询并返回字段索引和二维字符串结果；无需查询时返回空结果。
func (s *Search) DoubleSlice() (map[string]int, [][]string) {
	if s.noNeedQuery {
		return map[string]int{}, [][]string{}
	}
	query, args := s.Parse()
	return s.table.Query(query, args...).DoubleSlice()
}

// Int 执行查询并返回单个 int 值；指定字段时读取该字段，否则读取第一行的第一个字段。
func (s *Search) Int(args ...string) int {
	i, _ := strconv.Atoi(s.String(args...))
	return i
}

// String 执行查询并返回单个 string 值；指定字段时读取该字段，否则读取第一行的第一个字段。
func (s *Search) String(args ...string) string {
	return s.queryRow().scalar(args)
}

// Float 执行查询并返回单个 float64 值；指定字段时读取该字段，否则读取第一行的第一个字段。
func (s *Search) Float(args ...string) float64 {
	f, _ := strconv.ParseFloat(s.String(args...), 64)
	return f
}

// Bool 执行查询并返回单个 bool 值；指定字段时读取该字段，否则读取第一行的第一个字段。
func (s *Search) Bool(args ...string) bool {
	return s.String(args...) == "1"
}

// Deprecated: 请使用Struct代替
// Finds 执行查询并将结果填充到传入结构体或结构体切片中。
func (s *Search) Finds(v any) error {
	if s.noNeedQuery {
		return s.err
	}
	query, args := s.Parse()
	return s.table.FindAll(v, append([]any{query}, args...)...)
}
