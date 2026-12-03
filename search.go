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

// In 添加 field IN (...) 条件，args 可传多个值或单个切片；空参数时不添加条件。
func (s *Search) In(field string, args ...any) *Search {
	//in没有参数的话SQL就会报错
	if len(args) == 0 {
		return s
	}
	if len(args) == 1 {
		args = expandSlice(args[0])
	}
	// 解析之后还可能为0
	if len(args) == 0 {
		return s
	}
	s.whereConditions = append(s.whereConditions, WhereCon{Query: fmt.Sprintf("%s IN (%s)", field, placeholder(len(args))), Args: args})
	return s
}

// MustIn 添加 field IN (...) 条件，空参数或空切片时标记为无需查询。
func (s *Search) MustIn(field string, args ...any) *Search {
	// 强制 in nothing 不查询。
	if len(args) == 0 {
		s.noNeedQuery = true
		return s
	}
	if len(args) == 1 {
		args = expandSlice(args[0])
	}
	// 解析之后还可能为0
	if len(args) == 0 {
		s.noNeedQuery = true
		return s
	}
	s.whereConditions = append(s.whereConditions, WhereCon{Query: fmt.Sprintf("%s IN (%s)", field, placeholder(len(args))), Args: args})
	return s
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
		s.table.mm.RLock()
		joinCols := s.table.tableColumns[tablename]
		mainCols := s.table.tableColumns[s.tableName]
		s.table.mm.RUnlock()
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
	return work.parse(func(name string) Columns { return s.table.getColumnsContext(ctx, name) })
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
		fields       string
		joins        string
		paddingwhere string
		wheres       []string
		groupby      string
		having       string
		orderby      string
		limit        string
		offset       string
	)
	fieldList := append([]string(nil), s.fields...)
	args := []any{}
	if len(fieldList) == 0 {
		fields = "*"
	} else {
		for i := range fieldList {
			var tableName string
			fieldList[i], tableName, _ = s.warpField(fieldList[i], columns)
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
	for _, wherecon := range s.whereConditions {
		paddingwhere = " WHERE "
		wheres = append(wheres, wherecon.Query)
		args = append(args, wherecon.Args...)
	}
	if len(s.groupConditions) > 0 {
		groupby = " GROUP BY " + strings.Join(s.groupConditions, ",")
	}
	if len(s.havingConditions) > 0 {
		hcs := []string{}
		for _, c := range s.havingConditions {
			hcs = append(hcs, c.Query)
			args = append(args, c.Args...)
		}
		having = " HAVING " + strings.Join(hcs, " AND ")
	}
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
	query := fmt.Sprintf("SELECT %s FROM `%s`%s%s%s%s%s%s%s%s",
		fields,
		s.tableName,
		joins,
		paddingwhere,
		strings.Join(wheres, " AND "),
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
func (s *Search) warpField(field string, columns func(string) Columns) (warpStr string, tablename string, fieldname string) {
	if strings.Contains(field, " ") {
		if strings.Contains(field, "AS") {
			sp := strings.Split(field, " ")
			for i := range sp {
				if sp[i] == "AS" {
					sp[i-1], tablename, fieldname = s.warpFieldSingle(sp[i-1], columns)
					warpStr = strings.Join(sp, " ")
					break
				}
			}
		} else {
			sp := strings.Split(field, " ")
			sp[len(sp)-1], tablename, fieldname = s.warpFieldSingle(sp[len(sp)-1], columns)
			warpStr = strings.Join(sp, " ")
		}
	} else {
		return s.warpFieldSingle(field, columns)
	}
	return
}

// warpFieldSingle 给能识别的字段加上表名和反引号。COUNT(*) 这类表达式按原样使用。
func (s *Search) warpFieldSingle(field string, columns func(string) Columns) (warpStr string, tablename string, fieldname string) {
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
		if columns == nil {
			columns = s.table.getColumns
		}
		cols := columns(tablename)
		for _, col := range cols {
			if col.Name == field {
				warpStr = "`" + tablename + "`.`" + field + "`"
				break
			}
		}
	}
	return
}

//结果展示

// RowMap 执行查询并返回第一行字符串键值映射；无需查询时返回空 RowMap。
func (s *Search) RowMap() RowMap {
	if s.noNeedQuery {
		return RowMap{}
	}
	nb := (*s).Clone()
	query, args := nb.Parse()
	return s.table.Query(query, args...).RowMap()
}

// RowMapE 底层新版v2实现
func (s *Search) RowMapE() (RowMap, error) {
	return s.RowMapContext(s.table.requestContext())
}

// RowMapContext 底层新版v2实现
func (s *Search) RowMapContext(ctx context.Context) (RowMap, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.noNeedQuery {
		return RowMap{}, nil
	}
	query, args := s.parseContext(ctx)
	return s.table.QueryContext(ctx, query, args...).RowMap()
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
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.noNeedQuery {
		return RowsMap{}, nil
	}
	query, args := s.parseContext(ctx)
	return s.table.QueryContext(ctx, query, args...).RowsMap()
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
	row := s.RowMap()
	if len(args) == 0 {
		for _, v := range row {
			i, _ := strconv.Atoi(v)
			return i
		}
	} else {
		i, _ := strconv.Atoi(row[args[0]])
		return i
	}
	return 0
}

// String 执行查询并返回单个 string 值；指定字段时读取该字段，否则读取第一行的第一个字段。
func (s *Search) String(args ...string) string {
	row := s.RowMap()
	if len(args) == 0 {
		for _, v := range row {
			return v
		}
	} else {
		return row[args[0]]
	}
	return ""
}

// Float 执行查询并返回单个 float64 值；指定字段时读取该字段，否则读取第一行的第一个字段。
func (s *Search) Float(args ...string) float64 {
	row := s.RowMap()
	val := "0"
	if len(args) == 0 {
		for _, v := range row {
			val = v
			break
		}
	} else {
		val = row[args[0]]
	}
	f, _ := strconv.ParseFloat(val, 64)
	return f
}

// Bool 执行查询并返回单个 bool 值；指定字段时读取该字段，否则读取第一行的第一个字段。
func (s *Search) Bool(args ...string) bool {
	row := s.RowMap()
	return row.Bool(args...)
}

// Deprecated: 请使用Struct代替
// Finds 执行查询并将结果填充到传入结构体或结构体切片中。
func (s *Search) Finds(v any) error {
	if s.noNeedQuery {
		return nil
	}
	query, args := s.Parse()
	return s.table.FindAll(v, append([]any{query}, args...)...)
}
