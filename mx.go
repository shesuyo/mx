package mx

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"maps"
	"reflect"
	"strconv"
	"strings"
	"sync"
)

// 变量
var (
	TimeFormat = "2006-01-02 15:04:05"

	//错误
	ErrExec = errors.New("SQL执行错误")
	ErrArgs = errors.New("SQL参数错误")

	ErrInsertRepeat = errors.New("重复插入")
	ErrInsertData   = errors.New("插入数据库异常")
	ErrNoUpdateKey  = errors.New("没有更新主键")
	ErrNoDeleteKey  = errors.New("删除需要条件")
	ErrMayBeAttack  = errors.New("可能受到攻击")

	ErrMustBeAddr     = errors.New("必须为值引用")
	ErrMustBeSlice    = errors.New("必须为Slice")
	ErrMustNeedID     = errors.New("必须要有ID")
	ErrNotSupportType = errors.New("不支持类型")
)

// DataBase 数据库链接
type DataBase struct {
	Driver         string
	Schema         string //数据库名
	tableColumns   map[string]Columns
	dataSourceName string
	db             *sql.DB
	log            Logger
	logOptions     LogOptions
	ctx            context.Context // 仅在 WithContext 返回的副本上保存请求上下文

	mm *sync.RWMutex // 读写表的字段缓存或 Parse 保存的 JOIN 条件时加锁
}

// NewDataBase 创建一个新的数据库链接
func NewDataBase(dataSourceName string, confs ...Config) (*DataBase, error) {
	var (
		conf Config
	)

	if len(confs) > 0 {
		conf = confs[0]
	} else {
		conf = DefaultConfig
	}
	conf.parse()

	if strings.HasPrefix(dataSourceName, "postgres://") {
		db, err := sql.Open("postgres", dataSourceName)
		if err != nil {
			return nil, err
		}
		if err = checkDBInitContext(db, conf); err != nil {
			return nil, err
		}
		mx := &DataBase{
			Driver:         "postgres",
			log:            conf.Log,
			logOptions:     conf.LogOptions,
			tableColumns:   make(map[string]Columns),
			dataSourceName: dataSourceName,
			db:             db,
			mm:             new(sync.RWMutex),
		}
		return mx, nil
	}
	if strings.HasPrefix(dataSourceName, "dm://") {
		db, err := sql.Open("dm", dataSourceName)
		if err != nil {
			return nil, err
		}
		if err = checkDBInitContext(db, conf); err != nil {
			return nil, err
		}
		mx := &DataBase{
			Driver:         "dm",
			log:            conf.Log,
			logOptions:     conf.LogOptions,
			tableColumns:   make(map[string]Columns),
			dataSourceName: dataSourceName,
			db:             db,
			mm:             new(sync.RWMutex),
		}
		return mx, nil
	}
	if strings.HasPrefix(dataSourceName, "db2://") {
		db, err := sql.Open("go_ibm_db", dataSourceName[6:])
		if err != nil {
			return nil, err
		}
		if err = checkDBInitContext(db, conf); err != nil {
			return nil, err
		}
		mx := &DataBase{
			Driver:         "db2",
			log:            conf.Log,
			logOptions:     conf.LogOptions,
			tableColumns:   make(map[string]Columns),
			dataSourceName: dataSourceName,
			db:             db,
			mm:             new(sync.RWMutex),
		}
		return mx, nil
	}
	if after, ok := strings.CutPrefix(dataSourceName, "sqlserver://"); ok {
		db, err := sql.Open("sqlserver", after)
		if err != nil {
			return nil, err
		}
		if err = checkDBInitContext(db, conf); err != nil {
			return nil, err
		}
		mx := &DataBase{
			Driver:         "sqlserver",
			log:            conf.Log,
			logOptions:     conf.LogOptions,
			tableColumns:   make(map[string]Columns),
			dataSourceName: dataSourceName,
			db:             db,
			mm:             new(sync.RWMutex),
		}
		return mx, nil
	}

	dataSourceName = mysqlDSNWithDefaults(dataSourceName)
	db, err := sql.Open("mysql", dataSourceName)
	if err != nil {
		return nil, err
	}
	if err = checkDBInitContext(db, conf); err != nil {
		return nil, err
	}
	mx := &DataBase{
		Driver:         "", //默认空就是mysql
		tableColumns:   make(map[string]Columns),
		dataSourceName: dataSourceName,
		db:             db,
		mm:             new(sync.RWMutex),
		log:            conf.Log,
		logOptions:     conf.LogOptions,
	}

	mx.Schema = mx.Query("SELECT DATABASE()").String()
	if mx.Schema == "" {
		if !conf.IgnoreNoDatabaseWarning {
			log.Println("MX WARNING: 这是一个没有选择数据库的链接。")
		}
		return mx, nil
	}
	tables := mx.Query(schemaColumnsQuery, mx.Schema).RowsMap().MapIndexs("TABLE_NAME")
	for tableName, cols := range tables {
		mx.tableColumns[tableName] = columnsFromRows(cols)
	}
	return mx, nil
}

func checkDBInit(db *sql.DB, conf Config) error {
	return checkDBInitContext(db, conf)
}

func checkDBInitContext(db *sql.DB, conf Config) error {
	// 直接用带超时的 PingContext，避免额外 goroutine 在超时后阻塞泄漏。
	ctx, cancel := context.WithTimeout(context.Background(), conf.Timeout)
	defer cancel()

	if err := db.PingContext(ctx); err != nil {
		// 初始化失败时关闭db以释放连接
		_ = db.Close()
		if errors.Is(err, context.DeadlineExceeded) {
			return errors.New("连接超时")
		}
		return err
	}
	db.SetMaxIdleConns(conf.MaxIdleConns)
	db.SetMaxOpenConns(conf.MaxOpenConns)
	return nil
}

/*
	CRUD colums table
*/

// HaveTable 是否有这张表
func (db *DataBase) HaveTable(tablename string) bool {
	return db.haveTablename(tablename)
}

func (db *DataBase) haveTablename(tableName string) bool {
	_, ok := db.cachedColumns(tableName)
	return ok
}

// getColumns 返回表的字段信息。缓存里没有时，从数据库读取并放入缓存。
func (db *DataBase) getColumns(tableName string) Columns {
	cols, _ := db.getColumnsContext(db.requestContext(), tableName)
	return cols
}

func (db *DataBase) getColumnsContext(ctx context.Context, tableName string) (Columns, error) {
	if names, ok := db.cachedColumns(tableName); ok {
		return names, nil
	}
	if db.Schema == "" {
		return nil, nil
	}
	rows, err := db.QueryContext(ctx, columnsQuery, db.Schema, tableName).RowsMap()
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	cols := columnsFromRows(rows)
	db.mm.Lock()
	defer db.mm.Unlock()
	if shared := db.tableColumns[tableName]; shared != nil {
		if len(shared) == 0 {
			maps.Copy(shared, cols)
		}
		return shared, nil
	}
	db.tableColumns[tableName] = cols
	return cols, nil
}

// 初始化和按表补查都限定当前数据库，避免混入其他库的同名表字段。
const schemaColumnsQuery = "SELECT TABLE_SCHEMA,TABLE_NAME,COLUMN_NAME,COLUMN_COMMENT,COLUMN_TYPE,DATA_TYPE,IS_NULLABLE FROM information_schema.`COLUMNS` WHERE TABLE_SCHEMA = ?"
const columnsQuery = schemaColumnsQuery + " AND TABLE_NAME = ?"

func (db *DataBase) cachedColumns(tableName string) (Columns, bool) {
	db.mm.RLock()
	defer db.mm.RUnlock()
	cols := db.tableColumns[tableName]
	if len(cols) == 0 {
		return nil, false
	}
	return cols, true
}

func columnsFromRows(rows RowsMap) Columns {
	cols := make(Columns, len(rows))
	for _, v := range rows {
		cols[v["COLUMN_NAME"]] = Column{
			Schema:     v["TABLE_SCHEMA"],
			Table:      v["TABLE_NAME"],
			Name:       v["COLUMN_NAME"],
			Comment:    v["COLUMN_COMMENT"],
			ColumnType: v["COLUMN_TYPE"],
			DataType:   v["DATA_TYPE"],
			IsNullAble: v["IS_NULLABLE"] == "YES",
		}
	}
	return cols
}

// Table 返回一个Table
func (db *DataBase) Table(tableName string) *Table {
	return db.newTable(tableName, db.Driver == "")
}

// 结构体写入在映射字段时补查，以便直接返回查询错误。
func (db *DataBase) newTable(tableName string, loadColumns bool) *Table {
	table := new(Table)
	table.DataBase = db
	table.tableName = tableName
	table.Search = &Search{
		table:     table,
		tableName: tableName,
	}
	if loadColumns {
		table.Columns = db.getColumns(tableName)
	} else {
		table.Columns, _ = db.cachedColumns(tableName)
	}
	if table.Columns == nil && db.Schema != "" {
		db.mm.Lock()
		if db.tableColumns[tableName] == nil {
			db.tableColumns[tableName] = make(Columns)
		}
		table.Columns = db.tableColumns[tableName]
		db.mm.Unlock()
	}
	return table
}

// WithContext 返回使用 ctx 的数据库副本，共享原连接池和字段缓存。
func (db *DataBase) WithContext(ctx context.Context) *DataBase {
	bound := *db
	bound.ctx = ctx
	return &bound
}

func (db *DataBase) requestContext() context.Context {
	if db.ctx != nil {
		return db.ctx
	}
	return context.Background()
}

/*
	查询 执行
*/

// Query 通过连接池执行 SQL 查询，可以用 RowMap 或 RowsMap 读取结果。
func (db *DataBase) Query(query string, args ...any) *SQLRows {
	return db.query(db.newSQLPreview(query, args))
}

func (db *DataBase) query(p *sqlPreview) *SQLRows {
	rows, debug, err := db.queryContext(db.requestContext(), db.db, p)
	return &SQLRows{rows: rows, err: err, driver: db.Driver, debug: debug}
}

// QueryV2 执行查询，返回默认携带错误的新版结果读取器。
func (db *DataBase) QueryV2(query string, args ...any) *SQLRowsV2 {
	return db.QueryContext(db.requestContext(), query, args...)
}

// QueryContext QueryV2 with ctx
func (db *DataBase) QueryContext(ctx context.Context, query string, args ...any) *SQLRowsV2 {
	rows, debug, err := db.queryContext(ctx, db.db, db.newSQLPreview(query, args))
	return &SQLRowsV2{rows: rows, err: err, debug: debug}
}

type sqlExecutor interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

func (db *DataBase) queryContext(ctx context.Context, conn sqlExecutor, p *sqlPreview) (*sql.Rows, *queryDebug, error) {
	debug := debugFrom(ctx)
	start := db.sqlStart(debug, p)
	rows, err := conn.QueryContext(ctx, p.query, p.args...)
	pending := db.logSQLResult(debug, sqlElapsed(start), p, QueryWay, err, nil)
	return rows, pending, err
}

// Exec 用于底层执行，一般是INSERT INTO、DELETE、UPDATE。
func (db *DataBase) Exec(query string, args ...any) *SQLResult {
	return db.ExecContext(db.requestContext(), query, args...)
}

// ExecContext exec witdh ctx
func (db *DataBase) ExecContext(ctx context.Context, query string, args ...any) *SQLResult {
	return db.execContext(ctx, db.db, query, args...)
}

func (db *DataBase) execContext(ctx context.Context, conn sqlExecutor, query string, args ...any) *SQLResult {
	p := db.newSQLPreview(query, args)
	debug := debugFrom(ctx)
	start := db.sqlStart(debug, p)
	ret, err := conn.ExecContext(ctx, query, args...)
	duration := sqlElapsed(start)
	var affected *int64
	if debug.enabled && err == nil && ret != nil {
		n, countErr := ret.RowsAffected()
		cached := &debugExecResult{Result: ret, affected: n, err: countErr}
		ret = cached
		if countErr == nil {
			affected = &cached.affected
		}
	}
	db.logSQLResult(debug, duration, p, ExecWay, err, affected)
	return &SQLResult{result: ret, err: err}
}

// DB 返回一个DB链接，查询后一定要关闭col，而不能关闭*sql.DB。
func (db *DataBase) DB() *sql.DB {
	return db.db
}

/*
	结构体 增删改查
*/

// Create 根据相应单个结构体进行创建
// 一定要是地址
// 需要检查Before函数
// 需要按需转换成map(考虑ignore)
// 需要检查After函数
// TODO 一次性创建整个嵌套结构体
func (db *DataBase) Create(obj any) (int, error) {

	v := reflect.ValueOf(obj)
	if v.Kind() != reflect.Pointer || v.IsNil() {
		return 0, ErrMustBeAddr
	}
	tableName := getStructDBName(v)

	if err := callModelHook(v, BeforeCreate); err != nil {
		return 0, err
	}
	table := db.newTable(tableName, false)
	m, err := structToMap(v, table, nil)
	if err != nil {
		return 0, err
	}
	if m["id"] == "" {
		delete(m, "id")
	}
	id, err := table.Create(m)
	if err != nil {
		return 0, err
	}

	rID := v.Elem().FieldByName("ID")
	if rID.IsValid() {
		if err := setReflectValue(rID, stringByte(strconv.Itoa(id))); err != nil {
			return id, err
		}
	}

	if err := callModelHook(v, AfterCreate); err != nil {
		return id, err
	}
	return id, nil
}

// Creates 根据相应多个结构体进行创建
func (db *DataBase) Creates(objs any) ([]int, error) {
	ids := []int{}
	v := reflect.ValueOf(objs)
	if v.Kind() != reflect.Pointer {
		return ids, ErrMustBeAddr
	}
	if v.Elem().Kind() != reflect.Slice {
		return ids, ErrMustBeSlice
	}

	for i, num := 0, v.Elem().Len(); i < num; i++ {
		obj := v.Elem().Index(i).Addr()
		id, err := db.Create(obj.Interface())
		if err != nil {
			return ids, err
		}
		ids = append(ids, int(id))
	}

	return ids, nil
}

// Delete Delete
func (db *DataBase) Delete(obj any) (int, error) {
	v := reflect.ValueOf(obj)
	if v.Kind() != reflect.Pointer {
		return 0, ErrMustBeAddr
	}
	if err := callModelHook(v, BeforeDelete); err != nil {
		return 0, err
	}
	id := getStructID(v)
	if id == 0 {
		return 0, ErrMustNeedID
	}
	tableName := getStructDBName(v)

	count, err := db.Table(tableName).Delete(map[string]any{"id": id})
	if err != nil {
		return int(count), err
	}
	if err := callModelHook(v, AfterDelete); err != nil {
		return int(count), err
	}
	return int(count), nil
}

// Deletes Deletes
func (db *DataBase) Deletes(objs any) (int, error) {
	var affCount int
	v := reflect.ValueOf(objs)
	if v.Kind() != reflect.Pointer {
		return 0, ErrMustBeAddr
	}
	if v.Elem().Kind() != reflect.Slice {
		return 0, ErrMustBeSlice
	}

	for i, num := 0, v.Elem().Len(); i < num; i++ {
		aff, err := db.Delete(v.Elem().Index(i).Addr().Interface())
		affCount += aff
		if err != nil {
			return affCount, err
		}
	}
	return affCount, nil
}

// Update Update
func (db *DataBase) Update(obj any) error {
	//根据ID进行Update
	v := reflect.ValueOf(obj)
	if v.Kind() != reflect.Pointer {
		return ErrMustBeAddr
	}
	if err := callModelHook(v, BeforeUpdate); err != nil {
		return err
	}
	tableName := getStructDBName(v)
	table := db.newTable(tableName, false)
	m, err := structToMap(v, table, nil)
	if err != nil {
		return err
	}
	_, err = table.Update(m)
	if err != nil {
		return err
	}
	if err := callModelHook(v, AfterUpdate); err != nil {
		return err
	}
	return nil
}

// Updates Updates
func (db *DataBase) Updates(objs any) (int, error) {
	v := reflect.ValueOf(objs)
	if v.Kind() != reflect.Pointer {
		return 0, ErrMustBeAddr
	}
	if v.Elem().Kind() != reflect.Slice {
		return 0, ErrMustBeSlice
	}

	for i, num := 0, v.Elem().Len(); i < num; i++ {
		err := db.Update(v.Elem().Index(i).Addr().Interface())
		if err != nil {
			return i, err
		}
	}
	return v.Elem().Len(), nil
}

// Deprecated: 请将逻辑替换成Struct
// Find 将查找数据放到结构体里面
// 如果不传条件则是查找所有人
// Read Find Select
func (db *DataBase) Find(obj any, args ...any) error {
	var (
		v = reflect.ValueOf(obj)

		tableName = ""
		where     = " WHERE 1 "

		rawSqlflag = false
	)

	if v.Kind() != reflect.Pointer || v.IsNil() {
		return ErrMustBeAddr
	}
	elem := v.Elem()

	if len(args) > 0 {
		if sql, ok := args[0].(string); ok {
			if strings.Contains(sql, "SELECT") {
				rawSqlflag = true
				err := db.Query(sql, args[1:]...).Find(obj)
				if err != nil {
					return err
				}
			}
		}
	}

	if !rawSqlflag {
		if elem.Kind() == reflect.Slice {
			tableName = getStructDBName(reflect.New(elem.Type().Elem()))
		} else {
			tableName = getStructDBName(elem)
		}

		if len(args) == 1 {
			if id := Int(args[0]); id != 0 {
				where += " AND id = ? "
				args = append(args, id)
			} else {
				args = append(args, nil)
			}
		} else if len(args) > 1 {
			where += "AND " + args[0].(string)
		} else {
			//avoid args[1:]... bounds out of range
			args = append(args, nil)

			//如果没有传参数，那么参数就在结构体本身。（只支持ID,而且是结构体的时候）
			if elem.Kind() == reflect.Struct {
				rID := elem.FieldByName("ID")
				if rID.IsValid() {
					rIDInt64 := rID.Int()
					if rIDInt64 != 0 {
						where += " AND id = ? "
						args = append(args, rIDInt64)
					}
				}
			}
		}

		err := db.Query(fmt.Sprintf("SELECT * FROM `%s` %s", tableName, where), args[1:]...).Find(obj)
		if err != nil {
			return err
		}
	}

	switch elem.Kind() {
	case reflect.Slice:
		for i, num := 0, elem.Len(); i < num; i++ {
			if err := callModelHook(elem.Index(i).Addr(), AfterFind); err != nil {
				return err
			}
		}
	case reflect.Struct:
		if err := callModelHook(v, AfterFind); err != nil {
			return err
		}
	}

	return nil
}

// connection 找出两张表之间的关联
/*
	根据belong查询master
	master是要查找的，belong是已知的。
*/
func (db *DataBase) connection(target string, got reflect.Value) ([]any, bool) {
	//"SELECT `master`.* FROM `master` WHERE `belong_id` = ? ", belongID
	//"SELECT `master`.* FROM `master` LEFT JOIN `belong` ON `master`.id = `belong`.master_id WHERE `belong`.id = ?"
	//"SELECT `master`.* FROM `master` LEFT JOIN `belong` ON `master`.belong_id = `belong`.id WHERE `belong`.id = ?"
	//"SELECT `master`.* FROM `master` LEFT JOIN `master_belong` ON `master_belong`.master_id = `master`.id WHERE `master_belong`.belong_id = ?", belongID
	//"SELECT `master`.* FROM `master` LEFT JOIN `belong_master` ON `belong_master`.master_id = `master`.id WHERE `belong_master`.belong_id = ?", belongID
	// 首先实现正常的逻辑，然后再进行所有逻辑的判断。

	ttn := target                      //target table name
	gtn := ToDBName(got.Type().Name()) // got table name

	//fmt.Println(ttn, gtn)

	gtnCols, _ := db.cachedColumns(gtn)
	ttnCols, _ := db.cachedColumns(ttn)

	if gtnCols.HaveColumn(ttn + "_id") {
		// got: question_option question_id
		// target: question
		// select * from question where id = question_option.question_id
		//return db.RowSQL(fmt.Sprintf("SELECT `%s`.* FROM `%s` WHERE %s = ?", gtn, gtn, "id"), got.FieldByName(ttn+"_id").Interface())
		return []any{fmt.Sprintf("SELECT `%s`.* FROM `%s` WHERE %s = ?", gtn, gtn, "id"), got.FieldByName(ToStructName(ttn + "_id")).Interface()}, true
	}

	if ttnCols.HaveColumn(gtn + "_id") {
		//got: question
		//target:question_options
		//select * from question_options where question.options.question_id = question.id
		//		return db.RowSQL(fmt.Sprintf("SELECT * FROM `%s` WHERE %s = ?", ttn, gtn+"_id"), got.FieldByName("id").Interface())
		return []any{fmt.Sprintf("SELECT * FROM `%s` WHERE %s = ?", ttn, gtn+"_id"), got.FieldByName("ID").Interface()}, true
	}

	//group_section
	//got: group
	//target: section
	//SELECT section.* FROM section LEFT JOIN group_section ON group_section.section_id = section.id WHERE group_section.group_id = group.id

	ctn := ""
	if db.haveTablename(ttn + "_" + gtn) {
		ctn = ttn + "_" + gtn
	}

	if db.haveTablename(gtn + "_" + ttn) {
		ctn = gtn + "_" + ttn
	}

	if ctn != "" {
		ctnCols, _ := db.cachedColumns(ctn)
		if ctnCols.HaveColumn(gtn+"_id") && ctnCols.HaveColumn(ttn+"_id") {
			//			return db.RowSQL(fmt.Sprintf("SELECT `%s`.* FROM `%s` LEFT JOIN %s ON %s.%s = %s.%s WHERE %s.%s = ?", ttn, ttn, ctn, ctn, ttn+"_id", ttn, "id", ctn, gtn+"_id"),
			//				got.FieldByName("id").Interface())
			return []any{fmt.Sprintf("SELECT `%s`.* FROM `%s` LEFT JOIN %s ON %s.%s = %s.%s WHERE %s.%s = ?", ttn, ttn, ctn, ctn, ttn+"_id", ttn, "id", ctn, gtn+"_id"),
				got.FieldByName("ID").Interface()}, true
		}
	}

	return []any{}, false
}

// Deprecated: 请使用 Table.Struct 代替，并手动控制子表查询。
// FindAll 在需要的时候将自动查询结构体子结构体
func (db *DataBase) FindAll(v any, args ...any) error {
	if err := db.Find(v, args...); err != nil {
		return err
	}
	//首先查找字段，然后再查找结构体和Slice
	/*
		首先实现结构体
		不处理结构体里面的指针

	*/
	rv := reflect.ValueOf(v).Elem()
	switch rv.Kind() {
	case reflect.Struct:
		db.setStructField(rv)
	case reflect.Slice:
		for i := 0; i < rv.Len(); i++ {
			db.setStructField(rv.Index(i))
		}
	default:
		return ErrNotSupportType
	}
	return nil
}

func (db *DataBase) setStructField(rv reflect.Value) {
	for i := 0; i < rv.NumField(); i++ {
		field := rv.Field(i)
		if rv.Type().Field(i).Tag.Get("mx") == "-" {
			continue
		}
		switch field.Kind() {
		case reflect.Struct:
			con, ok := db.connection(ToDBName(rv.Field(i).Type().Name()), rv)
			if ok {
				db.FindAll(rv.Field(i).Addr().Interface(), con...)
			}
		case reflect.Slice:
			con, ok := db.connection(ToDBName(rv.Field(i).Type().Elem().Name()), rv)
			if ok {
				db.FindAll(rv.Field(i).Addr().Interface(), con...)
			}
		}
	}
}
