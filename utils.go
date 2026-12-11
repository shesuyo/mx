package mx

import (
	"database/sql"
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
	"unsafe"
)

var (
	structNameMap map[string]string
	//m和rm公用同一个
	dbNameMap = NewMapStringString()

	placeholders = []string{"", "?", "?,?", "?,?,?", "?,?,?,?", "?,?,?,?,?", "?,?,?,?,?,?", "?,?,?,?,?,?,?", "?,?,?,?,?,?,?,?", "?,?,?,?,?,?,?,?,?", "?,?,?,?,?,?,?,?,?,?"}
)

// SafeMapStringString 安全的map[string]string
type SafeMapStringString struct {
	m  map[string]string
	mu sync.RWMutex
}

// Get Get
func (safe *SafeMapStringString) Get(key string) (string, bool) {
	safe.mu.RLock()
	val, ok := safe.m[key]
	safe.mu.RUnlock()
	return val, ok
}

// Set Set
func (safe *SafeMapStringString) Set(key, val string) {
	safe.mu.Lock()
	safe.m[key] = val
	safe.mu.Unlock()
}

// NewMapStringString 返回一个安全的map[string]string
func NewMapStringString() *SafeMapStringString {
	safe := new(SafeMapStringString)
	safe.m = make(map[string]string)
	return safe
}

// ToDBName 将结构体的字段名字转换成对应数据库字段名
func ToDBName(name string) string {
	val, ok := dbNameMap.Get(name)
	if ok {
		return val
	}
	return toDBName(name)
}

// ToStructName 数据库字段名转换成对应结构体名
func ToStructName(name string) string {
	if name == "" {
		return ""
	}

	val, ok := dbNameMap.Get(name)
	if ok {
		return val
	}

	return toStructName(name)
}

func toStructName(name string) string {
	sp := strings.Split(name, "_")
	for i := range sp {
		val := structNameMap[sp[i]]
		if val == "" {
			if len(sp[i]) > 0 && sp[i][0] >= 'a' && sp[i][0] <= 'z' {
				val = string(sp[i][0]-32) + sp[i][1:]
			}
		}
		sp[i] = val
	}
	structName := strings.Join(sp, "")
	dbNameMap.Set(name, structName)
	return structName
}

var (
	fullTitles         = []string{"API", "CPU", "CSS", "CID", "DNS", "EOF", "EPC", "GUID", "HTML", "HTTP", "HTTPS", "ID", "UID", "IP", "JSON", "QPS", "RAM", "RHS", "RPC", "SLA", "SN", "SMTP", "SSH", "TLS", "TTL", "UI", "UID", "UUID", "URI", "URL", "UTF8", "VM", "XML", "XSRF", "XSS", "PY"}
	fullTitlesReplacer *strings.Replacer
)

func init() {
	var oldnew []string
	for _, title := range fullTitles {
		oldnew = append(oldnew, title, "_"+strings.ToLower(title))
	}
	for i := 'A'; i <= 'Z'; i++ {
		oldnew = append(oldnew, string(i), "_"+string(i+32))
	}
	fullTitlesReplacer = strings.NewReplacer(oldnew...)

	structNameMap = make(map[string]string, len(fullTitles))
	for _, title := range fullTitles {
		structNameMap[strings.ToLower(title)] = title
	}
}

// 旧版本，只能针对固定字段进行转换
func toDBName(name string) string {
	dbName := fullTitlesReplacer.Replace(name)
	if len(dbName) >= 1 {
		dbNameMap.Set(name, dbName[1:])
		dbNameMap.Set(dbName[1:], name)
		return dbName[1:]
	}
	return ""
}

func ksvs(m map[string]any, keyTail ...string) ([]string, []any) {
	kt := ""
	ks := []string{}
	vs := []any{}
	if len(keyTail) > 0 {
		kt = keyTail[0]
	}
	for k, v := range m {
		if expr, ok := v.(Expr); ok {
			state := expr.State
			switch expr.spec {
			case ExprAdd:
				state = fmt.Sprintf("`%s` + ? ", k)
			}
			ks = append(ks, fmt.Sprintf("`%s` = %s", k, state))
			vs = append(vs, expr.Args...)
		} else {
			ks = append(ks, " `"+k+"`"+kt)
			vs = append(vs, v)
		}

	}
	return ks, vs
}

// 返回对应个数参数占位符
func argslice(l int) string {
	s := []string{}
	for range l {
		s = append(s, "?")
	}
	return strings.Join(s, ",")
}

// 只缓存结构体字段对应的列名，写入时再按当前表的列筛选。
var structTagMap sync.Map

func getTags(t reflect.Type) []string {
	if tags, ok := structTagMap.Load(t); ok {
		return tags.([]string)
	}
	tags := make([]string, t.NumField())
	for i := range tags {
		field := t.Field(i)
		name := field.Tag.Get("mx")
		if name == "-" {
			continue
		}
		if name == "" {
			name = toDBName(field.Name)
		}
		tags[i] = name
	}
	actual, _ := structTagMap.LoadOrStore(t, tags)
	return actual.([]string)
}

// structToMap 提取当前表可写入的结构体字段。
func structToMap(v reflect.Value, table *Table, omit map[string]bool) (map[string]any, error) {
	cols, err := table.columns()
	if err != nil {
		return nil, fmt.Errorf("mx: 读取表 %q 的字段失败: %w", table.Name(), err)
	}
	if len(cols) == 0 {
		return nil, fmt.Errorf("mx: 未获取到表 %q 的字段，无法写入结构体", table.Name())
	}
	v = reflect.Indirect(v)
	tags := getTags(v.Type())
	m := make(map[string]any, len(tags))

	for i, name := range tags {
		column, ok := cols[name]
		if name == "" || !ok || omit[name] {
			continue
		}
		refField := v.Field(i)
		fieldVal := refField.Interface()
		if name == "id" && isReflectZero(refField) {
			continue
		}
		if fieldVal == "" && (column.DataType == "datetime" || column.DataType == "date") {
			continue
		}
		if refField.Kind() == reflect.Struct || refField.Kind() == reflect.Slice {
			bs, err := json.Marshal(fieldVal)
			if err != nil {
				return nil, fmt.Errorf("mx: %s.%s JSON 序列化失败: %w", table.Name(), name, err)
			}
			fieldVal = byteString(bs)
		}
		m[name] = fieldVal
	}

	return m, nil
}

func isReflectZero(v reflect.Value) bool {
	if !v.IsValid() {
		return true
	}
	return v.IsZero()
}

// Placeholder sql占位
// n == 1 return ?
// n == 2 return ?,?
func Placeholder(n int) string {
	return placeholder(n)
}

func placeholder(n int) string {
	if n <= 10 {
		return placeholders[n]
	}
	holder := []string{}
	for range n {
		holder = append(holder, "?")
	}
	return strings.Join(holder, ",")
}

// MapsToCRUDRows convert []map[string]string to mx.RowsMap
func MapsToCRUDRows(m []map[string]string) RowsMap {
	rm := RowsMap{}
	for _, v := range m {
		rm = append(rm, RowMap(v))
	}
	return rm
}

// WhereTimeParse 只返回 SQL 条件，时间无效时返回恒假条件。
func WhereTimeParse(field, ts string, years, months, days int) string {
	query, err := timeCondition(field, ts, years, months, days)
	if err != nil {
		return "1 = 0"
	}
	return query
}

func timeCondition(field, ts string, years, months, days int) (string, error) {
	t, err := timeParse(ts)
	if err != nil {
		return "", err
	}
	a := t.Format(timeFormat)
	b := t.AddDate(years, months, days).Format(timeFormat)
	return fmt.Sprintf("(%s >= '%s' AND %s < '%s')", field, a, field, b), nil
}

const timeFormat = "2006-01-02 15:04:05"

var (
	errPeriodParse = errors.New("时间格式错误")

	reflectTimeType        = reflect.TypeFor[time.Time]()
	reflectSQLNullTimeType = reflect.TypeFor[sql.NullTime]()
)

// 只接受精确到年、月、日、时、分或秒的完整格式。
func timeParse(ts string) (time.Time, error) {
	switch len(ts) {
	case 4, 7, 10, 13, 16, 19:
		return time.ParseInLocation(timeFormat[:len(ts)], ts, time.Local)
	default:
		return time.Time{}, fmt.Errorf("%w，需精确到年、月、日、时、分或秒", errPeriodParse)
	}
}

func periodParse(st, et string) (string, string, error) {
	start, err := timeParse(st)
	if err != nil {
		return "", "", fmt.Errorf("起始时间解析失败：%w", err)
	}
	end := start
	if et != "" {
		end, err = timeParse(et)
		if err != nil {
			return "", "", fmt.Errorf("结束时间解析失败：%w", err)
		}
		if len(st) != len(et) {
			return "", "", fmt.Errorf("%w，起止时间精度不一致", errPeriodParse)
		}
	}

	// 将结束时间推进一个输入单位，作为不包含的上界。
	switch len(st) {
	case 4:
		end = end.AddDate(1, 0, 0)
	case 7:
		end = end.AddDate(0, 1, 0)
	case 10:
		end = end.AddDate(0, 0, 1)
	case 13:
		end = end.Add(time.Hour)
	case 16:
		end = end.Add(time.Minute)
	case 19:
		end = end.Add(time.Second)
	}
	return start.Format(timeFormat), end.Format(timeFormat), nil
}

// byteString 通过复用 b 的底层数组避免分配。
// 调用方必须保证 b 仍然存活，并且在 string 使用期间不能修改 b。
func byteString(b []byte) string {
	return *(*string)(unsafe.Pointer(&b))
}

// stringByte 通过复用 s 的底层字节避免分配。
// 返回的切片必须当作只读数据，绝不能修改。
func stringByte(s string) []byte {
	return *(*[]byte)(unsafe.Pointer(&s))
}

// String 将传入的值转换成字符串
func String(v any) string {
	var s string
	switch v := v.(type) {
	case int:
		s = strconv.Itoa(v)
	case int64:
		s = strconv.Itoa(int(v))
	case []byte:
		s = *(*string)(unsafe.Pointer(&v))
	case byte:
		s = string(v)
	default:
		s = fmt.Sprintf("%v", v)
	}
	return s
}

func Float(v any) float64 {
	f, _ := strconv.ParseFloat(String(v), 64)
	return f
}

// Int 将传入的值转换成int
func Int(v any) int {
	var i int

	switch v := v.(type) {
	case string:
		i, _ = strconv.Atoi(v)
	// 一个case多个值，就无法确认是什么类型了，就成了interface{}，所以要分开写。
	case int:
		i = v
	case int8:
		i = int(v)
	case int16:
		i = int(v)
	case int32:
		i = int(v)
	case int64:
		i = int(v)
	case uint:
		i = int(v)
	case uint8:
		i = int(v)
	case uint16:
		i = int(v)
	case uint32:
		i = int(v)
	case uint64:
		i = int(v)
	case []byte:
		if len(v) == 0 {
			return 0
		}
		isNagative := false
		startIdx := 0
		if v[0] == '-' {
			startIdx++
			isNagative = true
		}
		for j := startIdx; j < len(v); j++ {
			i *= 10
			i += int(v[j] - '0')
		}
		if isNagative {
			i = -i
		}
	default:
		i, _ = strconv.Atoi(fmt.Sprintf("%v", v))
	}
	return i
}

func callModelHook(v reflect.Value, name string) error {
	if !v.IsValid() {
		return nil
	}
	callInterface := func(i any) (error, bool) {
		switch name {
		case BeforeCreate:
			if h, ok := i.(BeforeCreator); ok {
				return h.BeforeCreate(), true
			}
		case AfterCreate:
			if h, ok := i.(AfterCreator); ok {
				return h.AfterCreate(), true
			}
		case BeforeUpdate:
			if h, ok := i.(BeforeUpdater); ok {
				return h.BeforeUpdate(), true
			}
		case AfterUpdate:
			if h, ok := i.(AfterUpdater); ok {
				return h.AfterUpdate(), true
			}
		case BeforeDelete:
			if h, ok := i.(BeforeDeleter); ok {
				return h.BeforeDelete(), true
			}
		case AfterDelete:
			if h, ok := i.(AfterDeleter); ok {
				return h.AfterDelete(), true
			}
		case AfterFind:
			if h, ok := i.(AfterFinder); ok {
				return h.AfterFind(), true
			}
		}
		return nil, false
	}
	if v.CanInterface() {
		if err, ok := callInterface(v.Interface()); ok {
			return err
		}
	}
	if v.Kind() != reflect.Pointer && v.CanAddr() {
		addr := v.Addr()
		if addr.CanInterface() {
			if err, ok := callInterface(addr.Interface()); ok {
				return err
			}
		}
	}
	f := v.MethodByName(name)
	if f.IsValid() {
		return callHookFunc(f)
	}
	return nil
}

func callFunc(v reflect.Value, name string) error {
	return callModelHook(v, name)
}

func callHookFunc(f reflect.Value) error {
	vs := f.Call(nil)
	if len(vs) == 1 {
		if err, ok := reflect.TypeAssert[error](vs[0]); ok {
			return err
		}
	}
	return nil
}

// Time 表示 [Table.WhereTime] 的时间筛选条件
// 起止时刻 St 和 Et 均包含在查询区间内。
// Sday 和 Eday 指定日期范围 2020-02-02 到 2020-02-03
// Smonth 和 Emonth 指定月份范围。 2020-01 到 2020-02
// Stime 和 Etime 可进一步限定每天的时段
type Time struct {
	St     string `json:"st"`
	Et     string `json:"et"`
	Day    string `json:"day"`
	Sday   string `json:"sday"`
	Eday   string `json:"eday"`
	Stime  string `json:"stime"`
	Etime  string `json:"etime"`
	Month  string `json:"month"`
	Smonth string `json:"smonth"`
	Emonth string `json:"emonth"`
}

func (t *Time) Parse() {
	if t.Sday != "" && t.Eday == "" {
		t.Eday = t.Sday
	}
	if t.Stime != "" && t.Etime == "" {
		t.Etime = t.Stime
	}
	if t.St == "" {
		if t.Sday != "" {
			t.St = t.Sday + " 00:00:00"
			t.Et = t.Eday + " 23:59:59"
		}
		if t.Day != "" {
			t.St = t.Day + " 00:00:00"
			t.Et = t.Day + " 23:59:59"
		}
		if t.Month != "" {
			month, _ := time.Parse("2006-01", t.Month)
			t.St = month.Format(timeFormat)
			t.Et = month.AddDate(0, 1, 0).Add(-1 * time.Second).Format(timeFormat)
		}
	}
	if t.Smonth != "" {
		if t.Emonth == "" {
			t.Emonth = t.Smonth
		}
		smonth, _ := time.Parse("2006-01", t.Smonth)
		emonth, _ := time.Parse("2006-01", t.Emonth)
		t.St = smonth.Format(timeFormat)
		t.Et = emonth.AddDate(0, 1, 0).Add(-1 * time.Second).Format(timeFormat)
	}
}

func setReflectValue(v reflect.Value, bs []byte) error {
	if !v.IsValid() || !v.CanSet() {
		return nil
	}
	if bs == nil {
		if handled, err := scanReflectValue(v, bs); handled {
			return err
		}
		v.SetZero()
		return nil
	}
	if v.Kind() == reflect.Pointer {
		if v.IsNil() {
			v.Set(reflect.New(v.Type().Elem()))
		}
		return setReflectValue(v.Elem(), bs)
	}
	if handled, err := scanReflectValue(v, bs); handled {
		return err
	}
	if v.Type() == reflectTimeType {
		t, err := parseReflectTime(bs)
		if err != nil {
			return err
		}
		v.Set(reflect.ValueOf(t))
		return nil
	}
	if v.CanAddr() && v.Addr().CanInterface() {
		if unmarshaler, ok := reflect.TypeAssert[encoding.TextUnmarshaler](v.Addr()); ok {
			return unmarshaler.UnmarshalText(bs)
		}
	}

	switch v.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		s := strings.TrimSpace(String(bs))
		if s == "" {
			v.SetInt(0)
			return nil
		}
		i, err := strconv.ParseInt(s, 10, v.Type().Bits())
		if err != nil {
			return err
		}
		v.SetInt(i)
	case reflect.String:
		v.SetString(String(bs))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		s := strings.TrimSpace(String(bs))
		if s == "" {
			v.SetUint(0)
			return nil
		}
		u, err := strconv.ParseUint(s, 10, v.Type().Bits())
		if err != nil {
			return err
		}
		v.SetUint(u)
	case reflect.Bool:
		s := strings.TrimSpace(String(bs))
		if s == "" {
			v.SetBool(false)
			return nil
		}
		b, err := strconv.ParseBool(s)
		if err != nil {
			return err
		}
		v.SetBool(b)
	case reflect.Struct:
		if err := unmarshalReflectJSON(v, bs); err != nil {
			return err
		}
	case reflect.Slice:
		if v.Type().Elem().Kind() == reflect.Uint8 {
			return setReflectBytes(v, bs)
		}
		if err := unmarshalReflectJSON(v, bs); err != nil {
			return err
		}
	case reflect.Map:
		if err := unmarshalReflectJSON(v, bs); err != nil {
			return err
		}
	case reflect.Float32, reflect.Float64:
		s := strings.TrimSpace(String(bs))
		if s == "" {
			v.SetFloat(0)
			return nil
		}
		f, err := strconv.ParseFloat(s, v.Type().Bits())
		if err != nil {
			return err
		}
		v.SetFloat(f)
	case reflect.Interface:
		rv := reflect.ValueOf(String(bs))
		if rv.Type().AssignableTo(v.Type()) {
			v.Set(rv)
			return nil
		}
		return fmt.Errorf("value of type %s is not assignable to type %s", rv.Type(), v.Type())
	default:
		return fmt.Errorf("unsupported type %s", v.Type())
	}
	return nil
}

func scanReflectValue(v reflect.Value, bs []byte) (bool, error) {
	if !v.CanAddr() || !v.Addr().CanInterface() {
		return false, nil
	}
	scanner, ok := reflect.TypeAssert[sql.Scanner](v.Addr())
	if !ok {
		return false, nil
	}
	if bs == nil {
		return true, scanner.Scan(nil)
	}
	if v.Type() == reflectSQLNullTimeType {
		t, err := parseReflectTime(bs)
		if err != nil {
			return true, err
		}
		return true, scanner.Scan(t)
	}
	return true, scanner.Scan(bs)
}

func parseReflectTime(bs []byte) (time.Time, error) {
	s := strings.TrimSpace(String(bs))
	if s == "" || strings.HasPrefix(s, "0000-00-00") {
		return time.Time{}, nil
	}
	if unquoted, err := strconv.Unquote(s); err == nil {
		s = strings.TrimSpace(unquoted)
		if s == "" || strings.HasPrefix(s, "0000-00-00") {
			return time.Time{}, nil
		}
	}
	layouts := []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02 15:04:05.999999999",
		timeFormat,
		"2006-01-02 15:04",
		"2006-01-02 15",
		"2006-01-02",
		"2006-01",
		"2006",
		"2006-01-02T15:04:05.999999999",
		"2006-01-02T15:04:05",
		"2006-01-02T15:04",
		"2006-01-02T15",
	}
	var lastErr error
	for _, layout := range layouts {
		var (
			t   time.Time
			err error
		)
		if strings.Contains(layout, "Z07") {
			t, err = time.Parse(layout, s)
		} else {
			t, err = time.ParseInLocation(layout, s, time.Local)
		}
		if err == nil {
			return t, nil
		}
		lastErr = err
	}
	return time.Time{}, lastErr
}

func unmarshalReflectJSON(v reflect.Value, bs []byte) error {
	if strings.TrimSpace(String(bs)) == "" {
		v.SetZero()
		return nil
	}
	return json.Unmarshal(bs, v.Addr().Interface())
}

func setReflectBytes(v reflect.Value, bs []byte) error {
	rv := reflect.ValueOf(append([]byte(nil), bs...))
	if rv.Type().AssignableTo(v.Type()) {
		v.Set(rv)
		return nil
	}
	if rv.Type().ConvertibleTo(v.Type()) {
		v.Set(rv.Convert(v.Type()))
		return nil
	}
	return fmt.Errorf("value of type %s is not assignable to type %s", rv.Type(), v.Type())
}

func expandSlice(arg any) []any {
	args := make([]any, 0)
	if ints, ok := arg.([]int); ok {
		args = make([]any, len(ints))
		for idx, val := range ints {
			args[idx] = val
		}
	} else if strs, ok := arg.([]string); ok {
		args = make([]any, len(strs))
		for idx, val := range strs {
			args[idx] = val
		}
	} else if ins, ok := arg.([]any); ok {
		args = make([]any, len(ins))
		copy(args, ins)
	} else if arg == nil {

	} else {
		args = append(args, arg)
	}
	return args
}

func mxlog(args ...any) {
	fmt.Println(args...)
}

// getCallers 只采集当前协程，跳过 mx 内部调用。调用链较深时按需扩容。
func getCallers(firstOnly bool) LogSqlCallers {
	pcs := make([]uintptr, 32)
	for {
		n := runtime.Callers(2, pcs)
		// 只找最近的调用时，通常从第一批栈帧就能定位。
		if firstOnly || n < len(pcs) {
			callers := sqlCallers(pcs[:n], firstOnly)
			if len(callers) > 0 || n < len(pcs) {
				return callers
			}
		}
		pcs = make([]uintptr, len(pcs)*2)
	}
}

func sqlCallers(pcs []uintptr, firstOnly bool) LogSqlCallers {
	callers := LogSqlCallers{}
	frames := runtime.CallersFrames(pcs)
	for {
		frame, more := frames.Next()
		if frame.Function == "runtime.goexit" {
			break
		}
		if frame.File != "" && !strings.HasPrefix(frame.Function, "github.com/shesuyo/mx.") {
			callers = append(callers, LogSqlCaller{
				Function: frame.Function,
				File:     frame.File,
				Line:     frame.Line,
			})
			if firstOnly || frame.Function == "main.main" {
				break
			}
		}
		if !more {
			break
		}
	}
	return callers
}
