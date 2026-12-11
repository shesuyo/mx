package mx

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"unsafe"
)

// SQLRows 查询后的返回结果
type SQLRows struct {
	driver string
	rows   *sql.Rows
	err    error
	debug  *queryDebug
}

// Close 释放未读取的结果集。读取方法会自动关闭，重复关闭不会重复输出调试记录。
func (r *SQLRows) Close() error {
	err := r.closeRows()
	r.debug.finish(err)
	return err
}

func (r *SQLRows) closeRows() error {
	if r.rows == nil {
		return nil
	}
	err := r.rows.Close()
	if r.debug != nil {
		r.debug.note(r.rows.Err())
		r.debug.note(err)
	}
	return err
}

func (r *SQLRows) finishRead(debug *queryDebug) {
	err := r.closeRows()
	debug.finish(err)
}

func (r *SQLRows) columns() ([]string, error) {
	cols, err := r.rows.Columns()
	if err != nil {
		r.debug.note(err)
	}
	return cols, err
}

func (r *SQLRows) scan(dest ...any) error {
	err := r.rows.Scan(dest...)
	if r.debug != nil {
		if err == nil {
			r.debug.rows++
		} else {
			r.debug.note(err)
		}
	}
	return err
}

type debugExecResult struct {
	sql.Result
	affected int64
	err      error
}

func (r *debugExecResult) RowsAffected() (int64, error) {
	return r.affected, r.err
}

type SQLResult struct {
	result sql.Result
	err    error
}

// Err 返回 SQL 执行阶段的错误。
func (r *SQLResult) Err() error {
	return r.err
}

func (r *SQLResult) LastInsertId() (int64, error) {
	if r.err != nil {
		return 0, r.err
	}
	return r.result.LastInsertId()
}

func (r *SQLResult) RowsAffected() (int64, error) {
	if r.err != nil {
		return 0, r.err
	}
	return r.result.RowsAffected()
}

type (
	//RowsMap 多行
	RowsMap []RowMap
	//RowMap 单行
	RowMap map[string]string
	//RowsMapInterface 多行
	RowsMapInterface []RowMapInterface
	//RowMapInterface 单行
	RowMapInterface map[string]any
)

// Pluck  获取某一列的interface类型
func (r *SQLRows) Pluck(cn string) []any {
	defer r.debug.begin().finish(nil)
	if r.err != nil {
		return []any{}
	}
	rs := r.RowsMapInterface()
	out := make([]any, 0, len(rs))
	for _, v := range rs {
		out = append(out, v[cn])
	}
	return out
}

// PluckInt 获取某一列的int类型
func (r *SQLRows) PluckInt(cn string) []int {
	defer r.debug.begin().finish(nil)
	if r.err != nil {
		return []int{}
	}
	rs := r.RowsMapInterface()
	out := make([]int, 0, len(rs))
	for _, v := range rs {
		i, ok := v[cn].(int)
		if ok {
			out = append(out, i)
		} else {
			out = append(out, Int(v[cn]))
		}
	}
	return out
}

// PluckString 获取某一列的string类型
func (r *SQLRows) PluckString(cn string) []string {
	defer r.debug.begin().finish(nil)
	if r.err != nil {
		return []string{}
	}
	out := []string{}
	rs := r.RowsMapInterface()
	for _, v := range rs {
		i, ok := v[cn].(string)
		if ok {
			out = append(out, i)
		} else {
			out = append(out, String(v[cn]))
		}
	}
	return out
}

// RowMapInterface 返回map[string]interface{} 只有一列
func (r *SQLRows) RowMapInterface() RowMapInterface {
	rowMap := make(RowMapInterface)
	if r.err != nil {
		return rowMap
	}
	if r.rows == nil {
		return rowMap
	}
	defer r.finishRead(r.debug.begin())

	cols, err := r.columns()
	if err != nil {
		return rowMap
	}
	containers := make([]any, len(cols))
	for i := range containers {
		containers[i] = &sql.RawBytes{}
	}

	if r.rows.Next() {
		if err := r.scan(containers...); err != nil {
			return make(RowMapInterface)
		}
		for i := range cols {
			rowMap[cols[i]] = string(*containers[i].(*sql.RawBytes))
		}
	}
	if err := r.rows.Err(); err != nil {
		return make(RowMapInterface)
	}
	return rowMap
}

// RowsMapInterface 返回[]map[string]interface{}，每个数组对应一列。
func (r *SQLRows) RowsMapInterface() RowsMapInterface {
	rs := RowsMapInterface{}
	if r.err != nil {
		return rs
	}
	if r.rows == nil {
		return rs
	}
	defer r.finishRead(r.debug.begin())

	cols, err := r.columns()
	if err != nil {
		return rs
	}

	// 复用扫描容器，避免每一行都重新分配；扫描后马上转成 string，所以可以安全复用。

	containers := make([]any, len(cols))
	for i := range containers {
		containers[i] = &sql.RawBytes{}
	}

	for r.rows.Next() {
		rowMap := make(map[string]any, len(cols))
		if err := r.scan(containers...); err != nil {
			return RowsMapInterface{}
		}
		for i := range cols {
			rowMap[cols[i]] = string(*containers[i].(*sql.RawBytes))
		}
		rs = append(rs, rowMap)
	}
	if err := r.rows.Err(); err != nil {
		return RowsMapInterface{}
	}
	return rs
}

// Bool return single bool
func (rm RowMap) Bool(field ...string) bool {
	if rm.NotFound() {
		return false
	}
	if len(field) > 0 {
		return rm[field[0]] == "1"
	}
	for _, v := range rm {
		return v == "1"
	}
	return false
}

// FieldDefault get field if not reture the def value
func (rm RowMap) FieldDefault(field, def string) string {
	val, ok := rm[field]
	if !ok {
		val = def
	}
	return val
}

// Interface conver RowMap to RowMapInterface
func (rm RowMap) Interface() RowMapInterface {
	rmi := make(RowMapInterface, len(rm))
	for k, v := range rm {
		rmi[k] = v
	}
	return rmi
}

// HaveRecord return it's have record
func (rm RowMap) HaveRecord() bool {
	return len(rm) > 0
}

// NotFound return it's not found
func (rm RowMap) NotFound() bool {
	return len(rm) == 0
}

// Copy return a Copy RowMap
func (rm RowMap) Copy() RowMap {
	r := make(RowMap, len(rm))
	maps.Copy(r, rm)
	return r
}

// Int return int field
func (rm RowMap) Int(field string, def ...int) int {
	val, ok := rm[field]
	if ok {
		i, err := strconv.Atoi(val)
		if err == nil {
			return i
		}
	}
	if len(def) > 0 {
		return def[0]
	}
	return 0
}

// Int32 return int32 field
func (rm RowMap) Int32(field string, def ...int32) int32 {
	val, ok := rm[field]
	if ok {
		i, err := strconv.Atoi(val)
		if err == nil {
			return int32(i)
		}
	}
	if len(def) > 0 {
		return def[0]
	}
	return 0
}

// Incr 将 field 的整数值加上指定增量，写回字段并返回新值。默认增量为 1。
func (rm RowMap) Incr(field string, num ...int) int {
	val := 1
	if len(num) > 0 {
		val = num[0]
	}
	next := rm.Int(field) + val
	rm[field] = String(next)
	return next
}

// Strings return []string field
func (rm RowMap) Strings(field string) []string {
	s := make([]string, 0)
	json.Unmarshal([]byte(rm[field]), &s)
	return s
}

// Float64 return float64
func (rm RowMap) Float64(field string, def ...float64) float64 {
	val, ok := rm[field]
	if ok {
		f, err := strconv.ParseFloat(val, 64)
		if err == nil {
			return f
		}
	}
	if len(def) > 0 {
		return def[0]
	}
	return 0
}

// Unmarshal json unmarshal
func (rm RowMap) Unmarshal(field string, v any) error {
	return json.Unmarshal([]byte(rm[field]), v)
}

// RowsMap 旧代码适配
func (rm RowsMap) RowsMap() RowsMap {
	return rm
}

// Copy 复制一份
func (rm RowsMap) Copy() RowsMap {
	nrm := make(RowsMap, 0, len(rm))
	for _, r := range rm {
		nr := make(RowMap, len(r))
		maps.Copy(nr, r)
		nrm = append(nrm, nr)
	}
	return nrm
}

// Sum Sum
func (rm RowsMap) Sum(field string) int {
	sum := 0
	for _, v := range rm {
		sum += v.Int(field)
	}
	return sum
}

// SumFloat SumFloat
// 8.7 * 100.0 = 869.9999999999999 -> Round
func (rm RowsMap) SumFloat(field string, multiple int) int {
	sum := 0
	for _, v := range rm {
		sum += int(math.Round(v.Float64(field) * float64(multiple)))
	}
	return sum
}

// SumFloat64 SumFloat64
func (rm RowsMap) SumFloat64(field string, multiple int) float64 {
	sum := 0
	for _, v := range rm {
		sum += int(math.Round(v.Float64(field) * float64(multiple)))
	}
	return float64(sum) / float64(multiple)
}

// SumFloatString SumFloatString
func (rm RowsMap) SumFloatString(field string) string {
	return String(float64(rm.SumFloat(field, 100)) / 100.0)
}

// SumByFieldEq SumByFieldEq
func (rm RowsMap) SumByFieldEq(field, eqField, eq string) int {
	sum := 0
	for _, v := range rm {
		if v[eqField] == eq {
			sum += v.Int(field)
		}
	}
	return sum
}

// Max return max field
func (rm RowsMap) Max(field string) string {
	max := ""
	for _, r := range rm {
		if r[field] > max {
			max = r[field]
		}
	}
	return max
}

// String return map[string]string
func (rm RowsMap) String() []map[string]string {
	ms := []map[string]string{}
	for _, r := range rm {
		ms = append(ms, map[string]string(r))
	}
	return ms
}

// Interface conver RowsMap to RowsMapInterface
func (rm RowsMap) Interface() RowsMapInterface {
	rmi := RowsMapInterface{}
	for _, v := range rm {
		rmi = append(rmi, v.Interface())
	}
	return rmi
}

// MapIndex 按照指定field划分成map[string]RowMap
// MapIndex 默认是 MapIndexStringRow
// 当key为string的时候可以省略String
// 当value为对应（Index->RowMap）(Indexs->RowsMap)时，可省略Row(s)Map。
// 当key为string，value为特殊命名时（Exist）可省略String
func (rm RowsMap) MapIndex(field string) map[string]RowMap {
	sr := make(map[string]RowMap, len(rm))
	for _, r := range rm {
		sr[r[field]] = r
	}
	return sr
}

// MapIndexExist 按照指定field划分成map[string]bool
// MapIndexStringBool -> MapIndexExist
func (rm RowsMap) MapIndexExist(field string) map[string]bool {
	sr := make(map[string]bool, len(rm))
	for _, r := range rm {
		sr[r[field]] = true
	}
	return sr
}

// Deprecated: 请用 MapIndexIntExist
// MapIndexExistInt 按照指定field划分成map[int]bool
func (rm RowsMap) MapIndexExistInt(field string) map[int]bool {
	sr := make(map[int]bool, len(rm))
	for _, r := range rm {
		sr[r.Int(field)] = true
	}
	return sr
}

// MapIndexIntExist 按照指定field划分成map[int]bool
// alias MapIndexIntBool
func (rm RowsMap) MapIndexIntExist(field string) map[int]bool {
	sr := make(map[int]bool, len(rm))
	for _, r := range rm {
		sr[r.Int(field)] = true
	}
	return sr
}

// MapIndexInt 按照指定field划分成map[int]RowMap
func (rm RowsMap) MapIndexInt(field string) map[int]RowMap {
	sr := make(map[int]RowMap, len(rm))
	for _, r := range rm {
		sr[r.Int(field)] = r
	}
	return sr
}

// MapIndexKV 按照key，val 转换成 map[string]string
// alias MapIndexStringString
// KV为特殊命名，表示StringString
func (rm RowsMap) MapIndexKV(key, val string) map[string]string {
	ss := make(map[string]string, len(rm))
	for _, r := range rm {
		ss[r[key]] = r[val]
	}
	return ss
}

// Deprecated: 请用 MapIndexIntString
// MapIndexIntKV 按照key，val 转换成 map[int]string
func (rm RowsMap) MapIndexIntKV(key, val string) map[int]string {
	ss := make(map[int]string, len(rm))
	for _, r := range rm {
		ss[r.Int(key)] = r[val]
	}
	return ss
}

func (rm RowsMap) MapIndexIntString(key, val string) map[int]string {
	ss := make(map[int]string, len(rm))
	for _, r := range rm {
		ss[r.Int(key)] = r[val]
	}
	return ss
}

func (rm RowsMap) MapIndexStringInt(key, val string) map[string]int {
	ss := make(map[string]int, len(rm))
	for _, r := range rm {
		ss[r[key]] = r.Int(val)
	}
	return ss
}

// Deprecated: 请用 MapIndexIntInt
// MapIndexIntKVInt 按照key，val 转换成 map[int]int
func (rm RowsMap) MapIndexIntKVInt(key, val string) map[int]int {
	ss := make(map[int]int, len(rm))
	for _, r := range rm {
		ss[r.Int(key)] = r.Int(val)
	}
	return ss
}

func (rm RowsMap) MapIndexIntInt(key, val string) map[int]int {
	ss := make(map[int]int, len(rm))
	for _, r := range rm {
		ss[r.Int(key)] = r.Int(val)
	}
	return ss
}

// MapIndexIntFloat 按照key，val 转换成 map[int]float64
func (rm RowsMap) MapIndexIntFloat(key, val string) map[int]float64 {
	ss := make(map[int]float64, len(rm))
	for _, r := range rm {
		ss[r.Int(key)] = r.Float64(val)
	}
	return ss
}

// MapIndexKVSum 按照key，val 转换成 map[string]string 值为叠加
func (rm RowsMap) MapIndexKVSum(key, val string) map[string]string {
	ss := make(map[string]string)
	idx := rm.MapIndexs(key)
	for k, rs := range idx {
		ss[k] = rs.SumFloatString(val)
	}
	return ss
}

// MapIndexs 按照指定field划分成map[string]RowsMap
func (rm RowsMap) MapIndexs(field string) map[string]RowsMap {
	sr := make(map[string]RowsMap, len(rm))
	for _, r := range rm {
		sr[r[field]] = append(sr[r[field]], r)
	}
	return sr
}

func (rm RowsMap) MapIndexsInt(field string) map[int]RowsMap {
	sr := make(map[int]RowsMap, len(rm))
	for _, r := range rm {
		sr[r.Int(field)] = append(sr[r.Int(field)], r)
	}
	return sr
}

// Vals vals
type Vals []string

// Contains vals weather contains s
func (vs Vals) Contains(s string) bool {
	return slices.Contains(vs, s)
}

// MapIndexsKV 按k,v划分成map[string]Vals
func (rm RowsMap) MapIndexsKV(key, val string) map[string]Vals {
	sv := make(map[string]Vals)
	for _, r := range rm {
		sv[r[key]] = append(sv[r[key]], r[val])
	}
	return sv
}

// Filter 过滤指定字段
func (rm RowsMap) Filter(field, equal string) RowsMap {
	frm := RowsMap{}
	for _, v := range rm {
		if v[field] == equal {
			frm = append(frm, v)
		}
	}
	return frm
}

// FilterContains 返回至少有一个指定字段包含 equal 的行。equal 为空字符串时返回全部行。
func (rm RowsMap) FilterContains(fields []string, equal string) RowsMap {
	if equal == "" {
		return rm
	}
	frm := RowsMap{}
	for _, v := range rm {
		isMatch := false
		for _, field := range fields {
			if strings.Contains(v[field], equal) {
				isMatch = true
				break
			}
		}
		if isMatch {
			frm = append(frm, v)
		}
	}
	return frm
}

// FilterIn 指定字段在数组里面皆会被挑选出来
func (rm RowsMap) FilterIn(field string, equals []string) RowsMap {
	em := make(map[string]bool, len(equals))
	for _, e := range equals {
		em[e] = true
	}
	frm := RowsMap{}
	for _, v := range rm {
		if em[v[field]] {
			frm = append(frm, v)
		}
	}
	return frm
}

// FilterNotIn 指定字段在数组里面皆不会被挑选出来
func (rm RowsMap) FilterNotIn(field string, equals []string) RowsMap {
	em := make(map[string]bool, len(equals))
	for _, e := range equals {
		em[e] = true
	}
	frm := RowsMap{}
	for _, v := range rm {
		if !em[v[field]] {
			frm = append(frm, v)
		}
	}
	return frm
}

// FilterFunc fileter by func (like jq)
// return true will be append
func (rm RowsMap) FilterFunc(equalF func(RowMap) bool) RowsMap {
	frm := RowsMap{}
	for _, v := range rm {
		if equalF(v) {
			frm = append(frm, v)
		}
	}
	return frm
}

// Len 返回RowsMap的长度
func (rm RowsMap) Len() int {
	return len(rm)
}

// First 返回RowsMap的第一个元素，如果没有则返回空RowMap
func (rm RowsMap) First() RowMap {
	if len(rm) > 0 {
		return rm[0]
	}
	return RowMap{}
}

// EachAddTableString 根据一个字段查找
// https://github.com/shesuyo/crud/issues/11
// 第一个是原来的，第二个是新的。
// rowmapfield tablefield tablefield rowmapfield
func (rm *RowsMap) EachAddTableString(table *Table, args ...string) {
	argsLen := len(args)
	if rm == nil || len(*rm) == 0 || argsLen < 4 || argsLen%2 != 0 {
		return
	}
	fiels := []string{args[1]}
	for i := 2; i < argsLen; i += 2 {
		fiels = append(fiels, args[i])
	}
	datas := table.Fields(fiels...).In(args[1], rm.Pluck(args[0])...).RowsMap()
	rmLen := len(*rm)
	datasLen := len(datas)
	for i := range rmLen {
		isFound := false
		for j := range datasLen {
			if (*rm)[i][args[0]] == datas[j][args[1]] {
				isFound = true
				for k := 2; k < argsLen; k += 2 {
					(*rm)[i][args[k+1]] = datas[j][args[k]]
				}
				break
			}
		}
		if !isFound {
			for k := 2; k < argsLen; k += 2 {
				(*rm)[i][args[k+1]] = ""
			}
		}
	}
}

// EachMod mod each rowmap
func (rm RowsMap) EachMod(f func(RowMap)) RowsMap {
	l := len(rm)
	for i := range l {
		f(rm[i])
	}
	return rm
}

// RowsMapGroup 用于对一个字段进行分组
type RowsMapGroup struct {
	Key  string  `json:"key"`
	Len  int     `json:"len"`
	Vals RowsMap `json:"vals"`
}

// GroupByField 用field字段进行分组
func (rm RowsMap) GroupByField(field string) []RowsMapGroup {
	gm := map[string][]RowMap{}
	orders := []string{}
	for _, v := range rm {
		_, ok := gm[v[field]]
		if !ok {
			orders = append(orders, v[field])
		}
		gm[v[field]] = append(gm[v[field]], v)
	}
	rmg := make([]RowsMapGroup, 0, len(orders))
	for _, key := range orders {
		tmp := RowsMapGroup{
			Key:  key,
			Vals: gm[key],
		}
		tmp.Len = len(tmp.Vals)
		rmg = append(rmg, tmp)
	}
	return rmg
}

// GroupBySQL group like sql
func (rm RowsMap) GroupBySQL(field string, sumFields ...string) RowsMap {
	keyMaps := rm.MapIndexs(field)
	group := make(RowsMap, 0, len(keyMaps))
	for _, rm := range keyMaps {
		r := rm.First().Copy()
		for _, field := range sumFields {
			r[field] = rm.SumFloatString(field)
		}
		group = append(group, r)
	}
	return group
}

// RowsWrap WarpByField
type RowsWrap struct {
	Key string  `json:"key"`
	Val RowsMap `json:"val"`
}

// RowsWraps []RowsWrap
type RowsWraps []RowsWrap

type RowsWrapsSortFunc func(rm *RowsWraps, i, j int) bool

// RowsWrapsSort sort for RowsWraps
type RowsWrapsSort struct {
	rm *RowsWraps
	f  RowsWrapsSortFunc
}

// Len len
func (rs RowsWrapsSort) Len() int {
	return len(*(rs.rm))
}

// Swap swap
func (rs RowsWrapsSort) Swap(i, j int) {
	(*(rs.rm))[i], (*(rs.rm))[j] = (*(rs.rm))[j], (*(rs.rm))[i]
}

// Less Less
func (rs RowsWrapsSort) Less(i, j int) bool {
	return rs.f(rs.rm, i, j)
}

// Sort Sort
func (rw *RowsWraps) Sort(f RowsWrapsSortFunc) {
	rf := RowsWrapsSort{rm: rw, f: f}
	sort.Sort(rf)
}

// HaveKey return weather have this key
func (rw RowsWraps) HaveKey(key string) bool {
	for _, v := range rw {
		if v.Key == key {
			return true
		}
	}
	return false
}

// Set auto judge & set key
func (rw *RowsWraps) Set(key string, val RowMap) {
	if rw.HaveKey(key) {
		l := len(*rw)
		for i := range l {
			if (*rw)[i].Key == key {
				(*rw)[i].Val = append((*rw)[i].Val, val)
			}
		}
	} else {
		if val == nil {
			(*rw) = append((*rw), RowsWrap{Key: key, Val: make(RowsMap, 0, 1)})
		} else {
			(*rw) = append((*rw), RowsWrap{Key: key, Val: []RowMap{val}})
		}
	}
}

// WarpByField WarpByField
func (rm RowsMap) WarpByField(field string) RowsWraps {
	rw := RowsWraps{}
	for _, v := range rm {
		rw.Set(v[field], v)
	}
	return rw
}

// MultiWarp multi warp
type MultiWarp struct {
	ID     string      `json:"id"`
	Name   string      `json:"name"`
	Vals   []MultiWarp `json:"vals"`
	preID  string
	tailID string
}

type MultiWarps []MultiWarp

// MultiWarpByField multi level warp by field
// fields id1,key1,id2,key2,id3,key3
// 先传id再传字段
// if RowMap[key] == "" , abandon key+n(n>=0)
// 方案1：一层一层的进行拼接
// 方案2： 所有层次一起拼接
// 方案3： 从最后一层向前拼接
// 方案4： 所有节点一起算出来，然后再进行首尾拼接。
// 同头同尾也会有问题
/*
3 2 1
3 2 2
4 2 3
*/
func (rm RowsMap) MultiWarpByField(fields ...string) MultiWarps {

	length := len(fields)

	if length == 0 || length%2 == 1 {
		return []MultiWarp{}
	}

	fields = append(fields, "", "")
	fields = append([]string{"", ""}, fields...)

	levels := make([][]MultiWarp, length/2)

	for _, r := range rm {
		levelIdx := len(levels) - 1
		for i := len(fields) - 4; i >= 2; i -= 2 {
			// fmt.Println("i,levelIdx:", i, levelIdx)
			isAppend := false
			// 不需要ID为0的项，认为不存在。
			if r[fields[i]] == "0" || r[fields[i]] == "" {
				// 这里没有减层，所以之前有BUG
				// 以后需要注意在continue的时候没有处理for最后面的loop处理
				levelIdx--
				continue
			}
			ps := []string{}
			for j := 2; j < i; j += 2 {
				ps = append(ps, r[fields[j]])
			}
			pre := strings.Join(ps, "-")
			var tail string
			if pre == "" {
				tail = r[fields[i]]
			} else {
				tail = pre + "-" + r[fields[i]]
			}
			newWarp := MultiWarp{
				ID:     r[fields[i]],
				Name:   r[fields[i+1]],
				preID:  pre,
				tailID: tail,
				Vals:   make([]MultiWarp, 0),
			}

			for _, level := range levels[levelIdx] {
				if pre == tail {
					isAppend = true
					break
				}
				if level.ID == newWarp.ID && level.preID == newWarp.preID {
					// 只要父节点和本身节点是一样的话，就是重复的了。
					// 因为这棵树是从前面（idx=0）开始的，所以不能以同一个尾判断是同一个，同级下也可能有相同的尾。
					// if level.ID == newWarp.ID && level.preID == newWarp.preID && level.tailID == newWarp.tailID {
					isAppend = true
					break
				}
			}
			if !isAppend {
				levels[levelIdx] = append(levels[levelIdx], newWarp)
			}
			levelIdx--
		}
	}

	// for i := 0; i < len(levels); i++ {
	// 	fmt.Println(i, len(levels[i]), stringify(levels[i]))
	// }

	// 从倒数第二个level开始向前合并
	for i := len(levels) - 2; i >= 0; i-- {
		for lIdx := 0; lIdx < len(levels[i]); lIdx++ {
			for cIdx := 0; cIdx < len(levels[i+1]); cIdx++ {
				// 如果前面的尾巴是
				// tailID其实在这里是没有用的，因为不同的tailID,可能已经被除重了。
				if levels[i][lIdx].tailID == levels[i+1][cIdx].preID {
					levels[i][lIdx].Vals = append(levels[i][lIdx].Vals, levels[i+1][cIdx])
				}
			}
		}
	}
	if levels[0] == nil {
		return []MultiWarp{}
	}
	return levels[0]
}

// HaveID 是否有这个ID
func (rm RowsMap) HaveID(id string) bool {
	for _, v := range rm {
		if v["id"] == id {
			return true
		}
	}
	return false
}

// RowID 根据id获取所在行
func (rm RowsMap) RowID(id string) RowMap {
	for _, v := range rm {
		if v["id"] == id {
			return v
		}
	}
	return nil
}

// RowField 根据字段获取所在行
func (rm RowsMap) RowField(val, field string) RowMap {
	for _, v := range rm {
		if v[field] == val {
			return v
		}
	}
	return RowMap{}
}

// RowsField 根据字段找出多列
func (rm RowsMap) RowsField(val, field string) RowsMap {
	rows := RowsMap{}
	for _, v := range rm {
		if v[field] == val {
			rows = append(rows, v)
		}
	}
	return rows
}

// Pluck 取出中间的一列
func (rm RowsMap) Pluck(key string) []any {
	var vs = make([]any, 0)
	for _, v := range rm {
		vs = append(vs, v[key])
	}
	return vs
}

// PluckString pluck field with string
func (rm RowsMap) PluckString(key string) []string {
	var vs = make([]string, 0)
	for _, v := range rm {
		vs = append(vs, v[key])
	}
	return vs
}

// PluckInt pluck field with int
func (rm RowsMap) PluckInt(key string) []int {
	var vs = make([]int, 0)
	for _, v := range rm {
		val, _ := strconv.Atoi(v[key])
		vs = append(vs, val)
	}
	return vs
}

// Unique unique field
func (rm RowsMap) Unique(field string) RowsMap {
	uniqueMap := make(map[string]bool, 10)
	urm := RowsMap{}
	for i := range rm {
		if !uniqueMap[rm[i][field]] {
			uniqueMap[rm[i][field]] = true
			urm = append(urm, rm[i])
		}
	}
	return urm
}

// CoverFieldByField CoverFieldByField
func (rm RowsMap) CoverFieldByField(fa, fb string) {
	for _, r := range rm {
		r[fa] = r[fb]
	}
}

// RowsMapSort struct for sort.Sort
type RowsMapSort struct {
	rm *RowsMap
	f  func(RowsMap, int, int) bool
}

// Len len
func (rs RowsMapSort) Len() int {
	return len(*(rs.rm))
}

// Swap swap
func (rs RowsMapSort) Swap(i, j int) {
	(*(rs.rm))[i], (*(rs.rm))[j] = (*(rs.rm))[j], (*(rs.rm))[i]
}

func (rs RowsMapSort) Less(i, j int) bool {
	return rs.f(*(rs.rm), i, j)
}

// Sort sort by string field
// default asc
func (rm *RowsMap) Sort(field string, isDesc bool) *RowsMap {
	return rm.SortFunc(func(rm RowsMap, i, j int) bool {
		if isDesc {
			return rm[i][field] > rm[j][field]
		}
		return rm[i][field] < rm[j][field]
	})
}

// SortInt sort by int field
func (rm *RowsMap) SortInt(field string, isDesc bool) *RowsMap {
	return rm.SortFunc(func(rm RowsMap, i, j int) bool {
		if isDesc {
			return rm[i].Int(field) > rm[j].Int(field)
		}
		return rm[i].Int(field) < rm[j].Int(field)
	})
}

// SortFloat sort by int field
func (rm *RowsMap) SortFloat(field string, isDesc bool) *RowsMap {
	return rm.SortFunc(func(rm RowsMap, i, j int) bool {
		if isDesc {
			return rm[i].Float64(field) > rm[j].Float64(field)
		}
		return rm[i].Float64(field) < rm[j].Float64(field)
	})
}

// SortFunc sort by func
func (rm *RowsMap) SortFunc(f func(RowsMap, int, int) bool) *RowsMap {
	rms := RowsMapSort{rm: rm, f: f}
	sort.Sort(rms)
	return rm
}

// String get string field from RowMapInterface
func (rm RowMapInterface) String(field string) string {
	str, ok := rm[field].(string)
	if ok {
		return str
	}
	str = fmt.Sprintf("%v", rm[field])
	return str
}

// Bytes 返回对应值的[]byte
func (rm RowMapInterface) Bytes(field string) []byte {
	return []byte(rm.String(field))
}

// Int get int field from RowMapInterface
func (rm RowMapInterface) Int(field string) int {
	str, ok := rm[field].(string)
	if ok {
		i, _ := strconv.Atoi(str)
		return i
	}
	str = fmt.Sprintf("%v", rm[field])
	i, _ := strconv.Atoi(str)
	return i
}

// Ints get []int field from RowMapInterface
func (rm RowMapInterface) Ints(field string) []int {
	s := []int{}
	json.Unmarshal(rm.Bytes(field), &s)
	return s
}

// Strings get []string field from RowMapInterface
func (rm RowMapInterface) Strings(field string) []string {
	s := []string{}
	json.Unmarshal(rm.Bytes(field), &s)
	return s
}

// Interfaces get []interface{} field from RowMapInterface
func (rm RowMapInterface) Interfaces(field string) []any {
	s := []any{}
	json.Unmarshal(rm.Bytes(field), &s)
	return s
}

// Parse parse field to val
func (rm RowMapInterface) Parse(field string, val any) any {
	if err := json.Unmarshal(rm.Bytes(field), val); err != nil {
		return nil
	}
	return reflect.ValueOf(val).Elem().Interface()
}

// RowMap convert RowMapInterface to RowMap
func (rm RowMapInterface) RowMap() RowMap {
	r := RowMap{}
	for k, v := range rm {
		r[k] = fmt.Sprintf("%v", v)
	}
	return r
}

// Pluck pluck from RowsMapInterface
func (rm RowsMapInterface) Pluck(field string) []any {
	out := make([]any, 0, len(rm))
	for _, r := range rm {
		out = append(out, r[field])
	}
	return out
}

// Sort sort RowsMapInterface
func (rm RowsMapInterface) Sort(field string, isDesc ...bool) {
	if len(rm) == 0 {
		return
	}
	kind := reflect.String
	switch rm[0][field].(type) {
	case int:
		kind = reflect.Int
	}
	sort.Sort(rowsMapInterfaceSort{
		rs:    rm,
		field: field,
		desc:  len(isDesc) > 0 && isDesc[0],
		kind:  kind,
	})
}

func (rm RowsMapInterface) Filter(field string, equal any) RowsMapInterface {
	frm := RowsMapInterface{}
	for _, v := range rm {
		if v.String(field) == equal {
			frm = append(frm, v)
		}
	}
	return frm
}

func (rm RowsMapInterface) FilterFunc(equalF func(RowMapInterface) bool) RowsMapInterface {
	frm := RowsMapInterface{}
	for _, v := range rm {
		if equalF(v) {
			frm = append(frm, v)
		}
	}
	return frm
}

type rowsMapInterfaceSort struct {
	rs    RowsMapInterface
	field string
	desc  bool
	kind  reflect.Kind
}

func (p rowsMapInterfaceSort) Len() int { return len(p.rs) }
func (p rowsMapInterfaceSort) Less(i, j int) bool {
	var less bool
	switch p.kind {
	case reflect.Int:
		less = p.rs[i].Int(p.field) < p.rs[j].Int(p.field)
	case reflect.String:
		less = p.rs[i].String(p.field) < p.rs[j].String(p.field)
	}
	if p.desc {
		less = !less
	}
	return less
}
func (p rowsMapInterfaceSort) Swap(i, j int) { p.rs[i], p.rs[j] = p.rs[j], p.rs[i] }

// RowsMap []map[string]string 所有类型都将返回字符串类型
func (r *SQLRows) RowsMap() RowsMap {
	if r.driver == "dm" {
		return r.dmRowsMap()
	}
	rs := make([]RowMap, 0) //为了JSON输出的时候为[]
	if r.err != nil {
		return rs
	}
	if r.rows == nil {
		return rs
	}
	defer r.finishRead(r.debug.begin())
	cols, err := r.columns()
	if err != nil {
		return rs
	}
	// 扫描容器只分配一次，后面每行复用，减少小对象申请。

	containers := make([]any, len(cols))
	for i := range containers {
		containers[i] = &sql.RawBytes{}
	}

	for r.rows.Next() {
		rowMap := make(RowMap, len(cols))
		if err := r.scan(containers...); err != nil {
			return RowsMap{}
		}
		for i := range cols {
			rowMap[cols[i]] = string(*containers[i].(*sql.RawBytes))
		}
		rs = append(rs, rowMap)
	}
	if err := r.rows.Err(); err != nil {
		return RowsMap{}
	}
	return rs
}

// RowsMapNull 所有类型都将返回字符串类型，如果是NULL值则为nil
func (r *SQLRows) RowsMapNull() RowsMapInterface {
	rs := make(RowsMapInterface, 0)
	if r.err != nil {
		return rs
	}
	if r.rows == nil {
		return rs
	}
	defer r.finishRead(r.debug.begin())
	cols, err := r.columns()
	if err != nil {
		return rs
	}
	// NullString 也只分配一次，行与行之间仅覆盖值即可。

	containers := make([]any, len(cols))
	for i := range containers {
		containers[i] = &sql.NullString{}
	}

	for r.rows.Next() {
		rowMap := make(map[string]any, len(cols))
		if err := r.scan(containers...); err != nil {
			return RowsMapInterface{}
		}
		for i := range cols {
			ns := containers[i].(*sql.NullString)
			if ns.Valid {
				rowMap[cols[i]] = ns.String
			} else {
				rowMap[cols[i]] = nil
			}
		}
		rs = append(rs, rowMap)
	}
	if err := r.rows.Err(); err != nil {
		return RowsMapInterface{}
	}
	return rs
}

func (r *SQLRows) ToStruct(v any) (err error) {
	defer func(q *queryDebug) { q.finish(err) }(r.debug.begin())
	cols, data := r.TripleByte()
	ms, err := NewModelStruct(v)
	if err != nil {
		return err
	}
	switch ms.rt.Kind() {
	case reflect.Struct:
		if len(data) > 0 {
			if err := setStruct(ms.rv, ms.rt, cols, data[0]); err != nil {
				return err
			}
		}
	case reflect.Slice:
		if len(data) > 0 {
			if err := setSlice(ms.rv, cols, data); err != nil {
				return err
			}
		}
	default:
		return errors.New("Unsupport Type " + ms.rt.Kind().String())
	}
	return nil
}

// readFirst 按列顺序读取第一行。驱动缓冲只在回调期间有效。
func (r *SQLRows) readFirst(read func([]string, []sql.RawBytes)) {
	if r.err != nil || r.rows == nil {
		return
	}
	defer r.finishRead(r.debug.begin())

	cols, err := r.columns()
	if err != nil || len(cols) == 0 || !r.rows.Next() {
		return
	}
	raw := make([]sql.RawBytes, len(cols))
	dest := make([]any, len(cols))
	for i := range raw {
		dest[i] = &raw[i]
	}
	if r.scan(dest...) != nil || r.rows.Err() != nil {
		return
	}
	read(cols, raw)
}

func (r *SQLRows) scalar(fields []string) string {
	var value string
	r.readFirst(func(cols []string, raw []sql.RawBytes) {
		if len(fields) == 0 {
			value = string(raw[0])
			return
		}
		// 同名列沿用 RowMap 后一列覆盖前一列的规则。
		for i, col := range slices.Backward(cols) {
			if col == fields[0] {
				value = string(raw[i])
				return
			}
		}
	})
	return value
}

// RowMap 返回第一行，查不到记录或读取失败时返回空映射。
func (r *SQLRows) RowMap() RowMap {
	row := RowMap{}
	r.readFirst(func(cols []string, raw []sql.RawBytes) {
		for i, col := range cols {
			row[col] = string(raw[i])
		}
	})
	return row
}

// DoubleSlice 用于追求效率和更低的内存，但是使用比较不方便。
func (r *SQLRows) DoubleSlice() (map[string]int, [][]string) {
	datas := make([][]string, 0)
	if r.err != nil {
		return map[string]int{}, datas
	}
	if r.rows == nil {
		return map[string]int{}, datas
	}
	defer r.finishRead(r.debug.begin())
	cols, err := r.columns()
	if err != nil {
		return map[string]int{}, datas
	}
	rawResult := make([][]byte, len(cols))
	dest := make([]any, len(cols))
	for idx := range rawResult {
		dest[idx] = &rawResult[idx]
	}
	for r.rows.Next() {
		err := r.scan(dest...)
		if err != nil {
			return map[string]int{}, [][]string{}
		}
		result := make([]string, len(cols))
		for i, raw := range rawResult {
			if raw == nil {
				result[i] = ""
			} else {
				// 零拷贝转换；result[i] 使用期间不能修改 raw。
				result[i] = *(*string)(unsafe.Pointer(&raw))
			}
		}
		datas = append(datas, result)
	}
	if err := r.rows.Err(); err != nil {
		return map[string]int{}, [][]string{}
	}
	m := make(map[string]int, len(cols))
	for k, v := range cols {
		m[v] = k
	}
	return m, datas
}

// TripleByte 返回字段索引和三层 []byte 结果。
//
// Deprecated: 该方法主要保留给旧版应用使用。性能不如DoubleSlice。业务侧需要低分配结果时，
// 请优先使用 DoubleSlice；结构体读取请使用 Table.Struct。
func (r *SQLRows) TripleByte() (map[string]int, [][][]byte) {
	datas := make([][][]byte, 0)
	if r.err != nil {
		return map[string]int{}, datas
	}
	if r.rows == nil {
		return map[string]int{}, datas
	}
	defer r.finishRead(r.debug.begin())
	cols, err := r.columns()
	if err != nil {
		return map[string]int{}, datas
	}
	rawResult := make([][]byte, len(cols))
	dest := make([]any, len(cols))
	for idx := range rawResult {
		dest[idx] = &rawResult[idx]
	}
	for r.rows.Next() {
		err := r.scan(dest...)
		if err != nil {
			return map[string]int{}, [][][]byte{}
		}
		result := make([][]byte, len(cols))
		copy(result, rawResult)
		datas = append(datas, result)
	}
	if err := r.rows.Err(); err != nil {
		return map[string]int{}, [][][]byte{}
	}
	m := make(map[string]int, len(cols))
	for k, v := range cols {
		m[v] = k
	}
	return m, datas
}

// Int SCAN 一个int类型，只能在只有一列中使用。
func (r *SQLRows) Int() int {
	if r.err != nil {
		return 0
	}
	count := 0
	r.Scan(&count)
	return count
}

func (r *SQLRows) String() string {
	if r.err != nil {
		return ""
	}
	str := ""
	r.Scan(&str)
	return str
}

// Find 将结果查找后放到结构体中
func (r *SQLRows) Find(v any) error {
	defer r.debug.begin().finish(nil)
	m := r.RowsMapInterface()
	rv := reflect.ValueOf(v).Elem()
	//如果查询是数组的话
	if rv.Kind() == reflect.Slice {
		for idx := range m {
			elem := reflect.New(rv.Type().Elem())
			for i := 0; i < elem.Elem().NumField(); i++ {
				var dbn string
				var field = elem.Elem().Type().Field(i)
				var tagName = field.Tag.Get("dbname")
				if tagName != "" {
					dbn = tagName
				} else {
					dbn = ToDBName(field.Name)
				}
				dbv, ok := m[idx][dbn]
				if ok && dbv != nil {
					r.setValue(elem.Elem().Field(i), dbv)
				}
			}
			rv.Set(reflect.Append(rv, elem.Elem()))
		}

	} else {
		//查询的是一个结构体或者是一个int,一个string
		//以后如果只是一个结果的话，支持ToInt/ToString/ToInterface
		//这里的int要去除掉
		if len(m) >= 1 {
			switch rv.Kind() {
			case reflect.Struct:
				elem := reflect.ValueOf(v).Elem()
				for i := 0; i < elem.NumField(); i++ {
					var dbn string
					var field = elem.Type().Field(i)
					var tagName = field.Tag.Get("dbname")
					if tagName != "" {
						dbn = tagName
					} else {
						dbn = ToDBName(field.Name)
					}
					dbv, ok := m[0][dbn]
					if ok && dbv != nil {
						r.setValue(elem.Field(i), dbv)
					}
				}
			case reflect.Int, reflect.Int64:
				for _, v := range m[0] {
					str, ok := v.(string)
					if ok {
						val, err := strconv.Atoi(str)
						if err == nil {
							r.setValue(rv, val)
						} else {
							r.debug.note(err)
						}
					}
				}
			default:
				for _, v := range m[0] {
					r.setValue(rv, v)
				}
			}
		}
	}
	return nil
}

func (r *SQLRows) setValue(v reflect.Value, i any) {
	if i != nil && v.Interface() != nil {
		switch v.Kind() {
		case reflect.Int:
			v.Set(reflect.ValueOf(Int(i)))
		case reflect.String:
			v.Set(reflect.ValueOf(String(i)))
		case reflect.Float64:
			v.SetFloat(Float(i))
		default:
			v.Set(reflect.ValueOf(i))
		}
	}
}

// Scan 当只需要一列中的一个数据是可以使用Scan,比如 select count(*) from tablename
func (r *SQLRows) Scan(v any) error {
	if r.err != nil {
		return r.err
	}
	if r.rows == nil {
		return nil
	}
	defer r.finishRead(r.debug.begin())
	if r.rows.Next() {
		err := r.scan(v)
		return err
	}
	return r.rows.Err()
}

// Explain sql explain struct
type Explain struct {
	ID           int    `json:"id"`
	SelectType   string `json:"select_type"`
	Table        string `json:"table"`
	Partitions   string `json:"partitions"`
	Type         string `json:"type"`
	PossibleKeys string `json:"possible_keys"`
	Key          string `json:"key"`
	KeyLen       int    `json:"key_len"`
	Ref          string `json:"ref"`
	Rows         int    `json:"rows"`
	Filtered     int    `json:"filtered"`
	Extra        string `json:"extra"`
}

func (e Explain) String() string {
	return fmt.Sprintf("%#v", e)
}
