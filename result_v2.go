package mx

import (
	"bytes"
	"database/sql"
	"encoding"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"
)

// SQLRowsV2 保存查询结果和错误；每个结果只能消费一次，不支持并发读取。
type SQLRowsV2 struct {
	rows     *sql.Rows
	debug    *queryDebug
	err      error
	closed   bool
	closeErr error
}

// Err 返回查询或结果消费时发生的错误。
func (r *SQLRowsV2) Err() error {
	if r.err != nil {
		return r.err
	}
	if r.rows != nil {
		return r.rows.Err()
	}
	return nil
}

// Close 释放尚未消费的结果；重复关闭返回第一次关闭的错误。
func (r *SQLRowsV2) Close() error {
	err := r.closeRows()
	r.debug.finish(r.err)
	return err
}

func (r *SQLRowsV2) closeRows() error {
	if !r.closed {
		r.closed = true
		if r.rows != nil {
			r.closeErr = r.rows.Close()
		}
		if r.err == nil {
			r.err = r.Err()
		}
		if r.err == nil {
			r.err = r.closeErr
		}
	}
	return r.closeErr
}

func (r *SQLRowsV2) finish(err error) error {
	closeErr := r.closeRows()
	if err == nil {
		err = r.err
	} else if closeErr != nil && !errors.Is(err, closeErr) {
		err = errors.Join(err, closeErr)
	}
	r.err = err
	r.debug.finish(err)
	return err
}

// readCount 读取 COUNT(*) 的单列结果，缺少结果时不能按零处理。
func (r *SQLRowsV2) readCount() (count uint64, err error) {
	r.debug.begin()
	defer func() { err = r.finish(err) }()
	if r.rows == nil || !r.rows.Next() {
		if err := r.Err(); err != nil {
			return 0, err
		}
		return 0, sql.ErrNoRows
	}
	if err := r.rows.Scan(&count); err != nil {
		return 0, err
	}
	if r.debug != nil {
		r.debug.rows++
	}
	if r.rows.Next() {
		return 0, errors.New("mx: 查重查询返回多行")
	}
	return count, nil
}

// RowMap 返回第一行；无记录时返回空映射，SQL NULL 转为空字符串。
func (r *SQLRowsV2) RowMap() (row RowMap, err error) {
	r.debug.begin()
	defer func() {
		err = r.finish(err)
		if err != nil {
			row = nil
		}
	}()
	scan, err := r.scanner()
	if err != nil {
		return nil, err
	}
	if r.rows == nil || !r.rows.Next() {
		return RowMap{}, nil
	}
	if err := scan.scan(r); err != nil {
		return nil, err
	}
	return scan.rowMap(), nil
}

// RowsMap 逐行读取字符串映射；失败时不返回部分结果，无记录时返回空切片。
func (r *SQLRowsV2) RowsMap() (result RowsMap, err error) {
	r.debug.begin()
	defer func() {
		err = r.finish(err)
		if err != nil {
			result = nil
		}
	}()
	scan, err := r.scanner()
	if err != nil {
		return nil, err
	}
	result = RowsMap{}
	if r.rows == nil {
		return result, nil
	}
	for r.rows.Next() {
		if err := scan.scan(r); err != nil {
			return nil, err
		}
		result = append(result, scan.rowMap())
	}
	return result, nil
}

// Struct 读取到结构体或结构体切片指针；成功后覆盖目标，失败时不写入部分结果。
// 单条无记录时保留目标，多条无记录时写入空切片；支持 AfterFinder，不自动查询关联。
func (r *SQLRowsV2) Struct(v any) (err error) {
	r.debug.begin()
	var target, result reflect.Value
	var found bool
	defer func() {
		err = r.finish(err)
		if err == nil && found {
			target.Set(result)
		}
	}()
	if r.err != nil {
		return r.err
	}
	ptr := reflect.ValueOf(v)
	if ptr.Kind() != reflect.Pointer || ptr.IsNil() {
		return ErrMustBeAddr
	}
	target = ptr.Elem()
	elemType := target.Type()
	isSlice := elemType.Kind() == reflect.Slice
	ptrElem := false
	if isSlice {
		elemType = elemType.Elem()
		ptrElem = elemType.Kind() == reflect.Pointer
		if ptrElem {
			elemType = elemType.Elem()
		}
	}
	if elemType.Kind() != reflect.Struct {
		return fmt.Errorf("%w: %s", ErrNotSupportType, target.Type())
	}
	scan, err := r.scanner()
	if err != nil {
		return err
	}
	result = reflect.New(target.Type()).Elem()
	if isSlice {
		result.Set(reflect.MakeSlice(target.Type(), 0, 0))
		found = true
	}
	if r.rows == nil {
		return nil
	}
	fields := fieldsV2(elemType)
	colIndex := make(map[string]int, len(scan.cols))
	for i, col := range scan.cols {
		colIndex[col] = i
	}
	plan := make([]structBindingV2, 0, len(fields))
	integerCount := 0
	for i := range fields {
		if col, ok := colIndex[fields[i].column]; ok {
			plan = append(plan, structBindingV2{field: &fields[i], col: col})
			if fields[i].integerBits != 0 {
				integerCount++
			}
			if fields[i].native {
				scan.bindNative(col)
			}
		}
	}
	if scan.native != nil {
		for _, binding := range plan {
			if !binding.field.native {
				scan.native[binding.col].text = true
			}
		}
	}
	var integers []integerScanV2
bindIntegers:
	for i := range plan {
		binding := &plan[i]
		if binding.field.integerBits == 0 {
			continue
		}
		// 同一列映射多个字段时，保留各字段的转换规则。
		for j := range plan {
			if i != j && binding.col == plan[j].col {
				continue bindIntegers
			}
		}
		if integers == nil {
			integers = make([]integerScanV2, 0, integerCount)
		}
		integers = append(integers, integerScanV2{bits: binding.field.integerBits, signed: binding.field.integerSigned})
		binding.integer = &integers[len(integers)-1]
		scan.dest[binding.col] = binding.integer
	}
	hasHook := reflect.PointerTo(elemType).Implements(reflect.TypeFor[AfterFinder]())
	for r.rows.Next() {
		if err := scan.scan(r); err != nil {
			return err
		}
		elem := result
		if isSlice {
			n := result.Len()
			result.Grow(1)
			result.SetLen(n + 1)
			elem = result.Index(n)
			if ptrElem {
				elem.Set(reflect.New(elemType))
				elem = elem.Elem()
			}
		}
		for i := range plan {
			binding := &plan[i]
			field, err := fieldValueV2(elem, binding.field.index)
			if err == nil {
				if binding.integer != nil {
					err = binding.integer.err
					if err == nil {
						if binding.integer.signed {
							field.SetInt(int64(binding.integer.value))
						} else {
							field.SetUint(binding.integer.value)
						}
						if binding.integer.text {
							// 文本型驱动后续行沿用 RawBytes，避免每行经过额外的整数扫描回调。
							scan.dest[binding.col] = &scan.raw[binding.col]
							binding.integer = nil
						}
					}
				} else if binding.field.native {
					err = setNativeV2(field, scan.native[binding.col].value)
				} else {
					err = binding.field.set(field, scan.raw[binding.col])
				}
			}
			if err != nil {
				return fmt.Errorf("mx: %s.%s (%s): %w", elemType, binding.field.name, scan.cols[binding.col], err)
			}
		}
		if hasHook {
			if err := elem.Addr().Interface().(AfterFinder).AfterFind(); err != nil {
				return err
			}
		}
		found = true
		if !isSlice {
			break
		}
	}
	return nil
}

type rowScannerV2 struct {
	cols   []string
	raw    []sql.RawBytes
	dest   []any
	native []nativeColumnV2
}

type nativeColumnV2 struct {
	value  any
	active bool
	text   bool
}

func (r *SQLRowsV2) scanner() (rowScannerV2, error) {
	if r.err != nil {
		return rowScannerV2{}, r.err
	}
	if r.closed {
		return rowScannerV2{}, errors.New("mx: SQLRowsV2 已读取或关闭")
	}
	if r.rows == nil {
		return rowScannerV2{}, nil
	}
	cols, err := r.rows.Columns()
	if err != nil {
		return rowScannerV2{}, err
	}
	scan := rowScannerV2{
		cols: cols,
		raw:  make([]sql.RawBytes, len(cols)),
		dest: make([]any, len(cols)),
	}
	for i := range cols {
		scan.dest[i] = &scan.raw[i]
	}
	return scan, nil
}

func (s *rowScannerV2) scan(r *SQLRowsV2) error {
	if err := r.rows.Scan(s.dest...); err != nil {
		return err
	}
	if r.debug != nil {
		r.debug.rows++
	}
	for i, column := range s.native {
		if !column.active || !column.text {
			continue
		}
		// 同一列也可能映射到字符串字段，仅在这种情况下生成文本副本。
		switch value := column.value.(type) {
		case nil:
			s.raw[i] = nil
		case []byte:
			// 文本缓冲会跨行复用，不能借用已交给 Scanner 的字节副本。
			s.raw[i] = bytes.Clone(value)
		case string:
			s.raw[i] = append(s.raw[i][:0], value...)
		case time.Time:
			s.raw[i] = value.AppendFormat(s.raw[i][:0], time.RFC3339Nano)
		case int64, uint64, float32, float64, bool:
			s.raw[i] = append(s.raw[i][:0], String(value)...)
		default:
			return fmt.Errorf("mx: 列 %s 无法将 %T 转为文本", s.cols[i], value)
		}
	}
	return nil
}

func (s *rowScannerV2) bindNative(col int) {
	if s.native == nil {
		s.native = make([]nativeColumnV2, len(s.cols))
	}
	s.native[col].active = true
	// Scan 到 *any 会保留驱动类型，并为驱动的字节值建立独立副本。
	s.dest[col] = &s.native[col].value
}

func (s *rowScannerV2) rowMap() RowMap {
	var size int
	for _, raw := range s.raw {
		size += len(raw)
	}
	var buf strings.Builder
	buf.Grow(size)
	for _, raw := range s.raw {
		buf.Write(raw)
	}
	// 每行复制到一块独立且不可变的字符串，字段共享其片段，避免逐字段分配。
	data := buf.String()
	row := make(RowMap, len(s.cols))
	start := 0
	for i, col := range s.cols {
		end := start + len(s.raw[i])
		row[col] = data[start:end]
		start = end
	}
	return row
}

type structFieldV2 struct {
	index         []int
	name          string
	column        string
	set           func(reflect.Value, []byte) error
	native        bool
	integerBits   int
	integerSigned bool
}

type structBindingV2 struct {
	field   *structFieldV2
	col     int
	integer *integerScanV2
}

type integerScanV2 struct {
	bits   int
	signed bool
	text   bool
	value  uint64
	err    error
}

func (s *integerScanV2) Scan(value any) error {
	s.err = nil
	var text string
	switch value := value.(type) {
	case nil:
		s.value = 0
		return nil
	case int64:
		shift := 64 - s.bits
		if (s.signed && value<<shift>>shift == value) || (!s.signed && value >= 0 && uint64(value)>>s.bits == 0) {
			s.value = uint64(value)
			return nil
		}
		text = strconv.FormatInt(value, 10)
	case uint64:
		if (s.signed && value>>(s.bits-1) == 0) || (!s.signed && value>>s.bits == 0) {
			s.value = value
			return nil
		}
		text = strconv.FormatUint(value, 10)
	case []byte:
		// 在 Scan 内完成解析，不保留驱动字节，也不为文本型驱动额外复制结果。
		s.text = true
		text = string(value)
	case string:
		s.text = true
		text = value
	case time.Time:
		text = value.Format(time.RFC3339Nano)
	default:
		v := reflect.ValueOf(value)
		switch v.Kind() {
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			text = strconv.FormatInt(v.Int(), 10)
		case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
			text = strconv.FormatUint(v.Uint(), 10)
		case reflect.Float32, reflect.Float64:
			text = strconv.FormatFloat(v.Float(), 'g', -1, v.Type().Bits())
		case reflect.Bool:
			text = strconv.FormatBool(v.Bool())
		case reflect.String:
			text = v.String()
		default:
			s.err = fmt.Errorf("无法将 %T 转为整数", value)
			return nil
		}
	}
	text = strings.TrimSpace(text)
	if text == "" {
		s.value = 0
	} else if s.signed {
		var n int64
		n, s.err = strconv.ParseInt(text, 10, s.bits)
		s.value = uint64(n)
	} else {
		s.value, s.err = strconv.ParseUint(text, 10, s.bits)
	}
	// 转换错误交回字段赋值阶段，保留字段顺序、错误上下文及原始 NumError。
	return nil
}

// 只缓存类型元数据，查询列和目标值均在本次调用中绑定。
var structFieldsV2 sync.Map

func fieldsV2(rt reflect.Type) []structFieldV2 {
	if fields, ok := structFieldsV2.Load(rt); ok {
		return fields.([]structFieldV2)
	}
	fields := make([]structFieldV2, 0, rt.NumField())
	var walk func(reflect.Type, []int, map[reflect.Type]bool)
	walk = func(typ reflect.Type, parent []int, visiting map[reflect.Type]bool) {
		if visiting[typ] {
			return
		}
		visiting[typ] = true
		defer delete(visiting, typ)
		for i := range typ.NumField() {
			field := typ.Field(i)
			if field.Tag.Get("mx") == "-" || (field.PkgPath != "" && !field.Anonymous) {
				continue
			}
			index := append(append([]int(nil), parent...), i)
			if field.Anonymous {
				embedded := field.Type
				if embedded.Kind() == reflect.Pointer {
					embedded = embedded.Elem()
				}
				if embedded.Kind() == reflect.Struct {
					walk(embedded, index, visiting)
					continue
				}
			}
			if field.PkgPath != "" {
				continue
			}
			meta := structFieldV2{
				index: index, name: field.Name, column: structFieldDBName(field),
				set: setterV2(field.Type, nil), native: usesNativeV2(field.Type),
			}
			if !meta.native && !reflect.PointerTo(field.Type).Implements(reflect.TypeFor[encoding.TextUnmarshaler]()) {
				switch field.Type.Kind() {
				case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
					meta.integerBits, meta.integerSigned = field.Type.Bits(), true
				case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
					meta.integerBits = field.Type.Bits()
				}
			}
			fields = append(fields, meta)
		}
	}
	walk(rt, nil, make(map[reflect.Type]bool))
	actual, _ := structFieldsV2.LoadOrStore(rt, fields)
	return actual.([]structFieldV2)
}

func fieldValueV2(v reflect.Value, index []int) (reflect.Value, error) {
	for _, i := range index {
		if v.Kind() == reflect.Pointer {
			if v.IsNil() {
				if !v.CanSet() {
					return reflect.Value{}, fmt.Errorf("无法初始化嵌入字段 %s", v.Type())
				}
				v.Set(reflect.New(v.Type().Elem()))
			}
			v = v.Elem()
		}
		v = v.Field(i)
	}
	if !v.CanSet() {
		return reflect.Value{}, fmt.Errorf("无法写入字段 %s", v.Type())
	}
	return v, nil
}

func setterV2(rt reflect.Type, pointers map[reflect.Type]bool) func(reflect.Value, []byte) error {
	ptr := reflect.PointerTo(rt)
	if ptr.Implements(reflect.TypeFor[sql.Scanner]()) || ptr.Implements(reflect.TypeFor[encoding.TextUnmarshaler]()) || rt == reflectTimeType {
		return setComplexV2
	}
	switch rt.Kind() {
	case reflect.Pointer:
		if pointers[rt] {
			err := fmt.Errorf("%w: 递归指针类型 %s", ErrNotSupportType, rt)
			return func(reflect.Value, []byte) error { return err }
		}
		if pointers == nil {
			pointers = make(map[reflect.Type]bool)
		}
		pointers[rt] = true
		set := setterV2(rt.Elem(), pointers)
		return func(v reflect.Value, raw []byte) error {
			if raw == nil {
				v.SetZero()
				return nil
			}
			if v.IsNil() {
				v.Set(reflect.New(rt.Elem()))
			}
			return set(v.Elem(), raw)
		}
	case reflect.String:
		return func(v reflect.Value, raw []byte) error {
			v.SetString(string(raw))
			return nil
		}
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		bits := rt.Bits()
		return func(v reflect.Value, raw []byte) error {
			s := strings.TrimSpace(string(raw))
			if s == "" {
				v.SetInt(0)
				return nil
			}
			n, err := strconv.ParseInt(s, 10, bits)
			if err == nil {
				v.SetInt(n)
			}
			return err
		}
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		bits := rt.Bits()
		return func(v reflect.Value, raw []byte) error {
			s := strings.TrimSpace(string(raw))
			if s == "" {
				v.SetUint(0)
				return nil
			}
			n, err := strconv.ParseUint(s, 10, bits)
			if err == nil {
				v.SetUint(n)
			}
			return err
		}
	case reflect.Float32, reflect.Float64:
		bits := rt.Bits()
		return func(v reflect.Value, raw []byte) error {
			s := strings.TrimSpace(string(raw))
			if s == "" {
				v.SetFloat(0)
				return nil
			}
			n, err := strconv.ParseFloat(s, bits)
			if err == nil {
				v.SetFloat(n)
			}
			return err
		}
	case reflect.Bool:
		return func(v reflect.Value, raw []byte) error {
			s := strings.TrimSpace(string(raw))
			if s == "" {
				v.SetBool(false)
				return nil
			}
			b, err := strconv.ParseBool(s)
			if err == nil {
				v.SetBool(b)
			}
			return err
		}
	case reflect.Slice:
		if rt.Elem().Kind() == reflect.Uint8 {
			// 普通字节字段由赋值器复制一次；自定义 Scanner 和文本解码已在前面分流。
			return setReflectBytes
		}
		return setComplexV2
	default:
		return setComplexV2
	}
}

func setComplexV2(v reflect.Value, raw []byte) error {
	// 兼容 Scanner、JSON 和文本解码；旧转换器可能保留字节引用，因此交付独立副本。
	return setReflectValue(v, bytes.Clone(raw))
}

func usesNativeV2(rt reflect.Type) bool {
	var pointers map[reflect.Type]bool
	for {
		if rt == reflectTimeType || reflect.PointerTo(rt).Implements(reflect.TypeFor[sql.Scanner]()) {
			return true
		}
		if rt.Kind() != reflect.Pointer || pointers[rt] {
			return false
		}
		if pointers == nil {
			pointers = make(map[reflect.Type]bool)
		}
		pointers[rt] = true
		rt = rt.Elem()
	}
}

func setNativeV2(v reflect.Value, value any) error {
	if v.Kind() == reflect.Pointer {
		raw, isBytes := value.([]byte)
		if value == nil || (isBytes && raw == nil) {
			v.SetZero()
			return nil
		}
		if v.IsNil() {
			v.Set(reflect.New(v.Type().Elem()))
		}
		return setNativeV2(v.Elem(), value)
	}
	if v.Type() == reflectTimeType {
		if value == nil {
			v.SetZero()
			return nil
		}
		if stamp, ok := value.(time.Time); ok {
			v.Set(reflect.ValueOf(stamp))
			return nil
		}
	}
	if v.Type() == reflectTimeType || v.Type() == reflectSQLNullTimeType {
		// 文本日期保留既有解析规则，原生时间不经过格式化和二次解析。
		switch text := value.(type) {
		case []byte:
			return setReflectValue(v, text)
		case string:
			return setReflectValue(v, []byte(text))
		}
	}
	if scanner, ok := reflect.TypeAssert[sql.Scanner](v.Addr()); ok {
		return scanner.Scan(value)
	}
	return fmt.Errorf("%w: 无法将 %T 写入 %s", ErrNotSupportType, value, v.Type())
}
