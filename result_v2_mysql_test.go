package mx

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

// 类型测试只创建连接级临时表，连接关闭后自动清理，不重建已有测试表。
func openMySQLTypesV2(t *testing.T, parseTime bool) *DataBase {
	t.Helper()
	if os.Getenv("MX_MYSQL_TYPES") != "1" {
		t.Skip("set MX_MYSQL_TYPES=1 and MX_DSN to run MySQL type tests")
	}
	if os.Getenv("MX_DSN") == "" {
		t.Fatal("MX_DSN is not set")
	}
	cfg, err := mysql.ParseDSN(os.Getenv("MX_DSN"))
	if err != nil {
		t.Fatal("invalid MX_DSN")
	}
	cfg.ParseTime = parseTime
	cfg.InterpolateParams = false
	cfg.Loc = time.UTC
	cfg.Timeout, cfg.ReadTimeout, cfg.WriteTimeout = 5*time.Second, 5*time.Second, 5*time.Second
	raw, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	raw.SetMaxOpenConns(1)
	raw.SetMaxIdleConns(1)
	t.Cleanup(func() {
		if err := raw.Close(); err != nil {
			t.Error(err)
		}
	})
	if _, err := raw.Exec("SET SESSION time_zone = '+00:00'"); err != nil {
		t.Fatal(err)
	}
	var version string
	if err := raw.QueryRow("SELECT VERSION()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	t.Logf("MySQL %s; parseTime=%v; one connection; temporary tables only", version, parseTime)
	return &DataBase{Driver: "mysql", db: raw}
}

//go:embed testdata/mysql_nullable_fixture.sql
var mysqlNullableFixtureSQL string

type mysqlTypeCaseV2 struct {
	name, ddl string
	values    []string
	want      []any
}

type mysqlJSONPayloadV2 struct {
	ID   uint64 `json:"id"`
	Name string `json:"name"`
	Tags []int  `json:"tags"`
}

func mysqlTypeCasesV2(loc *time.Location) []mysqlTypeCaseV2 {
	stamp := time.Date(2026, 11, 11, 12, 13, 14, 123456000, loc)
	point, _ := hex.DecodeString("000000000101000000000000000000f03f0000000000000040")
	cases := []mysqlTypeCaseV2{
		{"tinyint", "TINYINT", []string{"-128", "127", "0"}, []any{int8(-128), int8(127), int8(0)}},
		{"tinyint_unsigned", "TINYINT UNSIGNED", []string{"255", "0"}, []any{uint8(255), uint8(0)}},
		{"smallint", "SMALLINT", []string{"-32768", "32767", "0"}, []any{int16(-32768), int16(32767), int16(0)}},
		{"smallint_unsigned", "SMALLINT UNSIGNED", []string{"65535", "0"}, []any{uint16(65535), uint16(0)}},
		{"mediumint", "MEDIUMINT", []string{"-8388608", "8388607", "0"}, []any{int32(-8388608), int32(8388607), int32(0)}},
		{"mediumint_unsigned", "MEDIUMINT UNSIGNED", []string{"16777215", "0"}, []any{uint32(16777215), uint32(0)}},
		{"int", "INT", []string{"-2147483648", "2147483647", "0"}, []any{int32(-2147483648), int32(2147483647), int32(0)}},
		{"int_unsigned", "INT UNSIGNED", []string{"4294967295", "0"}, []any{uint32(4294967295), uint32(0)}},
		{"bigint", "BIGINT", []string{"-9223372036854775808", "9223372036854775807", "0"}, []any{int64(-1 << 63), int64(1<<63 - 1), int64(0)}},
		{"bigint_unsigned", "BIGINT UNSIGNED", []string{"18446744073709551615", "9223372036854775807", "0"}, []any{uint64(1<<64 - 1), uint64(1<<63 - 1), uint64(0)}},
		{"float", "FLOAT", []string{"1.25", "-1234.5", "1e20", "0"}, []any{float32(1.25), float32(-1234.5), float32(1e20), float32(0)}},
		{"double", "DOUBLE", []string{"1.25", "-123456.75", "1e200", "0"}, []any{1.25, -123456.75, 1e200, float64(0)}},
		{"decimal", "DECIMAL(65,30)", []string{"12345678901234567890123456789012345.123456789012345678901234567890", "-0.000000000000000000000000000001", "0"}, []any{"12345678901234567890123456789012345.123456789012345678901234567890", "-0.000000000000000000000000000001", "0.000000000000000000000000000000"}},
		{"boolean", "BOOLEAN", []string{"TRUE", "FALSE"}, []any{true, false}},
		{"bit1", "BIT(1)", []string{"b'1'", "b'0'"}, []any{[]byte{1}, []byte{0}}},
		{"bit64", "BIT(64)", []string{"0xffffffffffffffff", "0x0000000000000000"}, []any{[]byte{255, 255, 255, 255, 255, 255, 255, 255}, make([]byte, 8)}},
		{"char", "CHAR(16)", []string{"'中文🙂'", "''"}, []any{"中文🙂", ""}},
		{"varchar", "VARCHAR(128)", []string{"'中文🙂'", "'  '", "''"}, []any{"中文🙂", "  ", ""}},
		{"binary", "BINARY(4)", []string{"0x00ff", "''"}, []any{[]byte{0, 255, 0, 0}, make([]byte, 4)}},
		{"varbinary", "VARBINARY(128)", []string{"0x00ff8041", "''"}, []any{[]byte{0, 255, 128, 65}, []byte(nil)}},
		{"enum", "ENUM('red','蓝')", []string{"'red'", "'蓝'"}, []any{"red", "蓝"}},
		{"set", "SET('a','b','蓝')", []string{"'a,蓝'", "''"}, []any{"a,蓝", ""}},
		{"date", "DATE", []string{"'2026-11-11'", "'1000-01-01'"}, []any{time.Date(2026, 11, 11, 0, 0, 0, 0, loc), time.Date(1000, 1, 1, 0, 0, 0, 0, loc)}},
		{"datetime", "DATETIME", []string{"'2026-11-11 12:13:14'", "'9999-12-31 23:59:59'"}, []any{stamp.Truncate(time.Second), time.Date(9999, 12, 31, 23, 59, 59, 0, loc)}},
		{"datetime6", "DATETIME(6)", []string{"'2026-11-11 12:13:14.123456'", "'2026-11-11 12:13:14.000001'"}, []any{stamp, stamp.Truncate(time.Second).Add(time.Microsecond)}},
		{"timestamp6", "TIMESTAMP(6)", []string{"'2026-11-11 12:13:14.123456'", "'2026-11-11 12:13:14.000001'"}, []any{stamp, stamp.Truncate(time.Second).Add(time.Microsecond)}},
		{"time", "TIME", []string{"'-25:34:56'", "'838:59:59'", "'00:00:00'"}, []any{"-25:34:56", "838:59:59", "00:00:00"}},
		{"time6", "TIME(6)", []string{"'-25:34:56.123456'", "'00:00:00.000001'", "'00:00:00'"}, []any{"-25:34:56.123456", "00:00:00.000001", "00:00:00.000000"}},
		{"year", "YEAR", []string{"2026", "1901", "2155", "0"}, []any{int16(2026), int16(1901), int16(2155), int16(0)}},
		{"json_struct", "JSON", []string{`'{"id":18446744073709551615,"name":"中文","tags":[1,2]}'`, `'{"id":0,"name":"","tags":[]}'`, "'null'"}, []any{mysqlJSONPayloadV2{ID: 1<<64 - 1, Name: "中文", Tags: []int{1, 2}}, mysqlJSONPayloadV2{Tags: []int{}}, mysqlJSONPayloadV2{}}},
		{"json_slice", "JSON", []string{"'[1,2,3]'", "'[]'", "'null'"}, []any{[]int{1, 2, 3}, []int{}, []int(nil)}},
		{"json_map", "JSON", []string{`'{"value":18446744073709551615}'`, "'{}'", "'null'"}, []any{map[string]uint64{
			"value": 1<<64 - 1,
		}, map[string]uint64{}, map[string]uint64(nil)}},
		{"geometry", "GEOMETRY", []string{"ST_GeomFromText('POINT(1 2)')"}, []any{point}},
		{"point", "POINT", []string{"ST_GeomFromText('POINT(1 2)')"}, []any{point}},
	}
	for _, kind := range []string{"TINYTEXT", "TEXT", "MEDIUMTEXT", "LONGTEXT", "TINYBLOB", "BLOB", "MEDIUMBLOB", "LONGBLOB"} {
		n := 100
		if strings.HasPrefix(kind, "MEDIUM") || strings.HasPrefix(kind, "LONG") {
			n = 70000
		}
		var first, second, empty any = strings.Repeat("a", n), strings.Repeat("b", n/2), ""
		if strings.HasSuffix(kind, "BLOB") {
			first, second, empty = []byte(first.(string)), []byte(second.(string)), []byte(nil)
		}
		cases = append(cases, mysqlTypeCaseV2{strings.ToLower(kind), kind,
			[]string{fmt.Sprintf("REPEAT('a',%d)", n), fmt.Sprintf("REPEAT('b',%d)", n/2), "''"}, []any{first, second, empty}})
	}
	return cases
}

func TestMySQLV2Types(t *testing.T) {
	for _, parseTime := range []bool{false, true} {
		t.Run(fmt.Sprintf("parseTime=%v", parseTime), func(t *testing.T) {
			database := openMySQLTypesV2(t, parseTime)
			loc := time.Local
			if parseTime {
				loc = time.UTC
			}
			for _, test := range mysqlTypeCasesV2(loc) {
				t.Run(test.name, func(t *testing.T) {
					tableName := "mx_v2_type_" + test.name
					if _, err := database.DB().Exec("CREATE TEMPORARY TABLE " + tableName + " (seq INT PRIMARY KEY, value " + test.ddl + " NULL) DEFAULT CHARSET=utf8mb4"); err != nil {
						t.Fatal(err)
					}
					values := append(append([]string(nil), test.values...), "NULL")
					test.want = append(append([]any(nil), test.want...), nil)
					for i, value := range values {
						if _, err := database.DB().Exec(fmt.Sprintf("INSERT INTO %s VALUES (%d,%s)", tableName, i, value)); err != nil {
							t.Fatal(err)
						}
					}
					for _, prepared := range []bool{false, true} {
						t.Run(fmt.Sprintf("prepared=%v", prepared), func(t *testing.T) {
							from := " FROM " + tableName
							var args []any
							if prepared {
								from += " WHERE seq >= ?"
								args = []any{0}
							}
							from += " ORDER BY seq"
							checkMySQLTypeV2(t, database, test, from, args)
						})
					}
				})
			}
		})
	}
}

type mysqlTypeReferenceV2 struct {
	value any
	text  string
}

func checkMySQLTypeV2(t *testing.T, database *DataBase, test mysqlTypeCaseV2, from string, args []any) {
	t.Helper()
	// 直接 Scan 的结果作为独立参照，保留驱动在文本和预处理协议下的实际类型。
	rows, err := database.DB().Query("SELECT value, value"+from, args...)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var refs []mysqlTypeReferenceV2
	wantMaps := RowsMap{}
	for rows.Next() {
		var value any
		var raw []byte
		if err := rows.Scan(&value, &raw); err != nil {
			t.Fatal(err)
		}
		refs = append(refs, mysqlTypeReferenceV2{value: value, text: string(raw)})
		wantMaps = append(wantMaps, RowMap{
			"value": string(raw),
		})
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	if len(refs) != len(test.want) {
		t.Fatalf("reference rows = %d, want %d", len(refs), len(test.want))
	}
	query := "SELECT value" + from
	table := &Table{DataBase: database}
	table.Search = &Search{table: table, raw: true, query: query, args: args}
	if got, err := database.QueryContext(context.Background(), query, args...).RowMap(); err != nil || !reflect.DeepEqual(got, wantMaps[0]) {
		t.Fatalf("V2 RowMap differs: %v", err)
	}
	if got, err := table.RowsMapE(); err != nil || !reflect.DeepEqual(got, wantMaps) {
		t.Fatalf("V2 RowsMap differs: %v", err)
	}
	if got := database.Query(query, args...).RowMap(); !reflect.DeepEqual(got, wantMaps[0]) {
		t.Fatal("legacy RowMap differs")
	}
	if got := table.RowsMap(); !reflect.DeepEqual(got, wantMaps) {
		t.Fatal("legacy RowsMap differs")
	}
	valueType := reflect.TypeOf(test.want[0])
	fields := []reflect.StructField{{Name: "Value", Type: valueType, Tag: `mx:"value"`}}
	plain := reflect.StructOf(fields)
	shared := reflect.StructOf(append(fields,
		reflect.StructField{Name: "Pointer", Type: reflect.PointerTo(valueType), Tag: `mx:"value"`},
		reflect.StructField{Name: "Scanner", Type: reflect.TypeFor[nativeValueScannerV2](), Tag: `mx:"value"`},
		reflect.StructField{Name: "Text", Type: reflect.TypeFor[string](), Tag: `mx:"value"`},
	))
	for _, model := range []reflect.Type{plain, shared} {
		for _, shape := range []string{"single", "slice", "pointers"} {
			targetType := model
			switch shape {
			case "slice":
				targetType = reflect.SliceOf(model)
			case "pointers":
				targetType = reflect.SliceOf(reflect.PointerTo(model))
			}
			target := reflect.New(targetType)
			if shape == "slice" {
				err = table.StructContext(context.Background(), target.Interface())
			} else {
				err = table.QueryV2(query, args...).Struct(target.Interface())
			}
			if err != nil {
				t.Fatalf("V2 %s: %v", shape, err)
			}
			assertMySQLTypeValuesV2(t, target.Elem(), test.want, refs)
		}
	}
	// 旧接口仅测试既有的单结构体及值切片支持，防止新扫描器影响兼容路径。
	for _, single := range []bool{false, true} {
		targetType := plain
		if !single {
			targetType = reflect.SliceOf(plain)
		}
		legacy := reflect.New(targetType)
		if err := table.Struct(legacy.Interface()); err != nil {
			t.Fatal(err)
		}
		assertMySQLTypeValuesV2(t, legacy.Elem(), test.want, refs)
		legacy = reflect.New(targetType)
		if err := database.Query(query, args...).ToStruct(legacy.Interface()); err != nil {
			t.Fatal(err)
		}
		assertMySQLTypeValuesV2(t, legacy.Elem(), test.want, refs)
	}
}

func assertMySQLTypeValuesV2(t *testing.T, result reflect.Value, want []any, refs []mysqlTypeReferenceV2) {
	t.Helper()
	values := []reflect.Value{result}
	if result.Kind() == reflect.Slice {
		if result.Len() != len(want) {
			t.Fatalf("row count = %d, want %d", result.Len(), len(want))
		}
		values = nil
		for i := 0; i < result.Len(); i++ {
			value := result.Index(i)
			if value.Kind() == reflect.Pointer {
				value = value.Elem()
			}
			values = append(values, value)
		}
	}
	for i, value := range values {
		field := value.FieldByName("Value")
		expected := want[i]
		if expected == nil {
			expected = reflect.Zero(field.Type()).Interface()
		}
		if !reflect.DeepEqual(field.Interface(), expected) {
			t.Fatalf("row %d %s value differs: got %.160v, want %.160v", i, field.Type(), field.Interface(), expected)
		}
		if pointer := value.FieldByName("Pointer"); pointer.IsValid() {
			if want[i] == nil {
				if !pointer.IsNil() {
					t.Fatalf("row %d SQL NULL became a non-nil pointer", i)
				}
			} else if pointer.IsNil() || !reflect.DeepEqual(pointer.Elem().Interface(), expected) {
				t.Fatalf("row %d pointer value differs", i)
			}
			if got := value.FieldByName("Scanner").Interface().(nativeValueScannerV2).Value; !reflect.DeepEqual(got, refs[i].value) {
				t.Fatalf("row %d Scanner value changed: got %T, want %T", i, got, refs[i].value)
			}
			if value.FieldByName("Text").String() != refs[i].text {
				t.Fatalf("row %d shared text differs", i)
			}
		}
	}
}

func TestMySQLV2NullableAndEmpty(t *testing.T) {
	for _, parseTime := range []bool{false, true} {
		t.Run(fmt.Sprintf("parseTime=%v", parseTime), func(t *testing.T) {
			database := openMySQLTypesV2(t, parseTime)
			for _, statement := range splitFixtureSQL(mysqlNullableFixtureSQL) {
				if _, err := database.DB().Exec(statement); err != nil {
					t.Fatal(err)
				}
			}
			type nullableModel struct {
				I sql.NullInt64
				U sql.Null[uint64]
				F sql.NullFloat64
				B sql.NullBool
				S sql.NullString
				D sql.NullTime
			}
			loc := time.Local
			if parseTime {
				loc = time.UTC
			}
			stamp := time.Date(2026, 11, 11, 12, 13, 14, 123456000, loc)
			want := []nullableModel{
				{I: sql.NullInt64{Int64: -7, Valid: true}, U: sql.Null[uint64]{V: 1<<64 - 1, Valid: true}, F: sql.NullFloat64{Float64: 1.25, Valid: true}, B: sql.NullBool{Bool: true, Valid: true}, S: sql.NullString{String: "text", Valid: true}, D: sql.NullTime{Time: stamp, Valid: true}},
				{I: sql.NullInt64{Valid: true}, U: sql.Null[uint64]{Valid: true}, F: sql.NullFloat64{Valid: true}, B: sql.NullBool{Valid: true}, S: sql.NullString{Valid: true}, D: sql.NullTime{Time: stamp.Truncate(time.Second).Add(time.Microsecond), Valid: true}},
				{},
			}
			for _, prepared := range []bool{false, true} {
				query := "SELECT i,u,f,b,s,d FROM mx_v2_nullable"
				var args []any
				if prepared {
					query += " WHERE seq >= ?"
					args = []any{0}
				}
				query += " ORDER BY seq"
				var got []nullableModel
				if err := database.QueryV2(query, args...).Struct(&got); err != nil || !reflect.DeepEqual(got, want) {
					t.Fatalf("nullable values (prepared=%v) = %#v, %v", prepared, got, err)
				}
				var legacy []nullableModel
				if err := database.Query(query, args...).ToStruct(&legacy); err != nil || !reflect.DeepEqual(legacy, want) {
					t.Fatalf("legacy nullable values (prepared=%v) = %#v, %v", prepared, legacy, err)
				}
			}
			var generic []struct{ D sql.Null[time.Time] }
			err := database.QueryV2("SELECT d FROM mx_v2_nullable ORDER BY seq").Struct(&generic)
			if parseTime {
				if err != nil || len(generic) != 3 || !generic[0].D.Valid || generic[0].D.V != stamp || generic[2].D.Valid {
					t.Fatalf("generic nullable time = %#v, %v", generic, err)
				}
			} else if err == nil || generic != nil {
				t.Fatalf("text time must follow sql.Null[time.Time].Scan conversion rules: %#v, %v", generic, err)
			}
			query := "SELECT i,u,f,b,s,d FROM mx_v2_nullable WHERE seq < 0"
			if row, err := database.QueryV2(query).RowMap(); err != nil || row == nil || len(row) != 0 {
				t.Fatalf("empty RowMap = %#v, %v", row, err)
			}
			if rows, err := database.QueryV2(query).RowsMap(); err != nil || rows == nil || len(rows) != 0 {
				t.Fatalf("empty RowsMap = %#v, %v", rows, err)
			}
			one := want[0]
			if err := database.QueryV2(query).Struct(&one); err != nil || !reflect.DeepEqual(one, want[0]) {
				t.Fatalf("empty single Struct = %#v, %v", one, err)
			}
			many := append([]nullableModel(nil), want...)
			if err := database.QueryV2(query).Struct(&many); err != nil || many == nil || len(many) != 0 {
				t.Fatalf("empty slice Struct = %#v, %v", many, err)
			}
			pointers := []*nullableModel{&one}
			if err := database.QueryV2(query).Struct(&pointers); err != nil || pointers == nil || len(pointers) != 0 {
				t.Fatalf("empty pointer slice Struct = %#v, %v", pointers, err)
			}
		})
	}
}

func TestMySQLV2ConversionErrors(t *testing.T) {
	database := openMySQLTypesV2(t, true)
	for _, test := range []struct {
		name, expression string
		initial          any
		check            func(error) bool
	}{
		{"int_overflow", "128", int8(7), func(err error) bool { return errors.Is(err, strconv.ErrRange) }},
		{"uint_negative", "-1", uint64(7), func(err error) bool { return errors.Is(err, strconv.ErrSyntax) }},
		{"bigint_overflow", "CAST(18446744073709551615 AS UNSIGNED)", int64(7), func(err error) bool { return errors.Is(err, strconv.ErrRange) }},
		{"fraction_to_int", "1.25", int64(7), func(err error) bool { return errors.Is(err, strconv.ErrSyntax) }},
		{"bit_to_bool", "b'1'", true, func(err error) bool { return errors.Is(err, strconv.ErrSyntax) }},
		{"json", "'{invalid'", mysqlJSONPayloadV2{ID: 7}, func(err error) bool { var target *json.SyntaxError; return errors.As(err, &target) }},
		{"time_to_datetime", "CAST('25:34:56' AS TIME)", time.Now(), func(err error) bool { var target *time.ParseError; return errors.As(err, &target) }},
		{"scanner", "1", nativeErrorScannerV2{}, func(err error) bool { return errors.Is(err, nativeScannerErrorV2) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			model := reflect.StructOf([]reflect.StructField{{Name: "Value", Type: reflect.TypeOf(test.initial)}})
			target := reflect.New(model)
			target.Elem().Field(0).Set(reflect.ValueOf(test.initial))
			result := database.QueryV2("SELECT " + test.expression + " AS value")
			err := result.Struct(target.Interface())
			if err == nil || !test.check(err) || !strings.Contains(err.Error(), "Value") || !reflect.DeepEqual(target.Elem().Field(0).Interface(), test.initial) || result.Err() == nil {
				t.Fatalf("conversion error or preserved target differs: %v", err)
			}
		})
	}
	initial := []struct{ Value int }{{Value: 99}}
	target := append([]struct{ Value int }(nil), initial...)
	err := database.QueryV2("SELECT '7' AS value UNION ALL SELECT 'bad'").Struct(&target)
	if !errors.Is(err, strconv.ErrSyntax) || !reflect.DeepEqual(target, initial) {
		t.Fatalf("later row error changed target: %#v, %v", target, err)
	}
	bad := database.QueryV2("SELECT FROM")
	var mysqlError *mysql.MySQLError
	if row, err := bad.RowMap(); row != nil || !errors.As(err, &mysqlError) || mysqlError.Number != 1064 || !errors.As(bad.Err(), &mysqlError) {
		t.Fatalf("query error was not preserved: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if rows, err := database.QueryContext(ctx, "SELECT 1").RowsMap(); rows != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel error = %v", err)
	}
	ctx, cancel = context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if rows, err := database.QueryContext(ctx, "SELECT SLEEP(1)").RowsMap(); rows != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("deadline error = %v", err)
	}
}
