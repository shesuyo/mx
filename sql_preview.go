package mx

import (
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"math"
	"reflect"
	"strconv"
	"strings"
	"time"
)

// sqlPreview 只在一次执行中使用，第一次需要展示时才展开参数。
type sqlPreview struct {
	query string
	args  []any
	text  string
	ready bool
}

func (db *DataBase) newSQLPreview(query string, args []any) *sqlPreview {
	p := &sqlPreview{query: query, args: args}
	if db.Driver == "postgres" || db.Driver == "sqlserver" {
		// 这两个驱动使用原生占位符，SQL 中的问号可能是运算符。
		p.text, p.ready = query, true
	}
	return p
}

func (p *sqlPreview) String() string {
	if !p.ready {
		p.text = GetFullSQL(p.query, p.args...)
		p.ready = true
	}
	return p.text
}

// GetFullSQL 生成使用 MySQL 问号占位符的日志预览，实际执行仍应使用参数绑定。
func GetFullSQL(query string, args ...any) string {
	if len(args) == 0 {
		return query
	}
	var b strings.Builder
	var quote byte
	start, n := 0, 0
scan:
	for i := 0; i < len(query) && n < len(args); i++ {
		c := query[i]
		if quote != 0 {
			switch {
			case c == '\\' && quote != '`':
				i++ // 字符串中的反斜杠转义下一个字符
			case c == quote:
				if i+1 < len(query) && query[i+1] == quote {
					i++ // 成对的引号或反引号表示一个字面字符
				} else {
					quote = 0
				}
			}
			continue
		}
		switch c {
		case '\'', '"', '`':
			quote = c
		case '-':
			// MySQL 的双减号后须有空白、控制字符或语句结束。
			if i+1 == len(query) || query[i+1] != '-' ||
				(i+2 < len(query) && query[i+2] > ' ' && query[i+2] != 0x7f) {
				continue
			}
			fallthrough
		case '#':
			if end := strings.IndexAny(query[i:], "\r\n"); end >= 0 {
				i += end
			} else {
				break scan
			}
		case '/':
			if i+1 < len(query) && query[i+1] == '*' {
				if end := strings.Index(query[i+2:], "*/"); end >= 0 {
					i += end + 3
				} else {
					break scan
				}
			}
		case '?':
			if n == 0 {
				// 给参数文本留少量空间，避免短 SQL 刚写入第一个值就扩容。
				b.Grow(len(query) + 3*min(len(args), len(query)))
			}
			b.WriteString(query[start:i])
			writeSQLValue(&b, args[n])
			n++
			start = i + 1
		}
	}
	if n == 0 {
		return query
	}
	b.WriteString(query[start:])
	return b.String()
}

var sqlStringEscapes = strings.NewReplacer("\\", "\\\\", "'", "''", "\x00", "\\0", "\n", "\\n", "\r", "\\r", "\x1a", "\\Z")

func writeSQLString(b *strings.Builder, s string) {
	b.WriteByte('\'')
	b.WriteString(sqlStringEscapes.Replace(s))
	b.WriteByte('\'')
}

func writeSQLValue(b *strings.Builder, arg any) {
	if named, ok := arg.(sql.NamedArg); ok {
		arg = named.Value
	}
	v := reflect.ValueOf(arg)
	if v.Kind() == reflect.Pointer && !v.IsNil() {
		if _, ok := arg.(driver.Valuer); ok {
			b.WriteByte('?')
			return
		}
		arg = v.Elem().Interface()
		v = reflect.ValueOf(arg)
	}
	switch value := arg.(type) {
	case driver.Valuer:
		// Value 可能有副作用，交给驱动调用，日志保留占位符。
		b.WriteByte('?')
		return
	case time.Time:
		if value.IsZero() {
			b.WriteString("'0000-00-00'")
		} else {
			writeSQLString(b, value.Format("2006-01-02 15:04:05.999999999"))
		}
		return
	case json.RawMessage:
		if value == nil {
			b.WriteString("NULL")
		} else {
			writeSQLString(b, string(value))
		}
		return
	}
	var buf [32]byte
	switch v.Kind() {
	case reflect.Invalid:
		b.WriteString("NULL")
	case reflect.Bool:
		if v.Bool() {
			b.WriteByte('1')
		} else {
			b.WriteByte('0')
		}
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		b.Write(strconv.AppendInt(buf[:0], v.Int(), 10))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		b.Write(strconv.AppendUint(buf[:0], v.Uint(), 10))
	case reflect.Float32, reflect.Float64:
		if f := v.Float(); !math.IsNaN(f) && !math.IsInf(f, 0) {
			b.Write(strconv.AppendFloat(buf[:0], f, 'g', -1, v.Type().Bits()))
		} else {
			b.WriteByte('?')
		}
	case reflect.String:
		writeSQLString(b, v.String())
	case reflect.Slice:
		if v.Type().Elem().Kind() != reflect.Uint8 {
			b.WriteByte('?')
		} else if v.IsNil() {
			b.WriteString("NULL")
		} else {
			b.WriteString("X'")
			b.WriteString(hex.EncodeToString(v.Bytes()))
			b.WriteByte('\'')
		}
	default:
		if v.Kind() == reflect.Pointer && v.IsNil() {
			b.WriteString("NULL")
		} else {
			b.WriteByte('?')
		}
	}
}
