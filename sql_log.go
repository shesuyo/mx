package mx

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"slices"
	"strconv"
	"strings"
	"time"
)

type debugContextKey struct{}

type sqlDebug struct {
	enabled bool
	writer  *log.Logger
}

func debugFrom(ctx context.Context) sqlDebug {
	debug, _ := ctx.Value(debugContextKey{}).(sqlDebug)
	return debug
}

// WithDebug 开启请求级 SQL 调试。
func WithDebug(ctx context.Context) context.Context {
	if debugFrom(ctx).enabled {
		return ctx
	}
	return context.WithValue(ctx, debugContextKey{}, sqlDebug{enabled: true})
}

// WithDebugWriter 开启调试并指定输出位置。传 nil 恢复标准输出。
func WithDebugWriter(ctx context.Context, w io.Writer) context.Context {
	debug := sqlDebug{enabled: true}
	if w != nil {
		debug.writer = log.New(w, "", 0)
	}
	return context.WithValue(ctx, debugContextKey{}, debug)
}

// Debug 返回开启 SQL 调试的数据库副本，保留原上下文和连接池。
func (db *DataBase) Debug() *DataBase {
	return db.WithContext(WithDebug(db.requestContext()))
}

// Debug 返回开启 SQL 调试的表副本，保留原上下文和查询条件。
func (t *Table) Debug() *Table {
	return t.WithContext(WithDebug(t.requestContext()))
}

func (d sqlDebug) println(args ...any) {
	if d.writer != nil {
		d.writer.Println(args...)
		return
	}
	mxlog(args...)
}

// Log 在当前请求开启 SQL 调试时打印消息。
func (db *DataBase) Log(args ...any) {
	if debug := debugFrom(db.requestContext()); debug.enabled {
		debug.println(args...)
	}
}

// LogSQL 只输出 SQL 预览，不执行 SQL。
func (db *DataBase) LogSQL(query string, args ...any) {
	if debug := debugFrom(db.requestContext()); debug.enabled {
		debug.println(db.newSQLPreview(query, args).String())
	}
}

func (db *DataBase) sqlStart(debug sqlDebug, p *sqlPreview) time.Time {
	if !debug.enabled && db.log == nil {
		return time.Time{}
	}
	if debug.enabled {
		// 在计时前保存预览，避免执行期间参数变化影响输出。
		_ = p.String()
	}
	return time.Now()
}

func sqlElapsed(start time.Time) time.Duration {
	if start.IsZero() {
		return 0
	}
	return time.Since(start)
}

func (db *DataBase) logSQLResult(debug sqlDebug, duration time.Duration, p *sqlPreview, way LogSqlWay, err error, affected *int64) *queryDebug {
	opts := db.logOptions
	record := db.log != nil && (err != nil || (!opts.ErrorsOnly && duration >= opts.SlowThreshold))
	if !record && !debug.enabled && err == nil {
		return nil
	}

	errorLocation := err != nil && !errors.Is(err, context.Canceled)
	fullStack := (record && !opts.SkipCallers) || (errorLocation && debug.enabled)
	var callers LogSqlCallers
	if fullStack || errorLocation || debug.enabled {
		callers = getCallers(!fullStack)
	}
	var pending *queryDebug
	if debug.enabled {
		var caller LogSqlCaller
		if len(callers) > 0 {
			caller = callers[0]
		}
		if way == QueryWay && err == nil {
			pending = &queryDebug{output: debug, duration: duration, caller: caller, preview: p.String()}
		} else {
			stats := ""
			if affected != nil {
				stats = fmt.Sprintf("[%d affected]", *affected)
			}
			debug.printResult(way, duration, caller, p.String(), stats, err)
		}
	}
	if err != nil {
		locations := callers
		if !errorLocation {
			locations = nil
		} else if !debug.enabled && len(locations) > 1 {
			locations = locations[:1]
		}
		logSQLError(err, p.String(), locations)
	}
	if !record {
		return pending
	}
	data := LogSqlData{Duration: duration, Err: err, Way: way, Query: p.query}
	if !opts.SkipPreview {
		data.Sql = p.String()
	}
	if !opts.SkipArgs {
		data.Args = slices.Clone(p.args)
	}
	if !opts.SkipCallers {
		data.Callers = callers
	}
	if err != nil {
		db.log.ErrSql(data)
	}
	db.log.LogSql(data)
	return pending
}

func logSQLError(err error, preview string, callers LogSqlCallers) {
	var stack strings.Builder
	for _, caller := range callers {
		fmt.Fprintf(&stack, "\n%s:%d %s", caller.File, caller.Line, caller.Function)
	}
	log.Printf("[MX ERROR] %v%s\n%s", err, stack.String(), preview)
}

// queryDebug 只随开启调试的成功查询传递，不保存结果数据。
type queryDebug struct {
	output   sqlDebug
	duration time.Duration
	caller   LogSqlCaller
	preview  string
	start    time.Time
	rows     int
	err      error
}

// 旧版 Find、ToStruct 等会嵌套调用读取方法，由最外层负责计时和输出。
func (q *queryDebug) begin() *queryDebug {
	if q == nil || !q.output.enabled || !q.start.IsZero() {
		return nil
	}
	q.start = time.Now()
	return q
}

// 旧版部分方法遇到错误仍返回空结果，单独保留首次错误用于调试。
func (q *queryDebug) note(err error) {
	if q != nil && q.err == nil && q.output.enabled {
		q.err = err
	}
}

func (q *queryDebug) finish(err error) {
	if q == nil || !q.output.enabled {
		return
	}
	q.note(err)
	stats := "[unread]"
	if !q.start.IsZero() {
		unit := "rows"
		if q.rows == 1 {
			unit = "row"
		}
		stats = fmt.Sprintf("[read %s][%d %s]", time.Since(q.start), q.rows, unit)
	}
	if q.err != nil {
		var number *strconv.NumError
		if errors.As(q.err, &number) {
			message := strings.ReplaceAll(q.err.Error(), number.Error(), number.Func+": "+number.Err.Error())
			q.err = errors.New(message)
		}
	}
	q.output.printResult(QueryWay, q.duration, q.caller, q.preview, stats, q.err)
	*q = queryDebug{}
}

func (d sqlDebug) printResult(way LogSqlWay, duration time.Duration, caller LogSqlCaller, preview, stats string, err error) {
	op := "QUERY"
	if way == ExecWay {
		op = "EXEC"
	}
	var header strings.Builder
	fmt.Fprintf(&header, "[MX][%s][%s]%s", op, duration, stats)
	if caller.File != "" {
		fmt.Fprintf(&header, "[%s:%d]", caller.File, caller.Line)
	}
	if err != nil {
		message := strings.ReplaceAll(err.Error(), "\r", "\\r")
		header.WriteString(" [ERROR] ")
		header.WriteString(strings.ReplaceAll(message, "\n", "\\n"))
	}
	d.println(header.String() + "\n" + preview)
}
