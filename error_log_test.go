package mx_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/shesuyo/mx"
)

// 从包外调用，验证日志能定位到实际执行 SQL 的那一行。
func queryFailure(ctx context.Context, db *mx.DataBase, depth int) (string, error) {
	if depth > 0 {
		return queryFailure(ctx, db, depth-1)
	}
	_, file, line, _ := runtime.Caller(0)
	err := db.QueryContext(ctx, "SELECT 1").Err()
	return fmt.Sprintf("%s:%d", file, line+1), err
}

func TestSQLErrorCallers(t *testing.T) {
	// 使用包内测试注册的模拟驱动，查询会返回错误。
	db, err := mx.NewDataBase("dm://ok")
	if err != nil {
		t.Fatal(err)
	}
	defer db.DB().Close()

	var output bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&output)
	t.Cleanup(func() { log.SetOutput(previous) })

	location, err := queryFailure(t.Context(), db, 0)
	got := output.String()
	if err == nil || !strings.HasSuffix(got, "[MX ERROR] "+err.Error()+"\n"+location+" github.com/shesuyo/mx_test.queryFailure\nSELECT 1\n") {
		t.Fatalf("默认日志应只显示最近的包外调用位置，得到 %q", got)
	}

	output.Reset()
	_, err = queryFailure(mx.WithDebug(t.Context()), db, 48)
	got = output.String()
	if err == nil || !strings.Contains(got, location) || !strings.Contains(got, "mx_test.TestSQLErrorCallers") ||
		strings.Contains(got, "github.com/shesuyo/mx.") || strings.Contains(got, "goroutine ") {
		t.Fatalf("调试日志应保留深层调用链并跳过 mx 内部，得到 %q", got)
	}

	output.Reset()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = queryFailure(ctx, db, 0)
	if !errors.Is(err, context.Canceled) || !strings.HasSuffix(output.String(), "[MX ERROR] context canceled\nSELECT 1\n") {
		t.Fatalf("主动取消时应省略调用链，得到 %q", output.String())
	}

	output.Reset()
	ctx, cancel = context.WithDeadline(t.Context(), time.Time{})
	defer cancel()
	_, err = queryFailure(ctx, db, 0)
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(output.String(), location) {
		t.Fatalf("超时应保留调用位置，得到 %q", output.String())
	}
}

func TestDebugLocation(t *testing.T) {
	db, err := mx.NewDataBase("dm://ok")
	if err != nil {
		t.Fatal(err)
	}
	defer db.DB().Close()

	var output bytes.Buffer
	ctx := mx.WithDebugWriter(t.Context(), &output)
	location, err := queryFailure(ctx, db, 0)
	if err == nil {
		t.Fatal("模拟驱动应返回错误")
	}
	got := output.String()
	if !strings.HasPrefix(got, "[MX][QUERY][") || !strings.HasSuffix(got, "]["+location+"] [ERROR] "+err.Error()+"\nSELECT 1\n") {
		t.Fatalf("调试输出应包含调用行和错误，得到 %q", got)
	}
}
