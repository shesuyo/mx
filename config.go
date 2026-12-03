package mx

import (
	"time"
)

// config var
var (
	DefaultMaxIdleConns = 10
	DefaultMaxOpenConns = 10

	DefaultConfig = Config{
		MaxIdleConns: DefaultMaxIdleConns,
		MaxOpenConns: DefaultMaxOpenConns,
		Timeout:      2 * time.Second,
	}
)

// Config 用于创建连接的配置配置
type Config struct {
	DataSourceName          string
	MaxIdleConns            int
	MaxOpenConns            int
	Log                     Logger
	Timeout                 time.Duration
	IgnoreNoDatabaseWarning bool // MySQL连接未选择数据库时，不打印WARNING。
}

type Logger interface {
	LogSql(LogSqlData)
	ErrSql(LogSqlData)
}

type LogSqlData struct {
	Sql      string        `json:"sql"`      // 展开参数后的 SQL 预览
	Duration time.Duration `json:"duration"` // database/sql 调用耗时，包含等待连接，不含后续读行和 mx 日志处理
	Callers  LogSqlCallers `json:"callers"`
	Way      LogSqlWay     `json:"way"` // Query Exec
	Err      error         `json:"err"`
	Query    string        `json:"query"` // 实际传给驱动的 SQL 模板
	Args     []any         `json:"-"`     // 绑定参数的浅拷贝，不随日志自动序列化
}

type LogSqlWay int

var (
	QueryWay LogSqlWay = 1
	ExecWay  LogSqlWay = 2
)

type LogSqlCaller struct {
	Function string `json:"function"`
	File     string `json:"file"`
	Line     int    `json:"line"`
}

type LogSqlCallers []LogSqlCaller

func (config *Config) parse() {
	if config.MaxIdleConns == 0 {
		config.MaxIdleConns = DefaultConfig.MaxIdleConns
	}
	if config.MaxOpenConns == 0 {
		config.MaxOpenConns = DefaultConfig.MaxOpenConns
	}
	if config.Timeout == 0 {
		config.Timeout = DefaultConfig.Timeout
	}
}
