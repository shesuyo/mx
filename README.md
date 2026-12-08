# mx

`mx` 是一个轻量级、SQL 优先的 Go ORM。它主要面向 MySQL，提供表级链式查询、map CRUD、结构体映射、查询结果转换和常用结果集处理能力。

简单查询可以使用链式 API，复杂查询也可以直接写 SQL。需要多条操作一起提交时，使用 `db.Transaction` 或 `db.TransactionContext`。

## 特性

- 基于 `database/sql`，默认使用 `github.com/go-sql-driver/mysql`
- 表级链式查询：`Where`、`In`、`MustIn`、`Joins`、`Fields`、`Group`、`Having`、`OrderBy`、`Limit`、`Page`
- map CRUD：`Create`、`Creates`、`Update`、`Delete`、`Read`、`Reads`、`CreateOrUpdate`、`Upsert`
- 回调事务支持在同一连接上混用表操作和原始 SQL
- 结构体 CRUD：`Create`、`Update`、`Delete`、`Save`、`Struct`
- 查询结果支持 `RowsMap`、`RowMap`、`RowsMapInterface`、`RowsMapNull`、结构体扫描
- 支持 `BeforeCreate`、`AfterCreate`、`BeforeUpdate`、`AfterUpdate`、`BeforeDelete`、`AfterDelete`、`AfterFind` 钩子
- 自动读取 MySQL `information_schema.COLUMNS`，用于字段识别、结构体映射和自动 JOIN

## 安装

```bash
go get github.com/shesuyo/mx
```

## 快速开始

```go
package main

import (
	"fmt"
	"log"
	"time"

	"github.com/shesuyo/mx"
)

func main() {
	db, err := mx.NewDataBase("user:password@tcp(127.0.0.1:3306)/demo?charset=utf8mb4&parseTime=true", mx.Config{
		MaxIdleConns: 10,
		MaxOpenConns: 50,
		Timeout:      3 * time.Second,
	})
	if err != nil {
		log.Fatal(err)
	}

	users := db.Table("user").
		Fields("id", "name", "age").
		Where("age > ?", 18).
		OrderBy("id", true).
		Limit(10).
		RowsMap()

	fmt.Println(users)
}
```

MySQL 驱动支持 `tinyInt1IsBool` 时，`NewDataBase` 默认补充 `tinyInt1IsBool=false`，保持 `TINYINT(1)` 的数值行为；旧驱动不自动添加该参数。DSN 中显式设置的值优先。

直接查询也可以使用原生 SQL。

```go
rows := db.Query(
	"SELECT id, name FROM user WHERE age > ? ORDER BY id DESC LIMIT ?",
	18,
	10,
).RowsMap()
```

### 调试单条 SQL

临时排查时可以直接调用 `db.Debug()` 或 `table.Debug()`。两者都返回开启调试的副本，保留已有上下文和输出位置。表副本还会保留已有的查询条件。原对象不受影响。

```go
user, err := db.Debug().QueryV2("SELECT name FROM user WHERE id = ?", 7).RowMap()
orders, err := db.Table("orders").Where("uid = ?", 7).Debug().RowsMapE()
```

每条 SQL 默认向标准输出写入一条调试记录。第一行汇总操作、耗时、行数和最近一处 mx 包外的调用位置，下一行是 SQL 预览。

```text
[MX][QUERY][2.36ms][read 0.03ms][1 row][/app/order.go:128]
SELECT name FROM user WHERE id = 7
[MX][EXEC][1.25ms][2 affected][/app/order.go:135]
UPDATE orders SET status = 2 WHERE uid = 7
```


### 按 HTTP 请求调试 SQL

要跟踪一次请求中的多条 SQL，调用一次 `mx.WithDebug(r.Context())`，将返回的上下文传给 mx。输出格式与 `Debug()` 相同。

```go
func loadUserOrders(r *http.Request, db *mx.DataBase, uid int) (mx.RowMap, mx.RowsMap, error) {
	reqDB := db.WithContext(mx.WithDebug(r.Context()))
	user, err := reqDB.Table("user").WhereID(uid).RowMapE()
	if err != nil {
		return nil, nil, err
	}
	orders, err := reqDB.Table("orders").Where("uid = ?", uid).RowsMapE()
	return user, orders, err
}
```

已取得 `ctx := mx.WithDebug(r.Context())` 时，可按调用方式传递。

| 调用场景 | 用法 |
| --- | --- |
| 原生 SQL | `db.QueryContext(ctx, query, args...).RowMap()` 或 `db.ExecContext(ctx, query, args...).Err()` |
| 已有的表变量 | `orders.Where("uid = ?", uid).RowsMapContext(ctx)` |
| 无 ctx 参数的 CRUD | `users.WithContext(ctx).Update(row)` |
| 事务 | `db.TransactionContext(ctx, fn)`，回调中的 `tx.Query`、`tx.Exec` 和 `table.WithTx(tx)` 继承同一个上下文 |

- `db.WithContext(ctx)` 和 `table.WithContext(ctx)` 返回仅供当前请求使用的副本，保留连接池、字段缓存和已有查询条件。可在副本上继续使用 `RowsMap`、`Create`、`Update` 等方法。不要把请求副本赋回包级变量。
- 显式传给 `QueryContext`、`ExecContext`、`StructContext` 等方法的上下文优先。跨函数时继续传递该上下文或副本。中间件可以将 `r.WithContext(mx.WithDebug(r.Context()))` 交给下游。未绑定的旧方法和绕过 mx 的 `db.DB()` 调用不会自动参与请求调试。
- 从旧版本迁移时，将 `db.Debug(true)` 改为使用 `db.Debug()` 返回的副本。`DebugSwitch` 和 `DebugClose` 已移除。原来只读取纯 SQL 的日志处理代码需要适配新的记录格式。旧的 `WithDebugDetails` 已弃用，可直接替换为 `WithDebug`。
- SQL 执行失败时，标准日志会记录错误、最近一处 mx 包外的调用位置和 SQL 预览。开启 `WithDebug` 后会列出当前协程的包外调用链。请求主动取消（`context.Canceled`）时省略调用位置，超时仍保留。

### 单独收集一个请求的调试输出

```go
var buf bytes.Buffer
ctx := mx.WithDebugWriter(r.Context(), &buf)
reqDB := db.WithContext(ctx)
reqDB.Log("查询用户")
user, err := reqDB.Table("user").WhereID(7).RowMapE()
trace := buf.String()
```

- `WithDebugWriter` 自身会开启调试，传入 `nil` 恢复标准输出。派生上下文继承设置，重新绑定只影响新的上下文。
- 同一次绑定会串行写入每条调试记录。多个协程共用该上下文时，可以写入同一个 `bytes.Buffer`，等所有写入完成后再读取。多个独立绑定共用同一 Writer 时，调用方负责并发安全。mx 不关闭 Writer，写入失败不会改变 SQL 的返回值。
- `Log`、`LogSQL` 和 `Explain(true)` 的附加调试信息也写入该 Writer。标准错误日志和自定义 Logger 仍独立输出。SQL 预览和错误文本可能包含敏感信息。

### 按需采集 Logger 信息

`Config.Log` 独立于请求调试。默认在数据库调用返回时调用 `LogSql`，执行失败时先调用 `ErrSql`。后续读行和转换错误不会再次触发回调。已有 Logger 无需修改。可以通过 `Config.LogOptions` 减少采集工作。

```go
db, err := mx.NewDataBase(dsn, mx.Config{
    Log: logger,
    LogOptions: mx.LogOptions{
        SlowThreshold: 200 * time.Millisecond,
        SkipPreview:   true,
        SkipArgs:      true,
        SkipCallers:   true,
    },
})
```

这个配置只记录执行失败或耗时达到 200 毫秒的 SQL。回调仍能读取 `Query`、`Way`、`Duration` 和 `Err`。

| 配置 | 行为 |
| --- | --- |
| `SlowThreshold` | 大于零时过滤低于阈值的成功调用，保留所有错误 |
| `ErrorsOnly` | 只记录失败调用，优先于 `SlowThreshold` |
| `SkipPreview` | 跳过 Logger 的 SQL 展开，`Sql` 为空字符串，原始模板在 `Query` |
| `SkipArgs` | 跳过参数切片的浅拷贝，`Args` 为 `nil` |
| `SkipCallers` | 跳过 Logger 的调用链采集，`Callers` 为 `nil` |

过滤发生在为 Logger 展开 SQL、复制参数和采集调用链之前。请求调试或标准错误日志需要这些信息时仍会单独使用，同一次执行共用 SQL 预览和调用位置。

## 查询构造器

基础查询：

```go
rows := db.Table("user").
	Fields("id", "name", "age").
	Where("age >= ?", 18).
	WhereLike("name", "alice").
	OrderBy("created_at", true).
	Page(20, 1).
	RowsMap()
```

常用条件：

```go
t := db.Table("order")

rows := t.
	WhereNotEmpty("status = ?", status).
	WhereTime("created_at", mx.Time{Sday: "2026-01-01", Eday: "2026-01-31"}).
	In("user_id", 1, 2, 3).
	RowsMap()
```

多个 `Where`、`In`、`MustIn`、`NotIn` 等条件组合时，mx 给每个条件加括号，再用 `AND` 连接。

```go
// WHERE (name = ? OR phone = ?) AND (cid IN (?,?))
rows := db.Table("user").
	Where("name = ? OR phone = ?", key, key).
	In("cid", 7, 9).
	RowsMap()
```



`In` 和 `MustIn` 的区别很重要：

```go
// ids 为空时，In 不追加任何条件，可能查出更多数据。
rows := db.Table("user").In("id", ids).RowsMap()

// ids 为空时，MustIn 直接返回空结果，不执行查询。
rows = db.Table("user").MustIn("id", ids).RowsMap()
```

JOIN：

```go
rows := db.Table("user").
	Joins("weapon").
	Fields("user.id", "user.name", "weapon.name AS weapon_name").
	RowsMap()
```

如果自动 JOIN 规则不满足，可以传入明确条件：

```go
rows := db.Table("user").
	Joins("weapon", "weapon.owner_id = user.id").
	Fields("user.id", "weapon.name AS weapon_name").
	RowsMap()
```

聚合：

```go
rows := db.Table("user").
	Fields("age", "COUNT(*) AS total").
	Group("age").
	Having("COUNT(*) > ?", 1).
	RowsMap()
```

查看生成的 SQL：

```go
query, args := db.Table("user").
	Fields("id", "name").
	Where("age > ?", 18).
	Limit(10).
	Parse()
```

## map CRUD

创建：

```go
id, err := db.Table("user").Create(map[string]any{
	"name": "alice",
	"age":  20,
})
```

批量创建：

```go
affected, err := db.Table("user").Creates([]map[string]any{
	{"name": "alice", "age": 20},
	{"name": "bob", "age": 21},
})
```

更新：

```go
affected, err := db.Table("user").Update(map[string]any{
	"id":   id,
	"name": "Alice",
})
```

自增表达式：

```go
affected, err := db.Table("counter").Update(map[string]any{
	"id":  1,
	"num": mx.ExprIncrNum(3),
})
```

删除：

```go
affected, err := db.Table("user").Delete(map[string]any{"id": id})
```

唯一字段检查：

```go
id, err := db.Table("user").Create(map[string]any{
	"email": "alice@example.com",
	"name":  "alice",
}, "email")
if err == mx.ErrInsertRepeat {
	// email 已存在
}
```

创建或更新：

```go
err := db.Table("user").CreateOrUpdate(map[string]any{
	"email": "alice@example.com",
	"name":  "Alice",
}, "email")
```

指定查重字段后，`Create` 和 `CreateOrUpdate` 只有在确认没有匹配记录时才插入。查重查询或结果读取失败时，直接返回错误，不执行插入或更新。已有匹配记录时，`Create` 返回 `ErrInsertRepeat`，`CreateOrUpdate` 更新其余字段。

查重和写入分两步执行。需要保证并发写入时数据唯一，请在数据库中建立对应的唯一索引。

### 按 MySQL 唯一键写入

`Table.Upsert(row, updateFields...)` 用一条 `INSERT ... ON DUPLICATE KEY UPDATE` 插入 `row`。主键或任一唯一索引发生冲突时，仅用本次 `row` 的值覆盖指定列。比如订阅表以 `(appid, openid, template_id)` 为联合唯一键，重复上报时只覆盖 `times`，传 `0` 可以清零。

```go
err := db.Table("mp_subscribe").Upsert(map[string]any{
	"appid":       appid,
	"openid":      openid,
	"template_id": templateID,
	"times":       times,
}, "times")
```

`row` 至少包含一列。更新列至少指定一个，列名须与 `row` 的键一致且不能重复。`id` 可传作插入值，列入更新字段会返回参数错误。带 `Where` 等筛选条件或空 `MustIn` 的调用也会返回参数错误，可用 `errors.Is(err, mx.ErrArgs)` 判断。

`Table.UpsertContext(ctx, row, updateFields...)` 支持取消和超时。新增、覆盖和重复写入同值均返回 `nil`，驱动及上下文错误原样返回。命中已有行时沿用该行的 ID，InnoDB 分配的自增序号可能跳号。

## 事务

`db.Transaction(fn)` 和 `db.TransactionContext(ctx, fn)` 使用驱动默认的隔离级别。开启失败时不执行回调。回调返回 `nil` 时提交，提交错误会返回给调用方。回调返回错误时回滚并返回原错误，发生 panic 时回滚后继续抛出。`TransactionContext` 中的所有事务操作沿用传入的 `ctx`。

```go
users := db.Table("user")
err := db.TransactionContext(ctx, func(tx *mx.Tx) error {
	id, err := users.WithTx(tx).Create(map[string]any{
		"name": "张三",
	})
	if err != nil {
		return err
	}
	return tx.Exec("INSERT INTO weapon (user_id, name, lv) VALUES (?, ?, ?)", id, "木剑", "1").Err()
})
```

`tq := q.WithTx(tx)` 返回独立的 `*mx.TxTable`，保留 `q` 的已有条件。普通 `Table` 不持有事务。在回调里直接调用 `q.Create(...)` 仍走连接池，写入成功后不会随该事务回滚。需要一起提交的写入应调用 `tq.Create(...)` 或 `tx.Exec(...)`。表必须和事务来自同一个连接池，混用时读写方法会返回可用 `errors.Is(err, mx.ErrArgs)` 判断的错误。回调结束后不要继续使用 `tx` 或 `tq`。

绑定后可以继续调用 `Where`、`WhereID`、`Fields`、`In`、`MustIn`、`NotIn`、`Joins`、`Group`、`Having`、`OrderBy`、`Limit`、`Offset` 和 `Page`。其他筛选方法可以先在原表上调用，例如 `users.WhereDay("ctime", day).WithTx(tx).RowsMap()`。

| 事务操作 | 用法 |
| --- | --- |
| 读表 | `tq.RowMap()`、`tq.RowsMap()` 直接返回结果和错误，无记录时返回空映射或空切片。`tq.Struct(&dst)` 返回错误 |
| 插入 | `tq.Create(row, checks...)` 返回新记录 ID 和错误。查重失败会直接返回错误。`tq.Creates(rows)` 返回批量插入的影响行数和错误 |
| 更新和删除 | `tq.Update(row, keys...)` 默认按 row 中的 id 更新。`tq.Delete(conditions)` 按传入的条件删除。两者都返回影响行数和错误，链式 Where 不参与写入条件 |
| MySQL 唯一键写入 | `tq.Upsert(row, updateFields...)` 返回错误，沿用普通表的列校验和唯一键冲突处理规则 |
| 原始 SQL | `tx.Query(sql, args...)` 的结果可用 `RowMap()`、`RowsMap()` 或 `Struct(&dst)` 读取。`tx.Exec(sql, args...)` 的结果可用 `Err()`、`RowsAffected()` 或 `LastInsertId()` 读取 |

在回调里检查并返回需要回滚的错误。原始查询的结果应在回调内读取，不再读取时调用 `Close()`。事务外的 `q.RowMap()`、`q.RowMapE()`、`db.Query` 和 `db.Exec` 保持原有行为。

## 结构体映射

默认表名和字段名会按 Go 名称转换为 snake_case：

```go
type UserProfile struct {
	ID     int    `json:"id"`
	UserID int    `json:"user_id"`
	Name   string `json:"name"`
}

// 默认表名：user_profile
// 默认字段：id, user_id, name
```

自定义表名：

```go
func (UserProfile) DBName() string {
	return "member_profile"
}
```

字段标签：

```go
type User struct {
	ID       int    `json:"id"`
	Name     string `mx:"nickname"`
	Password string `mx:"-"`
}
```

- `mx:"column_name"` 指定数据库字段名
- `mx:"-"` 忽略字段
- 未设置 `mx` 时，扫描路径会优先使用 `json` 标签，再回退到字段名的 snake_case

结构体 CRUD：

```go
u := User{Name: "alice"}

id, err := db.Create(&u)
if err != nil {
	return err
}

u.Name = "Alice"
err = db.Update(&u)

_, err = db.Delete(&u)
```

保存：

```go
rsp, err := db.Table("user").Save(&u, mx.OmitFields{"temporary_field"})
```

`Save` 会根据结构体的 `ID` 是否为 0 自动选择创建或更新。

查询到结构体：

```go
var users []User
err := db.Table("user").
	Where("age > ?", 18).
	Struct(&users)

var one User
err = db.Table("user").
	WhereID(1).
	Limit(1).
	Struct(&one)
```

## 钩子

结构体可以实现这些方法：

```go
func (u *User) BeforeCreate() error { return nil }
func (u *User) AfterCreate() error  { return nil }
func (u *User) BeforeUpdate() error { return nil }
func (u *User) AfterUpdate() error  { return nil }
func (u *User) BeforeDelete() error { return nil }
func (u *User) AfterDelete() error  { return nil }
func (u *User) AfterFind() error    { return nil }
```

不同调用路径对钩子错误的处理略有差异。业务逻辑依赖钩子错误时，建议补充测试锁定行为。

## SQL 执行

`DataBase.ExecContext(ctx, query, args...)` 和 `Table.ExecContext(ctx, query, args...)` 将调用方上下文传到底层执行，返回 `*SQLResult`。传入非 nil 的 `context.Context`，由调用方控制取消和超时。旧 `Exec` 使用副本绑定的上下文，未绑定时使用 `context.Background()`。

```go
// 只检查 SQL 是否执行成功。
err := db.ExecContext(ctx, "UPDATE user SET name = ? WHERE id = ?", "张三", 1).Err()

// 获取受影响行数或自增 ID，同时检查错误。
affected, err := db.Table("user").ExecContext(ctx, "UPDATE user SET age = ? WHERE id = ?", 18, 1).RowsAffected()
id, err := db.ExecContext(ctx, "INSERT INTO user (name) VALUES (?)", "张三").LastInsertId()
```

`SQLResult.Err()` 只返回 SQL 执行阶段的错误，执行成功时返回 `nil`；`LastInsertId()` 和 `RowsAffected()` 同样返回执行错误，获取结果时产生的额外错误仍由各自方法返回。上下文取消、超时及驱动错误保留原错误，可使用 `errors.Is` 判断。现有 `Create` / `Update` / `Delete` 等方法继续使用无上下文的 `Exec`。

## 查询结果处理

`RowsMap` / `RowMap` 默认把数据库值转成字符串：

```go
row := db.Table("user").WhereID(1).RowMap()
name := row["name"]
age := row.Int("age")

rows := db.Table("user").RowsMap()
ids := rows.PluckInt("id")
byID := rows.MapIndexInt("id")
byStatus := rows.MapIndexs("status")
```

常用方法：

```go
row.HaveRecord()
row.NotFound()
row.Int("id")
row.Float64("amount")
row.Bool("enabled")
row.Unmarshal("json_field", &dst)

rows.First()
rows.Len()
rows.Sum("amount")
rows.Filter("status", "ok")
rows.FilterIn("id", []string{"1", "2"})
rows.Unique("user_id")
rows.SortInt("id", true)
```

需要保留 SQL `NULL` 时使用：

```go
rows := db.Table("user").RowsMapNull()
```

需要更低分配的结果时使用：

```go
cols, data := db.Table("user").Fields("id", "name").DoubleSlice()
_ = cols
_ = data
```

`TripleByte` 仅为兼容旧版结构体映射路径保留，不再推荐业务代码直接使用。低分配读取优先使用 `DoubleSlice`，结构体读取使用 `Struct`。

### V2 查询结果

`SQLRowsV2` 是独立的结果读取器。旧 `Query()` 继续返回 `*SQLRows`，旧的 Map、结构体读取接口保持原有行为；`QueryV2()` 和 `QueryContext()` 返回 `*SQLRowsV2`，查询错误和读取错误统一通过消费方法返回。

```go
// 原始 SQL：不带上下文时使用 QueryV2。
row, err := db.QueryV2("SELECT id, name FROM user WHERE id = ?", 1).RowMap()

// 请求查询：将调用方上下文直接传到底层数据库。
rows, err := db.QueryContext(ctx, "SELECT id, name FROM user WHERE age > ?", 18).RowsMap()

// 结构体：单条传结构体指针，多条传切片指针。
var user User
err = db.QueryContext(ctx, "SELECT * FROM user WHERE id = ?", 1).Struct(&user)
var users []User
err = db.QueryV2("SELECT * FROM user").Struct(&users)

// 链式查询：E 和 Context 入口使用 V2 扫描器。
row, err = db.Table("user").WhereID(1).RowMapE()
rows, err = db.Table("user").Where("age > ?", 18).RowsMapE()
row, err = db.Table("user").WhereID(1).RowMapContext(ctx)
rows, err = db.Table("user").Where("age > ?", 18).RowsMapContext(ctx)
err = db.Table("user").Where("age > ?", 18).StructContext(ctx, &users)
```

新增公开方法如下，共 14 个：

| 类型 | 方法 |
| --- | --- |
| `DataBase` | `QueryV2(query, args...) *SQLRowsV2`、`QueryContext(ctx, query, args...) *SQLRowsV2` |
| `Table` | `QueryV2(query, args...) *SQLRowsV2`、`QueryContext(ctx, query, args...) *SQLRowsV2`、`StructContext(ctx, v) error` |
| `Search` | `RowMapE() (RowMap, error)`、`RowsMapE() (RowsMap, error)`、`RowMapContext(ctx) (RowMap, error)`、`RowsMapContext(ctx) (RowsMap, error)` |
| `SQLRowsV2` | `RowMap() (RowMap, error)`、`RowsMap() (RowsMap, error)`、`Struct(v) error`、`Err() error`、`Close() error` |

`Table` 嵌入了 `Search`，所以可以直接使用上述四个链式 Map 方法。无上下文的 V2 入口使用 `context.Background()`；有上下文的入口要求传入非 nil 的 `context.Context`，由调用方控制取消和超时。

V2 结果规则：

- `RowMap()` 无记录时返回非 nil 的空映射和 `nil`；`RowsMap()` 无记录时返回非 nil 的空切片和 `nil`。SQL `NULL` 仍转为空字符串。
- Map 读取失败时返回 `nil, err`。查询、列信息、扫描、迭代和关闭错误都会返回；`errors.Is` 可检查上下文取消、超时或被包装的原始错误。
- `Struct()` 支持 `*T`、`*[]T`、`*[]*T`，其中 `T` 是结构体。成功时覆盖目标；未查询的字段为零值；单条无记录时保留目标，多条无记录时写入空切片。失败时保留调用方原目标，会缺失部分数据。
- 字段沿用 `mx` 标签优先、其次 `json` 标签、最后字段名转换的规则，支持 `mx:"-"`、嵌入字段、指针、JSON、时间和 `sql.Scanner`。字段转换错误直接返回，包含类型、字段、列名及原始错误。递归指针字段未被查询时不影响其他字段；查询非 NULL 值时返回可用 `errors.Is(err, mx.ErrNotSupportType)` 判断的类型错误，NULL 对应 nil 指针。
- `time.Time` 和 `sql.Scanner` 字段接收原始驱动值，时间精度与时区保持不变，驱动字节值会复制后交付。原生时间也可读入 `sql.Null[time.Time]`；文本日期仍按既有规则读入 `time.Time` / `sql.NullTime`，其他自定义 Scanner 按自身的 `Scan` 规则处理。
- `Struct()` 对每条记录调用 `AfterFinder.AfterFind()`，钩子错误直接返回；不自动查询关联。钩子在临时结果上执行，其外部副作用不会因为后续失败而撤销。
- 每个 `SQLRowsV2` 只能消费一次，消费方法始终关闭结果集；不消费时主动调用 `Close()`。`Err()` 可检查查询及消费错误；结果读取器不支持并发消费。
- Map 的键保留驱动返回的列名和大小写。结构体按列名匹配字段，可以用 `mx` 标签或 SQL 别名指定对应关系。驱动返回的 `time.Time` 在读入字符串时使用 `time.RFC3339Nano` 格式。

V2 扫描容器按查询分配并逐行复用，结构体类型的字段映射与转换规则按类型缓存。Map 每行复制到一块自有字符串存储，字段共享其中的片段，不引用驱动缓冲；长期单独保留某个字段时也会保留这一行的字符串存储，需要独立持有时可用 `strings.Clone`。结构体直接填充目标切片，不经过完整的字节结果集或 Map 中间层。

普通整数字段在独占查询列时使用原生整数快速赋值；首次遇到文本数字时在扫描回调内解析，后续行切回原有 RawBytes 路径，保留空值、范围检查和错误信息。指针整数、共享列和自定义解码器继续使用兼容路径，浮点转换规则保持一致。普通 `[]byte` 字段只复制一次，自定义 Scanner 和文本解码器仍获得独立字节数据。

V2 多行结果切片随实际读取的行数扩容。`Struct` 在独立的切片中读取多行结果，读取成功后才替换调用方的切片。

## 测试数据

[testdata/](testdata/) 存放集成测试的建表和种子数据 SQL、MySQL 可空类型测试的临时表脚本，以及查询基准使用的 SQL。

## 性能基准

查询结果转换路径可以用专门的 benchmark 对比。默认命令只跑 stub 驱动，不依赖外部数据库：

```powershell
go test -run=^$ -bench "BenchmarkQueryPath" -benchmem -count=5
```

这组基准使用 128 行、8 列数据，单行 Map 基准使用其中第一行，用来比较手写 `sql.RawBytes` 扫描、`RowMap`、`RowsMap`、`RowsMapInterface`、`RowsMapNull`、`DoubleSlice`、兼容保留的 `TripleByte`、`SQLRows.ToStruct`、`Table.Struct`，以及 V2 的 `RowMap` / `RowsMap` / `Struct` 和 `Table.StructContext`。`ns/op` 看单次查询路径耗时，`B/op` 和 `allocs/op` 看内存分配压力。结构体缓存命中后的基准主要反映稳定运行时的转换开销，不代表真实数据库或冷启动耗时。

真实 MySQL 的新旧接口对照使用只读基准，支持两种数据来源：`MX_MYSQL_BENCH=1` 读取已有 `user` 表及 `id`、`name`、`age`、`uid`、`ctime`、`utime`、`is_deleted` 七列；`MX_MYSQL_BENCH=generated` 由 MySQL 的常量派生表生成同样的七列数据，不需要测试表。两种模式都跳过集成测试的数据初始化，不创建或重置数据。

专用测试库可手动执行 `testdata/mysql_query_benchmark_fixture.sql`，创建 `mx.user` 并填入 4096 行固定数据；脚本不删除已有表，重复执行会在已有表处报错。该脚本不会随测试或基准自动运行。之后将 `MX_DSN` 指向 `mx`，用下面的真实表模式测试：

```powershell
$env:MX_MYSQL_BENCH='1'
$env:MX_INTEGRATION='0'
# MX_DSN 使用已配置的 MySQL 测试连接。
go test -run=^$ -bench '^BenchmarkMySQLQueryPath$' -benchmem -count=5 -benchtime=300ms
```

这组基准用同一条复用连接、相同 SQL、七列数据，对比 `RowMap` / `RowMapE`、`RowsMap` / `RowsMapE` 和 `Struct` / `StructContext`，并在计时前校验新旧结果一致。按 1、128、1024 行测试；读取已有表时，数据不足则使用实际行数并去重。基准名称中的 `Existing` / `Generated` 和 `RowsN` 标明来源与行数。连接与元数据初始化不计入耗时，计时包括 SQL 执行、网络传输、驱动解码、扫描转换和结果关闭。生成数据模式不代表业务表的索引或磁盘读取成本。配置缺失、连接失败或结果异常会使已开启的基准失败，不会跳过后误报成功。单次网络耗时较大时，客户端转换提速不一定表现为明显的端到端提速。

`MX_MYSQL_BENCH=1` 时还可执行 `go test -run=^$ -bench '^BenchmarkMySQLV2ReadWorkloads$' -benchmem -count=5`。它只读已有 `user` 表，通过表达式构造整数、字符串、字节和 JSON／Scanner 混合负载，分别测试 1、128、1024 行的 `RowsMapE`／`StructContext`，并在计时前与旧接口校验结果。`Text` 使用参数插值触发文本协议，`Prepared` 使用预处理协议。比较优化前后时应使用相同基准代码及连接参数，并交替运行两版程序。

真实 MySQL 字段类型回归使用独立开关，只创建连接级临时表，关闭连接后自动清理，并跳过原集成测试的重建过程。`MX_DSN` 应指向专用测试库；已开启时连接或配置异常会使测试失败。

```powershell
$env:MX_MYSQL_TYPES='1'
$env:MX_INTEGRATION='0'
go test -run '^TestMySQLV2' -count=1 -v
```

类型用例覆盖有符号／无符号整数边界、FLOAT、DOUBLE、DECIMAL、BOOLEAN、BIT、字符与二进制、四种 TEXT／BLOB、ENUM、SET、日期时间和微秒精度、JSON 结构体／切片／映射，以及 GEOMETRY／POINT 原始字节。分别执行普通 SQL 和预处理查询，并切换 `parseTime=false/true`。检查 V2 的 Map、单结构体、值切片和指针切片、Scanner 与普通字段共享一列、跨行数据独立性，同时对照旧 `SQLRows` 和 `Table.Struct`。另有 NULL、空值、`sql.Null*`、空结果、转换失败、SQL 错误和上下文取消／超时测试。

选择 Go 字段类型时，DECIMAL 的完整精度用字符串或自定义 Scanner 保存；BIT 使用二进制字节，TIME 使用字符串或自定义 Scanner 表达时长。`sql.Null[time.Time]` 需要驱动返回原生时间（`parseTime=true`）；文本日期可用 `time.Time`／`sql.NullTime`。空间字段仅校验原始字节读取，未覆盖全部空间子类型或 VECTOR 的解析。类型回归验证正确性，性能结果仍以七列基准的实际测量范围为准。

原有集成基准会重建测试数据，只用于可重置的测试库，结果也会受到网络、索引、数据量和数据库状态影响：

```powershell
$env:MX_MYSQL_BENCH='0'
$env:MX_MYSQL_TYPES='0'
$env:MX_INTEGRATION='1'
$env:MX_DSN='user:password@tcp(127.0.0.1:3306)/schema?parseTime=true'
go test -run=^$ -bench "BenchmarkIntegrationQueryPath" -benchmem -count=5
```

## 注意事项

- `Table.Update` 默认使用 `id` 作为条件，并且总是追加 `LIMIT 1`
- `Table.Delete` 不会自动追加 `LIMIT 1`，会物理删除所有匹配条件的数据
- `Table.Delete(map[string]any{})` 会返回 `ErrNoDeleteKey`
- `In` / `NotIn` 传入空数组时不会追加条件；空数组应返回空结果时请使用 `MustIn`
- 结构体 CRUD 和结构体扫描必须传指针，例如 `db.Create(&u)`、`table.Struct(&users)`
- `RowsMap` 和大部分 `RowsMapInterface` 结果值是字符串；需要 `NULL` 语义时使用 `RowsMapNull`
- `GetFullSQL` 只适合调试日志，不是 SQL 转义函数，执行 SQL 时仍应使用参数绑定
- 复杂 SQL 建议直接写 `db.Query` / `db.Exec`，不要为了使用 ORM 强行拼链式调用

## 其他数据库驱动

`NewDataBase` 中保留了部分驱动前缀识别：

- `postgres://`
- `dm://`
- `db2://`
- `sqlserver://`

当前模块只直接引入 MySQL 驱动。使用其他数据库时，应用侧需要自行引入对应 `database/sql` 驱动，并验证字段元数据、SQL 方言和扫描行为。

## 操作系统支持

64 位操作系统。
