// 目前设计只支持单数据库，后续重构后支持多数据库。

// FEATURE:
// Create
// Delete
// Update
// Read
// SQL查询返回map[string]string
// SQL查询返回map[string]any
// SQL将查询的结构映射到结构体中
// SQL将查询的结构映射到结构体数组中
// BeforeCreate
// AfterCreate
// BeforeUpdate
// AfterUpdate
// AfterFind
// BeforeDelete
// AfterDelete
// PLAN:
// 支持多数据库
// 支持分表分库

// Package mx 是一个主要面向 MySQL 的轻量级 ORM，支持链式查询和结果映射。
// 复杂查询建议直接使用 SQL。
package mx
