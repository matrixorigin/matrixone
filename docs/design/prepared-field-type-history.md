# 预处理语句中 FIELD 的类型历史

[问题 #25301](https://github.com/matrixorigin/matrixone/issues/25301) 与
[实现 #30096](https://github.com/matrixorigin/matrixone/pull/30096) 涉及
`FIELD` 如何区分文本与二进制来源。即使本次执行传入的字节相同，列声明、
显式类型转换、参数推断和 NULL 也可能要求不同的比较语义。

## 声明与生命周期

- [来源解析](../../pkg/sql/plan/prepared_field.go) 区分文本、二进制、
  参数标记和 NULL。显式转换限定了结果声明。对无法直接证明的来源，
  绑定器需要保留完整的解析路径。
- [PreparedFieldTypes](../../pkg/sql/plan/prepared_field_types.go) 属于一次
  预处理语句的定义。它只保存声明和来源事实，不能保存绑定值、向量、
  AST 或执行表达式。未解析的状态与已经确认的文本类型有不同语义。
- 前端管理类型历史的发布和缓存失效。物理重试可以沿用同一代声明。
  重建计划前需要重新验证所依赖的表和例程。定义发生变化时返回要求
  重新准备的错误，防止旧声明用于新数据。重试回调不能自行发布新历史。

## 回归检查

[规划器测试](../../pkg/sql/plan/prepared_field_provenance_test.go) 检查来源，
[前端重试测试](../../pkg/frontend/prepared_field_retry_test.go) 覆盖依赖变化与
解析失败。用 [SQL 回归用例](../../test/distributed/cases/prepare/prepared_field_history.sql)
验证同一语句多次执行时的值和类型变化。评估性能时还要覆盖普通文本表达式，
避免让无关查询为类型历史付费。

## 历史记录

[设计 D2](https://github.com/matrixorigin/matrixone/blob/6888722a40e1104a94cd3371a9dcdca00bc7c363/docs/design/CLAUDE_PREPARED_FIELD_TYPE_HISTORY_DESIGN_D2.md)、[反例与修订 D3](https://github.com/matrixorigin/matrixone/blob/6888722a40e1104a94cd3371a9dcdca00bc7c363/docs/design/CLAUDE_PREPARED_FIELD_TYPE_HISTORY_DESIGN_D3.md)、[决定与授权边界](https://github.com/matrixorigin/matrixone/blob/6888722a40e1104a94cd3371a9dcdca00bc7c363/docs/design/CLAUDE_PREPARED_FIELD_TYPE_HISTORY_DECISIONS.md)、
[验证记录](https://github.com/matrixorigin/matrixone/blob/6888722a40e1104a94cd3371a9dcdca00bc7c363/docs/design/CLAUDE_PREPARED_FIELD_TYPE_HISTORY_VALIDATION.md) 保留原始版本、测试矩阵和当时的测量条件。
历史授权限于原记录中的范围。
