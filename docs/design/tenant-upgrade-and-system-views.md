# 租户升级和系统视图

[原始故障和升级验证记录](https://github.com/matrixorigin/matrixone/blob/dcbaa1e28bab7236a5304c6141d6d474e313529f/docs/issue-plans/ISSUES_27287_27289_TENANT_UPGRADE_FAILURE_FIX_PLAN.md)保留了 #27287、#27288、#27289 的版本、原始 SQL 和测试数据。这里列出仍需要分别验证的三个边界。

## 升级调度

[租户升级任务](../../pkg/bootstrap/service_upgrade_tenant.go)在一个检查周期内连续处理成功的批次。没有待处理租户时结束本轮。发生错误时立即结束本轮，避免反复重试同一批租户。

- 记录终止性错误成功后退出该任务。可重试的错误由外层定时器控制下一次检查。
- 取消后停止调度新批次。批次内的数据库操作继续使用传入的上下文。
- 回归入口为 [TestDrainUpgradeTenants](../../pkg/bootstrap/service_upgrade_tenant_test.go) 和同包的升级重试测试。分别检查成功后继续、空批次退出、错误退出和取消。

## 已发布的系统对象

[系统视图升级项](../../pkg/bootstrap/versions/information_schema_view.go)检查目标定义和对象类型。历史上以普通表形式发布的派生系统对象需要显式登记转换策略。调用方负责事务，转换失败时回滚，并保留原有逻辑身份。禁止把此策略用于任意同名用户表。

以 [v4_0_5 的租户升级列表](../../pkg/bootstrap/versions/v4_0_5/tenant_upgrade_list.go) 中的 `TABLE_CONSTRAINTS` 为例。检查不存在、已符合定义、定义过期、历史普通表和目录身份异常。回归入口为[版本测试](../../pkg/bootstrap/versions/v4_0_5/upgrade_test.go)和[身份与失败路径](../../pkg/bootstrap/versions/information_schema_view_test.go)。

## 用户执行 DROP VIEW

[规划器回归](../../pkg/sql/plan/build_ddl_test.go)要求 `DROP VIEW IF EXISTS` 遇到同名普通表时不生成指向该表的删除操作。省略 `IF EXISTS` 时应报告类型错误。上述升级策略不改变用户 DDL 的语义。
