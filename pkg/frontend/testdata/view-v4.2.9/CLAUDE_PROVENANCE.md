# v4.2.9 View 定义归档

`viewdef.json` 是官方 `mo-v4.2.9-linux-arm64.zip` 中的 `mo-service` 写入
`mo_catalog.mo_tables.viewdef` 的原始 313 字节，无尾随换行，未重新序列化。

| 项目 | 值 |
| --- | --- |
| 发布版（`SELECT VERSION()`） | `8.0.30-MatrixOne-v4.2.9` |
| 构建提交（`go version -m mo-service`） | `6c05e42f9f660a207077b050b8ec285ccf3f8103`，`vcs.modified=false` |
| ZIP SHA-256 | `4781ee7eb01f5d601498b819a093dbeb00d7620f48ba7f34cc974a7585a94eee` |
| `mo-service` SHA-256 | `1802a610853e0ce27ea7cee81e9dbeba0b7e49e351a9bb96f5dbb86213f266af` |
| `viewdef.json` SHA-256 | `f185f9505420f6df874857472ac4f2df4d25c538e72f91572af43c0fab6142bd` |

## 重建来源

校验并解压 ZIP，在独立目录中，从解压后的发布目录运行
`./mo-service -launch etc/launch/launch.toml`。取样使用 linux/arm64 的
`debian:13` 和 `libgomp1`，容器 SQL 端口 `6001` 映射到本机环回 `34621`。
以 `dump` 连接该实例，并执行：

```sql
create database schema_publisher;
use schema_publisher;
create table legacy_source (id int primary key, amount int);
insert into legacy_source values (1,7),(2,-3);
create view legacy_release_view as select id, amount * 2 as doubled from legacy_source where amount > 0;
select * from legacy_release_view order by id;
show columns from legacy_release_view;
```

`SHOW COLUMNS` 报告 `id INT(32) NOT NULL`、`doubled BIGINT(0) NULL`。
使用同一实例抓取精确字节（`HEX` 避免客户端转义或添加换行）：

```sh
mysql --protocol=TCP -h127.0.0.1 -P34621 -udump -NB -e \
  "select hex(viewdef) from mo_catalog.mo_tables where account_id=0 and reldatabase='schema_publisher' and relname='legacy_release_view'" > viewdef.hex
xxd -r -p viewdef.hex > viewdef.json
shasum -a 256 viewdef.json
```

发布版第一次查询结果为 `(1,14)`。在同一发布会话中执行：

```sql
insert into legacy_source values (3,11),(4,-5);
select * from legacy_release_view order by id;
create account schema_subscriber admin_name 'root' identified by 'test123';
create publication schema_publication database schema_publisher account schema_subscriber;
```

第二次查询结果为 `(1,14),(3,22)`。用 `schema_subscriber#root#accountadmin`
登录同一个实例，执行以下普通订阅路径，也得到 `(1,14),(3,22)`：

```sql
create database subscribed from sys publication schema_publication;
select * from subscribed.legacy_release_view order by id;
```

## 已存在的表级发布：限定名源表

同一官方 v4.2.9 二进制在独立实例中写出的 `qualified-viewdef.json` 为 332 字节，
SHA-256 为 `f3555d5167e7e6b1a8e113e79a176a3cf630e1942f0e2ca0355c681f242929d1`。
沿用上面的建库、建表、种子数据和账号，以同一 `HEX(viewdef)` 方法归档
`legacy_qualified_view`。视图列与上例相同。发布方执行：

```sql
use schema_publisher;
create view legacy_qualified_view as select id, amount * 2 as doubled from schema_publisher.legacy_source where amount > 0;
create publication qualified_pub database schema_publisher table legacy_qualified_view, legacy_source account schema_subscriber;
```

订阅方执行：

```sql
create database schema_publisher from sys publication qualified_pub;
select * from schema_publisher.legacy_qualified_view order by id;
```

v4.2.9 在订阅库与发布库同名时返回 `(1,14)`，发布方追加上述两行后返回
`(1,14),(3,22)`。若订阅库改名为 `qualified_sub` 且订阅方无 `schema_publisher`
库，旧版本的查询报 `Unknown database schema_publisher`。两种情况不应混为一谈。

## 目标端回归

`TestNativeViewSchemaSubscriptionHistoryAndRoleDenial` 的两个 v4.2.9 子用例复用现有嵌入集群。未限定源用例沿用如下步骤。底表和种子数据在目标端用 SQL 重建；View 通过引擎目录接口
安装归档字节，不走现代 `CREATE VIEW`，校验目录字节一致且无依赖记录。目标端执行：

```sql
-- 发布方（sys）
create publication legacy_release_pub database schema_publisher table legacy_release_view account schema_subscriber;
-- 订阅方（schema_subscriber）
create database legacy_release_sub from sys publication legacy_release_pub;
```

显式 `TABLE` 列表只包含 View，不包含底表 `legacy_source`。普通订阅查询因此
不会走 `BindPublishedView` 的整库发布快速返回，而会解析旧定义中的底表引用。
发布和订阅两个会话均检查种子行 `(1,14)`，以及追加写入后的 `(1,14),(3,22)`。
限定源用例安装发布版的限定名定义后，为 `legacy_source` 建立同名订阅库 `schema_publisher`，再回放包含视图和源表的显式成员列表，使已有订阅读取不经过新建发布的校验。发布方和订阅方分别读取相同的种子行和追加行。撤下源表前，订阅方可读快照；撤下后，同一个视图的当前读和快照读均须失败。
两个用例验证旧定义与成员列表的读取兼容性，不涵盖停机升级或读取旧集群物理数据。

```sh
GOTOOLCHAIN=go1.27.1 .agents/skills/mo-dev/scripts/mo-cgo-test -tags=integration \
  -v -count=1 -timeout=3m \
  -run '^TestNativeViewSchemaSubscriptionHistoryAndRoleDenial$/^v4\.2\.9_(qualified_)?published_view$' ./pkg/frontend
```
