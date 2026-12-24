# CN 内存二进制目录：流程与时序

[设计与配置](20261215-catalog-cache-residency.md)

```mermaid
flowchart TD
    A[目录完整发布] --> B[解码对象]
    B --> C{回放完成且到达高水位?}
    C -->|是| D[CLOCK 选择冷版本]
    D --> E{有二进制副本?}
    E -->|否| F[锁外编码并往返比较]
    F -->|不能无损还原| G[保留原对象]
    F -->|等价| H[保存二进制]
    E -->|是| H
    H -->|仍冷且未退役| I[释放缓存持有的解码对象]
    I -->|低水位以上| D
```

```mermaid
sequenceDiagram
    participant Q as 查询
    participant C as 目录
    participant R as 版本引用
    Q->>C: 按账户、表和快照选版
    C-->>Q: 表头与版本引用，释放目录锁
    Q->>R: 请求定义
    alt 已解码
        R-->>Q: 不可变对象
    else 冷版本
        R->>R: 共享一次内存解码
        opt 并发 GC 或重发布
            C->>R: 旧版本退出缓存
        end
        R->>R: 仅仍有效时重新驻留
        R-->>Q: 所选版本的对象
    end
```
