# tg2s3 的 S3 兼容性规划

本文记录当前源码的进展与后续计划。已支持的接口以 [S3 兼容性说明](s3.md#compatibility) 为准。版本控制的表结构、事务、接口和验收场景见[版本控制设计](versioning.zh-CN.md)。

**首要目标是恢复误覆盖、误删除的对象。** 第一轮已实现单桶版本控制，以及恢复所需的探测、列举、复制和权限检查。升级不自动启用版本控制，不自动清理历史。第二轮已补齐分页列桶、统一的 Owner 和桶及版本标签。后续先完善访问控制，再开放可能永久删除数据的生命周期规则。

## 已完成的基础工作

- SQLite 和 PostgreSQL 共用一套目录操作。SQLite 保持 WAL 和 `synchronous=FULL`。每个目录由一个服务进程持有，写事务由[目录层](../src/db/backend.rs)串行化。
- 桶通过 S3 API 创建和删除。TOML 管理存储、路由、凭据、传输和运维参数。桶级 CORS 已存入数据库。新的 S3 桶状态沿用 API 和数据库作为唯一写入入口。
- [存储路由](../README.zh-CN.md#存储路由)已支持多桶共享、默认存储和精确匹配。切换 A 到 B 后，新写入走 B，已有分片上传固定在 A，已有数据、待发送包和清理任务按块上的 `storage_id` 处理。保留旧存储配置，不重复迁移数据。

## P0 第一轮 · 版本控制（已实现）

状态由 S3 API 管理，保存在目录数据库中。[中文快速入门](../README.zh-CN.md#4-开启版本控制并恢复误删对象)给出了 AWS CLI 操作。当前固定的 0.1.0 镜像需换成源码构建。

| 交付内容 | 验证入口 |
| --- | --- |
| 版本状态、签名鉴权、历史读取、普通删除、精确删除、批删、列表和分片 | [签名 HTTP 测试](../src/engine/tests/signed/versioning.rs) |
| SQLite 与 PostgreSQL 迁移、旧回执筛选、批删回滚、目录一致性检查 | [迁移测试](../src/db/tests/versioning.rs) |
| 并发条件写入、共享块、读租约、同名重建、待发送包 | [版本数据测试](../src/engine/tests/versioning.rs) |
| 跨存储恢复、分片目的地固定、按原始存储回收 | [路由测试](../src/engine/tests/routing.rs) |

### 首轮恢复演练

1. 旧桶先写入 A，开启版本控制，依次写入 B、C。对同一键做两次普通删除。普通 GET 返回 404，普通列表隐藏该键。
2. 每页一条列出版本，顺序为第二个标记、第一个标记、C、B、A。只有第二个标记为最新，A 的版本号为字面值 `null`。
3. 桶级密钥将 B 复制回原键。读取当前版得到 B 的字节和一个新版本号，C、A 和两个标记都还在。桶级密钥尝试永久删除 B 应失败。
4. 单独验证管理员移除最新标记的恢复路径。连续两个标记要依次移除，才会重新露出 C。暂停后写入和删除只替换 `null` 位置，重新启用后继续生成编号版本。
5. 重启后重复查询。清空当前可见对象仍不能删除含历史记录的桶。管理员清除所有版本、标记和在途上传后，可删除并重建空桶。

## P0 第二轮 · 列表和标签（已实现）

| 次序 | 交付内容 | 验证入口 |
| --- | --- | --- |
| 6 | [ListBuckets](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListBuckets.html) 先限定密钥范围，再按前缀、区域和桶名分页。ListObjects 和版本列表返回同一个 Owner，ListObjectsV2 支持 FetchOwner | [跨密钥续页、桶增删、区域过滤和 Owner](../src/engine/tests/signed/listing.rs) |
| 7 | 桶和对象支持 Get/Put/Delete Tagging。对象标签按版本保存，修改不创建版本，也不访问 Telegram。上传、分片完成和复制与标签一起提交 | [版本标签、删除标记、非法请求和复制指令](../src/engine/tests/signed/tagging.rs)、[失败回滚](../src/db/tests/versioning.rs)、[换路由和重启](../src/engine/tests/routing.rs) |

### 客户端验证

以下操作在 SQLite 和 PostgreSQL 上分别验证。使用真实客户端和本地模拟的 Telegram Bot API。先用上一版创建桶、对象和未完成上传，再升级并重启。已有对象和上传的标签集为空，Owner 在重启前后保持一致。

| 客户端 | 最小验证操作与结果 |
| --- | --- |
| AWS CLI 1.42.72 | `s3api list-buckets --prefix photos --max-buckets 1 --no-paginate` 返回下一页令牌。按 [README 示例](../README.zh-CN.md#5-给指定版本添加标签)写入、读取，再用 `delete-object-tagging` 清空指定版本的标签 |
| boto3 1.40.72 | `get_paginator('list_buckets').paginate(Prefix='photos', BucketRegion='us-east-1', PaginationConfig={'PageSize': 1})` 按名称遍历。验证历史版本复制、分片跨重启完成及预签名标签读取 |
| rclone 1.76.1 | `--s3-provider Other --s3-no-check-bucket`，不设置 `--s3-acl`。验证 `lsd`、`lsf -R`、`copyto`、`cat` 和 `deletefile`。1.60.1 强制发送 `x-amz-acl: private`，上传返回 501 |
| Cloudreve 4.20.0 | S3 存储策略启用路径样式，使用桶级密钥设置 CORS。导入 `public/` 前缀触发 ListObjects V1，核对导入的文件名和大小 |

## P0 后续 · 客户端接入

| 次序 | 改动及依赖 | 可验收的结果 |
| --- | --- | --- |
| 8 | 明确单一所有者、ACL 和 Public Access Block 的范围。先支持可真实执行的私有访问语义，分别评估 rclone 的 `private` 和 [Bucket owner enforced](https://docs.aws.amazon.com/AmazonS3/latest/userguide/acl-overview.html) 行为 | 不可兑现的授权明确拒绝。阻止公开访问时，覆盖 TOML 公开前缀、匿名请求及后续策略路径。签名访问仍按凭据授权。未支持的配置不能返回伪成功 |
| 9 | [预签名表单直传](https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-HTTPPOSTConstructPolicy.html)。核对 `s3s` 的 POST 支持，复用现有上传管线、版本发布、标签与访问限制 | 对签名、有效期、桶、键前缀、表单字段和实际大小逐一验证。测试 CORS、成功状态、重定向、超限和中断清理。失败不发布版本，文件不整份进内存 |

每轮保留 AWS CLI、boto3、rclone 和 Cloudreve 的最小请求样本。对版本、ACL、加密、策略和生命周期探测，分别断言“可用且已配置”“可用但未配置”“尚未实现”“无权限”。真实客户端未验证时不声明兼容。

## P1 · 生命周期、桶策略和服务端加密

### 10. 生命周期

依赖版本、标签、桶身份及管理权限。规则以桶 ID 为归属，支持 Get/Put/DeleteBucketLifecycleConfiguration。先交付只读解析和本地预览，等对应动作能够执行再允许通过 API 保存。拒绝整份包含未支持动作或不合法筛选组合的配置。

| 动作 | 规划行为 |
| --- | --- |
| 当前对象到期 | 根据桶状态复用普通删除事务。已有当前删除标记时避免定时重复创建标记 |
| 历史版本到期 | 从成为历史的时间计算天数。设置保留数量时，天数和更新的历史版本数须同时满足。[AWS 生命周期规则](https://docs.aws.amazon.com/AmazonS3/latest/userguide/intro-lifecycle-rules.html) |
| 过期删除标记 | 仅符合条件且没有其他版本时清除。预览与执行之间出现新版本时重新判断 |
| 未完成分片 | [终止规则](https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpu-abort-incomplete-mpu-lifecycle-config.html)覆盖新旧在途上传。建议匹配时采用 S3 规则，未匹配时保留创建时的本地 TTL。多条匹配取最早到期时间，规则变更不得复活已过期上传 |

按前缀、标签和大小筛选，遵守各动作的适用范围。预览给出规则、键、版本、到期时间和动作。维护任务按预算扫描，写事务内复核规则、当前版本、标签和读写租约。持久化的有效截止时间供启动检查、上传校验和过期任务共用。现有 GC 只回收失去引用的数据块。

### 11. 桶策略

复用 P0 的身份、操作和资源判断。首批只支持能映射到本地身份的 Principal、明确列出的 Action、桶和对象 ARN、有限的 Condition。Get/Put/DeleteBucketPolicy 与策略状态查询同步交付。未知表达式拒绝整份策略。显式拒绝优先，桶级密钥不能为自己扩大范围。COPY 分别检查源和目标，批删逐项检查。

验收至少覆盖同桶与跨桶复制、预签名请求、指定版本、公开前缀、Public Access Block、管理员修复错误策略的路径。策略不能使用户绕过永久删除历史版本的限制。

### 12. SSE-S3 可行性与交付

单独评审密钥托管、备份恢复、轮换和丢失后的行为，再决定是否开放接口。按对象版本记录加密参数，评估分块认证对 Range、打包、同存储共享和跨存储复制的影响。使用成熟库，先验证篡改、缺失密钥、恢复旧版本和明密文混存。未实现实际加密前拒绝相应请求，不返回加密成功的标头。

## 范围与风险

- 保留现有签名密钥和公开读取配置。它们按名称匹配，重建同名桶会再次生效。桶版本状态、标签、CORS、策略、生命周期、回执则按桶 ID 隔离。
- 第一轮默认无限期保留编号版本。运维检查已区分可见对象、历史数据、删除标记、共享块和阻塞的清理任务。不能把各版本的逻辑大小之和当作实际 Telegram 占用。
- [Bot API 删除消息](https://core.telegram.org/bots/api#deletemessage)有 48 小时窗口。删除 S3 版本后，超过窗口的消息可能仍然留在聊天中。保留[清理状态和人工恢复入口](operations.md#cleanup-and-recovery)。版本控制不能抵御 Telegram 管理员直接删除消息，也不能替代独立备份。
- MFA Delete、SSE-C、外部 KMS、Object Lock、Legal Hold、IAM、复制、网站托管及存储类型转换留待单独评估。
