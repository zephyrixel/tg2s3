# tg2s3 的 S3 兼容性规划

这是一份设计草案，基于 `be9dcb8`。当前可用能力见 [S3 兼容性说明](s3.md#compatibility)。

**已确定的目标**是先让用户能从误覆盖和误删除中恢复。第一轮交付完整的对象版本控制，以及直接相关的 P0 探测、枚举和响应字段。后续再补齐其余 P0 和 P1。以下技术方案供评审。

## 部署配置和桶状态

配置重构后，[启动流程](../src/bootstrap.rs)只连接存储。建桶与删桶由 S3 API 执行。桶级 CORS 已经保存在数据库，全局 CORS 只在桶未设置规则时生效。

### 配置边界

每项设置只保留一个写入来源。一个桶能否使用某个 Telegram 存储由运维决定。桶是否存在、当前启用了哪些 S3 功能由 S3 API 决定。

| 管理入口 | 职责 |
| --- | --- |
| TOML | 服务监听、区域、数据库、Telegram 连接、桶到存储的路由、打包、限流和本地维护参数 |
| S3 API，持久化到目录数据库 | [建桶](https://docs.aws.amazon.com/AmazonS3/latest/API/API_CreateBucket.html)、删桶、[版本状态](https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketVersioning.html)、桶级 CORS、标签、生命周期、[桶策略](https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketPolicy.html)和公开访问限制。未实现的功能继续明确拒绝 |
| 身份凭据 | 建议首版保留部署时配置的签名密钥，独立于桶的存储路由。AWS 的[密钥签发属于 IAM](https://docs.aws.amazon.com/IAM/latest/APIReference/API_CreateAccessKey.html)。若需要在线轮换，再设计本地管理命令 |

### 存储路由示例

一个存储时只填现有 `[telegram]`。多存储时，独立命名连接配置，按桶名精确匹配。多个桶可以共享一个 Telegram 客户端和会话。

```toml
[telegram]
bot_token = "replace-me"
chat_id = -1001111111111

[stores.media]
chat_id = -1002222222222

[routes.photos]
store = "media"
packing = true

[routes."cdn.example"]
store = "media"
```

示例中 `media` 继承全局机器人。`photos` 开启打包，`cdn.example` 沿用全局打包选项。两个桶名只是路由规则。配置文件、`init`、`serve` 和 `doctor` 都不自动创建这些桶。客户端用 `CreateBucket` 建桶。未匹配的桶可使用已配置的全局存储。没有可用默认存储时拒绝建桶。引用不存在的存储名属于配置错误，禁止回退到其他聊天。

沿用 [Stores](../src/block_store.rs) 的桶名查找和 `storage_id` 查找。启动时为每个存储建立一次连接并校验机器人和聊天身份，然后将路由解析成内存中的桶名到 ID 映射。读、清理和已落盘的打包任务均使用块记录中的 ID。此设计无需每次请求额外查路由表。

### 已确定的路由切换行为

修改 TOML 并重启后，已有桶和新桶都按新路由接收新写入。以 `photos` 从 A 切换到 B 为例，切换本身只改变之后的写入目标，不扫描、复制或改写旧对象。

| 操作 | 选择存储的依据 |
| --- | --- |
| 新 PUT、新分片上传 | 按当前路由选择 B。分片上传在发起时持久化目标 ID |
| 切换前已发起的分片上传 | 按上传记录继续写 A，包含首次上传分片、重传和 UploadPartCopy。直到完成、终止或过期都不换目的地 |
| 读取旧对象、历史版、已有打包文件的发送和 GC | 按数据块实际记录使用 A。更新路由或删除桶不会改变待执行任务的位置 |
| 从 A 复制或恢复为新版本 | 目标是 B。源块全部属于目标存储时才可共享，否则沿用跨存储流式复制。同键复制也要检查源块归属 |

存储目的地在创建上传时确定。发布时在写事务内重新检查桶身份、条件和版本状态。两者分别处理，即使上传期间版本控制被开启，也无需搬运已上传的分片。

启动时把未过期且尚无分片的上传也纳入存储依赖检查。缺少仍被在途上传、可读块、待发送打包或结果未知的发送引用的 A 时，报出存储名及原因，禁止改投 B。恢复 A 的配置即可继续完成或终止旧上传。若只剩已入队的远端删除，沿用现有离线阻塞和 `doctor` 报告机制。

### 升级和重建

- 已有桶、对象与历史绑定留在原数据库。旧的专用存储按原桶名作为初始存储名，保留原 ID 和会话路径。修改目标聊天时创建新存储名，不能把已有 ID 重新指到不同的聊天。
- 旧上传没有记录发起时的目标。升级时先按已确认的旧绑定、分片块及发送尝试核对。只有一个明确目标时沿用它。空上传优先使用旧的同名专用存储绑定，再尝试全局绑定。若归属冲突或未知，只允许用现有分片完成上传或终止上传。不能把旧块批量改指新存储。
- 为旧桶分配 ID 并回填外键，保留对象、分片和块主键。只把仍属于现存桶的有效回执迁入新结构。旧库中若桶曾同名重建且归属无法确认，不向新桶重放可疑回执。
- 为旧的 `public_read`、`public_prefixes`、全局 CORS 和桶级密钥制定迁移清单。提供等效 API 或凭据配置前保留现有行为，不静默删除规则或扩大授权。更新快速开始和 CI 冒烟测试，显式调用建桶 API。

删除与同名重建需要一起设计。同名新桶不能继承已删除桶的版本设置、标签、CORS、生命周期规则、策略或分片完成回执。桶级密钥与公开前缀目前按名称匹配，必须明确重建时是否仍授权。旧块的读取和待处理删除仍按原 `storage_id` 路由，避免更换桶配置后误删其他聊天的消息。

## 版本保护与权限

新桶默认未启用版本控制，升级不自动开启。管理员通过 S3 API 启用或暂停，重启和维护命令保留数据库内的状态。启用后默认保留所有编号版本，直到管理员明确删除或以后配置历史版本过期规则。现有未完成分片的 TTL、完成回执的 TTL 与历史版本保留期各自独立。

下面是 tg2s3 的默认权限设计。采用[最小权限原则](https://docs.aws.amazon.com/IAM/latest/UserGuide/best-practices.html)，参考 [S3 各 API 所需操作权限](https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-with-s3-policy-actions.html)。沿用现有全局和桶级凭据，首版无需引入 IAM 角色表。

| 操作 | 全局管理员 | 桶级密钥 | 公开读取 |
| --- | --- | --- | --- |
| GET、HEAD 当前对象 | 允许 | 仅本桶 | 仅公开范围 |
| 查询版本状态、列举版本、读取指定版本 | 允许 | 仅本桶 | 拒绝 |
| 写入、复制历史版恢复、普通删除 | 允许 | 仅本桶 | 拒绝 |
| 指定版本删除，包括删除标记与显式 `versionId=null` | 允许 | 拒绝 | 拒绝 |
| 启用或暂停版本控制、修改生命周期、桶策略和公开访问限制 | 允许 | 拒绝 | 拒绝 |

- 普通 DELETE 与[删除指定版本](https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html)分别授权。桶级密钥可将历史版复制到原键恢复，保留现有版本链。移除删除标记需要管理员权限。保护中的空桶也要防止通过删桶再重建重置版本状态。
- `DeleteObjects` 对每项检查权限。混合请求中，允许的普通删除正常执行，禁止的版本删除逐项返回 `AccessDenied`，不降级到普通删除。预签名请求继承签名者权限，复制同时校验源和目标。未来的桶策略不得让桶级密钥自行提权。
- 单独部署桶级密钥时，管理操作需要另行配置全局管理员。现有 `allow_anonymous = true` 是隔离测试用的完全开放模式，不能把它视作受保护的公开读取。升级时应明确提示管理权限变化。
- **保护边界**　未启用的桶仍会覆盖原对象。暂停后普通写入或删除可永久替换 `null` 版本。要持续防误删，应保持 Enabled。管理员凭据、数据库备份及 Telegram 消息仍需单独保护。

## 第一轮交付顺序

配置和存储路由重构已先行完成，分片上传目标已持久化。下表列出后续版本控制工作。

| 次序 | 可独立审查的改动 | 完成条件 |
| --- | --- | --- |
| 1 | 版本探测与协议测试 | 对从未启用过的桶，[`GetBucketVersioning`](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketVersioning.html) 不返回 Status。保留不存在的桶、越权和未实现操作的真实错误。先写版本相关的请求、响应和拒绝用例 |
| 2 | 桶身份和版本清单的双库增量迁移 | 为桶分配独立 ID，旧对象成为当前 `null` 版。分别演练 SQLite 和 PostgreSQL 的升级与恢复 |
| 3 | 版本事务和引用释放 | 统一写入、覆盖、复制、删除及分片完成。证明历史数据可保留，失败回滚，重试不重复发版，GC 只清理无引用数据 |
| 4 | 历史读、复制、版本列表、永久删除 | GET、HEAD、GetObjectAttributes、CopyObject、UploadPartCopy、DeleteObject 与 DeleteObjects 支持按版本访问，普通列表只展示当前数据版 |
| 5 | 启用与暂停、互操作测试 | 接入 `PutBucketVersioning`，通过签名 HTTP、AWS CLI 和 SDK 实测后开放状态切换，更新兼容性说明与恢复手册 |

只有读、写、删、列举与恢复都能工作时才允许用户开启版本控制。MFA Delete 暂不支持，收到了相关配置就明确拒绝。

## 版本控制设计

### 状态和操作

版本控制按桶生效。对已存在的键，第一次启用前留下的数据仍可用 `versionId=null` 读取。启用后只可暂停或重新启用。详见 [S3 版本控制](https://docs.aws.amazon.com/AmazonS3/latest/userguide/Versioning.html)、[暂停后的写入](https://docs.aws.amazon.com/AmazonS3/latest/userguide/AddingObjectstoVersionSuspendedBuckets.html)与[删除](https://docs.aws.amazon.com/AmazonS3/latest/userguide/DeletingObjectsfromVersioningSuspendedBuckets.html)。

| 桶状态 | PUT、复制到目标、完成分片 | 未指定版本的 DELETE |
| --- | --- | --- |
| 从未启用 | 替换唯一的 `null` 版本，保留现有写入行为 | 移除对象 |
| Enabled | 新建编号版本，已有版本保留 | 新建带独立 ID 的删除标记，重复删除也保留各次标记 |
| Suspended | 新建或替换该键唯一的 `null` 版本，保留编号版本 | 移除既有 `null` 版本（如有），写入 `null` 删除标记 |

- 将请求中的“当前版”、显式 `versionId=null` 和指定编号分别建模，避免把缺省值当成历史版本。指定版本删除只移除选中的数据或标记，删掉当前版时按顺序选出下一版。即使只剩历史版或删除标记，删桶也返回 `BucketNotEmpty`。
- 普通 GET、HEAD 和列表只看当前版。当前版为标记时不向旧版回退。GET 对当前标记返回 404，显式读取该标记返回 405 并带 `Last-Modified`，两者均带 `x-amz-delete-marker: true`。见 [AWS 删除标记说明](https://docs.aws.amazon.com/AmazonS3/latest/userguide/DeleteMarker.html)。
- [历史版本恢复](https://docs.aws.amazon.com/AmazonS3/latest/userguide/RestoringPreviousVersions.html)走两条现有 S3 路径。移除最新标记可以撤销一次删除。将指定版本复制回原键可恢复内容并保留其余版本。无需私有恢复 API。

### 目录表设计（提案）

**路由决定新上传写到哪，上传记录固定这次写入的目的地，实际位置由每个块记录。** 桶和对象版本都无需冗余保存当前路由，也无需另建路由历史表。一个对象可以包含多个块，同一块也能被多个版本或打包对象共享。

| 表 | 关键字段和约束 | 生命周期 |
| --- | --- | --- |
| `buckets` | 新增不可复用的数值主键 `id`，`name` 唯一，`versioning` 限定为 SQL NULL、Enabled、Suspended | 同名重建获得新 ID。查桶时一并取得 ID 和状态，写入时复核 ID，避免旧请求写入新桶 |
| `telegram_storage_binding` | 沿用 `id`、唯一的 `name` 和经过验证的 `bot_id, chat_id`，默认存储保留 0 | 多桶共用一个存储。存储身份独立于桶，不随删桶删除。凭据和会话路径留在部署配置 |
| `multipart_uploads` | `upload_id` 主键，引用 `bucket_id`、`target_storage_id`，记录分片上传的 `sort_order` | 创建时一次写入目标，续传、重传、分片复制沿用。存在上传时禁止删桶或删除对应绑定 |
| `objects` | 每行是一个数据版本或删除标记。沿用 `id` 主键，引用 `bucket_id`，增加 `version_id, is_marker, sort_order, noncurrent_since` | 保留 `generation` 校验并发。外部版本号不暴露行号。标记无内容、分片、标签或块引用，零字节对象仍是数据版本 |
| `object_parts`、`object_blocks` | 沿用 `object_id` 指向确切版本，块引用保留 `block_id` 反向索引 | 永久删除该版才级联清除其分片和引用。仅变为历史版时无需复制清单 |
| `telegram_blocks`、`telegram_upload_attempts` | 沿用 `storage_id`，记录使用的协议和 Telegram 定位信息 | 发送前记录目的地。未知结果可在上传终止后继续核查，不跟随上传记录级联删除 |
| `local_packs`、`gc_queue` | 按 `block_id` 关联实际存储。打包选择还要匹配 `bucket_id`、上传通道、存储和协议 | 删桶时解除旧包的桶关联，保留待处理文件和清理任务。旧包不得供同名新桶追加 |
| `multipart_receipts`、`bucket_cors` | 按 `bucket_id` 关联，回执另存首次成功响应的版本号，包括省略与字面值 `null` 的区别 | 删桶时级联清理。删除单个版本不影响回执在现有有效期内的重放 |

桶级配置以桶 ID 为归属。桶 ID 在 SQLite 用 `INTEGER PRIMARY KEY AUTOINCREMENT`，PostgreSQL 用 `BIGINT GENERATED ALWAYS AS IDENTITY`，应用不得复用已删除的 ID。对象标签后续以版本行 ID 为归属。对象或上传仍存在时由外键限制删桶。存储绑定仍有块、发送尝试或上传引用时禁止删除。保留现有分片块表和按引用回收机制，避免额外维护引用计数。

### 索引与写事务

两种数据库采用相同的逻辑约束。SQL 示意如下，`version_id` 必须非空，保留字符串 `'null'` 表示该键唯一的空版本。SQL NULL 在唯一约束下无法保证这点。

```sql
CREATE UNIQUE INDEX object_version_id ON objects(bucket_id, object_key, version_id);
CREATE UNIQUE INDEX current_version ON objects(bucket_id, object_key)
    WHERE noncurrent_since IS NULL;
CREATE INDEX version_listing ON objects(bucket_id, object_key, sort_order DESC, id DESC);
```

- 当前版本包含删除标记。普通列表限定 `noncurrent_since IS NULL AND is_marker = 0`。唯一索引保证每键至多一条当前记录，事务保证有版本的键恰好有一条当前记录。移除当前版时选出最新剩余版本并清空它的 `noncurrent_since`。该时间也用于生命周期判断。
- 在 `src/db/` 内集中选版、条件判断、发布、删除与当前版切换。普通 PUT、打包 PUT、分片完成和同存储复制共用事务逻辑。修正同键 COPY 原地改元数据的路径，保证源清单在目标写好前仍可用。跨存储复制继续使用读租约及流式传输。数据库写事务内不等待 Telegram。
- 启用版本控制后，并发分片上传以[发起顺序](https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpuoverview.html)确定当前版。创建上传时记录稳定顺序，完成时沿用，覆盖同秒并发。较早发起的上传晚完成时直接写入历史版，保留已有当前版。成功回执与发布一起提交，重试不重复发版。
- 复用块引用、GC 触发器、打包回收和读租约。删除标记和历史版本切换都不释放仍被引用的块。只有持久引用清零、暂存归属已解除的块才能进入清理流程。
- 为 `multipart_uploads.target_storage_id` 和 `multipart_receipts.bucket_id` 建索引，复用 [upload_spec](../src/db/multipart.rs) 的上传校验查询返回目标 ID。分片上传与分片复制调用同一选址逻辑，避免新增一次数据库往返。

### 接口、迁移和性能检查

- [ListObjectVersions](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectVersions.html) 按键升序、同键从新到旧，对数据版、标记、目录前缀统一计算分页。验证 `IsLatest`、`prefix`、`delimiter`、`encoding-type=url`、双游标和页边界。当前 `s3s 0.17` 将版本与删除标记分组序列化，需同时检查原始 XML 和 SDK 翻页结果。
- 对每个操作限定可接受的子资源。移除现有 `versionId` 总拦截时，保留未知参数、畸形或重复选择器的写前校验。禁止无效的版本操作退化为普通覆盖或删除。区分不存在的键、缺失版本和删除标记，验证条件请求、Range、分片选择、版本响应头及复制源版本头。
- 沿用 SQLx 双迁移目录，保留既有迁移文件。SQLite 重建对象表时保留主键及关联清单，在数据复制期间隔离回收触发器，完成后检查外键和引用。PostgreSQL 在事务中回填、替换约束并核对索引。停服备份数据库、打包目录和会话文件，先用副本演练。回退使用与旧程序匹配的备份。上线后若已写入新版本，先保全新目录和文件，不得直接覆盖。
- 以相同硬件和数据集对比当前基线，分别测未启用桶、已启用桶、单键大量历史版。对比 PUT、HEAD、列表、指定版本读取和批删的吞吐、p95、查询计划及数据库体积。SQLite 保持 WAL 和 `synchronous=FULL`。检查普通列表跳过历史、版本翻页走索引、同存储恢复不读写 Telegram。

### 双后端验收用例

每个用例都通过同一套 S3 请求分别跑 SQLite 和真实 PostgreSQL。初始数据包括单个文件、共享块、未发出的本地打包文件、已完成及未完成的分片上传。

| 场景 | 必须观察到的结果 |
| --- | --- |
| 升级旧库 | 对象数量、ETag、元数据、校验和、分片边界和块引用不变，旧数据仍能读，待清理队列不增加 |
| 状态持久化 | 通过 API 开启或暂停，重启、运行 `doctor` 后读取状态，结果不变。另一个桶保持原状态 |
| 路由 A 切到 B | 切换前分别创建空上传、已写一部分的上传和待发送包。重启后旧上传的首次写入、重传、分片复制及旧包发送均使用 A，新 PUT 和新上传使用 B。两类对象可分别读取和回收 |
| 切换后缺失 A | 仅有一个未过期的空上传依赖 A 时也能诊断。终止或过期后，若已无其他引用，可以撤下 A。旧 GC 任务不会改投 B |
| 同键跨存储恢复 | 将 A 上的历史版复制回当前路由为 B 的同一键。新版本的实际数据写入 B，旧版继续从 A 读取 |
| 删除再建同名桶 | 桶含历史版或仅剩标记时拒绝删桶。对允许删除并已清空的桶，重建后旧分片完成请求不能命中旧回执，旧桶的 API 配置不生效 |
| 权限 | 桶级密钥能复制历史版恢复，不能删除指定版本、暂停保护或配置过期。混合批删返回逐项结果。公开链接追加 `versionId` 不得读取历史。对真实签名、预签名及跨桶复制分别测试 |
| 启用前写 A，启用后写 B、C，再普通删除 | 普通列表不显示该键，版本列表从新到旧为删除标记、C、B、`null` 版本 A。按版本读 A 或 B 返回原字节 |
| 恢复 | 删除当前标记后 C 再次可见。将 B 复制到同键会创建新版本 D，旧 B 和 C 仍可读 |
| 暂停后覆盖、删除，再启用 | 只有 `null` 位置被替换，已编号的历史版本仍在，重新启用后的写入得到新 ID |
| 分片并发与重试 | 先发起 A 再发起 B，先完成 B 再完成 A。启用版本控制时 B 仍为当前版，重试完成 A 得到原 ID，版本数不增加 |
| 条件写与失败 | 两个客户端并发执行 `If-None-Match: *` 只有一个成功。失败的 PUT、校验失败、事务回滚或中断上传均不留下新版本 |
| 分页与批量删除 | 以每页 1 或 2 项遍历同键版本、标记和目录前缀，静态集合无漏项重项。混合批删逐项报告版本、标记和权限错误 |
| 物理存储 | 删除某一版不影响其他版本、同存储复制、打包内其他对象、未完成分片或正在下载的内容。最后一份持久引用消失才入队，最后一个读租约释放后才执行物理清理 |

## 后续 P0 和 P1

| 阶段 | 工作范围 | 验收重点 |
| --- | --- | --- |
| P0 客户端接入 | [ListBuckets](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListBuckets.html) 分页、前缀、区域过滤，ListObjects 的 Owner 和 V2 的 FetchOwner。盘点 ACL、加密、Policy、生命周期等探测请求 | 先按凭据限定桶，再过滤、分页。返回实际状态，区分未配置、未实现与无权限 |
| P0 标签 | 对象与桶的 Get、Put、Delete Tagging，上传标签、复制时 COPY 与 REPLACE 指令。按内部版本主键保存对象标签 | 同键各版本独立，重复标签键和[超过 10 个对象标签](https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-tagging.html)的请求失败。改标签不生成内容版本，不触发 Telegram 上传 |
| P0 访问控制 | 定义桶所有权、最小 ACL 兼容和 Public Access Block。明确客户端发送 `private` 时的行为，与 [Bucket owner enforced](https://docs.aws.amazon.com/AmazonS3/latest/userguide/acl-overview.html) 的严格语义分开说明 | 全部读写路径执行相同限制。拒绝无法落实的授权，公开访问阻断策略覆盖匿名读取、复制和表单上传 |
| P0 浏览器直传 | [Presigned POST](https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-HTTPPOSTConstructPolicy.html) 复用上传、版本和限流路径。验证签名、过期、桶、键前缀、表单字段、内容类型、实际文件长度，处理成功状态和跳转 | 过期、越权、超限或字段不符不发布对象。检查 CORS、流式上传和取消清理 |
| P1 生命周期 | 在现有维护任务中增加按前缀、标签、大小筛选的当前版到期、历史版到期、过期标记清理与未完成分片终止 | [历史保留期](https://docs.aws.amazon.com/AmazonS3/latest/userguide/intro-lifecycle-rules.html)从成为非当前版算。先预览，分批复核再执行。明确与现有 `multipart_ttl_hours` 的优先级，避免双重清理 |
| P1 桶策略 | 限定 Principal、Action、Resource、Condition 子集，显式拒绝优先，不支持的语法整份拒绝 | 覆盖版本操作、批量删除逐项授权、COPY 源和目标、匿名访问。桶级密钥不能借策略跨桶 |
| P1 服务端加密 | 优先评估 SSE-S3。独立设计密钥托管、备份、轮换、认证分块和现有明文的迁移方式 | 覆盖 Range、分片、打包、同存储共享、跨存储复制和历史恢复。密钥丢失或校验失败时禁止返回未验证的内容 |

SSE-C、外部 KMS、Object Lock、Legal Hold、IAM 和复制留待单独评估。Telegram 管理员仍能直接删除消息，版本控制无法替代独立备份。
