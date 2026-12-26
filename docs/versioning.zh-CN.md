# 对象版本控制设计

[返回 S3 兼容性规划](s3-roadmap.zh-CN.md) · [当前可用接口](s3.md#compatibility)

本文说明版本控制和按版本保存标签的实现。服务采用单进程，支持 SQLite 和 PostgreSQL。版本控制只改变目录记录的发布、选择和保留方式。Telegram 仍负责存放数据块，无需为开启版本控制搬运已有数据。

## 1. 开启与恢复

首次使用请参阅[中文快速入门](../README.zh-CN.md#4-开启版本控制并恢复误删对象)。生产环境建议先用测试桶演练下方流程。

新桶和升级后的旧桶均保持未配置。管理员用 [PutBucketVersioning](https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketVersioning.html) 修改状态。重复提交相同状态不重写对象。启用后只能暂停或重新启用，不能回到未配置。通过 [GetBucketVersioning](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketVersioning.html) 查询，未配置时响应 XML 省略 Status。重启、`init`、`doctor` 不修改状态。不支持的 MFA Delete 设置须在写入前报错。

| 桶状态 | PUT、COPY 到目标、完成分片 | 未指定版本的 DELETE |
| --- | --- | --- |
| 未配置 | 替换唯一的 `null` 版。保留现有响应，通常省略版本头 | 移除当前对象，缺失时保持幂等 |
| Enabled | 新建编号版本，所有旧数据和标记保留 | 新建带独立编号的删除标记。重复删除继续创建标记 |
| Suspended | 替换或创建唯一的 `null` 版，保留所有编号版本 | 移除已有 `null` 版，创建 `null` 删除标记，保留所有编号版本 |

开启只改桶状态，已有数据保留字面值 `null`。暂停后即使旧的 `null` 已经是历史版，普通写入或删除仍可能永久替换它。**需要持续防误删的桶应保持 Enabled。** 参见 [S3 版本状态](https://docs.aws.amazon.com/AmazonS3/latest/userguide/Versioning.html)、[暂停后的写入](https://docs.aws.amazon.com/AmazonS3/latest/userguide/AddingObjectstoVersionSuspendedBuckets.html)、[暂停后的删除](https://docs.aws.amazon.com/AmazonS3/latest/userguide/DeletingObjectsfromVersioningSuspendedBuckets.html)和[重复删除](https://docs.aws.amazon.com/AmazonS3/latest/userguide/ManagingDelMarkers.html)。

### 版本和权限

请求使用 `VersionSelector::Current` 或 `Exact(VersionId)`。版本号使用 `VersionId::Null` 或 `Numbered(Uuid)`。参数缺省、显式 `versionId=null`、空字符串是三种输入。空值或重复选择器在写入前拒绝，不得退化成普通删除。响应中省略版本号和返回字符串 `null` 也要分别保留，包括分片完成回执。

| 操作 | 全局签名密钥 | 桶级签名密钥 | 公开读取 |
| --- | --- | --- | --- |
| 读取当前对象 | 允许 | 仅本桶 | 仅公开范围 |
| 查询版本状态、列举和读取历史版本 | 允许 | 仅本桶 | 拒绝 |
| 查询、替换或清空桶标签和数据版本标签 | 允许 | 仅本桶 | 拒绝 |
| 上传、复制历史版进行恢复、普通删除 | 允许 | 仅本桶 | 拒绝 |
| 显式指定版本永久删除，含标记和 `null` | 允许 | 拒绝 | 拒绝 |
| 设置版本状态、删除已配置版本状态的空桶 | 允许 | 拒绝 | 拒绝 |

这是 tg2s3 的本地授权方案，参考 [S3 操作权限划分](https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-with-s3-policy-actions.html)。预签名请求继承签名密钥范围。桶级密钥可[复制旧版到原键](https://docs.aws.amazon.com/AmazonS3/latest/userguide/RestoringPreviousVersions.html)恢复数据。移除标记由管理员执行。单独使用桶级密钥的部署，管理操作需另配全局密钥。

预签名链接应在签名前包含 `versionId`。公开读只允许读取当前数据。隔离测试模式 `allow_anonymous=true` 允许普通写入和删除，不能列举或读取指定版本、操作版本状态或删除已配置版本状态的桶。

### 两种恢复方式

- **复制恢复**　从 `ListObjectVersions` 的 `Versions` 中选择键名完全匹配的数据版，可先带 `--version-id` 下载核对。在 Enabled 状态用 `CopyObject` 把它复制回原键，就能保留原有记录并生成新当前版。这也是桶级密钥可用的恢复方式。
- **移除删除标记**　全局管理员可以在 `DeleteMarkers` 中核对当前标记的 ID，再用 `delete-object --version-id` 精确移除。下一条记录成为当前版。如果它也是标记，普通读取仍为 404。**指定数据版本的 ID 会永久删除该版。**

历史版本没有自动到期时间。清空可见对象后仍有版本、标记或上传时，删桶会返回 `BucketNotEmpty`。版本控制依赖目录和原始数据块，无法恢复被聊天管理员直接移除的消息。

## 2. 模块分工

| 位置 | 职责 |
| --- | --- |
| [版本类型](../src/model/version.rs)、[访问检查](../src/s3/access.rs)、[错误响应](../src/s3/response.rs) | 区分当前版、字面值 null 和编号版，检查操作权限，保留错误响应头 |
| [版本发布和删除](../src/db/version.rs)、[清单发布](../src/db/publication.rs) | 在同一写事务中切换当前版、挂接数据块、持久化分片回执和释放暂存引用 |
| [快照读取](../src/db/read.rs)、[复制](../src/engine/copy.rs) | 在选定版本上读取元数据、分片和块。跨存储复制沿用读取租约和传输管线 |
| [版本列表](../src/db/version_listing.rs)、[XML 输出](../src/s3/versions.rs) | 按索引顺序合并数据、标记与目录，生成游标和有序 XML |
| [打包](../src/db/packs/append.rs)、[回收](../src/db/gc.rs)、[检查](../src/db/inspection.rs) | 按桶 ID 隔离包，根据块引用和租约回收，显式检查版本一致性 |

## 3. 目录设计

| 表 | 字段与约束 | 设计理由 |
| --- | --- | --- |
| `buckets` | 不复用的数值主键 `id`，`name` 唯一。`versioning` 为 SQL NULL、Enabled 或 Suspended。`last_order` 为初始值 0 的有符号 64 位整数 | 名称用于外部寻址和 TOML 匹配，ID 用于关联及防止旧请求写入同名新桶 |
| `objects` | 一行代表数据版本或删除标记。保留 `id` 和现有 16 字节 `generation`，增加 `bucket_id, numbered, is_marker, sort_order, noncurrent_since`。两个标志限定为 0 或 1 | `numbered=1` 时将不可变的 generation 编为 32 位小写十六进制版本号。其余对外为 `null`，内部仍有独立 generation 检测并发替换。无需再保存一份长文本版本号 |
| `object_parts`、`object_blocks` | 沿用指向 `objects.id` 的外键和块反向索引 | 转为历史只改一行。删除具体版本时才级联释放清单。标记没有块、分片、ETag 或标签，零字节数据仍是数据版 |
| `multipart_uploads` | 按 `bucket_id` 关联，保留 `target_storage_id`。分片上传另存发起时的 `sort_order` | 目标固定，发布时复核桶状态。普通 PUT 的临时预留无需发起顺序 |
| `multipart_receipts` | 按 `bucket_id` 关联，保存首次成功返回的版本号，允许 SQL NULL。保留现有指纹和有效期 | 重试按原始响应重放，即使该版后来已删除。不能把回执外键指向可被永久删除的版本 |
| `catalog_identity` | 单行保存随机生成的 `owner_id`。PostgreSQL 另有独立的 `pack_id` | 更换密钥或切换存储时所有者不变。响应只返回 Owner ID |
| `bucket_cors`、`bucket_tags` | 按 `bucket_id` 关联，随桶删除。标签主键为 `(bucket_id, key)` | 同名桶重建不会继承旧设置 |
| `object_tags` | 主键为 `(object_id, key)`，外键指向 `objects.id`，随版本删除 | 标签与数据块独立。修改标签不改变版本号、ETag 或修改时间 |
| `local_packs` | 使用可空的 `bucket_id`，删桶后解除关联。选择可追加包时同时匹配桶 ID、上传通道、存储和协议 | 同名新桶不能向旧包追加。待发送文件与清理任务继续跟随原始块 |
| 存储绑定、数据块、发送尝试、GC 队列 | 沿用现有主键和物理位置。存储绑定不随删桶删除 | 一个块可被不同版本、不同对象和打包内容共享。保持未知发送结果可追查 |

`noncurrent_since IS NULL` 表示当前版，包括当前删除标记。每个非空版本集合必须恰有一个当前版。唯一索引限制上限，事务负责保持下限。标记用显式标志判断，数据列的可空性和 CHECK 约束随迁移调整。写事务内禁止给标记写入清单。SQLite 对象键保持 BINARY，PostgreSQL 保持 `COLLATE "C"`。

```sql
CREATE UNIQUE INDEX current_version ON objects(bucket_id, object_key)
    WHERE noncurrent_since IS NULL;
CREATE INDEX visible_keys ON objects(bucket_id, object_key)
    WHERE noncurrent_since IS NULL AND is_marker=0;
CREATE UNIQUE INDEX null_version ON objects(bucket_id, object_key)
    WHERE numbered = 0;
CREATE UNIQUE INDEX numbered_id ON objects(generation)
    WHERE numbered = 1;
CREATE UNIQUE INDEX version_listing ON objects(bucket_id, object_key, sort_order);
```

编号查找同时限定桶 ID、对象键和 `numbered=1`，不能只凭版本号授权。解码版本号后绑定二进制参数，避免对索引列做编码运算。当前、`null`、编号三类查询使用明确的索引谓词，共享结果解码。普通列表额外要求 `is_marker=0`。

### 排序和分页

桶内顺序号递减，越小越新。键和顺序都能用升序索引，一条元组比较即可从页尾继续。普通编号版本和删除标记在发布事务内取下一个顺序号。分片上传发起时预留两个相邻位置，第一个给该上传，第二个供之后仍未启用版本控制的普通写入使用。同键的这些普通写入只保留一个 `null` 版，可以共用后一个位置。这样无需对每次普通 PUT 更新桶计数器，也能保证跨启用时点完成的旧上传排在较新的普通写入之后。

- 普通 PUT、COPY 和删除标记按发布顺序。创建分片上传时预留顺序。Enabled 下完成时沿用，后发起的上传先完成也保持最新。早发起的上传晚完成时，若已有更新记录，则直接作为历史版写入并从发布时计历史保留期。参见 [S3 并发分片上传](https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpuoverview.html)。
- 未配置或暂停时完成上传，按提交顺序替换 `null`。在途切换状态采用提交时状态，目标存储仍为发起时的存储。混合普通写、标记和分片的顺序是项目约定。
- [ListObjectVersions](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectVersions.html) 以键升序、同键最新在前输出。只给 key-marker 时跳过该键。两个游标同时给出时，在同一快照中按桶、键和版本定位顺序，再执行下方查询。孤立的 version-id-marker 或已被永久移除的游标目标返回 InvalidArgument。此时客户端需要重新列举。
- 数据、标记、折叠后的 CommonPrefixes 共用一份 MaxKeys 预算。按前缀上下界检索，折叠目录使用现有 `key_successor` 跳到下一组。多取一项判断截断。对目录页尾、字面值 `null`、中文键、加号、百分号和 `encoding-type=url` 分别测试。禁止将版本号误当成偏移量。

```sql
SELECT object_key, sort_order, generation, numbered, is_marker, noncurrent_since
FROM objects
WHERE bucket_id = $1 AND (object_key, sort_order) > ($2, $3)
ORDER BY object_key, sort_order
LIMIT $4;
```

普通列表使用 `visible_keys`，可以跳过已删除的键及全部历史版本。版本列表通过元组比较进入联合索引的范围条件，深分页无需从第一页开始计数。额外索引会增加目录体积和写入成本，尤其是由大量空对象组成的桶。

## 4. 写事务和恢复

### 发布一次写入

1. 在接收传输时记录目标桶 ID，分片沿用发起时的记录。调用 Telegram、计算校验和和读取远端复制源都在目录写事务之外进行。沿用现有暂存和失败清理。
2. 在 [Catalog::write](../src/db/backend.rs) 内按 ID 复核桶、当前行、条件和发布状态。预检查只用于提前失败。删除标记在条件判断中视为不存在，不能拿历史版 ETag 代替当前值。
3. 根据状态和顺序确定本次是新当前版、迟到的历史版还是替换 `null`。需要切换当前版时，先让原当前版退出当前唯一索引，再写入新行。替换旧 `null` 时只移除确切行，保留所有编号版本。
4. 新建清单、关联数据块和分片边界。分片完成的版本号、ETag、校验和、请求指纹以及删除上传记录在同一事务提交。并发完成只有一次成功发布，重放命中回执不再分配版本。事务失败时原当前版和块引用保持原状。
5. 提交后根据实际释放的引用唤醒 GC。历史化、标记和重新提升当前版本不释放块。只有清单引用、分片引用、暂存归属和读取租约都解除后，才允许物理删除。

### 复制到同一键

- 先确定源是“当时的当前版”还是显式版本。保存源行的 `id + generation`，同存储复制在事务内复核。隐式当前源发生替换时沿用现有并发校验。显式源仍存在时，其他版本成为当前版不影响读取它。
- Enabled 下复制恢复一律插入新行。同存储用现有 `INSERT … SELECT` 复用分片和块，不重新上传。跨存储沿用带租约的流式复制，读取原块并写入当前目标，历史源保留。UploadPartCopy 使用分片上传固定的存储。
- 若复制源恰好就是即将被替换的 `null` 行且可共享清单，可以保留该行和块引用，更新 generation、元数据和当前状态。仅此场景允许原地替换。先删除源行会触发级联删除，破坏后续复制。
- 同键复制在 Enabled 下创建新版本，包括显式恢复历史版本。暂停后从同键历史 `null` 版恢复会将该行提升为当前版并刷新内部 generation。

### 删除和回收

- 普通删除按状态表处理。指定版本删除仅匹配目标桶、键和版本。删除历史版不切换当前版，删除当前版时在同一事务取剩余版本中排序最靠前的一行并清空 `noncurrent_since`。若该行仍为标记，普通读取继续返回 404。
- [DeleteObjects](https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html) 先校验整份 XML、数量、校验和以及任何会改变请求含义但尚未支持的字段。通过后按请求顺序处理每一项，逐项授权和判断条件。每批至多 1,000 项共用一次写事务，业务拒绝写入结果列表。数据库错误回滚整批，提交前不报告成功。测试 Quiet、重复键、标记 ID、部分失败和重试。
- 保留现有块反向索引、触发器、读取租约和 GC 队列。检查共享块、待发送包、跨存储复制和并发下载，确保不提前释放。桶中有任何数据版本、标记或在途上传均返回 `BucketNotEmpty`。

## 5. S3 协议验收

| 请求 | 需要验证的结果 |
| --- | --- |
| GET、[HEAD](https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html)、GetObjectAttributes | 返回选中版本对应的时间、ETag、校验和及分片。显式指定不存在的版本时 GET 返回 `NoSuchVersion`，当前键缺失时为 `NoSuchKey`。HEAD 保留状态和头，响应体为空 |
| GET、HEAD 遇到[删除标记](https://docs.aws.amazon.com/AmazonS3/latest/userguide/DeleteMarker.html) | 当前标记为 404，显式选择标记为 405 并带 Last-Modified。两者均带 `x-amz-delete-marker: true`。错误路径也要保留适用的版本头 |
| Get/Put/DeleteObjectTagging | 使用与 GET 相同的选版规则和标记错误。替换整个标签集，省略版本号时在写事务内选中当前版 |
| 上传和复制时的标签 | 分片发起时将标签保存在上传记录。发布时标签与版本一起提交，重试完成不会回写旧标签。复制默认继承所选版本的标签，`REPLACE` 独立于元数据指令，同键复用 `null` 行时也会清除旧标签 |
| PUT、CopyObject、CompleteMultipartUpload | 返回实际发布的 `x-amz-version-id`。复制响应还要分别核对 `x-amz-copy-source-version-id`。分片完成重试重放首次响应 |
| [CopyObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html)、[UploadPartCopy](https://docs.aws.amazon.com/AmazonS3/latest/API/API_UploadPartCopy.html) | 从 `x-amz-copy-source` 选择源版本，分别校验源读和目标写权限。测试带编码问号和斜杠的键、源条件、Range、跨桶复制。分片复制遇到当前标记为 404，显式标记为 400 |
| [DeleteObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html)、DeleteObjects | 分别核对创建的标记、删除已有标记、删除指定数据版的响应。批删中被拒绝的指定版本项不得转为普通删除。区分未给版本、字面值 `null` 和缺失目标 |
| [条件写](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html) | 当前为标记时 `If-None-Match: *` 可以写，`If-Match` 返回 404。已有数据但 ETag 不匹配返回 412。两个并发的仅在不存在时写入的请求至多一个成功，失败不产生历史记录 |
| ListObjects、V2、ListObjectVersions | 普通列表只含当前数据版。完整遍历时，每个键恰有一条记录的 IsLatest 为真，标记也参与判断。覆盖 MaxKeys 为 0、1、2，游标跨版本、目录和键，静态集合无漏项或重复 |
| 签名、预签名、公开链接 | HTTP 查询、复制源和批删 XML 使用同一版本语义。拒绝重复或不适用的版本参数。公开 URL 加版本号不能读取历史。验证路径式、虚拟主机式和 CORS 响应头暴露规则 |

### 处理 s3s 0.17 的版本列表

当前依赖的 `ListObjectVersionsOutput` 分别保存 CommonPrefixes、DeleteMarkers 和 Versions，默认 XML 序列化按类型分组。目录层返回一页有序条目，分页、IsLatest 和下页游标在拆分之前确定。对数据、标记、数据交替的同键历史，测试原始 XML 顺序以及 SDK 分组后的翻页结果。

请求仍由 `s3s` 负责路由、签名和授权。仅版本列表复用 `s3s::xml::Serializer` 与各条目类型按原顺序生成 XML。[protocol::serve](../src/s3/protocol.rs) 从响应扩展中取得有序 XML，只在请求成功时替换正文并更新 Content-Length。

## 6. 升级与回退

1. 停服并一起备份数据库、数据目录、待发送包和会话。先在副本演练。升级需要留出重建清单表、索引和写入 WAL 的磁盘空间。使用新版 `tg2s3 inspect` 检查旧目录。它不会写入或升级数据库，并会报告归属不确定的有效回执数量。
2. 使用新版 `tg2s3 doctor` 运行 [SQLite 迁移](../migrations/20261226020000_versioning.sql) 或 [PostgreSQL 迁移](../migrations/postgres/20261226020000_versioning.sql)。迁移保留对象、分片、清单、generation、时间和校验和。旧对象为唯一的当前 `null` 版。旧分片按桶内发起时间、上传 ID 分配顺序。旧对象修改时间晚于同键分片发起时间时，旧对象排在该分片之前。旧库时间精度仅到秒，同秒无法还原真实先后，迁移将已有对象视为先写入的基线，同秒发起的分片按上传 ID 稳定排序。
3. 旧回执只有桶名。只保留七日有效期内、完成时间严格晚于本次建桶时间的回执。早于或同秒完成的回执无法证明归属，升级后请先核对目标对象再重试。归属不明的旧包不再允许追加，已有块和待处理任务会保留。
4. 核对可见对象、历史数据、标记、共享块和 GC 状态，确认 `version anomalies` 与 `GC reference anomalies` 均为零。抽查读取、校验和、分片和续传。再按[恢复演练](s3-roadmap.zh-CN.md#首轮恢复演练)验证目标桶。
5. 回退时使用旧程序和同批备份。升级后若已发生写入，先单独保全这些新数据。不要把旧程序指向新目录。

## 7. 验证

[双库测试入口](s3-roadmap.zh-CN.md#p0-第一轮--版本控制已实现)覆盖签名请求、迁移、回滚、并发写、乱序完成、读取租约、同名重建和跨存储复制。按[贡献指南](../CONTRIBUTING.md)运行测试。PostgreSQL 专项测试需要具备建库权限的测试连接。Telegram 传输使用本地模拟端点。

### 本地性能抽测

对照组为 `be9dcb8` 的程序代码。两组都使用调试构建、单客户端、回环 HTTP、boto3 1.40.72 签名、未开启版本控制的桶。SQLite 保持 WAL 和 FULL，PostgreSQL 18.7 通过本机套接字连接。预置 5,000 个零字节对象和一个固定测试键，预热后重复 125 次。列表每次返回 100 项，测 50 次。批删每次请求 100 个不存在的键，测 30 次。表中为每秒请求数和 p95 毫秒数，包含客户端与序列化开销。样本只用于识别明显退化，不代表实际 Telegram 传输速度。

| 场景 | SQLite 旧版 | SQLite 本轮 | PostgreSQL 旧版 | PostgreSQL 本轮 |
| --- | --- | --- | --- | --- |
| PUT | 266 / 4.98 | 283 / 4.47 | 275 / 4.14 | 269 / 4.41 |
| HEAD | 427 / 2.60 | 423 / 2.72 | 404 / 2.86 | 438 / 2.50 |
| GET | 384 / 2.89 | 368 / 3.14 | 272 / 6.54 | 397 / 2.73 |
| ListObjectsV2 | 92 / 12.29 | 93 / 11.28 | 80 / 16.07 | 88 / 12.01 |
| DeleteObjects | 22 / 53.38 | 77 / 14.43 | 18 / 65.77 | 66 / 16.45 |

- **写入开销**　按 PostgreSQL 语句日志核对，计入事务开始和提交，排除后台任务。未开启时空对象 PUT 仍为 6 次数据库调用，开启后为 7 次。开启后同键 PUT 的 p95 在 SQLite 上为 4.60 毫秒，在 PostgreSQL 上为 5.73 毫秒。上述批删从 401 次数据库调用降到 103 次。
- **深分页**　另加一个有 10 万个编号版本的键和 10 万个只有删除标记的键。每页 10 项，首页与已翻过 99,900 版的页面中位延迟在 SQLite 上分别为 4.08 和 4.08 毫秒，在 PostgreSQL 上分别为 3.88 和 4.36 毫秒。执行计划均使用 `version_listing`。在只有标记的前缀中列普通对象，使用 `visible_keys` 后的中位延迟分别为 2.64 和 3.70 毫秒。
- **目录成本**　加入大量历史之前，SQLite 主库分配空间从 748 KiB 增至 1,032 KiB，PostgreSQL 的 `pg_total_relation_size('objects')` 从 1,232 KiB 增至 2,512 KiB。两者的统计口径不同。空对象让索引占比特别明显。按真实数据分布预留空间，另计 WAL、待发送包和版本保留的数据。
