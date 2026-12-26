# tg2s3

[English](README.md) · **简体中文**

[![CI](https://github.com/zephyrixel/tg2s3/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/zephyrixel/tg2s3/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/zephyrixel/tg2s3)](https://github.com/zephyrixel/tg2s3/releases/latest)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

tg2s3 把 Telegram 私有超级群组或频道变成兼容 S3 的对象存储。它以单个 Rust 进程运行，将对象拆分成文件发送到 Telegram，并在[目录数据库](docs/configuration.md#catalog-database)中记录对象键与消息的对应关系。默认使用 SQLite，也可[切换到 PostgreSQL](#数据库配置)。

- 直接使用现有 S3 客户端，支持 SigV4 签名、预签名 URL、[浏览器表单直传](#浏览器直传)、分片上传和按字节范围读取。
- [保留对象历史版本](#4-开启版本控制并恢复误删对象)，为桶或[指定版本添加标签](#5-给指定版本添加标签)。
- 为每个桶配置密钥、公开前缀和 Telegram 存储位置，也可通过 S3 API [阻止公开访问](#阻止公开访问)。
- 默认使用 Bot API。需要发送更大的文件或流式读取时，可切换到 MTProto。
- 可选用[小文件打包](docs/transfers.md#upload-packing)，减少发送到 Telegram 的消息数量。

> [!IMPORTANT]
> **请同时备份目录数据库和本地数据目录。** 仅凭 Telegram 消息无法重建对象索引。对于已确认写入的数据，尚未上传的本地打包文件可能是唯一副本。
> 对象以明文存储在聊天中，请在上传前加密敏感文件。

## 快速开始

安装 Docker Compose，通过 [BotFather](https://t.me/BotFather) 创建机器人，并准备一个私有超级群组或频道。将机器人设为管理员，授予发送和删除消息的权限，并关闭消息自动删除功能。

### 1. 准备配置文件

```sh
git clone https://github.com/zephyrixel/tg2s3.git
cd tg2s3
cp -n config.example.toml config.toml
chmod 600 config.toml
```

修改 `config.toml` 中已有的字段。第 3 步将通过 S3 API 创建私有桶 `assets`。[存储路由](#存储路由)只决定新写入的位置。

| 字段 | 填写内容 |
| --- | --- |
| `listen` | 在容器内设为 `"0.0.0.0:9000"` |
| `telegram.bot_token` | BotFather 提供的机器人令牌 |
| `telegram.chat_id` | 超级群组或频道的数字 ID，保留开头的负号 |
| `s3.access_key` | 自定义的 S3 访问密钥 ID |
| `s3.secret_key` | 随机生成的密钥，可用 `openssl rand -hex 32` 生成 |

### 2. 启动网关

Compose 默认使用指定版本的 [GHCR 镜像](https://github.com/zephyrixel/tg2s3/pkgs/container/tg2s3)，将宿主机端口绑定到 `127.0.0.1:9000`。当前固定的 `0.1.0` 镜像支持默认 SQLite 配置。使用版本控制、标签、分页列桶、访问控制、表单直传、新版数据库配置或命名存储路由时，请把下方第一行命令换成 `docker compose build tg2s3`，从当前源码构建。

在 Linux 上，使用 `acl` 软件包提供的 `setfacl` 授予容器用户读取配置文件的权限。使用 Docker Desktop 时，请通过宿主机的文件共享设置授权，跳过下面以 `uid=` 和 `setfacl` 开头的两行。

```sh
docker compose pull tg2s3 || docker compose build tg2s3
uid=$(docker compose run --rm --no-deps --entrypoint id tg2s3 -u)
setfacl -m "u:$uid:r" config.toml
docker compose up -d --no-build --wait
curl -fsS http://127.0.0.1:9000/readyz
```

如果启动失败，运行 `docker compose logs tg2s3` 查看日志。升级时保留 `tg2s3-data` 数据卷。同一份目录数据库只能由一个服务实例使用。使用 PostgreSQL 时，请同时备份数据库和本地数据目录。

### 3. 上传并读取对象

用 AWS CLI 创建名为 `tg2s3` 的配置。输入 `config.toml` 中的 `s3.access_key` 和 `s3.secret_key`，区域填写 `us-east-1`。机器人令牌仅供服务端使用。

```sh
aws configure --profile tg2s3
endpoint=http://127.0.0.1:9000
aws --profile tg2s3 --endpoint-url "$endpoint" s3api create-bucket --bucket assets
printf 'hello from tg2s3\n' > hello.txt
aws --profile tg2s3 --endpoint-url "$endpoint" s3 cp hello.txt s3://assets/hello.txt
aws --profile tg2s3 --endpoint-url "$endpoint" s3 cp s3://assets/hello.txt -
```

最后一条命令应输出 `hello from tg2s3`。

### 4. 开启版本控制并恢复误删对象

新桶和升级后的旧桶默认都未开启版本控制。用全局密钥为 `assets` 开启保护。状态保存在数据库中，重启后仍然生效。

```sh
aws --profile tg2s3 --endpoint-url "$endpoint" s3api put-bucket-versioning \
  --bucket assets --versioning-configuration Status=Enabled
aws --profile tg2s3 --endpoint-url "$endpoint" s3api list-object-versions \
  --bucket assets --prefix hello.txt
```

开启后，覆盖会保留旧版，普通删除会写入删除标记。若要恢复，从 `Versions` 中找到键名完全匹配的数据版，将它复制回原键。上一步上传的 `hello.txt` 在开启前已经存在，版本号是字面值 `null`。恢复其他版本时请换成列出的 `VersionId`。

```sh
aws --profile tg2s3 --endpoint-url "$endpoint" s3api copy-object \
  --bucket assets --key hello.txt --copy-source 'assets/hello.txt?versionId=null'
```

桶级密钥可以读取和复制历史版本。只有全局密钥能改变版本状态或指定版本永久删除。历史不会自动过期。**暂停后，普通写入和删除仍会永久替换 `null` 版。** 升级前请停服备份数据库和数据目录。详见[版本语义、权限与升级说明](docs/versioning.zh-CN.md)。

### 5. 给指定版本添加标签

用同一套凭据可以[分页列桶](docs/s3.md#listing-buckets-and-owners)、管理桶标签，或给某个数据版本添加标签。以下命令会替换 `hello.txt` 原始版本（`null`）的全部标签。省略 `--version-id` 则操作当前版本。

```sh
aws --profile tg2s3 --endpoint-url "$endpoint" s3api put-object-tagging \
  --bucket assets --key hello.txt --version-id null --tagging 'TagSet=[{Key=stage,Value=review}]'
aws --profile tg2s3 --endpoint-url "$endpoint" s3api get-object-tagging \
  --bucket assets --key hello.txt --version-id null
```

修改标签不创建版本，也不重新上传文件。每个桶最多 50 个标签，每个对象版本最多 10 个。复制恢复默认继承源版本的标签。详见[上传和复制时的标签规则](docs/s3.md#bucket-and-object-tags)。

## 阻止公开访问

需要临时关停公开链接时，用全局密钥对桶设置 Public Access Block。以下命令会替换该桶的全部四项设置，重启后仍然有效。

```sh
aws --profile tg2s3 --endpoint-url "$endpoint" s3api put-public-access-block \
  --bucket assets --public-access-block-configuration \
  BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
aws --profile tg2s3 --endpoint-url "$endpoint" s3api get-public-access-block --bucket assets
```

其中 `RestrictPublicBuckets=true` 会阻止网关上的匿名请求，包括 TOML 允许的公开读取。签名请求和有效的预签名链接仍可使用。已缓存的内容需在 CDN 单独清除。桶级密钥可以查看配置，只有全局密钥可修改配置或删除已配置的桶。删除配置会恢复原有 TOML 规则。

每个目录只有一个所有者。兼容旧版 rclone 的 `private` 和 `bucket-owner-full-control`，拒绝公开 ACL 和自定义授权。详见[访问控制与兼容性](docs/s3.md#ownership-and-public-access)。

## 浏览器直传

服务端通过 boto3 的 `generate_presigned_post` 指定桶、键前缀、有效期和大小上限。浏览器把签名字段写入 `FormData`，最后追加 `file`，直接提交给网关。密钥留在服务端。上传成功后沿用桶的版本控制和对象标签规则。参见[服务端和浏览器示例](docs/s3.md#browser-uploads)。

Bot API 会按块使用临时磁盘空间。请为并发上传预留[暂存配额](docs/transfers.md#uploads-and-downloads)。MTProto 无需该配额。

## 存储路由

只有一个存储时，填写 `[telegram]` 即可。多桶可以共用同一份命名存储配置。下面的两个桶共用 `media`，只有 `photos` 显式开启了打包。

```toml
[stores.media]
chat_id = -1002222222222

[routes.photos]
store = "media"
packing = true

[routes."video.files"]
store = "media"
```

- 桶名精确匹配。没有匹配规则时使用默认 `[telegram]`。省略全局 `chat_id` 并为各命名存储指定聊天后，未匹配的建桶请求返回 `403 AccessDenied`。规则中写错存储名会导致启动失败。
- 配置不会创建桶。已有桶保留，删除后重启不会重建。旧版 `[buckets.NAME.telegram]` 可迁移到同名 `[stores.NAME]`，再通过 `[routes.NAME]` 引用。桶级密钥和公开读取规则仍放在 `[buckets.NAME]`。
- 修改路由并重启后，新上传走新存储，已发起的分片上传继续使用原存储。旧数据不会自动搬迁。保留旧存储配置，供读取、打包和清理使用。

## 数据库配置

不配置 `[database]` 时，SQLite 默认写入 `<data_dir>/tg2s3.sqlite3`，使用 WAL 和 `synchronous=FULL`。自定义路径相对于配置文件所在目录解析。升级时若原来设置了顶层 `db_path`，将原值移到下面的 `path`。

```toml
[database]
backend = "sqlite"
path = "data/catalog.sqlite3"
```

使用 PostgreSQL 13+ 时，改用以下配置。先创建 UTF-8 数据库，并让服务账号拥有 `tg2s3` schema 或有权创建它。密码可直接填写，无需 URL 编码。

```toml
[database]
backend = "postgres"
host = "db.example.org"  # 默认 localhost
port = 5432              # 可省略
name = "tg2s3"
user = "tg2s3"
password = 'replace-me'
sslmode = "verify-full"
```

已有连接串时，保留 `backend = "postgres"`，其余字段换为 `url = "postgresql://user:password@host/tg2s3"`。两种写法不能混用。

服务运行时，SQLite 使用 1 个写连接和最多 7 个读连接。PostgreSQL 最多使用 9 个连接，其中 1 个持有实例锁，1 个执行需要串行化的目录事务，其余 7 个可并行处理读取和独立写入。

**切换数据库不会迁移已有对象索引。** 切换前请停服并备份。详见[数据库配置和备份](docs/configuration.md#catalog-database)。

## 其他安装方式

[GitHub Releases](https://github.com/zephyrixel/tg2s3/releases/latest) 提供 Linux AMD64 和 ARM64 二进制包、Docker 离线镜像和 SHA-256 校验和。如何验证下载文件和离线导入镜像，请参阅[安装指南](docs/installation.md)。

从源码构建需要 Rust 1.96 或更高版本。按上文填写配置，直接在本机运行时保留 `listen = "127.0.0.1:9000"`。

```sh
cargo build --release --locked
./target/release/tg2s3 doctor
./target/release/tg2s3 serve
```

## 详细文档（英文）

| 指南 | 内容 |
| --- | --- |
| [配置](docs/configuration.md) | 多存储桶、密钥权限范围、Docker、本地 Bot API 和 MTProto |
| [S3 API 与客户端](docs/s3.md) | 支持的操作、限制、rclone、Cloudreve、CORS 和反向代理 |
| [数据传输](docs/transfers.md) | 打包、并发、超时、磁盘占用和限流 |
| [运维与恢复](docs/operations.md) | 日志、备份、升级、数据库维护、垃圾回收和数据恢复 |

目前不支持自定义 ACL、桶策略、服务端加密和对象锁定（Object Lock）。接入客户端前请查看 [S3 兼容性说明](docs/s3.md#compatibility)。后续计划见[S3 兼容性路线图](docs/s3-roadmap.zh-CN.md)。

## 参与贡献

本地检查和发布流程见[贡献指南](CONTRIBUTING.md)。如发现安全漏洞，请按照[安全政策](SECURITY.md)私下报告。

本项目采用 [MIT 许可证](LICENSE)。
