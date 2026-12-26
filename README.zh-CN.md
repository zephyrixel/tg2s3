# tg2s3

[English](README.md) · **简体中文**

[![CI](https://github.com/zephyrixel/tg2s3/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/zephyrixel/tg2s3/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/zephyrixel/tg2s3)](https://github.com/zephyrixel/tg2s3/releases/latest)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

tg2s3 把 Telegram 私有超级群组或频道变成兼容 S3 的对象存储。它以单个 Rust 进程运行，将对象拆分成文件发送到 Telegram，并在本地 SQLite 数据库中记录对象键与消息的对应关系。

- 直接使用现有 S3 客户端，支持 SigV4 签名、预签名 URL、分片上传和按字节范围读取。
- 为每个存储桶单独配置访问密钥、公开可读的对象前缀和 Telegram 存储位置。
- 默认使用 Bot API。需要发送更大的文件或流式读取时，可切换到 MTProto。
- 可选用[小文件打包](docs/transfers.md#upload-packing)，减少发送到 Telegram 的消息数量。

> [!IMPORTANT]
> **请备份整个数据目录。** 仅凭 Telegram 消息无法重建对象索引。对于已确认写入的数据，尚未上传的本地打包文件可能是唯一副本。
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

修改 `config.toml` 中已有的字段。示例配置会在 `us-east-1` 区域创建名为 `assets` 的私有存储桶。

| 字段 | 填写内容 |
| --- | --- |
| `listen` | 在容器内设为 `"0.0.0.0:9000"` |
| `telegram.bot_token` | BotFather 提供的机器人令牌 |
| `telegram.chat_id` | 超级群组或频道的数字 ID，保留开头的负号 |
| `s3.access_key` | 自定义的 S3 访问密钥 ID |
| `s3.secret_key` | 随机生成的密钥，可用 `openssl rand -hex 32` 生成 |

### 2. 启动网关

Compose 默认使用指定版本的 [GHCR 镜像](https://github.com/zephyrixel/tg2s3/pkgs/container/tg2s3)，将宿主机端口绑定到 `127.0.0.1:9000`。

在 Linux 上，使用 `acl` 软件包提供的 `setfacl` 授予容器用户读取配置文件的权限。使用 Docker Desktop 时，请通过宿主机的文件共享设置授权，跳过下面以 `uid=` 和 `setfacl` 开头的两行。

```sh
docker compose pull tg2s3 || docker compose build tg2s3
uid=$(docker compose run --rm --no-deps --entrypoint id tg2s3 -u)
setfacl -m "u:$uid:r" config.toml
docker compose up -d --no-build --wait
curl -fsS http://127.0.0.1:9000/readyz
```

如果启动失败，运行 `docker compose logs tg2s3` 查看日志。升级时保留 `tg2s3-data` 数据卷。同一个 SQLite 数据库只能由一个服务实例使用。

### 3. 上传并读取对象

用 AWS CLI 创建名为 `tg2s3` 的配置。输入 `config.toml` 中的 `s3.access_key` 和 `s3.secret_key`，区域填写 `us-east-1`。机器人令牌仅供服务端使用。

```sh
aws configure --profile tg2s3
endpoint=http://127.0.0.1:9000
printf 'hello from tg2s3\n' > hello.txt
aws --profile tg2s3 --endpoint-url "$endpoint" s3 cp hello.txt s3://assets/hello.txt
aws --profile tg2s3 --endpoint-url "$endpoint" s3 cp s3://assets/hello.txt -
```

最后一条命令应输出 `hello from tg2s3`。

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
| [运维与恢复](docs/operations.md) | 日志、备份、升级、SQLite、垃圾回收和数据恢复 |

目前不支持 S3 版本控制、访问控制列表（ACL）、服务端加密和对象锁定（Object Lock）。接入客户端前请查看 [S3 兼容性说明](docs/s3.md#compatibility)。

## 参与贡献

本地检查和发布流程见[贡献指南](CONTRIBUTING.md)。如发现安全漏洞，请按照[安全政策](SECURITY.md)私下报告。

本项目采用 [MIT 许可证](LICENSE)。
