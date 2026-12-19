# Docker Compose 里 Postgres 容器 recreate 导致建库丢失 —— 解决方案

> 场景：memobase 官方 docker-compose（`pgvector/pg17` + `redis:7.4` + `api`）。
> 目标：在同一个 Postgres 实例里再建一个 `memobase_demo` 库，与官方 `memobase` 数据隔离。

---

## 一、问题现象

手动 `CREATE DATABASE memobase_demo` 之后，一旦 db 容器被 recreate（比如重新 `docker compose up`、改配置触发重建），
`memobase_demo` 库就消失，报错：

```
FATAL: database "memobase_demo" does not exist
```

## 二、根因

- Postgres 数据目录（`db/data`）在容器 recreate 时可能被换成**全新空目录**，于是重新 `initdb`。
- 官方 `memobase` 库的 10 张表能"复活"，是因为它们是 **api 启动时用 SQLAlchemy `create_all` 自动建的**。
- `memobase_demo` 是我们**手动执行的一次性 SQL** 建的，没有任何东西在 recreate 后自动重建它 → 丢。

一句话：**手动建库是「易失」的，容器一 recreate 就没了。**

## 三、解决方案：初始化脚本 init.sql

把建库 SQL 固化到 Postgres 的初始化目录 `/docker-entrypoint-initdb.d/`。
该目录下的 `.sql` 会在**数据目录为空、首次 initdb 时自动执行一次**。

### 1. 写 `db/init.sql`

```sql
-- 默认连接库 = POSTGRES_DB（即 memobase）

-- 官方库开 pgvector（api 的 user_events/user_event_gists 有 Vector 列）
CREATE EXTENSION IF NOT EXISTS vector;

-- 第二个库：自己的复刻数据，与官方 memobase 完全隔离
CREATE DATABASE memobase_demo;

-- 切到 memobase_demo，同样开 pgvector
\connect memobase_demo
CREATE EXTENSION IF NOT EXISTS vector;
```

### 2. 取消 compose 挂载注释

`docker-compose.yml` 的 db 服务 `volumes` 里，把注释行打开：

```yaml
    volumes:
      - ${DATABASE_LOCATION}:/var/lib/postgresql/data
      - ./db/init.sql:/docker-entrypoint-initdb.d/init.sql   # ← 取消这行注释
```

### 3. 重建（触发 init.sql 生效）

```bash
cd /tmp/memobase_src/src/server

docker compose down            # 停掉全部
rm -rf db/data                 # 删旧数据目录，强制重新 initdb
docker compose up -d --no-build  # --no-build 复用已 build 的 api 镜像，避免再拉 python 基础镜像
```

## 四、验证

```bash
# 应看到 memobase_demo 已自动建出
docker exec memobase-server-db psql -U memobase -d memobase -tAc \
  "SELECT datname FROM pg_database WHERE datname NOT LIKE 'template%' ORDER BY datname"
# → memobase / memobase_demo / postgres

# memobase_demo 已开启 vector
docker exec memobase-server-db psql -U memobase -d memobase_demo -tAc \
  "SELECT extname FROM pg_extension WHERE extname='vector'"
# → vector
```

## 五、关键注意事项（踩坑点）

1. **init.sql 只在「数据目录为空」时执行一次。** 数据目录已有数据时不会重新执行。
   → 所以**改了 init.sql 后，必须先删 `db/data` 再 up**，否则改动不生效。
2. **`CREATE DATABASE` 不能带 `IF NOT EXISTS`**（Postgres 不支持该语法），因此 init.sql 必须
   只跑一次；一旦数据目录有数据、脚本又被重复执行，会报"database already exists"。
   （好在 entrypoint 只在首次 initdb 执行，正常不会重复。）
3. **`--no-build` 很重要**：compose 里 api 有 `build:` 配置，直接 `up` 会尝试重新 build、
   去拉 `python:3.12-slim-bookworm` 基础镜像（国内易 Bad Gateway）。镜像已 build 过时用 `--no-build`。
4. **删 `db/data` 会清空库内已有数据**（包括官方 memobase 的测试数据）。官方表由 api 自动重建、
   数据是测试性的可接受；若是生产数据，先备份再删。
5. **连接串**（密码在 `.env` 的 `DATABASE_PASSWORD`）：
   - 官方：`postgresql://memobase:<密码>@localhost:15432/memobase`
   - 自用：`postgresql://memobase:<密码>@localhost:15432/memobase_demo`
6. **db/redis 镜像本地已有**（pgvector/pg17、redis:7.4），只有 api 需要 build python 基础镜像——
   这是之前 build 失败的真正原因，不是 pg/redis 的问题。

## 六、结论

- 需要持久化的建库/建扩展逻辑 → 写进 `init.sql`（随容器初始化自动执行）。
- 官方表的"自动重建"来自 api 的 `create_all`，跟手动建库是两条路，别混淆。
- 三个端口：api 8019 / db 15432 / redis 16379。
