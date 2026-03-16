# MyScale 健康巡检脚本

check_myscale.py 是一个 MyScale 核心健康巡检脚本，用于对数据库实例执行多项核心健康检查。

- 部分 check 支持 warning / critical 阈值
- 支持一次执行多个 check

## 依赖
- python ≥ 3.8
- clickhouse-connect
- PyYAML

在需要执行巡检脚本的机器节点上安装依赖：
```bash
pip install -r requirements.txt
```

## 功能特性
✅ 基于 clickhouse-connect，无 ClickHouse Server 依赖
✅ 支持 多个巡检项一次执行
✅ 每个巡检项封装为独立函数，易扩展
✅ 适用于 MyScale 集群的日常巡检

## 支持的巡检项（Checks）
| Check 名称            | 说明                             |
| ------------------- | ------------------------------ |
| `cpu`               | CPU 使用                      |
| `memory`            | 内存使用                      |
| `longest_query`     | 当前运行时间最长的查询                    |
| `connections`       | 当前连接数                          |
| `disks`             | 磁盘使用情况                         |
| `users`             | 活跃用户数和用户名                    |
| `replication_queue` | 复制队列积压                         |
| `merge`             | 当前最慢的 merge / mutation         |
| `parts_count`       | 表的 part 数量                     |
| `vector_memory`     | 向量索引内存使用情况                |
| `replicas`          | 副本的状态、副本队列老化              |
| `fetches`           | 副本的慢拉取                       |
| `mutations`         | 未完成的 mutations                |

## 使用方法
### 基本用法
```bash
python check_myscale.py \
  --host localhost \
  --port 8123 \
  --user default \
  --password "" \
  --check cpu
```
### 一次执行多个巡检项（推荐）
```bash
python check_myscale.py \
  --check cpu memory connections merge
```
说明：
- --check 支持多个值
- 按顺序执行

### 执行所有的巡检项
```bash
python check_myscale.py --check all
```

### 参数说明
| 参数           | 说明                 | 默认值         |
| ------------ | ------------------ | ----------- |
| `--host`     | MyScaleDB 主机      | `localhost` |
| `--port`     | MyScaleDB HTTP 端口 | `8123`      |
| `--user`     | 用户名                | `default`   |
| `--password` | 密码                 | 空           |
| `--check`    | 要执行的巡检项（可多个） |   `all`   |
| `--warning`  | warning 阈值         | `70`        |
| `--critical` | critical 阈值        | `90`        |

### 设置阈值
```bash
python check_myscale.py \
  --check cpu \
  --warning 70 \
  --critical 90
```
- --warning：告警阈值
- --critical：严重告警阈值
- 阈值含义由具体 check 决定。示例中告警阈值是 cpu 超过 70%，严重告警阈值是 90%。
- 不同 check 单独的默认阈值在 config.yml 里配置。

### 输出示例
采用 Nagios 兼容输出格式：
```text
STATUS: message | metric=value;warning;critical;

有的巡检项还会包含详细的信息，例如 disks 磁盘的输出示例包含磁盘的基本信息。
```
#### 单项巡检
```text
OK: OS CPU Usage (Userspace + Kernal) 1.0 | CPU Usage=1.0;70;90;

cpu 输出内容说明：
OK：代表 CPU 巡检的状态，表示指标在安全范围内。
OS CPU Usage (Userspace + Kernal) 1.0：代表 当前的 CPU 使用率是 1.0%。
| 后面是巡检指标的值 1.0，当前的 warning 阈值 70 和 critical 阈值 90。
```

```text
disk: name=default, type=Local, free_space=58.62 GiB, total_space=456.89 GiB
OK: disk name: default with free space ratio 12.8 | free_ratio=12.8;10;5;

disks 磁盘空间巡检的输出内容说明：
第一行：磁盘基础信息。字段说明：
name - 磁盘名称，type - 磁盘类型（Local / S3 等），free_space - 当前可用空间，total_space - 磁盘总容量。

第二行：巡检结果
当前磁盘 default 的剩余空间比例为 12.8%，warning 阈值和 critical 阈值分别是 10% 和 5%。
```

### 多项巡检
```text
OK: OS CPU Usage (Userspace + Kernal) 1.0 | CPU Usage=1.0;70;90;
disk: name=default, type=Local, free_space=198.65 GiB, total_space=456.89 GiB
OK: disk name: default with free space ratio 12.8 | free_ratio=12.8;10;5;
```

### 所有巡检项的输出说明
#### cpu
当前主机 CPU 使用率（User + System）
```
OK: OS CPU Usage (Userspace + Kernal) 35.4 | CPU Usage=35.4;70;90;
```
阈值语义：
- 单位：百分比 (%)
- 数值越大越危险

#### memory
内存使用比例

```
WARNING: Tracked memory: 8.2 GiB, physical memory used: 9.1 GiB, total memory on the host system: 16 GiB | memory_ratio=51.2;80;95;
```
阈值语义：
- 单位：百分比 (%)
- 数值越大越危险

#### longest_query
当前正在执行的最长查询时间

```
CRITICAL: Longest query running 120s | elapsed_seconds=120;30;60;
```
阈值语义：
- 单位：秒
- 数值越大越危险

#### connections
当前活跃连接数（TCP + HTTP）

```
OK: Active connections 1 | connections=1;80;100;
```
阈值语义：
- 单位：数量
- 数值越大越危险

#### disks
磁盘剩余空间比例

```
disk: name=default, type=Local, free_space=58.62 GiB, total_space=456.89 GiB
OK: disk name: default with free space ratio 12.8 | free_ratio=12.8;10;5;
```
阈值语义：
- 单位：百分比 (%)
- 数值越小越危险

#### users
当前活跃用户数量

```
OK: Active users: 2 [default,admin] | user_count=2;80;100;
```
阈值语义：
- 单位：数量
- 数值越大越危险

#### replication_queue
副本最大队列长度

```
OK: Replication max queue size 25 | ReplicasMaxQueueSize=25;50;80;
```
阈值语义：
- 单位：数量
- 数值越大越危险

#### merge
当前最慢的 merge 或 mutation

```
WARNING: Slowest mutation 320s in db.table (result part=...) | elapsed=320;300;900;
```

如果没有 merge/mutation：
```
No merge/mutation running
```

阈值语义：
- 单位：秒
- 数值越大越危险

#### parts_count
单表最大 active parts 数量

```
WARNING: Largest active parts 850 in table default.t | parts_count=850;800;1000;
```
阈值语义：
- 单位：数量
- 数值越大越危险

#### vector_memory
向量索引总内存占用

```
Vector index total memory usages 3.2 GiB
```
当前不参与阈值判断，仅信息展示。

#### replicas
副本异常状态检查：session 过期、readonly 状态、队列积压时间

```
CRITICAL: Table db.table is session expired | is_session_expired=1;1;1;
WARNING: Table db.table has oldest operation in queue: 450s | queue_oldest_seconds=450;300;900;
```
阈值语义：
- session_expired：立即 CRITICAL
- readonly：立即 CRITICAL
- queue_oldest_seconds：单位是秒，数值越大越危险

#### fetches
副本拉取操作耗时

```
Fetching part xxx from source replica '/path' for table db.table has elapsed 120s
OK: Table db.table has the longest fetching: 120s | elapsed_seconds=120;300;900;
```
阈值语义：
- 单位：秒
- 数值越大越危险

#### mutations
未完成的 mutations 数量

```
Uncompleted mutations 3 with 10 parts to do in table db.table
OK: Table db.table has the most uncompleted mutations: 3 | mutations=3;100;300;
```
如果全部完成：
```
OK: All mutations are completed
```
阈值语义：
- 单位：数量
- 数值越大越危险


## 扩展新巡检项
1. 新增一个 check_xxx(client, warning, critical) 函数
2. 返回 Nagios 风格退出码
3. ALL_CHECKS 和 checks 字典中新增 xxx 和函数的映射关系
