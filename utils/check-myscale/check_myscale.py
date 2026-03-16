#!/usr/bin/env python3
import argparse
import os
import sys
import yaml
import clickhouse_connect

ROOT_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_CONFIG_PATH = os.path.join(ROOT_DIR, "config.yml")

# ---------- 工具函数 ----------

def nagios_status(value, warning=None, critical=None, inverse=False):
    """
    根据 value 返回 Nagios 状态

    value: 数值
    warning: 警告阈值
    critical: 严重阈值
    inverse: True 表示数值越小越危险（如磁盘剩余空间比例）
             False 表示数值越大越危险（默认）
    """
    if inverse:
        if critical is not None and value <= critical:
            return "CRITICAL", 2
        if warning is not None and value <= warning:
            return "WARNING", 1
    else:
        if critical is not None and value >= critical:
            return "CRITICAL", 2
        if warning is not None and value >= warning:
            return "WARNING", 1
    return "OK", 0


def print_output(status, message, metric, value, warning, critical):
    print(
        f"{status}: {message} | "
        f"{metric}={value};{warning};{critical};"
    )


# ---------- 巡检项 1：当前 CPU ----------

def check_cpu(client, warning, critical):
    value = client.query("""
        SELECT sum(value) AS OSCPUUsage
        FROM system.asynchronous_metrics
        WHERE metric in ('OSSystemTimeNormalized','OSUserTimeNormalized')
    """).result_rows[0][0]

    # 四舍五入到1为小数
    rounded_value = round(value * 100, 1)
    status, code = nagios_status(rounded_value, warning, critical)
    print_output(
        status,
        f"OS CPU Usage (Userspace + Kernal) {rounded_value}",
        "CPU Usage",
        rounded_value,
        warning,
        critical
    )
    return code

# ---------- 巡检项 2：内存使用 ----------

def check_memory(client, warning, critical):
    # 如果有结果就取第一行，否则默认 (0, 0)
    rows = client.query("""
        SELECT formatReadableSize(value) AS memory_tracked, value
        FROM system.metrics
        WHERE metric = 'MemoryTracking'
    """).result_rows
    tracked_value_r, tracked_value = rows[0] if rows else (0, 0)

    resident_value_r = client.query("""
        SELECT formatReadableSize(value) AS memory_resident
        FROM system.asynchronous_metrics
        WHERE metric = 'MemoryResident'
    """).result_rows[0][0] or 0

    rows = client.query("""
        SELECT formatReadableSize(value), value
        FROM system.asynchronous_metrics
        WHERE metric = 'OSMemoryTotal'
    """).result_rows
    os_memory_value_r, os_memory_value = rows[0] if rows else (0, 0)

    ratio = round(tracked_value / os_memory_value * 100, 1)
    status, code = nagios_status(ratio, warning, critical)
    print_output(
        status,
        f"Tracked memory: {tracked_value_r}, physical memory used: {resident_value_r}, total memory on the host system:{os_memory_value_r} (bytes)",
        "memory_ratio",
        ratio,
        warning,
        critical
    )
    return code


# ---------- 巡检项 3：当前正在执行的慢查询 ----------

def check_longest_query(client, warning, critical):
    value = client.query("""
        SELECT max(elapsed)
        FROM system.processes
    """).result_rows[0][0] or 0

    status, code = nagios_status(value, warning, critical)
    print_output(
        status,
        f"Longest query running {value}s",
        "elapsed_seconds",
        value,
        warning,
        critical
    )
    return code


# ---------- 巡检项 4：连接数 ----------

def check_connections(client, warning, critical):
    value = client.query("""
        SELECT sum(value)
        FROM system.metrics
        WHERE metric IN ('TCPConnection', 'HTTPConnection')
    """).result_rows[0][0]

    status, code = nagios_status(value, warning, critical)
    print_output(
        status,
        f"Active connections {value}",
        "connections",
        value,
        warning,
        critical
    )
    return code


# ---------- 巡检项 5：disks ----------

def check_disks(client, warning, critical):
    result = client.query("""
        SELECT name, type,
            formatReadableSize(free_space),
            formatReadableSize(total_space),
            round(free_space / total_space, 3) AS ratio
        FROM system.disks
        ORDER BY name
    """)

    min_ratio = 1.0
    min_disk_name = ''
    for disk_name, disk_type, free_space, total_space, ratio in result.result_rows:
        if ratio < min_ratio:
            min_ratio = ratio
            min_disk_name = disk_name
        print(f"disk: name={disk_name}, type={disk_type}, free_space={free_space}, total_space={total_space}")

    # percent
    min_ratio = min_ratio * 100
    status, code = nagios_status(min_ratio, warning, critical, True)
    print_output(
        status,
        f"disk name: {min_disk_name} with free space ratio {min_ratio}",
        "free_ratio",
        min_ratio,
        warning,
        critical
    )
    return code


# ---------- 巡检项 6：用户数 ----------

def check_users(client, warning, critical):
    result = client.query("""
        SELECT count() AS user_count,
            groupArray(user) AS user_list
        FROM system.user_processes
    """)

    user_count, user_list = result.result_rows[0]
    users = ",".join(sorted(set(user_list)))

    status, code = nagios_status(user_count, warning, critical)
    print_output(
        status,
        f"Active users: {user_count} [{users}]",
        "user_count",
        user_count,
        warning,
        critical
    )
    return code


# ---------- 巡检项 7：复制队列积压 ----------

def check_replication_queue(client, warning, critical):
    value = client.query("""
        SELECT value AS relicas_max_queue_size
        FROM system.asynchronous_metrics
    """).result_rows[0][0] or 0

    status, code = nagios_status(value, warning, critical)
    print_output(
        status,
        f"Replication max queue size {value}",
        "ReplicasMaxQueueSize",
        value,
        warning,
        critical
    )
    return code


# ---------- 巡检项 8：慢 merge / mutation  ----------

def check_merge(client, warning, critical):
    result = client.query("""
        SELECT database, table, round(elapsed, 0) AS time_second,
            is_mutation, result_part_name
        FROM system.merges
        ORDER BY elapsed DESC
        limit 1
    """)

    rows = result.result_rows

    if not rows:
        print("No merge/mutation running")
        return 0
    else:
        db_name, table_name, time_second, is_mutation, result_part_name = rows[0]
        op_type = "mutation" if is_mutation else "merge"

        status, code = nagios_status(time_second, warning, critical)
        print_output(
            status,
            f"Slowest {op_type} {time_second}s in {db_name}.{table_name} (result part={result_part_name})",
            "elapsed",
            time_second,
            warning,
            critical
        )
        return code


# ---------- 巡检项 9：活跃 Parts 数 ----------

def check_parts_count(client, warning, critical):
    result = client.query("""
        SELECT database, table, count() AS part_count
        FROM system.parts
        WHERE active = 1 and database <> 'system'
        GROUP BY database, table
        ORDER BY part_count DESC
        LIMIT 1
    """)

    rows = result.result_rows
    if not rows:
        print("No user active part")
        return 0
    else:
        db_name, table_name, parts_count = rows[0]
        status, code = nagios_status(parts_count, warning, critical)
        print_output(
            status,
            f"Largest active parts {parts_count} in table {db_name}.{table_name}",
            "parts_count",
            parts_count,
            warning,
            critical
        )
        return code


# ---------- 巡检项 10：向量索引内存占用 ----------

def check_vector_memory(client, warning, critical):
    value = client.query("""
        SELECT formatReadableSize(sum(memory_usage_bytes))
        FROM system.vector_index_segments
    """).result_rows[0][0] or 0

    print(f"Vector index total memory usages {value}")
    return 0


# ---------- 巡检项 11：副本状态/队列老化 ----------
def check_replicas(client, warning, critical):
    result = client.query("""
        SELECT database, table,
            is_session_expired,
            is_readonly,
            if (queue_oldest_time = toDateTime(0), 0, timeDiff(queue_oldest_time, now())) AS queue_oldest_seconds
        FROM system.replicas
        WHERE is_session_expired or is_readonly or queue_oldest_seconds > 300
        ORDER BY database, table
        LIMIT 5
    """)

    rows = result.result_rows
    if not rows:
        print("No session expired or readonly or queue delayed replicas")
        return 0
    else:
        max_queue_seconds = 0
        max_queue_table = ''
        code = 0
        status = "OK"

        for db_name, table_name, is_session_expired, is_readonly, queue_oldest_seconds in rows:
            full_table_name = f"{db_name}.{table_name}"

            if is_session_expired:
                status, code = "CRITICAL", 2
                print_output(
                    status,
                    f"Table {full_table_name} is session expired",
                    "is_session_expired",
                    is_session_expired,
                    1,
                    1
                )

            elif is_readonly:
                status, code = "CRITICAL", 2
                print_output(
                    status,
                    f"Table {full_table_name} is readonly",
                    "is_readonly",
                    is_readonly,
                    1,
                    1
                )

            else:
                if queue_oldest_seconds > max_queue_seconds:
                    max_queue_seconds = queue_oldest_seconds
                    max_queue_table = full_table_name

    if max_queue_seconds > 0:
        status, code = nagios_status(max_queue_seconds, warning, critical)
        print_output(
            status,
            f"Table {max_queue_table} has oldest operation in queue: {max_queue_seconds}s",
            "queue_oldest_seconds",
            max_queue_seconds,
            warning,
            critical
        )

    return code


# ---------- 巡检项 12：副本的慢拉取 ----------
def check_fetches(client, warning, critical):
    result = client.query("""
        SELECT database, table, elapsed,
            result_part_name, source_replica_path
        FROM system.replicated_fetches
        ORDER BY elapsed DESC
        LIMIT 5
    """)

    rows = result.result_rows
    if not rows:
        print("No running replicated fetches")
        return 0
    else:
        max_fetch_seconds = 0
        max_fetch_table = ''
        code = 0
        status = "OK"

        for db_name, table_name, elapsed_seconds, result_part, source_path in rows:
            full_table_name = f"{db_name}.{table_name}"

            print(
                f"Fetching part {result_part} from source replica '{source_path}' "
                f"for table {full_table_name} has eplased {elapsed_seconds}s"
            )
            if elapsed_seconds > max_fetch_seconds:
                max_fetch_seconds = elapsed_seconds
                max_fetch_table = full_table_name

    if max_fetch_seconds > 0:
        status, code = nagios_status(max_fetch_seconds, warning, critical)
        print_output(
            status,
            f"Table {max_fetch_table} has the longest fetching: {max_fetch_seconds}s",
            "elapsed_seconds",
            max_fetch_seconds,
            warning,
            critical
        )

    return code


# ---------- 巡检项 13：未完成的 mutations ----------
def check_mutations(client, warning, critical):
    result = client.query("""
        SELECT database, table,
            count() AS mutations,
            sum(parts_to_do) AS parts_to_do
        FROM system.mutations
        WHERE is_done = 0
        GROUP BY database, table
        ORDER BY mutations DESC, database, table
        LIMIT 5
    """)

    rows = result.result_rows
    if not rows:
        print("OK: All mutations are completed")
        return 0
    else:
        max_mutations = 0
        max_table = ''
        code = 0
        status = "OK"

        for db_name, table_name, mutations, parts_to_do in rows:
            full_table_name = f"{db_name}.{table_name}"

            print(f"Uncompleted mutations {mutations} with {parts_to_do} parts to do in table {full_table_name}")

            if mutations > max_mutations:
                max_mutations = mutations
                max_table = full_table_name

    if max_mutations > 0:
        status, code = nagios_status(max_mutations, warning, critical)
        print_output(
            status,
            f"Table {max_table} has the most uncompleted mutations: {max_mutations}",
            "mutations",
            max_mutations,
            warning,
            critical
        )

    return code


def load_config(config_path=None):
    """
    Load YAML config.
    Priority:
      1. --config path
      2. config.yml in same directory as check_myscale.py
    """
    if config_path:
        path = config_path
    else:
        path = DEFAULT_CONFIG_PATH

    if not path or not os.path.exists(path):
        return {}

    with open(path, "r") as f:
        return yaml.safe_load(f) or {}

def get_threshold(config, check_name, cli_warning, cli_critical):
    """
    Priority:
      1. CLI arguments
      2. thresholds.<check_name>
      3. thresholds.default
    """
    th = config.get("thresholds", {})

    if cli_warning is not None and cli_critical is not None:
        return cli_warning, cli_critical

    check_th = th.get(check_name, {})
    default_th = th.get("default", {})

    warning = (
        cli_warning
        if cli_warning is not None
        else check_th.get("warning", default_th.get("warning"))
    )

    critical = (
        cli_critical
        if cli_critical is not None
        else check_th.get("critical", default_th.get("critical"))
    )

    return warning, critical

def main():
    parser = argparse.ArgumentParser(
        description="MyScaleDB core health checks"
    )

    parser.add_argument("--host")
    parser.add_argument("--port", type=int)
    parser.add_argument("--user")
    parser.add_argument("--password")

    parser.add_argument(
        "--config",
        help="YAML config file (default: config.yml in script directory)"
    )

    ALL_CHECKS = [
                "cpu",
                "memory",
                "longest_query",
                "connections",
                "disks",
                "users",
                "replication_queue",
                "merge",
                "parts_count",
                "vector_memory",
                "replicas",
                "fetches",
                "mutations",
            ]
    parser.add_argument(
            "--check",
            nargs="+",
            choices=["all"] + ALL_CHECKS,
            help="Checks to run (default: all)"
        )

    parser.add_argument("--warning", type=int)
    parser.add_argument("--critical", type=int)

    args = parser.parse_args()

    config = load_config(args.config)
    server_cfg = config.get("server", {})

    host = args.host or server_cfg.get("hosts", "localhost")
    port = args.port or server_cfg.get("port", 8123)
    user = args.user or server_cfg.get("user", "default")
    password = args.password or server_cfg.get("password", "")

    try:
        client = clickhouse_connect.get_client(
            host=host,
            port=port,
            username=user,
            password=password
        )

        checks = {
            "cpu": check_cpu,
            "memory": check_memory,
            "longest_query": check_longest_query,
            "connections": check_connections,
            "disks": check_disks,
            "users": check_users,
            "replication_queue": check_replication_queue,
            "merge": check_merge,
            "parts_count": check_parts_count,
            "vector_memory": check_vector_memory,
            "replicas": check_replicas,
            "fetches": check_fetches,
            "mutations": check_mutations,
        }

        EXIT_OK = 0
        EXIT_WARNING = 1
        EXIT_CRITICAL = 2
        EXIT_UNKNOWN = 3

        exit_code = EXIT_OK

        if not args.check or "all" in args.check:
            selected_checks = ALL_CHECKS
        else:
            selected_checks = args.check

        for check in selected_checks:
            warning, critical = get_threshold(
                config,
                check,
                args.warning,
                args.critical
            )

            code = checks[check](
                client,
                warning,
                critical
            )

            exit_code = max(exit_code, code)

        sys.exit(exit_code)

    except Exception as e:
        print(f"UNKNOWN: {e}")
        sys.exit(3)


if __name__ == "__main__":
    main()
