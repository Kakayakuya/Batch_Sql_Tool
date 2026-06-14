#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
分片批量执行 SQL 工具
=====================

把一批「每个文件一条 SQL」的文件，按目录对应的目标组(target)，并发分发到
多个区域 / 多个 host / 多个 Database 上执行。

目录约定:
    sqls/
      ddl-all/            <- 目录名 = config.targets 里的目标组名
        001_create.sql
        002_alter.sql
      dml-one/
        001_update.sql

用法:
    python run.py --config config.yaml --sqls ./sqls            # 跑 sqls 下所有目标组
    python run.py --config config.yaml --sqls ./sqls --only dml-one
    python run.py --config config.yaml --sqls ./sqls --dry-run  # 只打印计划，不执行
    python run.py --config config.yaml --sqls ./sqls --force    # 忽略已执行记录，全部重跑

特性:
    - 并发: 同一文件在多个目标库上并行执行（线程池）。
    - 顺序: 同一目标组内的文件按文件名排序「串行推进」，保证 001 先于 002。
    - 失败继续: 单个 (文件,库) 失败不中断，最后统一汇总并写失败日志。
    - 幂等: 成功的 (目标组,文件,host,库) 记入 state 文件，重跑自动跳过。
"""

import argparse
import datetime as dt
import json
import os
import sys
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field

try:
    import yaml
except ImportError:
    sys.exit("缺少依赖 PyYAML，请先: pip install -r requirements.txt")

try:
    import pymysql
except ImportError:
    sys.exit("缺少依赖 PyMySQL，请先: pip install -r requirements.txt")


# --------------------------------------------------------------------------- #
# 数据结构
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class Unit:
    """一个执行目标 = 某区域某 host 上的某个 Database。"""

    region: str
    host_name: str
    host: str
    port: int
    user: str
    password: str
    db: str
    charset: str
    connect_timeout: int

    @property
    def label(self) -> str:
        return f"{self.region}/{self.host_name}/{self.db}"

    def state_key(self, target: str, filename: str) -> str:
        return f"{target}::{filename}::{self.host_name}::{self.db}"


@dataclass
class Result:
    unit_label: str
    filename: str
    ok: bool
    elapsed_ms: int = 0
    error: str = ""
    skipped: bool = False
    rowcount: int = -1


# --------------------------------------------------------------------------- #
# 配置加载与目标解析
# --------------------------------------------------------------------------- #
def load_config(path: str) -> dict:
    if not os.path.exists(path):
        sys.exit(f"配置文件不存在: {path}（可从 config.example.yaml 复制）")
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def resolve_units(cfg: dict, target: str) -> list[Unit]:
    """把一个目标组展开成扁平的执行目标列表。"""
    defaults = cfg.get("defaults", {}) or {}
    def_port = defaults.get("port", 3306)
    def_charset = defaults.get("charset", "utf8mb4")
    def_timeout = defaults.get("connect_timeout", 10)

    targets = cfg.get("targets", {}) or {}
    if target not in targets:
        sys.exit(
            f"目标组 '{target}' 未在 config.targets 中定义。已定义: {list(targets)}"
        )

    regions = cfg.get("regions", {}) or {}
    spec = targets[target]  # {region: "*" | [db,...]}
    units: list[Unit] = []

    for region, db_sel in spec.items():
        if region not in regions:
            sys.exit(f"目标组 '{target}' 引用了未知区域 '{region}'")
        for h in regions[region].get("hosts", []):
            host_dbs = list(h.get("dbs", []))
            if db_sel == "*":
                chosen = host_dbs
            else:
                wanted = set(db_sel)
                chosen = [d for d in host_dbs if d in wanted]
            for db in chosen:
                units.append(
                    Unit(
                        region=region,
                        host_name=h["name"],
                        host=h["host"],
                        port=h.get("port", def_port),
                        user=h["user"],
                        password=h["password"],
                        db=db,
                        charset=h.get("charset", def_charset),
                        connect_timeout=h.get("connect_timeout", def_timeout),
                    )
                )
    return units


def discover_sql(
    sqls_root: str, only: str | None, known_targets: set[str]
) -> dict[str, list[str]]:
    """扫描 sqls 根目录，返回 {目标组名: [sql文件路径(已排序)]}。"""
    if not os.path.isdir(sqls_root):
        sys.exit(f"SQL 根目录不存在: {sqls_root}")

    plan: dict[str, list[str]] = {}
    for entry in sorted(os.listdir(sqls_root)):
        sub = os.path.join(sqls_root, entry)
        if not os.path.isdir(sub):
            continue
        if only and entry != only:
            continue
        if entry not in known_targets:
            print(f"[警告] 子目录 '{entry}' 不是已定义的目标组，已跳过。")
            continue
        files = sorted(
            os.path.join(sub, f) for f in os.listdir(sub) if f.lower().endswith(".sql")
        )
        if files:
            plan[entry] = files
    if not plan:
        sys.exit("没有发现可执行的 SQL（检查目录结构与 --only 参数）。")
    return plan


def read_sqls(path: str) -> list[str]:
    with open(path, "r", encoding="utf-8") as f:
        content = f.read()
    return [s.strip() for s in content.split(";") if s.strip()]


# --------------------------------------------------------------------------- #
# 已执行状态（幂等）
# --------------------------------------------------------------------------- #
class State:
    def __init__(self, path: str):
        self.path = path
        self._lock = threading.Lock()
        self.done: set[str] = set()
        if path and os.path.exists(path):
            try:
                with open(path, "r", encoding="utf-8") as f:
                    self.done = set(json.load(f).get("done", []))
            except Exception:
                self.done = set()

    def is_done(self, key: str) -> bool:
        return key in self.done

    def mark(self, key: str) -> None:
        with self._lock:
            self.done.add(key)

    def save(self) -> None:
        if not self.path:
            return
        os.makedirs(os.path.dirname(self.path) or ".", exist_ok=True)
        with open(self.path, "w", encoding="utf-8") as f:
            json.dump({"done": sorted(self.done)}, f, ensure_ascii=False, indent=2)


# --------------------------------------------------------------------------- #
# 执行
# --------------------------------------------------------------------------- #
def execute_one(unit: Unit, sqls: list[str]) -> tuple[int, int]:
    """在单个目标库上串行执行文件内所有语句，返回 (total_rowcount, elapsed_ms)。"""
    start = dt.datetime.now()
    conn = pymysql.connect(
        host=unit.host,
        port=unit.port,
        user=unit.user,
        password=unit.password,
        database=unit.db,
        charset=unit.charset,
        connect_timeout=unit.connect_timeout,
        autocommit=False,
    )
    try:
        with conn.cursor() as cur:
            total = 0
            for sql in sqls:
                cur.execute(sql)
                total += max(cur.rowcount, 0)
        conn.commit()
        return total, int((dt.datetime.now() - start).total_seconds() * 1000)
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def run_file(
    target: str,
    sql_path: str,
    units: list[Unit],
    state: State,
    max_workers: int,
    force: bool,
    dry_run: bool,
) -> list[Result]:
    filename = os.path.basename(sql_path)
    sqls = read_sqls(sql_path)
    if not sqls:
        print(f"  [跳过] {filename} 为空文件")
        return []

    results: list[Result] = []

    def task(u: Unit) -> Result:
        key = u.state_key(target, filename)
        if not force and state.is_done(key):
            return Result(u.label, filename, ok=True, skipped=True)
        if dry_run:
            return Result(u.label, filename, ok=True)
        try:
            rowcount, ms = execute_one(u, sqls)
            state.mark(key)
            return Result(u.label, filename, ok=True, elapsed_ms=ms, rowcount=rowcount)
        except Exception as e:  # noqa: BLE001 失败继续，最后汇总
            return Result(u.label, filename, ok=False, error=f"{type(e).__name__}: {e}")

    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = {pool.submit(task, u): u for u in units}
        for fut in as_completed(futures):
            results.append(fut.result())

    # 该文件的逐库结果
    ok = sum(1 for r in results if r.ok and not r.skipped)
    skip = sum(1 for r in results if r.skipped)
    fail = sum(1 for r in results if not r.ok)
    tag = "DRY-RUN" if dry_run else "执行"
    print(
        f"  [{tag}] {filename:<32} 成功 {ok}  跳过 {skip}  失败 {fail}  (目标库 {len(units)})"
    )
    for r in results:
        if not r.ok:
            print(f"        ✗ {r.unit_label}: {r.error}")
    return results


# --------------------------------------------------------------------------- #
# 主流程
# --------------------------------------------------------------------------- #
def main() -> int:
    ap = argparse.ArgumentParser(description="分片批量执行 SQL 工具")
    ap.add_argument("--config", default="config.yaml", help="配置文件路径")
    ap.add_argument("--sqls", default="./sqls", help="SQL 根目录（子目录名=目标组）")
    ap.add_argument("--only", default=None, help="只执行某一个目标组（子目录名）")
    ap.add_argument("--dry-run", action="store_true", help="只打印计划，不真正执行")
    ap.add_argument("--force", action="store_true", help="忽略已执行记录，全部重跑")
    ap.add_argument("--yes", action="store_true", help="跳过执行前确认")
    args = ap.parse_args()

    cfg = load_config(args.config)
    exec_cfg = cfg.get("execution", {}) or {}
    max_workers = exec_cfg.get("max_workers", 16)
    state = State(exec_cfg.get("state_file", "./state/executed.json"))
    log_dir = exec_cfg.get("log_dir", "./logs")

    known_targets = set((cfg.get("targets") or {}).keys())
    plan = discover_sql(args.sqls, args.only, known_targets)

    # 计划概览
    print("=" * 70)
    print(f"配置: {args.config}    SQL 根目录: {args.sqls}")
    print(f"并发: {max_workers}    force={args.force}    dry-run={args.dry_run}")
    print("-" * 70)
    target_units: dict[str, list[Unit]] = {}
    total_exec = 0
    for target, files in plan.items():
        units = resolve_units(cfg, target)
        target_units[target] = units
        total_exec += len(files) * len(units)
        print(
            f"目标组 {target:<12} 文件 {len(files):>3}  目标库 {len(units):>3}  "
            f"= {len(files) * len(units):>4} 次执行"
        )
        for u_region in sorted({u.region for u in units}):
            dbs = [u.db for u in units if u.region == u_region]
            print(f"    {u_region}: {len(dbs)} 库 -> {', '.join(dbs)}")
    print("-" * 70)
    print(f"合计 {total_exec} 次 (文件 × 目标库) 执行")
    print("=" * 70)

    if not args.dry_run and not args.yes:
        ans = input("确认执行？输入 yes 继续: ").strip().lower()
        if ans != "yes":
            print("已取消。")
            return 1

    # 逐目标组、逐文件执行
    all_results: list[tuple[str, Result]] = []
    for target, files in plan.items():
        units = target_units[target]
        print(f"\n### 目标组: {target}  ({len(files)} 个文件, {len(units)} 个目标库)")
        for sql_path in files:  # 文件按名串行推进，保证顺序
            rs = run_file(
                target, sql_path, units, state, max_workers, args.force, args.dry_run
            )
            all_results.extend((target, r) for r in rs)

    if not args.dry_run:
        state.save()

    # 汇总
    ok = sum(1 for _, r in all_results if r.ok and not r.skipped)
    skip = sum(1 for _, r in all_results if r.skipped)
    failures = [(t, r) for t, r in all_results if not r.ok]
    print("\n" + "=" * 70)
    print(f"汇总:  成功 {ok}   跳过 {skip}   失败 {len(failures)}")
    print("=" * 70)

    if failures:
        os.makedirs(log_dir, exist_ok=True)
        stamp = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
        fail_log = os.path.join(log_dir, f"failures_{stamp}.log")
        with open(fail_log, "w", encoding="utf-8") as f:
            for t, r in failures:
                line = f"[{t}] {r.filename} @ {r.unit_label}\n    {r.error}\n"
                f.write(line)
                print("✗ " + line.strip())
        print(f"\n失败明细已写入: {fail_log}")
        print("修好后直接重跑（成功的会自动跳过，只补失败的）。")
        return 2

    print("全部成功 ✅" if not args.dry_run else "DRY-RUN 完成，未做任何改动。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
