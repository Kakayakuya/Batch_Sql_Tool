# 分片批量执行 SQL 工具

把一批「每个文件一条 SQL」的文件，按**目录**对应的**目标组**，并发分发到多个区域 / host / Database 上执行。

## 拓扑模型

```
区域(region) ─┬─ host(连接, 自带 user/password) ─┬─ db
              │                                  └─ db ...
              └─ host ...
```

- 一次执行 = 一个**目标组(target)**。
- 目标组定义「每个区域打哪些库」：`"*"` = 该区域全部库；`[db_a, db_b]` = 指定库；省略 = 不打。
- 例：`ddl-all` 打所有库（region-a + region-b 全部）；`dml-one` 每区域只打 1 个代表库。

## 目录约定

```
sqls/
  ddl-all/            <- 目录名必须等于 config.targets 里的目标组名
    001_create.sql    <- 一个文件一条 SQL，按文件名排序串行推进（001 先于 002）
    002_alter.sql
  dml-one/
    001_update.sql
```

## 安装

```powershell
pip install -r requirements.txt
copy config.example.yaml config.yaml   # 然后填入真实连接信息
```

## 使用

```powershell
# 1) 先干跑，确认计划（不连库、不改动）
python run.py --config config.yaml --sqls .\sqls --dry-run

# 2) 真正执行（执行前会要求输入 yes 确认；--yes 可跳过确认）
python run.py --config config.yaml --sqls .\sqls

# 只跑某一个目标组
python run.py --config config.yaml --sqls .\sqls --only dml-one

# 重跑（默认会跳过已成功的；--force 强制全部重跑）
python run.py --config config.yaml --sqls .\sqls
python run.py --config config.yaml --sqls .\sqls --force
```

## 行为说明

| 维度     | 行为                                                                    |
| -------- | ----------------------------------------------------------------------- |
| 目标选择 | **按目录** 决定目标组                                                   |
| 凭证     | **每 host 独立** user/password                                          |
| 并发     | 同一文件在多个目标库上**并行**（线程池 `max_workers`）                  |
| 顺序     | 同一目标组内文件**按文件名串行**推进，保证 001→002                      |
| 失败     | **继续不中断**，最后汇总并写 `logs/failures_*.log`                      |
| 幂等     | 成功的 `(目标组,文件,host,库)` 记入 `state/executed.json`，重跑自动跳过 |

## 输出

- 控制台：每个文件一行 `成功/跳过/失败` 统计；失败逐条打印 `✗ 区域/host/库: 错误`。
- 失败明细：`logs/failures_<时间戳>.log`，修好后直接重跑即可只补失败项。
- 已执行记录：`state/executed.json`。

## 注意

- **DDL 在 MySQL 中是隐式提交、且不可回滚**。建议先在 `dry-run` 看清打哪些库，再用 `--only` 小范围试跑。
- 文件内多条语句以 `;` 分隔，工具会按顺序逐条执行，任一条失败则整个文件在该库上标记失败并回滚。
- `config.yaml` 含密码，已在 `.gitignore` 中；切勿提交。
