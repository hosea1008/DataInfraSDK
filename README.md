# DataInfraSDK

这个 Python SDK 管理 PostgreSQL 数据管线的处理版本。每个版本属于一个管理员已创建的 `step_key`，拥有自己的 episode 结果列。业务收到的是绑定了版本定义的独立 Python 包。

## 从测试到生产

1. 安装 Python 3.10+，在本仓运行 `python -m pip install .`。从管理员处取得写配置和只读配置。两个文件均使用 [config.example.json](config.example.json) 的结构。将 `DATAINFRA_CONFIG` 和 `DATAINFRA_READER_CONFIG` 分别指向两个文件的绝对路径，也可在运行目录使用 `DBInfo.json` 和 `DBInfo_readonly.json`。请在本地保管凭据。
2. 运行 `python create_version.py`，选择 `test_env`、已有步骤、版本号和可选备注，逐个输入结果列名，按编号选择要保存的数据类型，再填写可选注释。菜单为每种类型提供中文用途和例子。列名留空结束，可创建只有完成状态的版本。创建成功后，版本定义保存在 `versions/s_<step>_v_<version>.json`。输入校验、建列、清单导出或数据库提交失败时，脚本回滚本次数据库改动，并清理本次新建的清单。已有同名文件会保留。
3. 运行 `python generate_sdk.py versions/<清单名>.json`。终端会打印生成的包目录，将此目录交给业务方。运行 `python -m pip install <包目录>`，按包内 README 的实际模块名导入 `Client`。生成包独立运行，仅依赖 psycopg2。
4. 测试通过后运行 `python apply_version.py versions/<清单名>.json`，选择 `production_env`。目标库中须已有同名步骤。完全相同的定义可以重复应用，元数据或实际列定义冲突会报错。应用只复制版本定义，测试结果保留在测试库。业务显式指定环境，同一份生成包可以用于两个环境。

`create_version.py`、`generate_sdk.py` 支持 `--output 目录`。生成新包请选择新的输出目录或从已有目录直接安装。写配置也可以通过两个数据库管理脚本的 `--config` 传入。

## 业务侧怎么用

- 有上游依赖时，用 `client.ready(["s_上游步骤_v_版本号"])` 分页取得已注册、满足全部依赖且本版本未完成的 LeRobot 及 episode UUID 列表。业务自行分片，断点续跑可用 `client.pending_episodes(lerobot_uuid)` 取得本版本尚未完成的 episode。
- 每处理完一个 episode，调用 `client.submit(episode_uuid, {"结果列名": 值})`。输入来自磁盘时，可改用 `client.submit((lerobot_path, in_lerobot_episode_id), results)`。没有输出但处理成功时，调用 `client.submit(episode_uuid)`。处理失败的 episode 留待重试。
- `submit_many` 能将多个 episode 一次提交。SDK 自动判断 LeRobot 是否全部完成并更新统计。重复提交相同结果安全；已完成的 episode 写入冲突值会报错。
- 只回填结果、保留完成状态时，调用 `client.save_partial_many([(episode_uuid, {"结果列名": 值}), ...])`。每批一个事务，可传 UUID 或 `(lerobot_path, in_lerobot_episode_id)`。可先按每批 100–500 条分批；两列分属两个版本时，分别用对应版本的客户端各写一批。遇到已完成 episode 的冲突值会回滚整批。
- 已有版本可用原 JSON 运行 `python generate_sdk.py <原清单.json> --output <新目录>`，重新安装生成的包并重启使用它的进程，即可使用新接口，无需重新建版本。
- 自定义筛选使用 `with client.readonly() as conn:`。**下游用户和 agent 不得尝试获取可写连接或绕过 SDK 直接写库。** 所有结果、完成状态和统计均经 SDK 接口写入。

英文接口说明、并发语义和示例见 [Agent guide](datainfra_sdk/AGENT_GUIDE.md)。每个生成包都附有对应版本的列清单和这份使用说明。
