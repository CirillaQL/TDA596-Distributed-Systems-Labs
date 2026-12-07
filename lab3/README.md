# Lab 3: Chord Distributed Storage

TDA596 / DIT240 Distributed Systems — Lab 3 实现目录。

## 核心架构与工程约定

### 1. Go Module 规范
- **统一使用仓库最外层根目录的 `go.mod`**（`github.com/CirillaQL/TDA596-Distributed-Systems-Labs`）。
- **不要在 `lab3/` 目录下创建或初始化独立的 `go.mod`**，所有子包均归属于根模块管理。

### 2. 架构设计：共享核心层 + 独立路由层 + 双入口
为保证原版 Chord（Phase 1 + Phase 2）与 Kademlia 融合版（Phase 3）既能复用底层能力、又互不覆盖且便于横向性能对比，项目采用分层双入口架构：

- **共享核心层（Shared Core）**
  - 160-bit SHA-1 标识符空间与环形区间计算（`big.Int`、`between`、`jump`）
  - TCP RPC 通信与超时控制
  - Chord 环维护（`Predecessor`、`Successors`、`stabilize`、`notify`、`check_predecessor`）
  - 文件所有权迁移与基于后继列表的多副本容错存储（Phase 2）
  - 标准输入/输出交互命令（`Lookup`、`StoreFile`、`PrintState`）
- **独立路由层（Pluggable Routing）**
  - **Chord 路由**：1-indexed 160-bit Finger Table + 周期 `fix_fingers` + 迭代查找
  - **Kademlia 路由**：160 个 XOR 距离 `k-buckets` + 并发 `FIND_NODE` + 局部线性搜索定位 Chord Owner
- **双入口（Dual Entrypoints）**
  - `cmd/chord`（构建产物 `chord`）：**Phase 1 + Phase 2 完整版**，严格遵循实验标准 CLI 参数，用于基础部分、容错存储与云端部署验收。
  - `cmd/chord-kademlia`（构建产物 `chord-kademlia`）：**Phase 3 融合版**，用于 Kademlia 路由演示及与原版 `chord` 的性能对比实验。

### 3. 云端资源管理（Terraform + AWS EC2 + Docker）
- 本项目使用 **Terraform** 管理 AWS 云端基础设施资源（多台 EC2 实例、Security Group、Key Pair 等），配合 Docker 容器实现跨机器部署（适配 AWS Academy Learner Lab 环境）。
- Terraform 管理入口文件位于 [`deploy/terraform/main.tf`](./deploy/terraform/main.tf)。

## 快速使用

### 本地 8 节点 Tmux 测试
```bash
./lab3/scripts/test_phase1.sh        # 交互式 8 节点演示
./lab3/scripts/test_phase1.sh auto   # 自动化端到端验收
./lab3/scripts/test_phase1.sh stop   # 停止并清理
```

### Phase 3 性能对比基准（Chord vs Kademlia）
```bash
go test -v -count=1 ./lab3/bench
```
完整实测数据与分析见 [`REPORT.md`](./REPORT.md)。

### Phase 4 云端部署（AWS Academy + Terraform + Docker）
1. 在 AWS Academy Learner Lab 中获取临时凭证（含 `AWS_SESSION_TOKEN`）写入 `~/.aws/credentials` 或导出为环境变量。
2. 部署 8 台 EC2（默认上传 `~/.ssh/id_ed25519.pub`，如用 RSA 公钥可加 `-var="ssh_public_key_path=~/.ssh/id_rsa.pub"`）：
```bash
terraform -chdir=lab3/deploy/terraform init
terraform -chdir=lab3/deploy/terraform apply
```
3. 等待约 1 分钟让 EC2 `user_data` 完成 Docker 安装与镜像拉取，然后一键打开本地 8 窗格云端 Tmux（默认会自动执行 `terraform apply -refresh-only` 同步最新公网 IP，若 AWS Academy 定时关机重启后直接再次执行即可；传入 `AUTO_REFRESH=0` 可跳过刷新）：
```bash
./lab3/scripts/cloud_tmux.sh          # 自动启动 8 节点标准 Chord
./lab3/scripts/cloud_tmux.sh manual   # 仅预填命令，答辩现场逐个回车启动
./lab3/scripts/cloud_tmux.sh kademlia # 自动启动 8 节点 Chord-Kademlia
./lab3/scripts/cloud_tmux.sh stop     # 关闭本地 tmux 会话
```
4. 实验结束后释放 AWS 资源：
```bash
terraform -chdir=lab3/deploy/terraform destroy
```

## 目录结构

```text
lab3/
├── README.md
├── REPORT.md                   # Phase 3 实验评测数据与分析报告
├── cmd/
│   ├── chord/                  # Phase 1 + Phase 2 入口（标准 Chord + 容错存储）
│   └── chord-kademlia/         # Phase 3 入口（Chord 所有权 + Kademlia 路由）
├── internal/                   # 共享核心层（cli/ring/storage/transport/routing/node/utils）
├── bench/                      # Chord vs Chord-Kademlia 性能对比测试
├── deploy/
│   ├── Dockerfile              # 多架构镜像（内置 chord 与 chord-kademlia）
│   ├── Dockerfile.dockerignore
│   └── terraform/
│       └── main.tf             # 8 台 AWS EC2 + Security Group + Key Pair 管理
└── scripts/
    ├── test_phase1.sh          # 本地 8 节点 Tmux 测试与演示脚本
    └── cloud_tmux.sh           # 云端 8 台 EC2 Tmux SSH 联调脚本
```
