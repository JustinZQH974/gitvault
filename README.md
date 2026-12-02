# GitVault · GitHub 好项目集锦与个人项目自动归档系统

基于 Docker Compose（PostgreSQL + Gitea + FastAPI Portal）构建的私有化 GitHub 好项目镜像集锦与个人代码库双向同步平台。

## 1. 访问入口与默认端口

- **GitVault 好项目集锦与记忆工作台（主入口）**：`http://<YOUR_SERVER_IP>:3088`
- **Gitea 代码与制品托管底座**：`http://<YOUR_SERVER_IP>:3089`
- **Gitea SSH 克隆/推送端口**：`ssh://git@<YOUR_SERVER_IP>:2222/...`
- **管理员账号**：由 `deploy/.env` 中的 `GITEA_ADMIN_USER` 与 `GITEA_ADMIN_PASS` 指定

---

## 2. 核心功能说明

### A. 发现 GitHub 好项目一键入库 & 持续防限速同步
1. 打开主面板 `http://<YOUR_SERVER_IP>:3088`，在顶部或 Dashboard 输入框粘贴任意 GitHub 链接（支持单个或多个链接、`owner/repo` 简写），可选填收藏备注，点击**「一键拉取入库」**。
2. 后台自动完成：
   - **完整代码镜像**：在本地 Gitea `stars` 组织下创建镜像仓库，拉取全部分支与全部 Git Tags；
   - **无限制全量 Release 归档**：自动拉取上游 GitHub Releases 的发版说明及二进制安装包附件（`.exe`/`.zip`/`.tar.gz`/`.apk` 等），永久留存在本地服务器；
   - **AI 防遗忘速记卡片**：调用兼容 OpenAI 接口的模型阅读 README，自动提炼中文功能定位、核心亮点与适用场景，并自动归类打标签；
   - **普通账号防限速策略**：支持串行冷却、API 请求节流、单轮巡检批次上限、剩余配额熔断保护及上游无变更智能秒跳。

---

### B. 本地个人项目自动上传与上云自动脱敏
1. **一键开启指定开发目录定时自动上传（Windows 计划任务）**：
```powershell
irm "http://<YOUR_SERVER_IP>:3088/api/client/install_windows_sync.ps1?workspace=D:\Projects&interval_min=30" | iex
```
2. **手动将单个本地文件夹上传归档**：
```powershell
python "$HOME\.gitvault-sync\gitvault_autosync.py" --project "D:\MyTool" --private --note "自动化处理工具"
```
3. **上传 GitHub 自动隐私脱敏**：
   - 本地 Gitea 完整保存原始工程与个人备注；
   - 向个人 GitHub 同步时，自动剔除 `.env`/私钥等敏感凭据文件，自动脱敏内网 IP、本机路径、各类 API Token/密钥及自定义敏感词，并使用 GitHub 官方隐私邮箱（`users.noreply.github.com`）提交。

---

## 3. 容器化部署与运维命令

```bash
cp deploy/.env.example deploy/.env
# 编辑 deploy/.env 填入实际配置后启动：
cd /opt/gitvault
docker compose up -d --build
docker compose ps
docker compose logs -f gitvault-portal
```
数据持久化目录位于 `/opt/gitvault/data/`（含 PostgreSQL 数据库、Gitea 仓库与附件存储、GitVault 集锦数据库）。
