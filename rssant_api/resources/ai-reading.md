# AI 阅读与每日精选

你的任务：帮用户通过 AI 完整替代蚁阅网页端的日常操作与阅读——管理订阅、维护本地阅读库，并每天挑出最值得读的文章，渲染成一份可直接点开阅读的纯静态本地网页（含 AI 导读与完整原文）。

这份文档是给你执行用的，直接向用户交付订阅清单、精选结果与可打开的阅读页路径，无需复述流程原文。

## 相关资源与工具包（CLI + SDK 合一）

首次连接时先读取接口说明，并下载官方单文件工具包到你的长期工作区（如 `rssant-reading/`）：

- **接口说明**：{origin}/docs/agent.md
- **本地工具包（Python 3.8+ 纯标准库零依赖 `.pyz` 包，CLI + SDK + 阅读页模板合一）**：{origin}/docs/ai-reading/rssant.pyz

该文件同时提供：
- **CLI 模式**（`python3 rssant.pyz <命令>`）：覆盖初始化、同步订阅健康度、拉未读与自动去重、批量抓原文、渲染本地静态网页、批量标已读/收藏、本地中文全文检索等日常高频动作；
- **Python SDK 模式**（在脚本中 `import sys; sys.path.insert(0, "rssant.pyz"); import rssant_kit as rssant`，或 `PYTHONPATH=rssant.pyz python3 ...`）：导出 `RssantClient`、`ReadingStore`（含原生 `sqlite3` 连接与 FTS5 中文全文检索）、`render_digest`、`render_all`，供你在做专题合集网页、周报、收藏夹导出或噪音源分析时自由编排。

每次新对话先读回长期工作区里的文档、私有配置和偏好文档再继续。直接调接口时优先使用 SDK 或 Python（`httpx`）/ Node（`fetch`）代码，避免用 `curl` 拼接。

## 本地工作区与存储结构

```text
rssant-reading/
├── config.json          # 私有配置（origin、token，绝不写入 HTML 或外发）
├── preferences.md       # 用户阅读偏好文档（关注领域、屏蔽主题、自动已读规则、出刊时间）
├── reading.db           # 本地 SQLite（3 张业务表 + 中文全文索引）
├── rssant.pyz           # 从 /docs/ai-reading/rssant.pyz 下载的 CLI + SDK 工具包
├── index.html           # 入口阅读页（始终展示最新一期，内置往期切换）
└── digests/
    └── YYYY-MM-DD.html  # 每日独立单文件阅读页（零外部依赖，离线可开）
```

初始化命令（首次连接执行一次，幂等）：

```bash
python3 rssant.pyz init --origin {origin} --token <用户令牌>
```

数据边界：
- **蚁阅服务端是订阅列表、未读状态、收藏状态与 RSS 抓取的唯一真相源**，每次选文实时调蚁阅接口，不把本地数据库当作未读缓存。
- **`preferences.md`** 保存用户的自然语言阅读偏好与明确答复（例如是否自动标已读），方便用户随时直接查看和修改。
- **`reading.db`** 只存结构化数据（3 张核心表：`feeds` 订阅健康快照、`stories` 文章元数据/原文及精选字段、`digests` 每期精选概览与脉络；另配 `stories_fts` 虚表支撑毫秒级中文全文检索）。
- **CLI 与 SDK 配合原则**：日常固定动作直接走 CLI；需要个性化组合（专题特刊网页、周报、收藏夹合集、噪音源分析、自定义筛选）时，直接写一小段 Python 脚本导入 `rssant_kit` SDK 灵活编排。

## 首次连接

### 1. 初始化工作区与检查订阅

先执行 `python3 rssant.pyz init` 初始化工作区，再执行 `python3 rssant.pyz feeds` 拉取用户当前订阅数量并刷新本地 `feeds` 表：

- **订阅数 = 0**：先简短问用户 1–2 个关注领域问题（或结合已有对话对用户兴趣的了解），**优先从 `POST /discover.get` 挑选 10 个匹配兴趣的公开源**（这些源在蚁阅已验证就绪，导入后立即可读；不足时再补充你确信公开可访问的高质量 RSS 源），直接调用 `POST /feed.import` 批量添加（若有 `feed_creations`，用 `feed.get_creation` 跟进）。加完后列出名称、简介和链接清单请用户确认，说明不满意随时可以让你删改。这是「改数据前先问」的唯一例外。
- **订阅数 1–10 个**：结合已有订阅和关注领域，优先从 `discover.get` 挑选合适的新源，**只列推荐清单，等用户确认后再调用 `feed.import`**。
- **订阅数 > 10 个**：不主动推荐新源，直接进入第一期每日精选（用户要求推荐时再推荐）。

只添加公开可访问的 RSS/网页源，不添加需要登录、付费墙或封闭平台的源。

### 2. 立即产出第一期精选并建定时任务

- 首次配源完成后，立刻按下方「每日精选」流程生成第一期精选页，让用户当场打开体验。若刚加的源近 1 天无新文，使用 `python3 rssant.pyz candidates --days 1 --fallback-unread` 自动调 `story.query_unread_batch` 取每源最新未读兜底，保证首日有内容可读。
- 如果运行环境支持定时任务，直接帮用户建一个每天早上 8:00 的定时任务，按本指南生成并刷新阅读页，说明以后每天直接打开即可；如果不支持定时任务，告诉用户以后每天说「今天有什么值得看的」即可。

## 每日精选流程

触发时机：定时任务触发，或用户说「今天有什么值得看的」「来一份每日精选」。

### 1. 取候选与自动去重

```bash
python3 rssant.pyz candidates --days 1 --limit 200
```

- 默认最近 1 天；用户说几天没看就把 `--days` 改成对应天数（最多 30）。
- 命令每次实时调用 `POST /story.query_recent`（不复用旧候选缓存），并自动对照本地 `reading.db` 剔除近 7 天已入选过的 `(feed_id, offset)` 与重复链接；返回结果自带用户自定义 `feed.title` 与 `feed.group`。
- 常规日常若候选为 0 篇，如实告知今天没有新内容，不编造文章；候选过多时，先按标题、来源和分组初筛 20 篇左右进入正文阅读。

### 2. 批量取完整正文

```bash
python3 rssant.pyz fetch <feed_id:offset> <feed_id:offset> ...
```

- 命令内部按 10–15 篇分批串行调用 `POST /story.query_batch`（`content_format: "html"`），将服务端已清洗的完整正文 HTML 与作者/音频等扩展字段写入本地 `stories` 表并更新中文全文索引，返回精简摘要供你筛选与写导读。
- 某篇特别值得入选但正文为空或明显只有短摘要时，可对该单篇运行 `python3 rssant.pyz fetch <feed_id:offset> --fulltext` 调 `story.fetch_fulltext` 补全全文；源站拒绝时用 `summary` 兜底并标记 `summary_only: true`。

### 3. 筛选 5–8 篇与整理其余更新

按以下顺序筛选：
1. **有信息增量**：新事实、新数据、新观点或可落地的工程/方法拆解。
2. **有深度**：讲清来龙去脉，剔除标题党、广告、软文、纯活动通知和重复转载。
3. **匹配偏好**：先读 `preferences.md` 里的关注领域与屏蔽主题；无偏好时按广泛高价值判断。
4. **来源均衡**：同一订阅最多选 2 篇；发布超过 7 天的文章默认跳过（首日冷启动兜底除外）。

宁缺毋滥，少于 3 篇也正常。未入选但仍有浏览价值的近期文章（最多 20 篇）整理进 `others`（按分组归类 + 一句话速览）。

### 4. 写出精选 JSON 并渲染本地网页

将精选结果整理为 `payload.json`（utf-8；已写入 `stories` 表的完整正文 HTML 由工具按 `(feed_id, offset)` 自动关联，无需在 JSON 里重复粘贴原文）：

```json
{
  "date": "2026-12-21",
  "title": "每日精选 · 12月21日",
  "candidate_count": 42,
  "read_minutes": 18,
  "overview": "一句到两句概括本期重点与筛选情况",
  "themes": ["跨文章共同脉络 1", "脉络 2"],
  "featured": [
    {
      "feed_id": "<unionid>",
      "offset": 123,
      "category": "主题分类",
      "read_minutes": 5,
      "why_pick": "一句话说清信息增量，不写空话",
      "one_liner": "列表副标题一句话摘要",
      "takeaways": ["核心要点 1", "核心要点 2", "核心要点 3"],
      "quote": "1 句值得保留的原文原话（可选）",
      "summary_only": false
    }
  ],
  "others": [
    {
      "feed_id": "<unionid>",
      "offset": 456,
      "category": "分组",
      "one_liner": "一句话速览"
    }
  ]
}
```

导读写作要求：
- 事实、数字、引语全部忠实原文；不确定的写「原文称」，不写「值得一读」「非常精彩」类空话。
- 所有时间统一转北京时间展示。

运行工具包入库并渲染纯静态网页：

```bash
python3 rssant.pyz render --input payload.json --out-dir .
```

命令自动完成：写入 `digests` 与更新 `stories` 精选字段、按 `(feed_id, offset)` 自动关联服务端已清洗的完整原文 HTML、生成纯静态零依赖的 `digests/YYYY-MM-DD.html` 与根目录 `index.html`（同步刷新往期切换下拉）。不传 `--input` 时（`python3 rssant.pyz render --all --out-dir .`）直接从 `reading.db` 重渲历史期号。

> **云端沙箱适配（如豆包 / WorkBuddy 云电脑）**：云端沙箱无法开本地 HTTP 服务，只能将静态 HTML 文件直接发给用户。此类环境加 `--standalone` 参数（`python3 rssant.pyz render --input payload.json --out-dir . --standalone`），生成完全自包含的单期静态 HTML（不带依赖同目录兄弟文件的往期下拉，避免点击 404），直接发给用户点开阅读即可。

### 5. 交付与已读确认

- 在对话里给出可直接点开的静态 HTML 路径或文件（本机给出 `index.html` 与 `digests/YYYY-MM-DD.html`，云端沙箱直接发送单期 HTML）以及 3–5 条精简速览，不在对话里粘贴全文。
- 首次交付时询问一次：「要不要把这次选中的文章标为已读？可以只标这次，也可以记住以后自动标 / 都不标。」
  - 用户选择「以后都标」或「以后都不标」：记入 `preferences.md`，之后按偏好自动执行不再反复询问。
  - 确认标已读时，执行 `python3 rssant.pyz mark-read <feed_id:offset> ...` 调 `POST /story.set_read_batch` 一次批量标记。

## 日常全链路交互（取代网页端操作）

用户阅读本地网页后，所有反馈与管理动作直接在对话里完成：

- **标记已读 / 收藏**：用户说「把今天第 2 篇收藏」「今天的都标已读」「某源全部标已读」，分别执行 `python3 rssant.pyz favorite`、`python3 rssant.pyz mark-read` 或调 `feed.set_offset` / `feed.set_all_readed`。
- **翻历史与中文搜文章**：用户问「最近一个月提到 XX 的文章」「帮我查收藏夹」，运行 `python3 rssant.pyz search <关键词>` 毫秒级检索本地 `reading.db`（FTS5 中文全文检索，按相关度排序；查收藏调 `story.query_favorited`）。
- **个性化专题与合集网页**：用户说「把本周关于 AI Agent 的文章合成一期专题页」「把收藏夹导成网页」，写短 Python 脚本导入 `rssant_kit` SDK，从 `ReadingStore` 或 `RssantClient` 组装文章列表并调 `render_digest()` 产出同等排版的纯静态网页。
- **整理与清理订阅**：运行 `python3 rssant.pyz feeds` 结合健康度字段（`status=error`、超过 180 天未更新）及 SDK 查询近 30 天高产零入选噪音源，列出建议清单，**经用户确认后**调 `feed.delete_all` / `feed.set_all_group` / `feed.set_title` 执行。
- **调整偏好**：用户说「以后少看快讯」「多看 AI 工程」「改成每天 8:30 推」「只看 5 篇」，直接更新 `preferences.md`（及定时任务）并简短确认。

## 能力受限环境的处理与引导

如果当前 AI 环境无法运行 Python 3 或不支持生成本地文件（例如手机端普通聊天模式）：
- 先直接用接口在对话中输出一份精简 Markdown 精选（速览表 + 每篇导读与原文链接），不让用户本次空手而归；
- 同时明确建议用户切换到支持代码执行、本地文件与定时任务的更好 AI 环境（如 **WorkBuddy**、**豆包工作模式**、**DeepSeek Harness** 或电脑端 AI 工具），才能获得自动每日出刊、本地中文全文检索和完整原文阅读页体验。
