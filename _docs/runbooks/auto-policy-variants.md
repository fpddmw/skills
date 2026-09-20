---
docType: runbook
scope: repo
status: current
authoritative: true
owner: skills
language: zh-CN
whenToUse: "When preparing isolated original and delegated Auto Research experiments."
whenToUpdate: "When branch export, native role activation or policy handoff changes."
checkPaths:
  - scripts/skill-variant.mjs
  - scripts/tests/policy-handoff.test.mjs
  - scripts/tests/skill-variant.test.mjs
  - tiangong-auto-research/**
lastReviewedAt: 2026-09-20
lastReviewedCommit: 055db2d94d7d4da386f90bc8ce7a43603a05af95
---

# Policy 阶段权责分离实验版本

## 当前本地变体：科学研究建议（2026-09-20）

分支 `codex/auto-policy-scientific-guidance` 从职责分离基线
`055db2d94d7d4da386f90bc8ce7a43603a05af95` 派生；原分支和历史导出保留。
本变体延续工程主侧与自主科学作者分工，在科学作者开场增加简短研究建议，
并由 `scientific-research-methods` 提供随包参考。内容包括文献如何影响选题、
关键比较、概念与证据的对应、具体情形下的推断检查，以及验证、推广与未决问题。
建议由作者按当前问题采用，不规定研究步骤、必填记录或额外审阅。

完整参考位于该科学 Skill 自己的 `references/research-guidance.md`，开场和
方法入口均可直接到达。准备器应递归复制全部科学 Skill 目录，并从本次锁定
导出读取 `assets/policy-delegation/scientist.md`；现有 v7 适配器已采用这两个
路径。长篇方法正文按需读取，原任务附带参考仍可用。工程说明、角色控制、
检索渠道、正式审阅与停止规则沿用基线。逐题方案、评分及组织者案例记录不
进入科学提示或该参考文件。

用下方已有 Git export/verify 入口为新分支生成独立 bundle。此内容变更不更新
旧 workspace 的锁定文件，也不自动启动新实验。安装回归检验复制后的科学目录
能从初始消息和方法入口读取新参考，同时保留全部既有清洁容器回归；这些测试
证明打包与兼容性，不证明模型实际采用了建议或科学成绩提高。

维护者已审阅本次 route 命中的仓库契约、README中英文、架构、开发、文档标准
和索引。用户可见安装命令、环境配置、CLI契约及marketplace元数据均沿用基线。

## 历史基线：低活跃主侧与双向控制（2026-09-19 v6）

分支仍为 `codex/auto-policy-goal-first`。科学开场、五个科研 skills、按需方法
参考和主侧工程投影沿用 v5。科学作者遇到工具、连接或文件问题时向主 agent
求助；研究路线及表达方式继续由作者选择。

主侧完成必要支持后默认等待600秒，上限900秒；求助、完成或断连提前返回。
本地程序监听不会唤醒模型处理普通进度。主侧忙于其他工作时，宿主事件泵将
新求助送入同一活动轮次；没有活动轮次时保留求助，避免重启已完成任务。
求助与结果送达记录跨恢复保留。researcher_interrupt请求中断当前科学轮次，
原生完成事件确认暂停，researcher_send继续同一作者。长等待可取消，并发
等待处理使中断请求无需等待超时。科学身份、笔记、用量及正式停止条件保留。

配套准备器为 `organizer/infrastructure/auto-policy-runtime-v6-20260919`，包含
新版execute入口及ParentSupport事件泵接入。新批同时固定该适配器与skill提交；
旧批和v5导出保持原样。等待时长依据上一批四题首轮11.95–17.49分钟、补充
1.17–4.42分钟；这些是调度依据，实际token收益仍需后续授权试跑测量。

## 历史 v5：Goal 式科研开场（2026-09-19 v5）

当前本地分支为 `codex/auto-policy-goal-first`。作者从公开研究目标、必要背景
和科研资源入口开始，按需读取五个科研 skills。方法参考在
`readings/research-methods.md`；其正文不自动加入启动消息。主侧承担工程
结构化、Policy适配和正常科学反馈，不设组织者逐轮准入或作者引文表单。

配套启动器位于实验目录 `organizer/infrastructure/auto-policy-runtime-v5-20260919`。
科学会话代码固定在所选 skill 的 `scripts/native_scientist.py` 中。初始准备
失败可复用相同材料重试，恢复时读取真实活动轮次；发送响应丢失先在原会话
确认是否已接收。维修失败保留记录，服务修好后可再检查。既有模型、资源、
屏蔽规则、正式审阅和最多三次修订保持原设置。原始Auto与Goal继续使用
原有准备器；历史结果及固定导出不替换。

v4 的组织者放行、任意消息禁用、policy-selection.json强制引用检查已经撤回。
工程分工通过主侧提示词说明。下文为版本历史及通用导出说明；历史中的强制
要求展开、零skill探针、内置spawn及v4准入要求均不作为v5启动说明。

v5验收：独立干净容器先观察3项回归失败；另一新容器全套回归通过
（Node 27通过、1跳过、0失败；PDF 12通过；文献下载完整103项通过）。
原生会话专项7项覆盖实际开场、故障重试及同身份恢复，实际适配器5项
集成测试通过。未启动收费研究/评分会话，未声称完成科学收益验证。

## 历史设计和比较边界

原版基线为 2026-09-18 核对的官方
`https://github.com/tiangong-ai/agent-skills` 主分支提交
`5e692461708a4e02c1012086a59d2bd75da99673`。这是新的官方原版对照，
与旧实验的本地兼容版本分开标识。新版从同一提交派生，改动限定在
研究方案至 `research-design` gate 的原生宿主分工；CLI、独立评审、
已完成 gate 和后续阶段仍使用现行契约。

共同工程兼容层单独记录：复用已有的文件系统时钟修复，避免将新下载误判为
快照前文件；保留实验已用的哈希绑定本地 CLI 支持，使 `X.Y.Z-local.N`
运行包仍通过已有 CLI binding 验证。两组使用相同兼容层，不把它计为编排差异。
官方来源提交与实验实际 commit 分别保存，精确值以导出的版本清单为准。

工作假设：持续科学作者的上下文与工程交付分开，可能改善方案的科学判断，
也可能增加协调成本。以同题、同模型、同渠道、同总预算比较，全部角色计费。
原版默认 Policy pack 与 reviewer rubrics 原封保留；新版没有另改科学评分标准。
正式评分仍由实验组织者配置，Skill 不自动增加 Astra/GLM 评分轮次。

2026-09-18 的 v2 修订落实用户校正：科学子 agent 直接使用科研工具，自主
检索、阅读与撰写；工程主 agent 接通/修复工具，并独立完成任意科学返回的
标准化、结构化和提交。v1 的主 agent 代检索和子 agent 转写核对已退出新流程。
原有科学规则按原文传给作者，不用新角色提示替换。旧开发批次仍绑定原提交，
其结果不随本次修订更新或重跑。

## Git 分支和不可变材料

本地实验分支分别为 `codex/auto-original-20260918` 与
`codex/auto-policy-delegation`。各有独立 worktree，不在运行目录来回 checkout。
分支名字是选择入口；每批还必须锁定完整 commit，分支移动时重新准备新批，
不改变已准备或运行中的实验。

在准备机器执行（将 COMMIT 替换为该分支经核对的完整提交）：

```bash
node scripts/skill-variant.mjs export --repo /absolute/path/to/skills-repo --branch codex/auto-original-20260918 --commit COMMIT --output /absolute/path/to/new-original-bundle
node scripts/skill-variant.mjs export --repo /absolute/path/to/skills-repo --branch codex/auto-policy-delegation --commit COMMIT --output /absolute/path/to/new-delegated-bundle
node scripts/skill-variant.mjs verify --repo /absolute/path/to/skills-repo --output /absolute/path/to/variant-bundle --commit COMMIT
```

导出只读取 Git 对象；忽略 worktree 未提交文件，拒绝软链接、错误分支提交和
覆盖旧目录。`variant.json` 记录分支、commit、Git skill tree、逐文件原始哈希
及清单哈希。运行前校验实际字节；组织者另将该清单哈希写入批次冻结清单。
验证还从指定可信仓库的该 commit 重算 Git 对象并比对，拒绝重算本地清单后
伪装为原提交的文件；这仍不是对提交来源的外部签名认证。

通过现有 workspace setup 的已审阅 orchestrator/source pin 安装选定版本。
已管理 workspace 的安装树由 CLI 绑定，不能把另一分支文件直接盖进旧锁。
两个实验臂必须使用各自新工程身份与状态。组织者可保留两份 bundle；
每个生产者的可读目录只包含所选版本和自己的科学材料。

## 接入现有实验启动器

实验项目的公共 launcher/bridge 属于实验根目录，不复制进本 Skill。
现有历史配置关闭 native `multi_agent`，并固定旧 snapshot resolver；新批
准备器必须显式绑定以下差异，不能仅 checkout 一个分支就宣称完成接入：

| 配置 | 原版 | 职责分离版 |
| --- | --- | --- |
| Skill/提示词/引用资源 | 原版 bundle | 新版 bundle |
| bridge 的 resolver | 所选 bundle 的 scripts/research_cli.mjs | 同左，指向新版 |
| native child | 沿用原版单 producer 配置 | 开启，持续一位 policy_scientist |
| scientific child 上下文 | 不适用 | 不继承工程对话；原有科学规则、题目与自选证据 |
| 工程工具 | 原 producer | controller |
| 科学取材 | 既有受控证据网关 | scientist 直接调用同一网关，自主选择查询和来源 |
| 科学交付 | 原 producer | scientist 自由文本/文件；controller 独立转换和校验 |
| revision 计数 | 现行 task-wide runner | 同一口径，跨恢复和 generation 累计 |
| 用量 | producer + reviewer | controller + child + reviewer，去重汇总 |

若 launcher 关闭 host Skill discovery，必须把所选入口的内容或明确读取指令
放进启动提示，并将该目录加入只读许可；不能只安装而不加载。
使用 bundle 对应的 resolver，不经过用户全局 Skill 或历史固定快照。

Codex native scientist 的模板在
`tiangong-auto-research/assets/policy-delegation/codex-scientist.toml`。
复制到该新工程的 `.codex/agents/policy_scientist.toml`；在主配置中启用
`features.multi_agent`，并按宿主实际版本设置子 agent 并发上限为一位。
模板针对包含工程操作的 `experiment` MCP，在 child 中禁用它；安装器必须
另给科学专用 MCP 或固定操作的本地 client。当前原生 v2 的创建入口不采用
自定义角色配置，也未自动继承 MCP，因此本地 client 是显式适配选项。
client 直接连接既有屏蔽网关，仅接收检索和全文读取，不运行任意命令；凭证、
原始被屏蔽内容和正式控制操作留在外部服务。实际科研工具仍须在真实子会话
中验收，不以父进程能调用替代。工具故障报主 agent 修复，修复后子 agent 续做。
不要把模板的权限意图写成已验证隔离：检查 resolved configuration 与实际
child tools。配置依据为[官方子 agent 文档](https://learn.chatgpt.com/docs/agent-configuration/subagents)，
具体命令和支持字段以实验锁定宿主的只读诊断为准。

## 验收与剩余研究资格

离线验收：干净容器中先观察新回归在原版失败，再在新版新容器通过；
两次都运行全部 academic-paper-download unittest discovery。测试覆盖精确
材料、会话一致性、审阅分流、第四次 revision 拒绝、禁止转写核对任务、原科学
标准与直接工具的必要绑定，以及分支隔离。
`scripts/run-auto-research-tests.sh` 汇总失败后继续其它 suite，保留 RED
退出码，同时确保文献获取的完整测试被执行。

随后在新批准备时做无模型配置预检，验证所选 Skill、resolver、模型、证据
网关、child 功能和正式修订通道。跨角色真实调用、持续 child 恢复、实际权限
继承及完整 token 汇总需要预先计划的开发题试跑验证。本次代码/离线测试
不等同于科学性能验证，也不启动实验或额外付费 reviewer。

维护者审阅本次 route 命中的 AGENTS、docpact、README 中英文、仓库契约、
架构、开发、文档标准及文档索引。CLI 机器契约和默认 Policy pack 不变；
职责细节以安装包内 `references/policy-delegation.md` 为唯一工作说明。

当前 v3 使用 handoff schemaVersion 3，只有 draft/revise。v1/v2 和 check-translation
会明确报错，防止新运行默默沿用旧实验逻辑。工具清单/哈希只是可核验声明，
真实子会话的调用记录才证明可用性。控制器独立做科学文字到正式字段的对应
检查；只有缺失科学决策时才用自然语言询问作者，不转发工程表格或校验日志。

验证层次：容器验证消息构造、边界与全部既有单测；实验目录适配器验证实际
client—服务—既有网关接口；独立原生mock探针验证子agent可调用该client。
这些工程检查不证明科学质量提升。正式新批仍需绑定新commit和新工作区，
在真实证据网关通过预检后才启动；历史生产和最终评价保持终态。

### v3 子 agent 上下文核验修正

旧开发题事件记录未见科学子 agent 主动读取 Skill，但它接收并处理了哈希核对、
完整工程诊断和字段修复。v2 的直接工具探针仅证明工具可达，其提示词与实际
科研启动不同；v2 交接仍含框架角色、会话绑定与审阅元数据。因此该探针不能
作为子 agent 无需理解 Auto Research 的验收。

v3 将子 agent 的提示缩为科学探索、自由表达与工具故障反馈；全部绑定、哈希、
阶段、审阅原件及分流依据留在父侧 audit。主进程提取原文中的科学要求并保留
完整出处/省略映射，向子 agent 传递科学内容，不传整本流程手册。科学评语保留
全部实质质疑，改为自然语言并保存对应原评语，避免把字段修复任务发回作者。

运行适配还必须检查真实子会话继承的说明、自动 skill 发现、祖先 AGENTS、
可读目录和工具错误。子 agent 的工作目录仅含科学任务、材料和工具；父侧
安装清单及审计目录不可读。旧 v2 prepare_channel 的父工作区读权限与可见
installation.json 不满足这一资格。须在新适配上验收，不能因本次消息构造
测试通过就宣称宿主已实现隔离。此次没有启动或重开已完成的开发题。

### 2026-09-18 v3 运行隔离修复

后续实际运行核验发现：内置 spawn 会继承主侧 engineering MCP；关闭 host
Skill discovery 也未移除内置 system skills。新的实验适配改为主进程通过可信
宿主接口控制一个独立、持续的官方原生科学会话，不使用内置 spawn。科学宿主
当时单独配置为零 MCP、零可用 Skill，科学目录不含框架或工程清单；工具使用、
故障反馈和自由返回仍由同一科学身份完成。主侧用工程接口修复、结构化和提交。
七项运输/恢复测试及一次真实双宿主模拟验收通过，实际科学会话确认没有
MCP/Skill，私有框架文件不可读，科研笔记可写。此前失败探针及全部用量保留。
具体实现和原生记录位于实验根目录的
`organizer/infrastructure/auto-policy-runtime-v3-20260918`，不是新的科学结果。
该零 Skill 配置随后被用户明确纠正，属于隔离范围过宽的历史实现；新运行按
下述科研 Skill 配置准备，保留当时的真实验收记录。
本次 helper 另要求绑定实际会话的 context 检查，拒绝仍暴露工程工具/技能的
消息交接；该记录属于工程验收，不重开或替代科学 gate。

这次新增 context 回归在独立干净容器中先出现9项失败，修复后仓库26项通过、
1项跳过、0失败；PDF 12项与全部103项文献下载测试通过。实际独立科学宿主
行为验收与 helper 交接校验分层记录，不重复启动科研会话来验证离线消息格式。

### 2026-09-19 科研 Skill 恢复

科研子会话可以发现并按需读取科研 Skill，自主调用同一屏蔽证据通道。主进程
仍负责运行环境、结构化交付和正式送审。默认提供论文、报告、专利、全文阅读、
原版科学要求五个科研视图；混合 wrapper 的安装、凭证及登记说明留在主侧。
这些视图描述当前真实支持的 query/source/count 和 URL 读取，未宣称支持所有
独立 wrapper 的原始过滤参数、本地上传或下载制品。各视图的来源及传输适配
说明保存在 assets/policy-delegation/scientific-skills-provenance.json。

目录可按研究需求扩展，不把五个入口当作封闭研究范围。科学标准继续原文传递，
正式独立审阅及实质科学意见继续保留，作者按任意可读形式返回成果。两实验组
共用资源的事实保持不变；此修复不证明职责分离的科学收益，也不改历史结果。

helper 校验实际启用目录与经审阅的科研目录一致，路径/字节检查由宿主执行。
在新干净容器先复现科研 Skill 被拒绝，再通过全套回归（含全部文献下载测试）。
原生 skills/list 无模型预检确认五个入口可发现；适配器单测执行安装后 Skill 中
的工具示例。未发起研究、评分或新的模型行为探针；旧零 Skill 行为验收仅证明
旧配置，本次不借用它声称已经观察过模型在新目录中的科研行为。

### 2026-09-18 v2 修订验收（历史）

在独立干净容器中，新增交接回归先出现8项失败；修复后仓库Node suite为
25通过、0失败、1跳过，PDF suite为12通过，并执行全部103项文献下载Python
测试。其它既有解析与SCI/report/patent套件通过。skill-creator和docpact strict
检查通过。未修改Docker/依赖输入，本次为本地实验分支修订，不发布或创建PR。

实验目录的直接工具适配器通过5项无模型运输测试，包括子端自选检索后读取、
故障修复后继续、拒绝工程操作、防重复调用及中断回执处理。另一次真实原生
父/子工程探针（Sol/high、mock语料）由子会话自行完成检索与阅读，工程操作
被拒绝；没有新增科研或评分会话。该探针验证本地客户端可达性，不声称重新
验证了真实文献服务，也不证明新版科学质量。精确原生记录与各角色用量保存在
实验目录的独立基础设施验收记录中。

### 2026-09-19 科学权责通道修复（v4）

本地分支 `codex/auto-policy-authority-isolation` 保留原科学资源和自由返回，
取消主 agent 的任意文本追问。Policy 文章类型按作者科学内容适配，
模板新增要求不再作为作者的研究指令。已完成 gate 与历史导出保持原样。

新增 host-only `authority_channel.py`：主 agent 只请求事件 ID 的递送；
科学反馈由组织者对真实官方评语做一次来源核对和语义分流，逐条保留科学
质疑，工程和未来义务留在主侧。无需新增整理/评审模型。成功维修自动发送
固定通知。来源记录和 inbox 必须位于两个模型写权限之外；适配器同时关闭
公开工具和 native-session 的自由文本路径。哈希与子串检查仅验证出处，
语义分流仍由组织者负责，不宣称代码能自动理解全部科学/工程差异。

测试使用离线官方运输替身和真实旧失效消息，不调用研究或评分模型。
具体验收日志及新运行时位于实验根目录的
`organizer/infrastructure/auto-policy-runtime-v4-20260919`。
在新的批次中安装该适配器与本分支精确导出；旧批次入口和旧运行目录
不原地替换。本次验收范围是工程和权限边界，不宣称已验证科学质量提升。

验收：新干净容器 RED 为新增边界回归失败；修复后的另一新容器 Node
suite 27通过、1跳过、0失败，PDF suite 12通过，文献下载完整103项
通过；解析与 SCI/report/patent 等套件通过。宿主适配器6项无模型集成
测试通过，skill-creator 与 docpact strict 通过。未修改容器或依赖输入。
