# 开发流程（必须遵守）

## 独立工作树

- 所有代码改动必须在独立 git worktree / 功能分支中进行。
- 禁止在主分支（main）所在 checkout 上直接修改、调试或试验。
- 生产服务引用的主 checkout 与 release 快照不属于开发工作区；
  部署只能走发布流程，不能把生产目录当编辑器。

## Pull Request 必须项

- 任何改动合入 main 前必须开 PR，经审查通过后合并。
- 禁止直接 push 到 main，禁止未过审自行合并。
- PR 必须附验证证据（测试输出、生产/验收结果），审查发现的问题
  修复并复验后才能请求合并。

## 验证入口

- 提交前运行 `./scripts/check.sh`（Ruff + pytest + systemd 校验），
  全绿才可提交 PR。
- 生产部署与回退流程见 `README.md`；部署到生产前由人拍板，
  agent 不自行上线。
