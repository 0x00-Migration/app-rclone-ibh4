# 第三方组件与许可证

本应用随包分发 **rclone v1.76.0**（官方 linux/amd64 构建），运行时位于 `public/runtime/rclone`。

| 组件 | 版本 | 许可证 | 来源 |
| --- | --- | --- | --- |
| rclone | v1.76.0 | MIT | <https://github.com/rclone/rclone> |
| Go（rclone 运行时） | go1.27.3 | BSD-3-Clause | <https://go.dev/> |
| Go 标准库与 rclone 依赖 | 随 rclone 构建 | BSD-3-Clause / MIT / Apache-2.0 等 | 见 rclone 仓库 `go.mod` 与 `vendor/` 许可证 |

## 说明

- **rclone** 以 MIT 许可证发布；本仓库只负责下载官方二进制、启动 `rclone rcd` 并提供界面，
  未修改 rclone 源码。
- **Go 运行时** 以 BSD-3-Clause 许可证发布，随 rclone 官方二进制一起分发。
- rclone 附带的第三方 Go 模块许可证可在上游仓库的 `go.mod`、`vendor/modules.txt` 及各模块
  `LICENSE` 文件中查看。
- 应用自身的 `server.ts`、`index.html`、`scripts/` 为本仓库新增代码。

如对许可证有疑问，请以 rclone 官方仓库与 Go 官方发布中的 LICENSE 文本为准。
