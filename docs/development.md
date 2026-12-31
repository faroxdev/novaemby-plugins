# 开发与发布

本仓库共用根目录的 `go.mod` 和 `index.json`。Go 版本和 [NovaEmby SDK](https://github.com/Mzxya/novaemby-plugins) 版本由 `go.mod` 指定。每个插件独立管理版本号和更新记录。

## 新增插件

1. 在 `plugins/<id>/` 下创建 Go 主程序和 `manifest.json`。目录名必须与清单的 `id` 一致。清单中的 `name` 是用户看到的插件名，`entry` 列出支持的平台和包内程序路径。参考 [NovaEmby 插件开发教程](https://github.com/Mzxya/novaemby-plugins/blob/main/docs/插件开发教程.md) 和 [NovaMesh 清单](../plugins/novamesh/manifest.json)。
2. 将插件专用的代码、资源、测试和使用说明放在该目录下。如需验证构建产物，可提供 `test-bundle.sh`。发布时，Linux amd64 运行器从仓库根目录用 Bash 调用它，第一个参数是解压后的插件目录。
3. 添加 `CHANGELOG/<版本号>.md`，版本号与清单中的 `version` 一致。将插件和使用说明链接加入[首页](../README.md)的插件列表。无需修改发布脚本或手工追加索引条目。

## 本地检查和构建

从仓库根目录执行以下命令。将 `id` 换成要构建的插件 ID。

```sh
export GOWORK=off GOFLAGS=-buildvcs=false
id=novamesh
tool=github.com/Mzxya/novaemby-plugins/tools/mkrepo
go mod verify
go run "$tool" check -plugin "plugins/$id"
go vet ./...
go test -race -shuffle=on -count=1 ./...
go run "$tool" build -plugin "plugins/$id" -out dist
```

输出文件为 `dist/<id>-<版本号>.zip`。NovaMesh 也保留了 [build.sh](../plugins/novamesh/build.sh) 快捷命令。修改其 CD2 消息定义后，在 `plugins/novamesh` 下执行 `protoc --go_out=. --go_opt=paths=source_relative internal/wire/cd.proto`。

## 发布和重试

- 推送到 `main` 或在该分支手动运行 [发布工作流](../.github/workflows/release.yml)。拉取请求只执行检查。
- 工作流遍历 `plugins/*/manifest.json`，按插件 ID 和版本号跳过已收录的版本。要发布某个插件的改动，只需更新该插件的版本和对应的更新说明。
- 所有待发布的包都通过构建、ZIP 校验和各自的可选测试后，工作流为每个版本创建标签为 `<id>-v<版本号>` 的 Release。预发布版本会标记为 Pre-release。
- 工作流下载并逐字节核对发布包，再将各版本的地址、校验值和更新说明合并到同一个 `index.json`，一次提交。中断后可重新运行，已有发布包不会被覆盖。若同一版本的包内容不一致，工作流会停止，请先核对对应标签和构建环境。
