# novaemby-plugins

这是 faroxdev 维护的 NovaEmby 第三方插件仓库。添加一次仓库，就可以在插件商店里分别安装、更新需要的插件。

## 添加仓库

用管理员账号打开 NovaEmby 的 **插件商店 → 仓库**，添加以下地址，名称填 `novaemby-plugins`。

```text
https://raw.githubusercontent.com/faroxdev/novaemby-plugins/main/index.json
```

已经添加过 NovaMesh 仓库的用户，建议将原订阅地址更新为上面的地址。NovaMesh 的插件 ID 仍为 `novamesh`，无需卸载或重新配对。

## 插件列表

| 插件 | 功能 | 安装要求 |
| --- | --- | --- |
| [NovaMesh](plugins/novamesh) | 和好友比对电影、整剧及缺集，可选按媒体库授权 CloudDrive2 秒传。[分享范围与隐私](docs/guide.md#好友能看到什么) | NovaEmby 0.18.13 及以上，Linux amd64 / arm64 |

回到插件商店，按名称搜索并安装。也可以从 [Releases](https://github.com/faroxdev/novaemby-plugins/releases) 下载对应插件的 ZIP 文件手动上传。第三方插件未经官方签名，可以联网和读取容器可访问的文件，请只安装信任的插件。

## 开发

每个插件在 `plugins/<id>/` 下独立维护代码、清单和更新记录。GitHub Actions 只发布尚未收录的版本，所有插件共用一个 [仓库索引](index.json)。详见[新增插件、构建和发布](docs/development.md)。
