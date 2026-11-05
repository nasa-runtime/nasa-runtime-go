# naimg

对内存图片进行尺寸调整、压缩与重新编码。导入 `nasa/naimg`。`Compress` 接收字节和 `CompressOpts`，返回新编码字节或带 Kind 的 `ImageError`。

## 用法与配置

`CompressScale(data, quality, scale, format)` 按比例缩放；`CompressSize(data, quality, width, height, keepAspect, format)` 适合目标宽高。基础入口的可选指针区分未配置与显式数值。

| 选项 | 行为 |
| --- | --- |
| `Quality` | 有限的 0..1，仅影响 JPEG；nil 使用编码器默认值 |
| `Width`、`Height` | 同时提供时优先于 Scale，必须为正 |
| `KeepAspectRatio` | nil/true 保持比例贴框，false 拉伸 |
| `Scale` | 有限正值，可放大 |
| `Filter` | 默认 Lanczos，可选最近邻、线性、CatmullRom、Gaussian |
| `format` | 空值沿用输入格式；输出支持 jpeg/jpg、png、gif |

单独只设置 Width 或 Height 不进入定宽高分支；需要明确尺寸时同时指定两个值。支持格式由实际解码器决定；GIF 重新编码不保证保留动画、元数据或原始压缩字节。

## 资源与失败边界

先校验参数，再完整解码、缩放、编码。当前 Go 没有 Rust 的统一输出像素硬上限，不应把参数合法等同于安全内存预算。宿主在调用前限制输入字节、解码尺寸、目标像素、并发数与处理时长；同步处理没有 context 强制中断。

错误区分 Decode、Encode、Unsupported、InvalidArgument。无后台 owner、连接或关闭动作，不读取 YAML；通过返回错误和宿主耗时/容量指标观察。

[对象存储](../naobject/README.md) · [安全策略](../SECURITY.md)
