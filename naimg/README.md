# naimg

对内存图片进行尺寸调整、压缩与重新编码。导入 `nasa/naimg`。`Compress` 接收字节和 `CompressOpts`，返回新编码字节或带 Kind 的 `ImageError`。

## 用法与配置

`CompressScale(data, quality, scale, format)` 按比例缩放；`CompressSize(data, quality, width, height, keepAspect, format)` 适合目标宽高。基础入口的可选指针区分未配置与显式数值。

| 选项 | 行为 |
| --- | --- |
| `Quality` | 有限的 0..1，仅影响 JPEG；nil 使用编码器默认值 |
| `Width`、`Height` | 任一尺寸优先于 Scale，必须为正。单边指定时按原比例推导另一边 |
| `KeepAspectRatio` | nil/true 保持比例贴框，false 拉伸 |
| `Scale` | 有限正值，可放大 |
| `Filter` | 默认 Lanczos，可选最近邻、线性、CatmullRom、Gaussian |
| `format` | 空值沿用输入格式；输出支持 jpeg/jpg、png、gif |

同时指定宽高时，可按原比例缩放到目标框或拉伸到精确尺寸。贴框也可等比放大小图。支持格式由实际解码器决定；GIF 重新编码只保留单帧像素。

## 资源与失败边界

先校验参数和显式目标框，再完整解码。计算实际输出尺寸后复验 1 亿像素上限，超限时返回 `KindInvalidArgument`。宿主在调用前限制输入字节、解码尺寸、并发数与处理时长；同步处理没有 context 强制中断。

错误区分 Decode、Encode、Unsupported、InvalidArgument。无后台 owner、连接或关闭动作，不读取 YAML；通过返回错误和宿主耗时/容量指标观察。

[对象存储](../naobject/README.md) · [安全策略](../SECURITY.md)
