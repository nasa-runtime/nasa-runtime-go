package naobject

import (
	"context"
	"errors"
	"os"
	"strconv"

	"github.com/redis/go-redis/v9"
)

const maxVideoScratchFiles = 4

var videoScratchSlots = make(chan struct{}, maxVideoScratchFiles)

var readVideoChunkScript = redis.NewScript(`
if redis.call('HSTRLEN', KEYS[1], ARGV[1]) > tonumber(ARGV[2]) then
    return -1
end
return redis.call('HGET', KEYS[1], ARGV[1])
`)

// validateVideoInputSize 业务作用：在正式发布或启动解码前拒绝不完整或超量的整段原视频。
// 参数说明：
// - size：新请求声明或实际拼装的正文总字节数。
// 返回：正文非空且不超出统一预算时成功。
func validateVideoInputSize(size int64) error {
	if size <= 0 || size > maxVideoSourceBytes {
		return chunkErr("视频输入必须为 1 至 128 MiB 范围内的非空正文")
	}
	return nil
}

// readVideoChunk 业务作用：只读取当前原视频总预算仍可容纳的单片缓存数据。
// 参数说明：
// - ctx：该片物理读取的期限。
// - store：本次合并的原分片缓存。
// - key：原缓存中的会话身份。
// - part：规范的分片序号。
// - remaining：整段视频保留给剩余分片的字节数。
// 返回：原片字节；缺片、超量或源故障时失败并保留原计划。
func readVideoChunk(ctx context.Context, store ChunkStore, key string, part int32, remaining int64) ([]byte, error) {
	field := strconv.Itoa(int(part))
	var data []byte
	if native, ok := store.(*RedisChunkStore); ok {
		// 长度与正文在同次 Redis 读取中确认，超量的物理分片不能进入客户端内存。
		raw, err := readVideoChunkScript.Run(ctx, native.client, []string{key}, field, remaining).Result()
		if errors.Is(err, redis.Nil) {
			return nil, chunkErr("原视频缺少第 %d 片", part)
		}
		if err != nil {
			return nil, cacheErr("读取有界视频分片失败: %v", err)
		}
		body, ok := raw.(string)
		if !ok {
			return nil, chunkErr("合并视频分片超过剩余容量")
		}
		data = []byte(body)
	} else {
		body, err := store.HGet(ctx, key, field)
		if err != nil {
			return nil, err
		}
		data = body
	}
	if data == nil {
		return nil, chunkErr("原视频缺少第 %d 片", part)
	}
	if int64(len(data)) > remaining {
		return nil, chunkErr("合并视频分片超过剩余容量")
	}
	return data, nil
}

// openVideoScratch 业务作用：在受信根内建立本次派生独占的有界临时文件责任。
// 参数说明：
// - dir：宿主授权写入的临时根位置。
// 返回：已移除目录项的普通文件和退出动作；关闭时内核释放实际空间和本地额度。
func openVideoScratch(dir string) (*os.File, func(), error) {
	if dir == "" {
		return nil, nil, ioErr("缺少视频暂存根")
	}
	// 同时持有的拼装文件数量有界，并在派生过程真正结束之后才归还。
	select {
	case videoScratchSlots <- struct{}{}:
	default:
		return nil, nil, chunkErr("视频拼装达到本地并发上限")
	}
	transferred := false
	defer func() {
		if !transferred {
			<-videoScratchSlots
		}
	}()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, nil, ioErr("准备视频暂存根失败: %v", err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, nil, ioErr("打开视频暂存根失败: %v", err)
	}
	defer root.Close()
	token, err := newNFSChunkToken()
	if err != nil {
		return nil, nil, err
	}
	name := ".nasa-video-" + token
	file, err := root.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return nil, nil, ioErr("创建原视频暂存失败: %v", err)
	}
	// 准备完成后仅持有文件描述符，失败、取消或进程退出不需要再解析业务路径。
	if err := root.Remove(name); err != nil {
		_ = file.Close()
		_ = root.Remove(name)
		return nil, nil, ioErr("移除视频暂存目录项失败: %v", err)
	}
	transferred = true
	return file, func() {
		_ = file.Close()
		<-videoScratchSlots
	}, nil
}
