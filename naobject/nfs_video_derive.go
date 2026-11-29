package naobject

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
)

// NFSVideoFrameReceipt 保存单帧固定路径、已验证的内容和当前确认状态。
type NFSVideoFrameReceipt struct {
	Path   string
	State  VideoObjectState
	Bytes  int64
	SHA256 [32]byte
}

// NFSVideoDerivationReceipt 记录原卷上的完整主对象与有序帧结果。
type NFSVideoDerivationReceipt struct {
	Source NFSChunkReceipt
	Frames []NFSVideoFrameReceipt
}

// DeriveVideo 业务作用：从同一卷已确认的主对象派生稳定帧，并在重试时采用原物理文件。
// 参数说明：
// - ctx：原卷查证、派生与持久回执的共同期限。
// - source：已经确认的原上传计划。
// - frames：在本次上传上固定的一组已授权派生声明。
// 返回：原主对象和逐帧结果；中断后同一声明可查回原帧，已确认目标缺失时保留原事实。
func (p *NFSChunkPublisher) DeriveVideo(ctx context.Context, source NFSChunkPlan, frames []VideoFrame) (NFSVideoDerivationReceipt, error) {
	if p == nil || ctx == nil || !p.sessions.acceptsPlan(source) || videoInputDemuxer(nfsExt(source.spec.Filename)) == "" {
		return NFSVideoDerivationReceipt{}, chunkErr("NFS 视频源计划无效")
	}
	if err := validateVideoInputSize(source.total); err != nil {
		return NFSVideoDerivationReceipt{}, err
	}
	validated, err := planVideoFrames(frames)
	if err != nil {
		return NFSVideoDerivationReceipt{}, err
	}
	if len(validated) == 0 {
		return NFSVideoDerivationReceipt{}, chunkErr("NFS 视频派生缺少帧声明")
	}
	// 派生和查证期间持有原卷共享权，目录和正文都从同一实际根发起。
	authority, err := p.lockVolume(ctx, false)
	if err != nil {
		return NFSVideoDerivationReceipt{}, err
	}
	defer authority.Close()
	name := strings.TrimPrefix(source.key, nfsChunkUploadKeyPrefix)
	target := path.Join(source.spec.TargetDir, name)
	sourceSeal := sha256.Sum256([]byte(source.manifest))
	state, err := p.sessions.store.client.HMGet(ctx, source.key, "state", "seal", "volume", "target").Result()
	if err != nil {
		return NFSVideoDerivationReceipt{}, cacheErr("NFS 视频源回执未确认: %v", err)
	}
	if len(state) != 4 || state[0] != "COMPLETE" || state[1] != hex.EncodeToString(sourceSeal[:]) ||
		state[2] != p.volumeID || state[3] != target {
		return NFSVideoDerivationReceipt{}, chunkErr("NFS 视频源缺少同一卷的完整回执")
	}
	// 原正文和业务回执须同时匹配；派生一直从已经验证的物理描述符读取。
	localTarget, err := filepath.Localize(target)
	if err != nil {
		return NFSVideoDerivationReceipt{}, chunkErr("NFS 视频原路径无效")
	}
	file, err := openVerifiedNFSFile(ctx, p.root, localTarget, source.total, source.spec.TotalSHA256)
	if err != nil {
		return NFSVideoDerivationReceipt{}, err
	}
	if file == nil {
		return NFSVideoDerivationReceipt{}, chunkErr("NFS 视频源的原文件已缺席")
	}
	defer file.Close()
	material, err := json.Marshal(validated)
	if err != nil {
		return NFSVideoDerivationReceipt{}, chunkErr("NFS 视频派生声明无法持久化")
	}
	digest := sha256.Sum256([]byte(hex.EncodeToString(sourceSeal[:]) + "\x00" + p.volumeID + "\x00" + string(material)))
	plan := nfsVideoKey{
		key:   source.key + ":video",
		seal:  hex.EncodeToString(digest[:]),
		count: len(validated),
	}
	directory := path.Join(source.spec.TargetDir, name+"-frames")
	result := NFSVideoDerivationReceipt{
		Source: NFSChunkReceipt{
			Path:   target,
			Bytes:  source.total,
			SHA256: source.spec.TotalSHA256,
		},
		Frames: make([]NFSVideoFrameReceipt, len(validated)),
	}
	for index, frame := range validated {
		result.Frames[index] = NFSVideoFrameReceipt{
			Path:  path.Join(directory, strconv.Itoa(index+1)+frame.Extension+"."+frame.Format),
			State: VideoObjectPending,
		}
	}
	for index := range validated {
		if err := p.publishNFSVideoFrame(ctx, plan, index+1, file, source.spec.Filename, &validated[index], &result.Frames[index]); err != nil {
			return result, err
		}
	}
	return result, nil
}

// publishNFSVideoFrame 业务作用：为一个固定目标完成从正文承诺到独占发布和原回执确认。
// 参数说明：
// - ctx：当前派生动作的期限。
// - plan：原卷和完整帧声明的持久定位。
// - ordinal：原帧在声明中的一基序号。
// - source：本次已验证的原视频描述符。
// - filename：提供原视频容器边界的名称。
// - frame：本帧完整的冻结声明。
// - receipt：用于记录已确认或仍待查的物理结果。
// 返回：原帧与持久确认均成立时成功；外来文件、失去证据或出站未知保持原状态。
func (p *NFSChunkPublisher) publishNFSVideoFrame(ctx context.Context, plan nfsVideoKey, ordinal int, source *os.File,
	filename string, frame *VideoFrame, receipt *NFSVideoFrameReceipt) error {
	local, err := filepath.Localize(receipt.Path)
	if err != nil {
		return chunkErr("NFS 视频帧目标无效")
	}
	record, err := p.freezeVideoFrame(ctx, plan, ordinal, nil)
	if err != nil {
		return err
	}
	if record.stored {
		receipt.State, receipt.Bytes, receipt.SHA256 = VideoObjectUnknown, record.bytes, record.sha
		present, err := p.nfsVideoFramePresent(ctx, local, record)
		if err != nil {
			return err
		}
		if present {
			return p.finishNFSVideoFrame(ctx, plan, ordinal, local, record, receipt)
		}
		if record.complete {
			// 完成回执已永久固定原帧。文件移除后由宿主恢复存储，本文入口不创建新文件。
			return chunkErr("NFS 已确认视频帧的原文件已缺席")
		}
	}
	body, err := decodeVideoFrameFromStart(ctx, source, filename, frame)
	if err != nil {
		return err
	}
	// 先保存本次可以产生的精确内容，若之后进程退出，其他副本只可查证或使用相同字节。
	receipt.State = VideoObjectUnknown
	record, err = p.freezeVideoFrame(ctx, plan, ordinal, body)
	if err != nil {
		return err
	}
	receipt.Bytes, receipt.SHA256 = record.bytes, record.sha
	var publishErr error
	if !record.complete {
		dir := filepath.Dir(local)
		if err := p.root.MkdirAll(dir, 0o755); err != nil {
			return ioErr("准备 NFS 原帧目录失败: %v", err)
		}
		destination, err := p.root.OpenRoot(dir)
		if err != nil {
			return ioErr("打开 NFS 原帧目录失败: %v", err)
		}
		defer destination.Close()
		publishErr = publishVideoFrame(ctx, destination, filepath.Base(local), body)
	}
	// 竞争者可能已经独占发布同一帧，只有从原卷核对相同字节才能确认。
	present, err := p.nfsVideoFramePresent(ctx, local, record)
	if err != nil {
		return err
	}
	if !present {
		if publishErr != nil {
			return publishErr
		}
		return chunkErr("NFS 视频帧原目标不可确认")
	}
	return p.finishNFSVideoFrame(ctx, plan, ordinal, local, record, receipt)
}

// nfsVideoFramePresent 业务作用：确认固定帧路径确实包含持久原承诺的正文。
// 参数说明：
// - ctx：读取视频帧的期限。
// - local：卷内固定的帧路径。
// - record：原承诺的长度和 SHA-256。
// 返回：正文一致时为真，实际缺席时为假，身份或正文冲突时返回错误。
func (p *NFSChunkPublisher) nfsVideoFramePresent(ctx context.Context, local string, record nfsVideoFrameRecord) (bool, error) {
	file, err := openVerifiedNFSFile(ctx, p.root, local, record.bytes, record.sha)
	if err != nil || file == nil {
		return false, err
	}
	_ = file.Close()
	return true, nil
}

// finishNFSVideoFrame 业务作用：将已复验并同步的原帧保存为可恢复的稳定结果。
// 参数说明：
// - ctx：本次持久确认的期限。
// - plan：同原卷和帧组绑定的声明。
// - ordinal：实际被确认的帧序号。
// - local：已从原卷查证的帧路径。
// - record：本次的持久正文证据。
// - receipt：返回给调用方的逐帧确认。
// 返回：文件和持久确认均完成时成功；回包失败时继续保留原路径待查。
func (p *NFSChunkPublisher) finishNFSVideoFrame(ctx context.Context, plan nfsVideoKey, ordinal int, local string,
	record nfsVideoFrameRecord, receipt *NFSVideoFrameReceipt) error {
	if !record.complete {
		// 文件及目录同步先于回执确认，不能以只写过 Redis 作为已发布证据。
		if err := syncNFSChunkDirectory(p.root, filepath.Dir(local)); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := p.confirmVideoFrame(ctx, plan, ordinal, record); err != nil {
			return err
		}
	}
	receipt.State = VideoObjectConfirmed
	return nil
}
