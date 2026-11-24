package nafka

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
)

var (
	ErrCheckpointCapacity = errors.New("Kafka replay checkpoint capacity is exhausted")
	ErrCheckpointCorrupt  = errors.New("Kafka replay checkpoint archive is corrupt")
)

// MaxReplayCheckpointBytes 限制跨语言回放 checkpoint 的持久归档长度。
const MaxReplayCheckpointBytes = 2 << 20

// Encode 业务作用：将完整回放 checkpoint 编码为各端可验证的 NSKCP001 归档。
// 参数说明: 无。
// 返回：固定正文及 SHA-256 校验和。非法合同、序号或范围不能持久化。
func (c ReplayCheckpoint) Encode() ([]byte, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	payload := appendReplayText([]byte("NSKCP001"), c.TaskID)
	payload, err := hex.AppendDecode(payload, []byte(c.ContractFingerprint))
	if err != nil {
		return nil, ErrCheckpointConfig
	}
	payload = binary.BigEndian.AppendUint64(payload, c.Generation)
	payload = binary.BigEndian.AppendUint64(payload, c.Revision)
	payload = binary.BigEndian.AppendUint32(payload, uint32(len(c.Positions)))
	for _, position := range c.Positions {
		payload = appendReplayRange(payload, position)
		payload = binary.BigEndian.AppendUint64(payload, uint64(position.NextOffset))
	}
	if len(payload)+sha256.Size > MaxReplayCheckpointBytes {
		return nil, ErrCheckpointCapacity
	}
	checksum := sha256.Sum256(payload)
	return append(payload, checksum[:]...), nil
}

// DecodeReplayCheckpoint 业务作用：从有界归档恢复同一持久确认进度。
// 参数说明：
// - archive：本次完整读取的 NSKCP001 归档。
// 返回：校验和、共同格式和完整进度均有效的独立 checkpoint，失败无局部结果。
func DecodeReplayCheckpoint(archive []byte) (ReplayCheckpoint, error) {
	const minBytes = 8 + 2 + 1 + sha256.Size + 16 + 4 + sha256.Size
	if len(archive) < minBytes {
		return ReplayCheckpoint{}, ErrCheckpointCorrupt
	}
	payload := replayArchivePayload(archive, "NSKCP001", MaxReplayCheckpointBytes)
	if payload == nil {
		return ReplayCheckpoint{}, ErrCheckpointCorrupt
	}
	reader := replayArchiveReader{remaining: payload}
	checkpoint := ReplayCheckpoint{
		TaskID:              reader.text(128),
		ContractFingerprint: hex.EncodeToString(reader.take(sha256.Size)),
		Generation:          reader.number(8),
		Revision:            reader.number(8),
	}
	count := reader.count()
	if reader.failed {
		return ReplayCheckpoint{}, ErrCheckpointCorrupt
	}
	checkpoint.Positions = make([]ReplayPosition, 0, count)
	for range count {
		position := reader.position()
		position.NextOffset = int64(reader.number(8))
		if reader.failed {
			return ReplayCheckpoint{}, ErrCheckpointCorrupt
		}
		checkpoint.Positions = append(checkpoint.Positions, position)
	}
	if len(reader.remaining) != 0 || checkpoint.Validate() != nil {
		return ReplayCheckpoint{}, ErrCheckpointCorrupt
	}
	return checkpoint, nil
}
