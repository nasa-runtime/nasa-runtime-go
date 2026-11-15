package job

import (
	"archive/zip"
	"bytes"
	_ "embed"
	"errors"
	"io"
	"strings"
	"sync"
	"time"
)

const (
	CronTZDBVersion      = "2025b"
	MaxCronZoneBytes     = 128
	maxCronZoneDataBytes = 32 * 1024
)

var ErrCronZone = errors.New("nadis/job: cron zone rejected")

//go:embed tzdata/zoneinfo.zip
var cronZoneArchive []byte

var (
	cronZoneOnce  sync.Once
	cronZoneFiles map[string]*zip.File
)

// prepareCronZones 业务作用：一次装载编译产物中的固定时区目录，拒绝部分或重复目录而不访问宿主文件与环境。
// 参数说明: 无。
// 返回：完整私有目录一次发布；归档不成立时保持不可用，不回退到系统tzdb。
func prepareCronZones() {
	archive, err := zip.NewReader(bytes.NewReader(cronZoneArchive), int64(len(cronZoneArchive)))
	if err != nil || len(archive.File) != 597 {
		return
	}
	files := make(map[string]*zip.File, len(archive.File))
	for _, file := range archive.File {
		if len(file.Name) == 0 || len(file.Name) > MaxCronZoneBytes || file.UncompressedSize64 > maxCronZoneDataBytes || files[file.Name] != nil {
			return
		}
		files[file.Name] = file
	}
	cronZoneFiles = files
}

// loadCronLocation 业务作用：从冻结IANA目录解析有界名称与别名，防止宿主ZONEINFO、Local或系统更新改变共享时刻。
// 参数说明：
// - value：最多128原始字节的时区名称，外围仅去共同ASCII空白，空值默认UTC，别名保持原身份。
// 返回：原规范名称和私有Location；未知名称、材料、共同回拨语义或预算不成立只返回固定ErrCronZone，不访问外部路径。
func loadCronLocation(value string) (string, *time.Location, error) {
	if len(value) > MaxCronZoneBytes {
		return "", nil, ErrCronZone
	}
	name := strings.Trim(value, " \t\r\n\v\f")
	if name == "" {
		name = "UTC"
	}
	if name == "UTC" {
		return "UTC", time.UTC, nil
	}
	cronZoneOnce.Do(prepareCronZones)
	file := cronZoneFiles[name]
	if file == nil {
		return "", nil, ErrCronZone
	}
	reader, err := file.Open()
	if err != nil {
		return "", nil, ErrCronZone
	}
	body, readErr := io.ReadAll(io.LimitReader(reader, maxCronZoneDataBytes+1))
	closeErr := reader.Close()
	if readErr != nil || closeErr != nil || len(body) > maxCronZoneDataBytes {
		return "", nil, ErrCronZone
	}
	location, err := time.LoadLocationFromTZData(name, body)
	if err != nil || !cronZoneHasSharedOverlaps(location) {
		return "", nil, ErrCronZone
	}
	return strings.Clone(name), location, nil
}

// cronZoneHasSharedOverlaps 业务作用：限制名称属于整小时回拨的共同计算域，避免不同原引擎在非整小时重复时段选择不同触发实例。
// 参数说明：
// - location：归档形成的私有位置，不接收宿主自定义规则。
// 返回：共同年份域内全部回拨均为整小时且区间扫描有界时true；证据不足或非整小时回拨返回false，不形成可登记定义。
func cronZoneHasSharedOverlaps(location *time.Location) bool {
	if location == nil {
		return false
	}
	cursor, previousOffset, previous := int64(0), 0, false
	for interval := 0; interval < 1024; interval++ {
		instant := time.UnixMilli(cursor).In(location)
		_, offset := instant.Zone()
		_, end := instant.ZoneBounds()
		// 非整小时回拨的原引擎后继并不总相同，必须在声明进入共享持久状态之前拒绝此时区。
		if previous && previousOffset > offset && (previousOffset-offset)%3600 != 0 {
			return false
		}
		if end.IsZero() || end.UnixMilli() >= cronZonedEndMillis {
			return true
		}
		if end.UnixMilli() <= cursor {
			return false
		}
		previousOffset, previous = offset, true
		cursor = end.UnixMilli()
	}
	return false
}
