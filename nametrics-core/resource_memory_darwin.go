//go:build cgo

package nametrics_core

/*
#include <libproc.h>
#include <sys/proc_info.h>
*/
import "C"

import (
	"os"
	"unsafe"
)

// resourceProcessMemory 业务作用：使用 Darwin 进程接口读取本进程实际 RSS、虚拟地址和线程数。
// 参数说明: 无。
// 返回：系统返回完整进程结构时交付三项值，结构大小不符或权限拒绝时不可用。
func resourceProcessMemory(_ int) ([]Sample, string) {
	var info C.struct_proc_taskinfo
	length := C.int(unsafe.Sizeof(info))
	if C.proc_pidinfo(C.int(os.Getpid()), C.PROC_PIDTASKINFO, 0, unsafe.Pointer(&info), length) != length || info.pti_threadnum < 0 {
		return nil, "unavailable"
	}
	return resourceMemorySamples(float64(info.pti_resident_size), float64(info.pti_virtual_size), float64(info.pti_threadnum)), "ready"
}
