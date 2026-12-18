// Package sagapb 提供 saga_transport.proto 定义的命令与结果投递消息及服务描述。
package sagapb

import (
	protoreflect "google.golang.org/protobuf/reflect/protoreflect"
	protoimpl "google.golang.org/protobuf/runtime/protoimpl"
	reflect "reflect"
	sync "sync"
	unsafe "unsafe"
)

const (
	_ = protoimpl.EnforceVersion(20 - protoimpl.MinVersion)

	_ = protoimpl.EnforceVersion(protoimpl.MaxVersion - 20)
)

type SagaReceiptKind int32

const (
	SagaReceiptKind_SAGA_RECEIPT_KIND_UNSPECIFIED          SagaReceiptKind = 0
	SagaReceiptKind_SAGA_RECEIPT_KIND_COMMITTED            SagaReceiptKind = 1
	SagaReceiptKind_SAGA_RECEIPT_KIND_DUPLICATE            SagaReceiptKind = 2
	SagaReceiptKind_SAGA_RECEIPT_KIND_DETERMINISTIC_REJECT SagaReceiptKind = 3
	SagaReceiptKind_SAGA_RECEIPT_KIND_RETRYABLE            SagaReceiptKind = 4
)

var (
	SagaReceiptKind_name = map[int32]string{
		0: "SAGA_RECEIPT_KIND_UNSPECIFIED",
		1: "SAGA_RECEIPT_KIND_COMMITTED",
		2: "SAGA_RECEIPT_KIND_DUPLICATE",
		3: "SAGA_RECEIPT_KIND_DETERMINISTIC_REJECT",
		4: "SAGA_RECEIPT_KIND_RETRYABLE",
	}
	SagaReceiptKind_value = map[string]int32{
		"SAGA_RECEIPT_KIND_UNSPECIFIED":          0,
		"SAGA_RECEIPT_KIND_COMMITTED":            1,
		"SAGA_RECEIPT_KIND_DUPLICATE":            2,
		"SAGA_RECEIPT_KIND_DETERMINISTIC_REJECT": 3,
		"SAGA_RECEIPT_KIND_RETRYABLE":            4,
	}
)

// Enum 业务作用：将收据类别作为可选枚举交给协议层。
// 参数说明：无。
// 返回：持有当前数值的独立指针。
func (x SagaReceiptKind) Enum() *SagaReceiptKind {
	p := new(SagaReceiptKind)
	*p = x
	return p
}

// String 业务作用：提供协议值的标准文本表示。
// 参数说明：无。
// 返回：包含消息内容的文本，不应用于自动日志。
func (x SagaReceiptKind) String() string {
	return protoimpl.X.EnumStringOf(x.Descriptor(), protoreflect.EnumNumber(x))
}

// Descriptor 业务作用：提供协议字段和类型定义。
// 参数说明：无。
// 返回：当前枚举描述或消息的压缩文件描述和索引。
func (SagaReceiptKind) Descriptor() protoreflect.EnumDescriptor {
	return file_saga_transport_proto_enumTypes[0].Descriptor()
}

// Type 业务作用：定位收据枚举的运行时类型。
// 参数说明：无。
// 返回：用于创建或检查收据值的枚举类型。
func (SagaReceiptKind) Type() protoreflect.EnumType {
	return &file_saga_transport_proto_enumTypes[0]
}

// Number 业务作用：提取收据类别的线路数值。
// 参数说明：无。
// 返回：原枚举编号，未知值保持不变。
func (x SagaReceiptKind) Number() protoreflect.EnumNumber {
	return protoreflect.EnumNumber(x)
}

// EnumDescriptor 业务作用：支持按文件索引发现旧式枚举描述。
// 参数说明：无。
// 返回：压缩协议描述和枚举位置。
func (SagaReceiptKind) EnumDescriptor() ([]byte, []int) {
	return file_saga_transport_proto_rawDescGZIP(), []int{0}
}

type SagaDeliveryRequest struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	EnvelopeJson  []byte                 `protobuf:"bytes,1,opt,name=envelope_json,json=envelopeJson,proto3" json:"envelope_json,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

// Reset 业务作用：清除复用消息的上一笔投递内容。
// 参数说明：无。
// 返回：消息恢复默认值并重新绑定协议类型。
func (x *SagaDeliveryRequest) Reset() {
	*x = SagaDeliveryRequest{}
	mi := &file_saga_transport_proto_msgTypes[0]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

// String 业务作用：提供协议值的标准文本表示。
// 参数说明：无。
// 返回：包含消息内容的文本，不应用于自动日志。
func (x *SagaDeliveryRequest) String() string {
	return protoimpl.X.MessageStringOf(x)
}

// ProtoMessage 业务作用：标记符合 protobuf 消息接口的类型。
// 参数说明：无。
// 返回：无返回值，不改变投递状态。
func (*SagaDeliveryRequest) ProtoMessage() {}

// ProtoReflect 业务作用：支持按协议描述编解码和反射。
// 参数说明：无。
// 返回：当前消息的反射视图。
func (x *SagaDeliveryRequest) ProtoReflect() protoreflect.Message {
	mi := &file_saga_transport_proto_msgTypes[0]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Descriptor 业务作用：提供协议字段和类型定义。
// 参数说明：无。
// 返回：当前枚举描述或消息的压缩文件描述和索引。
func (*SagaDeliveryRequest) Descriptor() ([]byte, []int) {
	return file_saga_transport_proto_rawDescGZIP(), []int{0}
}

// GetEnvelopeJson 业务作用：读取参与方或协调方的原始信封。
// 参数说明：无。
// 返回：原文字节，空请求返回 nil。
func (x *SagaDeliveryRequest) GetEnvelopeJson() []byte {
	if x != nil {
		return x.EnvelopeJson
	}
	return nil
}

type SagaDeliveryReceipt struct {
	state         protoimpl.MessageState `protogen:"open.v1"`
	Kind          SagaReceiptKind        `protobuf:"varint,1,opt,name=kind,proto3,enum=nasa.saga.transport.v1.SagaReceiptKind" json:"kind,omitempty"`
	Reason        string                 `protobuf:"bytes,2,opt,name=reason,proto3" json:"reason,omitempty"`
	unknownFields protoimpl.UnknownFields
	sizeCache     protoimpl.SizeCache
}

// Reset 业务作用：清除复用消息的上一笔投递内容。
// 参数说明：无。
// 返回：消息恢复默认值并重新绑定协议类型。
func (x *SagaDeliveryReceipt) Reset() {
	*x = SagaDeliveryReceipt{}
	mi := &file_saga_transport_proto_msgTypes[1]
	ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
	ms.StoreMessageInfo(mi)
}

// String 业务作用：提供协议值的标准文本表示。
// 参数说明：无。
// 返回：包含消息内容的文本，不应用于自动日志。
func (x *SagaDeliveryReceipt) String() string {
	return protoimpl.X.MessageStringOf(x)
}

// ProtoMessage 业务作用：标记符合 protobuf 消息接口的类型。
// 参数说明：无。
// 返回：无返回值，不改变投递状态。
func (*SagaDeliveryReceipt) ProtoMessage() {}

// ProtoReflect 业务作用：支持按协议描述编解码和反射。
// 参数说明：无。
// 返回：当前消息的反射视图。
func (x *SagaDeliveryReceipt) ProtoReflect() protoreflect.Message {
	mi := &file_saga_transport_proto_msgTypes[1]
	if x != nil {
		ms := protoimpl.X.MessageStateOf(protoimpl.Pointer(x))
		if ms.LoadMessageInfo() == nil {
			ms.StoreMessageInfo(mi)
		}
		return ms
	}
	return mi.MessageOf(x)
}

// Descriptor 业务作用：提供协议字段和类型定义。
// 参数说明：无。
// 返回：当前枚举描述或消息的压缩文件描述和索引。
func (*SagaDeliveryReceipt) Descriptor() ([]byte, []int) {
	return file_saga_transport_proto_rawDescGZIP(), []int{1}
}

// GetKind 业务作用：读取协调端或参与方给出的收据裁决。
// 参数说明：无。
// 返回：当前枚举值，缺席时为未指定。
func (x *SagaDeliveryReceipt) GetKind() SagaReceiptKind {
	if x != nil {
		return x.Kind
	}
	return SagaReceiptKind_SAGA_RECEIPT_KIND_UNSPECIFIED
}

// GetReason 业务作用：提取确定性拒绝附带的原因。
// 参数说明：无。
// 返回：原原因文本，缺席时为空串。
func (x *SagaDeliveryReceipt) GetReason() string {
	if x != nil {
		return x.Reason
	}
	return ""
}

var File_saga_transport_proto protoreflect.FileDescriptor

const file_saga_transport_proto_rawDesc = "" +
	"\n" +
	"\x14saga_transport.proto\x12\x16nasa.saga.transport.v1\":\n" +
	"\x13SagaDeliveryRequest\x12#\n" +
	"\renvelope_json\x18\x01 \x01(\fR\fenvelopeJson\"j\n" +
	"\x13SagaDeliveryReceipt\x12;\n" +
	"\x04kind\x18\x01 \x01(\x0e2'.nasa.saga.transport.v1.SagaReceiptKindR\x04kind\x12\x16\n" +
	"\x06reason\x18\x02 \x01(\tR\x06reason*\xc3\x01\n" +
	"\x0fSagaReceiptKind\x12!\n" +
	"\x1dSAGA_RECEIPT_KIND_UNSPECIFIED\x10\x00\x12\x1f\n" +
	"\x1bSAGA_RECEIPT_KIND_COMMITTED\x10\x01\x12\x1f\n" +
	"\x1bSAGA_RECEIPT_KIND_DUPLICATE\x10\x02\x12*\n" +
	"&SAGA_RECEIPT_KIND_DETERMINISTIC_REJECT\x10\x03\x12\x1f\n" +
	"\x1bSAGA_RECEIPT_KIND_RETRYABLE\x10\x042{\n" +
	"\x14SagaCommandTransport\x12c\n" +
	"\aDeliver\x12+.nasa.saga.transport.v1.SagaDeliveryRequest\x1a+.nasa.saga.transport.v1.SagaDeliveryReceipt2z\n" +
	"\x13SagaResultTransport\x12c\n" +
	"\aDeliver\x12+.nasa.saga.transport.v1.SagaDeliveryRequest\x1a+.nasa.saga.transport.v1.SagaDeliveryReceiptb\x06proto3"

var (
	file_saga_transport_proto_rawDescOnce sync.Once
	file_saga_transport_proto_rawDescData []byte
)

// file_saga_transport_proto_rawDescGZIP 业务作用：按需压缩服务与消息描述供反射使用。
// 参数说明：无。
// 返回：共享的压缩描述，不应由外部改写。
func file_saga_transport_proto_rawDescGZIP() []byte {
	file_saga_transport_proto_rawDescOnce.Do(func() {
		file_saga_transport_proto_rawDescData = protoimpl.X.CompressGZIP(unsafe.Slice(unsafe.StringData(file_saga_transport_proto_rawDesc), len(file_saga_transport_proto_rawDesc)))
	})
	return file_saga_transport_proto_rawDescData
}

var file_saga_transport_proto_enumTypes = make([]protoimpl.EnumInfo, 1)
var file_saga_transport_proto_msgTypes = make([]protoimpl.MessageInfo, 2)
var file_saga_transport_proto_goTypes = []any{
	(SagaReceiptKind)(0),
	(*SagaDeliveryRequest)(nil),
	(*SagaDeliveryReceipt)(nil),
}
var file_saga_transport_proto_depIdxs = []int32{
	0,
	1,
	1,
	2,
	2,
	3,
	1,
	1,
	1,
	0,
}

// init 业务作用：在首次使用前登记 Saga 投递协议。
// 参数说明：无。
// 返回：完成进程内描述登记。
func init() {
	file_saga_transport_proto_init()
}

// file_saga_transport_proto_init 业务作用：关联请求、回执与两条投递服务的类型索引。
// 参数说明：无。
// 返回：首次登记后释放临时映射，后续调用复用已登记描述。
func file_saga_transport_proto_init() {
	if File_saga_transport_proto != nil {
		return
	}
	type x struct{}
	out := protoimpl.TypeBuilder{
		File: protoimpl.DescBuilder{
			GoPackagePath: reflect.TypeOf(x{}).PkgPath(),
			RawDescriptor: unsafe.Slice(unsafe.StringData(file_saga_transport_proto_rawDesc), len(file_saga_transport_proto_rawDesc)),
			NumEnums:      1,
			NumMessages:   2,
			NumExtensions: 0,
			NumServices:   2,
		},
		GoTypes:           file_saga_transport_proto_goTypes,
		DependencyIndexes: file_saga_transport_proto_depIdxs,
		EnumInfos:         file_saga_transport_proto_enumTypes,
		MessageInfos:      file_saga_transport_proto_msgTypes,
	}.Build()
	File_saga_transport_proto = out.File
	file_saga_transport_proto_goTypes = nil
	file_saga_transport_proto_depIdxs = nil
}
