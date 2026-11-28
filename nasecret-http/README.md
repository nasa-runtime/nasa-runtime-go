# nasecret-http

从一个秘密代次构造独立出站 HTTPS 客户端。使用 `PrepareTLSHTTPClient` 绑定 `nasecret.SecretSnapshot`，准备时配对证书链与私钥、校验信任包，然后创建尚未拨号的连接池。连接时仍验证服务端证书和主机名。

```go
config := nasecret_http.DefaultTLSHTTPClientConfig("inventory")
config.Identity = &nasecret_http.TLSIdentityRef{
    CertificateChain: "inventory.cert",
    PrivateKey:       "inventory.key",
}
config.Trust = "inventory.ca"
client, err := nasecret_http.PrepareTLSHTTPClient(ctx, secrets, config)
if err != nil {
    return err
}
defer client.Close(ctx)
response, err := client.Client().Get(ctx, "https://inventory.example.org/items")
```

证书链与私钥须同时声明，私钥接受未加密 PKCS#8 或 RSA PKCS#1 PEM。配置 `Trust` 时该集合替代系统根，省略时使用系统根。参与方和材料标识为最多 64 字节的平面 ASCII 名称。请求的缺省总期限是 10 秒，范围服从 [HTTP 客户端](../nabase/httpclient/README.md) 的 24 小时上限。

`Generation` 标明当前独立池使用的材料代次。业务通过 `Client()` 获得同一池的调用句柄，可使用类型化辅助方法。该客户端仅发送明确的 HTTPS 请求，由调用方处理重定向状态。关闭由 `TLSHTTPClientSnapshot` 负责，实际请求完成后回收物理连接。材料准备、传输失败和远端响应使用各自的错误语义。
