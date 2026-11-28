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

显式设置 `MaxBodyBytes` 可为请求和响应分别设置同一正文上限，最大 64 MiB。使用客户端的 `NewRequest` 按自己的预算冻结请求。省略此项采用 HTTP 客户端的缺省预算，即请求正文 16 MiB、响应正文 2 MiB。

`Generation` 标明当前独立池使用的材料代次。业务通过 `Client()` 获得同一池的调用句柄，可使用类型化辅助方法。该客户端仅发送明确的 HTTPS 请求，由调用方处理重定向状态。关闭由 `TLSHTTPClientSnapshot` 负责，实际请求完成后回收物理连接。材料准备、传输失败和远端响应使用各自的错误语义。

## 同代轮换

`NewRotatingTLSHTTPClient` 从初代材料创建长期使用的客户端。将 `Participant()` 登记给一个 `nasecret.SecretRotator`。只在引用材料变化时准备新一代，准备阶段校验候选并构造连接池，整批成功后才发布。候选被拒绝时原客户端保持可用。

`Use` 为同步业务固定一个 HTTPS 池及材料代次。轮换后已接纳的业务继续使用原证书与信任根，归还业务范围后原池才进入关闭。每次同时只能准备一个候选，待退役池达到 16 时拒绝新一轮准备。调用 `Close` 撤销业务和候选发布资格，等待仍在执行的准备、业务及所有已接纳请求真正退出。
