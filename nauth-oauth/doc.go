// Package oauth 提供有界RSA公钥、原子last-good轮换、固定JWKS来源、受检metadata发现与RS256访问令牌校验。
// 公钥来源及业务时钟须由宿主确认，只有原token签名、身份与时间策略全部通过才交付授权主体。
package oauth
