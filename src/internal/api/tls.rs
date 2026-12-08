//! 企业代理与自定义根 CA 证书 TLS 客户端构造工具。

use std::{
    path::{Path, PathBuf},
    time::Duration,
};

use reqwest::{Certificate, Client, ClientBuilder};

/// 按显式参数与标准环境变量顺序解析自定义 PEM CA 证书路径。
pub fn resolve_ca_bundle_path(explicit: Option<&Path>) -> Option<PathBuf> {
    if let Some(path) = explicit
        && !path.as_os_str().is_empty()
    {
        return Some(path.to_owned());
    }
    for key in [
        "OMA_CA_BUNDLE",
        "SSL_CERT_FILE",
        "REQUESTS_CA_BUNDLE",
        "NODE_EXTRA_CA_CERTS",
    ] {
        if let Some(value) = std::env::var_os(key)
            && !value.is_empty()
        {
            return Some(PathBuf::from(value));
        }
    }
    None
}

/// 构造支持系统代理与可选自定义 PEM CA 证书链的 `reqwest::ClientBuilder`。
pub fn build_reqwest_client_builder(
    timeout: Option<Duration>,
    connect_timeout: Option<Duration>,
    ca_bundle: Option<&Path>,
) -> Result<ClientBuilder, String> {
    let mut builder = Client::builder();
    if let Some(timeout) = timeout
        && !timeout.is_zero()
    {
        builder = builder.timeout(timeout);
    }
    if let Some(connect_timeout) = connect_timeout
        && !connect_timeout.is_zero()
    {
        builder = builder.connect_timeout(connect_timeout);
    }
    if let Some(bundle_path) = resolve_ca_bundle_path(ca_bundle) {
        let pem_bytes = std::fs::read(&bundle_path).map_err(|error| {
            format!(
                "failed to read CA bundle {}: {error}",
                bundle_path.display()
            )
        })?;
        let certs = parse_pem_certificates(&pem_bytes).map_err(|error| {
            format!(
                "failed to parse CA bundle {}: {error}",
                bundle_path.display()
            )
        })?;
        if certs.is_empty() {
            return Err(format!(
                "CA bundle {} contains no valid PEM certificates",
                bundle_path.display()
            ));
        }
        for cert in certs {
            builder = builder.add_root_certificate(cert);
        }
    }
    Ok(builder)
}

/// 直接构造支持企业代理与自定义 CA 根证书的 `reqwest::Client`。
pub fn build_reqwest_client(
    timeout: Option<Duration>,
    connect_timeout: Option<Duration>,
    ca_bundle: Option<&Path>,
) -> Result<Client, String> {
    build_reqwest_client_builder(timeout, connect_timeout, ca_bundle)?
        .build()
        .map_err(|error| format!("failed to build HTTP client: {error}"))
}

/// 解析 PEM 文本中的所有 `CERTIFICATE` 证书块。
fn parse_pem_certificates(pem: &[u8]) -> Result<Vec<Certificate>, String> {
    let text = std::str::from_utf8(pem).map_err(|error| format!("invalid UTF-8 PEM: {error}"))?;
    let begin_marker = "-----BEGIN CERTIFICATE-----";
    let end_marker = "-----END CERTIFICATE-----";
    let mut certificates = Vec::new();
    let mut rest = text;
    while let Some(start) = rest.find(begin_marker) {
        let slice = &rest[start..];
        let Some(end_offset) = slice.find(end_marker) else {
            return Err("unterminated PEM certificate block".to_owned());
        };
        let block_end = end_offset + end_marker.len();
        let block = &slice[..block_end];
        let cert = Certificate::from_pem(block.as_bytes())
            .map_err(|error| format!("invalid PEM certificate: {error}"))?;
        certificates.push(cert);
        rest = &slice[block_end..];
    }
    Ok(certificates)
}
