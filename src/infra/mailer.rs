use lettre::{
    message::{header::ContentType, Mailbox},
    transport::smtp::authentication::Credentials,
    AsyncSmtpTransport, AsyncTransport, Message, Tokio1Executor,
};

use crate::infra::config::AppConfig;

pub async fn send_html_email(
    cfg: &AppConfig,
    to_email: &str,
    subject: &str,
    html_body: &str,
    from_override: Option<&str>,
) -> Result<(), String> {
    let Some(host) = cfg.smtp_host.as_deref().map(str::trim).filter(|s| !s.is_empty()) else {
        tracing::warn!("SMTP not configured (MAIL_HOST/SMTP_HOST unset); skipping email to {to_email}");
        return Ok(());
    };

    let from_addr = from_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| cfg.smtp_from.as_deref().map(str::trim).filter(|s| !s.is_empty()))
        .or_else(|| cfg.smtp_user.as_deref().map(str::trim).filter(|s| !s.is_empty()))
        .ok_or_else(|| "SMTP from address not configured".to_string())?;

    let from_mbox: Mailbox = if from_addr.contains('<') {
        from_addr.parse().map_err(|e| format!("Invalid from mailbox: {e}"))?
    } else {
        format!("{} <{from_addr}>", cfg.smtp_from_name)
            .parse()
            .map_err(|e| format!("Invalid from mailbox: {e}"))?
    };

    let to_mbox: Mailbox = to_email
        .trim()
        .parse()
        .map_err(|e| format!("Invalid recipient '{to_email}': {e}"))?;

    let email = Message::builder()
        .from(from_mbox)
        .to(to_mbox)
        .subject(subject)
        .header(ContentType::TEXT_HTML)
        .body(html_body.to_string())
        .map_err(|e| format!("Failed to build email: {e}"))?;

    let mut builder = if cfg.smtp_port == 465 {
        AsyncSmtpTransport::<Tokio1Executor>::relay(host)
            .map_err(|e| format!("SMTP relay error: {e}"))?
            .port(465)
    } else {
        AsyncSmtpTransport::<Tokio1Executor>::starttls_relay(host)
            .map_err(|e| format!("SMTP STARTTLS error: {e}"))?
            .port(cfg.smtp_port)
    };

    if let (Some(u), Some(p)) = (
        cfg.smtp_user.as_deref().filter(|s| !s.is_empty()),
        cfg.smtp_pass.as_deref().filter(|s| !s.is_empty()),
    ) {
        builder = builder.credentials(Credentials::new(u.to_string(), p.to_string()));
    }

    let mailer = builder.build();
    mailer
        .send(email)
        .await
        .map(|_| ())
        .map_err(|e| format!("SMTP send error: {e}"))
}
