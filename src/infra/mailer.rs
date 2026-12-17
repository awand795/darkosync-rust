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

fn esc_html(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

pub fn render_verification_email(
    custom_subject: Option<&str>,
    custom_template: Option<&str>,
    app_name: &str,
    recipient_name: &str,
    to_email: &str,
    verification_link: &str,
    token: &str,
) -> (String, String) {
    let app = if app_name.trim().is_empty() { "Darkosync" } else { app_name.trim() };
    let name = if recipient_name.trim().is_empty() { to_email.split('@').next().unwrap_or("Pengguna") } else { recipient_name.trim() };
    let apply = |tpl: &str| -> String {
        tpl.replace("{{app_name}}", app)
            .replace("{{nama}}", name)
            .replace("{{nama_lengkap}}", name)
            .replace("{{email}}", to_email)
            .replace("{{verification_link}}", verification_link)
            .replace("{{link}}", verification_link)
            .replace("{{token}}", token)
    };
    let subj_tpl = custom_subject.map(str::trim).filter(|s| !s.is_empty()).unwrap_or("Verifikasi Alamat Email Anda - {{app_name}}");
    let subject = apply(subj_tpl);

    let body = if let Some(raw) = custom_template.map(str::trim).filter(|s| !s.is_empty()) {
        let filled = apply(raw);
        if filled.contains('<') && filled.contains('>') {
            filled
        } else {
            format!(
                "<div style='font-family:Arial,sans-serif;max-width:560px;margin:24px auto;padding:24px;border:1px solid #e2e8f0;border-radius:12px;background:#ffffff;color:#1e293b;line-height:1.6'><p style='white-space:pre-line'>{}</p><div style='margin:24px 0;text-align:center'><a href='{}' style='display:inline-block;padding:12px 24px;background:#0f766e;color:#ffffff;text-decoration:none;border-radius:8px;font-weight:bold'>Verifikasi Email</a></div></div>",
                esc_html(&filled),
                esc_html(verification_link)
            )
        }
    } else {
        format!(
            r#"<!DOCTYPE html><html><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1.0"></head><body style="margin:0;padding:24px;background:#f1f5f9;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;color:#1e293b"><div style="max-width:560px;margin:0 auto;background:#ffffff;border-radius:16px;overflow:hidden;box-shadow:0 4px 24px rgba(15,23,42,0.08)"><div style="background:linear-gradient(135deg,#042f2e,#0f766e);padding:28px 32px;color:#ffffff"><div style="font-size:13px;opacity:0.85;letter-spacing:0.5px;text-transform:uppercase">{}</div><h1 style="margin:8px 0 0;font-size:22px;font-weight:700">Verifikasi Alamat Email Anda</h1></div><div style="padding:32px"><p style="margin:0 0 16px;font-size:15px">Halo, <strong>{}</strong>!</p><p style="margin:0 0 24px;font-size:14px;line-height:1.6;color:#475569">Terima kasih telah mendaftar di <strong>{}</strong>. Silakan klik tombol di bawah ini untuk memverifikasi alamat email Anda dan mengaktifkan akun.</p><div style="text-align:center;margin:28px 0"><a href="{}" style="display:inline-block;padding:14px 28px;background:#0f766e;color:#ffffff;text-decoration:none;border-radius:10px;font-weight:600;font-size:15px">Verifikasi Email Sekarang</a></div><div style="background:#f8fafc;border:1px solid #e2e8f0;border-radius:10px;padding:14px;font-size:12px;color:#64748b;word-break:break-all"><div style="margin-bottom:6px;font-weight:600;color:#475569">Jika tombol tidak berfungsi, salin tautan berikut:</div><a href="{}" style="color:#0f766e">{}</a></div><p style="margin:24px 0 0;font-size:12px;color:#94a3b8">Jika Anda tidak merasa mendaftar, abaikan email ini.</p></div><div style="background:#f8fafc;padding:16px 32px;text-align:center;font-size:12px;color:#94a3b8;border-top:1px solid #e2e8f0">&copy; {} — Dikirim otomatis, mohon tidak membalas email ini.</div></div></body></html>"#,
            esc_html(app), esc_html(name), esc_html(app), esc_html(verification_link), esc_html(verification_link), esc_html(verification_link), esc_html(app)
        )
    };
    (subject, body)
}

pub fn render_otp_email(
    custom_subject: Option<&str>,
    custom_template: Option<&str>,
    app_name: &str,
    recipient_name: &str,
    to_email: &str,
    otp: &str,
    expires_in: &str,
) -> (String, String) {
    render_otp_email_with_purpose(
        custom_subject,
        custom_template,
        app_name,
        recipient_name,
        to_email,
        otp,
        expires_in,
        "Kode OTP Reset Kata Sandi",
        "Gunakan kode OTP berikut untuk mereset kata sandi akun Anda:",
    )
}

pub fn render_telegram_otp_email(
    app_name: &str,
    recipient_name: &str,
    to_email: &str,
    otp: &str,
    expires_in: &str,
) -> (String, String) {
    render_otp_email_with_purpose(
        Some("Kode OTP Verifikasi Telegram - {{app_name}}"),
        None,
        app_name,
        recipient_name,
        to_email,
        otp,
        expires_in,
        "Verifikasi Email Bot Telegram",
        "Gunakan kode OTP 6 digit berikut di Telegram untuk memverifikasi alamat email Anda:",
    )
}

fn render_otp_email_with_purpose(
    custom_subject: Option<&str>,
    custom_template: Option<&str>,
    app_name: &str,
    recipient_name: &str,
    to_email: &str,
    otp: &str,
    expires_in: &str,
    default_heading: &str,
    default_intro: &str,
) -> (String, String) {
    let app = if app_name.trim().is_empty() { "Darkosync" } else { app_name.trim() };
    let name = if recipient_name.trim().is_empty() { to_email.split('@').next().unwrap_or("Pengguna") } else { recipient_name.trim() };
    let apply = |tpl: &str| -> String {
        tpl.replace("{{app_name}}", app)
            .replace("{{nama}}", name)
            .replace("{{nama_lengkap}}", name)
            .replace("{{email}}", to_email)
            .replace("{{otp}}", otp)
            .replace("{{otp_code}}", otp)
            .replace("{{expires_in}}", expires_in)
    };
    let subj_tpl = custom_subject.map(str::trim).filter(|s| !s.is_empty()).unwrap_or("Kode OTP Reset Kata Sandi - {{app_name}}");
    let subject = apply(subj_tpl);

    let body = if let Some(raw) = custom_template.map(str::trim).filter(|s| !s.is_empty()) {
        apply(raw)
    } else {
        format!(
            r#"<!DOCTYPE html><html><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1.0"></head><body style="margin:0;padding:24px;background:#f1f5f9;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;color:#1e293b"><div style="max-width:560px;margin:0 auto;background:#ffffff;border-radius:16px;overflow:hidden;box-shadow:0 4px 24px rgba(15,23,42,0.08)"><div style="background:linear-gradient(135deg,#0f172a,#12388f);padding:28px 32px;color:#ffffff"><div style="font-size:13px;opacity:0.85;letter-spacing:0.5px;text-transform:uppercase">{}</div><h1 style="margin:8px 0 0;font-size:22px;font-weight:700">{}</h1></div><div style="padding:32px"><p style="margin:0 0 16px;font-size:15px">Halo, <strong>{}</strong>!</p><p style="margin:0 0 20px;font-size:14px;line-height:1.6;color:#475569">{}</p><div style="border:2px dashed #12388f;background:#eff6ff;border-radius:12px;padding:20px;text-align:center;margin:24px 0"><div style="font-family:'Courier New',monospace;font-size:38px;font-weight:800;letter-spacing:8px;color:#0f172a">{}</div><div style="margin-top:8px;font-size:12px;color:#475569">Berlaku selama <strong>{}</strong></div></div><div style="background:#fefce8;border:1px solid #fde047;border-radius:10px;padding:12px 14px;font-size:12px;color:#854d0e"><strong>Peringatan Keamanan:</strong> Jangan bagikan kode OTP ini kepada siapa pun, termasuk pihak yang mengaku dari {}.</div></div><div style="background:#f8fafc;padding:16px 32px;text-align:center;font-size:12px;color:#94a3b8;border-top:1px solid #e2e8f0">&copy; {} — Email otomatis, mohon tidak membalas.</div></div></body></html>"#,
            esc_html(app), esc_html(default_heading), esc_html(name), esc_html(default_intro), esc_html(otp), esc_html(expires_in), esc_html(app), esc_html(app)
        )
    };
    (subject, body)
}

pub fn render_verify_landing_page(success: bool, title: &str, subtitle: &str, redirect_url: Option<&str>) -> String {
    let (bg, icon) = if success { ("#0f766e", "✓") } else { ("#dc2626", "✕") };
    let btn = redirect_url
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|u| format!("<div style='margin-top:24px'><a href='{}' style='display:inline-block;padding:12px 24px;background:{bg};color:#fff;text-decoration:none;border-radius:8px;font-weight:600'>Lanjut ke Aplikasi</a></div>", esc_html(u)))
        .unwrap_or_default();
    format!(
        r#"<!DOCTYPE html><html><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1.0"><title>{}</title></head><body style="margin:0;min-height:100vh;display:flex;align-items:center;justify-content:center;background:#f1f5f9;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif"><div style="max-width:440px;width:90%;background:#fff;border-radius:16px;padding:36px 28px;text-align:center;box-shadow:0 8px 30px rgba(15,23,42,0.08)"><div style="width:64px;height:64px;margin:0 auto 20px;border-radius:50%;background:{bg};color:#fff;font-size:32px;line-height:64px;font-weight:bold">{icon}</div><h2 style="margin:0 0 12px;color:#0f172a;font-size:22px">{}</h2><p style="margin:0;color:#475569;font-size:14px;line-height:1.6">{}</p>{btn}</div></body></html>"#,
        esc_html(title), esc_html(title), esc_html(subtitle)
    )
}
