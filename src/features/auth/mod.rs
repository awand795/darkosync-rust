use axum::{routing::{get, post}, Router};
use crate::features::AppState;

pub mod apps;
pub mod handlers;
pub mod verification;

pub use verification::{execute_verify_email_for_token, forgot_password, resend_verification_post, reset_password, verify_otp, VerifyEmailQuery};

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/api/auth-apps", get(apps::list_auth_apps).post(apps::upsert_auth_app))
        .route("/api/auth-apps/:id", get(apps::get_auth_app).delete(apps::delete_auth_app))
        .route("/api/auth/:app_id/register-customer", post(handlers::register_customer_app))
        .route("/api/auth/register-customer", post(handlers::register_customer_default))
        .route("/api/auth/:app_id/register-staff", post(handlers::register_staff_app))
        .route("/api/auth/register-staff", post(handlers::register_staff_default))
        .route("/api/auth/:app_id/login", post(handlers::login_app))
        .route("/api/auth/login", post(handlers::login_default))
        .route("/api/auth/:app_id/refresh", post(handlers::refresh_app))
        .route("/api/auth/refresh", post(handlers::refresh_default))
        .route("/api/auth/:app_id/logout", post(handlers::logout_app))
        .route("/api/auth/logout", post(handlers::logout_default))
        .route("/api/auth/:app_id/me", get(handlers::me_app))
        .route("/api/auth/me", get(handlers::me_default))
        .route("/api/auth/:app_id/change-password", post(handlers::change_password_app))
        .route("/api/auth/change-password", post(handlers::change_password_default))
        .route("/api/auth/verify-email", get(verification::verify_email_get))
        .route("/api/auth/resend-verification", post(verification::resend_verification_post))
        .route("/api/auth/forgot-password", post(verification::forgot_password))
        .route("/api/auth/verify-otp", post(verification::verify_otp))
        .route("/api/auth/reset-password", post(verification::reset_password))
}
