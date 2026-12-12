//! Static client for the personal service. Workspace access goes through the
//! existing authenticated tenant routes with a token supplied by the user.
use axum::{routing::get, Router};

const POLICY: &str = "default-src 'none'; script-src 'self'; style-src 'self'; font-src 'self'; \
    connect-src 'self'; img-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'";

pub(super) fn routes() -> Router {
    let mut router = Router::new();
    for (path, mime, body) in [
        (
            "/",
            "text/html; charset=utf-8",
            include_bytes!("dashboard/index.html").as_slice(),
        ),
        (
            "/dashboard.css",
            "text/css; charset=utf-8",
            include_bytes!("dashboard/dashboard.css"),
        ),
        (
            "/dashboard.js",
            "text/javascript; charset=utf-8",
            include_bytes!("dashboard/dashboard.js"),
        ),
        (
            "/mark.svg",
            "image/svg+xml",
            include_bytes!("dashboard/mark.svg"),
        ),
        (
            "/manrope.woff2",
            "font/woff2",
            include_bytes!("dashboard/manrope-latin-wght-normal.woff2"),
        ),
        (
            "/jetbrains-mono.woff2",
            "font/woff2",
            include_bytes!("dashboard/jetbrains-mono-latin-wght-normal.woff2"),
        ),
        (
            "/manrope-LICENSE.txt",
            "text/plain",
            include_bytes!("dashboard/manrope-LICENSE.txt"),
        ),
        (
            "/jetbrains-mono-LICENSE.txt",
            "text/plain",
            include_bytes!("dashboard/jetbrains-mono-LICENSE.txt"),
        ),
    ] {
        router = router.route(
            path,
            get(move || async move {
                (
                    [
                        ("content-type", mime),
                        ("cache-control", "no-store"),
                        ("referrer-policy", "no-referrer"),
                        ("x-content-type-options", "nosniff"),
                        ("content-security-policy", POLICY),
                    ],
                    body,
                )
            }),
        );
    }
    router
}
