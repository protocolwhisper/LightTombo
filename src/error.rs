use axum::response::{IntoResponse, Response};
use axum::http::StatusCode;
use thiserror::Error;

#[derive(Error, Debug)]
pub enum ServiceError {
    #[error("gRPC error: {0}")]
    Grpc(#[from] tonic::Status),

    #[error("HTTP error: {0}")]
    Http(#[from] reqwest::Error),

    #[error("WebSocket error: {0}")]
    WebSocket(#[from] tokio_tungstenite::tungstenite::Error),

    #[error("Serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
}

impl IntoResponse for ServiceError {
    fn into_response(self) -> Response {
        let status = match self {
            ServiceError::Grpc(_) => StatusCode::BAD_GATEWAY,
            ServiceError::Http(_) => StatusCode::BAD_GATEWAY,
            ServiceError::WebSocket(_) => StatusCode::BAD_REQUEST,
            ServiceError::Serialization(_) => StatusCode::BAD_REQUEST,
        };

        let body = axum::Json(serde_json::json!({
            "error": self.to_string()
        }));

        (status, body).into_response()
    }
}

