use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde_json::{Value, json};

#[derive(Debug)]
pub struct ApiError {
    pub status: StatusCode,
    pub detail: Value,
}

pub type ApiResult<T> = Result<T, ApiError>;

impl ApiError {
    pub fn new(status: StatusCode, code: &str, message: &str) -> Self {
        Self {
            status,
            detail: json!({"code":code,"message":message}),
        }
    }

    pub fn invalid(code: &str, message: &str) -> Self {
        Self::new(StatusCode::UNPROCESSABLE_ENTITY, code, message)
    }

    pub fn query() -> Self {
        Self::invalid("invalid_query", "请检查查询参数、周期或起止时间")
    }

    pub fn unavailable(message: &str) -> Self {
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "source_unavailable",
            message,
        )
    }

    pub fn unknown_contract() -> Self {
        Self::new(
            StatusCode::NOT_FOUND,
            "unknown_contract",
            "未找到该合约，请使用带交易所的完整代码查询",
        )
    }

    pub fn timeout() -> Self {
        Self::new(
            StatusCode::GATEWAY_TIMEOUT,
            "gateway_timeout",
            "行情请求超时，请稍后重试",
        )
    }

    pub fn provider() -> Self {
        Self::new(
            StatusCode::BAD_GATEWAY,
            "provider_error",
            "行情源读取失败，请稍后重试",
        )
    }

    pub fn plain(status: StatusCode, message: &str) -> Self {
        Self {
            status,
            detail: Value::String(message.into()),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.status, Json(json!({"detail":self.detail}))).into_response()
    }
}
