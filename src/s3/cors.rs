use super::target::Target;
use super::xml::{CorsConfigurationXml, xml_response};
use super::{AppState, empty_response, insert_header};
use crate::model::CorsConfiguration;
use crate::request_error::RequestError;
use anyhow::{Result, anyhow};
use axum::body::{Body, to_bytes};
use axum::http::{HeaderMap, StatusCode, Uri, header};
use axum::response::Response;
use quick_xml::de::from_str;

async fn effective_cors(
    state: &AppState,
    uri: &Uri,
    headers: &HeaderMap,
) -> Result<CorsConfiguration> {
    let target = Target::parse(uri, headers, state.public_host.as_deref())?;
    let Some(bucket) = target.bucket else {
        return Ok(state.cors.clone());
    };
    Ok(state
        .engine
        .cors_override(&bucket)
        .await?
        .unwrap_or_else(|| state.cors.clone()))
}

pub(super) async fn apply_cors(
    state: &AppState,
    uri: &Uri,
    request_headers: &HeaderMap,
    mut response: Response,
) -> Response {
    let Some(origin) = request_headers
        .get("origin")
        .and_then(|value| value.to_str().ok())
    else {
        return response;
    };
    let Ok(cors) = effective_cors(state, uri, request_headers).await else {
        return response;
    };
    let origin_allowed = cors
        .allowed_origins
        .iter()
        .any(|allowed| allowed == "*" || allowed.eq_ignore_ascii_case(origin));
    if !origin_allowed {
        return response;
    }
    let allow_origin = if cors.allowed_origins.iter().any(|allowed| allowed == "*") {
        "*"
    } else {
        origin
    };
    insert_header(
        response.headers_mut(),
        "Access-Control-Allow-Origin",
        allow_origin,
    );
    insert_header(
        response.headers_mut(),
        "Access-Control-Allow-Methods",
        &allow_methods(&cors).join(", "),
    );
    insert_header(
        response.headers_mut(),
        "Access-Control-Allow-Headers",
        &cors.allowed_headers.join(", "),
    );
    insert_header(
        response.headers_mut(),
        "Access-Control-Expose-Headers",
        &cors.expose_headers.join(", "),
    );
    insert_header(
        response.headers_mut(),
        "Access-Control-Max-Age",
        &cors.max_age_seconds.to_string(),
    );
    insert_header(response.headers_mut(), header::VARY, "Origin");
    response
}

fn allow_methods(cors: &CorsConfiguration) -> Vec<String> {
    let mut methods = cors.allowed_methods.clone();
    if !methods
        .iter()
        .any(|method| method.eq_ignore_ascii_case("OPTIONS"))
    {
        methods.push("OPTIONS".to_string());
    }
    methods
}

pub(super) async fn get_bucket_cors(state: &AppState, bucket: &str) -> Result<Response> {
    state.engine.require_bucket(bucket).await?;
    let configuration = state
        .engine
        .cors_override(bucket)
        .await?
        .unwrap_or_else(|| state.cors.clone());
    xml_response(CorsConfigurationXml::from(&configuration))
}

pub(super) async fn put_bucket_cors(
    state: &AppState,
    bucket: &str,
    body: Body,
) -> Result<Response> {
    let bytes = to_bytes(body, 1024 * 1024).await?;
    let xml: CorsConfigurationXml =
        from_str(std::str::from_utf8(&bytes).map_err(|_| anyhow!(RequestError::MalformedXML))?)
            .map_err(|_| anyhow!(RequestError::MalformedXML))?;
    let configuration = xml.into_configuration()?;
    state.engine.set_cors(bucket, Some(&configuration)).await?;
    Ok(empty_response(StatusCode::OK))
}

pub(super) async fn delete_bucket_cors(state: &AppState, bucket: &str) -> Result<Response> {
    state.engine.set_cors(bucket, None).await?;
    Ok(empty_response(StatusCode::NO_CONTENT))
}
