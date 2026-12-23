use super::target::Target;
use super::xml::xml_response;
use super::{Engine, empty_response, insert_header};
use crate::model::{CorsConfiguration, CorsRule};
use crate::request_error::RequestError;
use anyhow::{Result, ensure};
use axum::body::{Body, to_bytes};
use axum::http::{HeaderName, Method, StatusCode, header, request::Parts};
use axum::response::Response;
use quick_xml::de::from_reader;

fn matches_pattern(pattern: &str, value: &str) -> bool {
    let Some((prefix, suffix)) = pattern.split_once('*') else {
        return pattern.eq_ignore_ascii_case(value);
    };
    value.len() >= prefix.len() + suffix.len()
        && value
            .get(..prefix.len())
            .is_some_and(|s| s.eq_ignore_ascii_case(prefix))
        && value
            .get(value.len() - suffix.len()..)
            .is_some_and(|s| s.eq_ignore_ascii_case(suffix))
}

fn select_rule<'a>(
    rules: &'a [CorsRule],
    origin: &str,
    method: &str,
    headers: &[&str],
) -> Option<&'a CorsRule> {
    rules.iter().find(|rule| {
        rule.allowed_origins
            .iter()
            .any(|o| matches_pattern(o, origin))
            && rule.allowed_methods.iter().any(|m| m == method)
            && headers
                .iter()
                .all(|h| rule.allowed_headers.iter().any(|p| matches_pattern(p, h)))
    })
}

pub(super) async fn apply_cors(
    state: &Engine,
    request: &Parts,
    mut response: Response,
) -> Response {
    let preflight = request.method == Method::OPTIONS;
    let vary = if preflight {
        "Origin, Access-Control-Request-Method, Access-Control-Request-Headers"
    } else {
        "Origin"
    };
    response
        .headers_mut()
        .append(header::VARY, axum::http::HeaderValue::from_static(vary));
    let headers = &request.headers;
    let Some(origin) = headers.get(header::ORIGIN).and_then(|v| v.to_str().ok()) else {
        return response;
    };
    let method = if preflight {
        headers
            .get(header::ACCESS_CONTROL_REQUEST_METHOD)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
    } else {
        request.method.as_str()
    };
    let mut requested = Vec::new();
    if preflight {
        for value in headers.get_all(header::ACCESS_CONTROL_REQUEST_HEADERS) {
            let Ok(value) = value.to_str() else {
                return empty_response(StatusCode::BAD_REQUEST);
            };
            for name in value.split(',').map(str::trim) {
                if HeaderName::from_bytes(name.as_bytes()).is_err() {
                    return empty_response(StatusCode::BAD_REQUEST);
                }
                requested.push(name);
            }
        }
    }
    let Ok(target) = Target::parse(&request.uri, headers, state.config.public_host.as_deref())
    else {
        return response;
    };
    let config = match target.bucket {
        Some(bucket) => match state.cors_override(&bucket).await {
            Ok(config) => config,
            Err(_) => return response,
        },
        None => None,
    };
    let rules = &config.as_ref().unwrap_or(&state.config.cors).rules;
    let Some(rule) = select_rule(rules, origin, method, &requested) else {
        if preflight {
            *response.status_mut() = StatusCode::FORBIDDEN;
        }
        return response;
    };
    let allow_origin = if rule.allowed_origins.iter().any(|o| o == "*") {
        "*"
    } else {
        origin
    };
    let output = response.headers_mut();
    insert_header(output, header::ACCESS_CONTROL_ALLOW_ORIGIN, allow_origin);
    if preflight {
        insert_header(
            output,
            header::ACCESS_CONTROL_ALLOW_METHODS,
            &rule.allowed_methods.join(", "),
        );
        if !requested.is_empty() {
            insert_header(
                output,
                header::ACCESS_CONTROL_ALLOW_HEADERS,
                &requested.join(", "),
            );
        }
        if let Some(seconds) = rule.max_age_seconds {
            insert_header(output, header::ACCESS_CONTROL_MAX_AGE, &seconds.to_string());
        }
    }
    if !rule.expose_headers.is_empty() {
        insert_header(
            output,
            header::ACCESS_CONTROL_EXPOSE_HEADERS,
            &rule.expose_headers.join(", "),
        );
    }
    response
}

pub(super) async fn get_bucket_cors(state: &Engine, bucket: &str) -> Result<Response> {
    state.require_bucket(bucket).await?;
    let configuration = state.cors_override(bucket).await?;
    xml_response(configuration.as_ref().unwrap_or(&state.config.cors))
}

pub(super) async fn put_bucket_cors(state: &Engine, bucket: &str, body: Body) -> Result<Response> {
    let bytes = to_bytes(body, 1024 * 1024)
        .await
        .map_err(|_| RequestError::InvalidRequest)?;
    let mut configuration: CorsConfiguration =
        from_reader(bytes.as_ref()).map_err(|_| RequestError::MalformedXML)?;
    ensure!(
        (1..=100).contains(&configuration.rules.len()),
        RequestError::InvalidRequest
    );
    for rule in &mut configuration.rules {
        ensure!(
            !rule.allowed_origins.is_empty() && !rule.allowed_methods.is_empty(),
            RequestError::InvalidRequest
        );
        for method in &mut rule.allowed_methods {
            method.make_ascii_uppercase();
            ensure!(
                matches!(method.as_str(), "GET" | "PUT" | "POST" | "DELETE" | "HEAD"),
                RequestError::InvalidRequest
            );
        }
        for pattern in rule.allowed_headers.iter().chain(&rule.allowed_origins) {
            ensure!(
                !pattern.is_empty() && pattern.matches('*').count() <= 1,
                RequestError::InvalidRequest
            );
        }
    }
    state.set_cors(bucket, Some(&configuration)).await?;
    Ok(empty_response(StatusCode::OK))
}

pub(super) async fn delete_bucket_cors(state: &Engine, bucket: &str) -> Result<Response> {
    state.set_cors(bucket, None).await?;
    Ok(empty_response(StatusCode::NO_CONTENT))
}
