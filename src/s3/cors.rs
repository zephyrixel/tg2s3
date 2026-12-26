use super::{Engine, Reply, S3Request, S3Response, insert_header};
use crate::model::{CorsConfiguration, CorsRule};
use crate::request_error::RequestError;
use anyhow::{Result, ensure};
use s3s::dto::*;

use axum::http::{HeaderName, Method, header, request::Parts};
use axum::response::Response;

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
    bucket: Option<&str>,
    response: &mut Response,
) -> Result<()> {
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
        return Ok(());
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
            let value = value.to_str().map_err(|_| RequestError::InvalidRequest)?;
            for name in value.split(',').map(str::trim) {
                HeaderName::from_bytes(name.as_bytes())
                    .map_err(|_| RequestError::InvalidRequest)?;
                requested.push(name);
            }
        }
    }
    let config = match bucket {
        Some(bucket) => state.cors_override(bucket).await?,
        None => None,
    };
    let rules = &config.as_ref().unwrap_or(&state.config.cors).rules;
    let Some(rule) = select_rule(rules, origin, method, &requested) else {
        ensure!(!preflight, RequestError::AccessDenied);
        return Ok(());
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
    Ok(())
}

pub(super) async fn get(
    state: &Engine,
    req: S3Request<GetBucketCorsInput>,
) -> Reply<GetBucketCorsOutput> {
    let bucket = &req.input.bucket;
    state.require_bucket(bucket).await?;
    let configuration = state
        .cors_override(bucket)
        .await?
        .unwrap_or_else(|| state.config.cors.clone());
    let rules = configuration
        .rules
        .into_iter()
        .map(|rule| CORSRule {
            id: rule.id,
            allowed_origins: rule.allowed_origins,
            allowed_methods: rule.allowed_methods,
            allowed_headers: Some(rule.allowed_headers),
            expose_headers: Some(rule.expose_headers),
            max_age_seconds: rule.max_age_seconds.map(|v| v.min(i32::MAX as u64) as i32),
        })
        .collect();
    Ok(S3Response::new(GetBucketCorsOutput {
        cors_rules: Some(rules),
    }))
}

pub(super) async fn put(
    state: &Engine,
    req: S3Request<PutBucketCorsInput>,
) -> Reply<PutBucketCorsOutput> {
    let rules = req
        .input
        .cors_configuration
        .cors_rules
        .into_iter()
        .map(|rule| {
            Ok(CorsRule {
                id: rule.id,
                allowed_origins: rule.allowed_origins,
                allowed_methods: rule.allowed_methods,
                allowed_headers: rule.allowed_headers.unwrap_or_default(),
                expose_headers: rule.expose_headers.unwrap_or_default(),
                max_age_seconds: rule
                    .max_age_seconds
                    .map(u64::try_from)
                    .transpose()
                    .map_err(|_| RequestError::InvalidRequest)?,
            })
        })
        .collect::<Result<_>>()?;
    let mut configuration = CorsConfiguration { rules };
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
    state
        .set_cors(&req.input.bucket, Some(&configuration))
        .await?;
    Ok(S3Response::new(PutBucketCorsOutput {}))
}

pub(super) async fn delete(
    state: &Engine,
    req: S3Request<DeleteBucketCorsInput>,
) -> Reply<DeleteBucketCorsOutput> {
    state.set_cors(&req.input.bucket, None).await?;
    Ok(S3Response::new(DeleteBucketCorsOutput {}))
}
