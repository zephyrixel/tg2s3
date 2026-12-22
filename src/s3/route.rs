use super::cors::{delete_bucket_cors, get_bucket_cors, put_bucket_cors};
use super::list::{list_buckets, list_objects};
use super::multipart::{complete_multipart, list_multipart_uploads, list_parts, multi_delete};
use super::object::{copy_object, get_object};
use super::target::{Resource, Target, response_header};
use super::xml::{BucketLocation, InitiateMultipartUpload, xml_response};
use super::{
    AppState, body, empty_response, metadata_from_headers, object_condition, query_value, quoted,
    validate_bucket,
};
use crate::request_error::RequestError;
use anyhow::{Result, anyhow, bail};
use axum::body::Body;
use axum::http::{HeaderValue, Method, StatusCode, header, request::Parts};
use axum::response::Response;

pub(super) async fn dispatch(
    state: &AppState,
    request: &Parts,
    query: &[(String, String)],
    body: Body,
    request_id: &str,
) -> Result<Response> {
    let Parts {
        method,
        uri,
        headers,
        ..
    } = request;
    if method == Method::OPTIONS {
        return Ok(empty_response(StatusCode::NO_CONTENT));
    }
    let target = Target::parse(uri, headers, state.public_host.as_deref())?;
    let resource = Resource::parse(method, query)?;
    // Completion checksum headers describe the assembled object, not the
    // control XML. Only individual upload parts support these checksums.
    if *method == Method::POST
        && matches!(resource, Resource::Upload(_))
        && headers
            .keys()
            .any(|name| name.as_str().starts_with("x-amz-checksum-"))
    {
        bail!(RequestError::NotImplemented);
    }
    let copy_source = headers.get("x-amz-copy-source");
    let streamed = method == Method::PUT && target.key.is_some() && copy_source.is_none();
    let body = if !streamed && matches!(*method, Method::PUT | Method::POST | Method::DELETE) {
        body::verify_control(headers, body).await?
    } else {
        body
    };
    let engine = &state.engine;
    let Some(bucket) = target.bucket.as_deref() else {
        return match (resource, method) {
            (Resource::Base, &Method::GET) => list_buckets(engine).await,
            _ => Err(anyhow!(RequestError::MethodNotAllowed)),
        };
    };
    let Some(key) = target.key.as_deref() else {
        return dispatch_bucket(state, method, bucket, resource, query, body).await;
    };

    match (resource, method) {
        (Resource::Base, &Method::PUT) => {
            let condition = object_condition(headers);
            if let Some(source) = copy_source {
                let source = source
                    .to_str()
                    .map_err(|_| anyhow!(RequestError::InvalidRequest))?;
                return copy_object(state, bucket, key, source, headers, &condition).await;
            }
            let object = engine
                .put_object(
                    bucket,
                    key,
                    body::upload_input(headers, body)?,
                    metadata_from_headers(headers),
                    condition,
                )
                .await?;
            etag_response(&object.etag)
        }
        (Resource::Base, &Method::GET | &Method::HEAD) => {
            let mut overrides = axum::http::HeaderMap::new();
            for (name, value) in query {
                if let Some(header) = response_header(name) {
                    let value = HeaderValue::from_str(value)
                        .map_err(|_| anyhow!(RequestError::InvalidArgument))?;
                    overrides.insert(header, value);
                }
            }
            let mut response = get_object(
                engine,
                bucket,
                key,
                headers,
                method == Method::HEAD,
                request_id,
            )
            .await?;
            response.headers_mut().extend(overrides);
            Ok(response)
        }
        (Resource::Base, &Method::DELETE) => {
            engine
                .delete_object(bucket, key, &object_condition(headers))
                .await?;
            Ok(empty_response(StatusCode::NO_CONTENT))
        }
        (Resource::Base, &Method::POST) => Err(anyhow!(RequestError::NotImplemented)),
        (Resource::Uploads, &Method::POST) => {
            let upload_id = engine
                .create_multipart(bucket, key, metadata_from_headers(headers))
                .await?;
            xml_response(InitiateMultipartUpload {
                bucket: bucket.to_owned(),
                key: key.to_owned(),
                upload_id,
            })
        }
        (Resource::Upload(id), &Method::POST) => {
            complete_multipart(engine, bucket, key, id, body, &object_condition(headers)).await
        }
        (Resource::Upload(id), &Method::GET) => list_parts(engine, bucket, key, id, query).await,
        (Resource::Upload(id), &Method::PUT) => {
            if copy_source.is_some() {
                bail!(RequestError::NotImplemented);
            }
            let number = query_value(query, "partNumber")
                .and_then(|number| number.parse().ok())
                .ok_or_else(|| anyhow!(RequestError::InvalidArgument))?;
            let part = engine
                .upload_part(bucket, key, id, number, body::upload_input(headers, body)?)
                .await?;
            etag_response(&part.etag)
        }
        (Resource::Upload(id), &Method::DELETE) => {
            if !engine.abort_multipart(bucket, key, id).await? {
                bail!(RequestError::NoSuchUpload);
            }
            Ok(empty_response(StatusCode::NO_CONTENT))
        }
        _ => Err(anyhow!(RequestError::MethodNotAllowed)),
    }
}

fn etag_response(etag: &str) -> Result<Response> {
    let mut response = empty_response(StatusCode::OK);
    response
        .headers_mut()
        .insert(header::ETAG, HeaderValue::from_str(&quoted(etag))?);
    Ok(response)
}

async fn dispatch_bucket(
    state: &AppState,
    method: &Method,
    bucket: &str,
    resource: Resource<'_>,
    query: &[(String, String)],
    body: Body,
) -> Result<Response> {
    match (resource, method) {
        (Resource::Cors, &Method::GET) => get_bucket_cors(state, bucket).await,
        (Resource::Cors, &Method::PUT) => put_bucket_cors(state, bucket, body).await,
        (Resource::Cors, &Method::DELETE) => delete_bucket_cors(state, bucket).await,
        (Resource::Uploads, &Method::GET) => {
            list_multipart_uploads(&state.engine, bucket, query).await
        }
        (Resource::Location, &Method::GET) => {
            state.engine.require_bucket(bucket).await?;
            xml_response(BucketLocation {
                location: state.engine.bucket_location().to_string(),
            })
        }
        (Resource::Delete, &Method::POST) => multi_delete(&state.engine, bucket, body).await,
        (Resource::Base, &Method::PUT) => {
            validate_bucket(bucket)?;
            state.engine.create_bucket(bucket).await?;
            let mut response = empty_response(StatusCode::OK);
            response.headers_mut().insert(
                header::LOCATION,
                HeaderValue::from_str(&format!("/{bucket}"))?,
            );
            Ok(response)
        }
        (Resource::Base, &Method::HEAD) => {
            state.engine.require_bucket(bucket).await?;
            Ok(empty_response(StatusCode::OK))
        }
        (Resource::Base, &Method::DELETE) => {
            state.engine.delete_bucket(bucket).await?;
            Ok(empty_response(StatusCode::NO_CONTENT))
        }
        (Resource::Base, &Method::GET) => list_objects(&state.engine, bucket, query).await,
        _ => Err(anyhow!(RequestError::MethodNotAllowed)),
    }
}
