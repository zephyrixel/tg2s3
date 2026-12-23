use super::access::Authorized;
use super::cors::{delete_bucket_cors, get_bucket_cors, put_bucket_cors};
use super::list::{list_buckets, list_objects};
use super::multipart::{complete_multipart, list_multipart_uploads, list_parts, multi_delete};
use super::object::{copy_object, copy_part};
use super::read::ReadRequest;
use super::target::Resource;
use super::xml::{BucketLocation, InitiateMultipartUpload, xml_response};
use super::{
    Engine, body, empty_response, metadata_from_headers, object_condition, query_value, quoted,
    validate_bucket,
};
use super::{attributes, headers};
use crate::checksum::Checksum;
use crate::request_error::RequestError;
use anyhow::{Result, anyhow, bail};
use axum::body::Body;
use axum::http::{HeaderValue, Method, StatusCode, header, request::Parts};
use axum::response::Response;

pub(super) async fn dispatch(
    engine: &Engine,
    request: &Parts,
    query: &[(String, String)],
    body: Body,
    request_id: &str,
    authorized: Authorized<'_>,
) -> Result<Response> {
    let Parts {
        method, headers, ..
    } = request;
    if method == Method::OPTIONS {
        return Ok(empty_response(StatusCode::NO_CONTENT));
    }
    let Authorized {
        target,
        access,
        scope,
        verifier,
    } = authorized;
    let resource = Resource::parse(method, query)?;
    let resolved = headers::request_headers(headers, query)?;
    let headers = resolved.as_ref();
    headers::check_features(headers)?;
    let copy_source = headers::single(headers, "x-amz-copy-source")?
        .map(super::parse_copy_source)
        .transpose()?;
    if let Some((source, _)) = &copy_source
        && scope.is_some_and(|bucket| bucket != source)
    {
        bail!(RequestError::AccessDenied);
    }
    let completion = *method == Method::POST && matches!(resource, Resource::Upload(_));
    let init = *method == Method::POST && resource == Resource::Uploads;
    let streamed = *method == Method::PUT && target.key.is_some() && copy_source.is_none();
    let copy_object_request = copy_source.is_some() && resource == Resource::Base;
    if copy_source.is_some() && (*method != Method::PUT || target.key.is_none())
        || headers.contains_key("x-amz-checksum-algorithm")
            && !(streamed || init || copy_object_request)
        || headers.contains_key("x-amz-checksum-type") && !(streamed || init || completion)
        || headers.contains_key("x-amz-copy-source-range")
            && !(copy_source.is_some() && matches!(resource, Resource::Upload(_)))
    {
        bail!(RequestError::InvalidRequest);
    }
    let body = if !streamed && matches!(*method, Method::PUT | Method::POST | Method::DELETE) {
        body::verify_control(headers, body, completion).await?
    } else {
        body
    };
    let Some(bucket) = target.bucket.as_deref() else {
        return match (resource, method) {
            (Resource::Base, &Method::GET) => list_buckets(engine, scope).await,
            _ => Err(anyhow!(RequestError::MethodNotAllowed)),
        };
    };
    let Some(key) = target.key.as_deref() else {
        return dispatch_bucket(engine, method, bucket, resource, query, body, request_id).await;
    };

    match (resource, method) {
        (Resource::Base, &Method::PUT) => {
            let condition = object_condition(headers);
            if let Some(source) = copy_source {
                return copy_object(engine, bucket, key, source, headers, &condition).await;
            }
            let object = engine
                .put_object(
                    bucket,
                    key,
                    body::upload_input(headers, body, verifier)?,
                    metadata_from_headers(headers),
                    condition,
                )
                .await?;
            etag_response(&object.etag, object.metadata.checksum.as_ref())
        }
        (Resource::Attributes, &Method::GET) => attributes::get(engine, bucket, key, headers).await,
        (Resource::Base | Resource::ReadPart(_), &Method::GET | &Method::HEAD) => {
            let part = match resource {
                Resource::ReadPart(number) => Some(number),
                _ => None,
            };
            ReadRequest::new(headers, query, access, method == Method::HEAD, part)?
                .respond(engine, bucket, key, request_id)
                .await
        }
        (Resource::Base, &Method::DELETE) => {
            engine
                .delete_object(bucket, key, &object_condition(headers))
                .await?;
            Ok(empty_response(StatusCode::NO_CONTENT))
        }
        (Resource::Base, &Method::POST) => Err(anyhow!(RequestError::NotImplemented)),
        (Resource::Uploads, &Method::POST) => {
            let spec = headers::multipart_spec(headers)?;
            let mut metadata = metadata_from_headers(headers);
            metadata.checksum_spec = spec;
            let upload_id = engine.create_multipart(bucket, key, metadata).await?;
            let mut response = xml_response(InitiateMultipartUpload {
                bucket: bucket.to_owned(),
                key: key.to_owned(),
                upload_id,
            })?;
            if let Some(spec) = spec {
                headers::spec_headers(response.headers_mut(), spec);
            }
            Ok(response)
        }
        (Resource::Upload(id), &Method::POST) => {
            complete_multipart(
                engine,
                bucket,
                key,
                id,
                body,
                headers,
                &object_condition(headers),
            )
            .await
        }
        (Resource::Upload(id), &Method::GET) => list_parts(engine, bucket, key, id, query).await,
        (Resource::Upload(id), &Method::PUT) => {
            let number = query_value(query, "partNumber")
                .and_then(|number| number.parse().ok())
                .ok_or_else(|| anyhow!(RequestError::InvalidArgument))?;
            if let Some(source) = copy_source {
                return copy_part(engine, bucket, key, id, number, source, headers).await;
            }
            let part = engine
                .upload_part(
                    bucket,
                    key,
                    id,
                    number,
                    body::upload_input(headers, body, verifier)?,
                )
                .await?;
            etag_response(&part.etag, part.checksum.as_ref())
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

fn etag_response(etag: &str, checksum: Option<&Checksum>) -> Result<Response> {
    let mut response = empty_response(StatusCode::OK);
    response
        .headers_mut()
        .insert(header::ETAG, HeaderValue::from_str(&quoted(etag))?);
    if let Some(checksum) = checksum {
        headers::checksum_headers(response.headers_mut(), checksum)?;
    }
    Ok(response)
}

async fn dispatch_bucket(
    engine: &Engine,
    method: &Method,
    bucket: &str,
    resource: Resource<'_>,
    query: &[(String, String)],
    body: Body,
    request_id: &str,
) -> Result<Response> {
    match (resource, method) {
        (Resource::Cors, &Method::GET) => get_bucket_cors(engine, bucket).await,
        (Resource::Cors, &Method::PUT) => put_bucket_cors(engine, bucket, body).await,
        (Resource::Cors, &Method::DELETE) => delete_bucket_cors(engine, bucket).await,
        (Resource::Uploads, &Method::GET) => list_multipart_uploads(engine, bucket, query).await,
        (Resource::Location, &Method::GET) => {
            engine.require_bucket(bucket).await?;
            xml_response(BucketLocation {
                location: engine.bucket_location().to_string(),
            })
        }
        (Resource::Delete, &Method::POST) => multi_delete(engine, bucket, body, request_id).await,
        (Resource::Base, &Method::PUT) => {
            validate_bucket(bucket)?;
            engine.create_bucket(bucket).await?;
            let mut response = empty_response(StatusCode::OK);
            response.headers_mut().insert(
                header::LOCATION,
                HeaderValue::from_str(&format!("/{bucket}"))?,
            );
            Ok(response)
        }
        (Resource::Base, &Method::HEAD) => {
            engine.require_bucket(bucket).await?;
            let mut response = empty_response(StatusCode::OK);
            response.headers_mut().insert(
                "x-amz-bucket-region",
                HeaderValue::from_str(engine.region())?,
            );
            Ok(response)
        }
        (Resource::Base, &Method::DELETE) => {
            engine.delete_bucket(bucket).await?;
            Ok(empty_response(StatusCode::NO_CONTENT))
        }
        (Resource::Base, &Method::GET) => list_objects(engine, bucket, query).await,
        _ => Err(anyhow!(RequestError::MethodNotAllowed)),
    }
}
