//! SigV4 browser POST needs the original form and the final file stream at
//! the same time. s3s's generated PostObjectInput exposes neither the policy
//! nor a streaming file for requests without Content-Length.
mod form;
mod policy;

use super::{
    Engine, RequestError, Response, access, acl, body, empty_response, headers, insert_header,
    tagging,
};
use crate::checksum::Checksums;
use crate::model::{ObjectMetadata, ObjectRecord, UploadMetadata};
use anyhow::{Result, bail, ensure};
use axum::body::Body;
use http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header, request::Parts};
use std::collections::HashMap;
use std::time::Duration;
use url::Url;

type Fields = HashMap<String, String>;

pub(super) fn is_form(headers: &HeaderMap) -> bool {
    headers.get_all(header::CONTENT_TYPE).iter().any(|value| {
        value
            .to_str()
            .ok()
            .and_then(|v| v.split(';').next())
            .is_some_and(|v| v.trim().eq_ignore_ascii_case("multipart/form-data"))
    })
}

pub(super) async fn upload(
    engine: &Engine,
    parts: &Parts,
    bucket: Option<&str>,
    body: Body,
) -> Result<Response> {
    let bucket = bucket.ok_or(RequestError::InvalidRequest)?;
    // A form policy authenticates fields. Do not silently accept a PUT
    // precondition or file digest outside that signed set.
    let unsupported = parts.headers.keys().any(|name| {
        matches!(
            name.as_str(),
            "authorization" | "if-match" | "if-none-match" | "content-md5"
        ) || name.as_str().starts_with("x-amz-")
    });
    ensure!(
        parts.uri.query().is_none_or(str::is_empty) && !unsupported,
        RequestError::InvalidRequest
    );
    let mut form = tokio::time::timeout(
        Duration::from_secs(engine.config.upload_idle_timeout_secs),
        form::read(&parts.headers, body),
    )
    .await
    .map_err(|_| RequestError::RequestTimeout)??;
    let fields = &mut form.fields;
    let supplied = fields.insert("bucket".into(), bucket.into());
    ensure!(
        supplied.is_none_or(|name| name == bucket),
        RequestError::AccessDenied
    );
    let sizes = policy::verify(engine, bucket, fields).await?;
    let key = fields.remove("key").expect("checked form key");
    let success = Success::parse(fields)?;
    let (metadata, checksums) = metadata(fields)?;
    let mut input = form.into_input(sizes)?;
    input.checksums = checksums;
    let object = engine
        .put_object(bucket, &key, input, metadata, Default::default())
        .await?;
    Ok(success.response(&object, parts.uri.path() == "/"))
}

fn metadata(fields: &Fields) -> Result<(UploadMetadata, Checksums)> {
    let mut metadata = UploadMetadata::default();
    let mut checks = HeaderMap::new();
    ensure!(
        !(fields.contains_key("acl") && fields.contains_key("x-amz-acl")),
        RequestError::InvalidRequest
    );
    ensure!(
        !(fields.contains_key("tagging") && fields.contains_key("x-amz-tagging")),
        RequestError::InvalidRequest
    );
    for (name, value) in fields {
        match name.as_str() {
            "policy"
            | "bucket"
            | "x-amz-credential"
            | "x-amz-signature"
            | "x-amz-date"
            | "x-amz-algorithm"
            | "success_action_status"
            | "success_action_redirect"
            | "submit" => continue,
            name if name.starts_with("x-ignore-") => continue,
            "acl" | "x-amz-acl" => acl::check_canned(value)?,
            "x-amz-storage-class" if value == "STANDARD" => {}
            "tagging" => metadata.tags = tagging::from_xml(value.as_bytes())?,
            "x-amz-tagging" => metadata.tags = tagging::from_header(Some(value))?,
            name => object_header(&mut metadata.object, &mut checks, name, value)?,
        }
    }
    Ok((metadata, body::form_checksums(&checks)?))
}

// A form field that becomes an HTTP header must be valid on a later GET.
fn object_header(
    object: &mut ObjectMetadata,
    checks: &mut HeaderMap,
    name: &str,
    value: &str,
) -> Result<()> {
    let header =
        HeaderName::from_bytes(name.as_bytes()).map_err(|_| RequestError::InvalidArgument)?;
    let data = HeaderValue::from_str(value).map_err(|_| RequestError::InvalidArgument)?;
    match name {
        "content-type" => object.content_type = Some(value.into()),
        "content-encoding" => object.content_encoding = Some(value.into()),
        "content-disposition" => object.content_disposition = Some(value.into()),
        "content-language" => object.content_language = Some(value.into()),
        "cache-control" => object.cache_control = Some(value.into()),
        "expires" => object.expires = Some(value.into()),
        _ if name == "content-md5" || name.starts_with("x-amz-checksum-") => {
            checks.insert(header, data);
        }
        _ if name.starts_with("x-amz-grant-") => bail!(RequestError::AccessControlListNotSupported),
        _ => {
            let key = name
                .strip_prefix("x-amz-meta-")
                .ok_or(RequestError::NotImplemented)?;
            ensure!(!key.is_empty(), RequestError::InvalidArgument);
            object.user.insert(key.into(), value.into());
        }
    }
    Ok(())
}

struct Success {
    status: StatusCode,
    redirect: Option<Url>,
}

impl Success {
    fn parse(fields: &Fields) -> Result<Self> {
        let status = match fields.get("success_action_status").map(String::as_str) {
            Some("200") => StatusCode::OK,
            Some("201") => StatusCode::CREATED,
            None | Some("204") => StatusCode::NO_CONTENT,
            _ => bail!(RequestError::InvalidArgument),
        };
        let redirect = if let Some(value) = fields.get("success_action_redirect") {
            let url = Url::parse(value).map_err(|_| RequestError::InvalidArgument)?;
            ensure!(
                matches!(url.scheme(), "http" | "https")
                    && url.has_host()
                    && url.username().is_empty()
                    && url.password().is_none(),
                RequestError::InvalidArgument
            );
            Some(url)
        } else {
            None
        };
        Ok(Self { status, redirect })
    }

    fn response(self, object: &ObjectRecord, virtual_host: bool) -> Response {
        let etag = format!("\"{}\"", object.etag);
        let mut response = empty_response(self.status);
        let location = if let Some(mut url) = self.redirect {
            *response.status_mut() = StatusCode::SEE_OTHER;
            url.query_pairs_mut()
                .append_pair("bucket", &object.bucket)
                .append_pair("key", &object.key)
                .append_pair("etag", &etag);
            String::from(url)
        } else {
            let key = super::list::encode_key(&object.key);
            if virtual_host {
                format!("/{key}")
            } else {
                format!("/{}/{key}", object.bucket)
            }
        };
        if response.status() == StatusCode::CREATED {
            let xml = format!(
                "<PostResponse><Location>{location}</Location><Bucket>{}</Bucket><Key>{}</Key><ETag>{etag}</ETag></PostResponse>",
                object.bucket,
                quick_xml::escape::escape(&object.key)
            );
            *response.body_mut() = Body::from(xml);
            insert_header(
                response.headers_mut(),
                header::CONTENT_TYPE,
                "application/xml",
            );
        }
        let headers = response.headers_mut();
        insert_header(headers, header::LOCATION, &location);
        insert_header(headers, header::ETAG, &etag);
        if let Some(id) = object.version_id {
            insert_header(headers, "x-amz-version-id", &id.to_string());
        }
        if let Some(checksum) = &object.metadata.checksum {
            let name = format!(
                "x-amz-checksum-{}",
                checksum.spec.algorithm.name().to_ascii_lowercase()
            );
            headers.insert(
                HeaderName::from_bytes(name.as_bytes()).expect("checksum name"),
                checksum.value.parse().expect("base64"),
            );
        }
        response
    }
}
