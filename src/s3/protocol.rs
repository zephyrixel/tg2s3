use super::access::{Policy, PublicHost};
use super::{
    Engine, Query, Response, S3Request, S3Response, access, acl, attributes, body, bucket, cors,
    empty_response, list, multipart, object, public_access, read, readyz, response, tagging,
    versions,
};
use anyhow::Result;
use axum::body::Body;
use axum::extract::State;
use http::{Method, Request, StatusCode, header};
use response::RequestLog;
use s3s::config::{S3Config, StaticConfigProvider};
use s3s::dto::*;
use s3s::service::{S3Service, S3ServiceBuilder};
use s3s::{S3, S3Result};
use std::sync::Arc;

struct Backend(Engine);

// Every operation goes through the same engine error boundary. Unlisted
// operations retain the S3 trait's NotImplemented response.
macro_rules! operations {
    ($($op:ident($input:ident) -> $output:ident = $handler:path;)+) => {
        #[cfg(test)]
        pub(super) const INPUTS: &[&str] = &[$(stringify!($input)),+];

        #[async_trait::async_trait]
        impl S3 for Backend {
            $(
                async fn $op(&self, req: S3Request<$input>) -> S3Result<S3Response<$output>> {
                    let log = RequestLog::get(&req.extensions);
                    let method = req.method.clone();
                    $handler(&self.0, req).await.map_err(|err| log.error(err, &method))
                }
            )+
        }
    };
}

operations! {
    list_buckets(ListBucketsInput) -> ListBucketsOutput = bucket::list;
    create_bucket(CreateBucketInput) -> CreateBucketOutput = bucket::create;
    head_bucket(HeadBucketInput) -> HeadBucketOutput = bucket::head;
    delete_bucket(DeleteBucketInput) -> DeleteBucketOutput = bucket::delete;
    get_bucket_acl(GetBucketAclInput) -> GetBucketAclOutput = acl::get_bucket;
    put_bucket_acl(PutBucketAclInput) -> PutBucketAclOutput = acl::put_bucket;
    get_object_acl(GetObjectAclInput) -> GetObjectAclOutput = acl::get_object;
    put_object_acl(PutObjectAclInput) -> PutObjectAclOutput = acl::put_object;
    get_bucket_ownership_controls(GetBucketOwnershipControlsInput) -> GetBucketOwnershipControlsOutput = acl::get_ownership;
    put_bucket_ownership_controls(PutBucketOwnershipControlsInput) -> PutBucketOwnershipControlsOutput = acl::put_ownership;
    get_public_access_block(GetPublicAccessBlockInput) -> GetPublicAccessBlockOutput = public_access::get;
    put_public_access_block(PutPublicAccessBlockInput) -> PutPublicAccessBlockOutput = public_access::put;
    delete_public_access_block(DeletePublicAccessBlockInput) -> DeletePublicAccessBlockOutput = public_access::delete;
    list_object_versions(ListObjectVersionsInput) -> ListObjectVersionsOutput = versions::list;
    get_bucket_versioning(GetBucketVersioningInput) -> GetBucketVersioningOutput = bucket::get_versioning;
    put_bucket_versioning(PutBucketVersioningInput) -> PutBucketVersioningOutput = bucket::put_versioning;
    get_bucket_location(GetBucketLocationInput) -> GetBucketLocationOutput = bucket::location;
    get_bucket_tagging(GetBucketTaggingInput) -> GetBucketTaggingOutput = tagging::get_bucket;
    put_bucket_tagging(PutBucketTaggingInput) -> PutBucketTaggingOutput = tagging::put_bucket;
    delete_bucket_tagging(DeleteBucketTaggingInput) -> DeleteBucketTaggingOutput = tagging::delete_bucket;
    get_bucket_cors(GetBucketCorsInput) -> GetBucketCorsOutput = cors::get;
    put_bucket_cors(PutBucketCorsInput) -> PutBucketCorsOutput = cors::put;
    delete_bucket_cors(DeleteBucketCorsInput) -> DeleteBucketCorsOutput = cors::delete;
    list_objects(ListObjectsInput) -> ListObjectsOutput = list::v1;
    list_objects_v2(ListObjectsV2Input) -> ListObjectsV2Output = list::v2;
    get_object(GetObjectInput) -> GetObjectOutput = read::get;
    head_object(HeadObjectInput) -> HeadObjectOutput = read::head;
    get_object_attributes(GetObjectAttributesInput) -> GetObjectAttributesOutput = attributes::get;
    get_object_tagging(GetObjectTaggingInput) -> GetObjectTaggingOutput = tagging::get_object;
    put_object_tagging(PutObjectTaggingInput) -> PutObjectTaggingOutput = tagging::put_object;
    delete_object_tagging(DeleteObjectTaggingInput) -> DeleteObjectTaggingOutput = tagging::delete_object;
    put_object(PutObjectInput) -> PutObjectOutput = object::put;
    delete_object(DeleteObjectInput) -> DeleteObjectOutput = object::delete;
    delete_objects(DeleteObjectsInput) -> DeleteObjectsOutput = object::multi_delete;
    copy_object(CopyObjectInput) -> CopyObjectOutput = object::copy;
    create_multipart_upload(CreateMultipartUploadInput) -> CreateMultipartUploadOutput = multipart::create;
    upload_part(UploadPartInput) -> UploadPartOutput = multipart::upload;
    upload_part_copy(UploadPartCopyInput) -> UploadPartCopyOutput = object::copy_part;
    complete_multipart_upload(CompleteMultipartUploadInput) -> CompleteMultipartUploadOutput = multipart::complete;
    abort_multipart_upload(AbortMultipartUploadInput) -> AbortMultipartUploadOutput = multipart::abort;
    list_parts(ListPartsInput) -> ListPartsOutput = multipart::list_parts;
    list_multipart_uploads(ListMultipartUploadsInput) -> ListMultipartUploadsOutput = multipart::list_uploads;
}

pub fn router(engine: Engine) -> axum::Router {
    let mut builder = S3ServiceBuilder::new(Backend(engine.clone()));
    builder.set_auth(engine.config.auth.clone());
    builder.set_access(Policy(engine.clone()));
    if let Some(host) = &engine.config.public_host {
        builder.set_host(PublicHost(host.clone()));
    }
    let mut config = S3Config::default();
    config.expected_region = Some(engine.config.auth.region.clone());
    config.sig_v4_allowed_services = vec!["s3".into()];
    // The streaming POST handler below verifies the signed form itself.
    config.allow_post_signature = false;
    config.operation_id_routing = false;
    config.xml_max_body_size = body::MAX_CONTROL_BODY;
    // The engine enforces configured object limits, including unknown lengths.
    config.put_object_max_size = None;
    builder.set_config(Arc::new(StaticConfigProvider::new(Arc::new(config))));
    axum::Router::new()
        .fallback(handle)
        .with_state((engine, builder.build()))
}

async fn handle(
    State((engine, service)): State<(Engine, S3Service)>,
    request: Request<Body>,
) -> Response {
    let (parts, body) = request.into_parts();
    let host = parts
        .headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .or_else(|| parts.uri.authority().map(|v| v.as_str()));
    let hosted = host
        .zip(engine.config.public_host.as_deref())
        .and_then(|(host, suffix)| access::virtual_bucket(host, suffix));
    if hosted.is_none()
        && matches!(parts.method, Method::GET | Method::HEAD)
        && parts.uri.query().is_none()
        && !parts.headers.contains_key(header::AUTHORIZATION)
    {
        match parts.uri.path() {
            "/healthz" => return empty_response(StatusCode::OK),
            "/readyz" => return readyz(&engine).await,
            _ => {}
        }
    }
    let log = Arc::new(RequestLog::new());
    // Share path parsing between form uploads, CORS and request logs.
    let path = percent_encoding::percent_decode_str(parts.uri.path())
        .decode_utf8()
        .ok();
    let target = path
        .as_deref()
        .and_then(|path| s3s::path::parse_virtual_hosted_style(hosted, path).ok());
    let bucket = target.as_ref().and_then(|path| path.get_bucket_name());
    // Let s3s reject invalid paths before reading any object bytes.
    let object = target
        .as_ref()
        .is_none_or(|path| path.as_object().is_some());
    let result = if parts.method == Method::OPTIONS {
        Ok(empty_response(StatusCode::NO_CONTENT))
    } else if parts.method == Method::POST && super::post::is_form(&parts.headers) {
        let bucket = target.as_ref().and_then(|path| path.as_bucket());
        super::post::upload(&engine, &parts, bucket, body).await
    } else {
        let mut input = parts.clone();
        input.extensions.insert(log.clone());
        serve(&service, input, body, object).await
    };
    log.finish(&engine, &parts, bucket, result).await
}

async fn serve(
    service: &S3Service,
    mut parts: http::request::Parts,
    body: Body,
    object: bool,
) -> Result<Response> {
    let query: Query =
        url::form_urlencoded::parse(parts.uri.query().unwrap_or_default().as_bytes())
            .into_owned()
            .collect();
    let body = body::prepare(&parts, &query, body, object).await?;
    parts.extensions.insert(query);
    let request = Request::from_parts(parts, s3s::Body::http_body_unsync(body));
    let mut response = service.call(request).await?;
    if let Some(status) = response.extensions_mut().remove::<StatusCode>() {
        *response.status_mut() = status;
    }
    if response.status().is_success()
        && let Some(versions::OrderedVersions(xml)) = response.extensions_mut().remove()
    {
        response
            .headers_mut()
            .insert(header::CONTENT_LENGTH, xml.len().into());
        return Ok(response.map(|_| Body::from(xml)));
    }
    Ok(response.map(Body::new))
}
