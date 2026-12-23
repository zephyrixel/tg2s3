use crate::checksum::{Algorithm, Checksum};
use anyhow::{Result, anyhow};
use axum::body::Body;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::Response;
use quick_xml::se::to_string;
use serde::{Deserialize, Serialize};

const XMLNS: &str = "http://s3.amazonaws.com/doc/2006-03-01/";

pub(super) fn xml_response<T: Serialize>(value: T) -> Result<Response> {
    let xml = to_string(&value).map_err(|error| anyhow!("XML serialization: {error}"))?;
    let body = Body::from(format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>{}",
        with_namespace(&xml)
    ));
    let mut response = Response::new(body);
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/xml"),
    );
    Ok(response)
}

pub(super) fn with_namespace(xml: &str) -> String {
    if let Some(index) = xml.find('>') {
        let index = index - usize::from(xml[..index].ends_with('/'));
        format!("{} xmlns=\"{}\"{}", &xml[..index], XMLNS, &xml[index..])
    } else {
        xml.to_string()
    }
}

#[derive(Serialize)]
#[serde(rename = "ListAllMyBucketsResult")]
pub(super) struct ListAllMyBuckets {
    #[serde(rename = "Buckets")]
    pub(super) buckets: Buckets,
}

#[derive(Serialize)]
pub(super) struct Buckets {
    #[serde(rename = "Bucket", default)]
    pub(super) bucket: Vec<BucketXml>,
}

#[derive(Serialize)]
pub(super) struct BucketXml {
    #[serde(rename = "Name")]
    pub(super) name: String,
    #[serde(rename = "CreationDate")]
    pub(super) creation_date: String,
}

#[derive(Serialize)]
pub(super) struct ListBucketResult {
    #[serde(rename = "Name")]
    pub(super) name: String,
    #[serde(rename = "EncodingType", skip_serializing_if = "Option::is_none")]
    pub(super) encoding_type: Option<&'static str>,
    #[serde(rename = "Prefix")]
    pub(super) prefix: String,
    #[serde(rename = "Delimiter", skip_serializing_if = "Option::is_none")]
    pub(super) delimiter: Option<String>,
    #[serde(rename = "MaxKeys")]
    pub(super) max_keys: i32,
    #[serde(rename = "KeyCount")]
    pub(super) key_count: i32,
    #[serde(rename = "IsTruncated")]
    pub(super) is_truncated: bool,
    #[serde(rename = "Marker", skip_serializing_if = "Option::is_none")]
    pub(super) marker: Option<String>,
    #[serde(rename = "StartAfter", skip_serializing_if = "Option::is_none")]
    pub(super) start_after: Option<String>,
    #[serde(rename = "ContinuationToken", skip_serializing_if = "Option::is_none")]
    pub(super) continuation_token: Option<String>,
    #[serde(rename = "NextMarker", skip_serializing_if = "Option::is_none")]
    pub(super) next_marker: Option<String>,
    #[serde(
        rename = "NextContinuationToken",
        skip_serializing_if = "Option::is_none"
    )]
    pub(super) next_continuation_token: Option<String>,
    #[serde(rename = "Contents", default)]
    pub(super) contents: Vec<ObjectXml>,
    #[serde(rename = "CommonPrefixes", default)]
    pub(super) common_prefixes: Vec<CommonPrefix>,
}

#[derive(Serialize)]
pub(super) struct ObjectXml {
    #[serde(rename = "Key")]
    pub(super) key: String,
    #[serde(rename = "LastModified")]
    pub(super) last_modified: String,
    #[serde(rename = "ETag")]
    pub(super) etag: String,
    #[serde(rename = "Size")]
    pub(super) size: i64,
    #[serde(rename = "StorageClass")]
    pub(super) storage_class: String,
}

#[derive(Serialize)]
pub(super) struct CommonPrefix {
    #[serde(rename = "Prefix")]
    pub(super) prefix: String,
}

#[derive(Serialize)]
#[serde(rename = "LocationConstraint")]
pub(super) struct BucketLocation {
    #[serde(rename = "$text")]
    pub(super) location: String,
}

#[derive(Serialize)]
#[serde(rename = "InitiateMultipartUploadResult")]
pub(super) struct InitiateMultipartUpload {
    #[serde(rename = "Bucket")]
    pub(super) bucket: String,
    #[serde(rename = "Key")]
    pub(super) key: String,
    #[serde(rename = "UploadId")]
    pub(super) upload_id: String,
}

#[derive(Serialize, Deserialize)]
pub(super) enum ChecksumXml {
    #[serde(rename = "ChecksumCRC32")]
    Crc32(String),
    #[serde(rename = "ChecksumCRC32C")]
    Crc32c(String),
    #[serde(rename = "ChecksumCRC64NVME")]
    Crc64nvme(String),
    #[serde(rename = "ChecksumSHA1")]
    Sha1(String),
    #[serde(rename = "ChecksumSHA256")]
    Sha256(String),
}

impl ChecksumXml {
    pub(super) fn into_pair(self) -> (Algorithm, String) {
        match self {
            Self::Crc32(value) => (Algorithm::Crc32, value),
            Self::Crc32c(value) => (Algorithm::Crc32c, value),
            Self::Crc64nvme(value) => (Algorithm::Crc64nvme, value),
            Self::Sha1(value) => (Algorithm::Sha1, value),
            Self::Sha256(value) => (Algorithm::Sha256, value),
        }
    }
}

impl From<Checksum> for ChecksumXml {
    fn from(checksum: Checksum) -> Self {
        match checksum.spec.algorithm {
            Algorithm::Crc32 => Self::Crc32(checksum.value),
            Algorithm::Crc32c => Self::Crc32c(checksum.value),
            Algorithm::Crc64nvme => Self::Crc64nvme(checksum.value),
            Algorithm::Sha1 => Self::Sha1(checksum.value),
            Algorithm::Sha256 => Self::Sha256(checksum.value),
        }
    }
}

#[derive(Serialize)]
pub(super) struct CopyPartResult {
    #[serde(rename = "ETag")]
    pub(super) etag: String,
    #[serde(rename = "LastModified")]
    pub(super) last_modified: String,
    #[serde(rename = "$value", skip_serializing_if = "Option::is_none")]
    pub(super) checksum: Option<ChecksumXml>,
}

#[derive(Serialize)]
#[serde(rename = "CompleteMultipartUploadResult")]
pub(super) struct CompleteMultipartResult {
    #[serde(rename = "Location")]
    pub(super) location: String,
    #[serde(rename = "Bucket")]
    pub(super) bucket: String,
    #[serde(rename = "Key")]
    pub(super) key: String,
    #[serde(rename = "ETag")]
    pub(super) etag: String,
    #[serde(rename = "$value", skip_serializing_if = "Option::is_none")]
    pub(super) checksum: Option<ChecksumXml>,
    #[serde(rename = "ChecksumType", skip_serializing_if = "Option::is_none")]
    pub(super) checksum_type: Option<&'static str>,
}

#[derive(Serialize)]
pub(super) struct CopyObjectResult {
    #[serde(rename = "ETag")]
    pub(super) etag: String,
    #[serde(rename = "LastModified")]
    pub(super) last_modified: String,
    #[serde(rename = "$value", skip_serializing_if = "Option::is_none")]
    pub(super) checksum: Option<ChecksumXml>,
}

#[derive(Serialize)]
pub(super) struct ListPartsResult {
    #[serde(rename = "ChecksumAlgorithm", skip_serializing_if = "Option::is_none")]
    pub(super) checksum_algorithm: Option<&'static str>,
    #[serde(rename = "ChecksumType", skip_serializing_if = "Option::is_none")]
    pub(super) checksum_type: Option<&'static str>,
    #[serde(rename = "Bucket")]
    pub(super) bucket: String,
    #[serde(rename = "Key")]
    pub(super) key: String,
    #[serde(rename = "UploadId")]
    pub(super) upload_id: String,
    #[serde(rename = "PartNumberMarker")]
    pub(super) marker: i32,
    #[serde(
        rename = "NextPartNumberMarker",
        skip_serializing_if = "Option::is_none"
    )]
    pub(super) next_marker: Option<i32>,
    #[serde(rename = "MaxParts")]
    pub(super) max_parts: usize,
    #[serde(rename = "IsTruncated")]
    pub(super) is_truncated: bool,
    #[serde(rename = "Part", default)]
    pub(super) parts: Vec<PartXml>,
}

#[derive(Serialize)]
pub(super) struct PartXml {
    #[serde(rename = "PartNumber")]
    pub(super) part_number: i32,
    #[serde(rename = "LastModified")]
    pub(super) last_modified: String,
    #[serde(rename = "ETag")]
    pub(super) etag: String,
    #[serde(rename = "Size")]
    pub(super) size: i64,
    #[serde(rename = "$value", skip_serializing_if = "Option::is_none")]
    pub(super) checksum: Option<ChecksumXml>,
}

#[derive(Serialize)]
pub(super) struct ListMultipartUploadsResult {
    #[serde(rename = "Bucket")]
    pub(super) bucket: String,
    #[serde(rename = "Prefix")]
    pub(super) prefix: String,
    #[serde(rename = "Delimiter", skip_serializing_if = "Option::is_none")]
    pub(super) delimiter: Option<String>,
    #[serde(rename = "EncodingType", skip_serializing_if = "Option::is_none")]
    pub(super) encoding_type: Option<&'static str>,
    #[serde(rename = "KeyMarker")]
    pub(super) key_marker: String,
    #[serde(rename = "UploadIdMarker")]
    pub(super) upload_id_marker: String,
    #[serde(rename = "NextKeyMarker", skip_serializing_if = "Option::is_none")]
    pub(super) next_key_marker: Option<String>,
    #[serde(rename = "NextUploadIdMarker", skip_serializing_if = "Option::is_none")]
    pub(super) next_upload_id_marker: Option<String>,
    #[serde(rename = "MaxUploads")]
    pub(super) max_uploads: usize,
    #[serde(rename = "IsTruncated")]
    pub(super) is_truncated: bool,
    #[serde(rename = "CommonPrefixes", default)]
    pub(super) common_prefixes: Vec<CommonPrefix>,
    #[serde(rename = "Upload", default)]
    pub(super) uploads: Vec<UploadXml>,
}

#[derive(Serialize)]
pub(super) struct UploadXml {
    #[serde(rename = "Key")]
    pub(super) key: String,
    #[serde(rename = "UploadId")]
    pub(super) upload_id: String,
    #[serde(rename = "Initiated")]
    pub(super) initiated: String,
}

#[derive(Serialize)]
pub(super) struct DeleteResult {
    #[serde(rename = "Deleted", skip_serializing_if = "Option::is_none")]
    pub(super) deleted: Option<Vec<DeletedXml>>,
    #[serde(rename = "Error", skip_serializing_if = "Vec::is_empty")]
    pub(super) errors: Vec<DeleteErrorXml>,
}

#[derive(Serialize)]
pub(super) struct DeletedXml {
    #[serde(rename = "Key")]
    pub(super) key: String,
}

#[derive(Serialize)]
pub(super) struct DeleteErrorXml {
    #[serde(rename = "Key")]
    pub(super) key: String,
    #[serde(rename = "Code")]
    pub(super) code: String,
    #[serde(rename = "Message")]
    pub(super) message: String,
}

#[derive(Serialize)]
#[serde(rename = "Error")]
pub(super) struct ErrorXml {
    #[serde(rename = "Code")]
    pub(super) code: String,
    #[serde(rename = "Message")]
    pub(super) message: String,
    #[serde(rename = "Resource")]
    pub(super) resource: String,
    #[serde(rename = "RequestId")]
    pub(super) request_id: String,
}

#[derive(Deserialize)]
pub(super) struct CompleteMultipartRequest {
    #[serde(rename = "Part", default)]
    pub(super) parts: Vec<CompletedPart>,
}

#[derive(Deserialize)]
pub(super) struct CompletedPart {
    #[serde(rename = "PartNumber")]
    pub(super) part_number: i32,
    #[serde(rename = "ETag")]
    pub(super) etag: String,
    #[serde(rename = "$value", skip_serializing_if = "Option::is_none")]
    pub(super) checksum: Option<ChecksumXml>,
}

#[derive(Deserialize)]
pub(super) struct DeleteRequest {
    #[serde(rename = "Object", default)]
    pub(super) objects: Vec<DeleteObject>,
    #[serde(rename = "Quiet", default)]
    pub(super) quiet: bool,
}

#[derive(Deserialize)]
pub(super) struct DeleteObject {
    #[serde(rename = "Key")]
    pub(super) key: String,
    #[serde(rename = "ETag")]
    pub(super) etag: Option<String>,
    #[serde(rename = "VersionId")]
    pub(super) version_id: Option<String>,
}
