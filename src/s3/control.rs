//! s3s skips unrecognized XML fields. Reject them before a replacement
//! request can silently remove protections or tags. s3s still parses values,
//! required fields, duplicate scalar fields and list cardinality.
use super::RequestError;
use anyhow::{Result, bail, ensure};
use quick_xml::{Reader, events::Event};

fn children(name: &str) -> &'static [&'static str] {
    match name {
        "Tagging" => &["TagSet"],
        "TagSet" => &["Tag"],
        "Tag" => &["Key", "Value"],
        "VersioningConfiguration" => &["Status", "MfaDelete"],
        "PublicAccessBlockConfiguration" => &[
            "BlockPublicAcls",
            "IgnorePublicAcls",
            "BlockPublicPolicy",
            "RestrictPublicBuckets",
        ],
        "OwnershipControls" => &["Rule"],
        "Rule" => &["ObjectOwnership"],
        "AccessControlPolicy" => &["Owner", "AccessControlList"],
        "AccessControlList" => &["Grant"],
        "Grant" => &["Grantee", "Permission"],
        "Owner" => &["ID", "DisplayName"],
        "Grantee" => &["ID", "DisplayName", "URI", "EmailAddress"],
        _ => &[],
    }
}

pub(super) fn validate_xml(bytes: &[u8], root: &str) -> Result<()> {
    let mut xml = Reader::from_reader(bytes);
    xml.config_mut().expand_empty_elements = true;
    xml.config_mut().trim_text(true);
    let mut root = Some(root);
    let mut stack = Vec::<&[&str]>::new();
    loop {
        match xml.read_event().map_err(|_| RequestError::MalformedXML)? {
            Event::Start(field) => {
                let name = field.name();
                let name = name.as_ref();
                let valid = match stack.last() {
                    None => root.take() == Some(name),
                    Some(allowed) => allowed.contains(&name),
                };
                ensure!(valid, RequestError::MalformedXML);
                stack.push(children(name));
            }
            Event::End(_) => {
                stack.pop();
            }
            Event::Text(_) | Event::GeneralRef(_)
                if stack.last().is_some_and(|fields| fields.is_empty()) => {}
            Event::Decl(_) | Event::Comment(_) | Event::PI(_) => {}
            Event::Eof if root.is_none() && stack.is_empty() => return Ok(()),
            _ => bail!(RequestError::MalformedXML),
        }
    }
}
