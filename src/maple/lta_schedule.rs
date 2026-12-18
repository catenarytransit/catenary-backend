//! LTA DataMall publishes the train schedule as a short-lived download URL.

use bytes::Bytes;
use reqwest::{Client, StatusCode, Url, header::HeaderValue, redirect::Policy};
use serde::Deserialize;
use std::{io::Cursor, time::Duration};

pub(crate) const FEED_ID: &str = "f-w21z-lta~trains";
const SCHEDULE_URL: &str = "https://datamall2.mytransport.sg/ltaodataservice/GTFSScheduleTrain";

#[derive(Deserialize)]
struct ScheduleResponse {
    value: Vec<ScheduleLink>,
}

#[derive(Deserialize)]
struct ScheduleLink {
    link: String,
}

fn schedule_link(response: ScheduleResponse) -> Result<Url, String> {
    let link = response
        .value
        .first()
        .ok_or("LTA schedule response contains no download link")?;
    let url = Url::parse(&link.link).map_err(|_| "LTA returned an invalid download URL")?;
    if url.scheme() != "https"
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err("LTA download URL must be HTTPS without embedded credentials".into());
    }
    Ok(url)
}

fn validate_zip(bytes: &[u8]) -> Result<(), String> {
    let mut archive = zip::ZipArchive::new(Cursor::new(bytes))
        .map_err(|_| "LTA download is not a valid ZIP archive")?;
    if archive.is_empty() {
        return Err("LTA download is an empty ZIP archive".into());
    }
    // Read each entry to EOF so decompression/CRC errors are detected before hashing.
    for index in 0..archive.len() {
        let mut entry = archive
            .by_index(index)
            .map_err(|_| "LTA ZIP contains an invalid entry")?;
        std::io::copy(&mut entry, &mut std::io::sink())
            .map_err(|_| "LTA ZIP entry failed integrity validation")?;
    }
    Ok(())
}

pub(crate) async fn download() -> Result<(Bytes, StatusCode), String> {
    let key = std::env::var("LTA_API_KEY").map_err(|_| "LTA_API_KEY is not set")?;
    if key.trim().is_empty() {
        return Err("LTA_API_KEY is empty".into());
    }
    let mut key = HeaderValue::from_str(&key)
        .map_err(|_| "LTA_API_KEY is not a valid HTTP header value")?;
    key.set_sensitive(true);

    // Do not follow redirects carrying the AccountKey header. Use TLS verification,
    // rather than Maple's generic client which accepts invalid certificates.
    let metadata_client = Client::builder()
        .https_only(true)
        .redirect(Policy::none())
        .connect_timeout(Duration::from_secs(20))
        .timeout(Duration::from_secs(60))
        .build()
        .map_err(|_| "Could not create LTA metadata HTTP client")?;
    let response = metadata_client
        .get(SCHEDULE_URL)
        .header("AccountKey", key)
        .header("Accept", "application/json")
        .send()
        .await
        .map_err(|_| "LTA schedule metadata request failed")?;
    if !response.status().is_success() {
        return Err(format!(
            "LTA schedule metadata returned HTTP {}",
            response.status()
        ));
    }
    let response = response
        .json::<ScheduleResponse>()
        .await
        .map_err(|_| "Could not decode LTA schedule metadata JSON")?;
    let url = schedule_link(response)?;

    // The second client has no AccountKey: the returned link is already signed.
    // Do not include the signed URL or raw reqwest errors in logs.
    let download_client = Client::builder()
        .https_only(true)
        .connect_timeout(Duration::from_secs(20))
        .timeout(Duration::from_secs(30 * 60))
        .build()
        .map_err(|_| "Could not create LTA ZIP HTTP client")?;

    let mut last_error = String::new();
    for attempt in 0..3 {
        let result = async {
            let response = download_client
                .get(url.clone())
                .send()
                .await
                .map_err(|_| "LTA ZIP download request failed".to_string())?;
            let status = response.status();
            if !status.is_success() {
                return Err(format!("LTA ZIP download returned HTTP {status}"));
            }
            let bytes = response
                .bytes()
                .await
                .map_err(|_| "Could not read LTA ZIP response body".to_string())?;
            let bytes_to_validate = bytes.clone();
            tokio::task::spawn_blocking(move || validate_zip(&bytes_to_validate))
                .await
                .map_err(|_| "LTA ZIP validation task failed".to_string())??;
            Ok((bytes, status))
        }
        .await;

        match result {
            Ok(download) => return Ok(download),
            Err(error) => last_error = error,
        }
        if attempt < 2 {
            tokio::time::sleep(Duration::from_secs(1 << attempt)).await;
        }
    }
    Err(last_error)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn uses_first_datamall_link() {
        let response = serde_json::from_str(
            r#"{"value":[{"link":"https://example.com/train.zip?signature=abc"},{"link":"https://example.com/other.zip"}]}"#,
        )
        .unwrap();
        assert_eq!(
            schedule_link(response).unwrap().as_str(),
            "https://example.com/train.zip?signature=abc"
        );
    }

    #[test]
    fn rejects_missing_or_unsafe_datamall_link() {
        for json in [
            r#"{"value":[]}"#,
            r#"{"value":[{"link":""}]}"#,
            r#"{"value":[{"link":"http://example.com/train.zip"}]}"#,
            r#"{"value":[{"link":"https://user:password@example.com/train.zip"}]}"#,
        ] {
            assert!(schedule_link(serde_json::from_str(json).unwrap()).is_err());
        }
    }

    #[test]
    fn validates_zip_and_rejects_non_zip_or_truncated_archive() {
        let mut writer = zip::ZipWriter::new(Cursor::new(Vec::new()));
        writer
            .start_file("agency.txt", zip::write::SimpleFileOptions::default())
            .unwrap();
        writer
            .write_all(b"agency_id,agency_name\nLTA,LTA\n")
            .unwrap();
        let zip = writer.finish().unwrap().into_inner();
        assert!(validate_zip(&zip).is_ok());
        assert!(validate_zip(b"{\"error\":\"not a ZIP\"}").is_err());
        assert!(validate_zip(&zip[..zip.len() / 2]).is_err());
    }
}
