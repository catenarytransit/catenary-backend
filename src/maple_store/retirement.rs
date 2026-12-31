//! Explicit first stage of per-feed SQL retirement: compressed trips only.
//! Independent native imports are NOT proof of source-qualified equivalence.
use super::{Manifest, TRIPS, attempt_dir, open_table, records::{TripPayload, encode, decode}, root, verify_generation};
use crate::{models::CompressedTrip, schema::gtfs::trips_compressed as tc};
use diesel::{prelude::*, sql_types::{BigInt, Integer, Jsonb, Nullable, Text}};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, path::{Path, PathBuf}};
use anyhow::{Result, ensure, Context};
pub(super) const PIN: &str = ".sql-trip-retirement-pin";
const READERS: &[&str] = &["aspen","birch","gentian","spruce","edelweiss","alpenrose","globeflower","maple"];

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Attempt {
    source_id: i32, attempt: String, chateau: String, manifest_digest: String, trip_count: u64,
}
#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Plan { feed: String, attempts: Vec<Attempt> }
impl Plan {
    pub fn digest(&self) -> Result<String> { Ok(blake3::hash(&serde_json::to_vec(self)?).to_hex().to_string()) }
}
#[derive(Debug, Deserialize, Serialize)]
pub struct Evidence { plan_digest: String, readers: BTreeMap<String, String> }
fn validate_evidence(plan: &Plan, expected: &str, evidence: &Evidence) -> Result<()> {
    ensure!(plan.digest()? == expected && evidence.plan_digest == expected, "plan/evidence does not match current source identities");
    for reader in READERS {
        ensure!(evidence.readers.get(*reader).is_some_and(|s| !s.trim().is_empty()), "missing deployment/parity receipt for {reader}");
    }
    Ok(())
}
#[derive(diesel::QueryableByName)]
struct Source {
    #[diesel(sql_type=Integer)] source_id: i32,
    #[diesel(sql_type=Text)] attempt: String,
    #[diesel(sql_type=Text)] chateau: String,
    #[diesel(sql_type=Nullable<Text>)] digest: Option<String>,
    #[diesel(sql_type=Nullable<BigInt>)] trip_count: Option<i64>,
}
async fn production(conn:&mut AsyncPgConnection, feed:&str) -> Result<Vec<Source>> {
    Ok(diesel::sql_query("SELECT s.source_id,s.attempt_id AS attempt,f.chateau,
        r.manifest_digest AS digest,r.trip_count
        FROM gtfs.source_registry s JOIN gtfs.ingested_static i USING(onestop_feed_id,attempt_id)
        JOIN gtfs.static_feeds f USING(onestop_feed_id)
        LEFT JOIN gtfs.maple_trip_retirement r USING(source_id)
        WHERE s.onestop_feed_id=$1 AND i.production AND NOT i.deleted
        AND i.ingestion_successfully_finished AND NOT i.ingestion_errored
        AND NOT i.ingesting_in_progress ORDER BY s.source_id")
        .bind::<Text,_>(feed).load(conn).await?)
}
fn verified(feed:&str, s:&Source, root:&Path) -> Result<(Attempt, Manifest, PathBuf)> {
    let dir=attempt_dir(root,feed,&s.attempt);
    let digest=verify_generation(&dir,feed,&s.attempt,&s.chateau,s.source_id)?;
    let m=super::read_manifest(&dir)?;
    ensure!(m.trips > 0, "empty trip snapshot");
    if let Some(previous)=&s.digest {
        ensure!(previous==&digest && s.trip_count==Some(i64::try_from(m.trips)?), "retirement ledger mismatch");
    }
    Ok((Attempt{source_id:s.source_id,attempt:s.attempt.clone(),chateau:s.chateau.clone(),manifest_digest:digest,trip_count:m.trips},m,dir))
}
/// Compare every SQL DTO byte-for-byte with the immutable trip record; row
/// count alone cannot detect stale exports or differing trip IDs/times.
async fn compare_sql(conn:&mut AsyncPgConnection,m:&Manifest,dir:&Path) -> Result<()> {
    let table=open_table(m,dir,TRIPS)?;
    ensure!(table.len() as u64==m.trips,"trip count mismatch");
    let stream=tc::table.filter(tc::source_id.eq(m.source_id))
        .order(diesel::dsl::sql::<Text>("trip_id COLLATE \"C\""))
        .select(CompressedTrip::as_select()).load_stream::<CompressedTrip>(conn).await?;
    futures::pin_mut!(stream);
    let mut i=0usize;
    while let Some(row)=stream.try_next().await? {
        let (id,bytes)=table.record(i)?;
        ensure!(id==row.trip_id && row.chateau==m.chateau && bytes==encode(&TripPayload::from(row))?.as_slice(), "SQL trip differs from disk at row {i}");
        i+=1;
    }
    ensure!(i==table.len(),"SQL/disk trip count mismatch");
    Ok(())
}
/// Caller holds Maple's session-scoped feed lock. No writes in planning mode.
pub async fn plan(conn:&mut AsyncPgConnection,feed:&str,backup:&Path)->Result<Plan> {
    let root=root().context("MAPLE_SNAPSHOT_DIR must be set")?;
    ensure!(std::fs::canonicalize(&root)? != std::fs::canonicalize(backup)?, "backup must be a separate directory");
    let mut attempts=Vec::new();
    for s in production(conn,feed).await? {
        ensure!(s.digest.is_none(),"feed already has retired trips; restore them before planning another cutover");
        let (a,m,dir)=verified(feed,&s,&root)?;
        let backup_dir=attempt_dir(backup,feed,&s.attempt);
        ensure!(std::fs::canonicalize(&backup_dir)? != std::fs::canonicalize(&dir)?, "backup resolves to primary generation");
        ensure!(verify_generation(&backup_dir,feed,&s.attempt,&s.chateau,s.source_id)?==a.manifest_digest, "backup digest mismatch");
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            for name in m.objects.keys().map(String::as_str).chain(std::iter::once(super::MANIFEST)) {
                let primary=std::fs::metadata(dir.join(name))?;
                let copy=std::fs::metadata(backup_dir.join(name))?;
                ensure!(primary.dev()!=copy.dev() || primary.ino()!=copy.ino(), "backup contains hard-linked object {name}");
            }
        }
        compare_sql(conn,&m,&dir).await?;
        attempts.push(a);
    }
    ensure!(!attempts.is_empty(),"no completed production sources for feed");
    Ok(Plan{feed:feed.into(),attempts})
}
/// Apply atomically across all retained production attempts of ONE feed.
/// Pin disk generations before deletion, even if the SQL transaction fails.
pub async fn apply(conn:&mut AsyncPgConnection,feed:&str,backup:&Path,expected:&str,evidence:Evidence)->Result<Plan> {
    let root=root().context("MAPLE_SNAPSHOT_DIR must be set")?;
    conn.transaction::<_,anyhow::Error,_>(async move |conn| {
        diesel::sql_query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE").execute(conn).await?;
        let p=plan(conn,feed,backup).await?;
        validate_evidence(&p,expected,&evidence)?;
        // Feed lock serializes Maple writes/cleanup; row locks additionally
        // prevent production reassignment while the ledger is being committed.
        diesel::sql_query("SELECT 1 FROM gtfs.ingested_static WHERE onestop_feed_id=$1 FOR UPDATE")
            .bind::<Text,_>(feed).execute(conn).await?;
        ensure!(production(conn,feed).await?.iter().map(|s|s.source_id).eq(p.attempts.iter().map(|a|a.source_id)), "production set changed");
        for a in &p.attempts {
            let dir=attempt_dir(&root,feed,&a.attempt);
            let pin=std::fs::File::create(dir.join(PIN))?; pin.sync_all()?;
            #[cfg(unix)] std::fs::File::open(&dir)?.sync_all()?;
            ensure!(verify_generation(&dir,feed,&a.attempt,&a.chateau,a.source_id)?==a.manifest_digest,"manifest changed before deletion");
            let m=super::read_manifest(&dir)?;
            compare_sql(conn,&m,&dir).await?;
            let count=diesel::delete(tc::table.filter(tc::source_id.eq(a.source_id))).execute(conn).await?;
            ensure!(count as u64==a.trip_count,"delete count changed; rolling back");
            diesel::sql_query("INSERT INTO gtfs.maple_trip_retirement(source_id,manifest_digest,trip_count,plan_digest,evidence) VALUES($1,$2,$3,$4,$5)")
                .bind::<Integer,_>(a.source_id).bind::<Text,_>(&a.manifest_digest)
                .bind::<BigInt,_>(i64::try_from(a.trip_count)?).bind::<Text,_>(expected)
                .bind::<Jsonb,_>(serde_json::to_value(&evidence)?).execute(conn).await?;
        }
        Ok(p)
    }).await
}
/// Restore retired trips of the feed from the exact verified snapshot, in
/// bounded batches. A conflict, missing file or wrong count rolls everything back.
pub async fn restore(conn:&mut AsyncPgConnection,feed:&str)->Result<u64> {
    let root=root().context("MAPLE_SNAPSHOT_DIR must be set")?;
    conn.transaction::<_,anyhow::Error,_>(async move |conn| {
        let mut total=0;
        for s in production(conn,feed).await?.into_iter().filter(|s|s.digest.is_some()) {
            let (a,m,dir)=verified(feed,&s,&root)?;
            let count=tc::table.filter(tc::source_id.eq(a.source_id)).count().get_result::<i64>(conn).await?;
            ensure!(count==0,"SQL rows already exist; refuse partial restore");
            let table=open_table(&m,&dir,TRIPS)?;
            ensure!(table.len() as u64==a.trip_count,"restore trip count mismatch");
            for start in (0..table.len()).step_by(1000) {
                let mut batch=Vec::new();
                for i in start..(start+1000).min(table.len()) {
                    let (id,data)=table.record(i)?;
                    batch.push(decode::<TripPayload>(data)?.to_row(id,&m.chateau));
                }
                crate::source_writers::insert_trips_compressed(conn,a.source_id,&batch).await?;
            }
            compare_sql(conn,&m,&dir).await?;
            diesel::sql_query("DELETE FROM gtfs.maple_trip_retirement WHERE source_id=$1")
                .bind::<Integer,_>(a.source_id).execute(conn).await?;
            total+=a.trip_count;
        }
        // Pins intentionally survive restore; manual audited cleanup only.
        Ok(total)
    }).await
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn stale_plan_and_missing_reader_are_rejected() {
        let mut p=Plan{feed:"f".into(),attempts:vec![Attempt{source_id:1,attempt:"a".into(),chateau:"c".into(),manifest_digest:"hash".into(),trip_count:3}]};
        let hash=p.digest().unwrap();
        let mut e=Evidence{plan_digest:hash.clone(),readers:BTreeMap::new()};
        assert!(validate_evidence(&p,&hash,&e).is_err());
        for r in READERS { e.readers.insert(r.to_string(),"verified deployment and parity".into()); }
        assert!(validate_evidence(&p,&hash,&e).is_ok());
        p.attempts[0].trip_count+=1;
        assert!(validate_evidence(&p,&hash,&e).is_err());
    }
}
