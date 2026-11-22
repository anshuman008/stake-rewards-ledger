//! Every admitted confirmed slot must also have a captured finalized observation.
use anyhow::Result;
use rusqlite::{Connection, params};
use serde_json::{Value, json};
pub fn audit(c: &Connection, start: u64, end: u64) -> Result<Value> {
    let mut q = c.prepare("SELECT s.slot, EXISTS(SELECT 1 FROM raw_slots f WHERE f.slot=s.slot AND f.status=2) FROM confirmed_slots s WHERE s.slot BETWEEN ?1 AND ?2 ORDER BY s.slot")?;
    let rows = q
        .query_map(params![start, end], |r| {
            Ok((r.get::<_, u64>(0)?, r.get::<_, bool>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let missing: Vec<_> = rows
        .iter()
        .filter(|(_, finalized)| !finalized)
        .map(|(slot, _)| *slot)
        .collect();
    Ok(
        json!({"status":if !rows.is_empty() && missing.is_empty(){"passed"}else{"pending"},"from_slot":start,"to_slot":end,"admitted_slots":rows.len(),"finalized_slots":rows.len()-missing.len(),"missing_finalized_slots":missing,"basis":"every canonical/confirmed slot must also carry status=2 and not be dead; skipped slots require separate canonical parent/height coverage evidence"}),
    )
}
