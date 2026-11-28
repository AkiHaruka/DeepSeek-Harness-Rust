//! Time-zone-aware schedule timing & RFC 5545 RRULE evaluation using `chrono`,
//! `chrono-tz`, and `rrule`.

use std::str::FromStr;

use chrono::{DateTime, Datelike, Duration as ChronoDuration, LocalResult, NaiveDate, NaiveDateTime, NaiveTime, TimeZone, Utc};
use chrono_tz::Tz;
use rrule::{Frequency, RRuleSet};

pub const MIN_EVERY_INTERVAL_MS: u64 = 60_000;
pub const MAX_TITLE_LENGTH: usize = 120;

/// Canonicalize an IANA time zone name (`UTC` or `Area/Location`).
pub fn canonicalize_time_zone(raw: &str) -> anyhow::Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed != raw {
        anyhow::bail!("time_zone must be UTC or a valid IANA Area/Location name without surrounding whitespace");
    }
    if trimmed == "UTC" {
        return Ok("UTC".into());
    }
    let tz: Tz = trimmed
        .parse()
        .map_err(|_| anyhow::anyhow!("unknown IANA time_zone {trimmed:?}"))?;
    Ok(tz.name().to_string())
}

fn parse_tz(raw: Option<&str>) -> anyhow::Result<Tz> {
    match raw.map(str::trim) {
        None | Some("") | Some("UTC") => Ok(chrono_tz::UTC),
        Some(s) => s
            .parse::<Tz>()
            .map_err(|_| anyhow::anyhow!("invalid IANA time_zone {s:?}")),
    }
}

pub fn format_utc_rfc3339(ms: u64) -> String {
    let dt = DateTime::<Utc>::from_timestamp_millis(ms as i64)
        .unwrap_or_else(|| DateTime::<Utc>::from_timestamp_millis(0).unwrap());
    dt.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

pub fn format_local_rfc3339(ms: u64, time_zone: Option<&str>) -> String {
    let utc = DateTime::<Utc>::from_timestamp_millis(ms as i64)
        .unwrap_or_else(|| DateTime::<Utc>::from_timestamp_millis(0).unwrap());
    let tz = parse_tz(time_zone).unwrap_or(chrono_tz::UTC);
    utc.with_timezone(&tz)
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

/// Resolve a wall-clock `NaiveDateTime` inside `tz`.
/// - Overlap (fall-back): picks the earliest instant (`LocalResult::Ambiguous(early, _)`).
/// - Gap (spring-forward): returns `None` so callers skip nonexistent dates cleanly.
fn resolve_local_earliest(tz: &Tz, ndt: NaiveDateTime) -> Option<DateTime<Utc>> {
    match tz.from_local_datetime(&ndt) {
        LocalResult::Single(dt) => Some(dt.with_timezone(&Utc)),
        LocalResult::Ambiguous(early, _) => Some(early.with_timezone(&Utc)),
        LocalResult::None => None,
    }
}

pub fn parse_hh_mm_ss(s: &str) -> anyhow::Result<(u32, u32, u32)> {
    let trimmed = s.trim();
    let mut parts = trimmed.split(':');
    let h: u32 = parts
        .next()
        .ok_or_else(|| anyhow::anyhow!("expected HH:MM[:SS], got {s}"))?
        .parse()?;
    let m: u32 = parts
        .next()
        .ok_or_else(|| anyhow::anyhow!("expected HH:MM[:SS], got {s}"))?
        .parse()?;
    let sec: u32 = match parts.next() {
        Some(sp) => sp.split('.').next().unwrap_or("0").parse()?,
        None => 0,
    };
    if parts.next().is_some() || h > 23 || m > 59 || sec > 59 {
        anyhow::bail!("invalid local time {s:?}");
    }
    Ok((h, m, sec))
}

pub fn parse_weekly_spec(s: &str) -> anyhow::Result<(Vec<u32>, u32, u32, u32)> {
    let mut parts = s.split_whitespace();
    let day_str = parts
        .next()
        .ok_or_else(|| anyhow::anyhow!("expected '<days> HH:MM[:SS]', got {s}"))?;
    let hm_str = parts
        .next()
        .ok_or_else(|| anyhow::anyhow!("expected '<days> HH:MM[:SS]', got {s}"))?;
    if parts.next().is_some() {
        anyhow::bail!("unexpected extra tokens in weekly spec {s:?}");
    }
    let mut dows = Vec::new();
    for tok in day_str.split(',') {
        let dow = match tok.trim().to_ascii_lowercase().as_str() {
            "0" | "7" | "sun" | "sunday" => 0,
            "1" | "mon" | "monday" => 1,
            "2" | "tue" | "tuesday" => 2,
            "3" | "wed" | "wednesday" => 3,
            "4" | "thu" | "thursday" => 4,
            "5" | "fri" | "friday" => 5,
            "6" | "sat" | "saturday" => 6,
            other => anyhow::bail!("invalid weekday {other:?}"),
        };
        if !dows.contains(&dow) {
            dows.push(dow);
        }
    }
    if dows.is_empty() {
        anyhow::bail!("weekly spec must specify at least one weekday");
    }
    let (h, m, sec) = parse_hh_mm_ss(hm_str)?;
    Ok((dows, h, m, sec))
}

pub fn next_daily_tz_after_ms(
    time_str: &str,
    time_zone: Option<&str>,
    after_ms: u64,
) -> anyhow::Result<u64> {
    let tz = parse_tz(time_zone)?;
    let (h, m, s) = parse_hh_mm_ss(time_str)?;
    let time = NaiveTime::from_hms_opt(h, m, s)
        .ok_or_else(|| anyhow::anyhow!("invalid daily time {time_str:?}"))?;
    let after_utc = DateTime::<Utc>::from_timestamp_millis(after_ms as i64)
        .ok_or_else(|| anyhow::anyhow!("timestamp out of range"))?;
    let start_date = after_utc.with_timezone(&tz).date_naive() - ChronoDuration::days(1);

    for offset in 0..800i64 {
        let d: NaiveDate = start_date + ChronoDuration::days(offset);
        if let Some(candidate) = resolve_local_earliest(&tz, d.and_time(time))
            && candidate.timestamp_millis() as u64 > after_ms
        {
            return Ok(candidate.timestamp_millis() as u64);
        }
    }
    anyhow::bail!("no future daily occurrence within search horizon")
}

pub fn next_weekly_tz_after_ms(
    weekly_str: &str,
    time_zone: Option<&str>,
    after_ms: u64,
) -> anyhow::Result<u64> {
    let tz = parse_tz(time_zone)?;
    let (dows, h, m, s) = parse_weekly_spec(weekly_str)?;
    let time = NaiveTime::from_hms_opt(h, m, s)
        .ok_or_else(|| anyhow::anyhow!("invalid weekly time {weekly_str:?}"))?;
    let after_utc = DateTime::<Utc>::from_timestamp_millis(after_ms as i64)
        .ok_or_else(|| anyhow::anyhow!("timestamp out of range"))?;
    let start_date = after_utc.with_timezone(&tz).date_naive() - ChronoDuration::days(1);

    for offset in 0..800i64 {
        let d: NaiveDate = start_date + ChronoDuration::days(offset);
        let sun0 = d.weekday().num_days_from_sunday();
        if !dows.contains(&sun0) {
            continue;
        }
        if let Some(candidate) = resolve_local_earliest(&tz, d.and_time(time))
            && candidate.timestamp_millis() as u64 > after_ms
        {
            return Ok(candidate.timestamp_millis() as u64);
        }
    }
    anyhow::bail!("no future weekly occurrence within search horizon")
}

pub fn next_cron_tz_after_ms(
    cron: &crate::CronExpr,
    time_zone: Option<&str>,
    after_ms: u64,
) -> anyhow::Result<u64> {
    let tz = parse_tz(time_zone)?;
    if tz == chrono_tz::UTC {
        return cron
            .next_after_ms(after_ms)
            .ok_or_else(|| anyhow::anyhow!("no matching cron occurrence in next year"));
    }
    let after_utc = DateTime::<Utc>::from_timestamp_millis(after_ms as i64)
        .ok_or_else(|| anyhow::anyhow!("timestamp out of range"))?;
    let start_utc = after_utc + ChronoDuration::minutes(1);
    let mut cursor = DateTime::<Utc>::from_timestamp(start_utc.timestamp() - (start_utc.timestamp() % 60), 0)
        .unwrap_or(start_utc);
    // Search up to 366 days ahead minute-by-minute in target IANA zone so DST skips/overlaps are honored.
    for _ in 0..527_040u64 {
        let local = cursor.with_timezone(&tz);
        if cron.matches_ymdhms(
            local.month(),
            local.day(),
            local.weekday().num_days_from_sunday(),
            local.hour(),
            local.minute(),
        ) {
            let ms = cursor.timestamp_millis() as u64;
            if ms > after_ms {
                return Ok(ms);
            }
        }
        cursor += ChronoDuration::minutes(1);
    }
    anyhow::bail!("no matching cron occurrence in next year for timezone")
}

/// Extracted metadata from a validated two-line RFC 5545 `DTSTART` + `RRULE` string.
#[derive(Debug, Clone)]
pub struct ValidatedRRule {
    pub canonical_rrule: String,
    pub time_zone: String,
    pub is_one_shot: bool,
}

/// Validate the DeepSeek-Harness RFC 5545 RRULE subset and return its metadata.
pub fn validate_rrule_input(raw: &str) -> anyhow::Result<ValidatedRRule> {
    let lines: Vec<&str> = raw
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .collect();
    if lines.len() != 2 {
        anyhow::bail!(
            "rrule must contain exactly two lines: one DTSTART line, a newline, and one RRULE line"
        );
    }
    if !lines[0].starts_with("DTSTART") || !lines[1].starts_with("RRULE:") {
        anyhow::bail!("rrule first line must start with DTSTART and second line must start with RRULE:");
    }
    let time_zone = extract_dtstart_tz(lines[0])?;
    let canonical = format!("{}\n{}", lines[0], lines[1]);
    let set = RRuleSet::from_str(&canonical)
        .map_err(|e| anyhow::anyhow!("invalid rrule syntax: {e}"))?;

    let rules = set.get_rrule();
    if rules.len() != 1 {
        anyhow::bail!("rrule must specify exactly one RRULE line");
    }
    let rule = &rules[0];
    if rule.get_freq() == Frequency::Secondly {
        anyhow::bail!("SECONDLY frequency is not supported");
    }
    if let Some(count) = rule.get_count()
        && count > 1000
    {
        anyhow::bail!("rrule COUNT is limited to at most 1000; use UNTIL for longer rules");
    }
    let interval = rule.get_interval();
    if rule.get_freq() == Frequency::Minutely || rule.get_freq() == Frequency::Hourly {
        let has_by = !rule.get_by_minute().is_empty()
            || !rule.get_by_hour().is_empty()
            || !rule.get_by_weekday().is_empty()
            || !rule.get_by_month_day().is_empty()
            || !rule.get_by_month().is_empty();
        if has_by {
            anyhow::bail!("MINUTELY and HOURLY rrules accept no BY parts");
        }
    }
    let is_one_shot = rule.get_count() == Some(1) && interval >= 1;

    Ok(ValidatedRRule {
        canonical_rrule: canonical,
        time_zone,
        is_one_shot,
    })
}

fn extract_dtstart_tz(dtstart_line: &str) -> anyhow::Result<String> {
    if let Some(rest) = dtstart_line.strip_prefix("DTSTART;TZID=") {
        let (tzid, _) = rest
            .split_once(':')
            .ok_or_else(|| anyhow::anyhow!("malformed DTSTART;TZID line"))?;
        return canonicalize_time_zone(tzid);
    }
    if dtstart_line.starts_with("DTSTART:") && dtstart_line.ends_with('Z') {
        return Ok("UTC".into());
    }
    anyhow::bail!("DTSTART must end in Z for UTC or carry ;TZID=<IANA zone>")
}

/// Evaluate the first occurrence strictly after `after_ms`.
pub fn next_rrule_after_ms(raw: &str, after_ms: u64) -> anyhow::Result<Option<u64>> {
    let validated = validate_rrule_input(raw)?;
    let set = RRuleSet::from_str(&validated.canonical_rrule)
        .map_err(|e| anyhow::anyhow!("invalid rrule: {e}"))?;
    let after_utc = DateTime::<Utc>::from_timestamp_millis(after_ms as i64)
        .ok_or_else(|| anyhow::anyhow!("timestamp out of range"))?
        .with_timezone(&rrule::Tz::UTC);

    let result = set.after(after_utc).all(4);
    for dt in result.dates {
        let ms = dt.timestamp_millis();
        if ms >= 0 && (ms as u64) > after_ms {
            return Ok(Some(ms as u64));
        }
    }
    Ok(None)
}

use chrono::Timelike;
