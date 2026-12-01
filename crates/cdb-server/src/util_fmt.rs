//! Форматирование значений как в ES.

/// Миллисекунды эпохи → `strict_date_optional_time` (UTC, с миллисекундами), как key_as_string у ES.
pub fn date_string(ms: i64) -> String {
    let secs = ms.div_euclid(1000);
    let milli = ms.rem_euclid(1000);
    let days = secs.div_euclid(86400);
    let rem = secs.rem_euclid(86400);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}.{milli:03}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

/// Дни эпохи → (год, месяц 1..12, день).
pub fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

/// (год, месяц, день) → дни эпохи.
pub fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let mp = if m > 2 { m - 3 } else { m + 9 };
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Начало календарного периода из `months` месяцев (1 — месяц, 3 — квартал, 12 — год), UTC, в мс.
pub fn month_floor(ms: i64, months: u32) -> i64 {
    let (y, m, _) = civil_from_days(ms.div_euclid(86_400_000));
    let idx = y * 12 + (m - 1);
    let idx = idx - idx.rem_euclid(months as i64);
    days_from_civil(idx.div_euclid(12), idx.rem_euclid(12) + 1, 1) * 86_400_000
}

/// Сдвиг на `months` месяцев от начала периода.
pub fn add_months(ms: i64, months: u32) -> i64 {
    let (y, m, _) = civil_from_days(ms.div_euclid(86_400_000));
    let idx = y * 12 + (m - 1) + months as i64;
    days_from_civil(idx.div_euclid(12), idx.rem_euclid(12) + 1, 1) * 86_400_000
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn calendar() {
        // 2025-05-17T10:00:00Z
        let t = days_from_civil(2025, 5, 17) * 86_400_000 + 36_000_000;
        assert_eq!(date_string(month_floor(t, 1)), "2025-05-01T00:00:00.000Z");
        assert_eq!(date_string(month_floor(t, 3)), "2025-04-01T00:00:00.000Z");
        assert_eq!(date_string(month_floor(t, 12)), "2025-01-01T00:00:00.000Z");
        assert_eq!(
            date_string(add_months(month_floor(t, 1), 8)),
            "2026-01-01T00:00:00.000Z"
        );
        assert_eq!(civil_from_days(0), (1970, 1, 1));
    }
}
