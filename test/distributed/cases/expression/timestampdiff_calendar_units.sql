-- Complete leap-year periods at the month boundary, in both directions.
select timestampdiff(MONTH, date '2023-02-28', date '2024-02-29') as months,
       timestampdiff(QUARTER, date '2023-02-28', date '2024-02-29') as quarters,
       timestampdiff(YEAR, date '2023-02-28', date '2024-02-29') as years;
select timestampdiff(MONTH, date '2024-02-29', date '2023-02-28') as months,
       timestampdiff(QUARTER, date '2024-02-29', date '2023-02-28') as quarters,
       timestampdiff(YEAR, date '2024-02-29', date '2023-02-28') as years;

-- February 29 to February 28 is short of a complete calendar year.
select timestampdiff(MONTH, cast('2024-02-29 00:00:00.000000' as datetime(6)),
                     cast('2025-02-28 00:00:00.000000' as datetime(6))) as months,
       timestampdiff(QUARTER, cast('2024-02-29 00:00:00.000000' as datetime(6)),
                       cast('2025-02-28 00:00:00.000000' as datetime(6))) as quarters,
       timestampdiff(YEAR, cast('2024-02-29 00:00:00.000000' as datetime(6)),
                    cast('2025-02-28 00:00:00.000000' as datetime(6))) as years;
select timestampdiff(MONTH, cast('2025-02-28 00:00:00.000000' as datetime(6)),
                     cast('2024-02-29 00:00:00.000000' as datetime(6))) as months,
       timestampdiff(QUARTER, cast('2025-02-28 00:00:00.000000' as datetime(6)),
                       cast('2024-02-29 00:00:00.000000' as datetime(6))) as quarters,
       timestampdiff(YEAR, cast('2025-02-28 00:00:00.000000' as datetime(6)),
                    cast('2024-02-29 00:00:00.000000' as datetime(6))) as years;

-- An equal month-day interval short by one microsecond truncates toward zero.
select timestampdiff(MONTH, cast('2024-01-15 12:34:56.000001' as datetime(6)),
                     cast('2025-01-15 12:34:56.000000' as datetime(6))) as months,
       timestampdiff(QUARTER, cast('2024-01-15 12:34:56.000001' as datetime(6)),
                       cast('2025-01-15 12:34:56.000000' as datetime(6))) as quarters,
       timestampdiff(YEAR, cast('2024-01-15 12:34:56.000001' as datetime(6)),
                    cast('2025-01-15 12:34:56.000000' as datetime(6))) as years;
select timestampdiff(MONTH, cast('2025-01-15 12:34:56.000000' as datetime(6)),
                     cast('2024-01-15 12:34:56.000001' as datetime(6))) as months,
       timestampdiff(QUARTER, cast('2025-01-15 12:34:56.000000' as datetime(6)),
                       cast('2024-01-15 12:34:56.000001' as datetime(6))) as quarters,
       timestampdiff(YEAR, cast('2025-01-15 12:34:56.000000' as datetime(6)),
                    cast('2024-01-15 12:34:56.000001' as datetime(6))) as years;

-- NULL and existing zero-date admission remain unchanged for calendar units.
select timestampdiff(MONTH, null, date '2024-01-01') as null_month,
       timestampdiff(QUARTER, date '2024-01-01', null) as null_quarter,
       timestampdiff(YEAR, null, cast('2024-01-01 00:00:00' as datetime(6))) as null_year;
select timestampdiff(MONTH, cast('0000-00-00' as date), date '2024-01-01') as zero_date_first,
       timestampdiff(MONTH, date '2024-01-01', cast('0000-00-00' as date)) as zero_date_second,
       timestampdiff(MONTH, cast('0000-00-00 00:00:00' as datetime(6)),
                     cast('2024-01-01 00:00:00' as datetime(6))) as zero_datetime_first,
       timestampdiff(MONTH, cast('2024-01-01 00:00:00' as datetime(6)),
                     cast('0000-00-00 00:00:00' as datetime(6))) as zero_datetime_second;

-- #31907: calendar days cross midnight before a complete day elapses.
select datediff(tm, curdate()) as date_delta,
       datediff(date(tm), curdate()) as date_fn,
       datediff(cast(tm as date), curdate()) as date_cast,
       timestampdiff(DAY, curdate(), tm) as days_fwd,
       timestampdiff(DAY, tm, curdate()) as days_rev,
       timestampdiff(MICROSECOND, curdate(), tm) as elapsed_us,
       timestampdiff(MICROSECOND, timestamp(curdate(), tm), timestamp(tm)) as timestamp_delta,
       datediff(last_day(tm), last_day(timestamp(curdate(), tm))) as month_end_delta,
       extract(YEAR from tm) as duration_year
from (select cast('-12:30:00' as time(6)) as tm
      union all select cast('-00:00:00.000001' as time(6))
      union all select cast('01:02:03' as time(6))
      union all select cast('50:00:00' as time(6))) durations
order by tm;

-- Extract the civil clock even when the calendar date is tomorrow in UTC.
select timestampdiff(MICROSECOND, curdate(), time(cast(tm as datetime(6)))) as clock_fn,
       timestampdiff(MICROSECOND, curdate(), cast(cast(tm as datetime(6)) as time(6))) as clock_cast
from (select cast('01:02:03' as time(6)) as tm
      union all select cast('25:02:03' as time(6))
      union all select cast('49:02:03' as time(6))) durations
order by tm;
